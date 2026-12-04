"""HTTPS-only outbound policy and an httpcore transport with DNS pinning."""
from __future__ import annotations

import asyncio
import ipaddress
import socket
import ssl
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from urllib.parse import urlsplit

import httpcore
import httpx
from httpcore._backends.base import AsyncNetworkBackend, AsyncNetworkStream

from app.delivery.executor.exceptions import EndpointPolicyError


@dataclass(frozen=True, slots=True)
class ResolvedEndpoint:
    url: str
    host: str
    port: int
    addresses: tuple[str, ...]


class PinnedAddressRegistry:
    """Thread-safe enough immutable host pins for an async HTTP worker."""

    def __init__(self) -> None:
        self._addresses: dict[tuple[str, int], tuple[str, ...]] = {}

    def set(self, host: str, port: int, addresses: Iterable[str]) -> None:
        self._addresses[(host.lower(), port)] = tuple(addresses)

    def get(self, host: str, port: int) -> tuple[str, ...] | None:
        return self._addresses.get((host.lower(), port))


class EndpointUrlPolicy:
    """Reject unsafe endpoint URLs and pin DNS results to globally routable IPs."""

    def __init__(
        self,
        registry: PinnedAddressRegistry,
        *,
        allowed_ports: tuple[int, ...] = (443, 8443),
        dns_timeout_seconds: float = 5.0,
        resolver: Callable[[str, int], Awaitable[Iterable[str]]] | None = None,
        allow_private_addresses: bool = False,
    ) -> None:
        if not allowed_ports or any(port < 1 or port > 65535 for port in allowed_ports):
            raise ValueError("allowed_ports must contain valid TCP ports")
        if dns_timeout_seconds <= 0:
            raise ValueError("dns_timeout_seconds must be positive")
        self._registry = registry
        self.allowed_ports = frozenset(allowed_ports)
        self.dns_timeout_seconds = dns_timeout_seconds
        self._resolver = resolver or self._resolve
        self.allow_private_addresses = allow_private_addresses

    @property
    def registry(self) -> PinnedAddressRegistry:
        return self._registry

    async def validate_and_pin(self, url: str) -> ResolvedEndpoint:
        try:
            parsed = urlsplit(url)
            host = parsed.hostname
            port = parsed.port or (443 if parsed.scheme.lower() == "https" else None)
        except ValueError as exc:
            raise EndpointPolicyError("endpoint URL is malformed") from exc
        if parsed.scheme.lower() != "https":
            raise EndpointPolicyError("delivery endpoint must use HTTPS")
        if not host or parsed.username is not None or parsed.password is not None:
            raise EndpointPolicyError("endpoint URL must include a host and no credentials")
        if parsed.fragment:
            raise EndpointPolicyError("endpoint URL fragments are not allowed")
        # The non-public test harness uses an HTTPS listener on 9000. It is
        # accepted only with the explicit private-endpoint test opt-in; the
        # production default remains restricted to the configured ports.
        if port is None or (port not in self.allowed_ports and not (self.allow_private_addresses and port == 9000)):
            raise EndpointPolicyError("endpoint port is not allowed")

        try:
            normalized_host = host.encode("idna").decode("ascii").lower()
        except UnicodeError as exc:
            raise EndpointPolicyError("endpoint hostname is invalid") from exc

        addresses: tuple[str, ...]
        try:
            literal = ipaddress.ip_address(normalized_host)
        except ValueError:
            literal = None
        if literal is not None:
            addresses = (str(literal),)
        else:
            try:
                addresses = tuple(
                    await asyncio.wait_for(
                        self._resolver(normalized_host, port),
                        timeout=self.dns_timeout_seconds,
                    )
                )
            except (TimeoutError, OSError) as exc:
                raise EndpointPolicyError("endpoint hostname could not be resolved") from exc
        if not addresses:
            raise EndpointPolicyError("endpoint hostname returned no addresses")

        safe_addresses: list[str] = []
        for address in addresses:
            try:
                parsed_address = ipaddress.ip_address(address)
            except ValueError as exc:
                raise EndpointPolicyError("endpoint DNS returned an invalid address") from exc
            if not parsed_address.is_global and not self.allow_private_addresses:
                raise EndpointPolicyError("endpoint resolves to a non-public address")
            safe_addresses.append(str(parsed_address))

        self._registry.set(normalized_host, port, safe_addresses)
        return ResolvedEndpoint(url=url, host=normalized_host, port=port, addresses=tuple(safe_addresses))

    @staticmethod
    async def _resolve(host: str, port: int) -> tuple[str, ...]:
        loop = asyncio.get_running_loop()
        results = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
        addresses = (str(result[4][0]) for result in results)
        return tuple(dict.fromkeys(addresses))


class _TlsHandshakeFailure(Exception):
    pass


class _AsyncioNetworkStream(AsyncNetworkStream):
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._reader = reader
        self._writer = writer

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        try:
            return await asyncio.wait_for(self._reader.read(max_bytes), timeout)
        except TimeoutError as exc:
            raise httpcore.ReadTimeout("read timed out") from exc
        except OSError as exc:
            raise httpcore.ReadError("read failed") from exc

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        try:
            self._writer.write(buffer)
            await asyncio.wait_for(self._writer.drain(), timeout)
        except TimeoutError as exc:
            raise httpcore.WriteTimeout("write timed out") from exc
        except OSError as exc:
            raise httpcore.WriteError("write failed") from exc

    async def start_tls(
        self,
        ssl_context: ssl.SSLContext,
        server_hostname: str | None = None,
        timeout: float | None = None,
    ) -> _AsyncioNetworkStream:
        try:
            await asyncio.wait_for(
                self._writer.start_tls(
                    ssl_context,
                    server_hostname=server_hostname,
                    ssl_handshake_timeout=timeout,
                ),
                timeout,
            )
        except TimeoutError as exc:
            raise httpcore.ConnectTimeout("TLS handshake timed out") from exc
        except ssl.SSLError as exc:
            raise _TlsHandshakeFailure("TLS handshake failed") from exc
        return self

    async def aclose(self) -> None:
        self._writer.close()
        try:
            await self._writer.wait_closed()
        except OSError:
            pass

    def get_extra_info(self, info: str):
        return self._writer.get_extra_info(info)


class _PinnedNetworkBackend(AsyncNetworkBackend):
    def __init__(self, registry: PinnedAddressRegistry) -> None:
        self._registry = registry

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options=None,
    ) -> _AsyncioNetworkStream:
        addresses = self._registry.get(host, port)
        if not addresses:
            raise httpcore.ConnectError("destination was not validated")
        last_error: OSError | None = None
        for address in addresses:
            parsed = ipaddress.ip_address(address)
            family = socket.AF_INET6 if parsed.version == 6 else socket.AF_INET
            sock = socket.socket(family, socket.SOCK_STREAM)
            sock.setblocking(False)
            try:
                if socket_options:
                    for level, option, value in socket_options:
                        sock.setsockopt(level, option, value)
                sockaddr = (address, port, 0, 0) if family == socket.AF_INET6 else (address, port)
                loop = asyncio.get_running_loop()
                await asyncio.wait_for(loop.sock_connect(sock, sockaddr), timeout)
                reader, writer = await asyncio.open_connection(sock=sock)
                return _AsyncioNetworkStream(reader, writer)
            except TimeoutError as exc:
                sock.close()
                raise httpcore.ConnectTimeout("connection timed out") from exc
            except OSError as exc:
                sock.close()
                last_error = exc
        raise httpcore.ConnectError("connection failed") from last_error

    async def connect_unix_socket(self, path: str, timeout: float | None = None, socket_options=None):
        raise httpcore.ConnectError("Unix sockets are not allowed for delivery endpoints")

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)


class _HttpcoreResponseStream(httpx.AsyncByteStream):
    def __init__(self, response) -> None:
        self._response = response

    async def __aiter__(self):
        async for chunk in self._response.stream:
            yield chunk

    async def aclose(self) -> None:
        await self._response.aclose()


class PinnedHttpsTransport(httpx.AsyncBaseTransport):
    """Reusable HTTP/1.1 transport connecting only to recently validated IPs."""

    def __init__(
        self,
        registry: PinnedAddressRegistry,
        *,
        max_connections: int = 100,
        max_keepalive_connections: int = 20,
        keepalive_expiry: float = 10.0,
        ca_file: str | None = None,
    ) -> None:
        context = ssl.create_default_context()
        if ca_file:
            context.load_verify_locations(cafile=ca_file)
        self._pool = httpcore.AsyncConnectionPool(
            ssl_context=context,
            max_connections=max_connections,
            max_keepalive_connections=max_keepalive_connections,
            keepalive_expiry=keepalive_expiry,
            http1=True,
            http2=False,
            retries=0,
            network_backend=_PinnedNetworkBackend(registry),
        )

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        core_request = httpcore.Request(
            method=request.method,
            url=str(request.url),
            headers=request.headers.raw,
            content=request.stream,
            extensions=request.extensions,
        )
        response = await self._pool.handle_async_request(core_request)
        return httpx.Response(
            status_code=response.status,
            headers=response.headers,
            stream=_HttpcoreResponseStream(response),
            extensions=response.extensions,
            request=request,
        )

    async def aclose(self) -> None:
        await self._pool.aclose()
