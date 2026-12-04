import asyncio
import logging
import uuid

import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient

from app.auth.credentials import generate_api_key, hash_api_key
from app.auth.dependencies import get_current_tenant
from app.auth.schemas import TenantContext
from app.models.shared import Tenant


class FakeSession:
    def __init__(self, tenants=None, fail=False):
        self.tenants = tenants or []
        self.fail = fail

    def scalar(self, statement):
        if self.fail:
            raise RuntimeError("password=internal-secret")
        digest = statement.compile().params.get("api_key_hash_1")
        return next((tenant for tenant in self.tenants if tenant.api_key_hash == digest), None)


def app_for(tenants=(), fail=False):
    app = FastAPI()
    # Override the dependency's DB parameter; each request has its own session object.
    from app.core.database import get_db
    app.dependency_overrides[get_db] = lambda: FakeSession(list(tenants), fail=fail)

    @app.get("/who")
    def who(tenant: TenantContext = Depends(get_current_tenant)):
        return {"tenant_id": str(tenant.tenant_id)}

    @app.post("/who")
    def spoof(body: dict, tenant: TenantContext = Depends(get_current_tenant)):
        return {"tenant_id": str(tenant.tenant_id), "submitted": body.get("tenant_id")}

    return TestClient(app)


def tenant(name, active=True):
    key = generate_api_key()
    return Tenant(id=uuid.uuid4(), name=name, api_key_hash=hash_api_key(key), base_weight=1, is_active=active), key


def test_valid_key_resolves_own_tenant_and_spoof_is_ignored():
    a, key_a = tenant("A")
    b, _ = tenant("B")
    client = app_for([a, b])
    assert client.get("/who", headers={"X-API-Key": key_a}).json() == {"tenant_id": str(a.id)}
    result = client.post("/who", headers={"X-API-Key": key_a}, json={"tenant_id": str(b.id)}).json()
    assert result == {"tenant_id": str(a.id), "submitted": str(b.id)}


@pytest.mark.parametrize("header", [None, "bad", "rg_live_!!!"])
def test_missing_invalid_and_malformed_keys_are_uniform_401(header):
    client = app_for()
    headers = {} if header is None else {"X-API-Key": header}
    response = client.get("/who", headers=headers)
    assert response.status_code == 401
    assert response.json() == {"detail": "Invalid or missing API key"}


def test_inactive_and_unknown_credentials_are_rejected():
    inactive, key = tenant("inactive", active=False)
    response = app_for([inactive]).get("/who", headers={"X-API-Key": key})
    assert response.status_code == 401
    assert app_for().get("/who", headers={"X-API-Key": generate_api_key()}).status_code == 401


def test_concurrent_tenant_requests_do_not_share_context():
    a, key_a = tenant("A")
    b, key_b = tenant("B")
    client = app_for([a, b])
    async def requests():
        return await asyncio.gather(*[
            asyncio.to_thread(client.get, "/who", headers={"X-API-Key": key})
            for key in [key_a, key_b] * 10
        ])
    responses = asyncio.run(requests())
    assert [r.json()["tenant_id"] for r in responses] == [str(x.id) for x in [a, b] * 10]


def test_errors_hide_db_details_and_api_keys_and_do_not_log_credentials(caplog):
    _, key = tenant("A")
    with caplog.at_level(logging.DEBUG):
        response = app_for(fail=True).get("/who", headers={"X-API-Key": key})
    assert response.status_code == 503
    assert key not in response.text and "internal-secret" not in response.text
    assert key not in caplog.text
    assert "internal-secret" not in caplog.text


def test_plaintext_key_is_not_stored():
    row, key = tenant("A")
    assert row.api_key_hash == hash_api_key(key)
    assert row.api_key_hash != key
