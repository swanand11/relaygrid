#!/bin/sh
set -eu
out=${1:-.phase4a/certs}
mkdir -p "$out"
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj '/CN=relaygrid-phase4a-ca' \
  -keyout "$out/ca.key" -out "$out/ca.pem" >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes -subj '/CN=mock-partner' \
  -keyout "$out/server.key" -out "$out/server.csr" >/dev/null 2>&1
printf 'subjectAltName=DNS:mock-partner,DNS:localhost\n' > "$out/server.ext"
openssl x509 -req -days 2 -in "$out/server.csr" -CA "$out/ca.pem" -CAkey "$out/ca.key" \
  -CAcreateserial -out "$out/server.pem" -extfile "$out/server.ext" >/dev/null 2>&1
rm -f "$out/server.csr" "$out/server.ext" "$out/ca.srl"
chmod 600 "$out/ca.key" "$out/server.key"
