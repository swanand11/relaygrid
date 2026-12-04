import re

from app.auth.credentials import generate_api_key, hash_api_key, valid_api_key_format


def test_key_generation_format_entropy_and_deterministic_hash():
    first, second = generate_api_key(), generate_api_key()
    assert first != second
    assert valid_api_key_format(first)
    assert len(first.removeprefix("rg_live_")) >= 43
    assert hash_api_key(first) == hash_api_key(first)
    assert hash_api_key(first) != hash_api_key(second)
    assert re.fullmatch(r"[0-9a-f]{64}", hash_api_key(first))


def test_hash_fits_existing_tenant_column():
    from app.models.shared import Tenant
    column = Tenant.__table__.c.api_key_hash
    assert column.type.length == 255
    assert len(hash_api_key(generate_api_key())) <= column.type.length
