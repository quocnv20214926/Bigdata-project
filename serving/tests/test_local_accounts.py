"""Local storefront identity and admin handoff behaviour."""

import pytest

from common import local_accounts as accounts


@pytest.fixture
def local_db(tmp_path, monkeypatch):
    monkeypatch.setattr(accounts, "DB_PATH", tmp_path / "accounts.sqlite3")
    accounts.init_db()
    return accounts


def test_demo_personas_and_admin_have_separate_roles(local_db):
    demo = local_db.authenticate("demo_512698113", "1")
    admin = local_db.authenticate("admin", "1")
    assert demo["recsys_user_id"] == 512698113
    assert demo["role"] == "customer"
    assert admin["role"] == "admin"
    assert local_db.authenticate("admin", "wrong") is None
    assert "1" not in demo["password_hash"].split("$")[:1]


def test_registration_session_and_one_time_admin_ticket(local_db):
    fresh = local_db.register("new_shopper", "password123")
    assert fresh["recsys_user_id"] >= 2_000_000_000
    assert fresh["recsys_user_id"] <= 2_147_483_647
    assert local_db.authenticate("new_shopper", "password123")["id"] == fresh["id"]
    with pytest.raises(ValueError, match="exists"):
        local_db.register("NEW_SHOPPER", "password123")
    token, csrf = local_db.new_session(fresh["id"])
    assert local_db.account_from_token(token)["csrf_token"] == csrf
    local_db.end_session(token)
    assert local_db.account_from_token(token) is None

    admin = local_db.authenticate("admin", "1")
    ticket = local_db.new_admin_ticket(admin["id"])
    assert local_db.consume_admin_ticket(ticket)["username"] == "admin"
    assert local_db.consume_admin_ticket(ticket) is None
