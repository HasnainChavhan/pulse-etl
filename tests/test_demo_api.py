from fastapi.testclient import TestClient
from app.demo_api import app

client = TestClient(app)
EVENT = {"event_id": "e1", "eventType": "purchase", "ts": "2026-01-01T12:00:00Z",
         "userId": "fictional-a", "amt": "42.50", "curr": "usd"}


def test_transform_and_batch_isolation():
    bad = dict(EVENT, event_id="bad", ts="invalid")
    response = client.post("/api/transform", json={"records": [EVENT, EVENT, bad]})
    assert response.status_code == 200
    data = response.json()
    assert (data["received"], data["accepted"], data["duplicates"], data["rejected"]) == (3, 1, 1, 1)
    assert data["rows"][0]["event_type"] == "PURCHASE"
    assert data["rows"][0]["amount"] == 42.5
    assert client.post("/api/transform", json={"records": [EVENT]}).json()["accepted"] == 1
    assert data["persisted"] == 0


def test_invalid_offset_cannot_displace_a_valid_event():
    # A lenient parser carries +05:60 into +06:00, matching EVENT at noon UTC.
    bad = dict(EVENT, ts="2026-01-01T18:00:00+05:60", amt="99")
    retry = dict(EVENT, ts="2026-01-01T17:59:00+05:59")
    response = client.post("/api/transform", json={"records": [bad, EVENT, retry]})
    assert response.status_code == 200
    data = response.json()
    assert (data["received"], data["accepted"], data["duplicates"], data["rejected"]) == (3, 1, 1, 1)
    assert data["rejections"] == [{"row": 1, "reason": "Invalid timestamp"}]
    assert data["rows"][0]["amount"] == 42.5
    assert data["rows"][0]["timestamp"] == "2026-01-01T12:00:00+00:00"


def test_limits():
    assert client.post("/api/transform", json={"records": []}).status_code == 422
    assert client.post("/api/transform", json={"records": [EVENT]*201}).status_code == 422
    assert client.post("/api/transform", content=b"x"*262145).status_code == 413
    bad = dict(EVENT, amt=True)
    assert client.post("/api/transform", json={"records": [bad]}).json()["rejected"] == 1


def test_ui_health():
    assert client.get("/health").json() == {"status": "healthy", "persistence": False}
    assert client.get("/").status_code == 200
    assert client.get("/assets/app.js").status_code == 200


def test_transactions_at_the_same_time_keep_distinct_ids():
    first = {"record_type": "transaction", "transaction_id": "txn-1",
             "user_id": "user-1", "amount": 10, "currency": "INR", "ts": EVENT["ts"]}
    second = dict(first, transaction_id="txn-2")
    retry = dict(first, ts="2026-01-01T17:30:00+05:30")
    response = client.post("/api/transform", json={"records": [first, second, retry]})
    assert response.status_code == 200
    data = response.json()
    assert (data["accepted"], data["duplicates"], data["rejected"]) == (2, 1, 0)
    assert [r["transaction_id"] for r in data["rows"]] == ["txn-1", "txn-2"]
    assert all(r["record_type"] == "transaction" for r in data["rows"])


def test_pageviews_at_the_same_time_keep_distinct_paths_and_sessions():
    first = {"record_type": "pageview", "sessionId": "s1", "path": "/cart", "ts": EVENT["ts"]}
    next_page = dict(first, path="/checkout")
    other_session = dict(first, sessionId="s2")
    records = [first, next_page, other_session, first]
    response = client.post("/api/transform", json={"records": records})
    assert response.status_code == 200
    data = response.json()
    assert (data["accepted"], data["duplicates"], data["rejected"]) == (3, 1, 0)
    assert [(r["session_id"], r["path"]) for r in data["rows"]] == [
        ("s1", "/cart"), ("s1", "/checkout"), ("s2", "/cart")
    ]
    assert all(r["record_type"] == "pageview" for r in data["rows"])


def test_mixed_batch_exposes_only_the_identifiers_for_each_schema():
    tx = {"record_type": "transaction", "transaction_id": "t1", "amt": 0,
          "userId": "u1", "curr": "inr", "ts": EVENT["ts"], "path": "irrelevant"}
    page = {"record_type": "pageview", "sid": "s1", "path": "/pay",
            "ts": EVENT["ts"], "transaction_id": "irrelevant"}
    event = dict(EVENT, transaction_id="irrelevant", session_id="irrelevant", extra="ignored")
    response = client.post("/api/transform", json={"records": [event, tx, page]})
    assert response.status_code == 200
    original, purchase, view = response.json()["rows"]
    base = {"event_id", "event_type", "timestamp", "user_id", "amount", "currency"}
    assert set(original) == base
    assert set(purchase) == base | {"record_type", "transaction_id"}
    assert purchase["amount"] == 0 and purchase["currency"] == "INR"
    assert set(view) == base | {"record_type", "session_id", "path"}
    assert view["session_id"] == "s1"
