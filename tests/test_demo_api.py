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
