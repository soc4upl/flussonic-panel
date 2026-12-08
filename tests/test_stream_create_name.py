import asyncio
import re

import pytest
from pydantic import ValidationError

import app.main as main
from app.auth import Session
from app.config import FlussonicServer
from app.datastore import DataStore
from app.models import StreamCreate


@pytest.mark.parametrize("fields", [{}, {"name": ""}, {"name": " \t\n "}])
def test_blank_stream_name_is_generated(fields):
    payload = StreamCreate(**fields, inputs=[{"url": "hls://example.invalid/live"}])
    assert re.fullmatch(r"[a-z0-9]{16}", payload.name)
    assert any(char.isalpha() for char in payload.name)
    assert any(char.isdigit() for char in payload.name)


def test_manual_stream_name_is_preserved():
    payload = StreamCreate(name="  Folder/RTR_belarus-HD.1  ", inputs=[{"url": "hls://example.invalid/live"}])
    assert payload.name == "Folder/RTR_belarus-HD.1"


@pytest.mark.parametrize("name", ["имя", "has space", "bad?name", None, "a" * 256])
def test_invalid_manual_stream_name_is_rejected(name):
    with pytest.raises(ValidationError):
        StreamCreate(name=name, inputs=[{"url": "hls://example.invalid/live"}])


@pytest.mark.parametrize("mode", ["mirror", "assigned"])
def test_generated_name_is_used_for_creation_placement_audit_and_response(monkeypatch, tmp_path, mode):
    servers = [
        FlussonicServer(id=server_id, name=server_id, url=f"http://{server_id}.invalid", username="u", password="p")
        for server_id in ("cdn1", "cdn2")
    ]
    store = DataStore(tmp_path / "panel.db")
    monkeypatch.setattr(main, "data_store", store)
    monkeypatch.setattr(main.server_store, "enabled", lambda: servers)
    monkeypatch.setattr(main.server_store, "get", lambda server_id: next((server for server in servers if server.id == server_id), None))
    store.set_setting("placement_enabled", True)
    calls = []

    async def put_stream(server, name, body):
        calls.append((server.id, name, body))
        return {"success": True}

    monkeypatch.setattr(main.client, "put_stream", put_stream)
    payload = StreamCreate(
        name="",
        inputs=[{"url": "hls://example.invalid/live"}],
        placement_mode=mode,
        placement_server_id="cdn2" if mode == "assigned" else None,
    )
    result = asyncio.run(main.create_stream(payload, Session(username="admin", expires_at=0)))

    assert result["ok"] is True
    assert result["name"] == payload.name
    assert [call[0] for call in calls] == (["cdn2"] if mode == "assigned" else ["cdn1", "cdn2"])
    assert all(name == body["name"] == result["name"] for _, name, body in calls)
    assert store.placement(result["name"])["mode"] == mode
    assert store.audit_items()[0]["entity_id"] == result["name"]
