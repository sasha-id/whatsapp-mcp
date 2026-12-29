import asyncio
import json
import threading
from pathlib import Path

import pytest
import requests

import main
import whatsapp

ARGS = ("recipient", "media_paths", "caption")
PATHS = ["/outbox/1.jpg", "/outbox/2.mp4"]
CHAT = "12025551234@s.whatsapp.net"


def _response(status, body):
    response = requests.Response()
    response.status_code = status
    response._content = body if isinstance(body, bytes) else json.dumps(body).encode()
    response.headers["Content-Type"] = "text/plain" if isinstance(body, bytes) else "application/json"
    return response


def _bridge(monkeypatch, answer):
    """Answer every bridge call with a response, or raise an exception."""
    calls = []

    def fake_post(url, json, headers=None, timeout=None):
        calls.append({"url": url, "json": json, "timeout": timeout})
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(whatsapp.requests, "post", fake_post)
    return calls


def _send(*args):
    return asyncio.run(main.mcp._tool_manager.call_tool("send_album", dict(zip(ARGS, args, strict=False))))


def _tools():
    return {tool.name: tool for tool in asyncio.run(main.mcp.list_tools())}


def test_album_goes_out_in_one_request_with_its_caption(monkeypatch):
    answer = {"success": True, "message": "Album of 2 sent", "sent": [{"media_path": PATHS[0], "id": "M1"}]}
    calls = _bridge(monkeypatch, _response(200, answer))

    assert _send(CHAT, PATHS, "trip") == answer

    assert len(calls) == 1
    assert calls[0]["url"].endswith("/album")
    assert calls[0]["json"] == {"recipient": CHAT, "media_paths": PATHS, "caption": "trip"}


def test_waits_a_little_longer_than_the_bridge_and_less_than_a_minute(monkeypatch):
    calls = _bridge(monkeypatch, _response(200, {"success": True, "message": "ok"}))

    _send(CHAT, PATHS)

    # album.go answers within albumTotalBudget, 52 s; MCP clients commonly give up after 60 s.
    assert 52 < calls[0]["timeout"] < 60


def test_a_running_album_does_not_hold_up_the_next_one(monkeypatch):
    both_running = threading.Barrier(2, timeout=2)

    def fake_post(url, json, headers=None, timeout=None):
        both_running.wait()
        return _response(200, {"success": True, "message": "ok"})

    monkeypatch.setattr(whatsapp.requests, "post", fake_post)

    async def two_albums():
        call = {"recipient": CHAT, "media_paths": PATHS}
        return await asyncio.gather(*(main.mcp._tool_manager.call_tool("send_album", call) for _ in range(2)))

    assert [result["success"] for result in asyncio.run(two_albums())] == [True, True]


def test_a_slow_send_file_does_not_hold_up_an_album(monkeypatch, tmp_path):
    media = tmp_path / "report.pdf"
    media.write_bytes(b"%PDF-1.4")
    album_started = threading.Event()

    def fake_post(url, json, headers=None, timeout=None):
        if url.endswith("/album"):
            album_started.set()
            return _response(200, {"success": True, "message": "ok"})
        return _response(200, {"success": album_started.wait(2), "message": "sent"})

    monkeypatch.setattr(whatsapp.requests, "post", fake_post)

    async def file_then_album():
        call = main.mcp._tool_manager.call_tool
        return await asyncio.gather(
            call("send_file", {"recipient": CHAT, "media_path": str(media)}),
            call("send_album", {"recipient": CHAT, "media_paths": PATHS}),
        )

    file_result, album_result = asyncio.run(file_then_album())
    assert file_result == {"success": True, "message": "sent"}
    assert album_result["success"] is True


def test_partly_sent_album_says_which_files_went_out(monkeypatch):
    answer = {
        "success": False,
        "message": "1 of 3 photos and videos were sent.",
        "sent": [{"media_path": "/outbox/1.jpg", "id": "M1"}],
        "unconfirmed": {"media_path": "/outbox/2.jpg", "id": "M2"},
        "not_sent": ["/outbox/3.jpg"],
    }
    _bridge(monkeypatch, _response(500, answer))

    assert _send(CHAT, ["/outbox/1.jpg", "/outbox/2.jpg", "/outbox/3.jpg"]) == answer


@pytest.mark.parametrize(
    "answer",
    [
        requests.ConnectionError("Remote end closed connection without response"),
        requests.ReadTimeout("read timed out"),
        _response(200, b'{"success": tr'),
    ],
    ids=["lost", "timed out", "cut off"],
)
def test_without_an_answer_the_outcome_is_unknown(monkeypatch, answer):
    calls = _bridge(monkeypatch, answer)

    result = _send(CHAT, PATHS)

    assert result["success"] is False
    assert "unknown" in result["message"]
    assert "Check the chat before sending again" in result["message"]
    assert len(calls) == 1


def test_plain_text_refusal_is_reported(monkeypatch):
    _bridge(monkeypatch, _response(404, b"404 page not found"))

    assert _send(CHAT, PATHS) == {"success": False, "message": "Error: HTTP 404 - 404 page not found"}


def test_tool_is_registered_and_listed():
    tools = _tools()

    assert set(tools["send_album"].inputSchema["properties"]) == {"recipient", "media_paths", "caption"}
    assert tools["send_album"].inputSchema["required"] == ["recipient", "media_paths"]
    listed = json.loads((Path(__file__).parents[2] / "server.json").read_text(encoding="utf-8"))["tools"]
    assert "send_album" in [tool["name"] for tool in listed]


def test_descriptions_lead_to_the_caption_instead_of_a_second_message():
    tools = _tools()

    assert "two or more photos or videos" in tools["send_album"].description
    assert "depends on WhatsApp" in tools["send_album"].description
    assert "send_album" in tools["send_file"].description
    assert "prepare_upload" in tools["send_album"].description
    assert "caption of send_album or send_file" in tools["send_message"].description
