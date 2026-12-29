import asyncio
import json
from pathlib import Path

import pytest
import requests

import main
import whatsapp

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


def _tools():
    return {tool.name: tool for tool in asyncio.run(main.mcp.list_tools())}


def test_album_goes_out_in_one_request_with_its_caption(monkeypatch):
    answer = {"success": True, "message": "Album of 2 sent", "sent": [{"media_path": PATHS[0], "id": "M1"}]}
    calls = _bridge(monkeypatch, _response(200, answer))

    assert main.send_album(CHAT, PATHS, "trip") == answer

    assert len(calls) == 1
    assert calls[0]["url"].endswith("/album")
    assert calls[0]["json"] == {"recipient": CHAT, "media_paths": PATHS, "caption": "trip"}


def test_waits_longer_than_the_bridge_takes_to_answer(monkeypatch):
    calls = _bridge(monkeypatch, _response(200, {"success": True, "message": "ok"}))

    main.send_album(CHAT, PATHS)

    # album.go answers within albumTimeout + albumAnswerMargin.
    assert calls[0]["timeout"] > 12 * 60


def test_partly_sent_album_says_which_files_went_out(monkeypatch):
    answer = {
        "success": False,
        "message": "1 of 3 photos and videos were sent.",
        "sent": [{"media_path": "/outbox/1.jpg", "id": "M1"}],
        "failed": "/outbox/2.jpg",
        "not_sent": ["/outbox/3.jpg"],
    }
    _bridge(monkeypatch, _response(500, answer))

    assert main.send_album(CHAT, ["/outbox/1.jpg", "/outbox/2.jpg", "/outbox/3.jpg"]) == answer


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

    result = main.send_album(CHAT, PATHS)

    assert result["success"] is False
    assert "unknown" in result["message"]
    assert "Check the chat before sending again" in result["message"]
    assert len(calls) == 1


def test_plain_text_refusal_is_reported(monkeypatch):
    _bridge(monkeypatch, _response(404, b"404 page not found"))

    assert main.send_album(CHAT, PATHS) == {"success": False, "message": "Error: HTTP 404 - 404 page not found"}


def test_tool_is_registered_and_listed():
    tools = _tools()

    assert set(tools["send_album"].inputSchema["properties"]) == {"recipient", "media_paths", "caption"}
    assert tools["send_album"].inputSchema["required"] == ["recipient", "media_paths"]
    listed = json.loads((Path(__file__).parents[2] / "server.json").read_text(encoding="utf-8"))["tools"]
    assert "send_album" in [tool["name"] for tool in listed]


def test_descriptions_lead_to_the_caption_instead_of_a_second_message():
    tools = _tools()

    assert "two or more photos or videos" in tools["send_album"].description
    assert "prepare_upload" in tools["send_album"].description
    assert "caption of send_album or send_file" in tools["send_message"].description
