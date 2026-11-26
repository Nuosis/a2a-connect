"""Talk to Clarity's A2A hub: the message stream, status updates, sends and replies."""

from __future__ import annotations

import json
import uuid
from collections.abc import Iterator
from typing import Any

import httpx

from .config import Config


def stream(config: Config) -> Iterator[tuple[str, dict[str, Any]]]:
    """Yield (event, data) from the agent's Server-Sent Events stream."""
    url = f"{config.api_base}/agent/agent_messages/stream"
    timeout = httpx.Timeout(connect=15.0, read=60.0, write=15.0, pool=15.0)  # server pings every 15 s
    with httpx.stream("GET", url, params={"to_agent": config.handle}, headers=config.headers, timeout=timeout) as response:
        if response.status_code != 200:
            raise RuntimeError(f"stream refused: {response.status_code} {response.read()[:300]!r}")
        event, data = "message", []
        for line in response.iter_lines():
            if line == "":
                if data:
                    try:
                        yield event, json.loads("\n".join(data))
                    except ValueError:
                        pass
                event, data = "message", []
            elif line.startswith(":"):
                continue
            elif line.startswith("event:"):
                event = line[6:].strip()
            elif line.startswith("data:"):
                data.append(line[5:].lstrip())


def _post(config: Config, path: str, body: dict[str, Any]) -> dict[str, Any]:
    response = httpx.post(f"{config.api_base}{path}", json=body, headers=config.headers, timeout=30.0)
    response.raise_for_status()
    data = response.json()
    return data.get("data", data) if isinstance(data, dict) else {"result": data}


def set_status(
    config: Config,
    message_id: str,
    status: str,
    error: str | None = None,
    delivery_status: str | None = None,
) -> None:
    body: dict[str, Any] = {
        "id": message_id,
        "status": status,
        "delivery_status": delivery_status or status,
    }
    if error:
        body["last_error"] = error[:500]
    _post(config, "/agent/agent_messages/id/status", body)


def reply(
    config: Config,
    message_id: str,
    text: str,
    *,
    payload: Any = None,
    metadata: dict[str, Any] | None = None,
    idempotency_key: str | None = None,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "id": message_id,
        "from_agent": config.handle,
        "message": text,
        "idempotency_key": idempotency_key or f"a2a-connect:{message_id}",
    }
    if payload is not None:
        body["payload"] = payload
    if metadata is not None:
        body["metadata"] = metadata
    return _post(config, "/agent/agent_messages/reply", body)


def send(
    config: Config,
    to_agent: str,
    text: str,
    *,
    session_id: str | None = None,
    thread_id: str | None = None,
    payload: Any = None,
    metadata: dict[str, Any] | None = None,
    idempotency_key: str | None = None,
) -> dict[str, Any]:
    sid = session_id or thread_id or f"a2a-connect:{uuid.uuid4()}"
    body: dict[str, Any] = {
        "session_id": sid,
        "from_agent": config.handle,
        "to_agent": to_agent,
        "message": text,
    }
    if thread_id:
        body["thread_id"] = thread_id
    if payload is not None:
        body["payload"] = payload
    if metadata is not None:
        body["metadata"] = metadata
    if idempotency_key:
        body["idempotency_key"] = idempotency_key
    return _post(config, "/agent/agent_messages", body)
