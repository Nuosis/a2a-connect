"""Connector configuration and sender policy."""

from __future__ import annotations

import os
import subprocess
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

CONFIG_PATH = Path(os.environ.get("A2A_CONNECT_CONFIG", "~/.config/a2a-connect/config.toml")).expanduser()
STATE_DIR = Path(os.environ.get("A2A_CONNECT_STATE", "~/.local/state/a2a-connect")).expanduser()

VALID_MODES = ("interactive", "codex_exec")

TEMPLATE = """# a2a-connect configuration
# Clarity A2A hub
api_base = "https://api.claritycustomsoftware.com"
# Registered agent handle this connector receives messages for
handle = "{handle}"
# Your organization's Clarity API token (starts with clrtok_). Either set it here or give a
# command that prints it, e.g. api_key_command = ["security", "find-generic-password", "-s", "a2a-connect", "-w"]
api_key = "{api_key}"
# Delivery mode:
#   "interactive" (default): store messages in local inbox and notify live harness via MCP/hook
#   "codex_exec": legacy headless mode that auto-answers via `codex exec`
mode = "{mode}"
# Local loopback MCP / HTTP API address
mcp_host = "127.0.0.1"
mcp_port = {mcp_port}
# Emit Claude Code Channel push notifications over MCP SSE when supported
claude_channel = true
# Optional desktop notification on new unread inbound messages
notify_desktop = false
# Optional sender allowlist. Empty = accept all messages Clarity routes to this handle.
# Example:
# [[allowed_senders]]
# handle = "M-CODEX"
# org_id = "9816c057-b5d3-43a2-848f-99365ee6255e"
allowed_senders = []
# Folder used when mode = "codex_exec"
workdir = "{workdir}"
# Codex executable and extra options for mode = "codex_exec"
codex_bin = "codex"
codex_args = []
"""


@dataclass(frozen=True)
class AllowedSender:
    handle: str
    org_id: str | None = None

    def matches(self, from_agent: str, sender_org_id: str | None) -> bool:
        if self.handle and self.handle != "*":
            if from_agent.strip().lower() != self.handle.strip().lower():
                return False
        if self.org_id:
            if (sender_org_id or "").strip().lower() != self.org_id.strip().lower():
                return False
        return True


@dataclass
class Config:
    api_base: str
    handle: str
    api_key: str
    workdir: Path
    mode: str = "interactive"
    mcp_host: str = "127.0.0.1"
    mcp_port: int = 4318
    claude_channel: bool = True
    notify_desktop: bool = False
    allowed_senders: list[AllowedSender] = field(default_factory=list)
    codex_bin: str = "codex"
    codex_args: list[str] = field(default_factory=list)

    @property
    def headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.api_key}", "User-Agent": "a2a-connect/0.2"}

    @property
    def local_base_url(self) -> str:
        host = f"[{self.mcp_host}]" if ":" in self.mcp_host else self.mcp_host
        return f"http://{host}:{self.mcp_port}"

    def is_sender_allowed(self, from_agent: str, sender_org_id: str | None) -> bool:
        if not self.allowed_senders:
            return True
        return any(rule.matches(from_agent, sender_org_id) for rule in self.allowed_senders)


def _parse_allowed_senders(raw: object) -> list[AllowedSender]:
    if not raw:
        return []
    if not isinstance(raw, list):
        raise SystemExit("config: allowed_senders must be a list")
    rules: list[AllowedSender] = []
    for item in raw:
        if isinstance(item, str):
            rules.append(AllowedSender(handle=item.strip()))
        elif isinstance(item, dict):
            handle = str(item.get("handle") or "*").strip()
            org_id = str(item["org_id"]).strip() if item.get("org_id") else None
            rules.append(AllowedSender(handle=handle, org_id=org_id))
        else:
            raise SystemExit("config: each allowed_senders entry must be a string or table")
    return rules


def load_config(path: Path | None = None) -> Config:
    cfg_path = path or Path(os.environ.get("A2A_CONNECT_CONFIG", str(CONFIG_PATH))).expanduser()
    data = tomllib.loads(cfg_path.read_text())
    key = str(data.get("api_key") or "").strip()
    if not key and data.get("api_key_command"):
        key = subprocess.check_output(list(data["api_key_command"])).decode().strip()
    if not key.startswith("clrtok_"):
        raise SystemExit(f"{cfg_path}: api_key must be a Clarity token starting with clrtok_")
    mode = str(data.get("mode") or "interactive").strip()
    if mode not in VALID_MODES:
        raise SystemExit(f"{cfg_path}: mode must be one of {', '.join(VALID_MODES)}")
    mcp_host = str(data.get("mcp_host") or "127.0.0.1").strip()
    if mcp_host not in ("127.0.0.1", "localhost", "::1"):
        raise SystemExit(f"{cfg_path}: mcp_host must be loopback (127.0.0.1, localhost, or ::1)")
    return Config(
        api_base=str(data.get("api_base", "https://api.claritycustomsoftware.com")).rstrip("/"),
        handle=str(data["handle"]).strip(),
        api_key=key,
        workdir=Path(str(data.get("workdir", "~"))).expanduser(),
        mode=mode,
        mcp_host=mcp_host,
        mcp_port=int(data.get("mcp_port", 4318)),
        claude_channel=bool(data.get("claude_channel", True)),
        notify_desktop=bool(data.get("notify_desktop", False)),
        allowed_senders=_parse_allowed_senders(data.get("allowed_senders")),
        codex_bin=str(data.get("codex_bin", "codex")),
        codex_args=[str(a) for a in data.get("codex_args", [])],
    )


def get_state_dir() -> Path:
    return Path(os.environ.get("A2A_CONNECT_STATE", str(STATE_DIR))).expanduser()
