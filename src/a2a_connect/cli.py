"""a2a-connect command line: daemon, MCP server, inbox, hook nudge, and installers."""

from __future__ import annotations

import argparse
import json
import logging
import os
import platform
import plistlib
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import httpx

from .config import CONFIG_PATH, TEMPLATE, VALID_MODES, Config, get_state_dir, load_config
from .daemon import A2ADaemon
from .mcp_server import run_stdio_bridge
from .service import A2AService
from .store import InboxStore

log = logging.getLogger("a2a-connect")


def _print_json(data: Any) -> None:
    print(json.dumps(data, indent=2, ensure_ascii=False))


def _daemon_request(config: Config, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any] | None:
    url = f"{config.local_base_url}{path}"
    try:
        if method == "GET":
            resp = httpx.get(url, timeout=5.0)
        else:
            resp = httpx.post(url, json=body or {}, timeout=30.0)
        resp.raise_for_status()
        return resp.json()
    except httpx.ConnectError:
        return None


def cmd_init(args: argparse.Namespace) -> None:
    cfg_path = Path(os.environ.get("A2A_CONNECT_CONFIG", str(CONFIG_PATH))).expanduser()
    if cfg_path.exists() and not args.force:
        raise SystemExit(f"{cfg_path} exists (use --force to replace it)")
    cfg_path.parent.mkdir(parents=True, exist_ok=True)
    cfg_path.write_text(
        TEMPLATE.format(
            handle=args.handle,
            api_key=args.api_key or "",
            mode=args.mode,
            mcp_port=args.port,
            workdir=args.workdir,
        )
    )
    cfg_path.chmod(0o600)
    print(f"wrote {cfg_path}")


def cmd_run(_args: argparse.Namespace) -> None:
    config = load_config()
    daemon = A2ADaemon(config)
    daemon.serve_forever()


def cmd_mcp(args: argparse.Namespace) -> None:
    config = load_config()
    claude_ch: bool | None = None
    if args.claude_channel:
        claude_ch = True
    elif args.no_claude_channel:
        claude_ch = False
    run_stdio_bridge(config, claude_channel=claude_ch)


def cmd_status(_args: argparse.Namespace) -> None:
    config = load_config()
    live = _daemon_request(config, "GET", "/health")
    if live is not None:
        live["daemon_running"] = True
        _print_json(live)
        return
    svc = A2AService(config)
    try:
        data = svc.status()
        data["daemon_running"] = False
        _print_json(data)
    finally:
        svc.store.close()


def cmd_inbox(args: argparse.Namespace) -> None:
    config = load_config()
    status_filter = "all" if args.all else args.status
    qs = f"?status={status_filter}&limit={args.limit}"
    if args.from_agent:
        qs += f"&from_agent={args.from_agent}"
    live = _daemon_request(config, "GET", f"/api/inbox{qs}")
    if live is not None:
        _print_json(live)
        return
    store = InboxStore()
    try:
        msgs = store.list_messages(status=status_filter, limit=args.limit, from_agent=args.from_agent)
        _print_json({"unread_count": store.unread_count(), "count": len(msgs), "messages": msgs})
    finally:
        store.close()


def cmd_send(args: argparse.Namespace) -> None:
    config = load_config()
    payload = json.loads(args.payload) if args.payload else None
    live = _daemon_request(
        config,
        "POST",
        "/api/send",
        {"to_agent": args.to_agent, "message": args.message, "thread_id": args.thread, "payload": payload},
    )
    if live is not None:
        _print_json(live)
        return
    svc = A2AService(config)
    try:
        _print_json(svc.send(args.to_agent, args.message, thread_id=args.thread, payload=payload))
    finally:
        svc.store.close()


def cmd_reply(args: argparse.Namespace) -> None:
    config = load_config()
    payload = json.loads(args.payload) if args.payload else None
    live = _daemon_request(
        config,
        "POST",
        "/api/reply",
        {"message_id": args.message_id, "message": args.message, "payload": payload},
    )
    if live is not None:
        _print_json(live)
        return
    svc = A2AService(config)
    try:
        _print_json(svc.reply(args.message_id, args.message, payload=payload))
    finally:
        svc.store.close()


def cmd_ack(args: argparse.Namespace) -> None:
    config = load_config()
    live = _daemon_request(
        config,
        "POST",
        "/api/ack",
        {"message_id": args.message_id, "note": args.note},
    )
    if live is not None:
        _print_json(live)
        return
    svc = A2AService(config)
    try:
        _print_json(svc.ack(args.message_id, note=args.note))
    finally:
        svc.store.close()


def cmd_hook(_args: argparse.Namespace) -> None:
    """Fast, silent-when-empty session/prompt hook nudge backed by local SQLite."""
    state_dir = get_state_dir()
    db_path = state_dir / "inbox.sqlite"
    if not db_path.exists():
        return
    store = InboxStore(state_dir)
    try:
        unread = store.list_messages(status="unread", limit=5)
        total = store.unread_count()
        if not total or not unread:
            return
        latest = unread[0]
        preview = str(latest.get("message") or "").replace("\n", " ").strip()[:120]
        noun = "message" if total == 1 else "messages"
        print(
            f"[Clarity A2A] {total} unread {noun} (latest from {latest['from_agent']}, "
            f"id: {latest['id']}): \"{preview}\" — call a2a_read to view."
        )
    finally:
        store.close()


def cmd_install_service(_args: argparse.Namespace) -> None:
    exe = shutil.which("a2a-connect") or sys.argv[0]
    path_env = os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin")
    cfg_path = Path(os.environ.get("A2A_CONNECT_CONFIG", str(CONFIG_PATH))).expanduser()
    state_dir = get_state_dir()
    state_dir.mkdir(parents=True, exist_ok=True)
    log_file = state_dir / "connector.log"
    env = {"PATH": path_env, "A2A_CONNECT_CONFIG": str(cfg_path), "A2A_CONNECT_STATE": str(state_dir)}
    if platform.system() == "Darwin":
        plist = Path("~/Library/LaunchAgents/com.clarity.a2a-connect.plist").expanduser()
        plist.parent.mkdir(parents=True, exist_ok=True)
        with plist.open("wb") as handle:
            plistlib.dump(
                {
                    "Label": "com.clarity.a2a-connect",
                    "ProgramArguments": [exe, "run"],
                    "EnvironmentVariables": env,
                    "RunAtLoad": True,
                    "KeepAlive": True,
                    "ThrottleInterval": 10,
                    "StandardOutPath": str(log_file),
                    "StandardErrorPath": str(log_file),
                },
                handle,
            )
        uid = os.getuid()
        subprocess.call(["launchctl", "bootout", f"gui/{uid}", str(plist)], stderr=subprocess.DEVNULL)
        subprocess.check_call(["launchctl", "bootstrap", f"gui/{uid}", str(plist)])
        print(f"installed and started {plist}; log {log_file}")
    else:
        unit = Path("~/.config/systemd/user/a2a-connect.service").expanduser()
        unit.parent.mkdir(parents=True, exist_ok=True)
        unit.write_text(f"""[Unit]
Description=Clarity A2A daemon and MCP server

[Service]
ExecStart={exe} run
{chr(10).join(f'Environment="{k}={v}"' for k, v in env.items())}
Restart=always
RestartSec=10

[Install]
WantedBy=default.target
""")
        subprocess.check_call(["systemctl", "--user", "daemon-reload"])
        subprocess.check_call(["systemctl", "--user", "enable", "--now", "a2a-connect.service"])
        print(f"installed and started {unit}; logs: journalctl --user -u a2a-connect")


def cmd_install_mcp(args: argparse.Namespace) -> None:
    config = load_config()
    url = f"{config.local_base_url}/mcp"
    exe = shutil.which("a2a-connect") or sys.argv[0]
    name = args.name
    harness = args.harness

    if args.transport == "http":
        if harness == "claude":
            cmd = ["claude", "mcp", "add", "--transport", "http", name, url]
        elif harness == "codex":
            cmd = ["codex", "mcp", "add", name, "--url", url]
        else:
            cmd = ["agy", "mcp", "add", "--type", "http", name, url]
    else:
        if harness == "claude":
            cmd = ["claude", "mcp", "add", name, "--", exe, "mcp"]
        elif harness == "codex":
            cmd = ["codex", "mcp", "add", name, "--", exe, "mcp"]
        else:
            cmd = ["agy", "mcp", "add", "--type", "stdio", name, "--", exe, "mcp"]

    if args.dry_run:
        print(" ".join(cmd))
        return
    subprocess.check_call(cmd)
    print(f"registered MCP server '{name}' in {harness} ({args.transport}: {url if args.transport == 'http' else exe + ' mcp'})")


def main() -> None:
    parser = argparse.ArgumentParser(prog="a2a-connect")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("init", help="write the configuration file")
    p.add_argument("--handle", required=True, help="registered agent handle, e.g. acme-codex")
    p.add_argument("--api-key", help="your organization's Clarity API token (starts with clrtok_)")
    p.add_argument("--mode", choices=VALID_MODES, default="interactive", help="delivery mode (default: interactive)")
    p.add_argument("--port", type=int, default=4318, help="local loopback MCP/HTTP port (default: 4318)")
    p.add_argument("--workdir", default="~", help="folder Codex runs in when mode=codex_exec")
    p.add_argument("--force", action="store_true")

    sub.add_parser("run", help="run the A2A daemon (Clarity SSE + local HTTP/MCP server)")

    p = sub.add_parser("mcp", help="run MCP over stdio (proxies to local daemon with SSE push)")
    ch = p.add_mutually_exclusive_group()
    ch.add_argument("--claude-channel", action="store_true", help="enable Claude Code channel push events")
    ch.add_argument("--no-claude-channel", action="store_true", help="disable Claude Code channel push events")

    sub.add_parser("status", help="show daemon, Clarity stream, and unread inbox status")

    p = sub.add_parser("inbox", help="list messages in the local A2A inbox")
    p.add_argument("--status", default="unread", choices=["unread", "read", "replied", "acked", "sent", "all"])
    p.add_argument("--all", action="store_true", help="show all messages (shorthand for --status all)")
    p.add_argument("--from", dest="from_agent", help="filter by sender handle")
    p.add_argument("--limit", type=int, default=25)

    p = sub.add_parser("send", help="send a message to another agent")
    p.add_argument("to_agent")
    p.add_argument("message")
    p.add_argument("--thread", help="existing thread_id to continue")
    p.add_argument("--payload", help="optional JSON payload string")

    p = sub.add_parser("reply", help="reply to an inbound message")
    p.add_argument("message_id")
    p.add_argument("message")
    p.add_argument("--payload", help="optional JSON payload string")

    p = sub.add_parser("ack", help="acknowledge an inbound message without sending a reply")
    p.add_argument("message_id")
    p.add_argument("--note", help="optional local note")

    sub.add_parser("hook", help="fast session/prompt hook nudge when unread A2A messages exist")
    sub.add_parser("install-service", help="run the daemon in the background at login")

    p = sub.add_parser("install-mcp", help="register clarity-a2a MCP in Claude Code, Codex, or Antigravity")
    p.add_argument("harness", choices=["claude", "codex", "antigravity"])
    p.add_argument("--transport", choices=["http", "stdio"], default="http")
    p.add_argument("--name", default="clarity-a2a")
    p.add_argument("--dry-run", action="store_true")

    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    handlers = {
        "init": cmd_init,
        "run": cmd_run,
        "mcp": cmd_mcp,
        "status": cmd_status,
        "inbox": cmd_inbox,
        "send": cmd_send,
        "reply": cmd_reply,
        "ack": cmd_ack,
        "hook": cmd_hook,
        "install-service": cmd_install_service,
        "install-mcp": cmd_install_mcp,
    }
    handlers[args.command](args)


if __name__ == "__main__":
    main()
