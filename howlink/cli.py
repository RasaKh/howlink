"""Command-line entry point for HOWLINK."""

from __future__ import annotations

import argparse
import ipaddress
import logging
import os
import secrets
import signal
import sys
import threading
from collections.abc import Sequence

from werkzeug.serving import make_server

from .config import apply_cli_overrides, load_config
from .demo import create_dual_demo
from .plugins import AdapterRegistry
from .router import HowlinkCore
from .sandbox import create_sandbox
from .web import create_app

logger = logging.getLogger(__name__)


def _is_loopback_host(host: str) -> bool:
    cleaned = (host or "").strip().strip("[]").lower()
    if cleaned == "localhost":
        return True
    try:
        return ipaddress.ip_address(cleaned).is_loopback
    except ValueError:
        return False


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="howlink",
        description="Unified amateur radio and off-grid communications workbench.",
    )
    parser.add_argument(
        "command",
        nargs="?",
        choices=("serve", "adapters"),
        default="serve",
        help="Optional command: 'serve' (default) or 'adapters' to list registered adapters.",
    )
    parser.add_argument(
        "--sandbox",
        action="store_true",
        help="Run a self-contained ephemeral sandbox with all 9 simulated links.",
    )
    parser.add_argument(
        "--demo",
        action="store_true",
        help="Run the dual-station split-screen demo (ALPHA <-> BRAVO) on /, /alpha/, and /bravo/.",
    )
    parser.add_argument(
        "--config",
        dest="config_path",
        default=None,
        help="Path to TOML or JSON HOWLINK configuration file.",
    )
    parser.add_argument(
        "--data-dir",
        dest="data_dir",
        default=None,
        help="Override data storage directory.",
    )
    parser.add_argument(
        "--host",
        default=None,
        help="Bind host for the web server (default: 127.0.0.1 or config web.host).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=None,
        help="Bind port for the web server (default: 8080 or config web.port).",
    )
    parser.add_argument(
        "--auth-token",
        dest="auth_token",
        default=None,
        help="Bearer/cookie auth token (or set HOWLINK_AUTH_TOKEN).",
    )
    parser.add_argument(
        "--allow-unauthenticated",
        action="store_true",
        help="Allow binding to a non-loopback host without authentication.",
    )
    parser.add_argument(
        "--plugin-module",
        action="append",
        default=[],
        metavar="MOD:CLASS",
        help="Explicitly register an external LinkAdapter class (repeatable).",
    )
    parser.add_argument(
        "--log-level",
        dest="log_level",
        default=None,
        help="Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL).",
    )
    return parser


def _cmd_adapters(plugin_modules: Sequence[str]) -> int:
    registry = AdapterRegistry()
    for spec in plugin_modules:
        try:
            cls = registry.register_module(spec)
            print(f"Loaded plugin: {cls.kind} -> {spec}", file=sys.stderr)
        except Exception as exc:
            print(f"ERROR loading plugin {spec!r}: {exc}", file=sys.stderr)
            return 2

    kinds = registry.available()
    for kind in kinds:
        try:
            cls = registry.resolve(kind)
            display = cls.display_name or cls.__name__
            print(f"{kind:<12} {display:<32} {cls.__module__}:{cls.__name__}")
        except Exception as exc:
            print(f"{kind:<12} <error: {exc}>")
    return 0


def _resolve_auth_token(
    host: str,
    explicit_token: str | None,
    allow_unauthenticated: bool,
) -> str | None:
    token = (explicit_token or os.environ.get("HOWLINK_AUTH_TOKEN") or "").strip() or None
    if not _is_loopback_host(host) and token is None and not allow_unauthenticated:
        token = secrets.token_urlsafe(16)
        print(
            f"WARNING: Binding to non-loopback host {host!r} without --auth-token.\n"
            f"Generated 128-bit auth token: {token}",
            file=sys.stderr,
        )
    return token


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "adapters":
        return _cmd_adapters(args.plugin_module)

    if args.demo and args.sandbox:
        parser.error("--demo and --sandbox cannot be combined")

    cleanup_fn = None
    if args.demo:
        log_level = (args.log_level or "INFO").upper()
        logging.basicConfig(
            level=getattr(logging, log_level, logging.INFO),
            format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        )
        host = args.host or "127.0.0.1"
        port = args.port if args.port is not None else 8080
        auth_token = _resolve_auth_token(host, args.auth_token, args.allow_unauthenticated)
        bundle = create_dual_demo(auto_start=True, auth_token=auth_token)
        wsgi_app = bundle.app
        cleanup_fn = bundle.stop
        mode_label = "DUAL DEMO"
    elif args.sandbox:
        log_level = (args.log_level or "INFO").upper()
        logging.basicConfig(
            level=getattr(logging, log_level, logging.INFO),
            format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        )
        host = args.host or "127.0.0.1"
        port = args.port if args.port is not None else 8080
        auth_token = _resolve_auth_token(host, args.auth_token, args.allow_unauthenticated)
        core = create_sandbox(auto_start=True)
        for spec in args.plugin_module:
            core.registry.register_module(spec)
        wsgi_app = create_app(core, sandbox=True, auth_token=auth_token)
        cleanup_fn = core.stop
        mode_label = "SANDBOX"
    else:
        cfg_path = args.config_path or os.environ.get("HOWLINK_CONFIG") or None
        config = load_config(cfg_path)
        apply_cli_overrides(
            config,
            host=args.host,
            port=args.port,
            data_dir=args.data_dir,
            log_level=args.log_level,
        )
        logging.basicConfig(
            level=getattr(logging, config.log_level, logging.INFO),
            format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        )
        host = config.web.host
        port = config.web.port
        auth_token = _resolve_auth_token(host, args.auth_token, args.allow_unauthenticated)
        core = HowlinkCore.from_config(config, plugin_modules=args.plugin_module)
        core.start()
        wsgi_app = create_app(core, sandbox=False, auth_token=auth_token)
        cleanup_fn = core.stop
        mode_label = "LIVE"

    server = make_server(host, port, wsgi_app, threaded=True)
    bound_host, bound_port = server.server_address[:2]

    shutdown_started = threading.Event()

    def _trigger_shutdown(signum: int, _frame: object) -> None:
        if shutdown_started.is_set():
            return
        shutdown_started.set()
        print(f"\nReceived signal {signum}; shutting down HOWLINK...", file=sys.stderr)
        # Call server.shutdown() on a helper thread so serve_forever() cannot deadlock.
        threading.Thread(target=server.shutdown, daemon=True).start()

    prev_sigint = signal.getsignal(signal.SIGINT)
    prev_sigterm = signal.getsignal(signal.SIGTERM)
    if threading.current_thread() is threading.main_thread():
        signal.signal(signal.SIGINT, _trigger_shutdown)
        signal.signal(signal.SIGTERM, _trigger_shutdown)

    auth_label = "token-auth" if auth_token else "open-loopback"
    if args.demo:
        print(
            f"HOWLINK ({mode_label}, {auth_label}) listening on http://{bound_host}:{bound_port} "
            f"(ALPHA: /alpha/, BRAVO: /bravo/)",
            file=sys.stderr,
        )
    else:
        print(
            f"HOWLINK ({mode_label}, {auth_label}) listening on http://{bound_host}:{bound_port}",
            file=sys.stderr,
        )

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGINT, prev_sigint)
            signal.signal(signal.SIGTERM, prev_sigterm)
        try:
            server.server_close()
        except Exception:
            pass
        if cleanup_fn is not None:
            cleanup_fn()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
