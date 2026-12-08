"""Managed agent service and enrollment command line."""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
from pathlib import Path

import httpx

from . import __version__
from .control import ControlError, enroll
from .installation import default_state_dir
from .state import State


def main() -> None:
    if os.name == "nt" and sys.argv[1:] == ["service"]:
        from .windows_service import run_service
        run_service()
        return
    parser = argparse.ArgumentParser(prog="managed-agent")
    parser.add_argument("--state-dir", type=Path, default=default_state_dir())
    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("version")
    registration = sub.add_parser("enroll")
    registration.add_argument("--server", required=True)
    registration.add_argument("--ca", type=Path)
    sub.add_parser("setup", help="configure HTTPS trust and register this host")
    sub.add_parser("secure-linux-state", help=argparse.SUPPRESS)
    run = sub.add_parser("run")
    run.add_argument("--fluent-bin", type=Path, required=True)
    run.add_argument("--fluent-user", choices=["root"], help=argparse.SUPPRESS)
    run.add_argument("--receiver-port", type=int, default=24224)
    run.add_argument("--poll-interval", type=float, default=5.0)
    reader = sub.add_parser("sample-reader", help=argparse.SUPPRESS)
    reader.add_argument("--source-id", required=True)
    reader.add_argument("--kind", required=True)
    reader.add_argument("--selector", required=True)
    reader.add_argument("--fluent-bin", type=Path)
    reader.add_argument("--probe-dir", type=Path)
    reader.add_argument("--ca-file", type=Path)
    reader.add_argument("--read-from-head", choices=["true", "false"], default="true")
    reader.add_argument("--refresh-interval", type=int, default=1)
    reader.add_argument("--rotate-wait", type=int, default=5)
    reader.add_argument("--interval-sec", type=int, default=1)
    reader.add_argument("--output-file", type=Path)
    check_read = sub.add_parser("check-read", help=argparse.SUPPRESS)
    check_read.add_argument("--selector", type=Path, required=True)
    sub.add_parser("status")
    args = parser.parse_args()
    if (os.name == "nt" and getattr(sys, "frozen", False)
            and args.state_dir.resolve() != default_state_dir().resolve()):
        parser.error("the installed Windows agent keeps state in its installation directory")
    if args.action == "version":
        print(f"managed-agent {__version__}; requires Fluent Bit 5.2.1")
        return
    if os.name == "nt" and getattr(sys, "frozen", False):
        from .windows_security import ensure_secure_install_path
        try:
            ensure_secure_install_path(Path(sys.executable).parent)
        except (OSError, ValueError):
            parser.error("the installation directory or its parents are not protected")
    if args.action == "secure-linux-state":
        if os.name == "nt" or os.geteuid() != 0:
            parser.error("secure-linux-state requires Linux root")
        from .linux_security import secure_state_root
        secure_state_root(args.state_dir)
        return
    if args.action == "setup":
        from .setup import SetupError, run_setup
        if os.name == "nt":
            import ctypes
            if not ctypes.windll.shell32.IsUserAnAdmin():
                parser.error("run setup in a terminal opened as Administrator")
        try:
            if os.name == "nt":
                from .windows_security import secure_state_root
                secure_state_root(args.state_dir)
            try:
                agent_id = run_setup(args.state_dir)
            finally:
                if os.name == "nt":
                    secure_state_root(args.state_dir)
        except SetupError as exc:
            parser.exit(1, f"{exc}\n")
        except (OSError, ValueError):
            parser.exit(1, "Could not protect agent state; repeat setup as Administrator.\n")
        print(f"Агент {agent_id} зарегистрирован.")
        return
    if args.action == "sample-reader":
        from .fluent_config import SourceSpec
        from .sample import collect, collect_tail
        spec = SourceSpec(args.source_id, args.kind, args.selector, "sample",
                          args.read_from_head == "true", args.refresh_interval,
                          args.rotate_wait, args.interval_sec)
        spec.validate(windows=__import__("os").name == "nt")
        if spec.kind in {"file", "glob"} and args.fluent_bin and args.probe_dir and args.ca_file:
            records, content_bytes, reason, matches = collect_tail(
                spec, args.fluent_bin, args.probe_dir, args.ca_file)
        else:
            records, content_bytes, reason = collect(spec)
            matches = []
        data = json.dumps({"records": records, "content_bytes": content_bytes,
                           "reason": reason, "matches": matches}, ensure_ascii=False)
        if args.output_file is None:
            print(data)
        else:
            args.output_file.write_text(data, encoding="utf-8")
        return
    if args.action == "check-read":
        if args.selector.is_dir():
            next(args.selector.iterdir(), None)
        else:
            with args.selector.open("rb") as handle:
                handle.read(1)
        return
    if args.action == "enroll":
        if os.name == "nt":
            import ctypes
            if not ctypes.windll.shell32.IsUserAnAdmin():
                parser.error("run enrollment in a terminal opened as Administrator")
        state = None
        try:
            if os.name == "nt":
                from .windows_security import secure_state_root
                secure_state_root(args.state_dir)
            state = State(args.state_dir / "control.db")
            from .setup import SetupError, prepare_trust
            try:
                ca = prepare_trust(args.state_dir, args.ca)
                agent_id = enroll(state, args.server, ca,
                                  args.state_dir / "control.secret")
            except (SetupError, ControlError, OSError, ValueError,
                    httpx.HTTPError, httpx.InvalidURL):
                parser.exit(1, "Регистрация не подтверждена; "
                            "проверьте адрес, доверие и код и повторите setup.\n")
            print(f"Enrolled agent {agent_id}")
        except (OSError, ValueError):
            parser.exit(1, "Could not protect agent state; repeat setup as Administrator.\n")
        finally:
            try:
                if state is not None:
                    state.close()
            finally:
                if os.name == "nt" and args.state_dir.is_dir():
                    try:
                        from .windows_security import secure_state_root
                        secure_state_root(args.state_dir)
                    except (OSError, ValueError):
                        parser.exit(1, "Could not protect agent state; repeat setup as Administrator.\n")
        return
    if args.action == "status":
        state = State(args.state_dir / "control.db")
        try:
            print(json.dumps({"agent_id": state.get("agent_id"),
                              "revision": state.get("revision", "0"),
                              "sources": [{"source_id": spec.source_id,
                                           "kind": spec.kind, "status": status}
                                          for spec, status, _ in state.sources()]},
                             ensure_ascii=False))
        finally:
            state.close()
        return
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    from .runtime import AgentRuntime
    runtime = AgentRuntime(state_dir=args.state_dir, fluent_bin=args.fluent_bin,
                           receiver_port=args.receiver_port,
                           fluent_user=args.fluent_user)

    def stop(_signum: int, _frame: object) -> None:
        runtime.stop_event.set()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        if not 0.2 <= args.poll_interval <= 60:
            parser.error("--poll-interval must be between 0.2 and 60 seconds")
        runtime.serve(poll_interval=args.poll_interval)
    finally:
        runtime.close()


if __name__ == "__main__":
    main()
