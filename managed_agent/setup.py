"""Interactive first registration with a protected local HTTPS trust copy."""

from __future__ import annotations

import hashlib
import os
import sqlite3
import ssl
import sys
from pathlib import Path

import httpx

from .control import ControlError, _client, enroll
from .state import State, private_directory, private_file


class SetupError(RuntimeError):
    """A safe, actionable setup failure for the installed CLI."""


def prepare_trust(state_dir: Path, ca: Path | None) -> Path | None:
    """Copy a selected public CA into private agent state before enrollment."""
    if ca is None:
        return None
    try:
        if state_dir.is_symlink() or not state_dir.is_dir():
            raise SetupError("Каталог состояния агента должен быть защищённым каталогом")
        if not ca.is_file() or ca.stat().st_size > 1024 * 1024:
            raise SetupError("Укажите существующий CA PEM размером не более 1 МиБ")
        data = ca.read_bytes()
        if not data or len(data) > 1024 * 1024:
            raise SetupError("Укажите существующий CA PEM размером не более 1 МиБ")
    except OSError as exc:
        raise SetupError("Не удалось прочитать файл CA; проверьте доступ и повторите setup") from exc
    try:
        ssl.create_default_context(cadata=data.decode("ascii"))
    except (UnicodeDecodeError, ssl.SSLError) as exc:
        raise SetupError("Файл доверия не содержит пригодный CA PEM") from exc
    digest = hashlib.sha256(data).hexdigest()
    destination = state_dir / f"server-ca-{digest}.pem"
    try:
        private_file(destination, data, prepare_parent=False)
    except OSError as exc:
        raise SetupError("Не удалось сохранить копию CA; проверьте права и повторите setup") from exc
    return destination


def run_setup(state_dir: Path) -> str:
    """Prompt locally; the one-time code is read only by getpass in enroll()."""
    if os.name != "nt" and os.geteuid() != 0:
        raise SetupError("Запустите setup с правами root")
    if not sys.stdin.isatty():
        raise SetupError("Запустите setup в интерактивном терминале для скрытого ввода кода")
    try:
        server = input("HTTPS-адрес приложения: ").strip()
    except EOFError as exc:
        raise SetupError("Ввод прерван; повторите managed-agent setup") from exc
    try:
        with _client(server, None):
            pass
    except (ValueError, httpx.InvalidURL) as exc:
        raise SetupError("Нужен HTTPS-адрес приложения без пути и учётных данных") from exc
    try:
        trust = input("Доверие сертификату [1 — системное, 2 — CA PEM]: ").strip()
    except EOFError as exc:
        raise SetupError("Ввод прерван; повторите managed-agent setup") from exc
    if trust == "1":
        ca = None
    elif trust == "2":
        try:
            ca = Path(input("Путь к файлу CA PEM: ").strip()).expanduser()
        except EOFError as exc:
            raise SetupError("Ввод прерван; повторите managed-agent setup") from exc
    else:
        raise SetupError("Выберите 1 или 2 и повторите setup")
    if state_dir.is_symlink():
        raise SetupError("Каталог состояния агента не может быть ссылкой")
    try:
        if os.name == "nt":
            from .windows_security import secure_state_root
            secure_state_root(state_dir)
        else:
            private_directory(state_dir)
        state = State(state_dir / "control.db")
    except (OSError, sqlite3.Error) as exc:
        raise SetupError("Не удалось открыть защищённое состояние агента; повторите setup с правами администратора") from exc
    try:
        if state.get("registration_status") == "complete" and state.get("agent_id"):
            raise SetupError("Агент уже зарегистрирован; для другого сервера нужен новый агент")
        trusted_ca = prepare_trust(state_dir, ca)
        try:
            return enroll(state, server, trusted_ca, state_dir / "control.secret")
        except (ControlError, OSError, ValueError, EOFError,
                httpx.HTTPError, httpx.InvalidURL) as exc:
            raise SetupError(
                "Регистрация не подтверждена. Проверьте адрес, доверие и код; "
                "повторите managed-agent setup"
            ) from exc
    finally:
        state.close()
