"""Protect installed agent state and keep every service child in one kill-on-close job.

The service and all children run as LocalSystem. Source directories remain
separate, and only SYSTEM and Administrators can read or change agent state.
"""

from __future__ import annotations

import msvcrt
import os
import stat
import subprocess
import winreg
from pathlib import Path
from typing import BinaryIO

import ntsecuritycon
import pywintypes
import win32api
import win32con
import win32event
import win32job
import win32process
import win32security

SYSTEM = "S-1-5-18"
ADMINISTRATORS = "S-1-5-32-544"
TRUSTED_INSTALLER = (
    "S-1-5-80-956008885-3418522649-1831038044-1853292631-2271478464"
)
TRUSTED_OWNERS = {SYSTEM, ADMINISTRATORS, TRUSTED_INSTALLER}
INHERIT = (win32security.OBJECT_INHERIT_ACE |
           win32security.CONTAINER_INHERIT_ACE)


def _program_files() -> Path:
    with winreg.OpenKey(
        winreg.HKEY_LOCAL_MACHINE,
        r"SOFTWARE\Microsoft\Windows\CurrentVersion",
        0,
        winreg.KEY_READ | winreg.KEY_WOW64_64KEY,
    ) as key:
        directory, _ = winreg.QueryValueEx(key, "ProgramFilesDir")
    result = Path(os.path.expandvars(directory))
    if not result.is_absolute():
        raise ValueError("Program Files path is not absolute")
    return result


def _reject_reparse_ancestors(path: Path) -> None:
    current = path
    while True:
        if os.lstat(current).st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT:
            raise ValueError("installation path has a reparse point")
        if current == current.parent:
            break
        current = current.parent


def _check_protected_directory(path: Path, *, inside_program_files: bool) -> None:
    if os.lstat(path).st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT:
        raise ValueError("installation directory has a reparse point")
    security = win32security.GetNamedSecurityInfo(
        str(path), win32security.SE_FILE_OBJECT,
        win32security.OWNER_SECURITY_INFORMATION |
        win32security.DACL_SECURITY_INFORMATION,
    )
    owner = win32security.ConvertSidToStringSid(
        security.GetSecurityDescriptorOwner()
    )
    if owner not in TRUSTED_OWNERS:
        raise ValueError("installation directory has an untrusted owner")
    acl = security.GetSecurityDescriptorDacl()
    if acl is None:
        raise ValueError("installation directory has no access restrictions")
    replace_rights = (
        win32con.DELETE | win32con.WRITE_DAC | win32con.WRITE_OWNER |
        ntsecuritycon.FILE_DELETE_CHILD | win32con.GENERIC_ALL
    )
    create_rights = (
        ntsecuritycon.FILE_ADD_FILE | ntsecuritycon.FILE_ADD_SUBDIRECTORY |
        win32con.GENERIC_WRITE
    ) if inside_program_files else 0
    dangerous = replace_rights | create_rights
    for index in range(acl.GetAceCount()):
        ace = acl.GetAce(index)
        ace_type, flags = ace[0]
        if flags & win32security.INHERIT_ONLY_ACE:
            continue
        if ace_type in (win32security.ACCESS_DENIED_ACE_TYPE,
                        win32security.ACCESS_DENIED_OBJECT_ACE_TYPE):
            continue
        if ace_type not in (win32security.ACCESS_ALLOWED_ACE_TYPE,
                            win32security.ACCESS_ALLOWED_OBJECT_ACE_TYPE):
            raise ValueError("installation directory has an unsupported access rule")
        sid = win32security.ConvertSidToStringSid(ace[-1])
        if sid not in TRUSTED_OWNERS and (ace[1] & 0xFFFFFFFF) & dangerous:
            raise ValueError("installation directory grants write access to users")


def ensure_secure_install_path(install_dir: Path) -> None:
    """Reject folders that users could replace despite a protected leaf ACL."""
    if os.name != "nt":
        raise RuntimeError("Windows installation path check on another platform")
    try:
        program_files = _program_files()
        chosen = install_dir.absolute()
        if ".." in chosen.parts or ".." in program_files.parts:
            raise ValueError("installation path cannot contain parent traversal")
        _reject_reparse_ancestors(chosen)
        _reject_reparse_ancestors(program_files)
        chosen = chosen.resolve(strict=True)
        program_files = program_files.resolve(strict=True)
        try:
            relative = chosen.relative_to(program_files)
        except ValueError as exc:
            raise ValueError("installation directory must be inside Program Files") from exc
        if not relative.parts:
            raise ValueError("installation directory must be inside Program Files")
        if not chosen.is_dir():
            raise ValueError("installation directory is missing")
        current = chosen
        while True:
            _check_protected_directory(current, inside_program_files=True)
            if current == program_files:
                break
            current = current.parent
        current = program_files.parent
        while current != current.parent:
            _check_protected_directory(current, inside_program_files=False)
            current = current.parent
        _check_protected_directory(current, inside_program_files=False)
    except pywintypes.error as exc:
        raise ValueError("cannot verify installation directory permissions") from exc


def _acl(path: Path) -> None:
    process_token = win32security.OpenProcessToken(win32api.GetCurrentProcess(),
                                                  win32con.TOKEN_QUERY)
    try:
        current_sid, _ = win32security.GetTokenInformation(
            process_token, win32security.TokenUser)
    finally:
        process_token.Close()
    owner_sid = (win32security.ConvertStringSidToSid(SYSTEM)
                 if win32security.ConvertSidToStringSid(current_sid) == SYSTEM else
                 win32security.ConvertStringSidToSid(ADMINISTRATORS))
    acl = win32security.ACL()
    for name in (SYSTEM, ADMINISTRATORS):
        acl.AddAccessAllowedAceEx(win32security.ACL_REVISION, INHERIT,
                                  ntsecuritycon.FILE_ALL_ACCESS,
                                  win32security.ConvertStringSidToSid(name))
    win32security.SetNamedSecurityInfo(
        str(path), win32security.SE_FILE_OBJECT,
        win32security.OWNER_SECURITY_INFORMATION |
        win32security.DACL_SECURITY_INFORMATION |
        win32security.PROTECTED_DACL_SECURITY_INFORMATION,
        owner_sid, None, acl, None)


def secure_state_root(path: Path) -> None:
    if os.name != "nt":
        raise RuntimeError("Windows ACL requested on another platform")
    path.mkdir(parents=True, exist_ok=True)
    try:
        secure_source_directory(path, SYSTEM)
    except pywintypes.error as exc:
        raise OSError("cannot protect agent state") from exc


class ChildIdentity:
    def __init__(self, job):
        self.sid = SYSTEM
        self.job = job

    def close(self) -> None:
        self.job.Close()


def ensure_restricted_sid(state_dir: Path, fluent_root: Path) -> ChildIdentity:
    del state_dir
    process_token = win32security.OpenProcessToken(win32api.GetCurrentProcess(),
                                                  win32con.TOKEN_QUERY)
    try:
        sid, _ = win32security.GetTokenInformation(process_token,
                                                   win32security.TokenUser)
        if win32security.ConvertSidToStringSid(sid) != SYSTEM:
            raise RuntimeError("Windows agent children require LocalSystem service")
    finally:
        process_token.Close()
    job = None
    try:
        job = win32job.CreateJobObject(None, "")
        limits = win32job.QueryInformationJobObject(
            job, win32job.JobObjectExtendedLimitInformation)
        limits["BasicLimitInformation"]["LimitFlags"] |= \
            win32job.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        win32job.SetInformationJobObject(
            job, win32job.JobObjectExtendedLimitInformation, limits)
        secure_source_directory(fluent_root, SYSTEM)
        return ChildIdentity(job)
    except Exception:
        if job is not None:
            job.Close()
        raise


def secure_source_directory(path: Path, sid: str) -> None:
    if sid != SYSTEM:
        raise ValueError("only LocalSystem may own agent child state")
    pending = [path]
    while pending:
        current = pending.pop()
        metadata = os.lstat(current)
        if metadata.st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT:
            # Windows AF_UNIX sockets are non-redirecting reparse points. The
            # service keeps live sockets beneath its private state root; they
            # cannot be re-ACL'd while open and need no traversal.
            if getattr(metadata, "st_reparse_tag", None) == 0x80000023:
                continue
            raise ValueError("reparse point in Fluent Bit state")
        _acl(current)
        if current.is_dir():
            with os.scandir(current) as children:
                pending.extend(Path(entry.path) for entry in children)


class RestrictedProcess:
    def __init__(self, process, pid: int, command: list[str]):
        self.handle = process
        self.pid = pid
        self.command = command

    def poll(self) -> int | None:
        code = win32process.GetExitCodeProcess(self.handle)
        return None if code == win32con.STILL_ACTIVE else code

    def wait(self, timeout: float | None = None) -> int:
        milliseconds = win32event.INFINITE if timeout is None else int(timeout * 1000)
        if win32event.WaitForSingleObject(self.handle, milliseconds) == win32event.WAIT_TIMEOUT:
            raise subprocess.TimeoutExpired(self.command, timeout)
        return win32process.GetExitCodeProcess(self.handle)

    def terminate(self) -> None:
        if self.poll() is None:
            win32api.TerminateProcess(self.handle, 1)

    kill = terminate

    def close(self) -> None:
        self.handle.Close()


def start_restricted(command: list[str], identity: ChildIdentity,
                     output: BinaryIO) -> RestrictedProcess:
    if not isinstance(identity, ChildIdentity):
        raise TypeError("unexpected Fluent Bit process identity")
    with open(os.devnull, "rb") as null:
        output_handle = msvcrt.get_osfhandle(output.fileno())
        input_handle = msvcrt.get_osfhandle(null.fileno())
        os.set_handle_inheritable(output_handle, True)
        os.set_handle_inheritable(input_handle, True)
        startup = win32process.STARTUPINFO()
        startup.dwFlags = win32process.STARTF_USESTDHANDLES
        startup.hStdInput = input_handle
        startup.hStdOutput = output_handle
        startup.hStdError = output_handle
        try:
            process, thread, pid, _ = win32process.CreateProcess(
                command[0], subprocess.list2cmdline(command),
                None, None, True,
                win32process.CREATE_NO_WINDOW | win32process.CREATE_SUSPENDED,
                None, str(Path(command[0]).parent), startup)
            try:
                win32job.AssignProcessToJobObject(identity.job, process)
                win32process.ResumeThread(thread)
            except Exception:
                win32api.TerminateProcess(process, 1)
                process.Close()
                raise
            finally:
                thread.Close()
            return RestrictedProcess(process, pid, command)
        finally:
            os.set_handle_inheritable(output_handle, False)
            os.set_handle_inheritable(input_handle, False)
