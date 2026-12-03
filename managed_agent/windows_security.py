"""Windows service ACLs and Fluent Bit child process isolation.

The service owns control and HTTPS ingest secrets as LocalSystem. Fluent Bit runs in
one dedicated LocalService logon session. Its logon SID, not the shared
LocalService account SID, grants access to source state and the Forward key.
"""

from __future__ import annotations

import msvcrt
import os
import stat
import subprocess
from pathlib import Path
from typing import BinaryIO

import ntsecuritycon
import win32api
import win32con
import win32event
import win32job
import win32process
import win32security

SYSTEM = "S-1-5-18"
ADMINISTRATORS = "S-1-5-32-544"
LOCAL_SERVICE = "S-1-5-19"
INHERIT = (win32security.OBJECT_INHERIT_ACE |
           win32security.CONTAINER_INHERIT_ACE)


def _acl(path: Path, *, restricted_sid: str | None = None,
         traverse: bool = False) -> None:
    acl = win32security.ACL()
    for name in (SYSTEM, ADMINISTRATORS):
        acl.AddAccessAllowedAceEx(win32security.ACL_REVISION, INHERIT,
                                  ntsecuritycon.FILE_ALL_ACCESS,
                                  win32security.ConvertStringSidToSid(name))
    if traverse:
        acl.AddAccessAllowedAceEx(win32security.ACL_REVISION, 0,
                                  ntsecuritycon.FILE_TRAVERSE,
                                  win32security.ConvertStringSidToSid(LOCAL_SERVICE))
    if restricted_sid:
        acl.AddAccessAllowedAceEx(win32security.ACL_REVISION, INHERIT,
                                  ntsecuritycon.FILE_ALL_ACCESS,
                                  win32security.ConvertStringSidToSid(restricted_sid))
    win32security.SetNamedSecurityInfo(
        str(path), win32security.SE_FILE_OBJECT,
        win32security.DACL_SECURITY_INFORMATION |
        win32security.PROTECTED_DACL_SECURITY_INFORMATION,
        None, None, acl, None)


def secure_state_root(path: Path) -> None:
    if os.name != "nt":
        raise RuntimeError("Windows ACL requested on another platform")
    path.mkdir(parents=True, exist_ok=True)
    _acl(path, traverse=True)


class ChildIdentity:
    def __init__(self, token, sid: str, job):
        self.token = token
        self.sid = sid
        self.job = job

    def close(self) -> None:
        self.job.Close()
        self.token.Close()


def ensure_restricted_sid(state_dir: Path, fluent_root: Path) -> ChildIdentity:
    del state_dir
    token = win32security.LogonUser("LocalService", "NT AUTHORITY", "",
                                   win32con.LOGON32_LOGON_SERVICE,
                                   win32con.LOGON32_PROVIDER_DEFAULT)
    job = None
    try:
        logon_sids = [win32security.ConvertSidToStringSid(sid)
                      for sid, attributes in win32security.GetTokenInformation(
                          token, win32security.TokenGroups)
                      if (attributes & 0xC0000000) == 0xC0000000]
        if len(logon_sids) != 1:
            raise RuntimeError("unique Fluent Bit logon SID unavailable")
        job = win32job.CreateJobObject(None, "")
        limits = win32job.QueryInformationJobObject(
            job, win32job.JobObjectExtendedLimitInformation)
        limits["BasicLimitInformation"]["LimitFlags"] |= \
            win32job.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        win32job.SetInformationJobObject(
            job, win32job.JobObjectExtendedLimitInformation, limits)
        _acl(fluent_root, restricted_sid=logon_sids[0])
        return ChildIdentity(token, logon_sids[0], job)
    except Exception:
        if job is not None:
            job.Close()
        token.Close()
        raise


def secure_source_directory(path: Path, sid: str) -> None:
    pending = [path]
    while pending:
        current = pending.pop()
        if os.lstat(current).st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT:
            raise ValueError("reparse point in Fluent Bit state")
        _acl(current, restricted_sid=sid)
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
            process, thread, pid, _ = win32process.CreateProcessAsUser(
                identity.token, command[0], subprocess.list2cmdline(command),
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
