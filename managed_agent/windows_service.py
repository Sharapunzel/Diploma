"""Native Windows Service Control Manager entry point for the bundled agent."""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path

import servicemanager
import win32service
import win32serviceutil

from .installation import default_state_dir
from .runtime import AgentRuntime
from .windows_security import ensure_secure_install_path, secure_state_root

SERVICE_NAME = "DiplomaManagedAgent"


class ManagedAgentService(win32serviceutil.ServiceFramework):
    _svc_name_ = SERVICE_NAME
    _svc_display_name_ = "Diploma Managed Log Agent"
    _svc_description_ = "Manages Fluent Bit inputs and broker-confirmed log delivery."

    def __init__(self, args):
        super().__init__(args)
        self.runtime: AgentRuntime | None = None

    def SvcStop(self) -> None:
        self.ReportServiceStatus(win32service.SERVICE_STOP_PENDING)
        if self.runtime is not None:
            self.runtime.stop_event.set()

    def SvcDoRun(self) -> None:
        ensure_secure_install_path(Path(sys.executable).parent)
        state = default_state_dir()
        secure_state_root(state)
        temporary = state / "tmp"
        secure_state_root(temporary)
        os.environ.update({"TEMP": str(temporary), "TMP": str(temporary),
                           "TMPDIR": str(temporary)})
        logging.basicConfig(filename=str(state / "service.log"), level=logging.INFO,
                            format="%(asctime)s %(levelname)s %(name)s: %(message)s")
        fluent = Path(sys.executable).parent / "fluent-bit" / "bin" / "fluent-bit.exe"
        self.runtime = AgentRuntime(state_dir=state, fluent_bin=fluent)
        try:
            self.runtime.serve()
        finally:
            self.runtime.close()


def run_service() -> None:
    servicemanager.Initialize()
    servicemanager.PrepareToHostSingle(ManagedAgentService)
    servicemanager.StartServiceCtrlDispatcher()
