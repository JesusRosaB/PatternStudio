"""Stopping and resuming a process of a test, as ``docker pause`` does for a container."""

from __future__ import annotations

import signal
import subprocess
import sys


def suspend(process: subprocess.Popen[bytes], *, resume: bool = False) -> None:
    """Stops every thread of ``process`` (or lets them go on), the real interpreter too."""
    if sys.platform == "win32":
        import ctypes

        kernel, ntdll = ctypes.windll.kernel32, ctypes.windll.ntdll
        kernel.OpenProcess.restype = ctypes.c_void_p
        for pid in [process.pid, *children(process.pid)]:
            handle = ctypes.c_void_p(kernel.OpenProcess(0x0800, False, pid))  # SUSPEND_RESUME
            try:
                call = ntdll.NtResumeProcess if resume else ntdll.NtSuspendProcess
                assert call(handle) == 0
            finally:
                kernel.CloseHandle(handle)
    else:
        process.send_signal(signal.SIGCONT if resume else signal.SIGSTOP)


def children(pid: int) -> list[int]:
    """``python.exe`` of a virtual environment on Windows starts the real one, as a child."""
    query = f"(Get-CimInstance Win32_Process -Filter 'ParentProcessId={pid}').ProcessId"
    done = subprocess.run(
        ["powershell", "-NoProfile", "-Command", query], capture_output=True, text=True, check=True
    )
    return [int(line) for line in done.stdout.split()]
