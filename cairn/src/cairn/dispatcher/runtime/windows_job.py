from __future__ import annotations

import ctypes
from ctypes import wintypes
import os
import subprocess
import time
from typing import Any


JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000
JOB_OBJECT_BASIC_ACCOUNTING_INFORMATION = 1
JOB_OBJECT_EXTENDED_LIMIT_INFORMATION = 9


class _IoCounters(ctypes.Structure):
    _fields_ = [
        ("ReadOperationCount", ctypes.c_ulonglong),
        ("WriteOperationCount", ctypes.c_ulonglong),
        ("OtherOperationCount", ctypes.c_ulonglong),
        ("ReadTransferCount", ctypes.c_ulonglong),
        ("WriteTransferCount", ctypes.c_ulonglong),
        ("OtherTransferCount", ctypes.c_ulonglong),
    ]


class _BasicLimitInformation(ctypes.Structure):
    _fields_ = [
        ("PerProcessUserTimeLimit", ctypes.c_longlong),
        ("PerJobUserTimeLimit", ctypes.c_longlong),
        ("LimitFlags", wintypes.DWORD),
        ("MinimumWorkingSetSize", ctypes.c_size_t),
        ("MaximumWorkingSetSize", ctypes.c_size_t),
        ("ActiveProcessLimit", wintypes.DWORD),
        ("Affinity", ctypes.c_size_t),
        ("PriorityClass", wintypes.DWORD),
        ("SchedulingClass", wintypes.DWORD),
    ]


class _ExtendedLimitInformation(ctypes.Structure):
    _fields_ = [
        ("BasicLimitInformation", _BasicLimitInformation),
        ("IoInfo", _IoCounters),
        ("ProcessMemoryLimit", ctypes.c_size_t),
        ("JobMemoryLimit", ctypes.c_size_t),
        ("PeakProcessMemoryUsed", ctypes.c_size_t),
        ("PeakJobMemoryUsed", ctypes.c_size_t),
    ]


class _BasicAccountingInformation(ctypes.Structure):
    _fields_ = [
        ("TotalUserTime", ctypes.c_longlong),
        ("TotalKernelTime", ctypes.c_longlong),
        ("ThisPeriodTotalUserTime", ctypes.c_longlong),
        ("ThisPeriodTotalKernelTime", ctypes.c_longlong),
        ("TotalPageFaultCount", wintypes.DWORD),
        ("TotalProcesses", wintypes.DWORD),
        ("ActiveProcesses", wintypes.DWORD),
        ("TotalTerminatedProcesses", wintypes.DWORD),
    ]


def _windows_error(message: str) -> OSError:
    get_last_error = getattr(ctypes, "get_last_error", lambda: 0)
    code = get_last_error()
    return OSError(code, f"{message} (WinError {code})")


class WindowsJob:
    """Own a Windows process tree with kill-on-close Job Object semantics."""

    def __init__(self, kernel32: Any, handle: int):
        self._kernel32 = kernel32
        self._handle = handle

    @classmethod
    def create_kill_on_close(cls, kernel32: Any | None = None) -> "WindowsJob":
        if kernel32 is None:
            if os.name != "nt" or not hasattr(ctypes, "WinDLL"):
                raise OSError("Windows Job Objects are available only on Windows")
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)

        create = kernel32.CreateJobObjectW
        create.argtypes = (ctypes.c_void_p, wintypes.LPCWSTR)
        create.restype = wintypes.HANDLE
        handle = create(None, None)
        if not handle:
            raise _windows_error("CreateJobObjectW failed")

        job = cls(kernel32, int(handle))
        information = _ExtendedLimitInformation()
        information.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        set_information = kernel32.SetInformationJobObject
        set_information.argtypes = (
            wintypes.HANDLE,
            ctypes.c_int,
            ctypes.c_void_p,
            wintypes.DWORD,
        )
        set_information.restype = wintypes.BOOL
        if not set_information(
            wintypes.HANDLE(job._handle),
            JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
            ctypes.byref(information),
            ctypes.sizeof(information),
        ):
            error = _windows_error("SetInformationJobObject failed")
            job.close()
            raise error
        return job

    def assign(self, process: subprocess.Popen[str]) -> None:
        if self._handle is None:
            raise OSError("Windows Job Object is closed")
        process_handle = getattr(process, "_handle", None)
        if process_handle is None:
            raise OSError("Windows process handle is unavailable")
        assign = self._kernel32.AssignProcessToJobObject
        assign.argtypes = (wintypes.HANDLE, wintypes.HANDLE)
        assign.restype = wintypes.BOOL
        if not assign(wintypes.HANDLE(self._handle), wintypes.HANDLE(int(process_handle))):
            raise _windows_error("AssignProcessToJobObject failed")

    def active_process_count(self) -> int | None:
        if self._handle is None:
            return None
        information = _BasicAccountingInformation()
        query = self._kernel32.QueryInformationJobObject
        query.argtypes = (
            wintypes.HANDLE,
            ctypes.c_int,
            ctypes.c_void_p,
            wintypes.DWORD,
            ctypes.c_void_p,
        )
        query.restype = wintypes.BOOL
        if not query(
            wintypes.HANDLE(self._handle),
            JOB_OBJECT_BASIC_ACCOUNTING_INFORMATION,
            ctypes.byref(information),
            ctypes.sizeof(information),
            None,
        ):
            return None
        return int(information.ActiveProcesses)

    def terminate(self, exit_code: int = 1) -> None:
        if self._handle is None:
            return
        terminate = self._kernel32.TerminateJobObject
        terminate.argtypes = (wintypes.HANDLE, wintypes.UINT)
        terminate.restype = wintypes.BOOL
        if not terminate(wintypes.HANDLE(self._handle), exit_code):
            raise _windows_error("TerminateJobObject failed")

    def wait_empty(self, timeout: float) -> bool:
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            count = self.active_process_count()
            if count == 0:
                return True
            if count is None or time.monotonic() >= deadline:
                return False
            time.sleep(0.02)

    def close(self) -> None:
        handle = self._handle
        if handle is None:
            return
        self._handle = None
        close = self._kernel32.CloseHandle
        close.argtypes = (wintypes.HANDLE,)
        close.restype = wintypes.BOOL
        close(wintypes.HANDLE(handle))

    def __enter__(self) -> "WindowsJob":
        return self

    def __exit__(self, *_exc_info: object) -> None:
        self.close()
