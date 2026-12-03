"""Resident and peak memory of another process, on Linux and macOS.

Linux reads /proc/<pid>/status (VmRSS, VmHWM). macOS calls proc_pid_rusage
(RUSAGE_INFO_V4): resident size, and the lifetime maximum physical footprint, the
closest equivalent of VmHWM. Both are returned in KiB: {"rss_kib", "peak_kib"}.
"""

import ctypes
import ctypes.util
import re
import sys
from pathlib import Path

_libc = None


def _darwin(pid):
    global _libc
    if _libc is None:
        _libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)

    class RusageInfoV4(ctypes.Structure):
        _fields_ = [("uuid", ctypes.c_uint8 * 16), ("values", ctypes.c_uint64 * 36)]

    info = RusageInfoV4()
    if _libc.proc_pid_rusage(pid, 4, ctypes.byref(info)) != 0:
        raise OSError(ctypes.get_errno(), f"proc_pid_rusage({pid})")
    # Field order after the uuid: ri_resident_size is 6, ri_lifetime_max_phys_footprint 28.
    return {"rss_kib": info.values[6] // 1024, "peak_kib": info.values[28] // 1024}


def sample(pid):
    if sys.platform == "darwin":
        return _darwin(pid)
    status = Path(f"/proc/{pid}/status").read_text()
    return {
        "rss_kib": int(re.search(r"VmRSS:\s+(\d+)", status)[1]),
        "peak_kib": int(re.search(r"VmHWM:\s+(\d+)", status)[1]),
    }
