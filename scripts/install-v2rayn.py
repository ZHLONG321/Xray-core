# /// script
# requires-python = ">=3.11"
# ///
"""Install the downloaded Windows x64 Mux warmup core into v2rayN."""
import argparse
import ctypes
import hashlib
import json
import os
import shutil
import struct
import sys
from datetime import datetime, timezone
from pathlib import Path


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("v2rayn_directory", type=Path, help="Directory containing v2rayN.exe")
    args = parser.parse_args()
    if sys.platform != "win32":
        parser.error("This installer supports Windows only.")
    directory = args.v2rayn_directory.resolve()
    target = directory / "bin" / "xray" / "xray.exe"
    if not (directory / "v2rayN.exe").is_file() or not target.is_file():
        parser.error("The selected directory must contain v2rayN.exe and bin/xray/xray.exe.")

    release = Path(__file__).resolve().parent
    manifest = json.loads((release / "release.json").read_text(encoding="utf-8"))
    source = release / "xray.exe"
    expected = manifest["sha256"]
    if digest(source) != expected:
        raise RuntimeError("Downloaded xray.exe does not match release.json.")
    with source.open("rb") as stream:
        stream.seek(0x3C)
        pe_offset = struct.unpack("<I", stream.read(4))[0]
        stream.seek(pe_offset)
        if stream.read(6) != b"PE\x00\x00\x64\x86":
            raise RuntimeError("The release must contain a Windows x64 executable.")
    current = digest(target)
    if current == expected:
        print("This Mux warmup core is already installed.")
        return

    # Opening the target without sharing fails while the core is running.
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateFileW.argtypes = [ctypes.c_wchar_p, ctypes.c_uint32, ctypes.c_uint32,
                                  ctypes.c_void_p, ctypes.c_uint32, ctypes.c_uint32, ctypes.c_void_p]
    kernel.CreateFileW.restype = ctypes.c_void_p
    kernel.CloseHandle.argtypes = [ctypes.c_void_p]
    handle = kernel.CreateFileW(str(target), 0xC0000000, 0, None, 3, 0, None)
    if handle == ctypes.c_void_p(-1).value:
        error = ctypes.get_last_error()
        if error in (5, 32, 33):
            raise RuntimeError("Exit v2rayN from its tray menu first. For Program Files, run this command as administrator.")
        raise ctypes.WinError(error)
    kernel.CloseHandle(handle)

    session = os.environ.get("CODEX_THREAD_ID", "manual-install")
    if not session or any(c not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_" for c in session):
        session = "manual-install"
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S-%f")
    backup_directory = directory / "tmp" / session / ("xray-core-" + stamp)
    backup_directory.mkdir(parents=True)
    backup = backup_directory / "xray.exe"
    staged = backup_directory / "xray.new.exe"
    shutil.copy2(target, backup)
    shutil.copy2(source, staged)
    receipt = {
        "release": manifest["tag"], "source_commit": manifest["source_commit"],
        "target": str(target), "backup": str(backup),
        "previous_sha256": current, "installed_sha256": expected,
    }
    (backup_directory / "installation.json").write_text(json.dumps(receipt, indent=2), encoding="utf-8")
    os.replace(staged, target)
    print("Installed:", manifest["tag"])
    print("Original core:", backup)
    print("Start v2rayN normally. The paired server and mux.warm node setting are required.")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, RuntimeError) as error:
        print("Installation failed:", error, file=sys.stderr)
        sys.exit(1)
