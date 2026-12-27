"""Assemble the GraphArrow runtime for the Debian 13 distroless CC image."""

import shutil
import subprocess
import sys
import sysconfig
from pathlib import Path

ROOT = Path("/runtime")
STDLIB = Path(sysconfig.get_path("stdlib"))
MULTIARCH = sysconfig.get_config_var("MULTIARCH")
PYTHON = f"python{sys.version_info.major}.{sys.version_info.minor}"

# These extensions would require additional OS libraries. GraphArrow uses
# uuid4(), which gets its randomness from os.urandom without libuuid.
EXCLUDED_EXTENSIONS = {
    "_uuid",
    "_curses",
    "_curses_panel",
    "_dbm",
    "_gdbm",
    "_sqlite3",
    "_tkinter",
    "readline",
}
EXCLUDED_DIRS = {
    "pip",
    "ensurepip",
    "idlelib",
    "tkinter",
    "turtledemo",
    "test",
    "venv",
    "site-packages",
    "lib2to3",
    f"config-{PYTHON.removeprefix('python')}-{MULTIARCH}",
}

# Keep only the libraries missing from the distroless base.
LIBRARIES = {
    "libbz2.so.1.0": "libbz2-1.0",
    "libffi.so.8": "libffi8",
    "liblzma.so.5": "liblzma5",
    "libmpdec.so.4": "libmpdec4",
}


def copy_file(source: Path) -> None:
    target = ROOT / source.relative_to("/")
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source, target)


def skip_stdlib(path: str, names: list[str]) -> set[str]:
    if Path(path) == STDLIB:
        return EXCLUDED_DIRS.intersection(names)
    if Path(path) == STDLIB / "lib-dynload":
        return {name for name in names if name.partition(".")[0] in EXCLUDED_EXTENSIONS}
    return set()


def main() -> None:
    copy_file(Path("/usr/local/bin") / PYTHON)
    for name in ("python", "python3"):
        (ROOT / "usr/local/bin" / name).symlink_to(PYTHON)
    copy_file(Path("/usr/local/lib") / f"lib{PYTHON}.so.1.0")
    shutil.copytree(STDLIB, ROOT / STDLIB.relative_to("/"), ignore=skip_stdlib, symlinks=True)

    # Preserve package identities for vulnerability scanners and the SBOM.
    status = ROOT / "var/lib/dpkg/status.d"
    status.mkdir(parents=True)
    for name, package in LIBRARIES.items():
        copy_file(Path("/usr/lib") / MULTIARCH / name)
        (status / package).write_bytes(subprocess.check_output(["dpkg-query", "-s", package]))
        copy_file(Path("/usr/share/doc") / package / "copyright")

    accounts = ROOT / "etc"
    accounts.mkdir()
    (accounts / "passwd").write_text("nonroot:x:65532:65532:nonroot:/home/nonroot:/sbin/nologin\n")
    (accounts / "group").write_text("nonroot:x:65532:\n")

    venv = ROOT / "app/.venv"
    commands = {"python", "python3", PYTHON, "grapharrow", "grapharrow-server", "grapharrow-bolt"}

    def skip_commands(path: str, names: list[str]) -> set[str]:
        if path == "/app/.venv/bin":
            return set(names) - commands
        return set()

    shutil.copytree("/app/.venv", venv, symlinks=True, ignore=skip_commands)


if __name__ == "__main__":
    main()
