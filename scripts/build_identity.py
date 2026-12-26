"""Generate per-environment build metadata without changing FIRMWARE."""

from datetime import datetime, timezone
from pathlib import Path
import json
import subprocess

Import("env")  # Provided by PlatformIO/SCons.

project = Path(env.subst("$PROJECT_DIR")).resolve()
build = Path(env.subst("$BUILD_DIR")).resolve()


def git(*args):
    return subprocess.check_output(
        ["git", "-C", str(project), *args],
        stderr=subprocess.DEVNULL,
        text=True,
        timeout=10,
    ).strip()


commit = "unknown"
dirty = -1
try:
    # A source archive inside an unrelated Git checkout must not inherit its ID.
    if Path(git("rev-parse", "--show-toplevel")).resolve() == project:
        commit = git("rev-parse", "HEAD")
        dirty = int(bool(git("status", "--porcelain", "--untracked-files=normal")))
except (OSError, subprocess.SubprocessError):
    pass

built = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
header = (
    "#pragma once\n"
    f"#define BOONDOCK_BUILD_COMMIT {json.dumps(commit)}\n"
    f"#define BOONDOCK_BUILD_DIRTY {dirty}\n"
    f"#define BOONDOCK_BUILD_UTC {json.dumps(built)}\n"
)
build.mkdir(parents=True, exist_ok=True)
path = build / "boondock_build_identity.h"
if not path.exists() or path.read_text(encoding="utf-8") != header:
    path.write_text(header, encoding="utf-8")
env.Append(CPPPATH=[str(build)])
