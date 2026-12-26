"""Check that pyproject.toml's version is the one being (or last) released.

pyproject.toml is the one source of the version: the image reports it at run
time (``__version__``, read with ``importlib.metadata``, names the tracer and
meter and is the ``service.version`` telemetry attribute), so a tag that
disagrees with it ships an image that names the wrong release.

    python3 scripts/check_version.py v0.36.0   # release: the tag must equal it
    python3 scripts/check_version.py           # CI: not below the newest v* tag

Both modes also require uv.lock to record the same version for this project.
Stdlib only, so it runs on a bare runner before anything is installed.
"""

import re
import subprocess
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SEMVER = re.compile(r"^(\d+)\.(\d+)\.(\d+)$")


def parse(version: str) -> tuple[int, int, int]:
    m = SEMVER.match(version)
    if not m:
        raise SystemExit(f"::error::{version!r} is not a plain X.Y.Z version")
    return int(m[1]), int(m[2]), int(m[3])


PYPROJECT = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
PROJECT: str = PYPROJECT["name"]


def pyproject_version() -> str:
    return PYPROJECT["version"]


def lock_version() -> str:
    data = tomllib.loads((ROOT / "uv.lock").read_text())
    for pkg in data["package"]:
        if pkg["name"] == PROJECT:
            return pkg["version"]
    raise SystemExit(f"::error file=uv.lock::no [[package]] named {PROJECT}")


def newest_tag() -> str | None:
    out = subprocess.run(
        ["git", "ls-remote", "--tags", "--refs", "origin", "v*"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    versions = [
        line.rsplit("refs/tags/v", 1)[1]
        for line in out.splitlines()
        if "refs/tags/v" in line
    ]
    released = [v for v in versions if SEMVER.match(v)]
    return max(released, key=parse) if released else None


def main(argv: list[str]) -> int:
    have = pyproject_version()
    parse(have)
    locked = lock_version()
    if locked != have:
        print(
            f"::error file=uv.lock::uv.lock has {PROJECT} {locked}, "
            f"pyproject.toml {have}; run `uv lock`"
        )
        return 1

    if len(argv) > 1:
        want = argv[1].removeprefix("v")
        print(f"tag {argv[1]}, pyproject.toml {have}")
        if want != have:
            print(
                f"::error file=pyproject.toml::tag {argv[1]} does not match "
                f"pyproject.toml version {have}; bump pyproject.toml and uv.lock "
                "in a PR, merge it, then tag that commit"
            )
            return 1
        return 0

    tag = newest_tag()
    print(f"newest tag {f'v{tag}' if tag else '(none)'}, pyproject.toml {have}")
    if tag is not None and parse(have) < parse(tag):
        print(
            f"::error file=pyproject.toml::version {have} is below the newest "
            f"release v{tag}; set it to at least {tag}"
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
