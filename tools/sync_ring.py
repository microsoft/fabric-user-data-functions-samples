#!/usr/bin/env python3
"""Keep the ring branches identical except for the Power BI API default.

``connector-function-v1`` (TEST/EDOG) and ``connector-function-daily`` (Daily)
carry the same ConnectorFunction template. The only intended difference is the
default in this line of ``function_app.py``:

    _POWERBI_BASE = os.environ.get("POWERBI_API_BASE", "<ring default>")

plus ``Deploy.zip`` and ``SourceCode.zip``, which embed ``function_app.py``, and
each prebuilt ``Python-<version>/Deploy.zip``, which embeds it and its bytecode.
The ``Sync ring branches`` workflow (.github/workflows/sync-rings.yml) copies one
ring branch's tree onto the other and runs ``--ring`` to restore the target
ring's default. Run ``--ring`` with each prebuilt package's Python version too,
so its bytecode is compiled for the new default.

Usage:
    python tools/sync_ring.py --ring <v1|daily>            # set the default, then run tools/repack.py
    python tools/sync_ring.py --ring <ring> --baseline-ref <ref>  # as above; keep <ref>'s zip bytes if only deflate output differs
    python tools/sync_ring.py --check --branch <name>      # fail if <name> is a ring branch with the wrong default
    python tools/sync_ring.py --plan --branch <name>       # print the sync target for <name> (GITHUB_OUTPUT format)
"""
from __future__ import annotations

import argparse
import re
import subprocess
import sys
import zipfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
TEMPLATE = REPO_ROOT / "Templates" / "Python" / "ConnectorFunction" / "HelloFabric"
SCRIPT = TEMPLATE / "function_app.py"

# The single source of truth for ring branches and their Power BI API defaults.
RINGS = {
    "v1": ("connector-function-v1", "https://powerbiapi.analysis-df.windows.net/v1.0/myorg"),
    "daily": ("connector-function-daily", "https://dailyapi.powerbi.com/v1.0/myorg"),
}

_DEFAULT_LINE = re.compile(
    rb'^(_POWERBI_BASE = os\.environ\.get\("POWERBI_API_BASE", ")([^"\r\n]*)("\))',
    re.MULTILINE,
)


class SyncError(Exception):
    pass


def _match(source: bytes) -> re.Match:
    matches = list(_DEFAULT_LINE.finditer(source))
    if len(matches) != 1:
        raise SyncError(
            f"expected exactly one `_POWERBI_BASE = os.environ.get(\"POWERBI_API_BASE\", \"...\")` line, "
            f"found {len(matches)}"
        )
    return matches[0]


def read_default(source: bytes) -> str:
    return _match(source).group(2).decode("utf-8")


def set_default(source: bytes, url: str) -> bytes:
    match = _match(source)
    return source[: match.start(2)] + url.encode("utf-8") + source[match.end(2):]


def ring_for_branch(branch: str) -> str | None:
    return next((ring for ring, (name, _) in RINGS.items() if name == branch), None)


def check(source: bytes, branch: str) -> tuple[bool, str]:
    ring = ring_for_branch(branch)
    if ring is None:
        return True, f"{branch} is not a ring branch ({', '.join(b for b, _ in RINGS.values())}); nothing to check."
    actual = read_default(source)
    expected = RINGS[ring][1]
    if actual != expected:
        return False, (
            f"{branch} must default _POWERBI_BASE to {expected}, found {actual}.\n"
            f"Fix: run `python tools/sync_ring.py --ring {ring}` and commit the result."
        )
    return True, f"{branch} defaults _POWERBI_BASE to {expected} ({ring} ring)."


def plan(branch: str) -> dict[str, str]:
    source_ring = ring_for_branch(branch)
    if source_ring is None:
        raise SyncError(f"{branch} is not a ring branch")
    target_ring = next(r for r in RINGS if r != source_ring)
    return {
        "source_ring": source_ring,
        "source_branch": branch,
        "target_ring": target_ring,
        "target_branch": RINGS[target_ring][0],
    }


def apply_ring(ring: str, script: Path = SCRIPT) -> bool:
    """Rewrite the default for ``ring``; return True if the file changed."""
    source = script.read_bytes()
    updated = set_default(source, RINGS[ring][1])
    if updated == source:
        return False
    script.write_bytes(updated)
    return True


def _repack_module():
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import repack

    return repack


def prefer_equivalent(current: bytes, baseline: bytes | None) -> bytes:
    """Keep ``baseline`` when it holds the same members as ``current``.

    Deflate output depends on the zlib build, so archives rebuilt on another
    machine can differ in bytes while matching member for member. Keeping the
    target branch's bytes stops such noise from producing a sync pull request.
    """
    if baseline is None or baseline == current:
        return current
    repack = _repack_module()
    try:
        same = repack._zip_signature(baseline) == repack._zip_signature(current)
    except zipfile.BadZipFile:
        return current
    return baseline if same else current


def restore_equivalent_archives(ref: str, template: Path = TEMPLATE) -> list[str]:
    restored = []
    for archive in sorted([*template.glob("*.zip"), *template.glob("Python-*/Deploy.zip")]):
        rel = archive.relative_to(REPO_ROOT).as_posix()
        shown = subprocess.run(["git", "show", f"{ref}:{rel}"], cwd=REPO_ROOT, capture_output=True)
        current = archive.read_bytes()
        kept = prefer_equivalent(current, shown.stdout if shown.returncode == 0 else None)
        if kept is not current:
            archive.write_bytes(kept)
            restored.append(rel)
    return restored


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Set or check the ring-specific _POWERBI_BASE default.")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--ring", choices=sorted(RINGS), help="set the default for this ring and repack the template")
    mode.add_argument("--check", action="store_true", help="fail if --branch is a ring branch with the wrong default")
    mode.add_argument("--plan", action="store_true", help="print source/target ring and branch for --branch")
    parser.add_argument("--branch", help="branch name for --check/--plan")
    parser.add_argument("--baseline-ref", help="with --ring: keep this git ref's archive bytes when only deflate output differs")
    args = parser.parse_args(argv)
    if (args.check or args.plan) and not args.branch:
        parser.error("--check and --plan need --branch")
    if args.baseline_ref and not args.ring:
        parser.error("--baseline-ref needs --ring")

    try:
        if args.plan:
            for key, value in plan(args.branch).items():
                print(f"{key}={value}")
            return 0
        if args.check:
            ok, message = check(SCRIPT.read_bytes(), args.branch)
            print(message)
            return 0 if ok else 1
        changed = apply_ring(args.ring)
        print(f"{'updated' if changed else 'unchanged'}: _POWERBI_BASE default is {RINGS[args.ring][1]}")
    except SyncError as exc:
        print(f"error: {SCRIPT.relative_to(REPO_ROOT).as_posix()}: {exc}", file=sys.stderr)
        return 2
    status = _repack_module().main([str(TEMPLATE)])
    if status == 0 and args.baseline_ref:
        for rel in restore_equivalent_archives(args.baseline_ref):
            print(f"kept {args.baseline_ref} bytes for {rel} (same members, different deflate output)")
    return status


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
