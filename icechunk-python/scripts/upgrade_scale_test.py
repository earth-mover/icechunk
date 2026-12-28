#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12"
# dependencies = ["icechunk"]
#
# [tool.uv.sources]
# icechunk = { path = "..", editable = false, package = true }
# ///
"""
Time an Icechunk 2 to Icechunk 3 upgrade of a COPY of a large repository.

uv builds icechunk from this checkout in release mode the first time (several
minutes). To use an existing environment instead, run it with that environment's
Python: `python scripts/upgrade_scale_test.py ...` after `maturin develop --release`.

Never point it at a repository people use: the full mode switches the repository to
Icechunk 3, which Icechunk 2.x clients can't open. Only spec version 2 copies are
accepted. In the full mode, a copy whose switch stopped half-way is finished.

Usage:
    scripts/upgrade_scale_test.py --s3 BUCKET/PREFIX --region us-west-2 \\
        --mode convert-only --check tips --this-is-a-copy
    scripts/upgrade_scale_test.py --s3 BUCKET/PREFIX --endpoint-url http://localhost:9000 \\
        --allow-http --mode dry-run --this-is-a-copy
    scripts/upgrade_scale_test.py --local /data/copy-of-repo --mode full --check all \\
        --this-is-a-copy --no-other-writers

Modes: `dry-run` reports what would be converted; `convert-only` converts without
the switch; `full` converts, checks and switches. Prints the time of each phase and
of the whole run, then the upgrade's summary from the log file.
"""

import argparse
import sys
import time
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path

import icechunk as ic

PHASES = ("plan", "convert", "check", "switch")
SUMMARY_GLYPHS = ("✔ ", "✖ ")


def phase_name(number: int) -> str:
    return PHASES[number - 1] if 1 <= number <= len(PHASES) else f"phase {number}"


@dataclass
class Timings:
    started: float = field(default_factory=time.monotonic)
    # Seconds from the start of the upgrade to the start of each phase seen, by number.
    phase_starts: dict[int, float] = field(default_factory=dict)
    last: ic.UpgradeProgress | None = None
    last_print: float = 0.0

    def __call__(self, progress: ic.UpgradeProgress) -> None:
        now = time.monotonic()
        new_phase = progress.phase_number not in self.phase_starts
        if new_phase:
            start = progress.total_elapsed - progress.phase_elapsed
            self.phase_starts[progress.phase_number] = start.total_seconds()
        self.last = progress
        if new_phase or now - self.last_print >= 30:
            self.last_print = now
            print(describe(progress), flush=True)

    def phase_lines(self) -> list[str]:
        if self.last is None or not self.phase_starts:
            return []
        seen = sorted(self.phase_starts)
        lines = []
        if seen[0] > 1:
            before = ", ".join(phase_name(n) for n in range(1, seen[0]))
            lines.append(f"{before}: not seen, {self.phase_starts[seen[0]]:.1f} s")
        for number, following in zip(seen, [*seen[1:], None], strict=True):
            start = self.phase_starts[number]
            if following is None:
                end = start + self.last.phase_elapsed.total_seconds()
            else:
                end = self.phase_starts[following]
            lines.append(f"{phase_name(number)}: {end - start:.1f} s")
            lines.extend(
                f"{phase_name(skipped)}: not seen, included above"
                for skipped in range(number + 1, following or number + 1)
            )
        return lines


def duration(value: timedelta | None) -> str:
    if value is None:
        return "unknown"
    seconds = round(value.total_seconds())
    hours, rest = divmod(seconds, 3600)
    minutes, seconds = divmod(rest, 60)
    return f"{hours}h{minutes:02}m{seconds:02}s"


def describe(progress: ic.UpgradeProgress) -> str:
    return (
        f"[{duration(progress.total_elapsed)}] {progress.phase}: "
        f"snapshots {progress.snapshots_done}/{progress.snapshots_total}, "
        f"refs {progress.refs_done}/{progress.refs_total}, "
        f"phase left {duration(progress.phase_remaining)}, "
        f"total left {duration(progress.total_remaining)}"
    )


def file_size(path: Path) -> int:
    return path.stat().st_size if path.exists() else 0


def summary_from_log(path: Path, offset: int) -> list[str]:
    """The upgrade's summary: the last block of the log written by this run that
    starts with a ✔ or ✖ line, log prefixes included."""
    with path.open("rb") as log:
        log.seek(offset)
        lines = log.read().decode("utf-8", errors="replace").splitlines()
    starts = [i for i, line in enumerate(lines) if any(g in line for g in SUMMARY_GLYPHS)]
    return lines[starts[-1] :] if starts else []


def storage_from(args: argparse.Namespace) -> ic.Storage:
    if args.s3:
        bucket, _, prefix = args.s3.partition("/")
        return ic.s3_storage(
            bucket=bucket,
            prefix=prefix or None,
            region=args.region,
            endpoint_url=args.endpoint_url,
            allow_http=args.allow_http,
            force_path_style=args.endpoint_url is not None,
            from_env=True,
        )
    if args.gcs:
        bucket, _, prefix = args.gcs.partition("/")
        return ic.gcs_storage(bucket=bucket, prefix=prefix or None, from_env=True)
    return ic.local_filesystem_storage(args.local)


def summary(repo: ic.Repository) -> str:
    branches = repo.list_branches()
    tags = repo.list_tags()
    return f"spec version {repo.spec_version}, {len(branches)} branches, {len(tags)} tags"


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    where = parser.add_mutually_exclusive_group(required=True)
    where.add_argument("--s3", metavar="BUCKET/PREFIX")
    where.add_argument("--gcs", metavar="BUCKET/PREFIX")
    where.add_argument("--local", metavar="PATH")
    parser.add_argument("--region")
    parser.add_argument("--endpoint-url", help="S3 only; also turns on path-style URLs")
    parser.add_argument(
        "--allow-http", action="store_true", help="S3 only: allow an http:// endpoint"
    )
    parser.add_argument(
        "--mode", choices=["dry-run", "convert-only", "full"], default="convert-only"
    )
    parser.add_argument("--check", choices=["tips", "all", "none"], default="tips")
    parser.add_argument("--no-other-writers", action="store_true")
    parser.add_argument("--log-file", default="upgrade_scale_test.log")
    parser.add_argument(
        "--this-is-a-copy",
        action="store_true",
        help="required: confirms the repository is a copy nobody uses",
    )
    args = parser.parse_args()
    if not args.this_is_a_copy:
        parser.error("refusing to run: pass --this-is-a-copy for a copy of a repository")

    storage = storage_from(args)
    target: ic.Repository | ic.Storage
    opened = time.monotonic()
    try:
        repo = ic.Repository.open(storage)
    except ic.SessionStateError as err:
        if args.mode != "full" or err.kind != ic.ErrorKind.UPGRADE_UNFINISHED:
            raise
        print("the switch of this copy stopped half-way: finishing it", flush=True)
        target = storage
    else:
        print(f"opened in {time.monotonic() - opened:.1f} s: {summary(repo)}", flush=True)
        if repo.spec_version != ic.SpecVersion.v2:
            parser.error(
                f"spec version {int(repo.spec_version)}: this script times the 2 to 3 "
                "upgrade. Upgrade a version 1 repository to 2 first; a version 3 one "
                "is already upgraded."
            )
        target = repo

    log_file = Path(args.log_file)
    log_offset = file_size(log_file)
    timings = Timings()
    try:
        upgraded = ic.upgrade_icechunk_repository(
            target,
            dry_run=args.mode == "dry-run",
            switch=args.mode == "full",
            check=args.check,
            no_other_writers=args.no_other_writers,
            progress=timings,
            log_file=log_file,
        )
    finally:
        total = time.monotonic() - timings.started
        print(f"\nupgrade call: {total:.1f} s")
        for line in timings.phase_lines():
            print(f"  {line}")
        if timings.last is not None:
            print("  last progress: " + describe(timings.last))
        if file_size(log_file) > log_offset:
            print(f"logs in {log_file}")
            for line in summary_from_log(log_file, log_offset):
                print(f"  {line}")
        else:
            print(f"no log file was written at {log_file}")

    print(f"result: {summary(upgraded)}")
    newest = next(iter(upgraded.ops_log()), None)
    print(f"newest op: {newest}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
