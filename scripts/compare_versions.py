"""Run scripts/compare_engines.py against several ClickHouse versions of the local cluster.

For each version, restarts clickhouse-docker with it, seeds and builds the `dev` target, creates
the readonly user, and compares. The `duckdb` target must be built first. Prints each case's
status per version, and writes each version's full report to --out-dir.

Usage: python scripts/compare_versions.py VERSION [VERSION ...] [--out-dir DIR]
e.g. python scripts/compare_versions.py 25.8 26.3 26.8 26.11
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent
DOCKER_DIR = PROJECT_DIR / "clickhouse-docker"
CLICKHOUSE_URL = "http://localhost:8123/"
READY_TIMEOUT_SECONDS = 120
# compare_engines.py's report columns, after the case's name.
COLUMNS = ("defaults", "join_use_nulls", "readonly")


def run(command: list[str], cwd: Path = PROJECT_DIR, **env: str) -> None:
    subprocess.run(command, cwd=cwd, env={**os.environ, **env}, check=True)


def wait_until_ready() -> str:
    """The server's version, once it answers queries."""
    deadline = time.monotonic() + READY_TIMEOUT_SECONDS
    while True:
        try:
            request = urllib.request.Request(CLICKHOUSE_URL, data=b"SELECT version()")
            with urllib.request.urlopen(request) as response:
                return response.read().decode().strip()
        except (urllib.error.URLError, ConnectionError):
            if time.monotonic() > deadline:
                raise
            time.sleep(2)


def compare(version: str, out_dir: Path) -> dict[str, tuple[str, ...]]:
    """Each case's statuses on `version`, by report column."""
    run(["bash", "stop_ch_cluster.sh"], cwd=DOCKER_DIR)
    run(["bash", "start_ch_cluster.sh"], cwd=DOCKER_DIR, DBT_CH_TEST_CH_VERSION=version)
    print(f"ClickHouse {wait_until_ready()}", flush=True)
    load_vars = '{"load_source_data": true}'
    run(
        [
            "dbt",
            "seed",
            "--quiet",
            "--target",
            "dev",
            "--full-refresh",
            "--vars",
            load_vars,
        ]
    )
    run(["dbt", "build", "--quiet", "--target", "dev"])
    run(["dbt", "run-operation", "--quiet", "create_readonly_user"])
    report = out_dir / f"{version}.txt"
    with report.open("w") as f:
        command = [sys.executable, "scripts/compare_engines.py"]
        subprocess.run(
            command, cwd=PROJECT_DIR, stdout=f, stderr=subprocess.STDOUT, check=False
        )
    statuses = {}
    for line in report.read_text().splitlines()[1:]:
        if not line.strip():
            break
        name, *values = line.split()
        statuses[name] = tuple(values)
    return statuses


def cell(statuses: tuple[str, ...] | None) -> str:
    """A case's status with ClickHouse's defaults, marked where the other columns differ."""
    if statuses is None:
        return "-"
    by_column = dict(zip(COLUMNS, statuses))
    defaults = by_column["defaults"]
    marks = "+" if defaults != "PASS" and by_column["join_use_nulls"] == "PASS" else ""
    marks += "!" if by_column["readonly"] not in (defaults, "SKIP") else ""
    return defaults + marks


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("versions", nargs="+", help="ClickHouse image tags, e.g. 26.8")
    parser.add_argument(
        "--out-dir", type=Path, default=PROJECT_DIR / "target" / "versions"
    )
    args = parser.parse_args()
    args.out_dir.mkdir(parents=True, exist_ok=True)

    results = {version: compare(version, args.out_dir) for version in args.versions}

    names = list(
        dict.fromkeys(name for statuses in results.values() for name in statuses)
    )
    width = max(len(name) for name in names)
    print(f"\n{'case'.ljust(width)}  " + "  ".join(v.ljust(11) for v in args.versions))
    for name in names:
        cells = [cell(results[version].get(name)) for version in args.versions]
        print(f"{name.ljust(width)}  " + "  ".join(c.ljust(11) for c in cells))
    print(
        "\nWith ClickHouse's defaults. +: passes with join_use_nulls. !: differs as readonly."
    )
    print(f"Full reports: {args.out_dir}")


if __name__ == "__main__":
    main()
