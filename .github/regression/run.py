"""Runs DuckDB's regression comparison and fails on regressions confirmed beyond the absolute floor"""

import argparse
import os
import re
import shlex
import signal
import subprocess
import sys
import tempfile
from contextlib import ExitStack, suppress
from pathlib import Path
from uuid import uuid4

from catalog import create_catalog, render_root
from compare import REGRESSION_FLOOR_SECONDS

REPOSITORY = Path(__file__).resolve().parents[2]
RUNNER = REPOSITORY / "duckdb" / "scripts" / "regression" / "test_runner.py"
# Confirms candidate regressions with extra pairs, an absolute floor, a noise guard and time-capped confirmation runs
COMPARE = Path(__file__).resolve().with_name("compare.py")
REGRESSED = re.compile(r"^(?:confirm|samples): (\S+): .*\| regression$", re.MULTILINE)
COLOR = re.compile(r"\x1b\[[0-9;]*m")
# The seconds that the slow benchmarks take with PostgreSQL in CI, both runners together
SLOW_BENCHMARKS = Path(__file__).resolve().with_name("slow_benchmarks.csv")
# What every other benchmark takes on average
DEFAULT_SECONDS = 28
# Rendered benchmarks name a database that never exists, so a runner without its wrapper fails instead
UNSET_DATABASE = "pg_database_not_set"
# These retry fixtures' shared metadata attach is unsupported on SQLite.
SQLITE_UNSUPPORTED = {
    "benchmark/micro/maintenance/expire_snapshots_retry.benchmark",
    "benchmark/micro/write/big_lake_insert_commits_retry.benchmark",
    "benchmark/micro/write/delete_commits_retry.benchmark",
    "benchmark/micro/write/delete_commits_inlined_retry.benchmark",
    "benchmark/micro/write/delete_commits_rewrite_retry.benchmark",
    "benchmark/micro/write/delete_commit_retry_many_delete_files.benchmark",
}

sys.path.append(str(RUNNER.parent))
from benchmark import EXTENSION_DIRECTORY_ENV, find_extension_directory  # noqa: E402


def parse_shard(value):
    """Returns the index of a shard and the number of shards, of an argument like 1/2"""
    match = re.fullmatch(r"(\d+)/(\d+)", value)
    if not match or not 1 <= int(match[1]) <= int(match[2]):
        raise argparse.ArgumentTypeError(f"{value} is not a shard like 1/2")
    return int(match[1]) - 1, int(match[2])


def read_slow_benchmarks():
    lines = SLOW_BENCHMARKS.read_text(encoding="utf-8").splitlines()
    return {benchmark: int(seconds) for benchmark, seconds in (line.split(",") for line in lines)}


def select_shard(benchmarks, index, shards, seconds):
    """Returns the benchmarks of a shard, where the slowest go first and each to the shard with the least to do"""
    totals = [0] * shards
    selected = set()
    for benchmark in sorted(benchmarks, key=lambda name: -seconds.get(name, DEFAULT_SECONDS)):
        shard = totals.index(min(totals))
        totals[shard] += seconds.get(benchmark, DEFAULT_SECONDS)
        if shard == index:
            selected.add(benchmark)
    return [benchmark for benchmark in benchmarks if benchmark in selected]


def run(script, root, passthrough, benchmarks):
    command = [sys.executable, str(script), *passthrough, "--verbose", "--nofail", "--benchmarks", str(benchmarks)]
    output = []
    # In a session of its own, the comparison can be stopped as a whole before its databases are dropped
    with subprocess.Popen(
        command, cwd=root, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True
    ) as process:
        try:
            for line in process.stdout:
                print(line, end="", flush=True)
                output.append(line)
        except BaseException:
            with suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            process.wait()
            raise
    return process.returncode, set(REGRESSED.findall(COLOR.sub("", "".join(output))))


def interrupt(signum, frame):
    raise SystemExit(128 + signum)


def create_database(name):
    try:
        process = subprocess.run(
            ["createdb", "--no-password", "--", name], capture_output=True, text=True, errors="replace", check=False
        )
    except OSError as error:
        raise SystemExit(f"--catalog postgres needs createdb from the PostgreSQL client tools: {error}") from None
    if process.returncode != 0:
        raise SystemExit(f"Failed to create the PostgreSQL database {name}: {process.stderr.strip()}")


def drop_database(name):
    # --force (PostgreSQL 13+) ends the sessions of a runner that was stopped in the middle of a statement
    command = ["dropdb", "--no-password", "--force", "--", name]
    try:
        process = subprocess.run(command, capture_output=True, text=True, errors="replace", check=False)
        if process.returncode == 0:
            return
        error = process.stderr.strip()
    except OSError as exception:
        error = str(exception)
    print(f"Warning: failed to drop the PostgreSQL database {name}: {error}", file=sys.stderr, flush=True)


def postgres_database_names(prefix):
    if not re.fullmatch(r"[A-Za-z0-9_-]+", prefix):
        raise SystemExit("--postgres-database must contain only ASCII letters, digits, underscores or hyphens")
    # Keep the UUID and role suffix within PostgreSQL's 63-byte identifier limit.
    namespace = f"{prefix[:25]}_{uuid4().hex}"
    return f"{namespace}_base", f"{namespace}_pr"


def postgres_extensions(runner):
    """Returns the extension directory of a runner's build, which must hold postgres_scanner"""
    try:
        extensions = find_extension_directory(runner)
    except ValueError as error:
        raise SystemExit(str(error)) from None
    if not extensions or not os.path.isfile(os.path.join(extensions, "postgres_scanner.duckdb_extension")):
        raise SystemExit(f"{runner} was built without postgres_scanner; build it with ENABLE_POSTGRES_SCANNER=1")
    return extensions


def check_executable(directory):
    """Fails before any database exists when programs cannot run from a directory, as on a noexec mount"""
    probe = directory / "probe"
    probe.write_text("#!/bin/sh\n", encoding="utf-8")
    probe.chmod(0o755)
    try:
        subprocess.run([str(probe)], check=True)
    except (OSError, subprocess.CalledProcessError) as error:
        message = f"Cannot run the runner wrappers from {directory} ({error}); point TMPDIR elsewhere"
        raise SystemExit(message) from None


def postgres_runner(directory, runner, database):
    """Wraps a runner so that it loads its own build's extensions and keeps its metadata in its own database"""
    extensions = postgres_extensions(runner)
    wrapper = directory / database
    # The runner keeps the first value of a repeated argument, so later arguments cannot change the database
    wrapper.write_text(
        "#!/bin/sh\n"
        f"export {EXTENSION_DIRECTORY_ENV}={shlex.quote(extensions)}\n"
        f'exec {shlex.quote(runner)} --pg_database {shlex.quote(database)} "$@"\n',
        encoding="utf-8",
    )
    wrapper.chmod(0o755)
    return str(wrapper)


def postgres_runners(directory, cleanup, old, new, prefix):
    """Wraps both runners to use new databases of their own, which are dropped on cleanup"""
    databases = postgres_database_names(prefix)
    # test_runner.py looks for extensions two levels above each runner, where the wrappers have none
    runners = directory / "runners"
    runners.mkdir()
    check_executable(runners)
    wrappers = [postgres_runner(runners, runner, database) for runner, database in zip((old, new), databases)]
    print(f"PostgreSQL databases: {databases[0]} (base) and {databases[1]} (PR)", flush=True)
    for database in databases:
        create_database(database)
        cleanup.callback(drop_database, database)
    return wrappers


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--benchmarks", required=True)
    parser.add_argument("--old", required=True)
    parser.add_argument("--new", required=True)
    parser.add_argument("--catalog", choices=("duckdb", "postgres", "sqlite"), default="duckdb")
    parser.add_argument(
        "--postgres-database",
        default="ducklake_regression",
        help="database prefix (ASCII letters, digits, _ or -; first 25 characters used before a unique suffix)",
    )
    parser.add_argument("--benchmark-argument", action="append", default=[], help="NAME=VALUE for both runners")
    parser.add_argument("--shard", type=parse_shard, default=(0, 1), help="1/2 is half of the benchmarks by their duration, 2/2 the rest")
    known, passthrough = parser.parse_known_args(argv)
    for argument in known.benchmark_argument:
        if argument.split("=", 1)[0] == "pg_database":
            raise SystemExit("run.py selects the pg_database of each runner; do not pass it as a benchmark argument")
        passthrough += ["--benchmark-argument", argument]

    old, new = os.path.abspath(known.old), os.path.abspath(known.new)
    for label, runner in (("base", old), ("PR", new)):
        if not os.path.isfile(runner):
            raise SystemExit(f"Failed to find {label} runner {runner}")
    try:
        benchmarks = Path(known.benchmarks).read_text(encoding="utf-8").split()
    except OSError as error:
        raise SystemExit(f"Failed to read the benchmark list: {error}") from None
    if known.catalog == "sqlite":
        for benchmark in benchmarks:
            if benchmark in SQLITE_UNSUPPORTED:
                print(f"Skipping {benchmark}: SQLite cannot share an attached metadata catalog", flush=True)
        benchmarks = [benchmark for benchmark in benchmarks if benchmark not in SQLITE_UNSUPPORTED]
        if not benchmarks:
            raise SystemExit("No benchmarks support the SQLite catalog in the supplied list")
    benchmarks = select_shard(benchmarks, *known.shard, read_slow_benchmarks())
    suite = Path(known.benchmarks).stem
    if known.catalog != "duckdb":
        suite += "_" + known.catalog
    with tempfile.TemporaryDirectory(prefix="ducklake-regression-") as directory, ExitStack() as cleanup:
        # Unwind on SIGTERM and SIGHUP as on Ctrl-C, so the comparison is stopped and its databases are dropped
        for signum in (signal.SIGTERM, signal.SIGHUP):
            cleanup.callback(signal.signal, signum, signal.signal(signum, interrupt))
        directory = Path(directory)
        root = directory / "root"
        try:
            render_root(REPOSITORY, root, benchmarks, create_catalog(known.catalog, UNSET_DATABASE))
        except (OSError, ValueError) as error:
            raise SystemExit(f"Failed to render the benchmarks: {error}") from None
        if known.catalog == "postgres":
            old, new = postgres_runners(directory, cleanup, old, new, known.postgres_database)
        passthrough = ["--old", old, "--new", new, *passthrough]

        initial = directory / f"{suite}.csv"
        initial.write_text("\n".join(benchmarks) + "\n", encoding="utf-8")
        code, regressed = run(COMPARE, root, passthrough, initial)
    if code != 0:
        return code
    floor = round(REGRESSION_FLOOR_SECONDS * 1000)
    for benchmark in sorted(regressed):
        print(f"::error::{benchmark} ({suite}) is at least 10% and {floor} ms slower", flush=True)
    return 1 if regressed else 0


if __name__ == "__main__":
    sys.exit(main())
