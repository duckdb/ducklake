#!/usr/bin/env python3
"""CI entry point: run every DuckLake test under test/sql/ against a fresh quack sidecar.

quack is always resolved from the locally-built extension under `<build-dir>/repository`
(produced by `ENABLE_QUACK=ON make release`) — never from the network. Before any test
runs, a pre-flight verifies that local quack loads so CI fails fast with a clear message
instead of every sidecar dying mid-run. If it can't load the script exits non-zero. Pass
`--no-install` to skip the pre-flight (e.g. when quack is statically linked).

The tests run on several workers, and every worker has a port of its own, starting at --port. For each test file, a
worker:
  1. Spawns a sibling `duckdb -unsigned` process running `quack_serve(...)`.
  2. Waits for the sidecar to start listening on the port of the worker.
  3. Invokes `test/unittest --test-config <quack.json with that port> <test>`.
  4. Kills the sidecar so the next test starts with a clean DatabaseInstance.

A test that names the port of quack.json (`require-env DUCKLAKE_CONNECTION quack:localhost:19999`) runs on the worker
that has this port.

Why per-test sidecar lifecycle:
  - Hosting `quack_serve` out-of-process is what breaks the connection-id self-RPC
    deadlock that triggers when DuckLake-on-quack and quack_serve share a
    DatabaseInstance.
  - Tearing down the sidecar between tests gives every test a guaranteed-clean
    server-side catalog, removing the need to hand-maintain a DROP-list in
    quack.json's on_cleanup.

Exit codes:
  0 — all tests passed
  1 — at least one test failed / timed out / had an infra error
  2 — pre-flight failed (missing binary, port in use, install failure)

Usage:
    scripts/run_quack_tests.py [--filter GLOB] [--slow] [--timeout SECS]
                               [--list] [--build-dir DIR] [--port PORT]
                               [--workers N] [--shard I/N] [--no-install]

Examples:
    scripts/run_quack_tests.py
    scripts/run_quack_tests.py --filter 'table_changes/*'
    scripts/run_quack_tests.py --filter '*deletions*' --timeout 60
    scripts/run_quack_tests.py --slow
"""

from __future__ import annotations

import argparse
import fnmatch
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_BUILD_DIR = REPO_ROOT / "build" / "release"
DEFAULT_PORT = 19999
DEFAULT_TOKEN = "ducklake-test-token"
DEFAULT_TIMEOUT = 120  # seconds per test
SIDECAR_STARTUP_TIMEOUT = 5.0  # seconds to wait for :PORT to listen
SIDECAR_SHUTDOWN_TIMEOUT = 10.0  # seconds to wait for the sidecar to exit on its own


@dataclass(frozen=True)
class Worker:
    port: int
    config_path: Path
    sidecar_log: Path


@dataclass
class TestResult:
    path: Path
    status: str  # "passed", "failed", "timeout", "skipped", "infra"
    duration: float
    detail: str = ""


def discover_tests(sql_dir: Path, include_slow: bool) -> list[Path]:
    patterns = ["*.test"]
    if include_slow:
        patterns.append("*.test_slow")
    found: list[Path] = []
    for pat in patterns:
        found.extend(sql_dir.rglob(pat))
    return sorted(found)


def verify_local_quack(duckdb_bin: Path, local_extension_repo: Path) -> tuple[bool, str]:
    # Pre-flight: confirm the locally-built quack loads, so CI fails fast with a clear
    # message instead of every sidecar dying mid-run. Force-install from the build
    # repository (never the network) via the same duckdb binary the sidecar uses, so both
    # resolve to the same extension directory and a stale quack can't shadow this build's.
    sql = f"FORCE INSTALL quack FROM '{local_extension_repo}'; LOAD quack; SELECT 1;"
    try:
        proc = subprocess.run(
            [str(duckdb_bin), "-unsigned", "-c", sql],
            capture_output=True,
            text=True,
            timeout=120,
        )
    except (FileNotFoundError, subprocess.TimeoutExpired) as ex:
        return False, f"failed to invoke duckdb for quack install: {ex}"
    if proc.returncode != 0:
        tail = (proc.stderr or proc.stdout or "").strip()
        return False, f"install/load returned {proc.returncode}:\n{tail}"
    return True, ""


def load_skip_set(config_path: Path) -> set[str]:
    cfg = json.loads(config_path.read_text())
    skip: set[str] = set()
    for entry in cfg.get("skip_tests", []):
        for path in entry.get("paths", []):
            skip.add(path)
    return skip


def port_in_use(port: int) -> bool:
    # quack_serve listens on the IPv6 wildcard, so probe via getaddrinfo and try
    # each candidate address family. AF_INET-only checks miss the listener.
    for family, _, _, _, sockaddr in socket.getaddrinfo(
        "localhost", port, type=socket.SOCK_STREAM
    ):
        with socket.socket(family, socket.SOCK_STREAM) as s:
            s.settimeout(0.1)
            try:
                s.connect(sockaddr)
                return True
            except (ConnectionRefusedError, socket.timeout, OSError):
                continue
    return False


def wait_for_port(port: int, timeout: float, sidecar: subprocess.Popen) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if port_in_use(port):
            return True
        if sidecar.poll() is not None:
            return False
        time.sleep(0.05)
    return False


def start_sidecar(duckdb_bin: Path, port: int, token: str, log_path: Path) -> subprocess.Popen:
    sql = (
        # The pre-flight installed the locally-built quack, which LOAD finds
        "LOAD httpfs;\n"
        "LOAD quack;\n"
        f"SELECT * FROM quack_serve('quack://localhost:{port}/', token := '{token}');\n"
    )
    # Pipe the SQL in as stdin via a separate write; duckdb processes it and then waits for
    # more input, without using the CPU, until we stop it.
    log_file = open(log_path, "wb")
    proc = subprocess.Popen(
        [str(duckdb_bin), "-unsigned"],
        stdin=subprocess.PIPE,
        stdout=log_file,
        stderr=subprocess.STDOUT,
        start_new_session=os.name == "posix",
    )
    assert proc.stdin is not None
    try:
        proc.stdin.write(sql.encode())
        proc.stdin.flush()
        # Note: deliberately leave stdin OPEN — closing it makes the CLI exit.
    except (BrokenPipeError, OSError):
        pass
    return proc


def stop_sidecar(sidecar: subprocess.Popen) -> None:
    if sidecar.poll() is not None:
        return
    if os.name == "posix" and os.environ.get("LLVM_PROFILE_FILE"):
        # Closing stdin makes the CLI exit normally, which is when a coverage build writes its profile
        try:
            if sidecar.stdin is not None:
                sidecar.stdin.close()
            sidecar.wait(timeout=SIDECAR_SHUTDOWN_TIMEOUT)
            return
        except (subprocess.TimeoutExpired, ProcessLookupError, OSError):
            pass
    try:
        if os.name == "posix":
            os.killpg(os.getpgid(sidecar.pid), signal.SIGTERM)
        else:
            sidecar.terminate()
    except (ProcessLookupError, PermissionError):
        pass
    try:
        sidecar.wait(timeout=3)
    except subprocess.TimeoutExpired:
        try:
            if os.name == "posix":
                os.killpg(os.getpgid(sidecar.pid), signal.SIGKILL)
            else:
                sidecar.kill()
        except (ProcessLookupError, PermissionError):
            pass
        sidecar.wait()


def kill_process_group(proc: subprocess.Popen) -> None:
    try:
        if os.name == "posix":
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        else:
            proc.kill()
    except (ProcessLookupError, PermissionError):
        pass


def default_workers() -> int:
    # Like run_tests.py, leave some CPU headroom
    return max(1, (os.cpu_count() or 1) * 3 // 4)


def create_workers(count: int, first_port: int, build_dir: Path, config: dict) -> list[Worker]:
    workers = []
    for index in range(count):
        port = first_port + index
        worker_config = json.loads(json.dumps(config))
        for variable in worker_config["test_env"]:
            if variable["env_name"] == "DUCKLAKE_CONNECTION":
                variable["env_value"] = f"quack:localhost:{port}"
        config_path = build_dir / f"quack_config_effective_{index}.json"
        config_path.write_text(json.dumps(worker_config))
        workers.append(Worker(port, config_path, build_dir / f"quack_sidecar_{index}.log"))
    return workers


def names_connection(test_path: Path, connection: str) -> bool:
    return f"require-env DUCKLAKE_CONNECTION {connection}" in test_path.read_text(errors="replace")


def run_one_test(
    unittest_bin: Path,
    worker: Worker,
    test_path: Path,
    duckdb_bin: Path,
    token: str,
    timeout: float,
) -> TestResult:
    rel = test_path.relative_to(REPO_ROOT)
    start = time.monotonic()

    if port_in_use(worker.port):
        return TestResult(test_path, "infra", 0.0, f"port {worker.port} already in use")

    sidecar = start_sidecar(duckdb_bin, worker.port, token, worker.sidecar_log)
    try:
        if not wait_for_port(worker.port, SIDECAR_STARTUP_TIMEOUT, sidecar):
            stop_sidecar(sidecar)
            log_tail = ""
            try:
                log_tail = worker.sidecar_log.read_text(errors="replace").splitlines()[-10:]
                log_tail = "\n".join(log_tail)
            except OSError:
                pass
            return TestResult(
                test_path,
                "infra",
                time.monotonic() - start,
                f"sidecar failed to listen; log tail:\n{log_tail}",
            )

        # The unittest is a wrapper that runs the test in child processes, so it gets a process
        # group of its own that a timeout stops as a whole.
        proc = subprocess.Popen(
            [
                str(unittest_bin),
                "--test-config",
                str(worker.config_path),
                "--test-dir",
                str(REPO_ROOT),
                str(rel),
            ],
            cwd=str(REPO_ROOT),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=os.name == "posix",
        )
        try:
            stdout, stderr = proc.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            kill_process_group(proc)
            stdout, stderr = proc.communicate()
            parts = [f"hung > {timeout}s"]
            if stdout:
                parts.append("--- stdout ---")
                parts.append(stdout.rstrip())
            if stderr:
                parts.append("--- stderr ---")
                parts.append(stderr.rstrip())
            return TestResult(
                test_path,
                "timeout",
                time.monotonic() - start,
                "\n".join(parts),
            )
        except BaseException:
            kill_process_group(proc)
            raise

        duration = time.monotonic() - start
        if proc.returncode == 0:
            return TestResult(test_path, "passed", duration)
        # Capture full output so the user can see the actual failure.
        parts = []
        if stdout:
            parts.append("--- stdout ---")
            parts.append(stdout.rstrip())
        if stderr:
            parts.append("--- stderr ---")
            parts.append(stderr.rstrip())
        parts.append(f"--- exit code: {proc.returncode} ---")
        return TestResult(test_path, "failed", duration, "\n".join(parts))
    finally:
        stop_sidecar(sidecar)


def parse_shard(value: str) -> tuple[int, int]:
    match = re.fullmatch(r"(\d+)/(\d+)", value)
    if not match or not 1 <= int(match[1]) <= int(match[2]):
        raise argparse.ArgumentTypeError(f"{value} is not a shard like 1/2")
    return int(match[1]) - 1, int(match[2])


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("tests", nargs="*", help="specific test file(s) to run (e.g. test/sql/add_files/add_file_partitioned.test)")
    p.add_argument("--filter", default=None, help="only run tests whose path matches this glob (e.g. 'table_changes/*')")
    p.add_argument("--slow", action="store_true", help="also include *.test_slow files")
    p.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT, help=f"per-test timeout in seconds (default {DEFAULT_TIMEOUT})")
    p.add_argument("--list", action="store_true", help="list discovered tests and exit (after applying filter and skip_tests)")
    p.add_argument("--build-dir", default=str(DEFAULT_BUILD_DIR), help="path to build dir containing test/unittest and duckdb")
    p.add_argument("--port", type=int, default=DEFAULT_PORT, help="port of the first worker, the others have the next ports")
    p.add_argument("--workers", type=int, default=default_workers(), help="tests to run at once (default 75%% of the CPUs)")
    p.add_argument("--shard", type=parse_shard, default=(0, 1), help="1/2 is every second selected test, 2/2 the rest")
    p.add_argument("--token", default=DEFAULT_TOKEN, help="auth token for quack_serve")
    p.add_argument("--no-skip-list", action="store_true", help="ignore skip_tests in quack.json (run them anyway)")
    p.add_argument("--stop-on-fail", action="store_true", help="stop after the first failing/timeout test")
    p.add_argument("--no-install", action="store_true", help="skip the pre-flight that verifies the locally-built quack loads (use when quack is statically linked)")
    return p.parse_args()


def main() -> int:
    args = parse_args()

    build_dir = Path(args.build_dir).resolve()
    unittest_bin = build_dir / "test" / "unittest"
    duckdb_bin = build_dir / "duckdb"
    local_extension_repo = build_dir / "repository"
    config_path = REPO_ROOT / "test" / "configs" / "quack.json"
    sql_dir = REPO_ROOT / "test" / "sql"

    for path in (config_path, sql_dir):
        if not path.exists():
            print(f"error: missing {path}", file=sys.stderr)
            return 2

    skip_set = set() if args.no_skip_list else load_skip_set(config_path)

    selected: list[Path] = []
    skipped_by_config = 0

    if args.tests:
        for raw in args.tests:
            p = Path(raw)
            if not p.is_absolute():
                p = (REPO_ROOT / p).resolve()
            else:
                p = p.resolve()
            if not p.exists():
                print(f"error: test not found: {raw}", file=sys.stderr)
                return 2
            try:
                p.relative_to(REPO_ROOT)
            except ValueError:
                print(f"error: test path is outside repo: {raw}", file=sys.stderr)
                return 2
            selected.append(p)
    else:
        all_tests = discover_tests(sql_dir, include_slow=args.slow)
        for t in all_tests:
            rel = str(t.relative_to(REPO_ROOT))
            if rel in skip_set:
                skipped_by_config += 1
                continue
            if args.filter:
                rel_under_sql = str(t.relative_to(sql_dir))
                if not (fnmatch.fnmatch(rel_under_sql, args.filter) or fnmatch.fnmatch(rel, args.filter)):
                    continue
            selected.append(t)

    index, shards = args.shard
    selected = selected[index::shards]

    if args.list:
        for t in selected:
            print(t.relative_to(REPO_ROOT))
        print(f"# {len(selected)} test(s); {skipped_by_config} skipped via quack.json", file=sys.stderr)
        return 0

    for path in (unittest_bin, duckdb_bin):
        if not path.exists():
            print(f"error: missing {path}", file=sys.stderr)
            return 2

    # quack is built as a loadable extension, and the unittest installs/loads extensions into a
    # per-test temp dir (not ~/.duckdb) while quack.json disables autoloading — so on_init's
    # `LOAD quack` can't find it. Bake an explicit install of the locally-built quack (from the
    # build repository) into on_init so each test resolves it into its own extension dir.
    cfg = json.loads(config_path.read_text())
    cfg["on_init"] = f"FORCE INSTALL quack FROM '{local_extension_repo}'; " + cfg["on_init"]
    connection = next(v["env_value"] for v in cfg["test_env"] if v["env_name"] == "DUCKLAKE_CONNECTION")

    if not args.no_install:
        if not list(local_extension_repo.rglob("quack.duckdb_extension")):
            print(
                f"error: no quack.duckdb_extension under {local_extension_repo}\n"
                "       build with ENABLE_QUACK=ON (e.g. `ENABLE_QUACK=ON make release`).",
                file=sys.stderr,
            )
            return 2
        print(f"verifying locally-built quack from {local_extension_repo} ...", flush=True)
        ok, detail = verify_local_quack(duckdb_bin, local_extension_repo)
        if not ok:
            print(f"error: {detail}", file=sys.stderr)
            return 2
        print("  ok", flush=True)

    workers = create_workers(max(1, min(args.workers, len(selected))), args.port, build_dir, cfg)
    for worker in workers:
        if port_in_use(worker.port):
            print(
                f"error: port {worker.port} already in use — stop the existing process first",
                file=sys.stderr,
            )
            return 2

    print(
        f"running {len(selected)} test(s) on {len(workers)} worker(s); {skipped_by_config} skipped via quack.json",
        flush=True,
    )
    print(f"build dir: {build_dir}", flush=True)
    print("-" * 72, flush=True)

    results: list[TestResult] = []
    counts = {"passed": 0, "failed": 0, "timeout": 0, "infra": 0, "skipped": 0}
    overall_start = time.monotonic()

    lock = threading.Lock()
    stop = threading.Event()
    # Only the worker on the port of quack.json runs the tests that name it, and it runs them first
    named_worker = next((worker for worker in workers if connection.endswith(f":{worker.port}")), None)
    named = deque(t for t in selected if named_worker is not None and names_connection(t, connection))
    shared = deque(t for t in selected if t not in set(named))

    def next_test(worker: Worker) -> Path | None:
        with lock:
            if named and worker is named_worker:
                return named.popleft()
            return shared.popleft() if shared else None

    def report(result: TestResult) -> None:
        with lock:
            results.append(result)
            counts[result.status] = counts.get(result.status, 0) + 1
            marker = {
                "passed": "ok",
                "failed": "FAIL",
                "timeout": "TIMEOUT",
                "infra": "INFRA",
                "skipped": "skip",
            }.get(result.status, result.status)
            rel = result.path.relative_to(REPO_ROOT)
            print(f"[{len(results):>4}/{len(selected)}] {rel} ... {marker} ({result.duration:.2f}s)", flush=True)
            if result.status != "passed" and result.detail:
                print("=" * 72, flush=True)
                print(f"FAILURE: {rel}", flush=True)
                print("-" * 72, flush=True)
                print(result.detail, flush=True)
                print("=" * 72, flush=True)
            if args.stop_on_fail and result.status in {"failed", "timeout", "infra"} and not stop.is_set():
                print("--stop-on-fail set; aborting after first failure", flush=True)
                stop.set()

    def run_worker(worker: Worker) -> None:
        while not stop.is_set() and (test_path := next_test(worker)) is not None:
            report(run_one_test(unittest_bin, worker, test_path, duckdb_bin, args.token, args.timeout))

    with ThreadPoolExecutor(len(workers)) as executor:
        try:
            for future in [executor.submit(run_worker, worker) for worker in workers]:
                future.result()
        except BaseException:
            stop.set()
            raise

    overall = time.monotonic() - overall_start
    total = len(results)
    failed_results = [r for r in results if r.status in {"failed", "timeout", "infra"}]

    print("=" * 72, flush=True)
    if failed_results:
        print(f"Failed tests ({len(failed_results)}):", flush=True)
        for r in failed_results:
            rel = r.path.relative_to(REPO_ROOT)
            print("-" * 72, flush=True)
            print(f"[{r.status.upper()}] {rel} ({r.duration:.2f}s)", flush=True)
            if r.detail:
                for line in r.detail.splitlines():
                    print(f"  {line}", flush=True)
        print("=" * 72, flush=True)

    print(
        f"summary: {counts['passed']} passed, {counts['failed']} failed, "
        f"{counts['timeout']} timeout, {counts['infra']} infra-error "
        f"in {overall:.1f}s",
        flush=True,
    )
    print(f"passed: {counts['passed']}/{total}", flush=True)

    if failed_results:
        print("\nFailed test list:", flush=True)
        for r in failed_results:
            print(f"  [{r.status}] {r.path.relative_to(REPO_ROOT)}", flush=True)
        return 1
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print("\ninterrupted", file=sys.stderr)
        sys.exit(130)
