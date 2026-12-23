#!/usr/bin/env python3
"""Runs the tests of a config that names one resource, a database or a port, on several workers at the same time.

Every worker has a copy of the config in which --resource has a value of its own, and runs one batch of tests after the
other with run_tests.py. A number, like a port, is counted up, and a name gets the suffix _1, _2 and so on. The first
worker keeps the resource of the config, and runs the tests that name the resource themselves.

Example, with the databases ducklakedb, ducklakedb_1 and ducklakedb_2:
    scripts/run_sharded_tests.py --workers 3 --resource ducklakedb --test-config test/configs/postgres.json "test/sql/*"
"""

import argparse
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
RUN_TESTS = REPO_ROOT / "duckdb" / "scripts" / "ci" / "run_tests.py"
SUMMARY = re.compile(r"^(?:❌ )?ran tests: (\d+) passed, (?:(\d+) failed, )?(\d+) skipped", re.MULTILINE)


def resource_of(resource, worker):
    if worker == 0:
        return resource
    return str(int(resource) + worker) if resource.isdigit() else f"{resource}_{worker}"


def list_tests(unittest, config, arguments):
    command = [sys.executable, str(RUN_TESTS), unittest, "--list-tests", "--test-config", str(config), *arguments]
    output = subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True).stdout
    names = (line.split("\t", 1)[0].strip() for line in output.splitlines())
    return [name for name in names if name.endswith((".test", ".test_slow"))]


def names_resource(test, resource, directory):
    path = directory / test.removeprefix("sql:")
    text = path.read_text(encoding="utf-8", errors="replace") if path.is_file() else ""
    return re.search(rf"\b{re.escape(resource)}\b", text) is not None


def batches(tests, size):
    return deque(tests[start : start + size] for start in range(0, len(tests), size))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--resource", required=True, help="the database or the port that the config names")
    parser.add_argument("--workers", type=int, default=max(1, (os.cpu_count() or 1) * 3 // 4))
    parser.add_argument("--batch-size", type=int, default=20)
    parser.add_argument("--retry", type=int, default=0, help="how often run_tests.py repeats a test that failed")
    parser.add_argument("--test-config", required=True, type=Path)
    parser.add_argument("--unittest", type=Path, default=Path("build/release/test/unittest"))
    parser.add_argument("--test-dir", type=Path, default=REPO_ROOT, help="directory that the tests run in")
    parser.add_argument("--test-root", action="append", default=[], help="directory of the tests in --test-dir")
    parser.add_argument("patterns", nargs="*")
    args = parser.parse_args()

    # run_tests.py runs in --test-dir, so every path it gets is absolute
    unittest, test_dir, config = str(args.unittest.resolve()), args.test_dir.resolve(), args.test_config.resolve()
    options = ["--test-dir", str(test_dir)]
    for root in args.test_root:
        options += ["--test-root", str(test_dir / root)]
    text = config.read_text(encoding="utf-8")
    if args.resource not in text:
        raise SystemExit(f"{config} does not name {args.resource}")

    tests = list_tests(unittest, config, [*options, *args.patterns])
    if not tests:
        raise SystemExit("no tests selected")
    named = [test for test in tests if names_resource(test, args.resource, test_dir)]
    named_batches = batches(named, args.batch_size)
    shared_batches = batches([test for test in tests if test not in set(named)], args.batch_size)
    print(f"running {len(tests)} tests on {args.workers} workers, {len(named)} of them on the first", flush=True)

    lock = threading.Lock()
    counts = Counter()
    failed_batches = 0
    start = time.monotonic()

    def next_batch(worker):
        with lock:
            if worker == 0 and named_batches:
                return named_batches.popleft()
            return shared_batches.popleft() if shared_batches else None

    def run_worker(worker, directory):
        nonlocal failed_batches
        worker_config, test_list = config, Path(directory) / f"tests_{worker}.txt"
        if worker > 0:
            worker_config = Path(directory) / f"{config.stem}_{worker}.json"
            worker_config.write_text(text.replace(args.resource, resource_of(args.resource, worker)), encoding="utf-8")
        command = [sys.executable, str(RUN_TESTS), unittest, *options, "--workers", "1", "--retry", str(args.retry)]
        command += ["--test-config", str(worker_config), "-f", str(test_list)]
        while (batch := next_batch(worker)) is not None:
            test_list.write_text("\n".join(batch) + "\n", encoding="utf-8")
            process = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            summary = SUMMARY.search(process.stdout)
            with lock:
                if summary:
                    counts.update(passed=int(summary[1]), failed=int(summary[2] or 0), skipped=int(summary[3]))
                failed_batches += process.returncode != 0
                if process.returncode != 0 or "recovered: " in process.stdout:
                    print(f"=== worker {worker}, {args.resource} is {resource_of(args.resource, worker)}")
                    print(process.stdout, flush=True)

    with tempfile.TemporaryDirectory(prefix="ducklake-shards-") as directory:
        with ThreadPoolExecutor(args.workers) as executor:
            for future in [executor.submit(run_worker, worker, directory) for worker in range(args.workers)]:
                future.result()
    result = ", ".join(f"{counts[key]} {key}" for key in ("passed", "failed", "skipped"))
    seconds = time.monotonic() - start
    print(f"ran {len(tests)} tests: {result} in {seconds:.0f}s, {failed_batches} failed batches", flush=True)
    if failed_batches:
        return 1
    if sum(counts.values()) != len(tests):
        print(f"error: {len(tests)} tests were selected, but the batches report {sum(counts.values())}", flush=True)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
