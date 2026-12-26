"""Runs DuckDB's benchmark comparison with a regression floor, a noise guard and a strict confirmation budget"""

import math
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parents[2] / "duckdb" / "scripts" / "regression"))
import test_runner  # noqa: E402
from comparison import CONFIRMATION_TARGET_SECONDS, MAX_CONFIRMATION_RUNS, SAMPLE_BATCH_SIZE  # noqa: E402

# Runner jitter alone must not fail CI, so a regression must also lose this much time
REGRESSION_FLOOR_SECONDS = 0.005
# Subtracting float medians can fall a few ULPs short of a floor they meet exactly
FLOOR_TOLERANCE_SECONDS = 1e-9
# Runs that a busy runner slowed must not fail CI either, so the fastest runs must show half the limit as well
# A slowdown that the fastest PR run does not show is therefore reported as slower
FASTEST_RUN_LIMIT = 1.05
# Dividing float timings can fall a few ULPs short of a limit they meet exactly
FASTEST_RUN_TOLERANCE = 1e-9
# Two batches already double the initial pairs, and thirty would take minutes on the slowest benchmarks
MIN_CONFIRMATION_RUNS = 2 * SAMPLE_BATCH_SIZE
# A regression fails CI, so while the budget lasts one confirmed on fewer pairs is measured up to DuckDB's minimum
REGRESSION_CONFIRMATION_RUNS = 6 * SAMPLE_BATCH_SIZE
# Candidates share this estimated budget; once it cannot cover a minimum confirmation, the initial pairs decide
CONFIRMATION_BUDGET_SECONDS = 1200.0
BELOW_FLOOR_STATUS = f"slower (below the {round(REGRESSION_FLOOR_SECONDS * 1000)} ms regression floor)"
FASTEST_RUN_CHANGE = test_runner.format_ratio_change(FASTEST_RUN_LIMIT)

# Read the originals eagerly, so a submodule bump that renames a hook fails the import instead of going unpatched
DUCKDB_MEASUREMENT_OUTCOME = test_runner.measurement_outcome
DUCKDB_MEASUREMENT_STATUS = test_runner.measurement_status
DUCKDB_CONFIRMATION_RUN_COUNT = test_runner.confirmation_run_count
DUCKDB_RUN_ADAPTIVE_BENCHMARK = test_runner.run_adaptive_benchmark
DUCKDB_PRINT_BENCHMARK_REPORT = test_runner.print_benchmark_report

_confirmation_seconds = 0.0


def fastest_run_ratio(measurement, initial_measurement=None):
    """Compares the fastest PR run with the fastest base run, over the initial pairs as well when they are given"""
    old_fastest, new_fastest = measurement.old_min, measurement.new_min
    if initial_measurement is not None:
        old_fastest = min(old_fastest, initial_measurement.old_min)
        new_fastest = min(new_fastest, initial_measurement.new_min)
    return new_fastest / old_fastest


def noise_guard_status(fastest_ratio):
    change = test_runner.format_ratio_change(fastest_ratio)
    return f"slower (fastest runs {change}, below the {FASTEST_RUN_CHANGE} noise guard)"


def unconfirmed_status(measurement, initial_measurement=None):
    """Returns how a regression by DuckDB's limit reports when the floor or the fastest runs do not confirm it"""
    if measurement.new_timing - measurement.old_timing < REGRESSION_FLOOR_SECONDS - FLOOR_TOLERANCE_SECONDS:
        return BELOW_FLOOR_STATUS
    fastest_ratio = fastest_run_ratio(measurement, initial_measurement)
    if fastest_ratio < FASTEST_RUN_LIMIT - FASTEST_RUN_TOLERANCE:
        return noise_guard_status(fastest_ratio)
    return None


def measurement_outcome(measurement, initial_measurement=None):
    """Confirms a regression only when it loses the absolute floor and its fastest runs are slower as well"""
    outcome = DUCKDB_MEASUREMENT_OUTCOME(measurement)
    if outcome == test_runner.OUTCOME_REGRESSION and unconfirmed_status(measurement, initial_measurement):
        return test_runner.OUTCOME_NO_REGRESSION
    return outcome


def measurement_status(measurement, stopped_early=False, initial_measurement=None):
    status = DUCKDB_MEASUREMENT_STATUS(measurement, stopped_early)
    if status == "regression":
        return unconfirmed_status(measurement, initial_measurement) or status
    return status


def reserve_runs(measurement, runs, minimum):
    """Reserves the whole batches of pairs that the rest of the shared budget covers, or none below the minimum"""
    global _confirmation_seconds
    pair_seconds = measurement.old_timing + measurement.new_timing
    remaining = CONFIRMATION_BUDGET_SECONDS - _confirmation_seconds
    affordable = math.floor(max(remaining, 0.0) / pair_seconds / SAMPLE_BATCH_SIZE) * SAMPLE_BATCH_SIZE
    runs = min(runs, affordable)
    if runs < minimum:
        return 0
    # Early stops make a confirmation cheaper than its reservation, which only leaves budget unspent
    _confirmation_seconds += runs * pair_seconds
    return runs


def confirmation_run_count(measurement):
    """Keeps DuckDB's confirmation time target within the shared budget, or returns zero when it is spent"""
    faster_side_median = min(measurement.old_timing, measurement.new_timing)
    estimated_batches = math.ceil(CONFIRMATION_TARGET_SECONDS / faster_side_median / SAMPLE_BATCH_SIZE)
    runs = max(MIN_CONFIRMATION_RUNS, min(MAX_CONFIRMATION_RUNS, estimated_batches * SAMPLE_BATCH_SIZE))
    return reserve_runs(measurement, runs, MIN_CONFIRMATION_RUNS)


def regression_run_count(measurement, confirmation_runs):
    """Returns how many more pairs a regression is measured on, which the shared budget may cover only in part"""
    return reserve_runs(measurement, REGRESSION_CONFIRMATION_RUNS - confirmation_runs, SAMPLE_BATCH_SIZE)


def benchmark_result(benchmark, initial_measurement, measurement, initial_runs, confirmation_runs):
    return test_runner.BenchmarkResult(
        benchmark=benchmark,
        initial_measurement=initial_measurement,
        measurement=measurement,
        initial_runs=initial_runs,
        confirmation_runs=confirmation_runs,
        outcome=measurement_outcome(measurement, initial_measurement),
    )


def run_adaptive_benchmark(old_runner, new_runner, benchmark, early_stop, verbose, batch_size=SAMPLE_BATCH_SIZE):
    """DuckDB's adaptive comparison within the confirmation budget, with more pairs before a regression fails CI"""
    old_initial, new_initial, old_failure, new_failure, batch_index, _ = test_runner.run_paired_samples(
        old_runner, new_runner, benchmark, test_runner.INITIAL_RUNS, 0, batch_size=batch_size
    )
    initial_count = min(len(old_initial), len(new_initial))
    if old_failure or new_failure:
        if test_runner.benchmark_not_found(old_failure) and not new_failure:
            return test_runner.missing_base_benchmark_result(benchmark, old_failure, len(new_initial))
        return test_runner.failed_benchmark_result(benchmark, old_failure, new_failure, None, initial_count, 0)

    initial_measurement = test_runner.benchmark_measurement(old_initial, new_initial)
    change = test_runner.format_ratio_change(initial_measurement.ratio)
    if test_runner.within_noise(initial_measurement):
        if verbose:
            print(f"initial: {benchmark}: {initial_count} pairs | median change {change} | within ±3%; done", flush=True)
        return benchmark_result(benchmark, initial_measurement, initial_measurement, initial_count, 0)
    requested = confirmation_run_count(initial_measurement)
    if not requested:
        # The samples line carries the verdict that run.py reads, like a fixed-sample comparison
        if verbose:
            status = measurement_status(initial_measurement)
            print(f"samples: {benchmark}: {initial_count} pairs | median change {change} | {status}", flush=True)
        return benchmark_result(benchmark, initial_measurement, initial_measurement, initial_count, 0)
    if verbose:
        print(f"initial: {benchmark}: {initial_count} pairs | median change {change} | confirming with {requested} pairs", flush=True)

    old_confirmation, new_confirmation, old_failure, new_failure, batch_index, stopped_early = (
        test_runner.run_paired_samples(
            old_runner, new_runner, benchmark, requested, batch_index, early_stop, batch_size
        )
    )
    confirmation_count = min(len(old_confirmation), len(new_confirmation))
    if old_failure or new_failure:
        return test_runner.failed_benchmark_result(
            benchmark, old_failure, new_failure, initial_measurement, initial_count, confirmation_count
        )
    measurement = test_runner.benchmark_measurement(old_confirmation, new_confirmation)
    regression = measurement_outcome(measurement, initial_measurement) == test_runner.OUTCOME_REGRESSION
    requested = regression_run_count(measurement, confirmation_count) if regression else 0
    if requested:
        if verbose:
            change = test_runner.format_ratio_change(measurement.ratio)
            decision = f"regression on fewer than {REGRESSION_CONFIRMATION_RUNS} pairs; measuring {requested} more"
            print(f"confirm: {benchmark}: {confirmation_count} pairs | median change {change} | {decision}", flush=True)
        old_timings, new_timings, old_failure, new_failure, _, _ = test_runner.run_paired_samples(
            old_runner, new_runner, benchmark, requested, batch_index, batch_size=batch_size
        )
        old_confirmation += old_timings
        new_confirmation += new_timings
        confirmation_count = min(len(old_confirmation), len(new_confirmation))
        if old_failure or new_failure:
            return test_runner.failed_benchmark_result(
                benchmark, old_failure, new_failure, initial_measurement, initial_count, confirmation_count
            )
        measurement = test_runner.benchmark_measurement(old_confirmation, new_confirmation)
    if verbose:
        change = test_runner.format_ratio_change(measurement.ratio)
        status = measurement_status(measurement, stopped_early, initial_measurement)
        print(f"confirm: {benchmark}: {confirmation_count} pairs | median change {change} | {status}", flush=True)
    return benchmark_result(benchmark, initial_measurement, measurement, initial_count, confirmation_count)


def print_benchmark_report(rows, missing_base_names, common_prefix, samples, *arguments, **keywords):
    """DuckDB's report, followed by the gate of this wrapper, which its legend does not know about"""
    DUCKDB_PRINT_BENCHMARK_REPORT(rows, missing_base_names, common_prefix, samples, *arguments, **keywords)
    floor = round(REGRESSION_FLOOR_SECONDS * 1000)
    print("", flush=True)
    print(test_runner.gray(f"gate: a query regression fails CI at ≥ +10.0% and ≥ +{floor} ms; below the floor reports as slower"), flush=True)
    guard = f"noise guard: the fastest PR run must also be ≥ {FASTEST_RUN_CHANGE} slower than the fastest base run; "
    guard += "otherwise the benchmark reports as slower"
    print(test_runner.gray(guard), flush=True)
    if samples is None:
        pairs = REGRESSION_CONFIRMATION_RUNS
        adaptive = "adaptive sampling: the fastest runs are taken over the initial and the confirmation pairs; "
        adaptive += f"a regression is measured on at least {pairs} confirmation pairs while the budget lasts"
        print(test_runner.gray(adaptive), flush=True)


def apply():
    test_runner.measurement_outcome = measurement_outcome
    test_runner.measurement_status = measurement_status
    test_runner.confirmation_run_count = confirmation_run_count
    test_runner.run_adaptive_benchmark = run_adaptive_benchmark
    test_runner.print_benchmark_report = print_benchmark_report
    # The sampling description of the report reads the confirmation bounds from these globals
    test_runner.MIN_CONFIRMATION_RUNS = MIN_CONFIRMATION_RUNS


if __name__ == "__main__":
    apply()
    sys.exit(test_runner.main())
