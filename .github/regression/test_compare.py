import io
import os
import random
import re
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import compare
import run
from benchmark import BENCHMARK_NOT_FOUND_MESSAGE

test_runner = compare.test_runner


def measurement(old_timing, new_timing):
    return test_runner.benchmark_measurement([old_timing] * 5, [new_timing] * 5)


class FreshBudgetTest(unittest.TestCase):
    """Starts every test with an unspent confirmation budget"""

    def setUp(self):
        patcher = mock.patch.object(compare, "_confirmation_seconds", 0.0)
        patcher.start()
        self.addCleanup(patcher.stop)


class FakeRunner:
    """Times a benchmark within 2% of a fixed duration, with noise that only depends on the seed"""

    def __init__(self, label, seconds, seed, failure=None):
        self.label = label
        self.seconds = seconds
        self.random = random.Random(seed)
        self.failure = failure

    def run(self, benchmark, timed_runs):
        if self.failure:
            return None, self.failure
        return [self.seconds * self.random.uniform(0.98, 1.02) for _ in range(timed_runs)], None


def compare_benchmark(change, seconds=0.2, old_failure=None, new_failure=None):
    """Compares a PR that takes change times as long as the base, and returns the result and output"""
    old = FakeRunner("Base", seconds, 1, old_failure)
    new = FakeRunner("PR", seconds * change, 2, new_failure)
    with mock.patch("sys.stdout", new_callable=io.StringIO) as stdout:
        result = compare.run_adaptive_benchmark(old, new, "benchmark/example.benchmark", True, True)
    return result, stdout.getvalue()


class ScriptedRunner:
    """Replays the timings of one batch after the other, and fails once they run out"""

    def __init__(self, label, batches, order):
        self.label = label
        self.batches = list(batches)
        self.order = order

    def run(self, benchmark, timed_runs):
        self.order.append(self.label)
        if not self.batches:
            return None, f"{self.label} crashed"
        return list(self.batches.pop(0)), None


def compare_batches(old_batches, new_batches, verbose=True):
    """Compares runners that replay these batches, and returns the result, the output and the order of the runs"""
    order = []
    old = ScriptedRunner("Base", old_batches, order)
    new = ScriptedRunner("PR", new_batches, order)
    with mock.patch("sys.stdout", new_callable=io.StringIO) as stdout:
        result = compare.run_adaptive_benchmark(old, new, "benchmark/example.benchmark", True, verbose)
    return result, stdout.getvalue(), order


class MeasurementOutcomeTest(unittest.TestCase):
    def test_regression_requires_ratio_and_floor(self):
        cases = {
            "both": (measurement(0.2, 0.24), test_runner.OUTCOME_REGRESSION),
            "just above the floor": (measurement(0.05, 0.056), test_runner.OUTCOME_REGRESSION),
            "exactly at the floor": (measurement(0.01, 0.015), test_runner.OUTCOME_REGRESSION),
            "at the floor despite rounding": (measurement(0.025, 0.03), test_runner.OUTCOME_REGRESSION),
            "at the floor from larger medians": (measurement(0.04, 0.045), test_runner.OUTCOME_REGRESSION),
            "below the floor": (measurement(0.03, 0.0345), test_runner.OUTCOME_NO_REGRESSION),
            "below the limit": (measurement(10.0, 10.5), test_runner.OUTCOME_NO_REGRESSION),
            "unchanged": (measurement(0.2, 0.2), test_runner.OUTCOME_NO_REGRESSION),
        }
        for name, (value, outcome) in cases.items():
            with self.subTest(name):
                self.assertEqual(compare.measurement_outcome(value), outcome)

    def test_status_reports_the_floor(self):
        cases = {
            "regression": (measurement(0.2, 0.24), "regression"),
            "below the floor": (measurement(0.03, 0.0345), compare.BELOW_FLOOR_STATUS),
            "slower": (measurement(0.2, 0.21), "slower"),
            "faster": (measurement(0.2, 0.18), "faster"),
        }
        for name, (value, status) in cases.items():
            with self.subTest(name):
                self.assertEqual(compare.measurement_status(value), status)
        self.assertNotRegex(compare.BELOW_FLOOR_STATUS, r"regression$")

    def test_regression_requires_slower_fastest_runs(self):
        base = [0.2] * 5
        cases = {
            "every run": (base, [0.26] * 5, test_runner.OUTCOME_REGRESSION),
            "only the slow runs": (base, [0.2, 0.2, 0.26, 0.26, 0.26], test_runner.OUTCOME_NO_REGRESSION),
            "exactly at the limit": (base, [0.21, 0.26, 0.26, 0.26, 0.26], test_runner.OUTCOME_REGRESSION),
            "just below the limit": (base, [0.2099, 0.26, 0.26, 0.26, 0.26], test_runner.OUTCOME_NO_REGRESSION),
            "a slow base run": ([0.2, 0.2, 0.2, 0.2, 0.9], [0.26] * 5, test_runner.OUTCOME_REGRESSION),
        }
        for name, (old_timings, new_timings, outcome) in cases.items():
            with self.subTest(name):
                value = test_runner.benchmark_measurement(old_timings, new_timings)
                self.assertEqual(compare.measurement_outcome(value), outcome)

    def test_fastest_runs_include_the_initial_pairs(self):
        noisy = test_runner.benchmark_measurement([0.24] * 5, [0.25, 0.3, 0.3, 0.3, 0.3])
        steady = measurement(0.24, 0.3)
        cases = {
            "noisy alone": (noisy, None, test_runner.OUTCOME_NO_REGRESSION),
            "noisy after slower initial runs": (noisy, measurement(0.3, 0.3), test_runner.OUTCOME_NO_REGRESSION),
            "noisy after a faster base run": (noisy, measurement(0.2, 0.3), test_runner.OUTCOME_REGRESSION),
            "steady alone": (steady, None, test_runner.OUTCOME_REGRESSION),
            "steady after slower initial runs": (steady, measurement(0.3, 0.3), test_runner.OUTCOME_REGRESSION),
            "steady after a faster PR run": (steady, measurement(0.3, 0.2), test_runner.OUTCOME_NO_REGRESSION),
        }
        for name, (value, initial, outcome) in cases.items():
            with self.subTest(name):
                self.assertEqual(compare.measurement_outcome(value, initial), outcome)

    def test_status_reports_the_noise_guard(self):
        noisy = test_runner.benchmark_measurement([0.2] * 5, [0.204, 0.204, 0.26, 0.26, 0.26])
        steady = measurement(0.2, 0.26)
        status = "slower (fastest runs +2.0%, below the +5.0% noise guard)"
        self.assertEqual(compare.measurement_status(noisy), status)
        self.assertEqual(compare.measurement_status(steady, False, measurement(0.2, 0.204)), status)
        self.assertEqual(compare.measurement_status(steady, False, measurement(0.2, 0.26)), "regression")
        self.assertNotRegex(compare.noise_guard_status(1.02), r"regression$")
        below_floor = test_runner.benchmark_measurement([0.03] * 5, [0.03, 0.03, 0.0345, 0.0345, 0.0345])
        self.assertEqual(compare.measurement_status(below_floor), compare.BELOW_FLOOR_STATUS)


class ConfirmationRunCountTest(FreshBudgetTest):
    def test_slow_benchmarks_confirm_on_fewer_pairs(self):
        cases = {
            "slow": (measurement(10.0, 11.5), 10),
            "medium": (measurement(0.2, 0.23), 15),
            "fast": (measurement(0.025, 0.03), 100),
        }
        for name, (value, count) in cases.items():
            with self.subTest(name):
                self.assertEqual(compare.confirmation_run_count(value), count)
                self.assertLessEqual(compare.confirmation_run_count(value), compare.DUCKDB_CONFIRMATION_RUN_COUNT(value))

    def test_spending_stops_at_the_budget_while_cheap_candidates_still_confirm(self):
        slow = measurement(30.0, 33.0)
        self.assertEqual(compare.confirmation_run_count(slow), 10)
        self.assertEqual(compare.confirmation_run_count(slow), 0)
        self.assertEqual(compare.confirmation_run_count(measurement(0.025, 0.03)), 100)
        self.assertLessEqual(compare._confirmation_seconds, compare.CONFIRMATION_BUDGET_SECONDS)

    def test_a_nearly_spent_budget_shrinks_confirmations_to_what_remains(self):
        compare._confirmation_seconds = compare.CONFIRMATION_BUDGET_SECONDS - 3.0
        self.assertEqual(compare.confirmation_run_count(measurement(0.025, 0.03)), 50)

    def test_a_denied_confirmation_reserves_nothing(self):
        self.assertEqual(compare.confirmation_run_count(measurement(200.0, 220.0)), 0)
        self.assertEqual(compare._confirmation_seconds, 0.0)

    def test_a_regression_reserves_the_pairs_it_lacks(self):
        regression = measurement(0.2, 0.25)
        self.assertEqual(compare.regression_run_count(regression, 10), 20)
        self.assertAlmostEqual(compare._confirmation_seconds, 20 * 0.45)
        self.assertEqual(compare.regression_run_count(regression, 25), 5)
        self.assertAlmostEqual(compare._confirmation_seconds, 25 * 0.45)
        for confirmed in (30, 100):
            with self.subTest(confirmed=confirmed):
                self.assertEqual(compare.regression_run_count(regression, confirmed), 0)
                self.assertAlmostEqual(compare._confirmation_seconds, 25 * 0.45)

    def test_a_nearly_spent_budget_shrinks_the_pairs_of_a_regression_to_what_remains(self):
        regression = measurement(0.2, 0.25)
        compare._confirmation_seconds = compare.CONFIRMATION_BUDGET_SECONDS - 5.0
        self.assertEqual(compare.regression_run_count(regression, 10), 10)
        self.assertEqual(compare.regression_run_count(regression, 20), 0)
        self.assertAlmostEqual(compare._confirmation_seconds, compare.CONFIRMATION_BUDGET_SECONDS - 0.5)


class AdaptiveBenchmarkTest(FreshBudgetTest):
    def test_unchanged_benchmarks_end_after_the_initial_pairs(self):
        result, output = compare_benchmark(1.0)
        self.assertEqual((result.initial_runs, result.confirmation_runs), (test_runner.INITIAL_RUNS, 0))
        self.assertEqual(test_runner.classify_result(result), test_runner.BUCKET_UNCHANGED)
        self.assertNotIn("confirm:", output)

    def test_a_confirmed_regression_fails_on_duckdbs_minimum_of_pairs(self):
        result, output = compare_benchmark(1.12)
        self.assertEqual(result.confirmation_runs, test_runner.MIN_CONFIRMATION_RUNS)
        self.assertEqual(test_runner.classify_result(result), test_runner.BUCKET_REGRESSION)
        capped = r"(?m)^confirm: benchmark/example\.benchmark: (\d+) pairs \| .* \| regression on fewer than 30 pairs; "
        capped_runs, more_runs = re.search(capped + r"measuring (\d+) more$", output).groups()
        self.assertGreaterEqual(int(capped_runs), compare.MIN_CONFIRMATION_RUNS)
        self.assertEqual(int(capped_runs) + int(more_runs), test_runner.MIN_CONFIRMATION_RUNS)
        self.assertRegex(output, r"confirm: benchmark/example\.benchmark: 30 pairs \| .* \| regression$")
        self.assertEqual(run.REGRESSED.findall(output), ["benchmark/example.benchmark"])

    def test_a_regression_only_in_the_slow_runs_is_noise(self):
        result, output, _ = compare_batches([[0.2] * 5] * 5, [[0.2, 0.2, 0.26, 0.26, 0.26]] * 5)
        self.assertEqual((result.initial_runs, result.confirmation_runs), (10, 15))
        self.assertEqual(test_runner.classify_result(result), test_runner.BUCKET_SLOWER)
        status = "slower (fastest runs +0.0%, below the +5.0% noise guard)"
        self.assertIn(f"confirm: benchmark/example.benchmark: 15 pairs | median change +30.0% | {status}\n", output)
        self.assertEqual(run.REGRESSED.findall(output), [])
        self.assertAlmostEqual(compare._confirmation_seconds, 15 * 0.46)

    def test_a_fast_initial_run_keeps_slow_confirmation_runs_from_failing(self):
        initial = [[0.2, 0.26, 0.26, 0.26, 0.26]] * 2
        result, output, _ = compare_batches([[0.2] * 5] * 5, initial + [[0.26] * 5] * 3)
        self.assertEqual(result.confirmation_runs, 15)
        self.assertEqual(test_runner.classify_result(result), test_runner.BUCKET_SLOWER)
        self.assertIn("slower (fastest runs +0.0%, below the +5.0% noise guard)\n", output)
        self.assertEqual(run.REGRESSED.findall(output), [])

    def test_a_regression_that_more_pairs_do_not_confirm_is_only_slower(self):
        result, output, _ = compare_batches([[1.0] * 5] * 8, [[1.15] * 5] * 4 + [[1.06] * 5] * 4)
        self.assertEqual((result.initial_runs, result.confirmation_runs), (10, 30))
        self.assertEqual(test_runner.classify_result(result), test_runner.BUCKET_SLOWER)
        capped = "10 pairs | median change +15.0% | regression on fewer than 30 pairs; measuring 20 more\n"
        self.assertIn(f"confirm: benchmark/example.benchmark: {capped}", output)
        self.assertIn("confirm: benchmark/example.benchmark: 30 pairs | median change +6.0% | slower\n", output)
        self.assertEqual(run.REGRESSED.findall(output), [])
        self.assertAlmostEqual(compare._confirmation_seconds, 30 * 2.15)

    def test_a_fast_run_in_the_extra_pairs_keeps_a_regression_from_failing(self):
        # The initial pairs change by +20%, so the lines below can only show the change of the confirmation pairs
        new_batches = [[1.2] * 5] * 2 + [[1.15] * 5] * 2 + [[1.0, 1.15, 1.15, 1.15, 1.15]] + [[1.15] * 5] * 3
        result, output, _ = compare_batches([[1.0] * 5] * 8, new_batches)
        self.assertEqual((result.initial_runs, result.confirmation_runs), (10, 30))
        self.assertEqual(test_runner.classify_result(result), test_runner.BUCKET_SLOWER)
        capped = "10 pairs | median change +15.0% | regression on fewer than 30 pairs; measuring 20 more\n"
        self.assertIn(f"confirm: benchmark/example.benchmark: {capped}", output)
        status = "slower (fastest runs +0.0%, below the +5.0% noise guard)"
        self.assertIn(f"confirm: benchmark/example.benchmark: 30 pairs | median change +15.0% | {status}\n", output)
        self.assertEqual(run.REGRESSED.findall(output), [])
        self.assertAlmostEqual(compare._confirmation_seconds, 10 * 2.2 + 20 * 2.15)

    def test_more_pairs_do_not_stop_early(self):
        # Both builds take 2 s for two batches, which puts the first ten of the extra pairs within noise
        old_batches = [[1.0] * 5] * 4 + [[2.0] * 5] * 2 + [[1.0] * 5] * 2
        new_batches = [[1.15] * 5] * 4 + [[2.0] * 5] * 2 + [[1.15] * 5] * 2
        result, output, _ = compare_batches(old_batches, new_batches)
        self.assertEqual((result.initial_runs, result.confirmation_runs), (10, 30))
        self.assertEqual(test_runner.classify_result(result), test_runner.BUCKET_REGRESSION)
        self.assertIn("confirm: benchmark/example.benchmark: 30 pairs | median change +15.0% | regression\n", output)
        self.assertEqual(run.REGRESSED.findall(output), ["benchmark/example.benchmark"])

    def test_more_pairs_keep_alternating_which_runner_goes_first(self):
        result, output, order = compare_batches([[0.2] * 5] * 8, [[0.23] * 5] * 8, verbose=False)
        self.assertEqual((result.initial_runs, result.confirmation_runs), (10, 30))
        self.assertEqual(test_runner.classify_result(result), test_runner.BUCKET_REGRESSION)
        self.assertEqual(order, ["Base", "PR", "PR", "Base"] * 4)
        self.assertEqual(output, "")

    def test_a_failure_while_measuring_more_pairs_fails_the_benchmark(self):
        result, output, _ = compare_batches([[1.0] * 5] * 8, [[1.15] * 5] * 5)
        self.assertIn("measuring 20 more\n", output)
        self.assertEqual(result.outcome, test_runner.OUTCOME_FAILURE)
        self.assertEqual((result.initial_runs, result.confirmation_runs), (10, 15))
        self.assertEqual((result.old_failure, result.new_failure.splitlines()[0]), (None, "PR crashed"))
        self.assertIsNotNone(result.initial_measurement)
        self.assertEqual(run.REGRESSED.findall(output), [])

    def test_a_nearly_spent_budget_measures_only_the_pairs_it_still_covers(self):
        cases = {"five more pairs": (11.5, 20, 25), "no more pairs": (7.0, 15, 15)}
        for name, (remaining, capped, measured) in cases.items():
            with self.subTest(name):
                compare._confirmation_seconds = compare.CONFIRMATION_BUDGET_SECONDS - remaining
                result, output = compare_benchmark(1.12)
                self.assertEqual(result.confirmation_runs, measured)
                self.assertEqual(test_runner.classify_result(result), test_runner.BUCKET_REGRESSION)
                self.assertEqual(output.count(f"measuring {measured - capped} more\n"), output.count("measuring"))
                self.assertEqual(output.count("measuring"), 1 if measured > capped else 0)
                verdict = rf"confirm: benchmark/example\.benchmark: {measured} pairs \| .* \| regression$"
                self.assertRegex(output, verdict)
                self.assertLessEqual(compare._confirmation_seconds, compare.CONFIRMATION_BUDGET_SECONDS)

    def test_a_regression_below_the_floor_is_only_slower(self):
        result, output = compare_benchmark(1.15, seconds=0.025)
        self.assertEqual(result.confirmation_runs, 100)
        self.assertEqual(test_runner.classify_result(result), test_runner.BUCKET_SLOWER)
        self.assertIn(compare.BELOW_FLOOR_STATUS, output)
        self.assertNotRegex(output, r"\| regression$")

    def test_a_spent_budget_decides_on_the_initial_pairs(self):
        compare._confirmation_seconds = compare.CONFIRMATION_BUDGET_SECONDS
        result, output = compare_benchmark(1.12)
        self.assertEqual((result.initial_runs, result.confirmation_runs), (test_runner.INITIAL_RUNS, 0))
        self.assertEqual(test_runner.classify_result(result), test_runner.BUCKET_REGRESSION)
        self.assertRegex(output, r"samples: benchmark/example\.benchmark: 10 pairs \| .* \| regression$")
        self.assertNotIn("confirm:", output)

    def test_a_spent_budget_passes_noise_on_the_initial_pairs(self):
        compare._confirmation_seconds = compare.CONFIRMATION_BUDGET_SECONDS
        result, output, _ = compare_batches([[0.2] * 5] * 2, [[0.2, 0.2, 0.26, 0.26, 0.26]] * 2)
        self.assertEqual((result.initial_runs, result.confirmation_runs), (test_runner.INITIAL_RUNS, 0))
        self.assertEqual(test_runner.classify_result(result), test_runner.BUCKET_SLOWER)
        status = "slower (fastest runs +0.0%, below the +5.0% noise guard)"
        self.assertIn(f"samples: benchmark/example.benchmark: 10 pairs | median change +30.0% | {status}\n", output)
        self.assertEqual(run.REGRESSED.findall(output), [])

    def test_failures_keep_duckdb_handling(self):
        result, _ = compare_benchmark(1.0, new_failure="PR crashed")
        self.assertEqual(result.outcome, test_runner.OUTCOME_FAILURE)
        self.assertEqual(test_runner.classify_result(result), test_runner.BUCKET_FAILURE)

    def test_missing_base_keeps_duckdb_handling(self):
        result, _ = compare_benchmark(1.0, old_failure=BENCHMARK_NOT_FOUND_MESSAGE)
        self.assertEqual(result.outcome, test_runner.OUTCOME_MISSING_BASE)


def fake_runner(path, seconds):
    """Writes a benchmark runner program that reports the fixed timing of each benchmark, or its timings in turn"""
    path.write_text(
        f"#!{sys.executable}\n"
        "import sys\n"
        f"seconds = {seconds!r}[sys.argv[1]]\n"
        "timings = seconds if isinstance(seconds, list) else [seconds]\n"
        "runs = int(sys.argv[sys.argv.index('--timed-runs') + 1])\n"
        "print('name\\trun\\ttiming', file=sys.stderr)\n"
        "for run in range(runs):\n"
        "    print(f'{sys.argv[1]}\\t{run}\\t{timings[run % len(timings)]}', file=sys.stderr)\n",
        encoding="utf-8",
    )
    path.chmod(0o755)
    return str(path)


class RegressionJobTest(unittest.TestCase):
    def run_job(self, timings, *arguments):
        """Runs the job on fake runners with these base and PR timings, and returns its exit code and output"""
        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            benchmarks = directory / "micro.csv"
            benchmarks.write_text("\n".join(timings) + "\n", encoding="utf-8")
            old = fake_runner(directory / "old", {benchmark: base for benchmark, (base, _) in timings.items()})
            new = fake_runner(directory / "new", {benchmark: head for benchmark, (_, head) in timings.items()})
            arguments = ["--benchmarks", str(benchmarks), "--old", old, "--new", new, *arguments]
            render = mock.patch.object(run, "render_root", lambda repository, root, benchmarks, catalog: root.mkdir())
            with render, mock.patch.dict(os.environ, {"CI": "false", "GITHUB_STEP_SUMMARY": ""}):
                with mock.patch.object(run.sys, "stdout", new_callable=io.StringIO) as stdout:
                    code = run.main(arguments)
        return code, stdout.getvalue()

    def test_only_confirmed_regressions_beyond_the_floor_fail(self):
        changes = {
            "benchmark/faster.benchmark": (0.1, 0.8),
            "benchmark/slower.benchmark": (0.1, 1.05),
            "benchmark/regressed.benchmark": (0.1, 1.12),
            "benchmark/below_floor.benchmark": (0.04, 1.12),
        }
        timings = {benchmark: (seconds, seconds * change) for benchmark, (seconds, change) in changes.items()}
        code, output = self.run_job(timings, "--early-stop")
        self.assertEqual(code, 1)
        self.assertIn("confirm: benchmark/faster.benchmark: 40 pairs | median change -20.0% | faster\n", output)
        self.assertIn("confirm: benchmark/slower.benchmark: 30 pairs | median change +5.0% | slower\n", output)
        self.assertIn("confirm: benchmark/regressed.benchmark: 30 pairs | median change +12.0% | regression\n", output)
        self.assertIn(
            f"confirm: benchmark/below_floor.benchmark: 75 pairs | median change +12.0% | {compare.BELOW_FLOOR_STATUS}\n",
            output,
        )
        self.assertIn("::error::benchmark/regressed.benchmark (micro) is at least 10% and 5 ms slower", output)
        self.assertNotIn("::error::benchmark/below_floor.benchmark", output)
        self.assertNotIn("::error::benchmark/slower.benchmark", output)
        self.assertIn("below the floor reports as slower", output)

    def test_noise_passes_and_a_regression_fails_on_thirty_pairs(self):
        timings = {
            "benchmark/noisy.benchmark": (0.1, [0.1, 0.1, 0.13, 0.13, 0.13]),
            "benchmark/slow.benchmark": (1.0, 1.12),
        }
        code, output = self.run_job(timings, "--early-stop")
        self.assertEqual(code, 1)
        guarded = "slower (fastest runs +0.0%, below the +5.0% noise guard)"
        self.assertIn(f"confirm: benchmark/noisy.benchmark: 30 pairs | median change +30.0% | {guarded}\n", output)
        capped = "10 pairs | median change +12.0% | regression on fewer than 30 pairs; measuring 20 more\n"
        self.assertIn(f"confirm: benchmark/slow.benchmark: {capped}", output)
        self.assertIn("confirm: benchmark/slow.benchmark: 30 pairs | median change +12.0% | regression\n", output)
        self.assertEqual(output.count("::error::"), 1)
        self.assertIn("::error::benchmark/slow.benchmark (micro) is at least 10% and 5 ms slower", output)
        self.assertIn("+5.0% slower than the fastest base run; otherwise the benchmark reports as slower", output)
        self.assertIn("the fastest runs are taken over the initial and the confirmation pairs; a regression", output)
        self.assertIn("a regression is measured on at least 30 confirmation pairs while the budget lasts", output)

    def test_fixed_samples_pass_noise_as_well(self):
        timings = {"benchmark/noisy.benchmark": (0.1, [0.1, 0.1, 0.13, 0.13, 0.13])}
        code, output = self.run_job(timings, "--samples", "10")
        self.assertEqual(code, 0)
        guarded = "slower (fastest runs +0.0%, below the +5.0% noise guard)"
        self.assertIn(f"samples: benchmark/noisy.benchmark: 10 pairs | median change +30.0% | {guarded}\n", output)
        self.assertNotIn("::error::", output)
        self.assertIn("+5.0% slower than the fastest base run; otherwise the benchmark reports as slower", output)
        self.assertNotIn("confirmation pairs", output)

    def test_the_batch_size_applies_to_initial_and_confirmation_pairs(self):
        _, output = self.run_job({"benchmark/example.benchmark": (0.1, 0.105)}, "--batch-size", "4")
        self.assertIn("initial: benchmark/example.benchmark: 12 pairs", output)
        self.assertIn("confirm: benchmark/example.benchmark: 32 pairs", output)


if __name__ == "__main__":
    unittest.main()
