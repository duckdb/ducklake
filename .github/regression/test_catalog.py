import shutil
import tempfile
import unittest
from pathlib import Path

from catalog import DuckDBCatalog, PostgresCatalog, SQLiteCatalog, create_catalog, expand, render, render_root


class CatalogOperationTest(unittest.TestCase):
    def test_duckdb_operations(self):
        catalog = DuckDBCatalog()
        self.assertEqual(
            expand(catalog, "attach", "IF NOT EXISTS ${lake}_pristine AS seed (READ_ONLY)"),
            ["ATTACH IF NOT EXISTS 'ducklake:${BENCHMARK_DIR}/${lake}_pristine.db' AS seed (READ_ONLY);"],
        )
        self.assertEqual(
            expand(catalog, "attach", "${work} AS lake"), ["ATTACH 'ducklake:${BENCHMARK_DIR}/${work}.db' AS lake;"]
        )
        self.assertEqual(
            expand(catalog, "copy", "${lake}_pristine TO ${work}"),
            [
                "COPY (SELECT content FROM read_blob('${BENCHMARK_DIR}/${lake}_pristine.db'))",
                "TO '${BENCHMARK_DIR}/${work}.db' (FORMAT blob);",
                "COPY (SELECT ''::BLOB AS content) TO '${BENCHMARK_DIR}/${work}.db.wal' (FORMAT blob);",
            ],
        )
        self.assertIn("TO '${BENCHMARK_DIR}/warm.db' (FORMAT blob);", expand(catalog, "create", "warm"))
        self.assertEqual(expand(catalog, "seal", "warm"), [])
        self.assertEqual(expand(catalog, "rollback", "${lake}_pristine TO ${work}"), ["ROLLBACK;"])

    def test_sqlite_operations(self):
        catalog = create_catalog("sqlite", "unused")
        self.assertIsInstance(catalog, SQLiteCatalog)
        self.assertEqual(catalog.header(), ["require sqlite_scanner", ""])
        self.assertEqual(
            expand(catalog, "attach", "IF NOT EXISTS ${work} AS lake (READ_ONLY)"),
            ["ATTACH IF NOT EXISTS 'ducklake:sqlite:${BENCHMARK_DIR}/${work}.db' AS lake (READ_ONLY);"],
        )
        self.assertEqual(
            expand(catalog, "create", "warm"),
            [
                "COPY (SELECT ''::BLOB AS content) TO '${BENCHMARK_DIR}/warm.db-journal' (FORMAT blob);",
                "COPY (SELECT ''::BLOB AS content) TO '${BENCHMARK_DIR}/warm.db-wal' (FORMAT blob);",
                "COPY (SELECT ''::BLOB AS content) TO '${BENCHMARK_DIR}/warm.db-shm' (FORMAT blob);",
                "COPY (SELECT ''::BLOB AS content) TO '${BENCHMARK_DIR}/warm.db' (FORMAT blob);",
            ],
        )
        self.assertEqual(
            expand(catalog, "copy", "seed TO work"),
            [
                "COPY (SELECT ''::BLOB AS content) TO '${BENCHMARK_DIR}/work.db-journal' (FORMAT blob);",
                "COPY (SELECT ''::BLOB AS content) TO '${BENCHMARK_DIR}/work.db-wal' (FORMAT blob);",
                "COPY (SELECT ''::BLOB AS content) TO '${BENCHMARK_DIR}/work.db-shm' (FORMAT blob);",
                "COPY (SELECT content FROM read_blob('${BENCHMARK_DIR}/seed.db'))",
                "TO '${BENCHMARK_DIR}/work.db' (FORMAT blob);",
            ],
        )
        self.assertEqual(expand(catalog, "seal", "warm"), [])
        self.assertEqual(expand(catalog, "rollback", "seed TO work"), ["ROLLBACK;"])

    def test_postgres_operations(self):
        catalog = PostgresCatalog("bench")
        self.assertEqual(
            expand(catalog, "attach", "warm AS lake (DATA_PATH '${BENCHMARK_DIR}/warm_files', READ_ONLY)"),
            [
                "ATTACH 'ducklake:postgres:dbname=${pg_database}' AS lake "
                "(METADATA_SCHEMA 'warm', DATA_PATH '${BENCHMARK_DIR}/warm_files', READ_ONLY);"
            ],
        )
        self.assertEqual(
            expand(catalog, "create", "warm")[1],
            """CALL postgres_execute('pg_admin', 'DROP SCHEMA IF EXISTS "warm" CASCADE', prepare = false);""",
        )
        copy = expand(catalog, "copy", "${lake}_pristine TO ${work}")
        self.assertEqual(copy[0], "ATTACH 'dbname=${pg_database}' AS pg_admin (TYPE postgres);")
        self.assertEqual(copy[2], "DETACH pg_admin;")
        self.assertTrue(
            copy[1].endswith(
                "SELECT pg_temp.ducklake_regression_copy(''${lake}_pristine'', ''${work}'')', prepare = false);"
            )
        )
        self.assertNotIn("\n", copy[1])
        self.assertNotIn("--", copy[1])
        self.assertIn("pg_temp.ducklake_regression_seal(''warm'')", expand(catalog, "seal", "warm")[1])
        self.assertEqual(expand(catalog, "rollback", "${lake}_pristine TO ${work}"), ["ROLLBACK;"] + copy)
        self.assertEqual(catalog.header(), ["require postgres_scanner", "", "argument pg_database bench", ""])

    def test_postgres_database_survives_the_runner_lowercasing_it(self):
        for database in ("MixedCase", "two words", "quote'"):
            with self.subTest(database=database), self.assertRaisesRegex(ValueError, "invalid PostgreSQL database"):
                PostgresCatalog(database)

    def test_rest_client_attach_renders_verbatim(self):
        line = "ATTACH 'ducklake:rest:' || getvariable('rest_uri') AS remote;"
        for catalog in (DuckDBCatalog(), SQLiteCatalog(), PostgresCatalog("bench")):
            with self.subTest(catalog=type(catalog).__name__):
                self.assertEqual(render("x.benchmark", "run\n" + line + "\n", catalog, False), "run\n" + line + "\n")
        attach = "ATTACH 'ducklake:rest:' || 'ducklake:x.db' AS remote;"
        with self.assertRaisesRegex(ValueError, r"^x\.benchmark:2: "):
            render("x.benchmark", "run\n" + attach + "\n", DuckDBCatalog(), False)

    def test_invalid_operations(self):
        catalog = DuckDBCatalog()
        for line in ("@restore lake", "@copy a b", "@attach a", "@create a'b", "@", "ATTACH 'ducklake:x.db' AS lake;"):
            with self.subTest(line=line), self.assertRaisesRegex(ValueError, r"^x\.benchmark:2: "):
                render("x.benchmark", "load\n" + line + "\n", catalog, False)


class BlockTest(unittest.TestCase):
    def test_loops_and_conditions_repeat_their_lines_and_operations(self):
        text = """load
BEGIN;
@for k in range(2)
  @for j in range(k, 3)
    @if (k + j) % 2 == 0 and not j == 2
INSERT INTO lake.t_@{k * 10 + j} SELECT @{j} + i FROM range(${rows}) t(i);
    @end
  @end
@create s@{k}
COMMIT; BEGIN;
@end
COMMIT;
"""
        lines = render("x.benchmark", text, PostgresCatalog("bench"), False).splitlines()
        self.assertEqual(lines[:3], ["load", "BEGIN;", "INSERT INTO lake.t_0 SELECT 0 + i FROM range(${rows}) t(i);"])
        self.assertEqual(lines[3:6], expand(PostgresCatalog("bench"), "create", "s0"))
        self.assertEqual(lines[6:8], ["COMMIT; BEGIN;", "INSERT INTO lake.t_11 SELECT 1 + i FROM range(${rows}) t(i);"])
        self.assertEqual(lines[8:], expand(PostgresCatalog("bench"), "create", "s1") + ["COMMIT; BEGIN;", "COMMIT;"])

    def test_invalid_blocks(self):
        cases = [
            ("@end", 2, "bare @end"),
            ("@for k in range(2)\nSELECT 1;", 2, "without @end"),
            ("@if 1\nSELECT 1;\n@end;", 4, "bare @end"),
            ("@for k range(2)\n@end", 2, "expected @for NAME in range"),
            ("@for k in range(1, 2, 3, 4)\n@end", 2, "range expected at most 3 arguments"),
            ("@for k in range(${rows})\n@end", 2, "invalid expression"),
            ("@if j\n@end", 2, "unknown loop variable j"),
            ("@if 1 // 0\n@end", 2, "by zero"),
            ("@if __import__('os')\n@end", 2, "invalid expression"),
            ("SELECT @{k};", 2, "unknown loop variable k"),
            ("@for k in range(1)\nSELECT @{(k).real};\n@end", 3, "invalid expression"),
            ("@while 1", 2, "unknown catalog operation @while"),
        ]
        for text, line, message in cases:
            with self.subTest(text=text), self.assertRaisesRegex(ValueError, rf"^x\.benchmark:{line}: .*{message}"):
                render("x.benchmark", "load\n" + text + "\n", DuckDBCatalog(), False)


class RenderRootTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.repository = Path(directory.name) / "repository"
        (self.repository / "benchmark" / "queries").mkdir(parents=True)
        (self.repository / "shared").mkdir()
        self.root = Path(directory.name) / "root"

    def write(self, path, text):
        (self.repository / path).write_text(text)

    def render(self, *benchmarks):
        render_root(self.repository, self.root, list(benchmarks), PostgresCatalog("bench"))

    def test_rendering_never_writes_outside_the_root(self):
        source = "reload\n@attach seed AS lake\n"
        self.write("shared/outside.benchmark.in", source)
        self.write("benchmark/common.inc", source)
        for include in ("shared/outside.benchmark.in", "benchmark/../shared/outside.benchmark.in"):
            with self.subTest(include=include):
                self.write("benchmark/a.benchmark", f"include {include}\n")
                with self.assertRaisesRegex(ValueError, "relative paths in benchmark/"):
                    self.render("benchmark/a.benchmark")
                shutil.rmtree(self.root)
        with self.assertRaisesRegex(ValueError, "relative paths in benchmark/"):
            self.render(str(self.repository / "benchmark" / "a.benchmark"))
        shutil.rmtree(self.root)
        self.write("benchmark/a.benchmark", "include benchmark/common.inc\n")
        self.render("benchmark/a.benchmark")
        self.assertFalse((self.root / "benchmark" / "common.inc").is_symlink())
        self.assertIn("METADATA_SCHEMA 'seed'", (self.root / "benchmark" / "common.inc").read_text())
        self.assertEqual((self.repository / "shared" / "outside.benchmark.in").read_text(), source)
        self.assertEqual((self.repository / "benchmark" / "common.inc").read_text(), source)

    def test_sql_files_read_verbatim_cannot_attach_a_lake(self):
        self.write("benchmark/queries/q1.sql", "ATTACH 'ducklake:other.db' AS lake;\n")
        # The check also reads files that are not UTF-8
        (self.repository / "benchmark" / "queries" / "q2.sql").write_bytes(b"-- caf\xe9\nSELECT 2;\n")
        self.write("benchmark/a.benchmark", "run benchmark/queries/q2.sql\n")
        self.render("benchmark/a.benchmark")
        for block in ("load benchmark/queries/q1.sql", "run benchmark/queries/q${QUERY}.sql"):
            with self.subTest(block=block):
                shutil.rmtree(self.root)
                self.write("benchmark/a.benchmark", f"{block}\n")
                with self.assertRaisesRegex(ValueError, "q1.sql attaches a DuckLake directly"):
                    self.render("benchmark/a.benchmark")

    def test_rest_client_sql_files_are_accepted(self):
        rest_sql = "ATTACH 'ducklake:rest:' || getvariable('rest_uri') AS remote;\n"
        self.write("benchmark/queries/rest.sql", rest_sql)
        self.write("benchmark/a.benchmark", "run benchmark/queries/rest.sql\n")
        self.render("benchmark/a.benchmark")
        # The SQL file should remain a symlink and its content unchanged
        rest_sql_path = self.root / "benchmark" / "queries" / "rest.sql"
        self.assertTrue(rest_sql_path.is_symlink())
        self.assertEqual(rest_sql_path.read_text(), rest_sql)

    def test_mixed_direct_and_rest_attach_in_sql_file_is_rejected(self):
        mixed_sql = (
            "ATTACH 'ducklake:rest:' || getvariable('rest_uri') AS remote;\n"
            "ATTACH 'ducklake:local.db' AS local_lake;\n"
        )
        self.write("benchmark/queries/mixed.sql", mixed_sql)
        self.write("benchmark/a.benchmark", "run benchmark/queries/mixed.sql\n")
        with self.assertRaisesRegex(ValueError, "mixed.sql attaches a DuckLake directly"):
            self.render("benchmark/a.benchmark")

    def test_renders_requested_benchmarks_and_their_includes(self):
        with tempfile.TemporaryDirectory() as directory:
            repository = Path(directory) / "repository"
            (repository / "benchmark" / "queries").mkdir(parents=True)
            (repository / "duckdb_benchmark_data").mkdir()
            (repository / "data.csv").write_text("1\n")
            (repository / "benchmark" / "queries" / "q.sql").write_text("SELECT 1;\n")
            (repository / "benchmark" / "fixture.benchmark.in").write_text("reload\n@attach seed AS lake\n")
            (repository / "benchmark" / "template.benchmark.in").write_text("include benchmark/fixture.benchmark.in\n")
            (repository / "benchmark" / "a.benchmark").write_text("template benchmark/template.benchmark.in\n")
            (repository / "benchmark" / "unused.benchmark").write_text("load\nATTACH 'ducklake:x.db' AS lake;\n")

            root = Path(directory) / "root"
            render_root(repository, root, ["benchmark/a.benchmark"], PostgresCatalog("bench"))

            self.assertTrue((root / "data.csv").is_symlink())
            self.assertTrue((root / "benchmark" / "queries" / "q.sql").is_symlink())
            self.assertFalse((root / "duckdb_benchmark_data").exists())
            self.assertFalse((root / "benchmark" / "unused.benchmark").exists())
            self.assertTrue((root / "benchmark" / "a.benchmark").read_text().startswith("require postgres_scanner\n"))
            self.assertEqual(
                (root / "benchmark" / "fixture.benchmark.in").read_text(),
                "reload\nATTACH 'ducklake:postgres:dbname=${pg_database}' AS lake (METADATA_SCHEMA 'seed');\n",
            )


if __name__ == "__main__":
    unittest.main()
