#include "catch.hpp"
#include "test_helpers.hpp"

#ifndef _WIN32
#include <sys/stat.h>
#include <unistd.h>

using namespace duckdb;

// Whether there is a file or a symbolic link, even one that leads nowhere
static bool PathExists(const string &path) {
	struct stat status;
	return lstat(path.c_str(), &status) == 0;
}

// SQL cannot create a symbolic link. Named like an SQL test, so a pattern such as test/* selects it too
TEST_CASE("test/api/test_cleanup_symbolic_link.cpp", "[ducklake]") {
	DuckDB db(nullptr);
	Connection con(db);
	for (string extension : {"ducklake", "parquet"}) {
		if (con.Query("LOAD " + extension)->HasError()) {
			SKIP_TEST("requires the " + extension + " extension");
			return;
		}
	}
	auto &fs = TestLocalFileSystem();
	auto directory = fs.CanonicalizePath(LocalTestDirectoryPath());
	// A name can have a backslash
	auto file_path = directory + "/cleanup_symbolic_link_data\\main";
	auto data_path = directory + "/cleanup_symbolic_link";
	// A file that another DuckLake wrote has such a name
	string file_name = "/ducklake-00000000-0000-0000-0000-000000000000.parquet";
	// No DuckLake writes files with such names
	string other_name = "/ducklake-00000000-0000-0000-0000-000000000000-copy.parquet";
	string puffin_name = "/ducklake-00000000-0000-0000-0000-000000000000.puffin";
	auto file = file_path + file_name;
	auto links = data_path + "/links";
	auto link = links + "/link.parquet";
	auto outer_link = links + "/outer_link.parquet";
	auto folder = data_path + "/back\\slash";
	auto folder_link = directory + "/i=1";
	fs.CreateDirectory(file_path);
	fs.CreateDirectory(directory + "/cleanup_symbolic_link_data");
	REQUIRE(symlink("cleanup_symbolic_link_data", data_path.c_str()) == 0);
	auto attach = [&](const string &path) {
		REQUIRE_NO_FAIL(con.Query("ATTACH 'ducklake:" + directory + "/cleanup_symbolic_link.db' AS lake (DATA_PATH '" +
		                          path + "', OVERRIDE_DATA_PATH true)"));
	};
	attach(data_path);

	auto add_file = [&](const string &table, const string &path) {
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE lake." + table + " (i INTEGER)"));
		REQUIRE_NO_FAIL(con.Query("CALL ducklake_add_data_files('lake', '" + table + "', '" + path + "')"));
	};
	auto drop_and_clean_up = [&](const vector<string> &tables) {
		for (auto &table : tables) {
			REQUIRE_NO_FAIL(con.Query("DROP TABLE lake." + table));
		}
		REQUIRE_NO_FAIL(con.Query("CALL ducklake_expire_snapshots('lake', older_than => now())"));
		REQUIRE_NO_FAIL(con.Query("CALL ducklake_cleanup_old_files('lake', cleanup_all => true)"));
	};

	// The cleanup of a link keeps its file, also when the link is added through another link to its folder
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT 42 AS i) TO '" + file + "'"));
	fs.CreateDirectory(links);
	REQUIRE(symlink(file.c_str(), link.c_str()) == 0);
	for (auto &name : {"/links", "/i=2"}) {
		REQUIRE(symlink(links.c_str(), (directory + name).c_str()) == 0);
	}
	add_file("value", directory + "/i=2/link.parquet");
	auto result = con.Query("SELECT i FROM lake.value");
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
	REQUIRE_NO_FAIL(con.Query("DROP TABLE lake.value"));
	add_file("link", directory + "/links/link.parquet");
	drop_and_clean_up({"link"});
	REQUIRE(!PathExists(link));
	REQUIRE(PathExists(file));

	// A column of the file replaces the value of its folder that a link leaves out, if the table can take the column
	for (auto &column :
	     vector<vector<string>> {{"INTEGER NOT NULL", "NULL::INTEGER", "3", "3"},
	                             {"TIMESTAMP_NS", "'9999-01-01'::TIMESTAMP", "2000-01-01", "2000-01-01 00:00:00"},
	                             {"DECIMAL(4, 2)", "1234::DECIMAL(4, 0)", "3", "3.00"},
	                             {"DECIMAL(6, 2)", "42::DECIMAL(4, 1)", "3", "42.00"}}) {
		auto value_folder = directory + "/i=" + column[2];
		fs.CreateDirectory(value_folder);
		REQUIRE(symlink(value_folder.c_str(), (links + "/folder").c_str()) == 0);
		REQUIRE_NO_FAIL(con.Query("COPY (SELECT " + column[1] + " AS i) TO '" + value_folder + "/file.parquet'"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE lake.folder_value (i " + column[0] + ")"));
		REQUIRE_NO_FAIL(
		    con.Query("CALL ducklake_add_data_files('lake', 'folder_value', '" + links + "/folder/file.parquet')"));
		result = con.Query("SELECT i::VARCHAR FROM lake.folder_value");
		REQUIRE(CHECK_COLUMN(result, 0, {column[3]}));
		REQUIRE_NO_FAIL(con.Query("DROP TABLE lake.folder_value"));
		fs.RemoveFile(links + "/folder");
	}

	// The file stays while a table reads it through a link
	REQUIRE(symlink(file.c_str(), link.c_str()) == 0);
	REQUIRE(symlink(link.c_str(), outer_link.c_str()) == 0);
	add_file("file", file);
	add_file("link", link);
	add_file("same_link", link);
	add_file("outer_link", outer_link);
	drop_and_clean_up({"file"});
	result = con.Query("SELECT i FROM lake.outer_link");
	REQUIRE(CHECK_COLUMN(result, 0, {42}));

	// No link stays when its file is deleted with it
	drop_and_clean_up({"link", "same_link", "outer_link"});
	for (auto &path : {file, link, outer_link}) {
		REQUIRE(!PathExists(path));
	}

	// A file that cannot be deleted stays in the schedule
	fs.CreateDirectory(folder);
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT 42 AS i) TO '" + folder + "/file.parquet'"));
	add_file("folder", folder + "/file.parquet");
	REQUIRE_NO_FAIL(con.Query("DROP TABLE lake.folder"));
	REQUIRE_NO_FAIL(con.Query("CALL ducklake_expire_snapshots('lake', older_than => now())"));
	REQUIRE(chmod(folder.c_str(), 0500) == 0);
	result = con.Query("CALL ducklake_cleanup_old_files('lake', cleanup_all => true)");
	// The superuser can delete it
	REQUIRE(result->HasError() == (geteuid() != 0));
	REQUIRE(chmod(folder.c_str(), 0700) == 0);
	drop_and_clean_up({});
	REQUIRE(!PathExists(folder + "/file.parquet"));

	// A directory in the place of a file stays, and a link to it as well
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT 42 AS i) TO '" + file + "'"));
	REQUIRE(symlink(file.c_str(), link.c_str()) == 0);
	add_file("directory", file);
	add_file("directory_link", link);
	fs.RemoveFile(file);
	fs.CreateDirectory(file);
	drop_and_clean_up({"directory", "directory_link"});
	REQUIRE(PathExists(file));
	REQUIRE(PathExists(link));
	fs.RemoveFile(link);
	fs.RemoveDirectory(file);

	// A linked folder keeps an added file, but no file that this DuckLake wrote
	REQUIRE(symlink(file_path.c_str(), folder_link.c_str()) == 0);
	REQUIRE(symlink(file_path.c_str(), (data_path + "/i=1").c_str()) == 0);
	REQUIRE(symlink(file_path.c_str(), (data_path + "/main").c_str()) == 0);
	fs.CreateDirectory(file_path + "/i=1");
	fs.CreateDirectory(file_path + "/table");
	vector<string> files = {file, file_path + "/i=1" + file_name, file_path + "/table" + other_name,
	                        file_path + "/table" + puffin_name};
	for (auto &path : files) {
		REQUIRE_NO_FAIL(con.Query("COPY (SELECT 42 AS i) TO '" + path + "' (FORMAT parquet)"));
	}
	add_file("folder_link", folder_link + file_name);
	add_file("partition_link", data_path + "/i=1" + file_name);
	add_file("schema_link", data_path + "/main" + file_name);
	add_file("partition_folder", data_path + "/main/i=1" + file_name);
	add_file("other_name", data_path + "/main/table" + other_name);
	add_file("puffin_name", data_path + "/main/table" + puffin_name);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE lake.written AS FROM range(100)"));
	REQUIRE(fs.Glob(data_path + "/main/written/*").size() == 1);
	drop_and_clean_up(
	    {"folder_link", "partition_link", "schema_link", "partition_folder", "other_name", "puffin_name", "written"});
	for (auto &path : files) {
		REQUIRE(PathExists(path));
	}
	REQUIRE(fs.Glob(data_path + "/main/written/*").empty());

	// The data path can get another name
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT 42 AS i) TO '" + data_path + "/file.parquet'"));
	add_file("file", data_path + "/file.parquet");
	add_file("schema_link", data_path + "/main" + file_name);
	REQUIRE_NO_FAIL(con.Query("DETACH lake"));
	attach(directory + "/cleanup_symbolic_link_data");
	drop_and_clean_up({"file", "schema_link"});
	REQUIRE(!PathExists(data_path + "/file.parquet"));
	REQUIRE(PathExists(file));

	// A link that leads nowhere is deleted, but not while another link can need it
	REQUIRE(symlink(file.c_str(), link.c_str()) == 0);
	REQUIRE(symlink(link.c_str(), outer_link.c_str()) == 0);
	add_file("link", link);
	add_file("outer_link", outer_link);
	fs.RemoveDirectory(file_path);
	drop_and_clean_up({"link"});
	REQUIRE(PathExists(link));
	drop_and_clean_up({"outer_link"});
	REQUIRE(!PathExists(link));
	REQUIRE(!PathExists(outer_link));
	result = con.Query("SELECT count(*) FROM __ducklake_metadata_lake.ducklake_files_scheduled_for_deletion");
	REQUIRE(CHECK_COLUMN(result, 0, {0}));

	// The access to a link that two rows name can end with the first row
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT 42 AS i) TO '" + directory + "/file.parquet'"));
	REQUIRE(symlink((directory + "/file.parquet").c_str(), link.c_str()) == 0);
	add_file("link", link);
	add_file("same_link", link);
	REQUIRE_NO_FAIL(con.Query("SET allowed_paths=['" + link + "']"));
	REQUIRE_NO_FAIL(con.Query("SET enable_external_access=false"));
	drop_and_clean_up({"link", "same_link"});
	REQUIRE(!PathExists(link));

	// The removal of the test directory stops at a link
	for (auto &path :
	     {data_path + "/i=1", data_path + "/main", data_path, folder_link, directory + "/links", directory + "/i=2"}) {
		fs.RemoveFile(path);
	}
}
#endif
