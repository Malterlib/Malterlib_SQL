// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Test_Malterlib_SQL_SQLiteDatabase_Shared.h"
#include "Test_Malterlib_SQL_DatabaseBackendShared_MigrationSchemas.h"

using namespace NMib;
using namespace NMib::NConcurrency;
using namespace NMib::NSQL;
using namespace NMib::NStr;

namespace NMib::NSQL::NTest::NDatabaseBackend
{
	struct CAdoptUniqueRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Code;
	};

	constexpr auto gc_AdoptUniqueTable = fg_SqlTable<CAdoptUniqueRow>
		(
			NStr::gc_Str<"adopt_unique">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptUniqueRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CAdoptUniqueRow::m_Code)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlUnique(NStr::gc_Str<"adopt_unique_code">, NStr::gc_Str<"code">))
		)
	;

	constexpr auto gc_InsertAdoptUnique = fg_SqlPreparedInsert(gc_AdoptUniqueTable);

	constexpr auto gc_AdoptUniqueDatabase = fg_SqlDatabase(NStr::gc_Str<"adopt_unique_database">, gc_AdoptUniqueTable);
	constexpr auto gc_AdoptUniqueSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"adopt_unique_0001">, gc_AdoptUniqueDatabase);
	constexpr auto gc_AdoptUniqueSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptUniqueSchemaVersion));
}

namespace NMib::NSQL::NTest::NSQLiteDatabase
{
	// Changing the collation from BINARY to NOCASE can change expressions that compare name.
	constexpr auto gc_AdoptCollationGeneratedTable = fg_SqlTable<CAdoptCollationRow>
		(
			NStr::gc_Str<"adopt_collation">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptCollationRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn
				(
					NStr::gc_Str<"name">
					, &CAdoptCollationRow::m_Name
					, fg_SqlColumnOptions(ESqlColumnFlag::mc_None, NStr::gc_Str<"">, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pCollationSql = &NStr::gc_Str<"NOCASE">.m_Str}})
				)
				, fg_SqlColumn
				(
					NStr::gc_Str<"featured">
					, &CAdoptCollationRow::m_Featured
					, fg_SqlColumnOptions
					(
						ESqlColumnFlag::mc_None
						, NStr::gc_Str<"">
						, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pGeneratedSql = &NStr::gc_Str<"name = 'featured'">.m_Str}}
					)
				)
			)
		)
	;
	constexpr auto gc_AdoptCollationGeneratedSchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"adopt_collation_generated_0001">
			, fg_SqlDatabase(NStr::gc_Str<"adopt_collation_generated_database">, gc_AdoptCollationGeneratedTable)
		)
	;
	constexpr auto gc_AdoptCollationGeneratedSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptCollationGeneratedSchemaVersion));

	// SQLite reads the unquoted keyword offset in the generated expression as the column.
	constexpr auto gc_AdoptCollationKeywordGeneratedTable = fg_SqlTable<CAdoptCollationRow>
		(
			NStr::gc_Str<"adopt_collation">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptCollationRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn
				(
					NStr::gc_Str<"offset">
					, &CAdoptCollationRow::m_Name
					, fg_SqlColumnOptions(ESqlColumnFlag::mc_None, NStr::gc_Str<"">, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pCollationSql = &NStr::gc_Str<"NOCASE">.m_Str}})
				)
				, fg_SqlColumn
				(
					NStr::gc_Str<"featured">
					, &CAdoptCollationRow::m_Featured
					, fg_SqlColumnOptions
					(
						ESqlColumnFlag::mc_None
						, NStr::gc_Str<"">
						, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pGeneratedSql = &NStr::gc_Str<"offset = 'featured'">.m_Str}}
					)
				)
			)
		)
	;
	constexpr auto gc_AdoptCollationKeywordGeneratedSchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"adopt_collation_keyword_generated_0001">
			, fg_SqlDatabase(NStr::gc_Str<"adopt_collation_keyword_generated_database">, gc_AdoptCollationKeywordGeneratedTable)
		)
	;
	constexpr auto gc_AdoptCollationKeywordGeneratedSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptCollationKeywordGeneratedSchemaVersion));

	struct CAdoptCaptureRow
	{
		int64 m_ID = 0;
		int64 m_True = 0;
		NStorage::TCOptional<int64> m_Flag;
	};

	// Adding a column named true can turn the Boolean literal TRUE into a column reference.
	constexpr auto gc_AdoptCaptureGeneratedTable = fg_SqlTable<CAdoptCaptureRow>
		(
			NStr::gc_Str<"adopt_capture">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptCaptureRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"true">, &CAdoptCaptureRow::m_True, ESqlColumnFlag::mc_None, NStr::gc_Str<"0">)
				, fg_SqlColumn
				(
					NStr::gc_Str<"flag">
					, &CAdoptCaptureRow::m_Flag
					, fg_SqlColumnOptions(ESqlColumnFlag::mc_None, NStr::gc_Str<"">, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pGeneratedSql = &NStr::gc_Str<"TRUE">.m_Str}})
				)
			)
		)
	;
	constexpr auto gc_AdoptCaptureGeneratedSchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"adopt_capture_generated_0001">
			, fg_SqlDatabase(NStr::gc_Str<"adopt_capture_generated_database">, gc_AdoptCaptureGeneratedTable)
		)
	;
	constexpr auto gc_AdoptCaptureGeneratedSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptCaptureGeneratedSchemaVersion));

	constexpr auto gc_AdoptCaptureTable = fg_SqlTable<CAdoptCaptureRow>
		(
			NStr::gc_Str<"adopt_capture">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptCaptureRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"true">, &CAdoptCaptureRow::m_True, ESqlColumnFlag::mc_None, NStr::gc_Str<"0">)
			)
		)
	;
	constexpr auto gc_AdoptCaptureSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"adopt_capture_0001">, fg_SqlDatabase(NStr::gc_Str<"adopt_capture_database">, gc_AdoptCaptureTable));
	constexpr auto gc_AdoptCaptureSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptCaptureSchemaVersion));

	constexpr auto gc_AdoptCollationCheckTable = fg_SqlTable<CIntegerKeyRow>
		(
			NStr::gc_Str<"adopt_collation">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CIntegerKeyRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn
				(
					NStr::gc_Str<"value">
					, &CIntegerKeyRow::m_Value
					, fg_SqlColumnOptions
					(
						ESqlColumnFlag::mc_None
						, NStr::gc_Str<"">
						,
						{
							{
								.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str
								, .m_pCollationSql = &NStr::gc_Str<"NOCASE">.m_Str
								, .m_pCustomSql = &NStr::gc_Str<"CHECK (value IN ('draft', 'done'))">.m_Str
							}
						}
					)
				)
			)
		)
	;
	constexpr auto gc_AdoptCollationCheckSchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"adopt_collation_check_0001">
			, fg_SqlDatabase(NStr::gc_Str<"adopt_collation_check_database">, gc_AdoptCollationCheckTable)
		)
	;
	constexpr auto gc_AdoptCollationCheckSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptCollationCheckSchemaVersion));

	struct CAdoptBlobRow
	{
		int64 m_ID = 0;
		NContainer::CIOByteVector m_Value;
	};

	constexpr auto gc_AdoptBlobTable = fg_SqlTable<CAdoptBlobRow>
		(
			NStr::gc_Str<"adopt_blob">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptBlobRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CAdoptBlobRow::m_Value, ESqlColumnFlag::mc_Unique)
			)
		)
	;
	constexpr auto gc_AdoptBlobSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"adopt_blob_0001">, fg_SqlDatabase(NStr::gc_Str<"adopt_blob_database">, gc_AdoptBlobTable));
	constexpr auto gc_AdoptBlobSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptBlobSchemaVersion));

	struct CSQLiteDatabase_Adoption_Tests : public NMib::NTest::CTest
	{
		void f_DoTests();
	};

	void CSQLiteDatabase_Adoption_Tests::f_DoTests()
	{
		DMibTestSuite("SQLite adopts an existing untracked table") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteAdoptUntrackedTable.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseAdoptUntrackedExistingTable(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption rejects undeclared constraints") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteAdoptUndeclaredConstraints.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseAdoptRejectsUndeclaredConstraints(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption keeps foreign key behavior") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteAdoptForeignKeyBehavior.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseAdoptKeepsForeignKeyBehavior(fg_CreateSqliteBackendFactory(DatabasePath), false);

			co_return {};
		};

		DMibTestSuite("SQLite schema rejects a view named like a declared table") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteViewNamedLikeTable.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseRejectsViewNamedLikeTable(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption rejects a unique key with a coarser collation") -> TCFuture<void>
		{
			// Replacing the live key with BINARY collation would admit values that differ only in case.
			static constexpr ch8 const *c_CreateSqls[] =
				{
					"CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, value TEXT NOT NULL COLLATE NOCASE UNIQUE)"
					, "CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, value TEXT NOT NULL, UNIQUE (value COLLATE NOCASE))"
					, "CREATE TABLE adopt_existing (id INTEGER NOT NULL, value TEXT NOT NULL COLLATE NOCASE PRIMARY KEY)"
				}
			;

			for (umint iCreateSql = 0; iCreateSql < fg_ArraySize(c_CreateSqls); ++iCreateSql)
			{
				ch8 const *pCreateSql = c_CreateSqls[iCreateSql];
				DMibTestPath(CStr(pCreateSql));

				// Windows cannot delete the database while a client from an earlier iteration still has it open.
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteAdoptUniqueCollation{}.sqlite"_f << iCreateSql);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);
				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptSchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ExecuteRaw(CStr(pCreateSql));
					co_await Database.f_ExecuteRaw(CStr("INSERT INTO adopt_existing (id, value) VALUES (1, 'Name')"));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, false);
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("COLLATE NOCASE") >= aint(0), ==, true);

				auto DuplicateResult = co_await Database.f_ExecuteRaw(CStr("INSERT INTO adopt_existing (id, value) VALUES (2, 'name')")).f_Wrap();
				DMibExpect(bool(DuplicateResult), ==, false);
			}

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption rejects a column collation the schema does not declare") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pCreateSql;
				bool m_bAdopted;
			};

			// Replacing the live NOCASE collation with BINARY would change which rows a lookup of the column finds.
			static constexpr CCase c_Cases[] =
				{
					{"CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, value TEXT NOT NULL COLLATE NOCASE)", false}
					, {"CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, \"Value\" TEXT CONSTRAINT named NOT NULL COLLATE \"nocase\")", false}
					, {"CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, value TEXT NOT NULL COLLATE binary)", true}
				}
			;

			for (umint iCase = 0; iCase < fg_ArraySize(c_Cases); ++iCase)
			{
				auto const &Case = c_Cases[iCase];
				DMibTestPath(CStr(Case.m_pCreateSql));

				// Windows cannot delete the database while a client from an earlier iteration still has it open.
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteAdoptColumnCollation{}.sqlite"_f << iCase);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);
				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptSchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ExecuteRaw(CStr(Case.m_pCreateSql));
					co_await Database.f_ExecuteRaw(CStr("INSERT INTO adopt_existing (id, value) VALUES (1, 'Name')"));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, Case.m_bAdopted);
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("COLLATE NOCASE") >= aint(0), ==, true);
			}

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption keeps the case of a string default") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pCreateSql;
				bool m_bAdopted;
			};

			static constexpr CCase c_Cases[] =
				{
					{"CREATE TABLE adopt_string_default (id INTEGER PRIMARY KEY, status TEXT NOT NULL DEFAULT \"pending\")", true}
					, {"CREATE TABLE adopt_string_default (id INTEGER PRIMARY KEY, status TEXT NOT NULL DEFAULT 'pending')", true}
					, {"CREATE TABLE adopt_string_default (id INTEGER PRIMARY KEY, status TEXT NOT NULL DEFAULT pending)", true}
					, {"CREATE TABLE adopt_string_default (id INTEGER PRIMARY KEY, status TEXT NOT NULL DEFAULT \"Pending\")", false}
					, {"CREATE TABLE adopt_string_default (id INTEGER PRIMARY KEY, status TEXT NOT NULL DEFAULT 'Pending')", false}
					, {"CREATE TABLE adopt_string_default (id INTEGER PRIMARY KEY, status TEXT NOT NULL DEFAULT Pending)", false}
					, {"CREATE TABLE adopt_string_default (id INTEGER PRIMARY KEY, status TEXT NOT NULL DEFAULT [Pending])", false}
				}
			;

			for (umint iCase = 0; iCase < fg_ArraySize(c_Cases); ++iCase)
			{
				auto const &Case = c_Cases[iCase];
				DMibTestPath(CStr(Case.m_pCreateSql));

				// Windows cannot delete the database while a client from an earlier iteration still has it open.
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteAdoptStringDefault{}.sqlite"_f << iCase);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);
				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_AdoptStringDefaultSchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ExecuteRaw(CStr(Case.m_pCreateSql));
					co_await Database.f_ExecuteRaw(CStr("INSERT INTO adopt_string_default (id) VALUES (1)"));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_AdoptStringDefaultSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, Case.m_bAdopted);
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("fills column 'status' with a default") >= aint(0), ==, true);
			}

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption rejects a collation change that an expression uses") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pName;
				ICSqlSchemaVersions const *m_pSchemaVersions;
				ch8 const *m_pCreateSql;
				ch8 const *m_pIndexSql;
				ch8 const *m_pInsertSql;
				ch8 const *m_pCheckSql;
				ch8 const *m_pExpectedValue;
				ch8 const *m_pRejectedInsertSql;
				ch8 const *m_pExpectedError;
				bool m_bAdopted;
			};

			// A NOCASE comparison would make the generated value 1, the CHECK would accept 'DRAFT', and the partial index would stop covering 'OFF'.
			static constexpr CCase c_Cases[] =
				{
					{
						"Generated column"
						, &gc_AdoptCollationGeneratedSchemaVersions
						, "CREATE TABLE adopt_collation (id INTEGER PRIMARY KEY, name TEXT NOT NULL, featured INTEGER GENERATED ALWAYS AS (name = 'featured') STORED)"
						, nullptr
						, "INSERT INTO adopt_collation (id, name) VALUES (1, 'Featured')"
						, "SELECT CAST(featured AS TEXT) AS value FROM adopt_collation"
						, "0"
						, nullptr
						, "could change the expression's result"
						, false
					}
					,
					{
						"Generated column with the declared collation"
						, &gc_AdoptCollationGeneratedSchemaVersions
						, "CREATE TABLE adopt_collation (id INTEGER PRIMARY KEY, name TEXT NOT NULL COLLATE NOCASE, featured INTEGER GENERATED ALWAYS AS (name = 'featured') STORED)"
						, nullptr
						, "INSERT INTO adopt_collation (id, name) VALUES (1, 'Featured')"
						, "SELECT CAST(featured AS TEXT) AS value FROM adopt_collation"
						, "1"
						, nullptr
						, nullptr
						, true
					}
					,
					{
						"Generated column that uses a column named like a keyword"
						, &gc_AdoptCollationKeywordGeneratedSchemaVersions
						, "CREATE TABLE adopt_collation (id INTEGER PRIMARY KEY, offset TEXT NOT NULL, featured INTEGER GENERATED ALWAYS AS (offset = 'featured') STORED)"
						, nullptr
						, "INSERT INTO adopt_collation (id, offset) VALUES (1, 'Featured')"
						, "SELECT CAST(featured AS TEXT) AS value FROM adopt_collation"
						, "0"
						, nullptr
						, "could change the expression's result"
						, false
					}
					,
					{
						"CHECK"
						, &gc_AdoptCollationCheckSchemaVersions
						, "CREATE TABLE adopt_collation (id INTEGER PRIMARY KEY, value TEXT NOT NULL CHECK (value IN ('draft', 'done')))"
						, nullptr
						, "INSERT INTO adopt_collation (id, value) VALUES (1, 'draft')"
						, "SELECT CAST(count(*) AS TEXT) AS value FROM adopt_collation"
						, "1"
						, "INSERT INTO adopt_collation (id, value) VALUES (2, 'DRAFT')"
						, "could change the expression's result"
						, false
					}
					,
					{
						"Partial unique index"
						, &gc_AdoptCollationIndexSchemaVersions
						, "CREATE TABLE adopt_collation (id INTEGER PRIMARY KEY, value TEXT NOT NULL)"
						, "CREATE UNIQUE INDEX adopt_collation_value ON adopt_collation (value) WHERE value <> 'off'"
						, "INSERT INTO adopt_collation (id, value) VALUES (1, 'OFF')"
						, "SELECT CAST(count(*) AS TEXT) AS value FROM adopt_collation"
						, "1"
						, "INSERT INTO adopt_collation (id, value) VALUES (2, 'OFF')"
						, "changing the column's affinity, collation"
						, false
					}
					,
					{
						"Collation of a column whose definition names it with a single-quoted string"
						, &gc_AdoptCollationIndexSchemaVersions
						, "CREATE TABLE adopt_collation (id INTEGER PRIMARY KEY, 'value' TEXT NOT NULL COLLATE RTRIM)"
						, nullptr
						, "INSERT INTO adopt_collation (id, value) VALUES (1, 'OFF')"
						, "SELECT CAST(count(*) AS TEXT) AS value FROM adopt_collation WHERE value = 'OFF  '"
						, "1"
						, nullptr
						, "COLLATE RTRIM on column 'value'"
						, false
					}
					,
					{
						"Generated column whose definition names it with a single-quoted string"
						, &gc_AdoptCollationGeneratedSchemaVersions
						, "CREATE TABLE adopt_collation (id INTEGER PRIMARY KEY, name TEXT NOT NULL COLLATE NOCASE, 'featured' INTEGER GENERATED ALWAYS AS (name = 'other') STORED)"
						, nullptr
						, "INSERT INTO adopt_collation (id, name) VALUES (1, 'Other')"
						, "SELECT CAST(featured AS TEXT) AS value FROM adopt_collation"
						, "1"
						, nullptr
						, "generates column 'featured' as"
						, false
					}
				}
			;

			for (umint iCase = 0; iCase < fg_ArraySize(c_Cases); ++iCase)
			{
				auto const &Case = c_Cases[iCase];
				DMibTestPath(CStr(Case.m_pName));

				// Windows cannot delete the database while a client from an earlier iteration still has it open.
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteAdoptCollationExpression{}.sqlite"_f << iCase);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);
				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(Case.m_pSchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ExecuteRaw(CStr(Case.m_pCreateSql));
					if (Case.m_pIndexSql)
						co_await Database.f_ExecuteRaw(CStr(Case.m_pIndexSql));
					co_await Database.f_ExecuteRaw(CStr(Case.m_pInsertSql));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(Case.m_pSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, Case.m_bAdopted);
				if (!ApplyResult && !Case.m_bAdopted)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find(Case.m_pExpectedError) >= aint(0), ==, true);

				auto Value = co_await Database.f_QueryRaw(CStr(Case.m_pCheckSql));
				DMibAssert(Value.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Value.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr(Case.m_pExpectedValue));

				if (Case.m_pRejectedInsertSql)
				{
					auto RejectedResult = co_await Database.f_ExecuteRaw(CStr(Case.m_pRejectedInsertSql)).f_Wrap();
					DMibExpect(bool(RejectedResult), ==, false);
				}
			}

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption rejects an added column that takes over a name of a live expression") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pName;
				ICSqlSchemaVersions const *m_pSchemaVersions;
				ch8 const *m_rSetupSql[3];
				ch8 const *m_pCheckSql;
				ch8 const *m_pExpectedValue;
				ch8 const *m_pExpectedError;
			};

			// The added column true has the default 0, so TRUE would read 0 instead of 1 after the rebuild.
			static constexpr CCase c_Cases[] =
				{
					{
						"Generated column"
						, &gc_AdoptCaptureGeneratedSchemaVersions
						, {"CREATE TABLE adopt_capture (id INTEGER PRIMARY KEY, flag INTEGER GENERATED ALWAYS AS (TRUE) STORED)", "INSERT INTO adopt_capture (id) VALUES (1)", nullptr}
						, "SELECT CAST(flag AS TEXT) AS value FROM adopt_capture"
						, "1"
						, "may interpret 'true' in (TRUE) differently"
					}
					,
					{
						"Partial index"
						, &gc_AdoptCaptureSchemaVersions
						,
						{
							"CREATE TABLE adopt_capture (id INTEGER PRIMARY KEY)"
							, "CREATE INDEX adopt_capture_all ON adopt_capture (id) WHERE TRUE"
							, "INSERT INTO adopt_capture (id) VALUES (1)"
						}
						, "SELECT CAST(count(*) AS TEXT) AS value FROM sqlite_master WHERE name = 'adopt_capture_all'"
						, "1"
						, "SQLite index 'adopt_capture_all' may interpret 'true' differently"
					}
				}
			;

			for (umint iCase = 0; iCase < fg_ArraySize(c_Cases); ++iCase)
			{
				auto const &Case = c_Cases[iCase];
				DMibTestPath(CStr(Case.m_pName));

				// Windows cannot delete the database while a client from an earlier iteration still has it open.
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteAdoptCapture{}.sqlite"_f << iCase);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);
				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(Case.m_pSchemaVersions));
					co_await Database.f_Open();
					for (ch8 const *pSql : Case.m_rSetupSql)
					{
						if (pSql)
							co_await Database.f_ExecuteRaw(CStr(pSql));
					}
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(Case.m_pSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpectFalse(bool(ApplyResult));
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find(Case.m_pExpectedError) >= aint(0), ==, true);

				auto Value = co_await Database.f_QueryRaw(CStr(Case.m_pCheckSql));
				DMibAssert(Value.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Value.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr(Case.m_pExpectedValue));
			}

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption rejects text in a column declared as BLOB") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pCreateSql;
				ch8 const *m_pInsertSql;
				bool m_bAdopted;
			};

			// SQLite preserves text copied into a BLOB column. A bound blob with identical bytes will neither match that text nor violate its
			// uniqueness.
			static constexpr CCase c_Cases[] =
				{
					{"CREATE TABLE adopt_blob (id INTEGER PRIMARY KEY, value TEXT NOT NULL UNIQUE)", "INSERT INTO adopt_blob (id, value) VALUES (1, 'abc')", false}
					, {"CREATE TABLE adopt_blob (id INTEGER PRIMARY KEY, value BLOB NOT NULL UNIQUE)", "INSERT INTO adopt_blob (id, value) VALUES (1, x'616263')", true}
				}
			;

			for (umint iCase = 0; iCase < fg_ArraySize(c_Cases); ++iCase)
			{
				auto const &Case = c_Cases[iCase];
				DMibTestPath(CStr(Case.m_pCreateSql));

				// Windows cannot delete the database while a client from an earlier iteration still has it open.
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteAdoptBlob{}.sqlite"_f << iCase);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);
				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_AdoptBlobSchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ExecuteRaw(CStr(Case.m_pCreateSql));
					co_await Database.f_ExecuteRaw(CStr(Case.m_pInsertSql));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_AdoptBlobSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, Case.m_bAdopted);
				if (!ApplyResult && !Case.m_bAdopted)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("Adoption refuses this type change") >= aint(0), ==, true);
			}

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption rejects a column type that converts values") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pCreateSql;
				ch8 const *m_pInsertSql;
				ch8 const *m_pSelectSql;
				ch8 const *m_pExpectedValue;
				bool m_bAdopted;
			};

			static constexpr CCase c_Cases[] =
				{
					{
						"CREATE TABLE adopt_existing (id TEXT PRIMARY KEY, value TEXT NOT NULL)"
						, "INSERT INTO adopt_existing (id, value) VALUES ('00123', 'seed')"
						, "SELECT typeof(id) || ':' || id AS value FROM adopt_existing"
						, "text:00123"
						, false
					}
					,
					{
						"CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, value INTEGER NOT NULL)"
						, "INSERT INTO adopt_existing (id, value) VALUES (1, 7)"
						, "SELECT typeof(value) || ':' || value AS value FROM adopt_existing"
						, "integer:7"
						, false
					}
					,
					{
						"CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, value VARCHAR(20) NOT NULL)"
						, "INSERT INTO adopt_existing (id, value) VALUES (1, 'seed')"
						, "SELECT typeof(value) || ':' || value AS value FROM adopt_existing"
						, "text:seed"
						, true
					}
				}
			;

			for (umint iCase = 0; iCase < fg_ArraySize(c_Cases); ++iCase)
			{
				auto const &Case = c_Cases[iCase];
				DMibTestPath(CStr(Case.m_pCreateSql));

				// Windows cannot delete the database while a client from an earlier iteration still has it open.
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteAdoptColumnAffinity{}.sqlite"_f << iCase);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);
				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptSchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ExecuteRaw(CStr(Case.m_pCreateSql));
					co_await Database.f_ExecuteRaw(CStr(Case.m_pInsertSql));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, Case.m_bAdopted);
				if (!ApplyResult && !Case.m_bAdopted)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("Adoption refuses this type change") >= aint(0), ==, true);

				auto Value = co_await Database.f_QueryRaw(CStr(Case.m_pSelectSql));
				DMibAssert(Value.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Value.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr(Case.m_pExpectedValue));
			}

			co_return {};
		};

		DMibTestSuite("SQLite adopted table enforces a column constraint") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteAdoptColumnConstraint.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseAdoptExistingColumnConstraint(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite adopts a table missing a declared constraint") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteAdoptMissingConstraint.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient UntrackedDatabase(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptUniqueSchemaVersions));
				co_await UntrackedDatabase.f_Open();
				co_await UntrackedDatabase.f_ExecuteRaw(NStr::CStr("CREATE TABLE \"adopt_unique\" (\"id\" INTEGER PRIMARY KEY AUTOINCREMENT, \"code\" TEXT NOT NULL)"));
				co_await UntrackedDatabase.f_ExecuteRaw(NStr::CStr("INSERT INTO \"adopt_unique\" (\"code\") VALUES ('first')"));
			}

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptUniqueSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			DMibTestPath("Adopted table enforces its declared UNIQUE constraint");

			CSqlRawResult AdoptedCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM adopt_unique"));
			DMibExpect(AdoptedCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			auto DuplicateResult = co_await Database.template f_Insert<NDatabaseBackend::gc_InsertAdoptUnique>(NStr::CStr("first")).f_Wrap();
			DMibExpect(bool(DuplicateResult), ==, false);

			co_await Database.template f_Insert<NDatabaseBackend::gc_InsertAdoptUnique>(NStr::CStr("second"));

			co_return {};
		};

		DMibTestSuite("SQLite adoption keeps conflict resolution") -> TCFuture<void>
		{
			struct CConflictCase
			{
				ch8 const *m_pName;
				ch8 const *m_pColumns;
				ch8 const *m_pExpectedInError; // A null pointer means adoption should succeed. Otherwise the error must name this clause.
			};

			static constexpr CConflictCase c_Cases[] =
				{
					{"UniqueIgnore", "\"code\" TEXT NOT NULL UNIQUE ON CONFLICT IGNORE", "\"code\" TEXT NOT NULL UNIQUE ON CONFLICT IGNORE"}
					, {"NotNullFail", "\"code\" TEXT NOT NULL ON CONFLICT FAIL UNIQUE", "NOT NULL ON CONFLICT FAIL"}
					, {"TableUniqueReplace", "\"code\" TEXT NOT NULL, UNIQUE (\"code\") ON CONFLICT REPLACE", "UNIQUE (\"code\") ON CONFLICT REPLACE"}
					, {"TableUniqueAbort", "\"code\" TEXT NOT NULL, UNIQUE (\"code\") ON CONFLICT ABORT", nullptr}
				}
			;

			umint iCase = 0;
			for (auto const &Case : c_Cases)
			{
				DMibTestPath(CStr(Case.m_pName));
				++iCase;

				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / (CStr::CFormat("TestSQLiteAdoptConflictResolution{}.sqlite") << iCase);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				{
					CSqlDatabaseClient UntrackedDatabase(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptUniqueSchemaVersions));
					co_await UntrackedDatabase.f_Open();
					co_await UntrackedDatabase.f_ExecuteRaw(CStr::CFormat("CREATE TABLE \"adopt_unique\" (\"id\" INTEGER PRIMARY KEY AUTOINCREMENT, {})") << Case.m_pColumns);
					co_await UntrackedDatabase.f_ExecuteRaw(NStr::CStr("INSERT INTO \"adopt_unique\" (\"code\") VALUES ('first')"));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptUniqueSchemaVersions));
				co_await Database.f_Open();

				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				if (Case.m_pExpectedInError)
				{
					DMibAssert(bool(ApplyResult), ==, false);
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find(Case.m_pExpectedInError) >= aint(0), ==, true);
				}
				else
					DMibExpect(bool(ApplyResult), ==, true);

				CSqlRawResult Count = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM adopt_unique"));
				DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));
			}

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption rejects an undeclared NOT NULL on a generated column") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteAdoptGeneratedNotNull.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_GenColV1SchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ExecuteRaw
					(
						CStr
						(
							"CREATE TABLE gen_col_test (id INTEGER PRIMARY KEY AUTOINCREMENT, value TEXT NOT NULL, "
							"value_lower TEXT GENERATED ALWAYS AS (lower(value)) STORED NOT NULL)"
						)
					)
				;
				co_await Database.f_ExecuteRaw(CStr("INSERT INTO gen_col_test (value) VALUES ('Name')"));
			}

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_GenColV1SchemaVersions));
			co_await Database.f_Open();
			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("value_lower") >= aint(0), ==, true);

			CSqlRawResult NotNull = co_await Database.f_QueryRaw(CStr("SELECT \"notnull\" FROM pragma_table_xinfo('gen_col_test') WHERE name = 'value_lower'"));
			DMibAssert(NotNull.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(NotNull.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestSuite("SQLite adoption refuses a generated column of another affinity") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteAdoptGeneratedAffinity.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_GenColV1SchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE gen_col_test"));
				co_await Database.f_ExecuteRaw
					(
						NStr::CStr("CREATE TABLE gen_col_test (id INTEGER PRIMARY KEY, value TEXT NOT NULL, value_lower INTEGER GENERATED ALWAYS AS (lower(value)) STORED)")
					)
				;
				co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO gen_col_test (id, value) VALUES (1, '007')"));
				co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
			}

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_GenColV1SchemaVersions));
			co_await Database.f_Open();
			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("Adoption refuses this type change"), >=, aint(0));

			CSqlRawResult Types = co_await Database.f_QueryRaw(NStr::CStr("SELECT typeof(value_lower) AS value FROM gen_col_test"));
			DMibAssert(Types.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Types.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("integer"));

			co_return {};
		};
	}

	DMibTestRegister(CSQLiteDatabase_Adoption_Tests, Malterlib::SQL);
}
