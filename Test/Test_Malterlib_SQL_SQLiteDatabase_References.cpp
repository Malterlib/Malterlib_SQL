// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Test_Malterlib_SQL_SQLiteDatabase_Shared.h"
#include "Test_Malterlib_SQL_DatabaseBackendShared_MigrationSchemas.h"

using namespace NMib;
using namespace NMib::NConcurrency;
using namespace NMib::NSQL;
using namespace NMib::NStr;

namespace NMib::NSQL::NTest::NSQLiteDatabase
{
	struct CReplacedViewSourceV2Row
	{
		int64 m_ID = 0;
	};

	constexpr auto gc_ReplacedViewSourceV1Table = fg_SqlTable<CIntegerKeyRow>
		(
			NStr::gc_Str<"replaced_view_source">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CIntegerKeyRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"value">, &CIntegerKeyRow::m_Value))
		)
	;
	constexpr auto gc_ReplacedViewSourceV2Table = fg_SqlTable<CReplacedViewSourceV2Row>
		(
			NStr::gc_Str<"replaced_view_source">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CReplacedViewSourceV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;
	constexpr auto gc_ReplacedViewSourceV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"replaced_view_source_0001">
			, fg_SqlDatabase(NStr::gc_Str<"replaced_view_source_database">, gc_ReplacedViewSourceV1Table)
		)
	;
	constexpr auto gc_ReplacedViewSourceV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"replaced_view_source_0002">
			, fg_SqlDatabase(NStr::gc_Str<"replaced_view_source_database">, gc_ReplacedViewSourceV2Table)
		)
	;
	constexpr auto gc_ReplacedViewSourceV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_ReplacedViewSourceV1SchemaVersion));
	constexpr auto gc_ReplacedViewSourceSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_ReplacedViewSourceV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_ReplacedViewSourceV2SchemaVersion, fg_SqlDropTable(NStr::gc_Str<"replaced_view_source">))
		)
	;

	constexpr auto gc_FkParentReplacedSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(NDatabaseBackend::gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration(NDatabaseBackend::gc_FkVersion2SchemaVersion, fg_SqlDropTable(NStr::gc_Str<"fk_parent">))
		)
	;

	struct CRetargetRow
	{
		int64 m_ID = 0;
	};

	constexpr auto gc_RetargetParentTable = fg_SqlTable<CRetargetRow>
		(
			NStr::gc_Str<"retarget_parent">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRetargetRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;
	constexpr auto gc_RetargetReplacementTable = fg_SqlTable<CRetargetRow>
		(
			NStr::gc_Str<"retarget_replacement">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRetargetRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;
	constexpr auto gc_RetargetSuccessorTable = fg_SqlTable<CRetargetRow>
		(
			NStr::gc_Str<"retarget_successor">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRetargetRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;
	constexpr auto gc_RetargetV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"retarget_0001">
			, fg_SqlDatabase(NStr::gc_Str<"retarget_database">, gc_RetargetParentTable, gc_RetargetReplacementTable)
		)
	;
	constexpr auto gc_RetargetV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"retarget_0002">, fg_SqlDatabase(NStr::gc_Str<"retarget_database">, gc_RetargetSuccessorTable));
	constexpr auto gc_RetargetV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RetargetV1SchemaVersion));

	// The child key refers to retarget_parent by name, so it follows the replacement when that table takes the name. SQLite rewrites
	// the reference when the replacement is renamed to retarget_successor.
	constexpr auto gc_RetargetSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RetargetV1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_RetargetV2SchemaVersion
				, fg_SqlDropTable(NStr::gc_Str<"retarget_parent">)
				, fg_SqlRenameTable(NStr::gc_Str<"retarget_replacement">, NStr::gc_Str<"retarget_parent">)
				, fg_SqlRenameTable(NStr::gc_Str<"retarget_parent">, NStr::gc_Str<"retarget_successor">)
			)
		)
	;

	struct CSpellingRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Title;
	};

	constexpr auto gc_SpellingV1Table = fg_SqlTable<CSpellingRow>
		(
			NStr::gc_Str<"spelling_source">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CSpellingRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"Title">, &CSpellingRow::m_Title))
		)
	;
	constexpr auto gc_SpellingV2Table = fg_SqlTable<CSpellingRow>
		(
			NStr::gc_Str<"spelling_source">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CSpellingRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"title">, &CSpellingRow::m_Title))
		)
	;
	constexpr auto gc_SpellingV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"spelling_0001">, fg_SqlDatabase(NStr::gc_Str<"spelling_database">, gc_SpellingV1Table));
	constexpr auto gc_SpellingV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"spelling_0002">, fg_SqlDatabase(NStr::gc_Str<"spelling_database">, gc_SpellingV2Table));
	constexpr auto gc_SpellingV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_SpellingV1SchemaVersion));
	constexpr auto gc_SpellingSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_SpellingV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_SpellingV2SchemaVersion, fg_SqlDropTable(NStr::gc_Str<"spelling_source">))
		)
	;

	struct CSwapSourceRow
	{
		int64 m_ID = 0;
		NStr::CStr m_First;
		NStr::CStr m_Second;
	};

	constexpr auto gc_SwapSourceV1Table = fg_SqlTable<CSwapSourceRow>
		(
			NStr::gc_Str<"swap_source">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CSwapSourceRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"first">, &CSwapSourceRow::m_First)
				, fg_SqlColumn(NStr::gc_Str<"second">, &CSwapSourceRow::m_Second)
			)
		)
	;
	constexpr auto gc_SwapSourceV2Table = fg_SqlTable<CSwapSourceRow>
		(
			NStr::gc_Str<"swap_source">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CSwapSourceRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"second">, &CSwapSourceRow::m_Second)
				, fg_SqlColumn(NStr::gc_Str<"first">, &CSwapSourceRow::m_First)
			)
		)
	;
	constexpr auto gc_SwapSourceV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"swap_source_0001">, fg_SqlDatabase(NStr::gc_Str<"swap_source_database">, gc_SwapSourceV1Table));
	constexpr auto gc_SwapSourceV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"swap_source_0002">, fg_SqlDatabase(NStr::gc_Str<"swap_source_database">, gc_SwapSourceV2Table));
	constexpr auto gc_SwapSourceV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_SwapSourceV1SchemaVersion));
	constexpr auto gc_SwapSourceSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_SwapSourceV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_SwapSourceV2SchemaVersion, fg_SqlDropTable(NStr::gc_Str<"swap_source">))
		)
	;

	struct CSQLiteDatabase_References_Tests : public NMib::NTest::CTest
	{
		void f_DoTests();
	};

	void CSQLiteDatabase_References_Tests::f_DoTests()
	{
		DMibTestSuite("SQLite schema migration rebuilds a referenced table") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseForeignKeyRebuildMigration.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseForeignKeyRebuildMigration(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite schema migration rebuilds a referenced table with child foreign key changes") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteParentRebuildChildForeignKeyChanges.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseParentRebuildChildForeignKeyChanges(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite schema upgrade recreates a dropped table with its foreign keys") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRecreatedTableForeignKeys.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseRecreatedTableForeignKeys(fg_CreateSqliteBackendFactory(DatabasePath), NStr::CStr("DROP TABLE fk_parent"));

			co_return {};
		};

		DMibTestSuite("SQLite schema migration rejects dropping a referenced table") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDropReferencedTable.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseDropReferencedTable(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite schema migration rebuilds a self-referential table") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseSelfReferentialForeignKeyRebuildMigration.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseSelfReferentialForeignKeyRebuildMigration(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite migration rejects foreign key violations") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteFkViolation.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();

				co_await Version1Database.f_Insert<NDatabaseBackend::gc_InsertFkParent>(NStr::CStr("parent"));
				co_await Version1Database.f_Insert<NDatabaseBackend::gc_InsertFkChild>(int64(1));
			}

			// Foreign key enforcement is off during this backfill. Only the pre-commit foreign_key_check can detect its dangling references.
			CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkViolationSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);

			co_return {};
		};

		DMibTestSuite("SQLite migration rejects dropping a table that a view reads") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDropTableView.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE VIEW fk_child_view AS SELECT id FROM fk_child"));
			}

			CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkChildDropTableAfterParentRebuildSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("fk_child_view"), >=, aint(0));

			CSqlRawResult Children = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM fk_child_view"));
			DMibExpect(Children.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

			co_return {};
		};

		DMibTestSuite("SQLite migration rejects replacing a dropped table without a column that a view reads") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReplacedTableView.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_ReplacedViewSourceV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("INSERT INTO replaced_view_source (id, value) VALUES (1, 'value')"));
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE VIEW replaced_view_values AS SELECT value FROM replaced_view_source"));
			}

			CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_ReplacedViewSourceSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("replaced_view_values"), >=, aint(0));

			CSqlRawResult Values = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM replaced_view_values"));
			DMibExpect(Values.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestSuite("SQLite migration replacing a dropped table keeps only the foreign keys that the schema declares to it") -> TCFuture<void>
		{
			DMibTestCategory("A declared key follows the table that takes the name") -> TCFuture<void>
			{
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReplacedParentDeclaredKey.sqlite";
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				{
					CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkVersion1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
				}

				CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_FkParentReplacedSchemaVersions));
				co_await Version2Database.f_Open();
				co_await Version2Database.f_ApplySchema();

				co_await Version2Database.f_ExecuteRaw(NStr::CStr("INSERT INTO fk_parent (id, name) VALUES (1, 'parent')"));
				co_await Version2Database.f_ExecuteRaw(NStr::CStr("INSERT INTO fk_child (id, parent_id) VALUES (1, 1)"));
				auto OrphanResult = co_await Version2Database.f_ExecuteRaw(NStr::CStr("INSERT INTO fk_child (id, parent_id) VALUES (2, 2)")).f_Wrap();
				DMibExpect(bool(OrphanResult), ==, false);

				co_return {};
			};

			DMibTestCategory("A key of an undeclared table that leaves out the parent columns is refused") -> TCFuture<void>
			{
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReplacedParentUndeclaredKey.sqlite";
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				{
					CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkVersion1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
					co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE fk_raw_child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES fk_parent)"));
				}

				CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_FkParentReplacedSchemaVersions));
				co_await Version2Database.f_Open();
				auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
				DMibAssert(bool(ApplyResult), ==, false);
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("SQLite table 'fk_raw_child' has a foreign key that references table 'fk_parent'"), >=, aint(0));

				CSqlRawResult Versions = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM schema_migrations WHERE id = 'fk_0002'"));
				DMibExpect(Versions.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

				co_return {};
			};

			DMibTestCategory("A key that follows the table that took the name to another name is refused") -> TCFuture<void>
			{
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReplacedParentRetargetedKey.sqlite";
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				{
					CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_RetargetV1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
					co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE retarget_child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES retarget_parent (id))"));
					co_await Version1Database.f_ExecuteRaw(NStr::CStr("INSERT INTO retarget_parent (id) VALUES (1)"));
					co_await Version1Database.f_ExecuteRaw(NStr::CStr("INSERT INTO retarget_replacement (id) VALUES (1)"));
					co_await Version1Database.f_ExecuteRaw(NStr::CStr("INSERT INTO retarget_child (id, parent_id) VALUES (1, 1)"));
				}

				CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_RetargetSchemaVersions));
				co_await Version2Database.f_Open();
				auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
				DMibAssert(bool(ApplyResult), ==, false);
				DMibExpect
					(
						ApplyResult.f_GetExceptionStr().f_Find
						(
							"SQLite table 'retarget_child' has a foreign key that references table 'retarget_successor', which took the place of table 'retarget_parent'"
						)
						, >=
						, aint(0)
					)
				;

				CSqlRawResult Parents = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT \"table\" AS value FROM pragma_foreign_key_list('retarget_child')"));
				DMibAssert(Parents.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Parents.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("retarget_parent"));

				co_return {};
			};

			co_return {};
		};

		DMibTestSuite("SQLite migration rejects replacing a dropped table without a column that a view reads through another view") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReplacedTableIndirectView.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_ReplacedViewSourceV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("INSERT INTO replaced_view_source (id, value) VALUES (1, 'value')"));
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE VIEW replaced_view_rows AS SELECT * FROM replaced_view_source"));
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE VIEW replaced_view_labels AS SELECT value FROM replaced_view_rows"));
			}

			CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_ReplacedViewSourceSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("replaced_view_labels"), >=, aint(0));

			CSqlRawResult Values = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM replaced_view_labels"));
			DMibExpect(Values.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestSuite("SQLite migration rejects replacing a dropped table with a column spelled in another case that a view selects with *") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReplacedTableSpelling.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_SpellingV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE VIEW spelling_rows AS SELECT * FROM spelling_source"));
			}

			CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_SpellingSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("SQLite view 'spelling_rows' may use table 'spelling_source'"), >=, aint(0));

			CSqlRawResult Columns = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT name AS value FROM pragma_table_info('spelling_source') WHERE cid = 1"));
			DMibAssert(Columns.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Columns.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("Title"));

			co_return {};
		};

		DMibTestSuite("SQLite migration rejects replacing a dropped table with another column list that a trigger uses") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReplacedTableTrigger.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_SwapSourceV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE swap_audit (id INTEGER PRIMARY KEY)"));
				co_await Version1Database.f_ExecuteRaw
					(
						NStr::CStr("CREATE TRIGGER swap_audit_insert AFTER INSERT ON swap_audit BEGIN INSERT INTO swap_source VALUES (NEW.id, 'first', 'second'); END")
					)
				;
			}

			CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_SwapSourceSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("swap_audit_insert"), >=, aint(0));

			co_await Version2Database.f_ExecuteRaw(NStr::CStr("INSERT INTO swap_audit (id) VALUES (1)"));
			CSqlRawResult Values = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT first AS value FROM swap_source WHERE id = 1"));
			DMibAssert(Values.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Values.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("first"));

			co_return {};
		};

		DMibTestSuite("SQLite migration rejects dropping a table that a trigger on a kept table uses") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDropTableTrigger.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE TRIGGER fk_parent_audit AFTER INSERT ON fk_parent BEGIN INSERT INTO fk_child (parent_id) VALUES (NEW.id); END"));
			}

			CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkChildDropTableAfterParentRebuildSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("fk_parent_audit"), >=, aint(0));

			co_await Version2Database.f_ExecuteRaw(NStr::CStr("INSERT INTO fk_parent (name) VALUES ('parent')"));
			CSqlRawResult Children = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM fk_child"));
			DMibExpect(Children.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestSuite("SQLite rebuild of referenced table preserves child foreign key") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteFkRebuild.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();

				co_await Version1Database.f_Insert<NDatabaseBackend::gc_InsertFkParent>(NStr::CStr("parent"));
				co_await Version1Database.f_Insert<NDatabaseBackend::gc_InsertFkChild>(int64(1));
			}

			// Without legacy_alter_table, SQLite can rewrite a child's reference to the scratch table. Dropping that table leaves the key dangling.
			CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkParentRebuildSchemaVersions));
			co_await Version2Database.f_Open();
			co_await Version2Database.f_ApplySchema();

			co_await Version2Database.f_Insert<NDatabaseBackend::gc_InsertFkChild>(int64(1));

			umint nChildren = co_await Version2Database.f_Count<NDatabaseBackend::gc_SelectFkChildByParent>(int64(1));
			DMibExpect(nChildren, ==, umint(2));

			co_return {};
		};
	}

	DMibTestRegister(CSQLiteDatabase_References_Tests, Malterlib::SQL);
}
