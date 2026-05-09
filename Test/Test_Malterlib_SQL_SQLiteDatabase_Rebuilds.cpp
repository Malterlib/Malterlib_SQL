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
	constexpr auto gc_ImplicitDropV1Table = fg_SqlTable<CDropConstraintV1Row>
		(
			NStr::gc_Str<"implicit_drop_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropConstraintV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CDropConstraintV1Row::m_Code)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropConstraintV1Row::m_Name)
			)
		)
	;
	constexpr auto gc_ImplicitDropV2Table = fg_SqlTable<CDropConstraintV2Row>
		(
			NStr::gc_Str<"implicit_drop_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropConstraintV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropConstraintV2Row::m_Name, ESqlColumnFlag::mc_Unique)
			)
		)
	;
	constexpr auto gc_ImplicitDropV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"implicit_drop_0001">, fg_SqlDatabase(NStr::gc_Str<"implicit_drop_database">, gc_ImplicitDropV1Table));
	constexpr auto gc_ImplicitDropV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"implicit_drop_0002">, fg_SqlDatabase(NStr::gc_Str<"implicit_drop_database">, gc_ImplicitDropV2Table));
	constexpr auto gc_ImplicitDropV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_ImplicitDropV1SchemaVersion));
	constexpr auto gc_ImplicitDropSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_ImplicitDropV1SchemaVersion), fg_SqlSchemaMigration(gc_ImplicitDropV2SchemaVersion));
}

namespace NMib::NSQL::NTest::NSQLiteDatabase
{
	struct CIntegerKeyOmittedRow
	{
		NStr::CStr m_Value;
	};

	// SQLite generates the omitted key only in the rowid fixture. The WITHOUT ROWID fixture has no default for id.
	constexpr auto gc_IntegerKeyOmittedTable = fg_SqlTable<CIntegerKeyOmittedRow>
		(
			NStr::gc_Str<"integer_keys">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"value">, &CIntegerKeyOmittedRow::m_Value))
		)
	;
	constexpr auto gc_IntegerKeyOmittedSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"integer_key_0002">, fg_SqlDatabase(NStr::gc_Str<"integer_key_database">, gc_IntegerKeyOmittedTable));
	constexpr auto gc_IntegerKeyOmittedSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_IntegerKeySchemaVersion), fg_SqlSchemaMigration(gc_IntegerKeyOmittedSchemaVersion));

	// The next version makes the integer column id the INTEGER PRIMARY KEY, so the rebuild takes the rowids from id.
	constexpr auto gc_RowidPromotionV1Table = fg_SqlTable<CIntegerKeyRow>
		(
			NStr::gc_Str<"rowid_promotion">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CIntegerKeyRow::m_ID), fg_SqlColumn(NStr::gc_Str<"value">, &CIntegerKeyRow::m_Value))
		)
	;
	constexpr auto gc_RowidPromotionV2Table = fg_SqlTable<CIntegerKeyRow>
		(
			NStr::gc_Str<"rowid_promotion">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CIntegerKeyRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"value">, &CIntegerKeyRow::m_Value))
		)
	;
	constexpr auto gc_RowidPromotionV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"rowid_promotion_0001">
			, fg_SqlDatabase(NStr::gc_Str<"rowid_promotion_database">, gc_RowidPromotionV1Table)
		)
	;
	constexpr auto gc_RowidPromotionV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"rowid_promotion_0002">
			, fg_SqlDatabase(NStr::gc_Str<"rowid_promotion_database">, gc_RowidPromotionV2Table)
		)
	;
	constexpr auto gc_RowidPromotionV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RowidPromotionV1SchemaVersion));
	constexpr auto gc_RowidPromotionSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RowidPromotionV1SchemaVersion), fg_SqlSchemaMigration(gc_RowidPromotionV2SchemaVersion));

	struct CWithoutRowidOldKeyRow
	{
		NStr::CStr m_OldKey;
	};

	struct CWithoutRowidNewKeyRow
	{
		NStr::CStr m_NewKey;
	};

	constexpr auto gc_WithoutRowidOldKeyTable = fg_SqlTable<CWithoutRowidOldKeyRow>
		(
			NStr::gc_Str<"without_rowid_rebuild">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"old_key">, &CWithoutRowidOldKeyRow::m_OldKey, ESqlColumnFlag::mc_PrimaryKey))
		)
	;
	constexpr auto gc_WithoutRowidNewKeyTable = fg_SqlTable<CWithoutRowidNewKeyRow>
		(
			NStr::gc_Str<"without_rowid_rebuild">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"new_key">, &CWithoutRowidNewKeyRow::m_NewKey, ESqlColumnFlag::mc_PrimaryKey, NStr::gc_Str<"'replacement'">))
		)
	;
	constexpr auto gc_WithoutRowidV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"without_rowid_rebuild_0001">
			, fg_SqlDatabase(NStr::gc_Str<"without_rowid_rebuild_database">, gc_WithoutRowidOldKeyTable)
		)
	;
	constexpr auto gc_WithoutRowidV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"without_rowid_rebuild_0002">
			, fg_SqlDatabase(NStr::gc_Str<"without_rowid_rebuild_database">, gc_WithoutRowidNewKeyTable)
		)
	;
	constexpr auto gc_WithoutRowidV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_WithoutRowidV1SchemaVersion));
	constexpr auto gc_WithoutRowidSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_WithoutRowidV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_WithoutRowidV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"without_rowid_rebuild">))
		)
	;

	constexpr auto gc_RebuildConflictV1Table = fg_SqlTable<CIntegerKeyRow>
		(
			NStr::gc_Str<"rebuild_conflict">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CIntegerKeyRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"value">, &CIntegerKeyRow::m_Value))
		)
	;
	constexpr auto gc_RebuildConflictV2Table = fg_SqlTable<CIntegerKeyRow>
		(
			NStr::gc_Str<"rebuild_conflict">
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
						, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pCustomSql = &NStr::gc_Str<"UNIQUE ON CONFLICT IGNORE">.m_Str}}
					)
				)
			)
		)
	;
	constexpr auto gc_RebuildConflictV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"rebuild_conflict_0001">
			, fg_SqlDatabase(NStr::gc_Str<"rebuild_conflict_database">, gc_RebuildConflictV1Table)
		)
	;
	constexpr auto gc_RebuildConflictV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"rebuild_conflict_0002">
			, fg_SqlDatabase(NStr::gc_Str<"rebuild_conflict_database">, gc_RebuildConflictV2Table)
		)
	;
	constexpr auto gc_RebuildConflictV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RebuildConflictV1SchemaVersion));
	constexpr auto gc_RebuildConflictSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RebuildConflictV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RebuildConflictV2SchemaVersion)
		)
	;

	struct CSQLiteDatabase_Rebuilds_Tests : public NMib::NTest::CTest
	{
		void f_DoTests();
	};

	void CSQLiteDatabase_Rebuilds_Tests::f_DoTests()
	{
		DMibTestSuite("SQLite schema migration rebuilds table") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseRebuildMigration.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseRebuildMigration(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite rebuild preserves a user table sharing the scratch name") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseRebuildScratchNameCollision.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseRebuildScratchNameCollision(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite rebuild adds a foreign key to a table created in the same version") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseRebuildAddsForeignKeyToNewTable.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseRebuildAddsForeignKeyToNewTable(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite migration rebuilds a table before it drops a column that the schema declares again") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRebuildBeforeDropRedeclared.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseRebuildBeforeDropOfRedeclaredColumn(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite migration rebuilds a table before it drops a column that the previous version leaves out") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRebuildBeforeDropOmitted.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseRebuildBeforeDropOfOmittedColumn(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite migration rebuilds and renames a table before it drops a column that the previous version leaves out") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRebuildBeforeDropOmittedMoved.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseRebuildBeforeDropOfOmittedColumnAfterRename(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite migration drops a column that the previous version leaves out while the CHECK changes") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDropOmittedCheck.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseDropOmittedColumnWithChangedCheck(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite rebuild refuses to drop a column the schema only omits") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteImplicitDrop.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);
			auto fCreateBackend = fg_CreateSqliteBackendFactory(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&NDatabaseBackend::gc_ImplicitDropV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&NDatabaseBackend::gc_ImplicitDropSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);

			co_return {};
		};

		DMibTestSuite("SQLite rebuilds a table whose CHECK changes under the same name") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteChangedCheck.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);
			auto fCreateBackend = fg_CreateSqliteBackendFactory(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&NDatabaseBackend::gc_ChangedCheckV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&NDatabaseBackend::gc_ChangedCheckSchemaVersions));
			co_await Version2Database.f_Open();
			co_await Version2Database.f_ApplySchema();

			auto ShortResult = co_await Version2Database.f_Insert<NDatabaseBackend::gc_InsertChangedCheckV2>(CStr("abc")).f_Wrap();
			DMibExpect(bool(ShortResult), ==, false);

			co_await Version2Database.f_Insert<NDatabaseBackend::gc_InsertChangedCheckV2>(CStr("abcd"));

			co_return {};
		};

		DMibTestSuite("SQLite rebuild keeps the rowids of a table without an INTEGER PRIMARY KEY") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRebuildKeepsRowids.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptNullableSchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ExecuteRaw(CStr("CREATE TABLE adopt_nullable_parent (code TEXT NOT NULL PRIMARY KEY)"));
				co_await Database.f_ExecuteRaw(CStr("INSERT INTO adopt_nullable_parent (rowid, code) VALUES (3, 'first'), (11, 'second')"));
			}

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptNullableSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto Rows = co_await Database.f_QueryRaw(CStr("SELECT rowid, code FROM adopt_nullable_parent ORDER BY rowid"));
			DMibAssert(Rows.m_Rows.f_GetLen(), ==, umint(2));
			DMibExpect(Rows.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(3));
			DMibExpect(Rows.m_Rows[0].m_Values[1].f_GetAsType<CStr>(), ==, CStr("first"));
			DMibExpect(Rows.m_Rows[1].m_Values[0].f_GetAsType<int64>(), ==, int64(11));
			DMibExpect(Rows.m_Rows[1].m_Values[1].f_GetAsType<CStr>(), ==, CStr("second"));

			co_return {};
		};

		DMibTestSuite("SQLite rebuild fails on rows that conflict under an ON CONFLICT IGNORE constraint") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRebuildConflictIgnore.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_RebuildConflictV1SchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();
				co_await Database.f_ExecuteRaw(CStr("INSERT INTO rebuild_conflict (id, value) VALUES (1, 'same'), (2, 'same')"));
			}

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_RebuildConflictSchemaVersions));
			co_await Database.f_Open();
			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);

			CSqlRawResult Count = co_await Database.f_QueryRaw(CStr("SELECT count(*) AS value FROM rebuild_conflict"));
			DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));

			co_return {};
		};

		DMibTestSuite("SQLite generated column rebuild migration") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseGeneratedColumnRebuildMigration.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseGeneratedColumnRebuildMigration(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite rebuild keeps table guarantees") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseRebuildKeepsTableGuarantees.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseRebuildKeepsTableGuarantees(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite schema migration keeps live guarantees") -> TCFuture<void>
		{
			DMibTestCategory("Rebuild keeps undeclared columns") -> TCFuture<void>
			{
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRebuildUndeclaredColumn.sqlite";
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				co_await NDatabaseBackend::fg_TestSqlDatabaseRebuildKeepsUndeclaredColumn(fg_CreateSqliteBackendFactory(DatabasePath));

				co_return {};
			};

			DMibTestCategory("Drop column keeps a column a later operation drops") -> TCFuture<void>
			{
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDropLaterColumn.sqlite";
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				co_await NDatabaseBackend::fg_TestSqlDatabaseDropColumnKeepsLaterDroppedColumn(fg_CreateSqliteBackendFactory(DatabasePath));

				co_return {};
			};

			DMibTestCategory("Rebuild keeps a column a later operation drops") -> TCFuture<void>
			{
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRebuildDropLaterColumn.sqlite";
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				co_await NDatabaseBackend::fg_TestSqlDatabaseRebuildKeepsLaterDroppedColumn(fg_CreateSqliteBackendFactory(DatabasePath));

				co_return {};
			};

			DMibTestCategory("Rebuild keeps a column dropped after a table rename") -> TCFuture<void>
			{
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRebuildRenameDropLaterColumn.sqlite";
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				co_await NDatabaseBackend::fg_TestSqlDatabaseRebuildKeepsColumnDroppedAfterTableRename(fg_CreateSqliteBackendFactory(DatabasePath));

				co_return {};
			};

			DMibTestCategory("Rebuild of a table that a later rename moves away") -> TCFuture<void>
			{
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRebuildRenamedAway.sqlite";
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				co_await NDatabaseBackend::fg_TestSqlDatabaseRebuildOfTableRenamedAway(fg_CreateSqliteBackendFactory(DatabasePath));

				co_return {};
			};

			DMibTestCategory("Gap in the applied history") -> TCFuture<void>
			{
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteHistoryGap.sqlite";
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				co_await NDatabaseBackend::fg_TestSqlDatabaseHistoryGapValidation(fg_CreateSqliteBackendFactory(DatabasePath));

				co_return {};
			};

			DMibTestCategory("Reordered applied history") -> TCFuture<void>
			{
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteHistoryOrder.sqlite";
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				co_await NDatabaseBackend::fg_TestSqlDatabaseHistoryOrderValidation(fg_CreateSqliteBackendFactory(DatabasePath));

				co_return {};
			};

			DMibTestCategory("Adoption keeps a STRICT table STRICT") -> TCFuture<void>
			{
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteAdoptStrict.sqlite";
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptSchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ExecuteRaw(CStr("CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY AUTOINCREMENT, value TEXT NOT NULL) STRICT"));
					co_await Database.f_ExecuteRaw(CStr("INSERT INTO adopt_existing (id, value) VALUES (1, 'seed')"));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptSchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				CSqlRawResult Strict = co_await Database.f_QueryRaw(CStr("SELECT strict FROM pragma_table_list WHERE schema = 'main' AND name = 'adopt_existing'"));
				DMibAssert(Strict.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Strict.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

				auto BlobResult = co_await Database.f_ExecuteRaw(CStr("INSERT INTO adopt_existing (id, value) VALUES (2, X'00')")).f_Wrap();
				DMibExpect(bool(BlobResult), ==, false);

				CSqlRawResult Count = co_await Database.f_QueryRaw(CStr("SELECT count(*) FROM adopt_existing"));
				DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

				co_return {};
			};

			DMibTestCategory("Adoption keeps the AUTOINCREMENT high-water mark") -> TCFuture<void>
			{
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteAdoptAutoIncrementSequence.sqlite";
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptSchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ExecuteRaw(CStr("CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY AUTOINCREMENT, value TEXT NOT NULL)"));
					co_await Database.f_ExecuteRaw(CStr("INSERT INTO adopt_existing (id, value) VALUES (10, 'kept'), (500, 'deleted')"));
					co_await Database.f_ExecuteRaw(CStr("DELETE FROM adopt_existing WHERE id = 500"));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptSchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				co_await Database.f_ExecuteRaw(CStr("INSERT INTO adopt_existing (value) VALUES ('after-adoption')"));
				CSqlRawResult NewID = co_await Database.f_QueryRaw(CStr("SELECT id FROM adopt_existing WHERE value = 'after-adoption'"));
				DMibAssert(NewID.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(NewID.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(501));

				co_return {};
			};

			DMibTestCategory("Adoption keeps a WITHOUT ROWID table WITHOUT ROWID") -> TCFuture<void>
			{
				// An ordinary rowid table would generate a key when INSERT omits its INTEGER PRIMARY KEY.
				static constexpr ch8 const *c_Options[] = {"WITHOUT ROWID", "STRICT, WITHOUT ROWID"};
				for (umint iOptions = 0; iOptions < 2; ++iOptions)
				{
					ch8 const *pOptions = c_Options[iOptions];
					DMibTestPath(CStr(pOptions));

					CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / (CStr::CFormat("TestSQLiteAdoptWithoutRowid{}.sqlite") << iOptions);
					fg_DeleteSqliteDatabaseFiles(DatabasePath);

					{
						CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_IntegerKeySchemaVersions));
						co_await Database.f_Open();
						co_await Database.f_ExecuteRaw(CStr::CFormat("CREATE TABLE integer_keys (id INTEGER PRIMARY KEY, value TEXT NOT NULL) {}") << pOptions);
						co_await Database.f_ExecuteRaw(CStr("INSERT INTO integer_keys (id, value) VALUES (1, 'seed')"));
					}

					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_IntegerKeySchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ApplySchema();

					CSqlRawResult TableList = co_await Database.f_QueryRaw(CStr("SELECT wr FROM pragma_table_list WHERE schema = 'main' AND name = 'integer_keys'"));
					DMibAssert(TableList.m_Rows.f_GetLen(), ==, umint(1));
					DMibExpect(TableList.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

					auto MissingKeyResult = co_await Database.f_ExecuteRaw(CStr("INSERT INTO integer_keys (value) VALUES ('missing-key')")).f_Wrap();
					DMibExpect(bool(MissingKeyResult), ==, false);

					CSqlRawResult Count = co_await Database.f_QueryRaw(CStr("SELECT count(*) FROM integer_keys"));
					DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));
				}

				co_return {};
			};

			DMibTestCategory("A version that leaves out the INTEGER PRIMARY KEY of an adopted WITHOUT ROWID table is refused") -> TCFuture<void>
			{
				// An ordinary rowid table supplies the omitted INTEGER PRIMARY KEY automatically.
				static constexpr ch8 const *c_Options[] = {"", "WITHOUT ROWID"};
				for (umint iOptions = 0; iOptions < 2; ++iOptions)
				{
					bool bWithoutRowid = iOptions != 0;
					DMibTestPath(bWithoutRowid ? "WITHOUT ROWID" : "rowid");

					CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / (CStr::CFormat("TestSQLiteOmitWithoutRowidKey{}.sqlite") << iOptions);
					fg_DeleteSqliteDatabaseFiles(DatabasePath);

					{
						CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_IntegerKeySchemaVersions));
						co_await Database.f_Open();
						co_await Database.f_ExecuteRaw(CStr::CFormat("CREATE TABLE integer_keys (id INTEGER PRIMARY KEY, value TEXT NOT NULL) {}") << c_Options[iOptions]);
						co_await Database.f_ExecuteRaw(CStr("INSERT INTO integer_keys (id, value) VALUES (1, 'seed')"));
						co_await Database.f_ApplySchema();
					}

					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_IntegerKeyOmittedSchemaVersions));
					co_await Database.f_Open();
					auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
					DMibExpect(bool(ApplyResult), ==, !bWithoutRowid);
					if (!ApplyResult)
						DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("'integer_keys.id' requires a value"), >=, aint(0));

					if (!bWithoutRowid)
						co_await Database.f_ExecuteRaw(CStr("INSERT INTO integer_keys (value) VALUES ('added')"));

					CSqlRawResult Count = co_await Database.f_QueryRaw(CStr("SELECT count(*) FROM integer_keys"));
					DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(bWithoutRowid ? 1 : 2));
				}

				co_return {};
			};

			DMibTestCategory("Rebuild refuses to change the rowids that a view reads") -> TCFuture<void>
			{
				for (umint iView = 0; iView < 2; ++iView)
				{
					bool bView = iView != 0;
					DMibTestPath(bView ? "view" : "no view");

					CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / (CStr::CFormat("TestSQLiteRebuildRowidView{}.sqlite") << iView);
					fg_DeleteSqliteDatabaseFiles(DatabasePath);

					{
						CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_RowidPromotionV1SchemaVersions));
						co_await Database.f_Open();
						co_await Database.f_ApplySchema();
						co_await Database.f_ExecuteRaw(CStr("INSERT INTO rowid_promotion (id, value) VALUES (42, 'answer')"));
						if (bView)
							co_await Database.f_ExecuteRaw(CStr("CREATE VIEW rowid_promotion_view AS SELECT rowid AS row_id, id FROM rowid_promotion"));
					}

					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_RowidPromotionSchemaVersions));
					co_await Database.f_Open();
					auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
					DMibExpect(bool(ApplyResult), ==, !bView);
					if (!ApplyResult)
					{
						DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("view 'rowid_promotion_view'"), >=, aint(0));
						DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("the table's existing rowids"), >=, aint(0));
					}

					CSqlRawResult Rows = co_await Database.f_QueryRaw(CStr("SELECT rowid, id FROM rowid_promotion"));
					DMibAssert(Rows.m_Rows.f_GetLen(), ==, umint(1));
					DMibExpect(Rows.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(bView ? 1 : 42));
					DMibExpect(Rows.m_Rows[0].m_Values[1].f_GetAsType<int64>(), ==, int64(42));
				}

				co_return {};
			};

			DMibTestCategory("Rebuild refuses to change the rowids that a kept unique index reads") -> TCFuture<void>
			{
				// The rebuild moves the row from rowid 1 to rowid 42, which would take it out of the rowid index.
				static constexpr ch8 const *c_Predicates[] = {"rowid < 10", "id < 100"};
				for (umint iPredicate = 0; iPredicate < 2; ++iPredicate)
				{
					bool bRowid = iPredicate == 0;
					DMibTestPath(bRowid ? "rowid" : "column");

					CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / (CStr::CFormat("TestSQLiteRebuildRowidUniqueIndex{}.sqlite") << iPredicate);
					fg_DeleteSqliteDatabaseFiles(DatabasePath);

					{
						CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_RowidPromotionV1SchemaVersions));
						co_await Database.f_Open();
						co_await Database.f_ApplySchema();
						co_await Database.f_ExecuteRaw(CStr("INSERT INTO rowid_promotion (id, value) VALUES (42, 'answer')"));
						co_await Database.f_ExecuteRaw(CStr::CFormat("CREATE UNIQUE INDEX rowid_promotion_value ON rowid_promotion (value) WHERE {}") << c_Predicates[iPredicate]);
					}

					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_RowidPromotionSchemaVersions));
					co_await Database.f_Open();
					auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
					DMibExpect(bool(ApplyResult), ==, !bRowid);
					if (!ApplyResult)
						DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("unique index 'rowid_promotion_value' may read the rowid of table 'rowid_promotion' as 'rowid'"), >=, aint(0));

					CSqlRawResult Rows = co_await Database.f_QueryRaw(CStr("SELECT rowid, id FROM rowid_promotion"));
					DMibAssert(Rows.m_Rows.f_GetLen(), ==, umint(1));
					DMibExpect(Rows.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(bRowid ? 1 : 42));

					auto DuplicateResult = co_await Database.f_ExecuteRaw(CStr("INSERT INTO rowid_promotion (id, value) VALUES (2, 'answer')")).f_Wrap();
					DMibExpect(bool(DuplicateResult), ==, false);
				}

				co_return {};
			};

			DMibTestCategory("Adoption refuses to change the rowids of an INTEGER PRIMARY KEY DESC that a view reads") -> TCFuture<void>
			{
				// A column constraint PRIMARY KEY DESC doesn't alias the rowid, but a table constraint PRIMARY KEY (id DESC) does.
				static constexpr ch8 const *c_Definitions[] = {"id INTEGER PRIMARY KEY DESC, value TEXT NOT NULL", "id INTEGER, value TEXT NOT NULL, PRIMARY KEY (id DESC)"};
				for (umint iDefinition = 0; iDefinition < 2; ++iDefinition)
				{
					bool bRowidAlias = iDefinition != 0;
					DMibTestPath(bRowidAlias ? "table constraint" : "column constraint");

					CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / (CStr::CFormat("TestSQLiteAdoptDescendingKeyView{}.sqlite") << iDefinition);
					fg_DeleteSqliteDatabaseFiles(DatabasePath);

					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_IntegerKeySchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ExecuteRaw(CStr::CFormat("CREATE TABLE integer_keys ({})") << c_Definitions[iDefinition]);
					co_await Database.f_ExecuteRaw(CStr("INSERT INTO integer_keys (id, value) VALUES (42, 'answer')"));
					co_await Database.f_ExecuteRaw(CStr("CREATE VIEW integer_keys_view AS SELECT rowid AS row_id, id FROM integer_keys"));

					auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
					DMibExpect(bool(ApplyResult), ==, bRowidAlias);
					if (!ApplyResult)
					{
						DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("view 'integer_keys_view'"), >=, aint(0));
						DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("the table's existing rowids"), >=, aint(0));
					}

					CSqlRawResult Rows = co_await Database.f_QueryRaw(CStr("SELECT row_id, id FROM integer_keys_view"));
					DMibAssert(Rows.m_Rows.f_GetLen(), ==, umint(1));
					DMibExpect(Rows.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(bRowidAlias ? 42 : 1));
					DMibExpect(Rows.m_Rows[0].m_Values[1].f_GetAsType<int64>(), ==, int64(42));
				}

				co_return {};
			};

			DMibTestCategory("Rebuild replacing every column of a WITHOUT ROWID table") -> TCFuture<void>
			{
				for (umint nRows = 0; nRows < 2; ++nRows)
				{
					DMibTestPath("{} rows"_f << nRows);

					CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / (CStr::CFormat("TestSQLiteRebuildWithoutRowid{}.sqlite") << nRows);
					fg_DeleteSqliteDatabaseFiles(DatabasePath);

					{
						CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_WithoutRowidV1SchemaVersions));
						co_await Database.f_Open();
						co_await Database.f_ExecuteRaw(CStr("CREATE TABLE without_rowid_rebuild (old_key TEXT PRIMARY KEY NOT NULL) WITHOUT ROWID"));
						if (nRows != 0)
							co_await Database.f_ExecuteRaw(CStr("INSERT INTO without_rowid_rebuild (old_key) VALUES ('old')"));
						co_await Database.f_ApplySchema();
					}

					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_WithoutRowidSchemaVersions));
					co_await Database.f_Open();
					auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
					DMibAssertTrue(bool(ApplyResult));

					CSqlRawResult TableList = co_await Database.f_QueryRaw(CStr("SELECT wr FROM pragma_table_list WHERE schema = 'main' AND name = 'without_rowid_rebuild'"));
					DMibAssert(TableList.m_Rows.f_GetLen(), ==, umint(1));
					DMibExpect(TableList.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

					CSqlRawResult Keys = co_await Database.f_QueryRaw(CStr("SELECT new_key FROM without_rowid_rebuild"));
					DMibAssert(Keys.m_Rows.f_GetLen(), ==, nRows);
					if (nRows != 0)
						DMibExpect(Keys.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("replacement"));
				}

				co_return {};
			};

			DMibTestCategory("Adoption refuses to drop AUTOINCREMENT") -> TCFuture<void>
			{
				static constexpr ch8 const *c_CreateSql[] =
					{
						"CREATE TABLE integer_keys (id INTEGER PRIMARY KEY AUTOINCREMENT, value TEXT NOT NULL)"
						, "CREATE TABLE integer_keys (id INTEGER, value TEXT NOT NULL, PRIMARY KEY (id AUTOINCREMENT))"
					}
				;

				for (umint iCreate = 0; iCreate < fg_ArraySize(c_CreateSql); ++iCreate)
				{
					DMibTestPath(CStr(c_CreateSql[iCreate]));

					// Windows cannot delete the database while a client from an earlier iteration still has it open.
					CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteAdoptAutoIncrement{}.sqlite"_f << iCreate);
					fg_DeleteSqliteDatabaseFiles(DatabasePath);

					{
						CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_IntegerKeySchemaVersions));
						co_await Database.f_Open();
						co_await Database.f_ExecuteRaw(CStr(c_CreateSql[iCreate]));
						co_await Database.f_ExecuteRaw(CStr("INSERT INTO integer_keys (id, value) VALUES (1, 'seed'), (2, 'deleted')"));
						co_await Database.f_ExecuteRaw(CStr("DELETE FROM integer_keys WHERE id = 2"));
					}

					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_IntegerKeySchemaVersions));
					co_await Database.f_Open();
					auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
					DMibAssert(bool(ApplyResult), ==, false);
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("AUTOINCREMENT") >= aint(0), ==, true);

					CSqlRawResult Sequence = co_await Database.f_QueryRaw(CStr("SELECT seq FROM sqlite_sequence WHERE name = 'integer_keys'"));
					DMibAssert(Sequence.m_Rows.f_GetLen(), ==, umint(1));
					DMibExpect(Sequence.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));
				}

				co_return {};
			};

			DMibTestCategory("Rebuild refuses to break a view that selects all columns") -> TCFuture<void>
			{
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRebuildWildcardView.sqlite";
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_RebuildVersion1SchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ApplySchema();
					co_await Database.f_ExecuteRaw(CStr("INSERT INTO rebuild_test (token, legacy_value) VALUES ('view-token', 'legacy')"));
					co_await Database.f_ExecuteRaw(CStr("CREATE VIEW rebuild_view (first, second, third) AS SELECT * FROM rebuild_test"));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_RebuildSchemaVersions));
				co_await Database.f_Open();

				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, false);
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("rebuild_view") >= aint(0), ==, true);

				CSqlRawResult ViewRows = co_await Database.f_QueryRaw(CStr("SELECT third FROM rebuild_view"));
				DMibAssert(ViewRows.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(ViewRows.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("legacy"));

				co_return {};
			};

			DMibTestCategory("Rebuild refuses to break a view that selects all columns through another view") -> TCFuture<void>
			{
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRebuildNestedWildcardView.sqlite";
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_RebuildVersion1SchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ApplySchema();
					co_await Database.f_ExecuteRaw(CStr("INSERT INTO rebuild_test (token, legacy_value) VALUES ('view-token', 'legacy')"));
					co_await Database.f_ExecuteRaw(CStr("CREATE VIEW rebuild_inner_view AS SELECT * FROM rebuild_test"));
					co_await Database.f_ExecuteRaw(CStr("CREATE VIEW rebuild_outer_view (first, second, third) AS SELECT * FROM rebuild_inner_view"));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_RebuildSchemaVersions));
				co_await Database.f_Open();

				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibAssert(bool(ApplyResult), ==, false);
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("rebuild_outer_view") >= aint(0), ==, true);

				CSqlRawResult ViewRows = co_await Database.f_QueryRaw(CStr("SELECT third FROM rebuild_outer_view"));
				DMibAssert(ViewRows.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(ViewRows.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("legacy"));

				co_return {};
			};

			DMibTestCategory("Rebuild refuses to break a trigger that reads a dropped column through a view") -> TCFuture<void>
			{
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRebuildTriggerThroughView.sqlite";
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_RebuildVersion1SchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ApplySchema();
					co_await Database.f_ExecuteRaw(CStr("INSERT INTO rebuild_test (token, legacy_value) VALUES ('view-token', 'legacy')"));
					co_await Database.f_ExecuteRaw(CStr("CREATE VIEW rebuild_all_view AS SELECT * FROM rebuild_test"));
					co_await Database.f_ExecuteRaw(CStr("CREATE TABLE rebuild_audit (value TEXT)"));
					co_await Database.f_ExecuteRaw(CStr("CREATE TRIGGER rebuild_audit_trigger AFTER INSERT ON rebuild_audit BEGIN SELECT legacy_value FROM rebuild_all_view; END"));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_RebuildSchemaVersions));
				co_await Database.f_Open();

				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibAssert(bool(ApplyResult), ==, false);
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("rebuild_audit_trigger") >= aint(0), ==, true);

				co_await Database.f_ExecuteRaw(CStr("INSERT INTO rebuild_audit (value) VALUES ('audited')"));

				co_return {};
			};

			DMibTestCategory("Adoption resolves a reference without columns to the primary key") -> TCFuture<void>
			{
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteAdoptImplicitForeignKey.sqlite";
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_RebuildKeepV1SchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ApplySchema();
					co_await Database.f_ExecuteRaw(CStr("DROP TABLE rebuild_keep_child"));
					// The declaration references the parent's unique code. The live key uses the parent's primary key.
					co_await Database.f_ExecuteRaw(CStr("CREATE TABLE rebuild_keep_child (id INTEGER PRIMARY KEY AUTOINCREMENT, parent_code TEXT NOT NULL REFERENCES rebuild_keep_parent)"));
					co_await Database.f_ExecuteRaw(CStr("DELETE FROM schema_migrations"));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_RebuildKeepV1SchemaVersions));
				co_await Database.f_Open();

				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, false);
				if (!ApplyResult)
				{
					CStr Error = ApplyResult.f_GetExceptionStr();
					DMibExpect(Error.f_Find("does not declare") >= aint(0), ==, true);
					DMibExpect(Error.f_Find("REFERENCES rebuild_keep_parent") >= aint(0), ==, true);
				}

				co_return {};
			};

			DMibTestCategory("CHECK comparison keeps token bounds") -> TCFuture<void>
			{
				using NMib::NSQL::NPrivate::fg_SqliteTableChecks;

				auto fExpression = [](ch8 const *_pCreateSql)
					{
						auto Checks = fg_SqliteTableChecks(CStr(_pCreateSql));
						return Checks.f_GetLen() == 1 ? Checks[0].m_Expression : CStr();
					}
				;

				CStr Separate = fExpression("CREATE TABLE t (a, b, \"a + b\", CHECK (a + b > 0))");
				DMibExpect(Separate.f_IsEmpty(), ==, false);
				DMibExpect(fExpression("CREATE TABLE t (a, b, \"a + b\", CHECK (\"a + b\" > 0))"), !=, Separate);
				DMibExpect(fExpression("CREATE TABLE t (a, b, \"a + b\", CHECK (\"a\" + B > 0))"), ==, Separate);
				DMibExpect(fExpression("CREATE TABLE t (a, b, \"a + b\", CHECK ('a' + b > 0))"), !=, Separate);

				// A quoted keyword can name a column. SQLite can also read a quoted true as a string when no matching column exists.
				DMibExpect(fExpression("CREATE TABLE t (\"null\", CHECK (\"null\"))"), !=, fExpression("CREATE TABLE t (\"null\", CHECK (NULL))"));
				DMibExpect(fExpression("CREATE TABLE t (a, CHECK (\"true\" = a))"), !=, fExpression("CREATE TABLE t (a, CHECK (TRUE = a))"));
				DMibExpect(fExpression("CREATE TABLE t (\"null\", CHECK (\"null\"))"), ==, fExpression("CREATE TABLE t (\"null\", CHECK (\"NULL\"))"));

				co_return {};
			};

			co_return {};
		};
	}

	DMibTestRegister(CSQLiteDatabase_Rebuilds_Tests, Malterlib::SQL);
}
