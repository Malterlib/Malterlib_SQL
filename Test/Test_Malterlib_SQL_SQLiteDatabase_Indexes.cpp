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
	// The custom NOCASE collation applies to the new unique index too.
	constexpr auto gc_CustomCollationIndexCodeColumn = fg_SqlColumn
		(
			NStr::gc_Str<"code">
			, &CRawChangeRow::m_Note
			, fg_SqlColumnOptions(ESqlColumnFlag::mc_None, NStr::gc_Str<"">, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pCustomSql = &NStr::gc_Str<"COLLATE NOCASE">.m_Str}})
		)
	;
	constexpr auto gc_CustomCollationIndexV1Table = fg_SqlTable<CRawChangeRow>
		(
			NStr::gc_Str<"custom_collation_index">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRawChangeRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), gc_CustomCollationIndexCodeColumn)
		)
	;
	constexpr auto gc_CustomCollationIndexV2Table = fg_SqlTable<CRawChangeRow>
		(
			NStr::gc_Str<"custom_collation_index">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRawChangeRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), gc_CustomCollationIndexCodeColumn)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"idx_custom_collation_index_code">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"code">))
		)
	;
	constexpr auto gc_CustomCollationIndexV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"custom_collation_index_0001">
			, fg_SqlDatabase(NStr::gc_Str<"custom_collation_index_database">, gc_CustomCollationIndexV1Table)
		)
	;
	constexpr auto gc_CustomCollationIndexV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"custom_collation_index_0002">
			, fg_SqlDatabase(NStr::gc_Str<"custom_collation_index_database">, gc_CustomCollationIndexV2Table)
		)
	;
	constexpr auto gc_CustomCollationIndexV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_CustomCollationIndexV1SchemaVersion));
	constexpr auto gc_CustomCollationIndexV2SchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_CustomCollationIndexV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_CustomCollationIndexV2SchemaVersion)
		)
	;

	struct CSQLiteDatabase_Indexes_Tests : public NMib::NTest::CTest
	{
		void f_DoTests();
	};

	void CSQLiteDatabase_Indexes_Tests::f_DoTests()
	{
		DMibTestSuite("SQLite index definition change") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteIndexDefinitionChange.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseIndexDefinitionChange(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite migration drops the indexes a version removes") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRemovedIndexes.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseRemovedIndexes(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite migration keeps an untracked unique index") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteUntrackedUniqueIndex.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseUntrackedUniqueIndex(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite declared unique index replaces a live index of its name in another collation than custom SQL gives the column") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pName;
				ch8 const *m_pInsertSql;
				bool m_bApplied;
			};

			static constexpr CCase c_Cases[] =
				{
					{"Codes that differ in case are rejected after the upgrade", "INSERT INTO custom_collation_index (id, code) VALUES (1, 'alpha')", true}
					, {"Codes that differ in case refuse the upgrade", "INSERT INTO custom_collation_index (id, code) VALUES (1, 'alpha'), (2, 'ALPHA')", false}
				}
			;

			for (umint iCase = 0; iCase < fg_ArraySize(c_Cases); ++iCase)
			{
				auto const &Case = c_Cases[iCase];
				DMibTestPath(CStr(Case.m_pName));

				// Windows cannot delete the database while a client from an earlier iteration still has it open.
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteCustomCollationIndex{}.sqlite"_f << iCase);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);
				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_CustomCollationIndexV1SchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ApplySchema();
					co_await Database.f_ExecuteRaw(CStr(Case.m_pInsertSql));
					co_await Database.f_ExecuteRaw(CStr("CREATE UNIQUE INDEX idx_custom_collation_index_code ON custom_collation_index (code COLLATE BINARY)"));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_CustomCollationIndexV2SchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, Case.m_bApplied);

				auto Version = co_await Database.f_QueryRaw(CStr("SELECT CAST(count(*) AS TEXT) AS value FROM schema_migrations WHERE id = 'custom_collation_index_0002'"));
				DMibAssert(Version.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Version.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr(Case.m_bApplied ? "1" : "0"));

				if (Case.m_bApplied)
				{
					auto DuplicateResult = co_await Database.f_ExecuteRaw(CStr("INSERT INTO custom_collation_index (id, code) VALUES (3, 'ALPHA')")).f_Wrap();
					DMibExpect(bool(DuplicateResult), ==, false);
				}
			}

			co_return {};
		};

		DMibTestSuite("SQLite declared index replaces a live index of its name with descending keys") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pName;
				ICSqlSchemaVersions const *m_pSchemaVersions;
				ch8 const *m_pCreateIndexSql;
			};

			static constexpr CCase c_Cases[] =
				{
					{
						"Nonunique"
						, &NDatabaseBackend::gc_UntrackedUniqueV2SchemaVersions<ESqlIndexFlag::mc_None>
						, "CREATE INDEX idx_untracked_unique_code ON untracked_unique (code DESC)"
					}
					,
					{
						"Unique"
						, &NDatabaseBackend::gc_UntrackedUniqueV2SchemaVersions<ESqlIndexFlag::mc_Unique>
						, "CREATE UNIQUE INDEX idx_untracked_unique_code ON untracked_unique (code DESC)"
					}
				}
			;

			for (umint iCase = 0; iCase < fg_ArraySize(c_Cases); ++iCase)
			{
				auto const &Case = c_Cases[iCase];
				DMibTestPath(CStr(Case.m_pName));

				// Windows cannot delete the database while a client from an earlier iteration still has it open.
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteDescendingIndex{}.sqlite"_f << iCase);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);
				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_UntrackedUniqueV1SchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ApplySchema();
					co_await Database.f_ExecuteRaw(CStr(Case.m_pCreateIndexSql));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(Case.m_pSchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				auto Descending = co_await Database.f_QueryRaw(CStr("SELECT CAST(count(*) AS TEXT) AS value FROM pragma_index_xinfo('idx_untracked_unique_code') WHERE key AND \"desc\""));
				DMibAssert(Descending.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Descending.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("0"));
			}

			co_return {};
		};

		DMibTestSuite("SQLite index check reads quoted collations as the catalog does")
		{
			using NMib::NSQL::NPrivate::fg_SqliteCollationName;

			DMibExpect(fg_SqliteCollationName("nocase"), ==, CStr("NOCASE"));
			DMibExpect(fg_SqliteCollationName("\"NoCase\""), ==, CStr("NOCASE"));
			DMibExpect(fg_SqliteCollationName("'rtrim'"), ==, CStr("RTRIM"));
			DMibExpect(fg_SqliteCollationName("[binary]"), ==, CStr("BINARY"));
			DMibExpect(fg_SqliteCollationName("`a``b`"), ==, CStr("A`B"));
			DMibExpect(fg_SqliteCollationName("\"a\"\"b\""), ==, CStr("A\"B"));
		};

		DMibTestSuite("SQLite schema migration creates indexes") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseIndexMigration.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseIndexMigration(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite schema migration keeps an index name differing in case") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseIndexNameCase.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_IndexVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();

				co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE UNIQUE INDEX \"IDX_INDEXED_PEOPLE_EMAIL\" ON \"indexed_people\" (\"email\")"));
			}

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_IndexSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			CSqlRawResult Indexes = co_await Database.f_QueryRaw(NStr::CStr("SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'indexed_people'"));
			DMibAssert(Indexes.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Indexes.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, NStr::CStr("IDX_INDEXED_PEOPLE_EMAIL"));

			co_return {};
		};
	}

	DMibTestRegister(CSQLiteDatabase_Indexes_Tests, Malterlib::SQL);
}
