// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Test_Malterlib_SQL_DatabaseBackendShared.h"
#include "Test_Malterlib_SQL_DatabaseBackendShared_MigrationSchemas.h"

namespace NMib::NSQL::NTest::NDatabaseBackend
{
	constexpr auto gc_IndexChangeV1Table = fg_SqlTable<CIndexChangeRow>
		(
			NStr::gc_Str<"index_change">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CIndexChangeRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CIndexChangeRow::m_Code)
			)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"idx_index_change_code">, ESqlIndexFlag::mc_None, NStr::gc_Str<"code">))
		)
	;

	constexpr auto gc_IndexChangeV2Table = fg_SqlTable<CIndexChangeRow>
		(
			NStr::gc_Str<"index_change">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CIndexChangeRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CIndexChangeRow::m_Code)
			)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"idx_index_change_code">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"code">))
		)
	;

	constexpr auto gc_InsertIndexChangeV1 = fg_SqlPreparedInsert(gc_IndexChangeV1Table);
	constexpr auto gc_InsertIndexChangeV2 = fg_SqlPreparedInsert(gc_IndexChangeV2Table);
	constexpr auto gc_IndexChangeV1Database = fg_SqlDatabase(NStr::gc_Str<"index_change_database">, gc_IndexChangeV1Table);
	constexpr auto gc_IndexChangeV2Database = fg_SqlDatabase(NStr::gc_Str<"index_change_database">, gc_IndexChangeV2Table);
	constexpr auto gc_IndexChangeV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"index_change_0001">, gc_IndexChangeV1Database);
	constexpr auto gc_IndexChangeV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"index_change_0002">, gc_IndexChangeV2Database);
	constexpr auto gc_IndexChangeV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_IndexChangeV1SchemaVersion));
	constexpr auto gc_IndexChangeV2SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_IndexChangeV1SchemaVersion), fg_SqlSchemaMigration(gc_IndexChangeV2SchemaVersion));

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseIndexDefinitionChange(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_IndexChangeV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.template f_Insert<gc_InsertIndexChangeV1>(NStr::CStr("code"));

			co_await Version1Database.f_ExecuteRaw(NStr::CStr("DROP INDEX idx_index_change_code"));
			co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE UNIQUE INDEX idx_index_change_code ON index_change (code) WHERE code = 'other'"));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_IndexChangeV2SchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("Changed index definition takes effect") -> NConcurrency::TCFuture<void>
		{
			auto DuplicateResult = co_await Version2Database.template f_Insert<gc_InsertIndexChangeV2>(NStr::CStr("code")).f_Wrap();
			DMibExpect(bool(DuplicateResult), ==, false);

			co_return {};
		};

		co_return {};
	}

	namespace
	{
		// Each case starts from the first version with a unique index that the schema doesn't declare.
		auto fg_CreateUntrackedUniqueIndex
			(
				NConcurrency::TCActor<ICSqlDatabaseBackendActor> _ResetBackend
				, NConcurrency::TCActor<ICSqlDatabaseBackendActor> _Backend
				, NStr::CStr _CreateIndexSql
			)
			-> NConcurrency::TCFuture<void>
		{
			{
				CSqlDatabaseClient Database(fg_Move(_ResetBackend));
				co_await Database.f_Open();

				co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE IF EXISTS untracked_unique"));
				co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE IF EXISTS schema_migrations"));
			}

			CSqlDatabaseClient Database(fg_Move(_Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			co_await Database.template f_Insert<gc_InsertUntrackedUnique>(NStr::CStr("code"));
			co_await Database.f_ExecuteRaw(fg_Move(_CreateIndexSql));

			co_return {};
		}
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseUntrackedUniqueIndex(FCreateBackend _fCreateBackend)
	{
		struct CCase
		{
			ch8 const *m_pName;
			ICSqlSchemaVersions const *m_pSchemaVersions;
			ch8 const *m_pCreateIndexSql;
			bool m_bApplied;
		};

		static constexpr ch8 const *c_pFullIndexSql = "CREATE UNIQUE INDEX idx_untracked_unique_code ON untracked_unique (code)";
		// The declared index covers every row, including those covered by the partial unique index.
		static constexpr ch8 const *c_pPartialIndexSql = "CREATE UNIQUE INDEX idx_untracked_unique_code ON untracked_unique (code) WHERE code <> ''";

		static constexpr CCase c_Cases[] =
			{
				{"Nonunique declaration is refused", &gc_UntrackedUniqueV2SchemaVersions<ESqlIndexFlag::mc_None>, c_pFullIndexSql, false}
				, {"Nonunique declaration in a rebuild is refused", &gc_UntrackedUniqueRebuildV2SchemaVersions<ESqlIndexFlag::mc_None>, c_pFullIndexSql, false}
				, {"Unique declaration keeps the index", &gc_UntrackedUniqueV2SchemaVersions<ESqlIndexFlag::mc_Unique>, c_pFullIndexSql, true}
				, {"Unique declaration in a rebuild keeps the index", &gc_UntrackedUniqueRebuildV2SchemaVersions<ESqlIndexFlag::mc_Unique>, c_pFullIndexSql, true}
				, {"Unique declaration replaces a partial index", &gc_UntrackedUniqueV2SchemaVersions<ESqlIndexFlag::mc_Unique>, c_pPartialIndexSql, true}
				, {"Unique declaration in a rebuild replaces a partial index", &gc_UntrackedUniqueRebuildV2SchemaVersions<ESqlIndexFlag::mc_Unique>, c_pPartialIndexSql, true}
			}
		;

		for (auto const &Case : c_Cases)
		{
			DMibTestPath(NStr::CStr(Case.m_pName));

			co_await fg_CreateUntrackedUniqueIndex
				(
					_fCreateBackend(&gc_UntrackedUniqueV1SchemaVersions)
					, _fCreateBackend(&gc_UntrackedUniqueV1SchemaVersions)
					, NStr::CStr(Case.m_pCreateIndexSql)
				)
			;

			CSqlDatabaseClient Database(_fCreateBackend(Case.m_pSchemaVersions));
			co_await Database.f_Open();
			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, Case.m_bApplied);
			if (!ApplyResult && !Case.m_bApplied)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("could allow duplicate keys"), >=, aint(0));

			auto DuplicateResult = co_await Database.template f_Insert<gc_InsertUntrackedUnique>(NStr::CStr("code")).f_Wrap();
			DMibExpect(bool(DuplicateResult), ==, false);
		}

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRemovedIndexes(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_RemovedIndexV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.template f_Insert<gc_InsertRemovedIndexSyncV1>(NStr::CStr("code"), NStr::CStr("name"), NStr::CStr("label"), NStr::CStr("note"));
			co_await Version1Database.template f_Insert<gc_InsertRemovedIndexRebuildV1>(NStr::CStr("code"), NStr::CStr("name"), NStr::CStr("label"), NStr::CStr("note"));

			co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE UNIQUE INDEX user_removed_index_sync_note ON removed_index_sync (note)"));
			co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE UNIQUE INDEX user_removed_index_rebuild_note ON removed_index_rebuild (note)"));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_RemovedIndexV2SchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("Additive sync drops an index the version removes") -> NConcurrency::TCFuture<void>
		{
			auto RemovedResult = co_await Version2Database.template f_Insert<gc_InsertRemovedIndexSyncV2>
				(
					NStr::CStr("code")
					, NStr::CStr("name-2")
					, NStr::CStr("label-2")
					, NStr::CStr("note-2")
				)
				.f_Wrap()
			;
			DMibExpect(bool(RemovedResult), ==, true);

			auto KeptResult = co_await Version2Database.template f_Insert<gc_InsertRemovedIndexSyncV2>(NStr::CStr("code-3"), NStr::CStr("name"), NStr::CStr("label-3"), NStr::CStr("note-3"))
				.f_Wrap()
			;
			DMibExpect(bool(KeptResult), ==, false);

			auto UserResult = co_await Version2Database.template f_Insert<gc_InsertRemovedIndexSyncV2>(NStr::CStr("code-4"), NStr::CStr("name-4"), NStr::CStr("label-4"), NStr::CStr("note"))
				.f_Wrap()
			;
			DMibExpect(bool(UserResult), ==, false);

			auto ConstraintResult = co_await Version2Database.template f_Insert<gc_InsertRemovedIndexSyncV2>
				(
					NStr::CStr("code-5")
					, NStr::CStr("name-5")
					, NStr::CStr("label")
					, NStr::CStr("note-5")
				)
				.f_Wrap()
			;
			DMibExpect(bool(ConstraintResult), ==, false);

			co_return {};
		};

		DMibTestCategory("Rebuild drops an index the version removes") -> NConcurrency::TCFuture<void>
		{
			auto RemovedResult = co_await Version2Database.template f_Insert<gc_InsertRemovedIndexRebuildV2>
				(
					NStr::CStr("code")
					, NStr::CStr("name-2")
					, NStr::CStr("label-2")
					, NStr::CStr("note-2")
				)
				.f_Wrap()
			;
			DMibExpect(bool(RemovedResult), ==, true);

			auto KeptResult = co_await Version2Database.template f_Insert<gc_InsertRemovedIndexRebuildV2>
				(
					NStr::CStr("code-3")
					, NStr::CStr("name")
					, NStr::CStr("label-3")
					, NStr::CStr("note-3")
				)
				.f_Wrap()
			;
			DMibExpect(bool(KeptResult), ==, false);

			auto UserResult = co_await Version2Database.template f_Insert<gc_InsertRemovedIndexRebuildV2>
				(
					NStr::CStr("code-4")
					, NStr::CStr("name-4")
					, NStr::CStr("label-4")
					, NStr::CStr("note")
				)
				.f_Wrap()
			;
			DMibExpect(bool(UserResult), ==, false);

			auto ConstraintResult = co_await Version2Database.template f_Insert<gc_InsertRemovedIndexRebuildV2>
				(
					NStr::CStr("code-5")
					, NStr::CStr("name-5")
					, NStr::CStr("label")
					, NStr::CStr("note-5")
				)
				.f_Wrap()
			;
			DMibExpect(bool(ConstraintResult), ==, false);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseIndexMigration(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_IndexVersion1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			CIndexedRow Row;
			Row.m_Email = "unique@example.com";
			co_await Version1Database.f_Insert(gc_IndexVersion1Table, fg_Move(Row));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_IndexSchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		CIndexedRow DuplicateRow;
		DuplicateRow.m_Email = "unique@example.com";

		auto InsertDuplicateResult = co_await Version2Database.f_Insert(gc_IndexVersion2Table, fg_Move(DuplicateRow)).f_Wrap();

		DMibExpect(bool(InsertDuplicateResult), ==, false);

		co_return {};
	}
}
