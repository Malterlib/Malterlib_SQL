// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Test_Malterlib_SQL_PostgresDatabase_Shared.h"
#include "Test_Malterlib_SQL_DatabaseBackendShared_MigrationSchemas.h"

using namespace NMib;
using namespace NMib::NContainer;
using namespace NMib::NConcurrency;
using namespace NMib::NSQL;
using namespace NMib::NSQL::NTest::NPostgres;
using namespace NMib::NStr;

namespace NMib::NSQL::NTest::NPostgresDatabase
{
	// The CHECK uses between as an unquoted column name. Dropping and redeclaring the column also requires recreating the CHECK.
	constexpr auto gc_KeywordCheckV1Table = fg_SqlTable<CFkRetargetChildRow>
		(
			gc_Str<"keyword_check">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"between">, &CFkRetargetChildRow::m_ParentID))
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlCheck(gc_Str<"keyword_check_between">, gc_Str<"between > 0">))
		)
	;
	constexpr auto gc_KeywordCheckV2Table = fg_SqlTable<CFkRetargetChildRow>
		(
			gc_Str<"keyword_check">
			, fg_SqlColumns
			(
				fg_SqlColumn(gc_Str<"id">, &CFkRetargetChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(gc_Str<"between">, &CFkRetargetChildRow::m_ParentID, ESqlColumnFlag::mc_None, gc_Str<"1">)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlCheck(gc_Str<"keyword_check_between">, gc_Str<"between > 0">))
		)
	;
	constexpr auto gc_KeywordCheckV1SchemaVersion = fg_SqlSchemaVersion(gc_Str<"keyword_check_0001">, fg_SqlDatabase(gc_Str<"keyword_check_database">, gc_KeywordCheckV1Table));
	constexpr auto gc_KeywordCheckV2SchemaVersion = fg_SqlSchemaVersion(gc_Str<"keyword_check_0002">, fg_SqlDatabase(gc_Str<"keyword_check_database">, gc_KeywordCheckV2Table));
	constexpr auto gc_KeywordCheckV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_KeywordCheckV1SchemaVersion));
	constexpr auto gc_KeywordCheckV2SchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_KeywordCheckV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_KeywordCheckV2SchemaVersion, fg_SqlDropColumn(gc_Str<"keyword_check">, gc_Str<"between">))
		)
	;

	TCFuture<void> fg_TestPostgresIntegrationMigrations(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings)
	{
		auto CaptureScope = co_await g_CaptureExceptions;
		auto fCreateBackend = fg_PostgresBackendFactory(_Settings);

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Constrained rename migration") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseRenameConstrainedMigration(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Renamed table frees its key names for a table declared before it") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseReusedKeyNamesMigration(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuilt table takes key names that a retained table renames away") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseMovedKeyNamesMigration(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Column drop keeps an index on a function named like the column") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseDropColumnKeepsFunctionIndex(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Additive migration") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseMigration(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rename migration") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseRenameMigration(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild migration") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseRebuildMigration(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild preserves a user table sharing the scratch name") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseRebuildScratchNameCollision(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild adds a foreign key to a table created in the same version") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseRebuildAddsForeignKeyToNewTable(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Migration adds a unique column") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseAddUniqueColumnMigration(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Generated column") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseGeneratedColumn(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Generated column insert paths") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseGeneratedColumnInsertPaths(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Generated column rebuild migration") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseGeneratedColumnRebuildMigration(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Narrow autoincrement key") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseNarrowAutoIncrementKey(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild keeps table guarantees") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseRebuildKeepsTableGuarantees(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Backfill of an added column") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseBackfillOfAddedColumn(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Add column with expression default") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseAddColumnWithExpressionDefault(fCreateBackend);

			co_return {};
		};

		co_return {};
	}

	TCFuture<void> fg_TestPostgresIntegrationSchemaValidation(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings)
	{
		auto CaptureScope = co_await g_CaptureExceptions;
		auto fCreateBackend = fg_PostgresBackendFactory(_Settings);

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Declared table named like a materialized view fails the apply") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&gc_ReturningNarrowSchemaVersions));
			co_await Database.f_Open();

			co_await Database.f_ExecuteRaw(CStr("CREATE MATERIALIZED VIEW returning_narrow AS SELECT 1::int8 AS id"));
			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			co_await Database.f_ExecuteRaw(CStr("DROP MATERIALIZED VIEW returning_narrow"));

			DMibAssertFalse(bool(ApplyResult));
			DMibExpectTrue(ApplyResult.f_GetExceptionStr().f_Find("already exists") >= 0);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Renamed column keeps its CHECK") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseRenameColumnWithCheck(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("CHECK changed under the same name is rejected") -> TCFuture<void>
		{
			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_ChangedCheckV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_ChangedCheckSchemaVersions));
			co_await Version2Database.f_Open();

			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("CHECK removed without a rebuild is rejected") -> TCFuture<void>
		{
			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_RemovedCheckV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_RemovedCheckSchemaVersions));
			co_await Version2Database.f_Open();

			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("no longer declared") >= aint(0), ==, true);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Required column removed without a migration is rejected") -> TCFuture<void>
		{
			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_OmittedRequiredColumnV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_OmittedRequiredColumnSchemaVersions));
			co_await Version2Database.f_Open();

			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("no longer declared") >= aint(0), ==, true);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Required primary key removed without a migration is rejected") -> TCFuture<void>
		{
			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_OmittedPrimaryKeyV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_OmittedPrimaryKeySchemaVersions));
			co_await Version2Database.f_Open();

			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("no longer declared") >= aint(0), ==, true);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Gap in the applied history") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseHistoryGapValidation(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Reordered applied history") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseHistoryOrderValidation(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Transform migration") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseTransformMigration(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Unknown version validation") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseUnknownVersionValidation(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Checksum validation") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseChecksumValidation(fCreateBackend);

			co_return {};
		};

		DMibTestCategory("Schema history with columns that are not text fails the apply") -> TCFuture<void>
		{
			static constexpr ch8 const *c_CreateSql[] =
				{
					"CREATE TABLE schema_migrations (id BIGINT PRIMARY KEY, name TEXT NOT NULL, checksum TEXT NOT NULL, "
					"applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP, applied_by_version TEXT NOT NULL)"
					, "CREATE TABLE schema_migrations (id TEXT PRIMARY KEY, name TEXT NOT NULL, checksum TEXT, "
					"applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP, applied_by_version TEXT NOT NULL)"
				}
			;
			static constexpr ch8 const *c_InsertSql[] =
				{
					"INSERT INTO schema_migrations (id, name, checksum, applied_by_version) VALUES (1, 'numeric', 'checksum', 'test')"
					, "INSERT INTO schema_migrations (id, name, checksum, applied_by_version) VALUES ('null-checksum', 'null', NULL, 'test')"
				}
			;

			for (umint iCase = 0; iCase < 2; ++iCase)
			{
				DMibTestPath(iCase == 0 ? "Numeric id" : "NULL checksum");

				co_await fg_ResetPostgresBackendTestSchema(_Client);
				co_await _Client(&CPostgresClientActor::f_Execute, CStr(c_CreateSql[iCase]));
				co_await _Client(&CPostgresClientActor::f_Execute, CStr(c_InsertSql[iCase]));

				CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibAssertFalse(bool(ApplyResult));
				DMibExpectTrue(ApplyResult.f_GetExceptionStr().f_Find("schema_migrations has an id or checksum that is not text") >= 0);
			}

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Required column validation") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseRequiredColumnValidation(fCreateBackend);

			co_return {};
		};

		co_return {};
	}

	TCFuture<void> fg_TestPostgresIntegrationColumnDrops(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings)
	{
		auto CaptureScope = co_await g_CaptureExceptions;
		auto fCreateBackend = fg_PostgresBackendFactory(_Settings);

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Drop column recreates a reused constraint name") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseDropColumnReusedConstraint(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Drop column restores a declared CHECK on a column named like a keyword") -> TCFuture<void>
		{
			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&gc_KeywordCheckV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
				co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO keyword_check (id, \"between\") VALUES (1, 5)"));
			}

			CSqlDatabaseClient Database(fCreateBackend(&gc_KeywordCheckV2SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto Checks = co_await Database.f_QueryRaw(CStr("SELECT count(*)::text AS value FROM pg_constraint WHERE conname = 'keyword_check_between'"));
			DMibAssert(Checks.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Checks.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("1"));

			auto RejectedResult = co_await Database.f_ExecuteRaw(CStr("INSERT INTO keyword_check (id, \"between\") VALUES (2, -1)")).f_Wrap();
			DMibExpectFalse(bool(RejectedResult));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Drop column alongside an added column") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseDropColumnWithAddedColumn(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Drop column that the schema declares again") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseDropColumnRedeclared(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild before a drop of a column that the schema declares again") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseRebuildBeforeDropOfRedeclaredColumn(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild before a drop of a column that the previous version leaves out") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseRebuildBeforeDropOfOmittedColumn(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild and rename before a drop of a column that the previous version leaves out") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseRebuildBeforeDropOfOmittedColumnAfterRename(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Drop key that the schema declares again") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseDropKeyRedeclared(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Drop column migration") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseDropColumnMigration(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Drop column migration keeps undeclared columns") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseDropColumnKeepsUndeclaredColumn(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild keeps undeclared columns") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseRebuildKeepsUndeclaredColumn(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Drop column keeps a column a later operation drops") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseDropColumnKeepsLaterDroppedColumn(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild keeps a column a later operation drops") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseRebuildKeepsLaterDroppedColumn(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild keeps a column dropped after a table rename") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseRebuildKeepsColumnDroppedAfterTableRename(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild of a table that a later rename moves away") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseRebuildOfTableRenamedAway(fCreateBackend);

			co_return {};
		};

		co_return {};
	}
}
