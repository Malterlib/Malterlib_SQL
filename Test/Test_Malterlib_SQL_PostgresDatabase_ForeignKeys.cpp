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

namespace NMib::NSQL::NTest::NDatabaseBackend
{
	// The declared email index collides with the name PostgreSQL gives the primary-key index.
	struct CIndexCollisionRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Email;
	};

	constexpr auto gc_IndexCollisionTable = fg_SqlTable<CIndexCollisionRow>
		(
			NStr::gc_Str<"index_collision">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CIndexCollisionRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"email">, &CIndexCollisionRow::m_Email)
			)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"index_collision_pkey">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"email">))
		)
	;
	constexpr auto gc_IndexCollisionDatabase = fg_SqlDatabase(NStr::gc_Str<"index_collision_database">, gc_IndexCollisionTable);
	constexpr auto gc_IndexCollisionSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"index_collision_0001">, gc_IndexCollisionDatabase);
	constexpr auto gc_IndexCollisionSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_IndexCollisionSchemaVersion));

	// A renamed table keeps a standalone unique index that a child foreign key uses, and a new table takes the renamed table's old name.
	constexpr auto gc_RenamedIndexParentV1Table = fg_SqlTable<CRebuildKeepParentRow>
		(
			NStr::gc_Str<"renamed_index_parent">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CRebuildKeepParentRow::m_Code)
			)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"idx_renamed_index_parent_code">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"code">))
		)
	;

	constexpr auto gc_RenamedIndexParentV2Table = fg_SqlTable<CRebuildKeepParentRow>
		(
			NStr::gc_Str<"renamed_index_parent_renamed">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CRebuildKeepParentRow::m_Code)
			)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"idx_renamed_index_parent_code">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"code">))
		)
	;

	constexpr auto gc_RenamedIndexReplacementV2Table = fg_SqlTable<CRebuildKeepParentRow>
		(
			NStr::gc_Str<"renamed_index_parent">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CRebuildKeepParentRow::m_Code)
			)
		)
	;

	constexpr auto gc_RenamedIndexChildV1Table = fg_SqlTable<CRebuildKeepChildRow>
		(
			NStr::gc_Str<"renamed_index_child">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"parent_code">, &CRebuildKeepChildRow::m_ParentCode)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints
			(
				fg_SqlForeignKey<&CRebuildKeepChildRow::m_ParentCode>
				(
					NStr::gc_Str<"renamed_index_child_parent_fk">
					, fg_SqlReferences<&CRebuildKeepParentRow::m_Code>(gc_RenamedIndexParentV1Table)
				)
			)
		)
	;

	constexpr auto gc_RenamedIndexChildV2Table = fg_SqlTable<CRebuildKeepChildRow>
		(
			NStr::gc_Str<"renamed_index_child">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"parent_code">, &CRebuildKeepChildRow::m_ParentCode)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints
			(
				fg_SqlForeignKey<&CRebuildKeepChildRow::m_ParentCode>
				(
					NStr::gc_Str<"renamed_index_child_parent_fk">
					, fg_SqlReferences<&CRebuildKeepParentRow::m_Code>(gc_RenamedIndexParentV2Table)
				)
			)
		)
	;

	constexpr auto gc_InsertRenamedIndexParentV1 = fg_SqlPreparedInsert(gc_RenamedIndexParentV1Table);
	constexpr auto gc_InsertRenamedIndexChildV2 = fg_SqlPreparedInsert(gc_RenamedIndexChildV2Table);
	constexpr auto gc_RenamedIndexV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"renamed_index_0001">
			, fg_SqlDatabase(NStr::gc_Str<"renamed_index_database">, gc_RenamedIndexParentV1Table, gc_RenamedIndexChildV1Table)
		)
	;
	constexpr auto gc_RenamedIndexV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"renamed_index_0002">
			, fg_SqlDatabase(NStr::gc_Str<"renamed_index_database">, gc_RenamedIndexParentV2Table, gc_RenamedIndexReplacementV2Table, gc_RenamedIndexChildV2Table)
		)
	;
	constexpr auto gc_RenamedIndexV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RenamedIndexV1SchemaVersion));
	constexpr auto gc_RenamedIndexSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RenamedIndexV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RenamedIndexV2SchemaVersion, fg_SqlRenameTable(NStr::gc_Str<"renamed_index_parent">, NStr::gc_Str<"renamed_index_parent_renamed">))
		)
	;

	// The migration reuses a dropped table's name and moves an index to a rebuilt table without renaming the index.
	constexpr auto gc_ReplacedTableOldV1Table = fg_SqlTable<CRebuildKeepParentRow>
		(
			NStr::gc_Str<"replaced_table">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CRebuildKeepParentRow::m_Code)
			)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"idx_replaced_table_code">, NStr::gc_Str<"code">))
		)
	;

	constexpr auto gc_ReplacedTableNewV1Table = fg_SqlTable<CRebuildKeepParentRow>
		(
			NStr::gc_Str<"replaced_table_new">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CRebuildKeepParentRow::m_Code)
			)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"idx_replaced_table_moved">, NStr::gc_Str<"code">))
		)
	;

	constexpr auto gc_ReplacedTableRebuiltV1Table = fg_SqlTable<CRebuildKeepParentRow>
		(
			NStr::gc_Str<"replaced_table_rebuilt">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CRebuildKeepParentRow::m_Code)
			)
		)
	;

	constexpr auto gc_ReplacedTableV2Table = fg_SqlTable<CRebuildKeepParentRow>
		(
			NStr::gc_Str<"replaced_table">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CRebuildKeepParentRow::m_Code)
			)
		)
	;

	constexpr auto gc_ReplacedTableRebuiltV2Table = fg_SqlTable<CRebuildKeepParentRow>
		(
			NStr::gc_Str<"replaced_table_rebuilt">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CRebuildKeepParentRow::m_Code)
			)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"idx_replaced_table_moved">, NStr::gc_Str<"code">))
		)
	;

	constexpr auto gc_InsertReplacedTableNewV1 = fg_SqlPreparedInsert(gc_ReplacedTableNewV1Table);
	constexpr auto gc_ReplacedTableV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"replaced_table_0001">
			, fg_SqlDatabase(NStr::gc_Str<"replaced_table_database">, gc_ReplacedTableOldV1Table, gc_ReplacedTableNewV1Table, gc_ReplacedTableRebuiltV1Table)
		)
	;
	constexpr auto gc_ReplacedTableV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"replaced_table_0002">
			, fg_SqlDatabase(NStr::gc_Str<"replaced_table_database">, gc_ReplacedTableV2Table, gc_ReplacedTableRebuiltV2Table)
		)
	;
	constexpr auto gc_ReplacedTableV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_ReplacedTableV1SchemaVersion));
	constexpr auto gc_ReplacedTableSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_ReplacedTableV1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_ReplacedTableV2SchemaVersion
				, fg_SqlDropTable(NStr::gc_Str<"replaced_table">)
				, fg_SqlRenameTable(NStr::gc_Str<"replaced_table_new">, NStr::gc_Str<"replaced_table">)
				, fg_SqlRebuildTable(NStr::gc_Str<"replaced_table_rebuilt">)
			)
		)
	;
}

namespace NMib::NSQL::NTest::NPostgresDatabase
{
	constexpr auto gc_FkParentRebuildThenDropSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration(NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion2SchemaVersion, fg_SqlRebuildTable(gc_Str<"fk_parent">), fg_SqlDropTable(gc_Str<"fk_parent">))
		)
	;

	constexpr auto gc_DroppedChildParentTable = fg_SqlTable<CFkRetargetParentRow>
		(
			gc_Str<"dropped_child_parent">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;

	constexpr auto gc_DroppedChildTable = fg_SqlTable<CFkRetargetChildRow>
		(
			gc_Str<"dropped_child">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"parent_id">, &CFkRetargetChildRow::m_ParentID))
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlForeignKey<&CFkRetargetChildRow::m_ParentID>(gc_Str<"dropped_child_parent_fk">, fg_SqlReferences(gc_Str<"dropped_child_parent">, gc_Str<"id">)))
		)
	;

	constexpr auto gc_DroppedChildReplacementV1Table = fg_SqlTable<CFkRetargetChildRow>
		(
			gc_Str<"dropped_child_replacement">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"parent_id">, &CFkRetargetChildRow::m_ParentID))
		)
	;

	constexpr auto gc_DroppedChildReplacementV2Table = fg_SqlTable<CFkRetargetChildRow>
		(
			gc_Str<"dropped_child">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"parent_id">, &CFkRetargetChildRow::m_ParentID))
		)
	;

	constexpr auto gc_DroppedChildV1SchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"dropped_child_0001">
			, fg_SqlDatabase(gc_Str<"dropped_child_database">, gc_DroppedChildParentTable, gc_DroppedChildTable, gc_DroppedChildReplacementV1Table)
		)
	;
	constexpr auto gc_DroppedChildV2SchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"dropped_child_0002">
			, fg_SqlDatabase(gc_Str<"dropped_child_database">, gc_DroppedChildParentTable, gc_DroppedChildReplacementV2Table)
		)
	;
	constexpr auto gc_DroppedChildV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_DroppedChildV1SchemaVersion));
	constexpr auto gc_DroppedChildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_DroppedChildV1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_DroppedChildV2SchemaVersion
				, fg_SqlRebuildTable(gc_Str<"dropped_child_parent">)
				, fg_SqlDropTable(gc_Str<"dropped_child">)
				, fg_SqlRenameTable(gc_Str<"dropped_child_replacement">, gc_Str<"dropped_child">)
			)
		)
	;

	constexpr auto gc_PromotedParentTable = fg_SqlTable<CFkRetargetParentRow>
		(
			gc_Str<"promoted_parent">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;

	constexpr auto gc_PromotedParentStagedTable = fg_SqlTable<CFkRetargetParentRow>
		(
			gc_Str<"promoted_parent_staged">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;

	constexpr auto gc_PromotedParentArchiveTable = fg_SqlTable<CFkRetargetParentRow>
		(
			gc_Str<"promoted_parent_archive">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;

	constexpr auto gc_PromotedParentV1SchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"promoted_parent_0001">
			, fg_SqlDatabase(gc_Str<"promoted_parent_database">, gc_PromotedParentTable, gc_PromotedParentStagedTable)
		)
	;
	constexpr auto gc_PromotedParentV2SchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"promoted_parent_0002">
			, fg_SqlDatabase(gc_Str<"promoted_parent_database">, gc_PromotedParentArchiveTable, gc_PromotedParentTable)
		)
	;
	constexpr auto gc_PromotedParentV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_PromotedParentV1SchemaVersion));
	constexpr auto gc_PromotedParentSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_PromotedParentV1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_PromotedParentV2SchemaVersion
				, fg_SqlRebuildTable(gc_Str<"promoted_parent">)
				, fg_SqlRenameTable(gc_Str<"promoted_parent">, gc_Str<"promoted_parent_archive">)
				, fg_SqlRenameTable(gc_Str<"promoted_parent_staged">, gc_Str<"promoted_parent">)
			)
		)
	;

	constexpr auto gc_RenamedPrimaryKeyV1Table = fg_SqlTable<CFkRetargetChildRow>
		(
			gc_Str<"renamed_primary_key_test">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetChildRow::m_ID), fg_SqlColumn(gc_Str<"parent_id">, &CFkRetargetChildRow::m_ParentID))
			, fg_SqlIndexes()
			, fg_SqlConstraints
			(
				fg_SqlPrimaryKey(gc_Str<"renamed_primary_key_v1">, gc_Str<"id">)
				, fg_SqlUnique(gc_Str<"renamed_unique_v1">, gc_Str<"parent_id">)
				, fg_SqlForeignKey<&CFkRetargetChildRow::m_ParentID>(gc_Str<"renamed_foreign_key_v1">, fg_SqlReferences(gc_Str<"renamed_primary_key_test">, gc_Str<"id">))
				, fg_SqlCheck(gc_Str<"renamed_check_v1">, gc_Str<"parent_id > 0">)
			)
		)
	;

	constexpr auto gc_RenamedPrimaryKeyV2Table = fg_SqlTable<CFkRetargetChildRow>
		(
			gc_Str<"renamed_primary_key_test">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetChildRow::m_ID), fg_SqlColumn(gc_Str<"parent_id">, &CFkRetargetChildRow::m_ParentID))
			, fg_SqlIndexes()
			, fg_SqlConstraints
			(
				fg_SqlPrimaryKey(gc_Str<"renamed_primary_key_v2">, gc_Str<"id">)
				, fg_SqlUnique(gc_Str<"renamed_unique_v2">, gc_Str<"parent_id">)
				, fg_SqlForeignKey<&CFkRetargetChildRow::m_ParentID>(gc_Str<"renamed_foreign_key_v2">, fg_SqlReferences(gc_Str<"renamed_primary_key_test">, gc_Str<"id">))
				, fg_SqlCheck(gc_Str<"renamed_check_v2">, gc_Str<"parent_id > 0">)
			)
		)
	;

	constexpr auto gc_RenamedPrimaryKeyV1SchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"renamed_primary_key_0001">
			, fg_SqlDatabase(gc_Str<"renamed_primary_key_database">, gc_RenamedPrimaryKeyV1Table)
		)
	;
	constexpr auto gc_RenamedPrimaryKeyV2SchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"renamed_primary_key_0002">
			, fg_SqlDatabase(gc_Str<"renamed_primary_key_database">, gc_RenamedPrimaryKeyV2Table)
		)
	;
	constexpr auto gc_RenamedPrimaryKeyV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RenamedPrimaryKeyV1SchemaVersion));
	constexpr auto gc_RenamedPrimaryKeySchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RenamedPrimaryKeyV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RenamedPrimaryKeyV2SchemaVersion)
		)
	;

	// The new name for the parent_id constraint already belongs to the unique constraint on code.
	struct CRenameCollisionRow
	{
		int64 m_ID = 0;
		int64 m_ParentID = 0;
		CStr m_Code;
	};

	constexpr auto gc_RenameCollisionV1Table = fg_SqlTable<CRenameCollisionRow>
		(
			gc_Str<"rename_collision">
			, fg_SqlColumns
			(
				fg_SqlColumn(gc_Str<"id">, &CRenameCollisionRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(gc_Str<"parent_id">, &CRenameCollisionRow::m_ParentID)
				, fg_SqlColumn(gc_Str<"code">, &CRenameCollisionRow::m_Code, ESqlColumnFlag::mc_Unique)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlUnique(gc_Str<"rename_collision_parent_key">, gc_Str<"parent_id">))
		)
	;
	constexpr auto gc_RenameCollisionV2Table = fg_SqlTable<CRenameCollisionRow>
		(
			gc_Str<"rename_collision">
			, fg_SqlColumns
			(
				fg_SqlColumn(gc_Str<"id">, &CRenameCollisionRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(gc_Str<"parent_id">, &CRenameCollisionRow::m_ParentID)
				, fg_SqlColumn(gc_Str<"code">, &CRenameCollisionRow::m_Code, ESqlColumnFlag::mc_Unique)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlUnique(gc_Str<"rename_collision_code_key">, gc_Str<"parent_id">))
		)
	;
	constexpr auto gc_RenameCollisionV1SchemaVersion = fg_SqlSchemaVersion(gc_Str<"rename_collision_0001">, fg_SqlDatabase(gc_Str<"rename_collision_database">, gc_RenameCollisionV1Table));
	constexpr auto gc_RenameCollisionV2SchemaVersion = fg_SqlSchemaVersion(gc_Str<"rename_collision_0002">, fg_SqlDatabase(gc_Str<"rename_collision_database">, gc_RenameCollisionV2Table));
	constexpr auto gc_RenameCollisionV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RenameCollisionV1SchemaVersion));
	constexpr auto gc_RenameCollisionSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RenameCollisionV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RenameCollisionV2SchemaVersion)
		)
	;

	TCFuture<void> fg_TestPostgresIntegrationForeignKeys(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings)
	{
		auto CaptureScope = co_await g_CaptureExceptions;
		auto fCreateBackend = fg_PostgresBackendFactory(_Settings);

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Referenced table rebuild migration") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseForeignKeyRebuildMigration(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Referenced table rebuild applies child foreign key changes") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseParentRebuildChildForeignKeyChanges(fCreateBackend);

			// Restoring the key under its old name and then renaming it must leave exactly one key.
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_FkChildKeyRenamedAfterParentRebuildSchemaVersions));
			co_await Database.f_Open();
			CSqlRawResult ForeignKeys = co_await Database.f_QueryRaw(CStr("SELECT conname::text AS name FROM pg_constraint WHERE contype = 'f' AND conrelid = 'fk_child'::regclass"));
			DMibAssert(ForeignKeys.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(ForeignKeys.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("fk_child_parent_renamed_fk"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Upgrade recreates a dropped table with its foreign keys") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseRecreatedTableForeignKeys(fCreateBackend, NStr::CStr("DROP TABLE fk_parent CASCADE"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Upgrade that creates a parent refuses a constraint of the child that holds the name of the declared foreign key") -> TCFuture<void>
		{
			struct CLiveCase
			{
				ch8 const *m_pName;
				NStr::CStr m_AddSql;
			};

			CLiveCase const Cases[] =
				{
					{"CHECK", NStr::CStr("ALTER TABLE fk_child ADD CONSTRAINT fk_child_parent_fk CHECK (parent_id > 0)")}
					,
					{
						"Foreign key to another table"
						, NStr::CStr("ALTER TABLE fk_child ADD CONSTRAINT fk_child_parent_fk FOREIGN KEY (parent_id) REFERENCES fk_other_parent (id) ON DELETE CASCADE")
					}
				}
			;

			for (auto const &Case : Cases)
			{
				DMibTestPath(NStr::CStr(Case.m_pName));

				co_await fg_ResetPostgresBackendTestSchema(_Client);
				{
					CSqlDatabaseClient Version1Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
					co_await Version1Database.f_ExecuteRaw(NStr::CStr("DROP TABLE fk_parent CASCADE"));
					co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE fk_other_parent (id bigint PRIMARY KEY)"));
					co_await Version1Database.f_ExecuteRaw(fg_TempCopy(Case.m_AddSql));
				}

				CSqlDatabaseClient Version2Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_FkUnchangedUpgradeSchemaVersions));
				co_await Version2Database.f_Open();
				auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
				DMibAssert(bool(ApplyResult), ==, false);
				DMibExpect
					(
						ApplyResult.f_GetExceptionStr().f_Find
						(
							"PostgreSQL table 'fk_child' has constraint 'fk_child_parent_fk' that differs from the foreign key declared under the same name"
						)
						, >=
						, aint(0)
					)
				;

				auto Parents = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM pg_class WHERE relname = 'fk_parent'"));
				DMibExpect(Parents.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));
			}

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuilding and dropping a parent keeps only the foreign keys that the schema declares to the table that takes its name") -> TCFuture<void>
		{
			{
				DMibTestPath("Declared key");

				{
					CSqlDatabaseClient Version1Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
				}

				CSqlDatabaseClient Version2Database(fCreateBackend(&gc_FkParentRebuildThenDropSchemaVersions));
				co_await Version2Database.f_Open();
				co_await Version2Database.f_ApplySchema();

				co_await Version2Database.f_ExecuteRaw(NStr::CStr("INSERT INTO fk_parent (id, name) VALUES (1, 'parent')"));
				co_await Version2Database.f_ExecuteRaw(NStr::CStr("INSERT INTO fk_child (id, parent_id) VALUES (1, 1)"));
				auto OrphanResult = co_await Version2Database.f_ExecuteRaw(NStr::CStr("INSERT INTO fk_child (id, parent_id) VALUES (2, 2)")).f_Wrap();
				DMibExpect(bool(OrphanResult), ==, false);
			}

			co_await fg_ResetPostgresBackendTestSchema(_Client);
			{
				DMibTestPath("Key of an undeclared table");

				{
					CSqlDatabaseClient Version1Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
					co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE fk_raw_child (id bigint PRIMARY KEY, parent_id bigint REFERENCES fk_parent (id))"));
				}

				CSqlDatabaseClient Version2Database(fCreateBackend(&gc_FkParentRebuildThenDropSchemaVersions));
				co_await Version2Database.f_Open();
				auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
				DMibAssert(bool(ApplyResult), ==, false);
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("has foreign key 'fk_raw_child_parent_id_fkey'"), >=, aint(0));
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("which the migration rebuilds and then drops"), >=, aint(0));

				auto Versions = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM schema_migrations WHERE id = 'fk_0002'"));
				DMibExpect(Versions.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));
			}

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Dropping a referenced table is rejected") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseDropReferencedTable(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild of a table that a partitioned table references") -> TCFuture<void>
		{
			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();

				co_await Version1Database.template f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertFkParent>(NStr::CStr("parent"));
				co_await Version1Database.f_ExecuteRaw
					(
						NStr::CStr("CREATE TABLE fk_partitioned_child (id bigint NOT NULL, parent_id bigint NOT NULL REFERENCES fk_parent (id)) PARTITION BY RANGE (id)")
					)
				;
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE fk_partitioned_child_low PARTITION OF fk_partitioned_child FOR VALUES FROM (0) TO (100)"));
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE fk_partitioned_child_high PARTITION OF fk_partitioned_child FOR VALUES FROM (100) TO (200)"));
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("INSERT INTO fk_partitioned_child (id, parent_id) VALUES (1, 1), (150, 1)"));
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_FkParentRebuildSchemaVersions));
			co_await Version2Database.f_Open();
			co_await Version2Database.f_ApplySchema();

			auto Count = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM fk_partitioned_child"));
			DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));

			auto OrphanResult = co_await Version2Database.f_ExecuteRaw(NStr::CStr("INSERT INTO fk_partitioned_child (id, parent_id) VALUES (151, 999999)")).f_Wrap();
			DMibExpect(bool(OrphanResult), ==, false);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Forward foreign-key reference schema") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseForeignKeyOrderingSchema(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Self-referential foreign-key rebuild migration") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseSelfReferentialForeignKeyRebuildMigration(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild of a parent leaves a retargeted child foreign key to the additive pass") -> TCFuture<void>
		{
			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&gc_FkRetargetV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();

				co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO fk_retarget_a (id) VALUES (1), (2)"));
				co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO fk_retarget_b (id) VALUES (2)"));
				co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO fk_retarget_child (id, parent_id) VALUES (1, 2)"));
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&gc_FkRetargetSchemaVersions));
			co_await Version2Database.f_Open();
			co_await Version2Database.f_ApplySchema();

			CSqlRawResult Parent = co_await Version2Database.f_QueryRaw
				(
					CStr("SELECT confrelid::regclass::text FROM pg_constraint WHERE conname = 'fk_retarget_child_parent_fk' AND conrelid = 'fk_retarget_child'::regclass")
				)
			;
			DMibAssert(Parent.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Parent.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("fk_retarget_b"));

			auto OrphanResult = co_await Version2Database.f_ExecuteRaw(CStr("INSERT INTO fk_retarget_child (id, parent_id) VALUES (2, 1)")).f_Wrap();
			DMibExpect(bool(OrphanResult), ==, false);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Foreign key of a dropped child is not replayed on a table renamed to its name") -> TCFuture<void>
		{
			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&gc_DroppedChildV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();

				co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO dropped_child_parent (id) VALUES (1)"));
				co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO dropped_child (id, parent_id) VALUES (1, 1)"));
				co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO dropped_child_replacement (id, parent_id) VALUES (1, 99)"));
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&gc_DroppedChildSchemaVersions));
			co_await Version2Database.f_Open();
			co_await Version2Database.f_ApplySchema();

			CSqlRawResult ForeignKeys = co_await Version2Database.f_QueryRaw
				(
					CStr("SELECT count(*) AS value FROM pg_constraint WHERE contype = 'f' AND conrelid = 'dropped_child'::regclass")
				)
			;
			DMibAssert(ForeignKeys.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(ForeignKeys.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Foreign key of an undeclared child follows its rebuilt parent's rename") -> TCFuture<void>
		{
			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&gc_PromotedParentV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();

				co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO promoted_parent (id) VALUES (1)"));
				co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO promoted_parent_staged (id) VALUES (1)"));
				co_await Version1Database.f_ExecuteRaw
					(
						CStr
						(
							"CREATE TABLE promoted_parent_child "
							"(id bigint PRIMARY KEY, parent_id bigint NOT NULL CONSTRAINT promoted_parent_child_fk REFERENCES promoted_parent (id))"
						)
					)
				;
				co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO promoted_parent_child (id, parent_id) VALUES (1, 1)"));
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&gc_PromotedParentSchemaVersions));
			co_await Version2Database.f_Open();
			co_await Version2Database.f_ApplySchema();

			CSqlRawResult Parent = co_await Version2Database.f_QueryRaw
				(
					CStr("SELECT confrelid::regclass::text FROM pg_constraint WHERE conname = 'promoted_parent_child_fk' AND conrelid = 'promoted_parent_child'::regclass")
				)
			;
			DMibAssert(Parent.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Parent.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("promoted_parent_archive"));

			co_return {};
		};

		co_return {};
	}

	TCFuture<void> fg_TestPostgresIntegrationIndexesAndConstraints(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings)
	{
		auto CaptureScope = co_await g_CaptureExceptions;
		auto fCreateBackend = fg_PostgresBackendFactory(_Settings);

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Renamed table keeps a unique index that a child foreign key uses") -> TCFuture<void>
		{
			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_RenamedIndexV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
				co_await Version1Database.template f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertRenamedIndexParentV1>(CStr("parent"));
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_RenamedIndexSchemaVersions));
			co_await Version2Database.f_Open();
			co_await Version2Database.f_ApplySchema();

			auto MissingParentResult = co_await Version2Database.template f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertRenamedIndexChildV2>(CStr("missing-parent")).f_Wrap();
			DMibExpect(bool(MissingParentResult), ==, false);

			co_await Version2Database.template f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertRenamedIndexChildV2>(CStr("parent"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Table renamed onto a dropped table moves its index to a rebuilt table") -> TCFuture<void>
		{
			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_ReplacedTableV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
				co_await Version1Database.template f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertReplacedTableNewV1>(CStr("code"));
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_ReplacedTableSchemaVersions));
			co_await Version2Database.f_Open();
			co_await Version2Database.f_ApplySchema();

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Index name used by a constraint index is rejected") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_IndexCollisionSchemaVersions));
			co_await Database.f_Open();

			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Index definition change") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseIndexDefinitionChange(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Removed indexes") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseRemovedIndexes(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Untracked unique index") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseUntrackedUniqueIndex(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild refuses a table with a rewrite rule") -> TCFuture<void>
		{
			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&gc_FkRetargetV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();

				co_await Version1Database.f_ExecuteRaw(CStr("CREATE RULE fk_retarget_a_audit AS ON INSERT TO fk_retarget_a DO ALSO INSERT INTO fk_retarget_b (id) VALUES (NEW.id)"));
				co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO fk_retarget_a (id) VALUES (1)"));
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&gc_FkRetargetSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("rewrite rules") >= aint(0), ==, true);

			co_await Version2Database.f_ExecuteRaw(CStr("INSERT INTO fk_retarget_a (id) VALUES (2)"));
			CSqlRawResult Audited = co_await Version2Database.f_QueryRaw(CStr("SELECT count(*) AS value FROM fk_retarget_b"));
			DMibAssert(Audited.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Audited.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Renamed primary key, unique, foreign key and CHECK constraints are renamed instead of added") -> TCFuture<void>
		{
			CStr V1VersionID = "renamed_primary_key_0001";
			auto Plan = co_await fg_PostgresPlanSchemaMigration(gc_RenamedPrimaryKeySchemaVersions, &V1VersionID);
			bool bRenames = false;
			bool bRenamesUnique = false;
			bool bRenamesForeignKey = false;
			bool bRenamesCheck = false;
			bool bAdds = false;
			for (auto const &Statement : Plan.m_Statements)
			{
				bAdds = bAdds || Statement.f_Find("ADD CONSTRAINT") >= 0;
				bRenames = bRenames || Statement.f_Find("RENAME CONSTRAINT \"renamed_primary_key_v1\" TO \"renamed_primary_key_v2\"") >= 0;
				bRenamesUnique = bRenamesUnique || Statement.f_Find("RENAME CONSTRAINT \"renamed_unique_v1\" TO \"renamed_unique_v2\"") >= 0;
				bRenamesForeignKey = bRenamesForeignKey || Statement.f_Find("RENAME CONSTRAINT \"renamed_foreign_key_v1\" TO \"renamed_foreign_key_v2\"") >= 0;
				bRenamesCheck = bRenamesCheck || Statement.f_Find("RENAME CONSTRAINT \"renamed_check_v1\" TO \"renamed_check_v2\"") >= 0;
			}
			DMibExpect(bRenames, ==, true);
			DMibExpect(bRenamesUnique, ==, true);
			DMibExpect(bRenamesForeignKey, ==, true);
			DMibExpect(bRenamesCheck, ==, true);
			DMibExpect(bAdds, ==, false);

			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&gc_RenamedPrimaryKeyV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
				co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO renamed_primary_key_test (id, parent_id) VALUES (1, 1)"));
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&gc_RenamedPrimaryKeySchemaVersions));
			co_await Version2Database.f_Open();
			co_await Version2Database.f_ApplySchema();

			CSqlRawResult PrimaryKey = co_await Version2Database.f_QueryRaw
				(
					CStr("SELECT conname::text FROM pg_constraint WHERE contype = 'p' AND conrelid = 'renamed_primary_key_test'::regclass")
				)
			;
			DMibAssert(PrimaryKey.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(PrimaryKey.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("renamed_primary_key_v2"));

			CSqlRawResult Unique = co_await Version2Database.f_QueryRaw
				(
					CStr("SELECT conname::text FROM pg_constraint WHERE contype = 'u' AND conrelid = 'renamed_primary_key_test'::regclass")
				)
			;
			DMibAssert(Unique.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Unique.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("renamed_unique_v2"));

			CSqlRawResult ForeignKey = co_await Version2Database.f_QueryRaw
				(
					CStr("SELECT conname::text FROM pg_constraint WHERE contype = 'f' AND conrelid = 'renamed_primary_key_test'::regclass")
				)
			;
			DMibAssert(ForeignKey.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(ForeignKey.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("renamed_foreign_key_v2"));

			CSqlRawResult Check = co_await Version2Database.f_QueryRaw
				(
					CStr("SELECT conname::text FROM pg_constraint WHERE contype = 'c' AND conrelid = 'renamed_primary_key_test'::regclass")
				)
			;
			DMibAssert(Check.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Check.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("renamed_check_v2"));

			auto DuplicateResult = co_await Version2Database.f_ExecuteRaw(CStr("INSERT INTO renamed_primary_key_test (id, parent_id) VALUES (1, 2)")).f_Wrap();
			DMibExpect(bool(DuplicateResult), ==, false);

			auto DuplicateUniqueResult = co_await Version2Database.f_ExecuteRaw(CStr("INSERT INTO renamed_primary_key_test (id, parent_id) VALUES (2, 1)")).f_Wrap();
			DMibExpect(bool(DuplicateUniqueResult), ==, false);

			auto OrphanResult = co_await Version2Database.f_ExecuteRaw(CStr("INSERT INTO renamed_primary_key_test (id, parent_id) VALUES (3, 99)")).f_Wrap();
			DMibExpect(bool(OrphanResult), ==, false);

			auto CheckResult = co_await Version2Database.f_ExecuteRaw(CStr("INSERT INTO renamed_primary_key_test (id, parent_id) VALUES (4, 0)")).f_Wrap();
			DMibExpect(bool(CheckResult), ==, false);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Constraint rename refuses a new name that another constraint holds") -> TCFuture<void>
		{
			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&gc_RenameCollisionV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&gc_RenameCollisionSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect
				(
					ApplyResult.f_GetExceptionStr().f_Find
					(
						"PostgreSQL table 'rename_collision' already has constraint 'rename_collision_code_key'. The schema expects this name for constraint 'rename_collision_parent_key'"
					)
					, >=
					, aint(0)
				)
			;

			auto Versions = co_await Version2Database.f_QueryRaw(CStr("SELECT count(*) AS value FROM schema_migrations WHERE id = 'rename_collision_0002'"));
			DMibExpect(Versions.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("A declared unique index replaces an untracked one with INCLUDE columns on the same key") -> TCFuture<void>
		{
			using namespace NMib::NSQL::NTest::NDatabaseBackend;

			struct CCase
			{
				ch8 const *m_pName;
				ICSqlSchemaVersions const *m_pSchemaVersions;
			};

			static constexpr CCase c_Cases[] =
				{
					{"Additive pass", &gc_UntrackedUniqueV2SchemaVersions<ESqlIndexFlag::mc_Unique>}
					, {"Rebuild", &gc_UntrackedUniqueRebuildV2SchemaVersions<ESqlIndexFlag::mc_Unique>}
				}
			;

			for (auto const &Case : c_Cases)
			{
				DMibTestPath(CStr(Case.m_pName));

				co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS untracked_unique"));
				co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS schema_migrations"));

				{
					CSqlDatabaseClient Version1Database(fCreateBackend(&gc_UntrackedUniqueV1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
					co_await Version1Database.template f_Insert<gc_InsertUntrackedUnique>(CStr("code"));
				}

				co_await _Client(&CPostgresClientActor::f_Execute, CStr("CREATE UNIQUE INDEX idx_untracked_unique_code ON untracked_unique (code) INCLUDE (id)"));

				CSqlDatabaseClient Database(fCreateBackend(Case.m_pSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr(), ==, CStr());
				DMibExpect(bool(ApplyResult), ==, true);

				auto DuplicateResult = co_await Database.template f_Insert<gc_InsertUntrackedUnique>(CStr("code")).f_Wrap();
				DMibExpect(bool(DuplicateResult), ==, false);
			}

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS untracked_unique"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("A declared index replaces a live index of its name with other sort options or another access method") -> TCFuture<void>
		{
			using namespace NMib::NSQL::NTest::NDatabaseBackend;

			struct CCase
			{
				ch8 const *m_pName;
				ICSqlSchemaVersions const *m_pSchemaVersions;
				ch8 const *m_pCreateIndexSql;
				ch8 const *m_pDeclaredDefinition;
			};

			static constexpr CCase c_Cases[] =
				{
					{
						"Descending"
						, &gc_UntrackedUniqueV2SchemaVersions<ESqlIndexFlag::mc_None>
						, "CREATE INDEX idx_untracked_unique_code ON untracked_unique (code DESC)"
						, "CREATE INDEX idx_untracked_unique_code ON public.untracked_unique USING btree (code)"
					}
					,
					{
						"NULLS FIRST"
						, &gc_UntrackedUniqueV2SchemaVersions<ESqlIndexFlag::mc_None>
						, "CREATE INDEX idx_untracked_unique_code ON untracked_unique (code NULLS FIRST)"
						, "CREATE INDEX idx_untracked_unique_code ON public.untracked_unique USING btree (code)"
					}
					,
					{
						"Hash"
						, &gc_UntrackedUniqueV2SchemaVersions<ESqlIndexFlag::mc_None>
						, "CREATE INDEX idx_untracked_unique_code ON untracked_unique USING hash (code)"
						, "CREATE INDEX idx_untracked_unique_code ON public.untracked_unique USING btree (code)"
					}
					,
					{
						"Unique descending"
						, &gc_UntrackedUniqueV2SchemaVersions<ESqlIndexFlag::mc_Unique>
						, "CREATE UNIQUE INDEX idx_untracked_unique_code ON untracked_unique (code DESC)"
						, "CREATE UNIQUE INDEX idx_untracked_unique_code ON public.untracked_unique USING btree (code)"
					}
				}
			;

			for (auto const &Case : c_Cases)
			{
				DMibTestPath(CStr(Case.m_pName));

				co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS untracked_unique"));
				co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS schema_migrations"));

				{
					CSqlDatabaseClient Version1Database(fCreateBackend(&gc_UntrackedUniqueV1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
				}

				co_await _Client(&CPostgresClientActor::f_Execute, CStr(Case.m_pCreateIndexSql));

				CSqlDatabaseClient Database(fCreateBackend(Case.m_pSchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				auto Definition = co_await Database.f_QueryRaw
					(
						CStr("SELECT replace(pg_get_indexdef('idx_untracked_unique_code'::regclass), quote_ident(current_schema()) || '.', 'public.') AS value")
					)
				;
				DMibExpect(Definition.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr(Case.m_pDeclaredDefinition));
			}

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS untracked_unique"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Index migration") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseIndexMigration(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Index migration in a schema whose name needs quoting") -> TCFuture<void>
		{
			// New sessions inherit the role's search_path. The reset client must still resolve tables in public.
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("CREATE SCHEMA \"Mib Mixed.Case\""));
			auto CleanupSchema = co_await fg_AsyncDestroy
				(
					[&]() -> TCFuture<void>
					{
						TCActor<CPostgresClientActor> ResetClient = _Client;
						co_await ResetClient(&CPostgresClientActor::f_Execute, NStr::CStr("ALTER ROLE CURRENT_USER RESET search_path"));
						co_await ResetClient(&CPostgresClientActor::f_Execute, NStr::CStr("DROP SCHEMA IF EXISTS \"Mib Mixed.Case\" CASCADE"));
						co_return {};
					}
				)
			;
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("ALTER ROLE CURRENT_USER SET search_path TO \"Mib Mixed.Case\""));

			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseIndexMigration(fCreateBackend);

			auto Indexes = co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, NStr::CStr("SELECT tablename::text FROM pg_indexes WHERE schemaname = 'Mib Mixed.Case' AND indexname = 'idx_indexed_people_email'")
				)
			;
			DMibExpect(Indexes.m_Rows.f_GetLen(), ==, umint(1));

			co_return {};
		};

		co_return {};
	}
}
