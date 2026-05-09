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
	// Version 2 declares a foreign key under the live key's name but references a different table.
	constexpr auto gc_FkRetargetChildV0Table = fg_SqlTable<CFkRetargetChildRow>
		(
			gc_Str<"fk_retarget_child">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"parent_id">, &CFkRetargetChildRow::m_ParentID))
		)
	;
	constexpr auto gc_FkRetargetV0SchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"fk_retarget_0001">
			, fg_SqlDatabase(gc_Str<"fk_retarget_database">, gc_FkRetargetATable, gc_FkRetargetBTable, gc_FkRetargetChildV0Table)
		)
	;
	constexpr auto gc_FkRetargetV0SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_FkRetargetV0SchemaVersion));
	constexpr auto gc_FkRetargetUndeclaredSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_FkRetargetV0SchemaVersion)
			, fg_SqlSchemaMigration(gc_FkRetargetV2SchemaVersion, fg_SqlRebuildTable(gc_Str<"fk_retarget_a">))
		)
	;

	// The backfill moves parent 1 to key 2 and reuses key 1 for parent 3. The rebuild detaches the foreign key, so ON UPDATE CASCADE
	// cannot update the child. The test expects refusal unless the migration updates parent_id to keep the child with its original parent.
	struct CKeyBackfillParentRow
	{
		int64 m_ID = 0;
		CStr m_Name;
	};

	struct CKeyBackfillChildRow
	{
		int64 m_ID = 0;
		int64 m_ParentID = 0;
	};

	constexpr auto gc_KeyBackfillParentTable = fg_SqlTable<CKeyBackfillParentRow>
		(
			gc_Str<"key_backfill_parent">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CKeyBackfillParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"name">, &CKeyBackfillParentRow::m_Name))
		)
	;
	constexpr auto gc_KeyBackfillChildTable = fg_SqlTable<CKeyBackfillChildRow>
		(
			gc_Str<"key_backfill_child">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CKeyBackfillChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"parent_id">, &CKeyBackfillChildRow::m_ParentID))
			, fg_SqlIndexes()
			, fg_SqlConstraints
			(
				fg_SqlForeignKey<&CKeyBackfillChildRow::m_ParentID>
				(
					gc_Str<"key_backfill_child_parent_fk">
					, fg_SqlReferences<&CKeyBackfillParentRow::m_ID>(gc_KeyBackfillParentTable)
					, ESqlForeignKeyAction::mc_Default
					, ESqlForeignKeyAction::mc_Cascade
				)
			)
		)
	;
	constexpr auto gc_KeyBackfillV1SchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"key_backfill_0001">
			, fg_SqlDatabase(gc_Str<"key_backfill_database">, gc_KeyBackfillParentTable, gc_KeyBackfillChildTable)
		)
	;
	constexpr auto gc_KeyBackfillV2SchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"key_backfill_0002">
			, fg_SqlDatabase(gc_Str<"key_backfill_database">, gc_KeyBackfillParentTable, gc_KeyBackfillChildTable)
		)
	;
	constexpr auto gc_KeyBackfillV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_KeyBackfillV1SchemaVersion));
	constexpr auto gc_KeyBackfillParentRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_KeyBackfillV1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_KeyBackfillV2SchemaVersion
				, fg_SqlRebuildTable(gc_Str<"key_backfill_parent">)
				, fg_SqlUpdateColumnSql(gc_Str<"key_backfill_parent">, gc_Str<"id">, gc_Str<"CASE id WHEN 1 THEN 2 WHEN 3 THEN 1 ELSE id END">)
			)
		)
	;
	constexpr auto gc_KeyBackfillParentRebuildWithChildrenSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_KeyBackfillV1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_KeyBackfillV2SchemaVersion
				, fg_SqlRebuildTable(gc_Str<"key_backfill_parent">)
				, fg_SqlUpdateColumnSql(gc_Str<"key_backfill_parent">, gc_Str<"id">, gc_Str<"CASE id WHEN 1 THEN 2 WHEN 3 THEN 1 ELSE id END">)
				, fg_SqlUpdateColumnSql(gc_Str<"key_backfill_child">, gc_Str<"parent_id">, gc_Str<"CASE parent_id WHEN 1 THEN 2 WHEN 3 THEN 1 ELSE parent_id END">)
			)
		)
	;
	constexpr auto gc_KeyBackfillBothRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_KeyBackfillV1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_KeyBackfillV2SchemaVersion
				, fg_SqlRebuildTable(gc_Str<"key_backfill_parent">)
				, fg_SqlRebuildTable(gc_Str<"key_backfill_child">)
				, fg_SqlUpdateColumnSql(gc_Str<"key_backfill_parent">, gc_Str<"id">, gc_Str<"CASE id WHEN 1 THEN 2 WHEN 3 THEN 1 ELSE id END">)
			)
		)
	;
	constexpr auto gc_KeyBackfillChildRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_KeyBackfillV1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_KeyBackfillV2SchemaVersion
				, fg_SqlRebuildTable(gc_Str<"key_backfill_child">)
				, fg_SqlUpdateColumnSql(gc_Str<"key_backfill_parent">, gc_Str<"id">, gc_Str<"CASE id WHEN 1 THEN 2 WHEN 3 THEN 1 ELSE id END">)
			)
		)
	;

	// The backfill would move parent 1 to code 2 and reuse code 1 for parent 3 by updating base. The child foreign key references the generated
	// code, so this tests an indirect change to the referenced key.
	struct CGeneratedKeyBackfillParentRow
	{
		int64 m_ID = 0;
		CStr m_Name;
		int64 m_Base = 0;
		NStorage::TCOptional<int64> m_Code;
	};

	constexpr auto gc_GeneratedKeyBackfillParentTable = fg_SqlTable<CGeneratedKeyBackfillParentRow>
		(
			gc_Str<"generated_key_backfill_parent">
			, fg_SqlColumns
			(
				fg_SqlColumn(gc_Str<"id">, &CGeneratedKeyBackfillParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(gc_Str<"name">, &CGeneratedKeyBackfillParentRow::m_Name)
				, fg_SqlColumn(gc_Str<"base">, &CGeneratedKeyBackfillParentRow::m_Base)
				, fg_SqlColumn
				(
					gc_Str<"code">
					, &CGeneratedKeyBackfillParentRow::m_Code
					, fg_SqlColumnOptions(ESqlColumnFlag::mc_None, gc_Str<"">, {{.m_pBackendID = &gc_Str<"postgres">.m_Str, .m_pGeneratedSql = &gc_Str<"base">.m_Str}})
				)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlUnique(gc_Str<"generated_key_backfill_parent_code_key">, gc_Str<"code">))
		)
	;
	constexpr auto gc_GeneratedKeyBackfillChildTable = fg_SqlTable<CKeyBackfillChildRow>
		(
			gc_Str<"generated_key_backfill_child">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CKeyBackfillChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"parent_id">, &CKeyBackfillChildRow::m_ParentID))
			, fg_SqlIndexes()
			, fg_SqlConstraints
			(
				fg_SqlForeignKey<&CKeyBackfillChildRow::m_ParentID>
				(
					gc_Str<"generated_key_backfill_child_parent_fk">
					, fg_SqlReferences(gc_Str<"generated_key_backfill_parent">, gc_Str<"code">)
					, ESqlForeignKeyAction::mc_Default
					, ESqlForeignKeyAction::mc_Cascade
				)
			)
		)
	;
	constexpr auto gc_GeneratedKeyBackfillV1SchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"generated_key_backfill_0001">
			, fg_SqlDatabase(gc_Str<"generated_key_backfill_database">, gc_GeneratedKeyBackfillParentTable, gc_GeneratedKeyBackfillChildTable)
		)
	;
	constexpr auto gc_GeneratedKeyBackfillV2SchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"generated_key_backfill_0002">
			, fg_SqlDatabase(gc_Str<"generated_key_backfill_database">, gc_GeneratedKeyBackfillParentTable, gc_GeneratedKeyBackfillChildTable)
		)
	;
	constexpr auto gc_GeneratedKeyBackfillV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_GeneratedKeyBackfillV1SchemaVersion));
	constexpr auto gc_GeneratedKeyBackfillParentRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_GeneratedKeyBackfillV1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_GeneratedKeyBackfillV2SchemaVersion
				, fg_SqlRebuildTable(gc_Str<"generated_key_backfill_parent">)
				, fg_SqlUpdateColumnSql(gc_Str<"generated_key_backfill_parent">, gc_Str<"base">, gc_Str<"CASE base WHEN 1 THEN 2 WHEN 3 THEN 1 ELSE base END">)
			)
		)
	;

	// The retained table needs an index name that the other table's unique constraint still holds before the rebuild.
	struct CEarlyRenameRow
	{
		int64 m_ID = 0;
		CStr m_Code;
	};

	constexpr auto gc_EarlyRenameCustomersV1Table = fg_SqlTable<CEarlyRenameRow>
		(
			gc_Str<"early_rename_customers">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CEarlyRenameRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"code">, &CEarlyRenameRow::m_Code))
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlUnique(gc_Str<"early_rename_code_key">, gc_Str<"code">))
		)
	;
	constexpr auto gc_EarlyRenameCustomersV2Table = fg_SqlTable<CEarlyRenameRow>
		(
			gc_Str<"early_rename_customers">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CEarlyRenameRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"code">, &CEarlyRenameRow::m_Code))
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlUnique(gc_Str<"early_rename_customers_code_key">, gc_Str<"code">))
		)
	;
	constexpr auto gc_EarlyRenameOrdersV1Table = fg_SqlTable<CEarlyRenameRow>
		(
			gc_Str<"early_rename_orders">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CEarlyRenameRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"code">, &CEarlyRenameRow::m_Code))
		)
	;
	constexpr auto gc_EarlyRenameOrdersV2Table = fg_SqlTable<CEarlyRenameRow>
		(
			gc_Str<"early_rename_orders">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CEarlyRenameRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"code">, &CEarlyRenameRow::m_Code))
			, fg_SqlIndexes(fg_SqlIndex(gc_Str<"early_rename_code_key">, gc_Str<"code">))
		)
	;
	constexpr auto gc_EarlyRenameV1SchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"early_rename_0001">
			, fg_SqlDatabase(gc_Str<"early_rename_database">, gc_EarlyRenameCustomersV1Table, gc_EarlyRenameOrdersV1Table)
		)
	;
	constexpr auto gc_EarlyRenameV2SchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"early_rename_0002">
			, fg_SqlDatabase(gc_Str<"early_rename_database">, gc_EarlyRenameCustomersV2Table, gc_EarlyRenameOrdersV2Table)
		)
	;
	constexpr auto gc_EarlyRenameV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_EarlyRenameV1SchemaVersion));
	constexpr auto gc_EarlyRenameRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_EarlyRenameV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_EarlyRenameV2SchemaVersion, fg_SqlRebuildTable(gc_Str<"early_rename_customers">))
		)
	;

	// Version 2 first declares untracked_rebuild and schedules its rebuild. The live table has an undeclared CHECK, so the adoption check
	// must refuse the rebuild.
	constexpr auto gc_UntrackedRebuildAdoptV1SchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"untracked_rebuild_adopt_0001">
			, fg_SqlDatabase(gc_Str<"untracked_rebuild_adopt_database">, gc_UntrackedRebuildMarkerTable)
		)
	;
	constexpr auto gc_UntrackedRebuildAdoptV2SchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"untracked_rebuild_adopt_0002">
			, fg_SqlDatabase(gc_Str<"untracked_rebuild_adopt_database">, gc_UntrackedRebuildMarkerTable, gc_UntrackedRebuildTable)
		)
	;
	constexpr auto gc_UntrackedRebuildAdoptV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_UntrackedRebuildAdoptV1SchemaVersion));
	constexpr auto gc_UntrackedRebuildAdoptSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_UntrackedRebuildAdoptV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_UntrackedRebuildAdoptV2SchemaVersion, fg_SqlRebuildTable(gc_Str<"untracked_rebuild">))
		)
	;

	constexpr auto gc_FkBothRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration(NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion2SchemaVersion, fg_SqlRebuildTable(gc_Str<"fk_parent">), fg_SqlRebuildTable(gc_Str<"fk_child">))
		)
	;

	// The migration rebuilds both tables before renaming the child. Look up the child's declared key under the final name.
	constexpr auto gc_FkBothRebuildThenMoveChildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				NMib::NSQL::NTest::NDatabaseBackend::gc_FkChildMovedSchemaVersion
				, fg_SqlRebuildTable(gc_Str<"fk_parent">)
				, fg_SqlRebuildTable(gc_Str<"fk_child">)
				, fg_SqlRenameTable(gc_Str<"fk_child">, gc_Str<"fk_child_moved">)
			)
		)
	;

	// The parent rebuild widens the key and detaches the child foreign key. Rebuilding the child allows version 2 to omit that key.
	// The variant that rebuilds only the parent is refused.
	struct CFkWidenParentV1Row
	{
		int32 m_ID = 0;
	};

	struct CFkWidenParentV2Row
	{
		int64 m_ID = 0;
	};

	struct CFkWidenChildRow
	{
		int64 m_ID = 0;
		int32 m_ParentID = 0;
	};

	constexpr auto gc_FkWidenParentV1Table = fg_SqlTable<CFkWidenParentV1Row>
		(
			gc_Str<"fk_widen_parent">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkWidenParentV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;
	constexpr auto gc_FkWidenParentV2Table = fg_SqlTable<CFkWidenParentV2Row>
		(
			gc_Str<"fk_widen_parent">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkWidenParentV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;
	constexpr auto gc_FkWidenChildV1Table = fg_SqlTable<CFkWidenChildRow>
		(
			gc_Str<"fk_widen_child">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkWidenChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"parent_id">, &CFkWidenChildRow::m_ParentID))
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlForeignKey<&CFkWidenChildRow::m_ParentID>(gc_Str<"fk_widen_child_parent_fk">, fg_SqlReferences<&CFkWidenParentV1Row::m_ID>(gc_FkWidenParentV1Table)))
		)
	;
	constexpr auto gc_FkWidenChildV2Table = fg_SqlTable<CFkWidenChildRow>
		(
			gc_Str<"fk_widen_child">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkWidenChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"parent_id">, &CFkWidenChildRow::m_ParentID))
		)
	;
	constexpr auto gc_FkWidenV1SchemaVersion = fg_SqlSchemaVersion(gc_Str<"fk_widen_0001">, fg_SqlDatabase(gc_Str<"fk_widen_database">, gc_FkWidenParentV1Table, gc_FkWidenChildV1Table));
	constexpr auto gc_FkWidenV2SchemaVersion = fg_SqlSchemaVersion(gc_Str<"fk_widen_0002">, fg_SqlDatabase(gc_Str<"fk_widen_database">, gc_FkWidenParentV2Table, gc_FkWidenChildV2Table));
	constexpr auto gc_FkWidenV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_FkWidenV1SchemaVersion));
	constexpr auto gc_FkWidenSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_FkWidenV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_FkWidenV2SchemaVersion, fg_SqlRebuildTable(gc_Str<"fk_widen_parent">), fg_SqlRebuildTable(gc_Str<"fk_widen_child">))
		)
	;
	constexpr auto gc_FkWidenParentOnlySchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_FkWidenV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_FkWidenV2SchemaVersion, fg_SqlRebuildTable(gc_Str<"fk_widen_parent">))
		)
	;

	constexpr auto gc_FkChildRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration(NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion2SchemaVersion, fg_SqlRebuildTable(gc_Str<"fk_child">))
		)
	;

	// The parent rebuild detaches the foreign key before the migration renames the child column. The child rebuild uses a declaration that
	// omits the key, so restoring the saved key afterward would reintroduce a removed constraint.
	constexpr auto gc_FkChildRenameThenRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				NMib::NSQL::NTest::NDatabaseBackend::gc_FkChildRenamedSchemaVersion
				, fg_SqlRebuildTable(gc_Str<"fk_parent">)
				, fg_SqlRenameColumn(gc_Str<"fk_child">, gc_Str<"parent_id">, gc_Str<"owner_id">)
				, fg_SqlRebuildTable(gc_Str<"fk_child">)
			)
		)
	;

	// Version 2 first declares the child and rebuilds the parent before the child. The child rebuild must reject fk_child_parent_raw,
	// which the parent rebuild detaches and version 2 does not declare.
	constexpr auto gc_FkParentOnlyV1SchemaVersion = fg_SqlSchemaVersion(gc_Str<"fk_0001">, fg_SqlDatabase(gc_Str<"fk_database">, NMib::NSQL::NTest::NDatabaseBackend::gc_FkParentTable));
	constexpr auto gc_FkParentOnlyV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_FkParentOnlyV1SchemaVersion));
	constexpr auto gc_FkAdoptChildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_FkParentOnlyV1SchemaVersion)
			, fg_SqlSchemaMigration(NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion2SchemaVersion, fg_SqlRebuildTable(gc_Str<"fk_parent">), fg_SqlRebuildTable(gc_Str<"fk_child">))
		)
	;

	// Version 2 first declares the child and has no explicit migration operations. The adoption check must reject the existing foreign key
	// because it is NOT VALID.
	constexpr auto gc_FkAdoptChildAdditiveSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_FkParentOnlyV1SchemaVersion)
			, fg_SqlSchemaMigration(NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion2SchemaVersion)
		)
	;

	constexpr auto gc_NotNullRenameOldTable = fg_SqlTable<NMib::NSQL::NTest::NDatabaseBackend::CFkParentRow>
		(
			gc_Str<"not_null_rename_old">
			, fg_SqlColumns
			(
				fg_SqlColumn(gc_Str<"id">, &NMib::NSQL::NTest::NDatabaseBackend::CFkParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(gc_Str<"name">, &NMib::NSQL::NTest::NDatabaseBackend::CFkParentRow::m_Name)
			)
		)
	;
	constexpr auto gc_NotNullRenameTable = fg_SqlTable<NMib::NSQL::NTest::NDatabaseBackend::CFkParentRow>
		(
			gc_Str<"not_null_rename">
			, fg_SqlColumns
			(
				fg_SqlColumn(gc_Str<"id">, &NMib::NSQL::NTest::NDatabaseBackend::CFkParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(gc_Str<"name">, &NMib::NSQL::NTest::NDatabaseBackend::CFkParentRow::m_Name)
			)
		)
	;
	constexpr auto gc_NotNullRenameV1SchemaVersion = fg_SqlSchemaVersion(gc_Str<"not_null_rename_0001">, fg_SqlDatabase(gc_Str<"not_null_rename_database">, gc_NotNullRenameOldTable));
	constexpr auto gc_NotNullRenameV2SchemaVersion = fg_SqlSchemaVersion(gc_Str<"not_null_rename_0002">, fg_SqlDatabase(gc_Str<"not_null_rename_database">, gc_NotNullRenameTable));
	constexpr auto gc_NotNullRenameV3SchemaVersion = fg_SqlSchemaVersion(gc_Str<"not_null_rename_0003">, fg_SqlDatabase(gc_Str<"not_null_rename_database">, gc_NotNullRenameTable));
	constexpr auto gc_NotNullRenameV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_NotNullRenameV1SchemaVersion));

	// The table rename in version 2 leaves the original NOT NULL constraint names in place for the version 3 rebuild.
	constexpr auto gc_NotNullRenameSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_NotNullRenameV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_NotNullRenameV2SchemaVersion, fg_SqlRenameTable(gc_Str<"not_null_rename_old">, gc_Str<"not_null_rename">))
			, fg_SqlSchemaMigration(gc_NotNullRenameV3SchemaVersion, fg_SqlRebuildTable(gc_Str<"not_null_rename">))
		)
	;

	// A CHECK created outside the schema already occupies the name that version 2 needs.
	constexpr auto gc_UntrackedCheckV1Table = fg_SqlTable<CFkRetargetChildRow>
		(
			gc_Str<"untracked_check">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"parent_id">, &CFkRetargetChildRow::m_ParentID))
		)
	;
	constexpr auto gc_UntrackedCheckV2Table = fg_SqlTable<CFkRetargetChildRow>
		(
			gc_Str<"untracked_check">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"parent_id">, &CFkRetargetChildRow::m_ParentID))
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlCheck(gc_Str<"untracked_check_parent">, gc_Str<"parent_id >= 0">))
		)
	;
	constexpr auto gc_UntrackedCheckV1SchemaVersion = fg_SqlSchemaVersion(gc_Str<"untracked_check_0001">, fg_SqlDatabase(gc_Str<"untracked_check_database">, gc_UntrackedCheckV1Table));
	constexpr auto gc_UntrackedCheckV2SchemaVersion = fg_SqlSchemaVersion(gc_Str<"untracked_check_0002">, fg_SqlDatabase(gc_Str<"untracked_check_database">, gc_UntrackedCheckV2Table));
	constexpr auto gc_UntrackedCheckV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_UntrackedCheckV1SchemaVersion));
	constexpr auto gc_UntrackedCheckSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_UntrackedCheckV1SchemaVersion), fg_SqlSchemaMigration(gc_UntrackedCheckV2SchemaVersion));

	struct CUntrackedObjectsCase
	{
		ch8 const *m_pName;
		ICSqlSchemaVersions const *m_pVersion1; // Apply this schema before the setup SQL when the pointer is non-null.
		ICSqlSchemaVersions const *m_pSchemaVersions;
		ch8 const *m_rSetupSql[6];
		ch8 const *m_pCheckSql;
		ch8 const *m_pExpectedValue;
		ch8 const *m_pExpectedError;            // A null pointer means schema application should succeed.
		int32 m_MinimumServerVersion = 0;       // Use zero to run the case on all server versions.
	};

	constexpr ch8 const *gc_pCreateBigint = "CREATE TABLE adopt_existing (id bigint PRIMARY KEY, value text NOT NULL)";
	constexpr ch8 const *gc_pCreateInteger = "CREATE TABLE adopt_existing (id integer PRIMARY KEY, value text NOT NULL)";
	constexpr ch8 const *gc_pCreateSerial = "CREATE TABLE adopt_existing (id bigserial PRIMARY KEY, value text NOT NULL)";
	constexpr ch8 const *gc_pInsertSeed = "INSERT INTO adopt_existing (id, value) VALUES (1, 'seed')";
	// Insert parent 1 first so the fixture can move it to key 2 before reusing key 1.
	constexpr ch8 const *gc_pInsertKeyBackfillParents = "INSERT INTO key_backfill_parent (id, name) VALUES (1, 'a'), (3, 'b')";
	constexpr ch8 const *gc_pInsertKeyBackfillChild = "INSERT INTO key_backfill_child (id, parent_id) VALUES (1, 1)";
	constexpr ch8 const *gc_pKeyBackfillChildParentSql
		= "SELECT Parent_.name::text AS value FROM key_backfill_child AS Child_ JOIN key_backfill_parent AS Parent_ ON Parent_.id = Child_.parent_id"
	;
	constexpr ch8 const *gc_pInsertGeneratedKeyBackfillParents = "INSERT INTO generated_key_backfill_parent (id, name, base) VALUES (1, 'a', 1), (3, 'b', 3)";
	constexpr ch8 const *gc_pInsertGeneratedKeyBackfillChild = "INSERT INTO generated_key_backfill_child (id, parent_id) VALUES (1, 1)";
	constexpr ch8 const *gc_pGeneratedKeyBackfillChildParentSql
		= "SELECT Parent_.name::text AS value FROM generated_key_backfill_child AS Child_ JOIN generated_key_backfill_parent AS Parent_ "
			"ON Parent_.code = Child_.parent_id"
	;
	constexpr ch8 const *gc_pCreateTriggerFunction = "CREATE FUNCTION adopt_existing_upper() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN NEW.value := upper(NEW.value); RETURN NEW; END$$";
	constexpr ch8 const *gc_pCreateTrigger = "CREATE TRIGGER adopt_existing_upper BEFORE INSERT ON adopt_existing FOR EACH ROW EXECUTE FUNCTION adopt_existing_upper()";
	constexpr ch8 const *gc_pCountTriggers = "SELECT count(*)::text AS value FROM pg_trigger WHERE tgname = 'adopt_existing_upper'";
	constexpr ch8 const *gc_pCountChildKeys = "SELECT count(*)::text AS value FROM pg_constraint WHERE contype = 'f' AND conrelid = 'adopt_existing_child'::regclass";
	constexpr ch8 const *gc_pNotNullNamesOfParent
		= "SELECT string_agg(Constraint_.conname || '=' || Column_.attname, ',' ORDER BY Column_.attname)::text AS value FROM pg_constraint AS Constraint_ "
			"JOIN pg_attribute AS Column_ ON Column_.attrelid = Constraint_.conrelid AND Column_.attnum = Constraint_.conkey[1] "
			"WHERE Constraint_.contype = 'n' AND Constraint_.conrelid = 'fk_parent'::regclass"
	;

	constexpr CUntrackedObjectsCase gc_UntrackedTableObjectsCases[] =
		{
			{
				"Trigger of a table whose columns stay the same"
				, nullptr
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions
				, {gc_pCreateBigint, gc_pCreateTriggerFunction, gc_pCreateTrigger, gc_pInsertSeed}
				, gc_pCountTriggers
				, "1"
				, nullptr
			}
			,
			{
				"Trigger of a table whose column type changes"
				, nullptr
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions
				, {gc_pCreateInteger, gc_pCreateTriggerFunction, gc_pCreateTrigger, gc_pInsertSeed}
				, gc_pCountTriggers
				, "1"
				, "has trigger 'adopt_existing_upper' that the schema does not declare"
			}
			,
			{
				"Serial key"
				, nullptr
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions
				, {gc_pCreateSerial, "INSERT INTO adopt_existing (value) VALUES ('seed')", nullptr, nullptr}
				, "SELECT nextval(pg_get_serial_sequence('adopt_existing', 'id'))::text AS value"
				, "2"
				, nullptr
			}
			,
			{
				"Serial key whose sequence has other options"
				, nullptr
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions
				, {gc_pCreateSerial, "ALTER SEQUENCE adopt_existing_id_seq INCREMENT BY 10", "INSERT INTO adopt_existing (value) VALUES ('seed')", nullptr}
				, "SELECT seqincrement::text AS value FROM pg_sequence WHERE seqrelid = pg_get_serial_sequence('adopt_existing', 'id')::regclass"
				, "10"
				, "from a sequence with custom options"
			}
			,
			{
				"Serial key whose sequence restarts at a value nothing has allocated"
				, nullptr
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions
				, {gc_pCreateSerial, "INSERT INTO adopt_existing (value) VALUES ('seed')", "ALTER SEQUENCE adopt_existing_id_seq RESTART WITH 1000", nullptr}
				, "SELECT nextval(pg_get_serial_sequence('adopt_existing', 'id'))::text AS value"
				, "1000"
				, "from a sequence with a pending restart"
			}
			,
			{
				"Key filled from a sequence that another column owns"
				, nullptr
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions
				,
				{
					"CREATE TABLE adopt_existing_child (parent_id bigserial)"
					, "CREATE TABLE adopt_existing (id bigint PRIMARY KEY DEFAULT nextval('adopt_existing_child_parent_id_seq'), value text NOT NULL)"
					, "INSERT INTO adopt_existing (value) VALUES ('seed')"
					, nullptr
				}
				, "SELECT pg_get_expr(adbin, adrelid)::text AS value FROM pg_attrdef WHERE adrelid = 'adopt_existing'::regclass"
				, "nextval('adopt_existing_child_parent_id_seq'::regclass)"
				, "with a default that the schema does not declare"
			}
			,
			{
				"Table with a comment"
				, nullptr
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions
				, {gc_pCreateBigint, "COMMENT ON TABLE adopt_existing IS 'kept by hand'", gc_pInsertSeed, nullptr}
				, "SELECT COALESCE(obj_description('adopt_existing'::regclass, 'pg_class'), '')::text AS value"
				, "kept by hand"
				, "the rebuild cannot preserve comments"
			}
			,
			{
				"Typed table"
				, nullptr
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions
				,
				{
					"CREATE TYPE adopt_existing_item AS (id bigint, value text)"
					, "CREATE TABLE adopt_existing OF adopt_existing_item (PRIMARY KEY (id), value WITH OPTIONS NOT NULL)"
					, gc_pInsertSeed
					, nullptr
				}
				, "SELECT format_type(reloftype, NULL)::text AS value FROM pg_class WHERE oid = 'adopt_existing'::regclass"
				, "adopt_existing_item"
				, "the rebuild cannot preserve the composite type of a typed table (typed table of type adopt_existing_item)"
			}
			,
			{
				"Table with a column option"
				, nullptr
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions
				, {gc_pCreateBigint, "ALTER TABLE adopt_existing ALTER COLUMN value SET (n_distinct = 5)", gc_pInsertSeed, nullptr}
				, "SELECT (attoptions @> ARRAY['n_distinct=5'])::text AS value FROM pg_attribute WHERE attrelid = 'adopt_existing'::regclass AND attname = 'value'"
				, "true"
				, "the rebuild cannot preserve column storage or statistics settings (settings of column value)"
			}
			,
			{
				"Table with a NOT NULL constraint that is NO INHERIT"
				, nullptr
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions
				, {"CREATE TABLE adopt_existing (id bigint PRIMARY KEY, value text NOT NULL NO INHERIT)", gc_pInsertSeed, nullptr, nullptr}
				, "SELECT connoinherit::text AS value FROM pg_constraint WHERE conrelid = 'adopt_existing'::regclass AND conname = 'adopt_existing_value_not_null'"
				, "true"
				, "(constraint adopt_existing_value_not_null on table adopt_existing"
				, 180000
			}
			,
			{
				"Rebuild of a table with a NOT NULL constraint that raw SQL made NOT VALID"
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkParentRebuildSchemaVersions
				,
				{
					"INSERT INTO fk_parent (name) VALUES ('parent')"
					, "ALTER TABLE fk_parent DROP CONSTRAINT fk_parent_name_not_null"
					, "ALTER TABLE fk_parent ADD CONSTRAINT fk_parent_name_not_null NOT NULL name NOT VALID"
					, nullptr
				}
				, "SELECT convalidated::text AS value FROM pg_constraint WHERE conrelid = 'fk_parent'::regclass AND conname = 'fk_parent_name_not_null'"
				, "false"
				, "(constraint fk_parent_name_not_null on table fk_parent"
				, 180000
			}
			,
			{
				"Rebuild of a table with a NOT NULL constraint that raw SQL renamed"
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkParentRebuildSchemaVersions
				,
				{
					"INSERT INTO fk_parent (name) VALUES ('parent')"
					, "ALTER TABLE fk_parent RENAME CONSTRAINT fk_parent_name_not_null TO fk_parent_name_required"
					, nullptr
					, nullptr
				}
				, gc_pNotNullNamesOfParent
				, "fk_parent_id_not_null=id,fk_parent_name_required=name"
				, nullptr
				, 180000
			}
			,
			{
				"Rebuild of a table whose NOT NULL constraints raw SQL swapped the names of"
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkParentRebuildSchemaVersions
				,
				{
					"INSERT INTO fk_parent (name) VALUES ('parent')"
					, "ALTER TABLE fk_parent RENAME CONSTRAINT fk_parent_id_not_null TO fk_parent_swap"
					, "ALTER TABLE fk_parent RENAME CONSTRAINT fk_parent_name_not_null TO fk_parent_id_not_null"
					, "ALTER TABLE fk_parent RENAME CONSTRAINT fk_parent_swap TO fk_parent_name_not_null"
				}
				, gc_pNotNullNamesOfParent
				, "fk_parent_name_not_null=id,fk_parent_id_not_null=name"
				, nullptr
				, 180000
			}
			,
			{
				"Rebuild of a table that an earlier migration renamed keeps its NOT NULL constraint names"
				, &gc_NotNullRenameV1SchemaVersions
				, &gc_NotNullRenameSchemaVersions
				, {"INSERT INTO not_null_rename_old (id, name) VALUES (1, 'kept')", nullptr, nullptr, nullptr}
				, "SELECT string_agg(Constraint_.conname || '=' || Column_.attname, ',' ORDER BY Column_.attname)::text AS value FROM pg_constraint AS Constraint_ "
				"JOIN pg_attribute AS Column_ ON Column_.attrelid = Constraint_.conrelid AND Column_.attnum = Constraint_.conkey[1] "
				"WHERE Constraint_.contype = 'n' AND Constraint_.conrelid = 'not_null_rename'::regclass"
				, "not_null_rename_old_id_not_null=id,not_null_rename_old_name_not_null=name"
				, nullptr
				, 180000
			}
			,
			{
				"Index that depends on an extension"
				, nullptr
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions
				,
				{
					gc_pCreateBigint
					, "CREATE INDEX adopt_existing_value ON adopt_existing (value)"
					, "ALTER INDEX adopt_existing_value DEPENDS ON EXTENSION plpgsql"
					, gc_pInsertSeed
				}
				, "SELECT count(*)::text AS value FROM pg_depend WHERE classid = 'pg_class'::regclass AND objid = 'adopt_existing_value'::regclass AND deptype = 'x'"
				, "1"
				, "the rebuild cannot preserve dependencies on extensions (index adopt_existing_value depends on extension plpgsql (x))"
			}
			,
			{
				"Trigger that depends on an extension"
				, nullptr
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions
				,
				{
					gc_pCreateBigint
					, gc_pCreateTriggerFunction
					, gc_pCreateTrigger
					, "ALTER TRIGGER adopt_existing_upper ON adopt_existing DEPENDS ON EXTENSION plpgsql"
					, gc_pInsertSeed
				}
				, "SELECT count(*)::text AS value FROM pg_depend WHERE classid = 'pg_trigger'::regclass AND deptype = 'x'"
				, "1"
				, "(trigger adopt_existing_upper on table adopt_existing depends on extension plpgsql"
			}
			,
			{
				"Rebuild of a table with its declared constraints"
				, &gc_UntrackedRebuildV1SchemaVersions
				, &gc_UntrackedRebuildSchemaVersions
				, {"INSERT INTO untracked_rebuild (id, note) VALUES (1, NULL)", nullptr, nullptr, nullptr}
				, "SELECT count(*)::text AS value FROM untracked_rebuild"
				, "1"
				, nullptr
			}
			,
			{
				"Rebuild of a table with a CHECK that raw SQL added"
				, &gc_UntrackedRebuildV1SchemaVersions
				, &gc_UntrackedRebuildSchemaVersions
				, {"ALTER TABLE untracked_rebuild ADD CONSTRAINT untracked_rebuild_note_check CHECK (note <> '')", nullptr, nullptr, nullptr}
				, "SELECT count(*)::text AS value FROM pg_constraint WHERE conname = 'untracked_rebuild_note_check'"
				, "1"
				, "has constraint 'untracked_rebuild_note_check'"
			}
			,
			{
				"Rebuild of a table with a NOT NULL that raw SQL added"
				, &gc_UntrackedRebuildV1SchemaVersions
				, &gc_UntrackedRebuildSchemaVersions
				, {"ALTER TABLE untracked_rebuild ALTER COLUMN note SET NOT NULL", nullptr, nullptr, nullptr}
				, "SELECT attnotnull::text AS value FROM pg_attribute WHERE attrelid = 'untracked_rebuild'::regclass AND attname = 'note'"
				, "true"
				, "has column note (type text, collation 100, NOT NULL true"
			}
			,
			{
				"Rebuild of a table with a default that raw SQL added"
				, &gc_UntrackedRebuildV1SchemaVersions
				, &gc_UntrackedRebuildSchemaVersions
				, {"ALTER TABLE untracked_rebuild ALTER COLUMN note SET DEFAULT 'pending'", nullptr, nullptr, nullptr}
				, "SELECT pg_get_expr(adbin, adrelid)::text AS value FROM pg_attrdef WHERE adrelid = 'untracked_rebuild'::regclass"
				, "'pending'::text"
				, "has column note (type text, collation 100, NOT NULL false, identity '', generated '', default ''pending'::text')"
			}
			,
			{
				"Rebuild of a table with a column type that raw SQL changed"
				, &gc_UntrackedRebuildV1SchemaVersions
				, &gc_UntrackedRebuildSchemaVersions
				, {"ALTER TABLE untracked_rebuild ALTER COLUMN note TYPE character varying(10)", nullptr, nullptr, nullptr}
				, "SELECT format_type(atttypid, atttypmod)::text AS value FROM pg_attribute WHERE attrelid = 'untracked_rebuild'::regclass AND attname = 'note'"
				, "character varying(10)"
				, "has column note (type character varying(10)"
			}
			,
			{
				"Rebuild of a table without a constraint that its declaration creates"
				, &gc_UntrackedRebuildV1SchemaVersions
				, &gc_UntrackedRebuildSchemaVersions
				, {"ALTER TABLE untracked_rebuild DROP CONSTRAINT untracked_rebuild_pkey", nullptr, nullptr, nullptr}
				, "SELECT count(*)::text AS value FROM pg_constraint WHERE conrelid = 'untracked_rebuild'::regclass AND contype = 'p'"
				, "0"
				, "The live table does not match the definition expected by this migration."
			}
			,
			{
				"Rebuild keeps the name of a sequence"
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkParentRebuildSchemaVersions
				, {"INSERT INTO fk_parent (name) VALUES ('parent')", nullptr, nullptr, nullptr}
				, "SELECT relname::text AS value FROM pg_class WHERE oid = pg_get_serial_sequence('fk_parent', 'id')::regclass"
				, "fk_parent_id_seq"
				, nullptr
			}
			,
			{
				"Adoption keeps the name of a sequence"
				, nullptr
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions
				, {gc_pCreateSerial, "INSERT INTO adopt_existing (value) VALUES ('seed')", nullptr, nullptr}
				, "SELECT relname::text AS value FROM pg_class WHERE oid = pg_get_serial_sequence('adopt_existing', 'id')::regclass"
				, "adopt_existing_id_seq"
				, nullptr
			}
			,
			{
				"Rebuild of a table with a serial key whose default raw SQL changed"
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkParentRebuildSchemaVersions
				, {"ALTER TABLE fk_parent ALTER COLUMN id SET DEFAULT nextval('fk_parent_id_seq') + 1000", nullptr, nullptr, nullptr, nullptr, nullptr}
				, "SELECT pg_get_expr(adbin, adrelid)::text AS value FROM pg_attrdef WHERE adrelid = 'fk_parent'::regclass AND adnum = 1"
				, "(nextval('fk_parent_id_seq'::regclass) + 1000)"
				, "has column id ("
			}
			,
			{
				"Rebuild of a table with a privilege that another role than the owner granted"
				, &gc_UntrackedRebuildV1SchemaVersions
				, &gc_UntrackedRebuildSchemaVersions
				,
				{
					"CREATE ROLE mib_rebuild_delegate"
					, "GRANT SELECT ON untracked_rebuild TO mib_rebuild_delegate WITH GRANT OPTION"
					, "SET ROLE mib_rebuild_delegate"
					, "GRANT SELECT ON untracked_rebuild TO PUBLIC"
					, "RESET ROLE"
					, nullptr
				}
				, "SELECT pg_get_userbyid(Grant_.grantor)::text AS value FROM pg_class, aclexplode(relacl) AS Grant_ WHERE relname = 'untracked_rebuild' AND "
				"Grant_.grantee = 0"
				, "mib_rebuild_delegate"
				, "privileges that another role than the owner granted"
			}
			,
			{
				"Rebuild of a table with a privilege on a system column that another role than the owner granted"
				, &gc_UntrackedRebuildV1SchemaVersions
				, &gc_UntrackedRebuildSchemaVersions
				,
				{
					"CREATE ROLE mib_rebuild_delegate"
					, "GRANT SELECT (ctid) ON untracked_rebuild TO mib_rebuild_delegate WITH GRANT OPTION"
					, "SET ROLE mib_rebuild_delegate"
					, "GRANT SELECT (ctid) ON untracked_rebuild TO PUBLIC"
					, "RESET ROLE"
					, nullptr
				}
				, "SELECT pg_get_userbyid(Grant_.grantor)::text AS value FROM pg_attribute, aclexplode(attacl) AS Grant_ WHERE attrelid = 'untracked_rebuild'::regclass "
				"AND attname = 'ctid' AND Grant_.grantee = 0"
				, "mib_rebuild_delegate"
				, "privileges that another role than the owner granted"
			}
			,
			{
				"Rebuild of a table whose sequence has a comment"
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkParentRebuildSchemaVersions
				, {"COMMENT ON SEQUENCE fk_parent_id_seq IS 'kept by hand'", nullptr, nullptr, nullptr, nullptr, nullptr}
				, "SELECT COALESCE(obj_description('fk_parent_id_seq'::regclass, 'pg_class'), '')::text AS value"
				, "kept by hand"
				, "comment on sequence fk_parent_id_seq"
			}
			,
			{
				"Rebuild of a table whose serial key owns a second sequence"
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkParentRebuildSchemaVersions
				, {"CREATE SEQUENCE fk_parent_ticket_seq OWNED BY fk_parent.id", nullptr, nullptr, nullptr, nullptr, nullptr}
				, "SELECT count(*)::text AS value FROM pg_class WHERE relname = 'fk_parent_ticket_seq'"
				, "1"
				, "(sequence fk_parent_"
			}
			,
			{
				"Version that adds a CHECK under the name of one that raw SQL added"
				, &gc_UntrackedCheckV1SchemaVersions
				, &gc_UntrackedCheckSchemaVersions
				, {"ALTER TABLE untracked_check ADD CONSTRAINT untracked_check_parent CHECK (parent_id BETWEEN 0 AND 3)", nullptr, nullptr, nullptr, nullptr, nullptr}
				, "SELECT (pg_get_constraintdef(oid) LIKE '%<= 3%')::text AS value FROM pg_constraint WHERE conname = 'untracked_check_parent'"
				, "true"
				, "already has a constraint named 'untracked_check_parent'. The migration cannot add its CHECK under that name"
			}
		}
	;

	constexpr CUntrackedObjectsCase gc_UntrackedForeignKeyCases[] =
		{
			{
				"Foreign key of an undeclared table to a column that stays the same"
				, nullptr
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions
				, {gc_pCreateBigint, "CREATE TABLE adopt_existing_child (parent_id bigint REFERENCES adopt_existing (id))", gc_pInsertSeed, nullptr}
				, gc_pCountChildKeys
				, "1"
				, nullptr
			}
			,
			{
				"Foreign key of an undeclared table to a column whose type changes"
				, nullptr
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions
				, {gc_pCreateInteger, "CREATE TABLE adopt_existing_child (parent_id integer REFERENCES adopt_existing (id))", gc_pInsertSeed, nullptr}
				, gc_pCountChildKeys
				, "1"
				, "to column 'adopt_existing.id'. The rebuild could remove or change the referenced key"
			}
			,
			{
				"Foreign key of an undeclared table with a comment"
				, nullptr
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions
				,
				{
					gc_pCreateBigint
					, "CREATE TABLE adopt_existing_child (parent_id bigint REFERENCES adopt_existing (id) DEFERRABLE INITIALLY DEFERRED)"
					, "COMMENT ON CONSTRAINT adopt_existing_child_parent_id_fkey ON adopt_existing_child IS 'kept by hand'"
					, gc_pInsertSeed
				}
				, "SELECT (COALESCE(obj_description(oid, 'pg_constraint'), '') || ' ' || pg_get_constraintdef(oid))::text AS value FROM pg_constraint "
				"WHERE conrelid = 'adopt_existing_child'::regclass AND contype = 'f'"
				, "kept by hand FOREIGN KEY (parent_id) REFERENCES adopt_existing(id) DEFERRABLE INITIALLY DEFERRED"
				, nullptr
			}
			,
			{
				"Declared foreign key of another table that raw SQL made deferrable"
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkParentRebuildSchemaVersions
				, {"ALTER TABLE fk_child ALTER CONSTRAINT fk_child_parent_fk DEFERRABLE INITIALLY DEFERRED", nullptr, nullptr, nullptr}
				, "SELECT condeferrable::text AS value FROM pg_constraint WHERE conname = 'fk_child_parent_fk'"
				, "true"
				, "Cannot rebuild 'fk_parent' because the key"
			}
			,
			{
				"Declared foreign key of another table with a comment"
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkParentRebuildSchemaVersions
				, {"COMMENT ON CONSTRAINT fk_child_parent_fk ON fk_child IS 'kept by hand'", nullptr, nullptr, nullptr}
				, "SELECT COALESCE(obj_description(oid, 'pg_constraint'), '')::text AS value FROM pg_constraint WHERE conname = 'fk_child_parent_fk'"
				, "kept by hand"
				, "has foreign key 'fk_child_parent_fk'"
			}
			,
			{
				"Rebuild of a table whose foreign key triggers raw SQL disabled"
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkParentRebuildSchemaVersions
				, {"ALTER TABLE fk_parent DISABLE TRIGGER ALL", nullptr, nullptr, nullptr, nullptr, nullptr}
				, "SELECT count(*)::text AS value FROM pg_trigger WHERE tgrelid = 'fk_parent'::regclass AND tgisinternal AND tgenabled = 'D'"
				, "2"
				, "internal triggers that fire in another mode than the default"
			}
			,
			{
				"Rebuild of a table and the table it references"
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions
				, &gc_FkBothRebuildSchemaVersions
				, {"INSERT INTO fk_parent (name) VALUES ('parent')", "INSERT INTO fk_child (parent_id) VALUES (1)", nullptr, nullptr}
				, "SELECT pg_get_constraintdef(oid)::text AS value FROM pg_constraint WHERE conrelid = 'fk_child'::regclass AND contype = 'f'"
				, "FOREIGN KEY (parent_id) REFERENCES fk_parent(id) ON DELETE CASCADE"
				, nullptr
			}
			,
			{
				"Rebuild of a table and the table it references before a rename of the table"
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions
				, &gc_FkBothRebuildThenMoveChildSchemaVersions
				, {"INSERT INTO fk_parent (name) VALUES ('parent')", "INSERT INTO fk_child (parent_id) VALUES (1)", nullptr, nullptr}
				, "SELECT COALESCE((SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = to_regclass('fk_child_moved') AND contype = 'f'), '')::text "
				"AS value"
				, "FOREIGN KEY (parent_id) REFERENCES fk_parent(id) ON DELETE CASCADE"
				, nullptr
			}
			,
			{
				"Rebuild of a table whose key type changes and then of the table that references it, which leaves out the foreign key"
				, &gc_FkWidenV1SchemaVersions
				, &gc_FkWidenSchemaVersions
				, {"INSERT INTO fk_widen_parent (id) VALUES (1)", "INSERT INTO fk_widen_child (id, parent_id) VALUES (1, 1)", nullptr, nullptr}
				, "SELECT (SELECT count(*) FROM pg_constraint WHERE conrelid = 'fk_widen_child'::regclass AND contype = 'f')::text || ':' "
				"|| format_type(atttypid, atttypmod) AS value FROM pg_attribute WHERE attrelid = 'fk_widen_parent'::regclass AND attname = 'id'"
				, "0:bigint"
				, nullptr
			}
			,
			{
				"Rebuild of a table whose key type changes while the table that references it keeps the foreign key"
				, &gc_FkWidenV1SchemaVersions
				, &gc_FkWidenParentOnlySchemaVersions
				, {"INSERT INTO fk_widen_parent (id) VALUES (1)", "INSERT INTO fk_widen_child (id, parent_id) VALUES (1, 1)", nullptr, nullptr}
				, "SELECT format_type(atttypid, atttypmod)::text AS value FROM pg_attribute WHERE attrelid = 'fk_widen_parent'::regclass AND attname = 'id'"
				, "integer"
				, "has foreign key 'fk_widen_child_parent_fk' to column 'fk_widen_parent.id'"
			}
			,
			{
				"Rebuild of a table whose referenced key a later backfill changes"
				, &gc_KeyBackfillV1SchemaVersions
				, &gc_KeyBackfillParentRebuildSchemaVersions
				, {gc_pInsertKeyBackfillParents, gc_pInsertKeyBackfillChild, nullptr, nullptr, nullptr, nullptr}
				, gc_pKeyBackfillChildParentSql
				, "a"
				, "The migration updates the parent key while the foreign key is detached"
			}
			,
			{
				"Rebuild of a table whose referenced key a later backfill changes together with the referencing column"
				, &gc_KeyBackfillV1SchemaVersions
				, &gc_KeyBackfillParentRebuildWithChildrenSchemaVersions
				, {gc_pInsertKeyBackfillParents, gc_pInsertKeyBackfillChild, nullptr, nullptr, nullptr, nullptr}
				, gc_pKeyBackfillChildParentSql
				, "a"
				, nullptr
			}
			,
			{
				"Rebuild of a table and the table that references it before a backfill that changes the referenced key"
				, &gc_KeyBackfillV1SchemaVersions
				, &gc_KeyBackfillBothRebuildSchemaVersions
				, {gc_pInsertKeyBackfillParents, gc_pInsertKeyBackfillChild, nullptr, nullptr, nullptr, nullptr}
				, gc_pKeyBackfillChildParentSql
				, "a"
				, "The migration updates the parent key while the foreign key is detached"
			}
			,
			{
				"Rebuild of a table before a backfill that changes the key that its foreign key references"
				, &gc_KeyBackfillV1SchemaVersions
				, &gc_KeyBackfillChildRebuildSchemaVersions
				, {gc_pInsertKeyBackfillParents, gc_pInsertKeyBackfillChild, nullptr, nullptr, nullptr, nullptr}
				, gc_pKeyBackfillChildParentSql
				, "a"
				, "The migration updates the parent key while the foreign key is detached"
			}
			,
			{
				"Rebuild of a table whose referenced generated column a later backfill changes through the column it uses"
				, &gc_GeneratedKeyBackfillV1SchemaVersions
				, &gc_GeneratedKeyBackfillParentRebuildSchemaVersions
				, {gc_pInsertGeneratedKeyBackfillParents, gc_pInsertGeneratedKeyBackfillChild, nullptr, nullptr, nullptr, nullptr}
				, gc_pGeneratedKeyBackfillChildParentSql
				, "a"
				, "The migration updates the parent key while the foreign key is detached"
			}
			,
			{
				"Rebuild of a table whose unique constraint the early pass renames for an index of another table"
				, &gc_EarlyRenameV1SchemaVersions
				, &gc_EarlyRenameRebuildSchemaVersions
				, {nullptr, nullptr, nullptr, nullptr, nullptr, nullptr}
				, "SELECT string_agg(conname::text, ',' ORDER BY conname) AS value FROM pg_constraint WHERE conrelid = 'early_rename_customers'::regclass "
				"AND contype = 'u'"
				, "early_rename_customers_code_key"
				, nullptr
			}
			,
			{
				"Rebuild of a table and the table it references through a foreign key that raw SQL added"
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions
				, &gc_FkBothRebuildSchemaVersions
				, {"ALTER TABLE fk_child ADD CONSTRAINT fk_child_parent_raw FOREIGN KEY (parent_id) REFERENCES fk_parent (id)", nullptr, nullptr, nullptr}
				, "SELECT count(*)::text AS value FROM pg_constraint WHERE conname = 'fk_child_parent_raw'"
				, "1"
				, "with no matching declaration for this rebuild. Rebuilding the child after its parent would drop the key"
			}
			,
			{
				"Adoption after a rebuild of the table it references through a foreign key that the schema declares otherwise"
				, &gc_FkParentOnlyV1SchemaVersions
				, &gc_FkAdoptChildSchemaVersions
				,
				{
					"CREATE TABLE fk_child (id bigserial PRIMARY KEY, parent_id bigint NOT NULL, CONSTRAINT fk_child_parent_raw FOREIGN KEY (parent_id) "
					"REFERENCES fk_parent (id))"
					, nullptr
					, nullptr
					, nullptr
				}
				, "SELECT count(*)::text AS value FROM pg_constraint WHERE conname = 'fk_child_parent_raw'"
				, "1"
				, "with no matching declaration for this rebuild. Rebuilding the child after its parent would drop the key"
			}
			,
			{
				"Adoption of a table with a foreign key that raw SQL made NOT VALID"
				, &gc_FkParentOnlyV1SchemaVersions
				, &gc_FkAdoptChildAdditiveSchemaVersions
				,
				{
					"CREATE TABLE fk_child (id bigserial PRIMARY KEY, parent_id bigint NOT NULL)"
					, "ALTER TABLE fk_child ADD CONSTRAINT fk_child_parent_fk FOREIGN KEY (parent_id) REFERENCES fk_parent (id) ON DELETE CASCADE NOT VALID"
					, nullptr
					, nullptr
					, nullptr
					, nullptr
				}
				, "SELECT convalidated::text AS value FROM pg_constraint WHERE conname = 'fk_child_parent_fk'"
				, "false"
				, "does not declare a compatible rule for 'fk_child_parent_fk'"
			}
			,
			{
				"Rebuild of a table with a foreign key that raw SQL made NOT VALID"
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions
				, &gc_FkChildRebuildSchemaVersions
				,
				{
					"ALTER TABLE fk_child DROP CONSTRAINT fk_child_parent_fk"
					, "ALTER TABLE fk_child ADD CONSTRAINT fk_child_parent_fk FOREIGN KEY (parent_id) REFERENCES fk_parent (id) ON DELETE CASCADE NOT VALID"
					, nullptr
					, nullptr
					, nullptr
					, nullptr
				}
				, "SELECT convalidated::text AS value FROM pg_constraint WHERE conname = 'fk_child_parent_fk'"
				, "false"
				, "has constraint 'fk_child_parent_fk'"
			}
			,
			{
				"Declared foreign key of another table that raw SQL made NOT VALID"
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkParentRebuildSchemaVersions
				,
				{
					"ALTER TABLE fk_child DROP CONSTRAINT fk_child_parent_fk"
					, "ALTER TABLE fk_child ADD CONSTRAINT fk_child_parent_fk FOREIGN KEY (parent_id) REFERENCES fk_parent (id) ON DELETE CASCADE NOT VALID"
					, nullptr
					, nullptr
					, nullptr
					, nullptr
				}
				, "SELECT convalidated::text AS value FROM pg_constraint WHERE conname = 'fk_child_parent_fk'"
				, "false"
				, "Cannot rebuild 'fk_parent' because the key"
			}
			,
			{
				"Declared foreign key of another table that the migration renames after the rebuild"
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkChildTableRenameAfterParentRebuildSchemaVersions
				, {"ALTER TABLE fk_child ALTER CONSTRAINT fk_child_parent_fk DEFERRABLE INITIALLY DEFERRED", nullptr, nullptr, nullptr, nullptr, nullptr}
				, "SELECT condeferrable::text AS value FROM pg_constraint WHERE conname = 'fk_child_parent_fk'"
				, "true"
				, "Cannot rebuild 'fk_parent' because the key"
			}
			,
			{
				"Rebuild of a table whose foreign key column the migration renamed after rebuilding the table it references"
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions
				, &gc_FkChildRenameThenRebuildSchemaVersions
				, {"INSERT INTO fk_parent (name) VALUES ('parent')", "INSERT INTO fk_child (parent_id) VALUES (1)", nullptr, nullptr, nullptr, nullptr}
				, "SELECT count(*)::text AS value FROM pg_constraint WHERE conrelid = 'fk_child'::regclass AND contype = 'f'"
				, "0"
				, nullptr
			}
			,
			{
				"Foreign key that the previous version doesn't declare and the target declares to another table"
				, &gc_FkRetargetV0SchemaVersions
				, &gc_FkRetargetUndeclaredSchemaVersions
				,
				{
					"ALTER TABLE fk_retarget_child ADD CONSTRAINT fk_retarget_child_parent_fk FOREIGN KEY (parent_id) REFERENCES fk_retarget_a (id)"
					, nullptr
					, nullptr
					, nullptr
					, nullptr
					, nullptr
				}
				, "SELECT confrelid::regclass::text AS value FROM pg_constraint WHERE conname = 'fk_retarget_child_parent_fk'"
				, "fk_retarget_a"
				, "references another table"
			}
			,
			{
				"Migration that rebuilds a table the previous version doesn't declare"
				, &gc_UntrackedRebuildAdoptV1SchemaVersions
				, &gc_UntrackedRebuildAdoptSchemaVersions
				, {"CREATE TABLE untracked_rebuild (id bigint PRIMARY KEY, note text CHECK (note <> ''))", nullptr, nullptr, nullptr}
				, "SELECT count(*)::text AS value FROM pg_constraint WHERE contype = 'c' AND conrelid = 'untracked_rebuild'::regclass"
				, "1"
				, "Cannot adopt PostgreSQL table 'untracked_rebuild'. The schema does not declare a compatible rule"
			}
		}
	;

	TCFuture<void> fg_TestPostgresUntrackedObjectsCase(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings, CUntrackedObjectsCase _Case, int32 _ServerVersion)
	{
		if (_ServerVersion < _Case.m_MinimumServerVersion)
			co_return {};

		auto fCreateBackend = fg_PostgresBackendFactory(_Settings);

		DMibTestPath(CStr(_Case.m_pName));

		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS adopt_existing CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS adopt_existing_child CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS untracked_rebuild CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS untracked_rebuild_marker CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS untracked_check CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS fk_child CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS fk_child_moved CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS fk_parent CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS fk_widen_child CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS fk_widen_parent CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS fk_retarget_child CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS fk_retarget_a CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS fk_retarget_b CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS key_backfill_child CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS key_backfill_parent CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS generated_key_backfill_child CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS generated_key_backfill_parent CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS early_rename_customers CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS early_rename_orders CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS not_null_rename CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS not_null_rename_old CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP FUNCTION IF EXISTS adopt_existing_upper()"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TYPE IF EXISTS adopt_existing_item CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP ROLE IF EXISTS mib_rebuild_delegate"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS schema_migrations"));

		if (_Case.m_pVersion1)
		{
			CSqlDatabaseClient Version1Database(fCreateBackend(_Case.m_pVersion1));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();
		}

		for (ch8 const *pSql : _Case.m_rSetupSql)
		{
			if (pSql)
				co_await _Client(&CPostgresClientActor::f_Execute, CStr(pSql));
		}

		CSqlDatabaseClient Database(fCreateBackend(_Case.m_pSchemaVersions));
		co_await Database.f_Open();
		auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
		DMibExpect(bool(ApplyResult), ==, _Case.m_pExpectedError == nullptr);
		if (!ApplyResult && _Case.m_pExpectedError)
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find(_Case.m_pExpectedError), >=, aint(0));

		CSqlRawResult Value = co_await Database.f_QueryRaw(CStr(_Case.m_pCheckSql));
		DMibExpect(Value.m_Rows.f_GetLen(), ==, umint(1));
		if (Value.m_Rows.f_GetLen() == 1)
			DMibExpect(Value.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr(_Case.m_pExpectedValue));

		co_return {};
	}

	TCFuture<void> fg_DropPostgresUntrackedObjects(TCActor<CPostgresClientActor> _Client)
	{
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS adopt_existing CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS adopt_existing_child CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS untracked_check CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS fk_child CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS fk_child_moved CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS fk_parent CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS fk_retarget_child CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS fk_retarget_a CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS fk_retarget_b CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS key_backfill_child CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS key_backfill_parent CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS generated_key_backfill_child CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS generated_key_backfill_parent CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS early_rename_customers CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS early_rename_orders CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS not_null_rename CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP FUNCTION IF EXISTS adopt_existing_upper()"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TYPE IF EXISTS adopt_existing_item CASCADE"));
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP ROLE IF EXISTS mib_rebuild_delegate"));

		co_return {};
	}

	TCFuture<void> fg_TestPostgresIntegrationUntrackedTableObjects(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings)
	{
		auto CaptureScope = co_await g_CaptureExceptions;

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild keeps untracked table objects only when they keep their meaning") -> TCFuture<void>
		{
			int32 ServerVersion = co_await fg_PostgresServerVersionNum(_Client);

			for (auto const &Case : gc_UntrackedTableObjectsCases)
				co_await fg_TestPostgresUntrackedObjectsCase(_Client, _Settings, Case, ServerVersion);

			co_await fg_DropPostgresUntrackedObjects(_Client);

			co_return {};
		};

		co_return {};
	}

	TCFuture<void> fg_TestPostgresIntegrationUntrackedForeignKeys(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings)
	{
		auto CaptureScope = co_await g_CaptureExceptions;

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild keeps untracked foreign keys only when they keep their meaning") -> TCFuture<void>
		{
			int32 ServerVersion = co_await fg_PostgresServerVersionNum(_Client);

			for (auto const &Case : gc_UntrackedForeignKeyCases)
				co_await fg_TestPostgresUntrackedObjectsCase(_Client, _Settings, Case, ServerVersion);

			co_await fg_DropPostgresUntrackedObjects(_Client);

			co_return {};
		};

		co_return {};
	}
}
