// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include <Mib/SQL/PostgresClient>
#include <Mib/SQL/PostgresDatabase>
#include <Mib/Concurrency/AsyncDestroy>

#include "Test_Malterlib_SQL_DatabaseBackendShared.h"
#include "Test_Malterlib_SQL_DatabaseBackendShared_Internal.h"
#include "Test_Malterlib_SQL_PostgresDatabase_Parity.h"
#include "Test_Malterlib_SQL_PostgresShared.h"

using namespace NMib;
using namespace NMib::NContainer;
using namespace NMib::NConcurrency;
using namespace NMib::NSQL;
using namespace NMib::NSQL::NTest::NPostgres;
using namespace NMib::NStr;

// Rows that a query returns whole are future results, which can't be types of an anonymous namespace.
namespace NMib::NSQL::NTest::NPostgresDatabase
{
	struct CJsonValueRow
	{
		int64 m_ID = 0;
		NEncoding::CJsonOrdered m_Json;
		NEncoding::CJsonSorted m_Jsonb;
		TCSqlArray<NEncoding::CJsonSorted> m_JsonbArray;
	};
}

namespace
{
	struct CFkRetargetParentRow
	{
		int64 m_ID = 0;
	};

	struct CFkRetargetChildRow
	{
		int64 m_ID = 0;
		int64 m_ParentID = 0;
	};

	constexpr auto gc_FkRetargetATable = fg_SqlTable<CFkRetargetParentRow>
		(
			gc_Str<"fk_retarget_a">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;

	constexpr auto gc_FkRetargetBTable = fg_SqlTable<CFkRetargetParentRow>
		(
			gc_Str<"fk_retarget_b">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;

	constexpr auto gc_FkRetargetChildV1Table = fg_SqlTable<CFkRetargetChildRow>
		(
			gc_Str<"fk_retarget_child">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"parent_id">, &CFkRetargetChildRow::m_ParentID))
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlForeignKey<&CFkRetargetChildRow::m_ParentID>(gc_Str<"fk_retarget_child_parent_fk">, fg_SqlReferences(gc_Str<"fk_retarget_a">, gc_Str<"id">)))
		)
	;

	constexpr auto gc_FkRetargetChildV2Table = fg_SqlTable<CFkRetargetChildRow>
		(
			gc_Str<"fk_retarget_child">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"parent_id">, &CFkRetargetChildRow::m_ParentID))
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlForeignKey<&CFkRetargetChildRow::m_ParentID>(gc_Str<"fk_retarget_child_parent_fk">, fg_SqlReferences(gc_Str<"fk_retarget_b">, gc_Str<"id">)))
		)
	;

	constexpr auto gc_FkRetargetV1SchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"fk_retarget_0001">
			, fg_SqlDatabase(gc_Str<"fk_retarget_database">, gc_FkRetargetATable, gc_FkRetargetBTable, gc_FkRetargetChildV1Table)
		)
	;
	constexpr auto gc_FkRetargetV2SchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"fk_retarget_0002">
			, fg_SqlDatabase(gc_Str<"fk_retarget_database">, gc_FkRetargetATable, gc_FkRetargetBTable, gc_FkRetargetChildV2Table)
		)
	;
	constexpr auto gc_FkRetargetV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_FkRetargetV1SchemaVersion));
	constexpr auto gc_FkRetargetSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_FkRetargetV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_FkRetargetV2SchemaVersion, fg_SqlRebuildTable(gc_Str<"fk_retarget_a">))
		)
	;

	// The first version doesn't declare the child's foreign key, which the second version declares to another table.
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

	// The second versions rebuild a table and then move parent 1 to key 2 and parent 3 to key 1, which a child of parent 1 must follow through its key's
	// ON UPDATE CASCADE.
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

	// The foreign key references a stored generated column, so the backfill of the column that computes it moves parent 1 to code 2 and parent 3 to
	// code 1.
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

	// The rebuilt table's unique constraint moves its name to an index of a retained table, so the early pass renames the constraint before the rebuild.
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

	struct CUntrackedRebuildRow
	{
		int64 m_ID = 0;
		NStorage::TCOptional<CStr> m_Note;
	};

	constexpr auto gc_UntrackedRebuildTable = fg_SqlTable<CUntrackedRebuildRow>
		(
			gc_Str<"untracked_rebuild">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CUntrackedRebuildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"note">, &CUntrackedRebuildRow::m_Note))
		)
	;
	constexpr auto gc_UntrackedRebuildMarkerTable = fg_SqlTable<CFkRetargetParentRow>
		(
			gc_Str<"untracked_rebuild_marker">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;
	constexpr auto gc_UntrackedRebuildV1SchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"untracked_rebuild_0001">
			, fg_SqlDatabase(gc_Str<"untracked_rebuild_database">, gc_UntrackedRebuildMarkerTable, gc_UntrackedRebuildTable)
		)
	;
	constexpr auto gc_UntrackedRebuildV2SchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"untracked_rebuild_0002">
			, fg_SqlDatabase(gc_Str<"untracked_rebuild_database">, gc_UntrackedRebuildMarkerTable, gc_UntrackedRebuildTable)
		)
	;
	constexpr auto gc_UntrackedRebuildV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_UntrackedRebuildV1SchemaVersion));
	constexpr auto gc_UntrackedRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_UntrackedRebuildV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_UntrackedRebuildV2SchemaVersion, fg_SqlRebuildTable(gc_Str<"untracked_rebuild">))
		)
	;

	// The second version declares untracked_rebuild and rebuilds it, so a live untracked_rebuild table is adopted by the rebuild.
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

	// Rebuilds fk_parent and then fk_child, which references it.
	constexpr auto gc_FkBothRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration(NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion2SchemaVersion, fg_SqlRebuildTable(gc_Str<"fk_parent">), fg_SqlRebuildTable(gc_Str<"fk_child">))
		)
	;

	// Rebuilds fk_parent and drops it, and the additive pass creates it again from the declaration.
	constexpr auto gc_FkParentRebuildThenDropSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration(NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion2SchemaVersion, fg_SqlRebuildTable(gc_Str<"fk_parent">), fg_SqlDropTable(gc_Str<"fk_parent">))
		)
	;

	// Rebuilds fk_parent and then fk_child, which references it, and renames fk_child to the name that the second version declares its key under.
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

	// The second version widens the key of fk_widen_parent and leaves out the foreign key of fk_widen_child, whose rebuild after the parent's removes it.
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

	// Rebuilds fk_child, whose foreign key references fk_parent.
	constexpr auto gc_FkChildRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration(NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion2SchemaVersion, fg_SqlRebuildTable(gc_Str<"fk_child">))
		)
	;

	// Rebuilds fk_parent, renames the column of fk_child's foreign key and rebuilds fk_child, which the second version declares without the key.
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

	// The second version declares fk_child, which a live fk_child table is adopted as after the rebuild of fk_parent.
	constexpr auto gc_FkParentOnlyV1SchemaVersion = fg_SqlSchemaVersion(gc_Str<"fk_0001">, fg_SqlDatabase(gc_Str<"fk_database">, NMib::NSQL::NTest::NDatabaseBackend::gc_FkParentTable));
	constexpr auto gc_FkParentOnlyV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_FkParentOnlyV1SchemaVersion));
	constexpr auto gc_FkAdoptChildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_FkParentOnlyV1SchemaVersion)
			, fg_SqlSchemaMigration(NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion2SchemaVersion, fg_SqlRebuildTable(gc_Str<"fk_parent">), fg_SqlRebuildTable(gc_Str<"fk_child">))
		)
	;

	// The second version declares fk_child, which a live fk_child table is adopted as, without rebuilding fk_parent.
	constexpr auto gc_FkAdoptChildAdditiveSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_FkParentOnlyV1SchemaVersion)
			, fg_SqlSchemaMigration(NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion2SchemaVersion)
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

	// The second version renames not_null_rename_old, whose NOT NULL constraints keep the names they have for that table, and the third rebuilds it.
	constexpr auto gc_NotNullRenameSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_NotNullRenameV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_NotNullRenameV2SchemaVersion, fg_SqlRenameTable(gc_Str<"not_null_rename_old">, gc_Str<"not_null_rename">))
			, fg_SqlSchemaMigration(gc_NotNullRenameV3SchemaVersion, fg_SqlRebuildTable(gc_Str<"not_null_rename">))
		)
	;

	constexpr auto gc_AdoptSerialTable = fg_SqlTable<CFkRetargetParentRow>
		(
			gc_Str<"adopt_serial">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;
	constexpr auto gc_AdoptSerialSchemaVersion = fg_SqlSchemaVersion(gc_Str<"adopt_serial_0001">, fg_SqlDatabase(gc_Str<"adopt_serial_database">, gc_AdoptSerialTable));
	constexpr auto gc_AdoptSerialSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptSerialSchemaVersion));

	constexpr auto gc_AdoptIdentityTable = fg_SqlTable<CFkRetargetParentRow>
		(
			gc_Str<"adopt_identity">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement))
		)
	;
	constexpr auto gc_AdoptIdentitySchemaVersion = fg_SqlSchemaVersion(gc_Str<"adopt_identity_0001">, fg_SqlDatabase(gc_Str<"adopt_identity_database">, gc_AdoptIdentityTable));
	constexpr auto gc_AdoptIdentitySchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptIdentitySchemaVersion));

	struct CAdoptCollationRow
	{
		int64 m_ID = 0;
		CStr m_Code;
		NStorage::TCOptional<bool> m_Featured;
		NStorage::TCOptional<CStr> m_State;
	};

	// The declaration gives the columns the default collation, so adoption refuses a live column in another collation.
	constexpr auto gc_AdoptCollationTable = fg_SqlTable<CAdoptCollationRow>
		(
			gc_Str<"adopt_collation">
			, fg_SqlColumns
			(
				fg_SqlColumn(gc_Str<"id">, &CAdoptCollationRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(gc_Str<"code">, &CAdoptCollationRow::m_Code)
				, fg_SqlColumn
				(
					gc_Str<"featured">
					, &CAdoptCollationRow::m_Featured
					, fg_SqlColumnOptions(ESqlColumnFlag::mc_None, gc_Str<"">, {{.m_pBackendID = &gc_Str<"postgres">.m_Str, .m_pGeneratedSql = &gc_Str<"code = 'featured'">.m_Str}})
				)
				, fg_SqlColumn
				(
					gc_Str<"state">
					, &CAdoptCollationRow::m_State
					, fg_SqlColumnOptions
					(
						ESqlColumnFlag::mc_None
						, gc_Str<"">
						, {{.m_pBackendID = &gc_Str<"postgres">.m_Str, .m_pCustomSql = &gc_Str<"CHECK (state IN ('draft', 'done'))">.m_Str}}
					)
				)
			)
		)
	;
	constexpr auto gc_AdoptCollationSchemaVersion = fg_SqlSchemaVersion(gc_Str<"adopt_collation_0001">, fg_SqlDatabase(gc_Str<"adopt_collation_database">, gc_AdoptCollationTable));
	constexpr auto gc_AdoptCollationSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptCollationSchemaVersion));

	struct CAdoptGeneratedTypeRow
	{
		int64 m_ID = 0;
		int64 m_Amount = 0;
		NStorage::TCOptional<CStr> m_Hex;
	};

	// The declaration widens amount to bigint, which keeps its values but makes to_hex select its bigint overload.
	constexpr auto gc_AdoptGeneratedTypeTable = fg_SqlTable<CAdoptGeneratedTypeRow>
		(
			gc_Str<"adopt_generated_type">
			, fg_SqlColumns
			(
				fg_SqlColumn(gc_Str<"id">, &CAdoptGeneratedTypeRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(gc_Str<"amount">, &CAdoptGeneratedTypeRow::m_Amount)
				, fg_SqlColumn
				(
					gc_Str<"hex">
					, &CAdoptGeneratedTypeRow::m_Hex
					, fg_SqlColumnOptions(ESqlColumnFlag::mc_None, gc_Str<"">, {{.m_pBackendID = &gc_Str<"postgres">.m_Str, .m_pGeneratedSql = &gc_Str<"to_hex(amount)">.m_Str}})
				)
			)
		)
	;
	constexpr auto gc_AdoptGeneratedTypeSchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"adopt_generated_type_0001">
			, fg_SqlDatabase(gc_Str<"adopt_generated_type_database">, gc_AdoptGeneratedTypeTable)
		)
	;
	constexpr auto gc_AdoptGeneratedTypeSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptGeneratedTypeSchemaVersion));

	constexpr auto gc_GeneratedUniqueFeaturedOptions = fg_SqlColumnOptions
		(
			ESqlColumnFlag::mc_None
			, gc_Str<"">
			, {{.m_pBackendID = &gc_Str<"postgres">.m_Str, .m_pGeneratedSql = &gc_Str<"code = 'featured'">.m_Str}}
		)
	;

	// Changing code from a case-insensitive collation to the default recomputes featured, whose own definition stays the same, so a unique index on
	// featured would enforce other values.
	constexpr auto gc_GeneratedUniqueV1Table = fg_SqlTable<CAdoptCollationRow>
		(
			gc_Str<"generated_unique">
			, fg_SqlColumns
			(
				fg_SqlColumn(gc_Str<"id">, &CAdoptCollationRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn
				(
					gc_Str<"code">
					, &CAdoptCollationRow::m_Code
					, fg_SqlColumnOptions(ESqlColumnFlag::mc_None, gc_Str<"">, {{.m_pBackendID = &gc_Str<"postgres">.m_Str, .m_pCollationSql = &gc_Str<"adopt_case_insensitive">.m_Str}})
				)
				, fg_SqlColumn(gc_Str<"featured">, &CAdoptCollationRow::m_Featured, gc_GeneratedUniqueFeaturedOptions)
			)
		)
	;
	constexpr auto gc_GeneratedUniqueV2Table = fg_SqlTable<CAdoptCollationRow>
		(
			gc_Str<"generated_unique">
			, fg_SqlColumns
			(
				fg_SqlColumn(gc_Str<"id">, &CAdoptCollationRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(gc_Str<"code">, &CAdoptCollationRow::m_Code)
				, fg_SqlColumn(gc_Str<"featured">, &CAdoptCollationRow::m_Featured, gc_GeneratedUniqueFeaturedOptions)
			)
		)
	;
	constexpr auto gc_GeneratedUniqueV1SchemaVersion = fg_SqlSchemaVersion(gc_Str<"generated_unique_0001">, fg_SqlDatabase(gc_Str<"generated_unique_database">, gc_GeneratedUniqueV1Table));
	constexpr auto gc_GeneratedUniqueV2SchemaVersion = fg_SqlSchemaVersion(gc_Str<"generated_unique_0002">, fg_SqlDatabase(gc_Str<"generated_unique_database">, gc_GeneratedUniqueV2Table));
	constexpr auto gc_GeneratedUniqueV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_GeneratedUniqueV1SchemaVersion));
	constexpr auto gc_GeneratedUniqueSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_GeneratedUniqueV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_GeneratedUniqueV2SchemaVersion, fg_SqlRebuildTable(gc_Str<"generated_unique">))
		)
	;

	// The CHECK waits for an advisory lock, which lets a test hold the rebuild in the middle of copying the rows.
	constexpr auto gc_RebuildPauseTable = fg_SqlTable<CFkRetargetParentRow>
		(
			gc_Str<"rebuild_pause">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement))
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlCheck(gc_Str<"rebuild_pause_check">, gc_Str<"rebuild_pause_wait(id)">))
		)
	;
	constexpr auto gc_RebuildPauseV1SchemaVersion = fg_SqlSchemaVersion(gc_Str<"rebuild_pause_0001">, fg_SqlDatabase(gc_Str<"rebuild_pause_database">, gc_RebuildPauseTable));
	constexpr auto gc_RebuildPauseV2SchemaVersion = fg_SqlSchemaVersion(gc_Str<"rebuild_pause_0002">, fg_SqlDatabase(gc_Str<"rebuild_pause_database">, gc_RebuildPauseTable));
	constexpr auto gc_RebuildPauseV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RebuildPauseV1SchemaVersion));
	constexpr auto gc_RebuildPauseSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RebuildPauseV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RebuildPauseV2SchemaVersion, fg_SqlRebuildTable(gc_Str<"rebuild_pause">))
		)
	;

	// The migration drops between, which the CHECK uses unquoted, and the second version declares the column and the CHECK again.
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

	// The second version adds a CHECK, without a migration, under the name of a CHECK that raw SQL adds.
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

	// The second version renames the unique constraint on parent_id to the name that PostgreSQL gave the unique constraint of code.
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

	struct CReturningNarrowRow
	{
		int64 m_ID = 0;
		CStr m_Code;
		int8 m_Small = 0;
		CSqlDate m_Day;
		NTime::CTime m_At;
		TCSqlArray<CSqlDate> m_Days;
	};

	constexpr auto gc_ReturningNarrowTable = fg_SqlTable<CReturningNarrowRow>
		(
			gc_Str<"returning_narrow">
			, fg_SqlColumns
			(
				fg_SqlColumn(gc_Str<"id">, &CReturningNarrowRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(gc_Str<"code">, &CReturningNarrowRow::m_Code)
				, fg_SqlColumn(gc_Str<"small">, &CReturningNarrowRow::m_Small)
				, fg_SqlColumn(gc_Str<"day">, &CReturningNarrowRow::m_Day)
				, fg_SqlColumn(gc_Str<"at">, &CReturningNarrowRow::m_At)
				, fg_SqlColumn(gc_Str<"days">, &CReturningNarrowRow::m_Days)
			)
		)
	;
	constexpr auto gc_ReturningNarrowSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration
			(
				fg_SqlSchemaVersion(gc_Str<"returning_narrow_0001">, fg_SqlDatabase<ESqlDialect::mc_Postgres>(gc_Str<"returning_narrow_database">, gc_ReturningNarrowTable))
			)
		)
	;
	constexpr auto gc_DeleteReturningNarrowByCode = fg_SqlPreparedDelete(gc_ReturningNarrowTable).f_Where(fg_SqlParamEq<&CReturningNarrowRow::m_Code>());
	constexpr auto gc_UpdateReturningNarrowCodeByCode = fg_SqlPreparedUpdate(gc_ReturningNarrowTable)
		.f_Where(fg_SqlParamEq<&CReturningNarrowRow::m_Code>())
		.f_Set<&CReturningNarrowRow::m_Code>()
	;

	struct CUUIDValueRow
	{
		int64 m_ID = 0;
		NStorage::TCOptional<NCryptography::CUniversallyUniqueIdentifier> m_UUID;
	};

	constexpr auto gc_UUIDValueTable = fg_SqlTable<CUUIDValueRow>
		(
			gc_Str<"uuid_values">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CUUIDValueRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"uuid">, &CUUIDValueRow::m_UUID))
		)
	;
	constexpr auto gc_UUIDValueSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(fg_SqlSchemaVersion(gc_Str<"uuid_values_0001">, fg_SqlDatabase<ESqlDialect::mc_Postgres>(gc_Str<"uuid_values_database">, gc_UUIDValueTable)))
		)
	;
	constexpr auto gc_SelectUUIDValueMinMax = fg_SqlPreparedSelect(gc_UUIDValueTable)
		.f_Where(CSqlAllRowsPredicate{})
		.f_Select(fg_SqlMin<&CUUIDValueRow::m_UUID>(), fg_SqlMax<&CUUIDValueRow::m_UUID>())
	;

	using NMib::NSQL::NTest::NPostgresDatabase::CJsonValueRow;

	constexpr auto gc_JsonValueTable = fg_SqlTable<CJsonValueRow>
		(
			gc_Str<"json_values">
			, fg_SqlColumns
			(
				fg_SqlColumn(gc_Str<"id">, &CJsonValueRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(gc_Str<"json">, &CJsonValueRow::m_Json)
				, fg_SqlColumn(gc_Str<"jsonb">, &CJsonValueRow::m_Jsonb)
				, fg_SqlColumn(gc_Str<"jsonb_array">, &CJsonValueRow::m_JsonbArray)
			)
		)
	;
	constexpr auto gc_JsonValueSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(fg_SqlSchemaVersion(gc_Str<"json_values_0001">, fg_SqlDatabase<ESqlDialect::mc_Postgres>(gc_Str<"json_values_database">, gc_JsonValueTable)))
		)
	;
	constexpr auto gc_InsertJsonValue = fg_SqlPreparedInsert(gc_JsonValueTable);
	constexpr auto gc_SelectJsonValueByID = fg_SqlPreparedSelect(gc_JsonValueTable).f_Where(fg_SqlParamEq<&CJsonValueRow::m_ID>());

	TCFuture<umint> fg_CountRawStreamRows(CSqlRawStream _Stream)
	{
		umint nRows = 0;
		for (auto iBatch = co_await fg_Move(_Stream.m_Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
			nRows += (*iBatch).f_GetLen();

		co_return nRows;
	}

	// Returns the server's server_version_num, like 180000 for 18.0, so that tests of catalog behavior that a PostgreSQL version introduces skip older servers.
	TCFuture<int32> fg_PostgresServerVersionNum(TCActor<CPostgresClientActor> _Client)
	{
		auto Result = co_await _Client(&CPostgresClientActor::f_Execute, CStr("SELECT current_setting('server_version_num')::text"));
		if (Result.m_Rows.f_GetLen() != 1)
			co_return DMibErrorInstance("Reading server_version_num returned no row");

		co_return Result.m_Rows[0].m_Values[0].f_GetAsType<CStr>().f_ToIntExact(int32(0));
	}

	// Waits for a session to wait for a lock of pg_locks that matches _Condition, and fails when none does within ten seconds. PostgreSQL reports
	// no event when a session starts to wait, so the server checks pg_locks every millisecond within one statement.
	TCFuture<void> fg_PostgresWaitForUngrantedLock(TCActor<CPostgresClientActor> _Client, CStr _Condition)
	{
		co_await _Client
			(
				&CPostgresClientActor::f_Execute
				, "DO $$DECLARE Deadline timestamptz := clock_timestamp() + interval '10 seconds'; BEGIN "
				"WHILE NOT EXISTS (SELECT FROM pg_locks WHERE NOT granted AND {}) LOOP "
				"IF clock_timestamp() > Deadline THEN RAISE EXCEPTION 'No session waited for the lock'; END IF; "
				"PERFORM pg_sleep(0.001); "
				"END LOOP; END$$"_f
				<< _Condition
			)
			.f_Timeout(gc_Timeout + gc_Timeout, "Timed out waiting for a session to wait for a lock")
		;

		co_return {};
	}

	TCFuture<void> fg_ResetPostgresBackendTestSchema(TCActor<CPostgresClientActor> _Client)
	{
		NContainer::TCVector<CStr> TableNames;
		TableNames.f_InsertLast("people");
		TableNames.f_InsertLast("renamed_check_test");
		TableNames.f_InsertLast("changed_check_test");
		TableNames.f_InsertLast("keyword_check");
		TableNames.f_InsertLast("value_types");
		TableNames.f_InsertLast("nullable_types");
		TableNames.f_InsertLast("default_values");
		TableNames.f_InsertLast("conversion_failures");
		TableNames.f_InsertLast("users");
		TableNames.f_InsertLast("sessions");
		TableNames.f_InsertLast("user_roles");
		TableNames.f_InsertLast("legacy_sessions");
		TableNames.f_InsertLast("sessions_renamed");
		TableNames.f_InsertLast("legacy_constrained_sessions");
		TableNames.f_InsertLast("constrained_sessions_renamed");
		TableNames.f_InsertLast("required_column_test");
		TableNames.f_InsertLast("rebuild_test");
		TableNames.f_InsertLast("__mib_rebuild_old_rebuild_test");
		TableNames.f_InsertLast("narrow_keys");
		TableNames.f_InsertLast("generated_unique");
		TableNames.f_InsertLast("rebuild_pause");
		TableNames.f_InsertLast("__mib_rebuild_old_rebuild_pause");
		TableNames.f_InsertLast("untracked_check");
		TableNames.f_InsertLast("key_only");
		TableNames.f_InsertLast("backfill_test");
		TableNames.f_InsertLast("index_collision");
		TableNames.f_InsertLast("index_change");
		TableNames.f_InsertLast("rebuild_keep_child");
		TableNames.f_InsertLast("rebuild_keep_table_with_a_long_name_near_the_identifier_limit");
		TableNames.f_InsertLast("rebuild_keep_parent");
		TableNames.f_InsertLast("__mib_rebuild_old_rebuild_keep_parent");
		TableNames.f_InsertLast("rebuild_keep");
		TableNames.f_InsertLast("__mib_rebuild_old_rebuild_keep");
		TableNames.f_InsertLast("rebuild_rename_all");
		TableNames.f_InsertLast("__mib_rebuild_old_rebuild_rename_all");
		TableNames.f_InsertLast("renamed_index_child");
		TableNames.f_InsertLast("renamed_index_parent");
		TableNames.f_InsertLast("renamed_index_parent_renamed");
		TableNames.f_InsertLast("rebuild_fk_item");
		TableNames.f_InsertLast("rebuild_fk_category");
		TableNames.f_InsertLast("unique_add_migration");
		TableNames.f_InsertLast("gen_col_test");
		TableNames.f_InsertLast("gen_col_upsert");
		TableNames.f_InsertLast("gen_col_migrate");
		TableNames.f_InsertLast("__mib_rebuild_old_gen_col_migrate");
		TableNames.f_InsertLast("adopt_constraint");
		TableNames.f_InsertLast("add_default_expr");
		TableNames.f_InsertLast("__mib_rebuild_old_add_default_expr");
		TableNames.f_InsertLast("drop_constraint_test");
		TableNames.f_InsertLast("drop_add_test");
		TableNames.f_InsertLast("__mib_rebuild_old_drop_add_test");
		TableNames.f_InsertLast("drop_redeclare_test");
		TableNames.f_InsertLast("drop_key_redeclare_test");
		TableNames.f_InsertLast("adopt_existing");
		TableNames.f_InsertLast("adopt_later_marker");
		TableNames.f_InsertLast("adopt_parent_codes");
		TableNames.f_InsertLast("adopt_fk_child");
		TableNames.f_InsertLast("adopt_fk_parent");
		TableNames.f_InsertLast("excluded");
		TableNames.f_InsertLast("adopt_nullable");
		TableNames.f_InsertLast("adopt_nullable_parent");
		TableNames.f_InsertLast("adopt_partitioned");
		TableNames.f_InsertLast("adopt_collation");
		TableNames.f_InsertLast("same_shape_a");
		TableNames.f_InsertLast("same_shape_b");
		TableNames.f_InsertLast("fk_partitioned_child");
		TableNames.f_InsertLast("fk_raw_child");
		TableNames.f_InsertLast("fk_child");
		TableNames.f_InsertLast("fk_parent");
		TableNames.f_InsertLast("fk_other_parent");
		TableNames.f_InsertLast("rebuild_drop_redeclare");
		TableNames.f_InsertLast("__mib_rebuild_old_rebuild_drop_redeclare");
		TableNames.f_InsertLast("rebuild_omitted_drop");
		TableNames.f_InsertLast("__mib_rebuild_old_rebuild_omitted_drop");
		TableNames.f_InsertLast("rebuild_omitted_drop_moved");
		TableNames.f_InsertLast("untracked_unique");
		TableNames.f_InsertLast("rename_collision");
		TableNames.f_InsertLast("fk_widen_child");
		TableNames.f_InsertLast("fk_widen_parent");
		TableNames.f_InsertLast("self_ref");
		TableNames.f_InsertLast("indexed_people");
		TableNames.f_InsertLast("drop_later");
		TableNames.f_InsertLast("__mib_rebuild_old_drop_later");
		TableNames.f_InsertLast("fk_retarget_child");
		TableNames.f_InsertLast("fk_retarget_a");
		TableNames.f_InsertLast("__mib_rebuild_old_fk_retarget_a");
		TableNames.f_InsertLast("fk_retarget_b");
		TableNames.f_InsertLast("returning_narrow");
		TableNames.f_InsertLast("checked_values");
		TableNames.f_InsertLast("uuid_values");
		TableNames.f_InsertLast("json_values");
		TableNames.f_InsertLast("moved_key_accounts");
		TableNames.f_InsertLast("moved_key_profiles");
		TableNames.f_InsertLast("adopt_existing_child");
		TableNames.f_InsertLast("untracked_rebuild");
		TableNames.f_InsertLast("untracked_rebuild_marker");
		TableNames.f_InsertLast("schema_migrations");

		for (CStr const &TableName : TableNames)
			co_await _Client(&CPostgresClientActor::f_Execute, "DROP TABLE IF EXISTS \"{}\" CASCADE"_f << TableName);

		co_return {};
	}

	auto fg_PostgresBackendFactory(CPostgresConnectionSettings const &_Settings)
	{
		return [_Settings](ICSqlSchemaVersions const *_pSchemaVersions)
			{
				return fg_CreateDatabaseBackendPostgres(_pSchemaVersions, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings)});
			}
		;
	}

	struct CUntrackedObjectsCase
	{
		ch8 const *m_pName;
		ICSqlSchemaVersions const *m_pVersion1; // Applied before the setup, or null to adopt the tables that the setup creates.
		ICSqlSchemaVersions const *m_pSchemaVersions;
		ch8 const *m_rSetupSql[6];
		ch8 const *m_pCheckSql;
		ch8 const *m_pExpectedValue;
		ch8 const *m_pExpectedError;            // Null when the application succeeds.
		int32 m_MinimumServerVersion = 0;       // The server_version_num that the case needs, or 0 for every version.
	};

	constexpr ch8 const *gc_pCreateBigint = "CREATE TABLE adopt_existing (id bigint PRIMARY KEY, value text NOT NULL)";
	constexpr ch8 const *gc_pCreateInteger = "CREATE TABLE adopt_existing (id integer PRIMARY KEY, value text NOT NULL)";
	constexpr ch8 const *gc_pCreateSerial = "CREATE TABLE adopt_existing (id bigserial PRIMARY KEY, value text NOT NULL)";
	constexpr ch8 const *gc_pInsertSeed = "INSERT INTO adopt_existing (id, value) VALUES (1, 'seed')";
	// Parent 1 is stored first, so the backfill moves it to key 2 before parent 3 takes key 1.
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
				, "from a sequence with options that a new sequence doesn't have"
			}
			,
			{
				"Serial key whose sequence restarts at a value nothing has allocated"
				, nullptr
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions
				, {gc_pCreateSerial, "INSERT INTO adopt_existing (value) VALUES ('seed')", "ALTER SEQUENCE adopt_existing_id_seq RESTART WITH 1000", nullptr}
				, "SELECT nextval(pg_get_serial_sequence('adopt_existing', 'id'))::text AS value"
				, "1000"
				, "restarted at a value that nothing has allocated yet"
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
				, "that has comments, which the rebuild does not keep"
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
				, "that has the composite type of a typed table, which the rebuild does not keep: typed table of type adopt_existing_item"
			}
			,
			{
				"Table with a column option"
				, nullptr
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions
				, {gc_pCreateBigint, "ALTER TABLE adopt_existing ALTER COLUMN value SET (n_distinct = 5)", gc_pInsertSeed, nullptr}
				, "SELECT (attoptions @> ARRAY['n_distinct=5'])::text AS value FROM pg_attribute WHERE attrelid = 'adopt_existing'::regclass AND attname = 'value'"
				, "true"
				, "that has column storage or statistics settings, which the rebuild does not keep: settings of column value"
			}
			,
			{
				"Table with a NOT NULL constraint that is NO INHERIT"
				, nullptr
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions
				, {"CREATE TABLE adopt_existing (id bigint PRIMARY KEY, value text NOT NULL NO INHERIT)", gc_pInsertSeed, nullptr, nullptr}
				, "SELECT connoinherit::text AS value FROM pg_constraint WHERE conrelid = 'adopt_existing'::regclass AND conname = 'adopt_existing_value_not_null'"
				, "true"
				, "which the rebuild does not keep: constraint adopt_existing_value_not_null on table adopt_existing"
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
				, "which the rebuild does not keep: constraint fk_parent_name_not_null on table fk_parent"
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
				, "that has dependencies on extensions, which the rebuild does not keep: index adopt_existing_value depends on extension plpgsql"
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
				, "which the rebuild does not keep: trigger adopt_existing_upper on table adopt_existing depends on extension plpgsql"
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
				, "rebuilding a table that SQL outside the schema changed is not supported"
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
				, "which the rebuild does not keep: sequence fk_parent_"
			}
			,
			{
				"Version that adds a CHECK under the name of one that raw SQL added"
				, &gc_UntrackedCheckV1SchemaVersions
				, &gc_UntrackedCheckSchemaVersions
				, {"ALTER TABLE untracked_check ADD CONSTRAINT untracked_check_parent CHECK (parent_id BETWEEN 0 AND 3)", nullptr, nullptr, nullptr, nullptr, nullptr}
				, "SELECT (pg_get_constraintdef(oid) LIKE '%<= 3%')::text AS value FROM pg_constraint WHERE conname = 'untracked_check_parent'"
				, "true"
				, "has constraint 'untracked_check_parent' that the schema does not declare, and the schema version adds a CHECK of that name"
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
				, "to column 'adopt_existing.id' that the rebuild removes or whose type or collation it changes"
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
				, "that the rebuild of 'fk_parent' replaces with its declaration"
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
				, "whose referenced values the migration changes while a rebuild has detached the key"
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
				, "whose referenced values the migration changes while a rebuild has detached the key"
			}
			,
			{
				"Rebuild of a table before a backfill that changes the key that its foreign key references"
				, &gc_KeyBackfillV1SchemaVersions
				, &gc_KeyBackfillChildRebuildSchemaVersions
				, {gc_pInsertKeyBackfillParents, gc_pInsertKeyBackfillChild, nullptr, nullptr, nullptr, nullptr}
				, gc_pKeyBackfillChildParentSql
				, "a"
				, "whose referenced values the migration changes while a rebuild has detached the key"
			}
			,
			{
				"Rebuild of a table whose referenced generated column a later backfill changes through the column it uses"
				, &gc_GeneratedKeyBackfillV1SchemaVersions
				, &gc_GeneratedKeyBackfillParentRebuildSchemaVersions
				, {gc_pInsertGeneratedKeyBackfillParents, gc_pInsertGeneratedKeyBackfillChild, nullptr, nullptr, nullptr, nullptr}
				, gc_pGeneratedKeyBackfillChildParentSql
				, "a"
				, "whose referenced values the migration changes while a rebuild has detached the key"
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
				, "that the schema does not declare; the migration rebuilds the table after rebuilding the table it references"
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
				, "that the schema does not declare; the migration rebuilds the table after rebuilding the table it references"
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
				, "has constraint 'fk_child_parent_fk'"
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
				, "that the rebuild of 'fk_parent' replaces with its declaration"
			}
			,
			{
				"Declared foreign key of another table that the migration renames after the rebuild"
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions
				, &NMib::NSQL::NTest::NDatabaseBackend::gc_FkChildTableRenameAfterParentRebuildSchemaVersions
				, {"ALTER TABLE fk_child ALTER CONSTRAINT fk_child_parent_fk DEFERRABLE INITIALLY DEFERRED", nullptr, nullptr, nullptr, nullptr, nullptr}
				, "SELECT condeferrable::text AS value FROM pg_constraint WHERE conname = 'fk_child_parent_fk'"
				, "true"
				, "that the rebuild of 'fk_parent' replaces with its declaration"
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
				, "that the schema does not declare"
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

	TCFuture<void> fg_TestPostgresIntegrationBasics(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings)
	{
		auto CaptureScope = co_await g_CaptureExceptions;
		auto fCreateBackend = fg_PostgresBackendFactory(_Settings);

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Type capabilities") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions);
			CSqlDatabaseBackendCapabilities Capabilities = co_await Backend(&ICSqlDatabaseBackendActor::f_Capabilities);

			DMibExpect(Capabilities.m_bUUID, ==, true);
			DMibExpect(Capabilities.m_bDate, ==, true);
			DMibExpect(Capabilities.m_bTimeOfDay, ==, true);
			DMibExpect(Capabilities.m_bTimestamp, ==, true);
			DMibExpect(Capabilities.m_bTimestampTz, ==, true);
			DMibExpect(Capabilities.m_bInterval, ==, true);
			DMibExpect(Capabilities.m_bJSON, ==, true);
			DMibExpect(Capabilities.m_bJSONB, ==, true);
			DMibExpect(Capabilities.m_bArrays, ==, true);
			DMibExpect(Capabilities.m_bUnrecognizedBackend, ==, true);
			DMibExpect(Capabilities.m_bNumberedPlaceholders, ==, true);

			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_UUID), ==, true);
			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_Json), ==, true);
			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_Array_Integer32), ==, true);
			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_Array_UUID), ==, true);
			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_UnrecognizedBackend), ==, true);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Basic typed database") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabase(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Transaction finish rejects queued operations") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			// The transaction waits for the advisory lock that the other session holds, so the commit stays queued until the test releases it.
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("SELECT pg_advisory_lock(7316002)"));

			auto Transaction = co_await Database.f_BeginTransaction();
			auto BlockingQuery = Transaction.f_QueryRaw(NStr::CStr("SELECT pg_advisory_xact_lock(7316002)"));
			auto Commit = Transaction.f_Commit();
			auto InsertAfterCommit = co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-queued-after-commit@example.com")).f_Wrap();

			DMibExpect(bool(InsertAfterCommit), ==, false);

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("SELECT pg_advisory_unlock(7316002)"));
			co_await fg_Move(BlockingQuery);
			co_await fg_Move(Commit);

			DMibExpect(co_await Database.template f_Exists<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("postgres-queued-after-commit@example.com")), ==, false);

			co_return {};
		};

		DMibTestCategory("Raw SQL failing in a read transaction keeps its error") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto Transaction = co_await Database.f_BeginReadTransaction();
			auto Result = co_await Transaction.f_QueryRaw(NStr::CStr("SELECT 1 / 0")).f_Wrap();
			DMibExpect(bool(Result), ==, false);
			if (!Result)
				DMibExpect(Result.f_GetExceptionStr().f_Find("division by zero"), >=, 0);

			co_await Transaction.f_Rollback();

			co_return {};
		};

		DMibTestCategory("Empty bulk insert on a cold connection keeps the transaction usable") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			// Preparing the insert fails while the table is renamed, which would abort the transaction.
			auto Transaction = co_await Database.f_BeginTransaction();
			co_await Transaction.f_ExecuteRaw(NStr::CStr("ALTER TABLE profiles RENAME TO profiles_hidden"));

			umint nInserted = co_await Transaction.template f_InsertMany<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertProfile>
				(
					NMib::NSQL::NTest::NDatabaseBackend::fg_VectorAsBatchGenerator(TCVector<NMib::NSQL::NTest::NDatabaseBackend::CProfileRow>())
				)
			;
			DMibExpect(nInserted, ==, umint(0));

			auto Result = co_await Transaction.f_QueryRaw(NStr::CStr("SELECT 1 AS value")).f_Wrap();
			DMibExpect(bool(Result), ==, true);

			co_await Transaction.f_Rollback();

			co_return {};
		};

		DMibTestCategory("Aliased selects on different connections are not conflated") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			// Keeping the first transaction open forces the second to use another pooled connection.
			auto Row = NMib::NSQL::NTest::NDatabaseBackend::fg_TestValueTypesRow("alias-reuse-xconn@example.com");
			Row.m_Int32 = 7;
			Row.m_Int16 = 35;
			co_await Database.template f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertValueTypes>(fg_TempCopy(Row));

			int64 Expected = int64(Row.m_Int32) + int64(Row.m_Int16);

			auto FirstTransaction = co_await Database.f_BeginReadTransaction();
			auto FirstRow = co_await FirstTransaction.template f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectAliasReuseFirst>(NStr::CStr("alias-reuse-xconn@example.com"));
			DMibExpect(FirstRow.m_First, ==, Expected);
			DMibExpect(FirstRow.m_Second, ==, int64(-1));

			auto SecondTransaction = co_await Database.f_BeginReadTransaction();
			auto SecondRow = co_await SecondTransaction.template f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectAliasReuseSecond>(NStr::CStr("alias-reuse-xconn@example.com"));
			DMibExpect(SecondRow.m_Second, ==, Expected);
			DMibExpect(SecondRow.m_First, ==, int64(-1));

			auto SecondRowAgain = co_await SecondTransaction.template f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectAliasReuseSecond>(NStr::CStr("alias-reuse-xconn@example.com"));
			DMibExpect(SecondRowAgain.m_Second, ==, Expected);
			DMibExpect(SecondRowAgain.m_First, ==, int64(-1));

			co_await FirstTransaction.f_Commit();
			co_await SecondTransaction.f_Commit();

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("MIN and MAX of a UUID member") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&gc_UUIDValueSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto Empty = co_await Database.f_QueryOne<gc_SelectUUIDValueMinMax>();
			DMibExpect(bool(fg_Get<0>(Empty)), ==, false);
			DMibExpect(bool(fg_Get<1>(Empty)), ==, false);

			co_await Database.f_ExecuteRaw
				(
					CStr
					(
						"INSERT INTO uuid_values (id, uuid) VALUES (1, '7fffffff-0000-0000-0000-000000000000'), "
						"(2, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'), (3, '00000000-0000-0000-0000-0000000000ff')"
					)
				)
			;

			auto MinMax = co_await Database.f_QueryOne<gc_SelectUUIDValueMinMax>();
			DMibAssertTrue(bool(fg_Get<0>(MinMax)));
			DMibExpect(*fg_Get<0>(MinMax), ==, NCryptography::CUniversallyUniqueIdentifier(0x00000000u, 0x0000, 0x0000, 0x0000, constant_uint64(0x0000000000ff)));
			DMibAssertTrue(bool(fg_Get<1>(MinMax)));
			DMibExpect(*fg_Get<1>(MinMax), ==, NCryptography::CUniversallyUniqueIdentifier(0xA0EEBC99u, 0x9C0B, 0x4EF8, 0xBB6D, constant_uint64(0x6BB9BD380A11)));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("JSON whole-number floats that JSONB prints as integers") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&gc_JsonValueSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			struct CValue
			{
				CStr m_Name;
				fp64 m_Value;
			};

			CValue const WholeNumbers[] =
				{
					{"HundredThousand", fp64(1e5)}
					, {"NegativeTwoMillion", fp64(-2e6)}
					, {"FifteenBillion", fp64(1.5e10)}
					, {"FiveQuintillion", fp64(5e18)}
					, {"WholeFixed", fp64(12000.0)}
				}
			;

			CValue const Floats[] =
				{
					{"AboveInt64", fp64(1e19)}
					, {"Large", fp64(1e20)}
					, {"NegativeLarge", fp64(-1e20)}
					, {"Huge", fp64(1e300)}
					, {"Fraction", fp64(0.125)}
					, {"Small", fp64(1.5e-7)}
				}
			;

			NEncoding::CJsonSorted Numbers(NEncoding::EJsonType_Object);
			for (auto const &Value : WholeNumbers)
				Numbers[Value.m_Name] = Value.m_Value;
			for (auto const &Value : Floats)
				Numbers[Value.m_Name] = Value.m_Value;
			Numbers["MaxInt64"] = TCLimitsInt<int64>::mc_Max;
			Numbers["Exponent text"] = "1e5";
			Numbers["Escaped text"] = "\\\"1e5\\";

			NEncoding::CJsonOrdered OrderedNumbers(NEncoding::EJsonType_Object);
			OrderedNumbers["Large"] = fp64(1e20);
			OrderedNumbers["HundredThousand"] = fp64(1e5);

			CJsonValueRow Expected{.m_ID = 1, .m_Json = OrderedNumbers, .m_Jsonb = Numbers};
			Expected.m_JsonbArray.m_Values.f_Insert(Numbers);
			co_await Database.f_Insert<gc_InsertJsonValue>(fg_TempCopy(Expected));

			CSqlRawResult JsonbText = co_await Database.f_QueryRaw
				(
					CStr
					(
						"SELECT (jsonb->'Large')::text, (jsonb->'HundredThousand')::text, (jsonb->'Exponent text')::text, (json->'HundredThousand')::text "
						"FROM json_values"
					)
				)
			;
			DMibExpect(JsonbText.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("100000000000000000000"));
			DMibExpect(JsonbText.m_Rows[0].m_Values[1].f_GetAsType<CStr>(), ==, CStr("100000"));
			DMibExpect(JsonbText.m_Rows[0].m_Values[2].f_GetAsType<CStr>(), ==, CStr("\"1e5\""));
			DMibExpect(JsonbText.m_Rows[0].m_Values[3].f_GetAsType<CStr>(), ==, CStr("1e5"));

			auto Actual = co_await Database.f_QueryOne<gc_SelectJsonValueByID>(int64(1));
			DMibExpect(Actual.m_Json["HundredThousand"].f_IsFloat(), ==, true);
			DMibExpect(Actual.m_Json, ==, Expected.m_Json);
			DMibAssert(Actual.m_JsonbArray.m_Values.f_GetLen(), ==, umint(1));

			auto fCheck = [&](CStr const &_Column, NEncoding::CJsonSorted const &_Json)
				{
					DMibTestPath(_Column);
					for (auto const &Value : WholeNumbers)
					{
						DMibTestPath(Value.m_Name);
						auto const *pMember = _Json.f_GetMember(Value.m_Name);
						DMibAssertTrue(pMember && (pMember->f_IsInteger() || pMember->f_IsFloat()));
						fp64 ReadValue = pMember->f_IsInteger() ? fp64(pMember->f_Integer()) : pMember->f_Float();
						DMibExpect(fg_BitCast<uint64>(ReadValue), ==, fg_BitCast<uint64>(Value.m_Value));
					}

					for (auto const &Value : Floats)
					{
						DMibTestPath(Value.m_Name);
						auto const *pMember = _Json.f_GetMember(Value.m_Name);
						DMibAssertTrue(pMember && pMember->f_IsFloat());
						DMibExpect(fg_BitCast<uint64>(pMember->f_Float()), ==, fg_BitCast<uint64>(Value.m_Value));
					}

					for (CStr const &Name : {CStr("MaxInt64"), CStr("Exponent text"), CStr("Escaped text")})
					{
						DMibTestPath(Name);
						auto const *pMember = _Json.f_GetMember(Name);
						DMibAssertTrue(pMember);
						DMibExpect(*pMember, ==, *Numbers.f_GetMember(Name));
					}
				}
			;

			fCheck("jsonb", Actual.m_Jsonb);
			fCheck("jsonb[]", *Actual.m_JsonbArray.m_Values[0]);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("JSON floats that need 17 significant digits read back exactly") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&gc_JsonValueSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			struct CValue
			{
				CStr m_Name;
				fp64 m_Value;
			};

			CValue const Values[] =
				{
					{"Max", fp64::fs_LimitMax()}
					, {"NegativeMax", -fp64::fs_LimitMax()}
					, {"TenthPlusFifth", fp64(0.1) + fp64(0.2)}
					, {"SeventeenDigits", fp64(1.2345678901234567)}
					, {"Third", fp64(1.0 / 3.0)}
					, {"LargeSeventeenDigits", fp64(1.2345678901234567e200)}
					, {"SmallSeventeenDigits", fp64(1.2345678901234567e-200)}
					, {"MinNormal", fp64(2.2250738585072014e-308)}
					, {"MinDenormal", fp64(4.9406564584124654e-324)}
				}
			;

			NEncoding::CJsonSorted Numbers(NEncoding::EJsonType_Object);
			NEncoding::CJsonOrdered OrderedNumbers(NEncoding::EJsonType_Object);
			for (auto const &Value : Values)
			{
				Numbers[Value.m_Name] = Value.m_Value;
				OrderedNumbers[Value.m_Name] = Value.m_Value;
			}

			CJsonValueRow Expected{.m_ID = 1, .m_Json = OrderedNumbers, .m_Jsonb = Numbers};
			Expected.m_JsonbArray.m_Values.f_Insert(Numbers);
			co_await Database.f_Insert<gc_InsertJsonValue>(fg_TempCopy(Expected));

			CSqlRawResult Text = co_await Database.f_QueryRaw(CStr("SELECT (jsonb->'TenthPlusFifth')::text, (json->'TenthPlusFifth')::text FROM json_values"));
			DMibExpect(Text.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("0.30000000000000004"));
			DMibExpect(Text.m_Rows[0].m_Values[1].f_GetAsType<CStr>(), ==, CStr("0.30000000000000004"));

			auto Actual = co_await Database.f_QueryOne<gc_SelectJsonValueByID>(int64(1));
			DMibAssert(Actual.m_JsonbArray.m_Values.f_GetLen(), ==, umint(1));

			auto fCheck = [&](CStr const &_Column, auto const &_Json)
				{
					DMibTestPath(_Column);
					for (auto const &Value : Values)
					{
						DMibTestPath(Value.m_Name);
						auto const *pMember = _Json.f_GetMember(Value.m_Name);
						DMibAssertTrue(pMember && pMember->f_IsFloat());
						DMibExpect(fg_BitCast<uint64>(pMember->f_Float()), ==, fg_BitCast<uint64>(Value.m_Value));
					}
				}
			;

			fCheck("json", Actual.m_Json);
			fCheck("jsonb", Actual.m_Jsonb);
			fCheck("jsonb[]", *Actual.m_JsonbArray.m_Values[0]);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Mutation returning a value whose mapped conversion throws fails the operation") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_CheckedSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			co_await Database.f_ExecuteRaw(CStr("INSERT INTO checked_values (id, version, value) VALUES (1, 1, -5)"));

			CStr Error = co_await NMib::NSQL::NTest::NDatabaseBackend::fg_CallOnOtherActor
				(
					[Database]() mutable -> TCFuture<CStr>
					{
						auto Result = co_await Database.template f_UpdateReturning
							<
								&NMib::NSQL::NTest::NDatabaseBackend::CCheckedRow::m_Value
								, NMib::NSQL::NTest::NDatabaseBackend::gc_UpdateCheckedVersionByID
							>
							(int64(2), NMib::NSQL::NTest::NDatabaseBackend::CCheckedValue{.m_Value = 1}).f_Wrap()
						;
						co_return Result ? CStr() : Result.f_GetExceptionStr();
					}
				)
			;
			DMibExpect(Error, ==, CStr("Stored checked value is out of range"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Same-shaped tables keep separate prepared statements") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseSameShapedTablePreparedCache(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Upsert into a table named excluded") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseUpsertIntoTableNamedExcluded(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Transaction scope that handled a failed statement rolls back to its savepoint") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto Transaction = co_await Database.f_BeginTransaction();
			co_await Transaction.f_ExecuteRaw(CStr("INSERT INTO people (id, email) VALUES (1001, 'scope-release-before@example.com')"));

			auto ScopeResult = co_await Transaction.f_WithTransaction
				(
					[](CSqlTransaction _Transaction) -> TCFuture<void>
					{
						co_await _Transaction.f_ExecuteRaw(CStr("INSERT INTO people (id, email) VALUES (1002, 'scope-release-inside@example.com')"));

						auto DuplicateResult = co_await _Transaction.f_ExecuteRaw(CStr("INSERT INTO people (id, email) VALUES (1001, 'scope-release-duplicate@example.com')")).f_Wrap();
						DMibExpect(bool(DuplicateResult), ==, false);

						co_return {};
					}
				)
				.f_Wrap()
			;
			DMibExpect(bool(ScopeResult), ==, false);

			co_await Transaction.f_ExecuteRaw(CStr("INSERT INTO people (id, email) VALUES (1003, 'scope-release-after@example.com')"));
			co_await Transaction.f_Commit();

			CSqlRawResult People = co_await Database.f_QueryRaw(CStr("SELECT id FROM people WHERE id IN (1001, 1002, 1003) ORDER BY id"));
			DMibAssert(People.m_Rows.f_GetLen(), ==, umint(2));
			DMibExpect(People.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1001));
			DMibExpect(People.m_Rows[1].m_Values[0].f_GetAsType<int64>(), ==, int64(1003));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Returned value outside its field's range or infinite fails the mutation") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&gc_ReturningNarrowSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			// The SQL SMALLINT can hold a value that the mapped int8 field cannot.
			co_await Database.f_ExecuteRaw
				(
					CStr
					(
						"INSERT INTO returning_narrow (code, small, day, at, days) VALUES "
						"('wide', 200, '2020-01-01', '2020-01-01 00:00:00+00', '{2020-01-01}'), "
						"('narrow', 5, '2020-01-02', '2020-01-02 00:00:00+00', '{2020-01-02}'), "
						"('infinite_day', 1, 'infinity', '2020-01-03 00:00:00+00', '{2020-01-03}'), "
						"('infinite_at', 1, '2020-01-04', '-infinity', '{2020-01-04}'), "
						"('infinite_days', 1, '2020-01-05', '2020-01-05 00:00:00+00', '{2020-01-05,infinity}')"
					)
				)
			;

			{
				DMibTestPath("Standalone");

				auto DeleteResult = co_await Database.template f_DeleteReturning<&CReturningNarrowRow::m_Small, gc_DeleteReturningNarrowByCode>(CStr("wide")).f_Wrap();
				DMibExpect(bool(DeleteResult), ==, false);

				auto UpdateResult = co_await Database.template f_UpdateReturning<&CReturningNarrowRow::m_Small, gc_UpdateReturningNarrowCodeByCode>(CStr("wide-updated"), CStr("wide"))
					.f_Wrap()
				;
				DMibExpect(bool(UpdateResult), ==, false);

				CSqlRawResult Codes = co_await Database.f_QueryRaw(CStr("SELECT code FROM returning_narrow WHERE small = 200"));
				DMibAssert(Codes.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Codes.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("wide"));
			}

			{
				DMibTestPath("In a transaction");

				auto Transaction = co_await Database.f_BeginTransaction();
				auto DeleteResult = co_await Transaction.template f_DeleteReturning<&CReturningNarrowRow::m_Small, gc_DeleteReturningNarrowByCode>(CStr("wide")).f_Wrap();
				DMibExpect(bool(DeleteResult), ==, false);
				co_await Transaction.f_Rollback();

				CSqlRawResult Count = co_await Database.f_QueryRaw(CStr("SELECT count(*) FROM returning_narrow WHERE code = 'wide'"));
				DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));
			}

			{
				DMibTestPath("Infinite");

				auto DayResult = co_await Database.template f_DeleteReturning<&CReturningNarrowRow::m_Day, gc_DeleteReturningNarrowByCode>(CStr("infinite_day")).f_Wrap();
				DMibExpect(bool(DayResult), ==, false);

				auto AtResult = co_await Database.template f_DeleteReturning<&CReturningNarrowRow::m_At, gc_DeleteReturningNarrowByCode>(CStr("infinite_at")).f_Wrap();
				DMibExpect(bool(AtResult), ==, false);

				auto DaysResult = co_await Database.template f_DeleteReturning<&CReturningNarrowRow::m_Days, gc_DeleteReturningNarrowByCode>(CStr("infinite_days")).f_Wrap();
				DMibExpect(bool(DaysResult), ==, false);

				CSqlRawResult Count = co_await Database.f_QueryRaw(CStr("SELECT count(*) FROM returning_narrow WHERE code LIKE 'infinite%'"));
				DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(3));
			}

			CSqlDate Day = co_await Database.template f_UpdateReturning<&CReturningNarrowRow::m_Day, gc_UpdateReturningNarrowCodeByCode>(CStr("narrow"), CStr("narrow"));
			DMibExpect(Day.m_Time, ==, NTime::CTimeConvert::fs_CreateTime(2020, 1, 2));

			NTime::CTime At = co_await Database.template f_UpdateReturning<&CReturningNarrowRow::m_At, gc_UpdateReturningNarrowCodeByCode>(CStr("narrow"), CStr("narrow"));
			DMibExpect(At, ==, NTime::CTimeConvert::fs_CreateTime(2020, 1, 2));

			TCSqlArray<CSqlDate> Days = co_await Database.template f_UpdateReturning<&CReturningNarrowRow::m_Days, gc_UpdateReturningNarrowCodeByCode>(CStr("narrow"), CStr("narrow"));
			DMibAssert(Days.m_Values.f_GetLen(), ==, umint(1));
			DMibExpect((*Days.m_Values[0]).m_Time, ==, NTime::CTimeConvert::fs_CreateTime(2020, 1, 2));

			int8 Small = co_await Database.template f_DeleteReturning<&CReturningNarrowRow::m_Small, gc_DeleteReturningNarrowByCode>(CStr("narrow"));
			DMibExpect(Small, ==, int8(5));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Abandoned select stream") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			for (uint64 iIteration = 0; iIteration < 129; ++iIteration)
			{
				NMib::NSQL::NTest::NDatabaseBackend::CPersonRow Person;
				Person.m_Email = "abandoned-stream@example.com";
				co_await Database.f_Insert(NMib::NSQL::NTest::NDatabaseBackend::gc_PersonTable, fg_Move(Person));
			}

			{
				auto Rows = Database.f_Query<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("abandoned-stream@example.com"));
				auto iBatch = co_await fg_Move(Rows).f_GetSimpleIterator();
				DMibExpect(bool(iBatch), ==, true);
			}

			NMib::NSQL::NTest::NDatabaseBackend::CPersonRow Person;
			Person.m_Email = "after-abandoned-stream@example.com";
			co_await Database.f_Insert(NMib::NSQL::NTest::NDatabaseBackend::gc_PersonTable, fg_Move(Person));

			auto Rows = Database.f_Query<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("after-abandoned-stream@example.com"));
			umint nRows = 0;
			for (auto iBatch = co_await fg_Move(Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
			{
				for (auto const &pRow : *iBatch)
				{
					++nRows;
					DMibExpect(pRow->m_Data.m_Email, ==, NStr::CStr("after-abandoned-stream@example.com"));
				}
			}

			DMibExpect(nRows, ==, umint(1));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("PostgreSQL parity") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			co_await NMib::NSQL::NTest::NPostgresDatabase::fg_RunPostgresParityTests(fg_Move(Database));

			co_return {};
		};

		co_return {};
	}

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

			// The restore replays the key under its previous name and the additive pass renames it, so the child has one key.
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
							"PostgreSQL table 'fk_child' has constraint 'fk_child_parent_fk', which differs from the foreign key that the schema version declares"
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
						"PostgreSQL table 'rename_collision' has constraint 'rename_collision_code_key', which is not the constraint 'rename_collision_parent_key'"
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

	TCFuture<void> fg_TestPostgresIntegrationAdoption(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings)
	{
		auto CaptureScope = co_await g_CaptureExceptions;
		auto fCreateBackend = fg_PostgresBackendFactory(_Settings);

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adopt existing table adds missing constraint") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseAdoptExistingTableConstraint(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adopt existing table enforces a column constraint") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseAdoptExistingColumnConstraint(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Existing untracked table is adopted") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseAdoptUntrackedExistingTable(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption rejects undeclared constraints") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseAdoptRejectsUndeclaredConstraints(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption keeps foreign key behavior") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseAdoptKeepsForeignKeyBehavior(fCreateBackend, true);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adopting a parent keeps the foreign key of a tracked child") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseAdoptParentKeepsTrackedChildForeignKey(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("View named like a declared table is rejected") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseRejectsViewNamedLikeTable(fCreateBackend);

			co_return {};
		};

		co_return {};
	}

	TCFuture<void> fg_TestPostgresIntegrationAdoptionRefusals(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings)
	{
		auto CaptureScope = co_await g_CaptureExceptions;
		auto fCreateBackend = fg_PostgresBackendFactory(_Settings);

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption keeps NULL uniqueness, collations and foreign key targets") -> TCFuture<void>
		{
			struct CAdoptionCase
			{
				ch8 const *m_pName;
				ch8 const *m_pCreateSql;
				ch8 const *m_pExtraSql;        // Optional SQL to run after table creation.
				ch8 const *m_pExpectedInError; // Holds the expected substring of the adoption error. A null pointer means adoption should succeed.
			};

			static constexpr CAdoptionCase c_Cases[] =
				{
					{
						"Declared shape"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY, code text, parent_code text NOT NULL REFERENCES adopt_nullable_parent (code))"
						, nullptr
						, nullptr
					}
					,
					{
						"Unique constraint with NULLS NOT DISTINCT"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY, code text, parent_code text NOT NULL REFERENCES adopt_nullable_parent (code), "
						"CONSTRAINT adopt_nullable_code_key UNIQUE NULLS NOT DISTINCT (code))"
						, nullptr
						, "NULLS NOT DISTINCT"
					}
					,
					{
						"Same-named unique index"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY, code text, parent_code text NOT NULL REFERENCES adopt_nullable_parent (code))"
						, "CREATE UNIQUE INDEX adopt_nullable_code ON adopt_nullable (code)"
						, nullptr
					}
					,
					{
						"Same-named unique index with NULLS NOT DISTINCT"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY, code text, parent_code text NOT NULL REFERENCES adopt_nullable_parent (code))"
						, "CREATE UNIQUE INDEX adopt_nullable_code ON adopt_nullable (code) NULLS NOT DISTINCT"
						, "NULLS NOT DISTINCT"
					}
					,
					{
						"Deferrable primary key"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY DEFERRABLE, code text, parent_code text NOT NULL REFERENCES adopt_nullable_parent (code))"
						, nullptr
						, "DEFERRABLE"
					}
					,
					{
						"Deferred unique constraint replaced by a declared unique index"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY, code text, parent_code text NOT NULL REFERENCES adopt_nullable_parent (code), "
						"CONSTRAINT adopt_nullable_code_key UNIQUE (code) DEFERRABLE INITIALLY DEFERRED)"
						, nullptr
						, "DEFERRABLE"
					}
					,
					{
						"Unique key in a nondeterministic collation"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY, code text COLLATE adopt_case_insensitive UNIQUE, "
						"parent_code text NOT NULL REFERENCES adopt_nullable_parent (code))"
						, nullptr
						, "UNIQUE (code)"
					}
					,
					{
						"Column in a nondeterministic collation"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY, code text COLLATE adopt_case_insensitive, "
						"parent_code text NOT NULL REFERENCES adopt_nullable_parent (code))"
						, nullptr
						, "collation 'adopt_case_insensitive'"
					}
					,
					{
						"Same-named unique index with another operator class"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY, code text, parent_code text NOT NULL REFERENCES adopt_nullable_parent (code))"
						, "CREATE UNIQUE INDEX adopt_nullable_code ON adopt_nullable (code text_pattern_ops)"
						, "text_pattern_ops"
					}
					,
					{
						"Foreign key to a same-named table in another schema"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY, code text, parent_code text NOT NULL REFERENCES adopt_other.adopt_nullable_parent (code))"
						, nullptr
						, "adopt_other"
					}
				}
			;

			for (auto const &Case : c_Cases)
			{
				DMibTestPath(NStr::CStr(Case.m_pName));

				{
					CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptNullableSchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ApplySchema();

					co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE adopt_nullable"));
					co_await Database.f_ExecuteRaw(NStr::CStr("CREATE COLLATION IF NOT EXISTS adopt_case_insensitive (provider = icu, locale = 'und-u-ks-level2', deterministic = false)"));
					co_await Database.f_ExecuteRaw(NStr::CStr("CREATE SCHEMA IF NOT EXISTS adopt_other"));
					co_await Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE IF NOT EXISTS adopt_other.adopt_nullable_parent (code text PRIMARY KEY)"));
					co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_other.adopt_nullable_parent (code) VALUES ('seed') ON CONFLICT DO NOTHING"));
					co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_nullable_parent (code) VALUES ('seed') ON CONFLICT DO NOTHING"));
					co_await Database.f_ExecuteRaw(NStr::CStr(Case.m_pCreateSql));
					if (Case.m_pExtraSql)
						co_await Database.f_ExecuteRaw(NStr::CStr(Case.m_pExtraSql));
					co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_nullable (id, code, parent_code) VALUES (1, NULL, 'seed')"));
					co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
				}

				CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptNullableSchemaVersions));
				co_await Database.f_Open();

				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				if (Case.m_pExpectedInError)
				{
					DMibExpect(bool(ApplyResult), ==, false);
					if (!ApplyResult)
					{
						NStr::CStr Error = ApplyResult.f_GetExceptionStr();
						DMibExpect(Error.f_Find("does not declare") >= aint(0), ==, true);
						DMibExpect(Error.f_Find(Case.m_pExpectedInError) >= aint(0), ==, true);
					}
				}
				else
					DMibExpect(bool(ApplyResult), ==, true);

				auto Count = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM adopt_nullable"));
				DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

				co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE adopt_nullable"));
				co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
			}

			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("DROP SCHEMA IF EXISTS adopt_other CASCADE"));
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("DROP COLLATION IF EXISTS adopt_case_insensitive"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption refuses to rebuild a partition") -> TCFuture<void>
		{
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("CREATE TABLE adopt_partitioned (id bigint NOT NULL, value text NOT NULL) PARTITION BY RANGE (id)"));
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("CREATE TABLE adopt_existing PARTITION OF adopt_partitioned FOR VALUES FROM (0) TO (100)"));
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("INSERT INTO adopt_partitioned (id, value) VALUES (1, 'seed')"));

			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions));
			co_await Database.f_Open();

			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("a partition") >= aint(0), ==, true);

			auto Count = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM adopt_partitioned"));
			DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestCategory("Adoption refuses a column type that converts values") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pCreateSql;
				ch8 const *m_pInsertSql;
				ch8 const *m_pExpectedValue;
				bool m_bAdopted;
			};

			static constexpr CCase c_Cases[] =
				{
					{
						"CREATE TABLE adopt_existing (id numeric PRIMARY KEY, value text NOT NULL)"
						, "INSERT INTO adopt_existing (id, value) VALUES (12.75, 'seed')"
						, "12.75:seed"
						, false
					}
					,
					{
						"CREATE TABLE adopt_existing (id integer PRIMARY KEY, value varchar(20) NOT NULL)"
						, "INSERT INTO adopt_existing (id, value) VALUES (7, 'seed')"
						, "7:seed"
						, true
					}
				}
			;

			for (auto const &Case : c_Cases)
			{
				DMibTestPath(NStr::CStr(Case.m_pCreateSql));

				co_await fg_ResetPostgresBackendTestSchema(_Client);
				co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr(Case.m_pCreateSql));
				co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr(Case.m_pInsertSql));

				CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions));
				co_await Database.f_Open();

				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, Case.m_bAdopted);
				if (!ApplyResult && !Case.m_bAdopted)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("would convert its values") >= aint(0), ==, true);

				auto Value = co_await Database.f_QueryRaw(NStr::CStr("SELECT id::text || ':' || value AS value FROM adopt_existing"));
				DMibAssert(Value.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Value.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, NStr::CStr(Case.m_pExpectedValue));
			}

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption refuses to drop the sequence of a serial key") -> TCFuture<void>
		{
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("CREATE TABLE adopt_serial (id BIGSERIAL PRIMARY KEY)"));
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("INSERT INTO adopt_serial DEFAULT VALUES"));

			CSqlDatabaseClient Database(fCreateBackend(&gc_AdoptSerialSchemaVersions));
			co_await Database.f_Open();

			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("from a sequence") >= aint(0), ==, true);

			co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_serial DEFAULT VALUES"));
			auto Count = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM adopt_serial"));
			DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption refuses to turn an identity key into a serial key") -> TCFuture<void>
		{
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("CREATE TABLE adopt_identity (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY)"));
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("INSERT INTO adopt_identity DEFAULT VALUES"));

			CSqlDatabaseClient Database(fCreateBackend(&gc_AdoptIdentitySchemaVersions));
			co_await Database.f_Open();

			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("identity column") >= aint(0), ==, true);

			auto ExplicitResult = co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_identity (id) VALUES (100)")).f_Wrap();
			DMibExpect(bool(ExplicitResult), ==, false);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption refuses a generated column of another type") -> TCFuture<void>
		{
			{
				CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_GenColV1SchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				co_await Database.f_ExecuteRaw(CStr("DROP TABLE gen_col_test"));
				co_await Database.f_ExecuteRaw
					(
						CStr("CREATE TABLE gen_col_test (id INTEGER PRIMARY KEY, value TEXT NOT NULL, value_lower character(5) GENERATED ALWAYS AS (lower(value)) STORED)")
					)
				;
				co_await Database.f_ExecuteRaw(CStr("INSERT INTO gen_col_test (id, value) VALUES (1, 'ABC')"));
				co_await Database.f_ExecuteRaw(CStr("DELETE FROM schema_migrations"));
			}

			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_GenColV1SchemaVersions));
			co_await Database.f_Open();
			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("would convert"), >=, aint(0));

			CSqlRawResult Types = co_await Database.f_QueryRaw
				(
					CStr("SELECT format_type(atttypid, atttypmod)::text FROM pg_attribute WHERE attrelid = 'gen_col_test'::regclass AND attname = 'value_lower'")
				)
			;
			DMibAssert(Types.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Types.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("character(5)"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption refuses a VIRTUAL generated column") -> TCFuture<void>
		{
			// PostgreSQL 18 adds VIRTUAL generated columns.
			if (co_await fg_PostgresServerVersionNum(_Client) < 180000)
				co_return {};

			{
				CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_GenColV1SchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				co_await Database.f_ExecuteRaw(CStr("DROP TABLE gen_col_test"));
				co_await Database.f_ExecuteRaw(CStr("CREATE TABLE gen_col_test (id INTEGER PRIMARY KEY, value TEXT NOT NULL, value_lower TEXT GENERATED ALWAYS AS (lower(value)) VIRTUAL)"));
				co_await Database.f_ExecuteRaw(CStr("INSERT INTO gen_col_test (id, value) VALUES (1, 'ABC')"));
				co_await Database.f_ExecuteRaw(CStr("DELETE FROM schema_migrations"));
			}

			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_GenColV1SchemaVersions));
			co_await Database.f_Open();
			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("computes generated column 'value_lower' when it is read (VIRTUAL)"), >=, aint(0));

			CSqlRawResult Generated = co_await Database.f_QueryRaw
				(
					CStr("SELECT attgenerated::text AS value FROM pg_attribute WHERE attrelid = 'gen_col_test'::regclass AND attname = 'value_lower'")
				)
			;
			DMibAssert(Generated.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Generated.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("v"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption refuses a collation change that a generated column or CHECK uses") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pName;
				ch8 const *m_pCreateSql;
				ch8 const *m_pExpectedFeatured;
				bool m_bAdopted;
			};

			// The case-insensitive comparison makes the generated value true for 'Featured', and the CHECK accepts 'DRAFT'.
			static constexpr CCase c_Cases[] =
				{
					{
						"Generated column"
						, "CREATE TABLE adopt_collation (id bigint PRIMARY KEY, code text COLLATE adopt_case_insensitive NOT NULL, "
						"featured boolean GENERATED ALWAYS AS (code = 'featured') STORED, state text CHECK (state IN ('draft', 'done')))"
						, "true"
						, false
					}
					,
					{
						"CHECK"
						, "CREATE TABLE adopt_collation (id bigint PRIMARY KEY, code text NOT NULL, "
						"featured boolean GENERATED ALWAYS AS (code = 'featured') STORED, state text COLLATE adopt_case_insensitive CHECK (state IN ('draft', 'done')))"
						, "false"
						, false
					}
					,
					{
						"Declared collation"
						, "CREATE TABLE adopt_collation (id bigint PRIMARY KEY, code text NOT NULL, "
						"featured boolean GENERATED ALWAYS AS (code = 'featured') STORED, state text CHECK (state IN ('draft', 'done')))"
						, "false"
						, true
					}
				}
			;

			co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, CStr("CREATE COLLATION IF NOT EXISTS adopt_case_insensitive (provider = icu, locale = 'und-u-ks-level2', deterministic = false)")
				)
			;

			for (auto const &Case : c_Cases)
			{
				DMibTestPath(CStr(Case.m_pName));

				co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS adopt_collation"));
				co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS schema_migrations"));
				co_await _Client(&CPostgresClientActor::f_Execute, CStr(Case.m_pCreateSql));
				co_await _Client(&CPostgresClientActor::f_Execute, CStr("INSERT INTO adopt_collation (id, code, state) VALUES (1, 'Featured', 'draft')"));

				CSqlDatabaseClient Database(fCreateBackend(&gc_AdoptCollationSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, Case.m_bAdopted);
				if (!ApplyResult && !Case.m_bAdopted)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("would change their results"), >=, aint(0));

				CSqlRawResult Featured = co_await Database.f_QueryRaw(CStr("SELECT featured::text AS value FROM adopt_collation"));
				DMibAssert(Featured.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Featured.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr(Case.m_pExpectedFeatured));
			}

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS adopt_collation"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP COLLATION IF EXISTS adopt_case_insensitive"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption refuses a type change that a generated column uses") -> TCFuture<void>
		{
			co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, CStr("CREATE TABLE adopt_generated_type (id bigint PRIMARY KEY, amount integer NOT NULL, hex text GENERATED ALWAYS AS (to_hex(amount)) STORED)")
				)
			;
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("INSERT INTO adopt_generated_type (id, amount) VALUES (1, -1)"));

			CSqlDatabaseClient Database(fCreateBackend(&gc_AdoptGeneratedTypeSchemaVersions));
			co_await Database.f_Open();
			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("would change their results"), >=, aint(0));

			CSqlRawResult Hex = co_await Database.f_QueryRaw(CStr("SELECT hex AS value FROM adopt_generated_type"));
			DMibAssert(Hex.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Hex.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("ffffffff"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption refuses a collation change that a kept unique index uses") -> TCFuture<void>
		{
			co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, CStr("CREATE COLLATION IF NOT EXISTS adopt_case_insensitive (provider = icu, locale = 'und-u-ks-level2', deterministic = false)")
				)
			;
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("CREATE TABLE adopt_existing (id bigint PRIMARY KEY, value text COLLATE adopt_case_insensitive NOT NULL)"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("CREATE UNIQUE INDEX adopt_existing_seed ON adopt_existing (value) WHERE value = 'seed'"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("INSERT INTO adopt_existing (id, value) VALUES (1, 'seed')"));

			{
				CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, false);
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("would change how its values compare"), >=, aint(0));

				// The deterministic collation would leave 'SEED' outside the index.
				auto DuplicateResult = co_await Database.f_ExecuteRaw(CStr("INSERT INTO adopt_existing (id, value) VALUES (2, 'SEED')")).f_Wrap();
				DMibExpect(bool(DuplicateResult), ==, false);
			}

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS adopt_existing"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP COLLATION IF EXISTS adopt_case_insensitive"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild refuses a collation change that a generated column of a kept unique index uses") -> TCFuture<void>
		{
			co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, CStr("CREATE COLLATION IF NOT EXISTS adopt_case_insensitive (provider = icu, locale = 'und-u-ks-level2', deterministic = false)")
				)
			;
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS generated_unique"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS schema_migrations"));

			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&gc_GeneratedUniqueV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("CREATE UNIQUE INDEX generated_unique_featured ON generated_unique (featured) WHERE featured"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("INSERT INTO generated_unique (id, code) VALUES (1, 'Featured')"));

			{
				CSqlDatabaseClient Database(fCreateBackend(&gc_GeneratedUniqueSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, false);
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("uses column 'generated_unique.featured'"), >=, aint(0));

				// The default collation would compute false for 'Featured' and leave the row outside the index.
				auto DuplicateResult = co_await Database.f_ExecuteRaw(CStr("INSERT INTO generated_unique (id, code) VALUES (2, 'featured')")).f_Wrap();
				DMibExpect(bool(DuplicateResult), ==, false);
			}

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS generated_unique"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP COLLATION IF EXISTS adopt_case_insensitive"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild refuses a column change that the whole row in a kept unique index sees") -> TCFuture<void>
		{
			using namespace NMib::NSQL::NTest::NDatabaseBackend;

			// The added nullable column makes the whole row of every existing row fail IS NOT NULL, which would take the rows out of the index.
			static constexpr ch8 const *c_Predicates[] = {"rebuild_add_column IS NOT NULL", "id IS NOT NULL"};
			for (umint iPredicate = 0; iPredicate < 2; ++iPredicate)
			{
				bool bWholeRow = iPredicate == 0;
				DMibTestPath(bWholeRow ? "whole row" : "column");

				co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS rebuild_add_column"));
				co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS schema_migrations"));

				{
					CSqlDatabaseClient Version1Database(fCreateBackend(&gc_RebuildAddColumnV1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
				}

				co_await _Client
					(
						&CPostgresClientActor::f_Execute
						, CStr::CFormat("CREATE UNIQUE INDEX rebuild_add_column_token ON rebuild_add_column (token) WHERE {}") << c_Predicates[iPredicate]
					)
				;
				co_await _Client(&CPostgresClientActor::f_Execute, CStr("INSERT INTO rebuild_add_column (token) VALUES ('seed')"));

				CSqlDatabaseClient Database(fCreateBackend(&gc_RebuildAddColumnSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, !bWholeRow);
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("unique index 'rebuild_add_column_token' uses the whole row of table 'rebuild_add_column'"), >=, aint(0));

				auto DuplicateResult = co_await Database.f_ExecuteRaw(CStr("INSERT INTO rebuild_add_column (token) VALUES ('seed')")).f_Wrap();
				DMibExpect(bool(DuplicateResult), ==, false);
			}

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS rebuild_add_column"));

			co_return {};
		};

		co_return {};
	}

	TCFuture<void> fg_TestPostgresIntegrationRawSql(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings)
	{
		auto CaptureScope = co_await g_CaptureExceptions;
		auto fCreateBackend = fg_PostgresBackendFactory(_Settings);

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Raw DEALLOCATE ALL keeps ORM statements usable") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			for (umint iIteration = 0; iIteration < 3; ++iIteration)
				co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-deallocate-before@example.com"));

			co_await Database.f_ExecuteRaw(NStr::CStr("DEALLOCATE ALL"));

			for (umint iIteration = 0; iIteration < 3; ++iIteration)
				co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-deallocate-after@example.com"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Raw COPY fails without stalling the connection pool") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto CopyIn = co_await Database.f_QueryRawStream(NStr::CStr("COPY people (email) FROM STDIN")).f_Wrap();
			DMibExpect(bool(CopyIn), ==, false);

			auto CopyInExecute = co_await Database.f_ExecuteRaw(NStr::CStr("COPY people (email) FROM STDIN")).f_Wrap();
			DMibExpect(bool(CopyInExecute), ==, false);

			auto CopyOut = co_await Database.f_QueryRaw(NStr::CStr("COPY (SELECT 1) TO STDOUT")).f_Wrap();
			DMibExpect(bool(CopyOut), ==, false);

			auto After = co_await Database.f_QueryRaw(NStr::CStr("SELECT 1::int8 AS value"));
			DMibExpect(After.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestCategory("Raw COMMIT AND CHAIN ends the transaction but ROLLBACK TO SAVEPOINT does not") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			{
				auto Transaction = co_await Database.f_BeginTransaction();
				co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-chain-savepoint-before@example.com"));
				co_await Transaction.f_ExecuteRaw(NStr::CStr("SAVEPOINT postgres_chain_savepoint"));
				co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-chain-savepoint-undone@example.com"));
				co_await Transaction.f_ExecuteRaw(NStr::CStr("ROLLBACK TO SAVEPOINT postgres_chain_savepoint"));
				co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-chain-savepoint-after@example.com"));
				co_await Transaction.f_Commit();
			}

			auto SavepointCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM people WHERE email LIKE 'postgres-chain-savepoint-%'"));
			DMibExpect(SavepointCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));

			// This savepoint predates the first raw statement and must still preserve the transaction marker.
			{
				auto Transaction = co_await Database.f_BeginTransaction();
				co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-typed-savepoint-before@example.com"));
				NStr::CStr Savepoint = co_await Transaction.f_CreateSavepoint();
				co_await Transaction.f_ExecuteRaw("ROLLBACK TO SAVEPOINT {}"_f << Savepoint);
				co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-typed-savepoint-after@example.com"));
				co_await Transaction.f_Commit();
			}

			auto TypedSavepointCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM people WHERE email LIKE 'postgres-typed-savepoint-%'"));
			DMibExpect(TypedSavepointCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));

			// RESET ALL clears the marker. A later ROLLBACK TO SAVEPOINT must still distinguish the original transaction from a chained one.
			{
				auto Transaction = co_await Database.f_BeginTransaction();
				co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-reset-savepoint-before@example.com"));
				co_await Transaction.f_ExecuteRaw(NStr::CStr("RESET ALL"));
				co_await Transaction.f_ExecuteRaw(NStr::CStr("SAVEPOINT postgres_reset_savepoint"));
				co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-reset-savepoint-undone@example.com"));
				co_await Transaction.f_ExecuteRaw(NStr::CStr("ROLLBACK TO SAVEPOINT postgres_reset_savepoint"));
				co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-reset-savepoint-after@example.com"));
				co_await Transaction.f_Commit();
			}

			auto ResetSavepointCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM people WHERE email LIKE 'postgres-reset-savepoint-%'"));
			DMibExpect(ResetSavepointCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));

			// PostgreSQL accepts a snapshot import only before the transaction's first query.
			{
				CSqlTransactionSettings Settings;
				Settings.m_Isolation = ESqlTransactionIsolation::mc_RepeatableRead;

				auto Exporting = co_await Database.f_BeginReadTransaction(Settings);
				auto Snapshot = co_await Exporting.f_QueryRaw(NStr::CStr("SELECT pg_export_snapshot()"));
				NStr::CStr SnapshotID = Snapshot.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>();

				auto Importing = co_await Database.f_BeginReadTransaction(Settings);
				auto ImportResult = co_await Importing.f_QueryRaw("SET TRANSACTION SNAPSHOT '{}'"_f << SnapshotID).f_Wrap();
				DMibExpect(bool(ImportResult), ==, true);

				co_await Importing.f_Commit();
				co_await Exporting.f_Commit();
			}

			// SET LOCAL takes no snapshot.
			{
				DMibTestPath("Snapshot import after SET LOCAL");

				CSqlTransactionSettings Settings;
				Settings.m_Isolation = ESqlTransactionIsolation::mc_RepeatableRead;

				auto Exporting = co_await Database.f_BeginReadTransaction(Settings);
				auto Snapshot = co_await Exporting.f_QueryRaw(NStr::CStr("SELECT pg_export_snapshot()"));
				NStr::CStr SnapshotID = Snapshot.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>();

				auto Importing = co_await Database.f_BeginReadTransaction(Settings);
				co_await Importing.f_QueryRaw(NStr::CStr("SET LOCAL lock_timeout = '10s'"));
				auto ImportResult = co_await Importing.f_QueryRaw("SET TRANSACTION SNAPSHOT '{}'"_f << SnapshotID).f_Wrap();
				DMibExpect(bool(ImportResult), ==, true);

				co_await Importing.f_Commit();
				co_await Exporting.f_Commit();
			}

			// The transaction marker probe after a raw ROLLBACK TO SAVEPOINT takes no snapshot.
			{
				DMibTestPath("Snapshot import after a raw savepoint rollback");

				CSqlTransactionSettings Settings;
				Settings.m_Isolation = ESqlTransactionIsolation::mc_RepeatableRead;

				auto Exporting = co_await Database.f_BeginReadTransaction(Settings);
				auto Snapshot = co_await Exporting.f_QueryRaw(NStr::CStr("SELECT pg_export_snapshot()"));
				NStr::CStr SnapshotID = Snapshot.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>();

				auto Importing = co_await Database.f_BeginReadTransaction(Settings);
				co_await Importing.f_QueryRaw(NStr::CStr("SAVEPOINT postgres_snapshot_savepoint"));
				co_await Importing.f_QueryRaw(NStr::CStr("ROLLBACK TO SAVEPOINT postgres_snapshot_savepoint"));
				co_await Importing.f_QueryRaw(NStr::CStr("RELEASE SAVEPOINT postgres_snapshot_savepoint"));
				auto ImportResult = co_await Importing.f_QueryRaw("SET TRANSACTION SNAPSHOT '{}'"_f << SnapshotID).f_Wrap();
				DMibExpect(bool(ImportResult), ==, true);

				co_await Importing.f_Commit();
				co_await Exporting.f_Commit();
			}

			{
				auto Transaction = co_await Database.f_BeginTransaction();
				co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-chain-committed@example.com"));
				co_await Transaction.f_ExecuteRaw(NStr::CStr("COMMIT AND CHAIN"));

				auto AfterChain = co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-chain-after@example.com")).f_Wrap();
				DMibExpect(bool(AfterChain), ==, false);
			}

			auto ChainCount = co_await Database.f_QueryRaw
				(
					NStr::CStr("SELECT count(*) AS value FROM people WHERE email LIKE 'postgres-chain-%' AND email NOT LIKE 'postgres-chain-savepoint-%'")
				)
			;
			DMibExpect(ChainCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestCategory("Raw DEALLOCATE ALL in a transaction keeps ORM statements usable") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto Transaction = co_await Database.f_BeginTransaction();
			co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-transaction-deallocate-before@example.com"));

			co_await Transaction.f_ExecuteRaw(NStr::CStr("DEALLOCATE ALL"));

			co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-transaction-deallocate-after@example.com"));

			co_await Transaction.f_ExecuteRaw(NStr::CStr("DEALLOCATE ALL"));

			co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-transaction-deallocate-again@example.com"));

			co_await Transaction.f_ExecuteRaw(NStr::CStr("PREPARE postgres_transaction_dummy AS SELECT 1"));
			co_await Transaction.f_ExecuteRaw(NStr::CStr("DEALLOCATE postgres_transaction_dummy"));

			co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-transaction-deallocate-named@example.com"));
			co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-transaction-deallocate-named2@example.com"));
			co_await Transaction.f_Commit();

			auto Count = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM people WHERE email LIKE 'postgres-transaction-deallocate-%'"));
			DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(5));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Raw execute ignores returned rows it can't decode") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			NStr::CStr const Sql("SELECT 'infinity'::timestamptz AS value");
			DMibExpect(co_await Database.f_ExecuteRaw(Sql), ==, umint(0));

			auto Transaction = co_await Database.f_BeginTransaction();
			DMibExpect(co_await Transaction.f_ExecuteRaw(Sql), ==, umint(0));
			co_await Transaction.f_Rollback();

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Raw stream without row description reuses the connection") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendPostgres
				(
					&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions
					, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1}
				)
			;
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto FirstPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			DMibExpect(FirstPidResult.m_Rows.f_GetLen(), ==, umint(1));
			int64 FirstPid = FirstPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			CSqlRawOperation StreamOperation;
			StreamOperation.m_Sql = "UPDATE people SET email = email WHERE false";
			auto StreamResult = co_await Database.f_QueryRawStream(fg_Move(StreamOperation)).f_Wrap();
			DMibAssert(bool(StreamResult), ==, true);
			DMibExpect(StreamResult->m_Columns.f_GetLen(), ==, umint(0));
			DMibExpect(co_await fg_CountRawStreamRows(fg_Move(*StreamResult)), ==, umint(0));

			auto SecondPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			DMibExpect(SecondPidResult.m_Rows.f_GetLen(), ==, umint(1));
			int64 SecondPid = SecondPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			DMibExpect(SecondPid, ==, FirstPid);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Raw stream BEGIN returns its connection with the transaction rolled back") -> TCFuture<void>
		{
			// BEGIN opens a transaction without sending a RowDescription.
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendPostgres
				(
					&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions
					, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1}
				)
			;
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto FirstPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			DMibExpect(FirstPidResult.m_Rows.f_GetLen(), ==, umint(1));
			int64 FirstPid = FirstPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			CSqlRawOperation StreamOperation;
			StreamOperation.m_Sql = "BEGIN";
			auto StreamResult = co_await Database.f_QueryRawStream(fg_Move(StreamOperation)).f_Wrap();
			DMibExpect(bool(StreamResult), ==, true);

			// An insert that ran in the transaction BEGIN left open would not be visible to another session.
			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("raw-stream-begin@example.com"));
			auto Visible = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT count(*)::int8 AS value FROM people WHERE email = 'raw-stream-begin@example.com'"));
			DMibExpect(Visible.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			auto SecondPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			DMibExpect(SecondPidResult.m_Rows.f_GetLen(), ==, umint(1));
			int64 SecondPid = SecondPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			DMibExpect(SecondPid, ==, FirstPid);

			co_return {};
		};

		DMibTestCategory("Raw transaction-control returns its connection with the transaction rolled back") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendPostgres
				(
					&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions
					, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1}
				)
			;
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto FirstPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			DMibExpect(FirstPidResult.m_Rows.f_GetLen(), ==, umint(1));
			int64 FirstPid = FirstPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			co_await Database.f_ExecuteRaw(NStr::CStr("BEGIN"));

			// An insert that ran in the transaction BEGIN left open would not be visible to another session.
			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("raw-begin@example.com"));
			auto Visible = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT count(*)::int8 AS value FROM people WHERE email = 'raw-begin@example.com'"));
			DMibExpect(Visible.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			auto SecondPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			DMibExpect(SecondPidResult.m_Rows.f_GetLen(), ==, umint(1));
			int64 SecondPid = SecondPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			DMibExpect(SecondPid, ==, FirstPid);

			co_return {};
		};

		DMibTestCategory("Raw PREPARE does not leave its statement on a pooled connection") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendPostgres
				(
					&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions
					, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1}
				)
			;
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			co_await Database.f_ExecuteRaw(NStr::CStr("PREPARE raw_pooled_prepare_probe AS SELECT 1"));

			auto SecondPrepareResult = co_await Database.f_ExecuteRaw(NStr::CStr("PREPARE raw_pooled_prepare_probe AS SELECT 1")).f_Wrap();
			DMibExpect(bool(SecondPrepareResult), ==, true);

			auto TransactionResult = co_await Database.f_WithTransaction
				(
					[](CSqlTransaction _Transaction) -> TCFuture<void>
					{
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("PREPARE raw_pooled_transaction_probe AS SELECT 1"));
						co_return {};
					}
				)
				.f_Wrap()
			;
			DMibExpect(bool(TransactionResult), ==, true);

			auto SecondTransactionPrepareResult = co_await Database.f_ExecuteRaw(NStr::CStr("PREPARE raw_pooled_transaction_probe AS SELECT 1")).f_Wrap();
			DMibExpect(bool(SecondTransactionPrepareResult), ==, true);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Abandoned raw stream returns its connection with the session settings reset") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendPostgres
				(
					&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions
					, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1}
				)
			;
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			NStr::CStr Email("abandoned-stream@example.com");
			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(fg_TempCopy(Email));
			auto WarmRow = co_await Database.f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
			DMibExpect(WarmRow.m_Email, ==, Email);

			auto DefaultsResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT current_setting('search_path') AS value, pg_backend_pid()::int8 AS pid"));
			NStr::CStr DefaultSearchPath = DefaultsResult.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>();
			int64 FirstPid = DefaultsResult.m_Rows[0].m_Values[1].f_GetAsType<int64>();

			// The server commits the implicit transaction when the abandoned portal is synced, so the setting outlives the stream.
			{
				CSqlRawOperation StreamOperation;
				StreamOperation.m_Sql = "SELECT set_config('search_path', 'mib_missing_schema', false) AS value FROM generate_series(1, 1000)";
				StreamOperation.m_nRowsPerBatch = 1;
				auto Stream = co_await Database.f_QueryRawStream(fg_Move(StreamOperation));
				auto iBatch = co_await fg_Move(Stream.m_Rows).f_GetSimpleIterator();
				DMibAssertTrue(bool(iBatch));
				DMibExpect((*iBatch).f_GetLen(), ==, umint(1));
			}

			// The raw query reads the session before its own reset.
			auto StateResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT current_setting('search_path') AS value, pg_backend_pid()::int8 AS pid"));
			DMibExpect(StateResult.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, DefaultSearchPath);
			DMibExpect(StateResult.m_Rows[0].m_Values[1].f_GetAsType<int64>(), ==, FirstPid);

			auto Row = co_await Database.f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
			DMibExpect(Row.m_Email, ==, Email);
			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("after-abandoned-stream@example.com"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Session state raw SQL left is discarded before a failed operation reuses the connection") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendPostgres
				(
					&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions
					, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1}
				)
			;
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("CREATE UNIQUE INDEX people_email_unique ON people (email)"));

			NStr::CStr Email("discarded-session@example.com");
			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(fg_TempCopy(Email));
			auto WarmRow = co_await Database.f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
			DMibExpect(WarmRow.m_Email, ==, Email);

			auto DefaultsResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT current_setting('search_path') AS value, pg_backend_pid()::int8 AS pid"));
			NStr::CStr DefaultSearchPath = DefaultsResult.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>();
			int64 FirstPid = DefaultsResult.m_Rows[0].m_Values[1].f_GetAsType<int64>();

			// The SQL prepared statement keeps the commit from resetting the session while it keeps the cached statements.
			auto TransactionResult = co_await Database.f_WithTransaction
				(
					[](CSqlTransaction _Transaction) -> TCFuture<void>
					{
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("CREATE TEMP TABLE discarded_session_temp (value int8)"));
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("PREPARE discarded_session_prepared AS SELECT 1"));
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("SET search_path TO mib_missing_schema"));
						co_return {};
					}
				)
				.f_Wrap()
			;
			DMibAssertTrue(bool(TransactionResult));

			auto DuplicateResult = co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(fg_TempCopy(Email)).f_Wrap();
			DMibAssertFalse(bool(DuplicateResult));
			auto ErrorData = fg_TryGetSqlErrorData(DuplicateResult.f_GetException());
			DMibAssertTrue(bool(ErrorData));
			DMibExpect(ErrorData->m_BackendCode, ==, NStr::CStr("23505"));

			// The raw query reads the session before its own reset.
			auto StateResult = co_await Database.f_QueryRaw
				(
					NStr::CStr
					(
						"SELECT current_setting('search_path') AS value, pg_backend_pid()::int8 AS pid"
						", (SELECT count(*) FROM pg_prepared_statements WHERE from_sql)::int8 AS prepared"
						", (to_regclass('pg_temp.discarded_session_temp') IS NULL) AS temp_gone"
					)
				)
			;
			DMibExpect(StateResult.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, DefaultSearchPath);
			DMibExpect(StateResult.m_Rows[0].m_Values[1].f_GetAsType<int64>(), ==, FirstPid);
			DMibExpect(StateResult.m_Rows[0].m_Values[2].f_GetAsType<int64>(), ==, int64(0));
			DMibExpect(StateResult.m_Rows[0].m_Values[3].f_GetAsType<bool>(), ==, true);

			auto Row = co_await Database.f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
			DMibExpect(Row.m_Email, ==, Email);
			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("after-discarded-session@example.com"));

			co_return {};
		};

		co_return {};
	}

	TCFuture<void> fg_TestPostgresIntegrationPooledConnections(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings)
	{
		auto CaptureScope = co_await g_CaptureExceptions;
		auto fCreateBackend = fg_PostgresBackendFactory(_Settings);

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Pooled statements are prepared again after a schema change") -> TCFuture<void>
		{
			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_Version1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			CSqlDatabaseClient LatestDatabase
				(
					fg_CreateDatabaseBackendPostgres
					(
						&NMib::NSQL::NTest::NMigrations::gc_SchemaVersions
						, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1}
					)
				)
			;
			co_await LatestDatabase.f_Open();

			auto Before = co_await LatestDatabase.f_QueryRaw(CStr("SELECT * FROM users"));
			DMibExpect(Before.m_Columns.f_GetLen(), ==, umint(3));

			co_await LatestDatabase.f_ApplySchema();

			auto After = co_await LatestDatabase.f_QueryRaw(CStr("SELECT * FROM users")).f_Wrap();
			DMibAssertTrue(bool(After));
			DMibExpect(After->m_Columns.f_GetLen(), ==, umint(4));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Failed apply rolls back and keeps its pooled connection") -> TCFuture<void>
		{
			CSqlDatabaseClient Database
				(
					fg_CreateDatabaseBackendPostgres(&gc_ReturningNarrowSchemaVersions, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1})
				)
			;
			co_await Database.f_Open();

			co_await Database.f_ExecuteRaw(CStr("CREATE MATERIALIZED VIEW returning_narrow AS SELECT 1::int8 AS id"));

			auto FirstPidResult = co_await Database.f_QueryRaw(CStr("SELECT pg_backend_pid()::int8 AS value"));
			int64 FirstPid = FirstPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();

			auto SecondPidResult = co_await Database.f_QueryRaw(CStr("SELECT pg_backend_pid()::int8 AS value"));
			int64 SecondPid = SecondPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			co_await Database.f_ExecuteRaw(CStr("DROP MATERIALIZED VIEW returning_narrow"));

			DMibExpectFalse(bool(ApplyResult));
			DMibExpect(SecondPid, ==, FirstPid);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Concurrent schema application") -> TCFuture<void>
		{
			CSqlDatabaseClient FirstDatabase(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			CSqlDatabaseClient SecondDatabase(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await FirstDatabase.f_Open();
			co_await SecondDatabase.f_Open();

			auto FirstApply = FirstDatabase.f_ApplySchema();
			auto SecondApply = SecondDatabase.f_ApplySchema();
			auto FirstResult = co_await fg_Move(FirstApply).f_Wrap();
			auto SecondResult = co_await fg_Move(SecondApply).f_Wrap();
			DMibExpect(bool(FirstResult), ==, true);
			DMibExpect(bool(SecondResult), ==, true);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Pooled connection the server closed is connected again at checkout") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendPostgres
				(
					&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions
					, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1}
				)
			;
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();

			// The pool learns of the close from the socket of its client, which can happen after the termination call returns, and no event tells the
			// test when. A checkout before that gets the closed session, fails, and connects again on release, so the case starts over with a new
			// session until a checkout follows the pool's notice. Without the notice no attempt succeeds, and the deadline ends the case.
			NTime::CStopwatch Stopwatch(true);
			int64 FirstPid = 0;
			umint nTerminatedRows = 0;
			CStr TerminatedValue;
			TCAsyncResult<CSqlRawResult> SecondPidResult;
			for (;;)
			{
				auto FirstPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
				FirstPid = FirstPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

				// With a timeout, the server returns once the session has ended.
				auto Terminated = co_await _Client(&CPostgresClientActor::f_Execute, "SELECT pg_terminate_backend({}, 10000)::text AS value"_f << FirstPid);
				nTerminatedRows = Terminated.m_Rows.f_GetLen();
				if (nTerminatedRows != 1)
					break;

				TerminatedValue = Terminated.m_Rows[0].m_Values[0].f_GetAsType<CStr>();
				if (TerminatedValue != "true")
					break;

				SecondPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value")).f_Wrap();
				if (SecondPidResult || Stopwatch.f_GetTime() > gc_Timeout)
					break;
			}

			DMibAssert(nTerminatedRows, ==, umint(1));
			DMibExpect(TerminatedValue, ==, CStr("true"));
			DMibExpect(bool(SecondPidResult), ==, true);
			if (SecondPidResult)
				DMibExpect(SecondPidResult->m_Rows[0].m_Values[0].f_GetAsType<int64>(), !=, FirstPid);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Prepared select whose result type changed recovers") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendPostgres
				(
					&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions
					, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1}
				)
			;
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			NStr::CStr Email("stale-prepared@example.com");
			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(fg_TempCopy(Email));

			// Both transactions use the same connection, so the second can reuse the first transaction's prepared statement.
			for (umint iTransaction = 0; iTransaction < 2; ++iTransaction)
			{
				DMibTestPath("Transaction {}"_f << iTransaction);
				auto Transaction = co_await Database.f_BeginReadTransaction();
				auto Row = co_await Transaction.template f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
				DMibExpect(Row.m_Email, ==, Email);
				co_await Transaction.f_Commit();
			}

			co_await Database.f_ExecuteRaw(NStr::CStr("ALTER TABLE people ALTER COLUMN email TYPE varchar(320)"));

			{
				auto Transaction = co_await Database.f_BeginReadTransaction();
				auto StaleResult = co_await Transaction.template f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email)).f_Wrap();
				DMibExpect(bool(StaleResult) || StaleResult.f_GetExceptionStr().f_Find("cached plan") >= aint(0), ==, true);
				co_await Transaction.f_Rollback();
			}

			auto Transaction = co_await Database.f_BeginReadTransaction();
			auto Row = co_await Transaction.template f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
			DMibExpect(Row.m_Email, ==, Email);
			co_await Transaction.f_Commit();

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Statement error keeps the pooled connection") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendPostgres
				(
					&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions
					, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1}
				)
			;
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("CREATE UNIQUE INDEX people_email_unique ON people (email)"));

			NStr::CStr Email("unique-violation@example.com");
			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(fg_TempCopy(Email));

			auto FirstPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			int64 FirstPid = FirstPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			auto DuplicateResult = co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(fg_TempCopy(Email)).f_Wrap();
			DMibAssertFalse(bool(DuplicateResult));
			auto ErrorData = fg_TryGetSqlErrorData(DuplicateResult.f_GetException());
			DMibAssertTrue(bool(ErrorData));
			DMibExpect(ErrorData->m_BackendCode, ==, NStr::CStr("23505"));

			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("after-unique-violation@example.com"));
			auto Row = co_await Database.f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
			DMibExpect(Row.m_Email, ==, Email);

			auto SecondPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			DMibExpect(SecondPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, FirstPid);

			// A socket timeout of zero turns the timeouts off, also the wait of the recovery.
			CPostgresConnectionSettings NoTimeoutSettings(_Settings);
			NoTimeoutSettings.m_SocketTimeout = 0.0;
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> NoTimeoutBackend = fg_CreateDatabaseBackendPostgres
				(
					&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions
					, {.m_ConnectionSettings = fg_Move(NoTimeoutSettings), .m_ConnectionPoolSize = 1}
				)
			;
			CSqlDatabaseClient NoTimeoutDatabase(fg_TempCopy(NoTimeoutBackend));
			co_await NoTimeoutDatabase.f_Open();
			co_await NoTimeoutDatabase.f_ApplySchema();

			auto NoTimeoutPidResult = co_await NoTimeoutDatabase.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			int64 NoTimeoutPid = NoTimeoutPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			auto NoTimeoutDuplicateResult = co_await NoTimeoutDatabase.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(fg_TempCopy(Email)).f_Wrap();
			DMibExpect(bool(NoTimeoutDuplicateResult), ==, false);

			co_await NoTimeoutDatabase.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("after-unique-violation-no-timeout@example.com"));
			auto NoTimeoutSecondPidResult = co_await NoTimeoutDatabase.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			DMibExpect(NoTimeoutSecondPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, NoTimeoutPid);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Stale cached statement recovers without connecting again") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendPostgres
				(
					&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions
					, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1}
				)
			;
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			NStr::CStr Email("stale-pooled@example.com");
			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(fg_TempCopy(Email));

			auto FirstPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			int64 FirstPid = FirstPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			{
				DMibTestPath("Standalone");
				auto WarmRow = co_await Database.f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
				DMibExpect(WarmRow.m_Email, ==, Email);

				co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("ALTER TABLE people ALTER COLUMN email TYPE varchar(320)"));

				auto StaleResult = co_await Database.f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email)).f_Wrap();
				DMibAssertFalse(bool(StaleResult));
				auto ErrorData = fg_TryGetSqlErrorData(StaleResult.f_GetException());
				DMibAssertTrue(bool(ErrorData));
				DMibExpect(ErrorData->m_BackendCode, ==, NStr::CStr("0A000"));

				auto Row = co_await Database.f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
				DMibExpect(Row.m_Email, ==, Email);
			}

			// Transactions run their selects as statements the pool caches by name.
			{
				DMibTestPath("Transaction");
				for (umint iTransaction = 0; iTransaction < 2; ++iTransaction)
				{
					DMibTestPath("Transaction {}"_f << iTransaction);
					auto Transaction = co_await Database.f_BeginReadTransaction();
					auto Row = co_await Transaction.template f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
					DMibExpect(Row.m_Email, ==, Email);
					co_await Transaction.f_Commit();
				}

				co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("ALTER TABLE people ALTER COLUMN email TYPE text"));

				{
					auto Transaction = co_await Database.f_BeginReadTransaction();
					auto StaleResult = co_await Transaction.template f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email)).f_Wrap();
					DMibAssertFalse(bool(StaleResult));
					auto ErrorData = fg_TryGetSqlErrorData(StaleResult.f_GetException());
					DMibAssertTrue(bool(ErrorData));
					DMibExpect(ErrorData->m_BackendCode, ==, NStr::CStr("0A000"));
					co_await Transaction.f_Rollback();
				}

				auto Transaction = co_await Database.f_BeginReadTransaction();
				auto Row = co_await Transaction.template f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
				DMibExpect(Row.m_Email, ==, Email);
				co_await Transaction.f_Commit();
			}

			auto SecondPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			DMibExpect(SecondPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, FirstPid);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Connection lost during an operation is connected again") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendPostgres
				(
					&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions
					, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1}
				)
			;
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto FirstPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			int64 FirstPid = FirstPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			// The server reports the termination with an ErrorResponse and closes the socket before ReadyForQuery.
			auto TerminateResult = co_await Database.f_ExecuteRaw(NStr::CStr("SELECT pg_terminate_backend(pg_backend_pid())")).f_Wrap();
			DMibExpectFalse(bool(TerminateResult));

			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("after-connection-lost@example.com"));

			auto SecondPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			DMibExpect(SecondPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), !=, FirstPid);

			co_return {};
		};

		co_return {};
	}

	TCFuture<void> fg_TestPostgresIntegrationRebuildConcurrency(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings)
	{
		auto CaptureScope = co_await g_CaptureExceptions;
		auto fCreateBackend = fg_PostgresBackendFactory(_Settings);

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild restores the table privileges exactly") -> TCFuture<void>
		{
			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_RebuildVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();

				co_await Version1Database.f_ExecuteRaw(CStr("REVOKE ALL ON rebuild_test FROM PUBLIC"));
				co_await Version1Database.f_ExecuteRaw(CStr("GRANT SELECT ON rebuild_test TO PUBLIC"));
				co_await Version1Database.f_ExecuteRaw(CStr("GRANT UPDATE (token) ON rebuild_test TO PUBLIC"));
				co_await Version1Database.f_ExecuteRaw(CStr("GRANT SELECT (ctid) ON rebuild_test TO PUBLIC"));
				co_await Version1Database.f_ExecuteRaw(CStr("ALTER DEFAULT PRIVILEGES GRANT INSERT ON TABLES TO PUBLIC"));
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_RebuildSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			co_await Version2Database.f_ExecuteRaw(CStr("ALTER DEFAULT PRIVILEGES REVOKE INSERT ON TABLES FROM PUBLIC"));
			DMibAssertTrue(bool(ApplyResult));

			auto Privileges = co_await Version2Database.f_QueryRaw
				(
					CStr
					(
						"SELECT has_table_privilege('public', 'rebuild_test', 'SELECT')::text AS select_value, "
						"has_table_privilege('public', 'rebuild_test', 'INSERT')::text AS insert_value, "
						"has_column_privilege('public', 'rebuild_test', 'token', 'UPDATE')::text AS update_value"
					)
				)
			;
			DMibExpect(Privileges.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("true"));
			DMibExpect(Privileges.m_Rows[0].m_Values[1].f_GetAsType<CStr>(), ==, CStr("false"));
			DMibExpect(Privileges.m_Rows[0].m_Values[2].f_GetAsType<CStr>(), ==, CStr("true"));

			auto SystemColumnPrivileges = co_await Version2Database.f_QueryRaw
				(
					CStr
					(
						"SELECT count(*)::text AS value FROM pg_attribute AS Column_ CROSS JOIN LATERAL aclexplode(Column_.attacl) AS Grant_ "
						"WHERE Column_.attrelid = 'rebuild_test'::regclass AND Column_.attname = 'ctid' AND Grant_.grantee = 0 AND Grant_.privilege_type = 'SELECT'"
					)
				)
			;
			DMibExpect(SystemColumnPrivileges.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("1"));

			// The owner of a sequence with the default privileges keeps SELECT and UPDATE, which setval needs, besides USAGE.
			auto SequencePrivileges = co_await Version2Database.f_QueryRaw
				(
					CStr
					(
						"SELECT string_agg(Grant_.privilege_type, ',' ORDER BY Grant_.privilege_type) AS value FROM pg_class AS Sequence_ "
						"CROSS JOIN LATERAL aclexplode(COALESCE(Sequence_.relacl, acldefault('s', Sequence_.relowner))) AS Grant_ "
						"WHERE Sequence_.oid = pg_get_serial_sequence('rebuild_test', 'id')::regclass AND Grant_.grantee = Sequence_.relowner"
					)
				)
			;
			DMibExpect(SequencePrivileges.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("SELECT,UPDATE,USAGE"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild keeps other sessions from allocating from the sequence it replaces") -> TCFuture<void>
		{
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS rebuild_pause"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS schema_migrations"));
			co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, CStr
					(
						"CREATE OR REPLACE FUNCTION rebuild_pause_wait(bigint) RETURNS boolean LANGUAGE plpgsql "
						"AS $$BEGIN PERFORM pg_advisory_xact_lock_shared(7316001); RETURN true; END$$"
					)
				)
			;

			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&gc_RebuildPauseV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("INSERT INTO rebuild_pause DEFAULT VALUES"));

			// The rebuild waits in the CHECK while it copies the rows, after it has read the sequence.
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("SELECT pg_advisory_lock(7316001)"));

			CSqlDatabaseClient Database(fCreateBackend(&gc_RebuildPauseSchemaVersions));
			co_await Database.f_Open();
			auto Apply = Database.f_ApplySchema();

			co_await fg_PostgresWaitForUngrantedLock
				(
					_Client
					, CStr("locktype = 'advisory' AND objid = 7316001 AND database = (SELECT oid FROM pg_database WHERE datname = current_database())")
				)
			;

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("SET lock_timeout = '200ms'"));
			auto NextResult = co_await _Client(&CPostgresClientActor::f_Execute, CStr("SELECT nextval('rebuild_pause_id_seq')::text")).f_Wrap();
			DMibExpect(bool(NextResult), ==, false);
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("RESET lock_timeout"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("SELECT pg_advisory_unlock(7316001)"));

			auto ApplyResult = co_await fg_Move(Apply).f_Wrap();
			DMibExpect(bool(ApplyResult), ==, true);

			co_await Database.f_ExecuteRaw(CStr("INSERT INTO rebuild_pause DEFAULT VALUES"));
			CSqlRawResult Inserted = co_await Database.f_QueryRaw(CStr("SELECT max(id)::text AS value FROM rebuild_pause"));
			DMibAssert(Inserted.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Inserted.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("2"));

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS rebuild_pause"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP FUNCTION IF EXISTS rebuild_pause_wait(bigint)"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild replays a foreign key of another table that another session changes while the rebuild waits for it") -> TCFuture<void>
		{
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("CREATE TABLE adopt_existing (id bigint PRIMARY KEY, value text NOT NULL)"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("CREATE TABLE adopt_existing_child (parent_id bigint REFERENCES adopt_existing (id))"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("INSERT INTO adopt_existing (id, value) VALUES (1, 'seed')"));

			TCActor<CPostgresClientActor> OtherClient = fg_CreatePostgresClient();
			auto CleanupOtherClient = co_await fg_AsyncDestroy(OtherClient);
			co_await OtherClient(&CPostgresClientActor::f_Connect, CPostgresConnectionSettings(_Settings)).f_Timeout(gc_Timeout, "Timed out connecting PostgreSQL client");

			// The other session holds its change of the key uncommitted until the adoption waits for a lock on one of the tables.
			co_await OtherClient(&CPostgresClientActor::f_Execute, CStr("BEGIN"));
			co_await OtherClient
				(
					&CPostgresClientActor::f_Execute
					, CStr("ALTER TABLE adopt_existing_child ALTER CONSTRAINT adopt_existing_child_parent_id_fkey DEFERRABLE INITIALLY DEFERRED")
				)
			;

			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions));
			co_await Database.f_Open();
			auto Apply = Database.f_ApplySchema();

			co_await fg_PostgresWaitForUngrantedLock(_Client, CStr("locktype = 'relation' AND relation IN ('adopt_existing'::regclass, 'adopt_existing_child'::regclass)"));

			co_await OtherClient(&CPostgresClientActor::f_Execute, CStr("COMMIT"));

			auto ApplyResult = co_await fg_Move(Apply).f_Wrap();
			DMibExpect(bool(ApplyResult), ==, true);

			CSqlRawResult Definition = co_await Database.f_QueryRaw
				(
					CStr("SELECT pg_get_constraintdef(oid)::text AS value FROM pg_constraint WHERE conrelid = 'adopt_existing_child'::regclass AND contype = 'f'")
				)
			;
			DMibAssert(Definition.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Definition.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("FOREIGN KEY (parent_id) REFERENCES adopt_existing(id) DEFERRABLE INITIALLY DEFERRED"));

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS adopt_existing_child CASCADE"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS adopt_existing CASCADE"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild keeps the privileges that another session changes on a sequence while the rebuild waits for it") -> TCFuture<void>
		{
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP ROLE IF EXISTS mib_rebuild_sequence_user"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("CREATE ROLE mib_rebuild_sequence_user"));

			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("GRANT SELECT ON SEQUENCE fk_parent_id_seq TO mib_rebuild_sequence_user"));

			TCActor<CPostgresClientActor> OtherClient = fg_CreatePostgresClient();
			auto CleanupOtherClient = co_await fg_AsyncDestroy(OtherClient);
			co_await OtherClient(&CPostgresClientActor::f_Connect, CPostgresConnectionSettings(_Settings)).f_Timeout(gc_Timeout, "Timed out connecting PostgreSQL client");

			// The other session holds its changes of the sequence's privileges uncommitted until the rebuild waits for them: PostgreSQL 18 for the
			// lock that they take on the sequence, and older versions, where they take none, for their transaction, which updated the sequence's
			// catalog row that the rebuild updates too, so the rebuild fails there when they commit.
			bool bPrivilegeChangesLock = co_await fg_PostgresServerVersionNum(_Client) >= 180000;
			co_await OtherClient(&CPostgresClientActor::f_Execute, CStr("BEGIN"));
			co_await OtherClient(&CPostgresClientActor::f_Execute, CStr("REVOKE SELECT ON SEQUENCE fk_parent_id_seq FROM mib_rebuild_sequence_user"));
			co_await OtherClient(&CPostgresClientActor::f_Execute, CStr("GRANT USAGE ON SEQUENCE fk_parent_id_seq TO mib_rebuild_sequence_user"));

			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_FkParentRebuildSchemaVersions));
			co_await Database.f_Open();
			auto Apply = Database.f_ApplySchema();

			co_await fg_PostgresWaitForUngrantedLock(_Client, CStr("((locktype = 'relation' AND relation = 'fk_parent_id_seq'::regclass) OR locktype = 'transactionid')"));

			co_await OtherClient(&CPostgresClientActor::f_Execute, CStr("COMMIT"));

			auto ApplyResult = co_await fg_Move(Apply).f_Wrap();
			DMibExpect(bool(ApplyResult), ==, bPrivilegeChangesLock);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("tuple concurrently updated"), >=, aint(0));

			CSqlRawResult Privileges = co_await Database.f_QueryRaw
				(
					CStr
					(
						"SELECT has_sequence_privilege('mib_rebuild_sequence_user', 'fk_parent_id_seq', 'USAGE')::text || ':' "
						"|| has_sequence_privilege('mib_rebuild_sequence_user', 'fk_parent_id_seq', 'SELECT')::text AS value"
					)
				)
			;
			DMibAssert(Privileges.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Privileges.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("true:false"));

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS fk_child CASCADE"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS fk_parent CASCADE"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP ROLE IF EXISTS mib_rebuild_sequence_user"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild keeps another session from changing the privileges of a sequence after it has read them") -> TCFuture<void>
		{
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS rebuild_pause"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS schema_migrations"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP ROLE IF EXISTS mib_rebuild_sequence_user"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("CREATE ROLE mib_rebuild_sequence_user"));
			co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, CStr
					(
						"CREATE OR REPLACE FUNCTION rebuild_pause_wait(bigint) RETURNS boolean LANGUAGE plpgsql "
						"AS $$BEGIN PERFORM pg_advisory_xact_lock_shared(7316001); RETURN true; END$$"
					)
				)
			;

			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&gc_RebuildPauseV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("INSERT INTO rebuild_pause DEFAULT VALUES"));

			TCActor<CPostgresClientActor> OtherClient = fg_CreatePostgresClient();
			auto CleanupOtherClient = co_await fg_AsyncDestroy(OtherClient);
			co_await OtherClient(&CPostgresClientActor::f_Connect, CPostgresConnectionSettings(_Settings)).f_Timeout(gc_Timeout, "Timed out connecting PostgreSQL client");

			// The rebuild waits in the CHECK while it copies the rows, after it has read the privileges of the sequence.
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("SELECT pg_advisory_lock(7316001)"));

			CSqlDatabaseClient Database(fCreateBackend(&gc_RebuildPauseSchemaVersions));
			co_await Database.f_Open();
			auto Apply = Database.f_ApplySchema();

			co_await fg_PostgresWaitForUngrantedLock(_Client, CStr("locktype = 'advisory' AND objid = 7316001"));

			// PostgreSQL 18 makes the GRANT wait for the lock on the sequence and then applies it to the replacement's sequence. Older versions take no
			// lock for it, so it waits for the rebuild's transaction, which updated the sequence's catalog row, and then fails.
			bool bPrivilegeChangesLock = co_await fg_PostgresServerVersionNum(_Client) >= 180000;
			TCFuture<CPostgresQueryResult> Grant = OtherClient(&CPostgresClientActor::f_Execute, CStr("GRANT USAGE ON SEQUENCE rebuild_pause_id_seq TO mib_rebuild_sequence_user"));
			co_await fg_PostgresWaitForUngrantedLock(_Client, CStr("locktype <> 'advisory'"));

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("SELECT pg_advisory_unlock(7316001)"));

			auto ApplyResult = co_await fg_Move(Apply).f_Wrap();
			DMibExpect(bool(ApplyResult), ==, true);

			auto GrantResult = co_await fg_Move(Grant).f_Wrap();
			DMibExpect(bool(GrantResult), ==, bPrivilegeChangesLock);
			if (!GrantResult)
				DMibExpect(GrantResult.f_GetExceptionStr().f_Find("tuple concurrently updated"), >=, aint(0));

			CSqlRawResult Privileges = co_await Database.f_QueryRaw(CStr("SELECT has_sequence_privilege('mib_rebuild_sequence_user', 'rebuild_pause_id_seq', 'USAGE')::text AS value"));
			DMibAssert(Privileges.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Privileges.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr(bPrivilegeChangesLock ? "true" : "false"));

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS rebuild_pause"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP FUNCTION IF EXISTS rebuild_pause_wait(bigint)"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP ROLE IF EXISTS mib_rebuild_sequence_user"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild refuses to move a table to the session's default tablespace") -> TCFuture<void>
		{
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS untracked_rebuild CASCADE"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS untracked_rebuild_marker CASCADE"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS schema_migrations"));

			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&gc_UntrackedRebuildV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("INSERT INTO untracked_rebuild (id, note) VALUES (1, 'kept')"));

			// New sessions take the role's default_tablespace, and the client that cleans up must not create anything in it.
			auto CleanupTablespace = co_await fg_AsyncDestroy
				(
					[&]() -> TCFuture<void>
					{
						TCActor<CPostgresClientActor> ResetClient = _Client;
						co_await ResetClient(&CPostgresClientActor::f_Execute, CStr("ALTER ROLE CURRENT_USER RESET default_tablespace"));
						co_await ResetClient(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS untracked_rebuild CASCADE"));
						co_await ResetClient(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS untracked_rebuild_marker CASCADE"));
						co_await ResetClient(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS schema_migrations"));
						co_await ResetClient(&CPostgresClientActor::f_Execute, CStr("DROP TABLESPACE IF EXISTS mib_rebuild_other"));
						co_return {};
					}
				)
			;
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("SET allow_in_place_tablespaces = on"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("CREATE TABLESPACE mib_rebuild_other LOCATION ''"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("ALTER ROLE CURRENT_USER SET default_tablespace TO mib_rebuild_other"));

			CSqlDatabaseClient Database(fCreateBackend(&gc_UntrackedRebuildSchemaVersions));
			co_await Database.f_Open();
			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibAssertFalse(bool(ApplyResult));
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("while default_tablespace is mib_rebuild_other"), >=, aint(0));

			auto Placement = co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, CStr("SELECT (reltablespace::text || ' ' || (SELECT count(*) FROM untracked_rebuild)::text)::text FROM pg_class WHERE oid = 'untracked_rebuild'::regclass")
				)
			;
			DMibAssert(Placement.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Placement.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("0 1"));

			co_return {};
		};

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

	using FPostgresIntegrationCases = TCFuture<void>(*)(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings);

	struct CPostgresIntegrationGroup
	{
		ch8 const *m_pName;
		ch8 const *m_pDirectoryName;
		FPostgresIntegrationCases m_fCases;
	};

	constexpr CPostgresIntegrationGroup gc_PostgresIntegrationGroups[] =
		{
			{"basics", "Basics", &fg_TestPostgresIntegrationBasics}
			, {"migrations", "Migrations", &fg_TestPostgresIntegrationMigrations}
			, {"schema validation", "SchemaValidation", &fg_TestPostgresIntegrationSchemaValidation}
			, {"column drops", "ColumnDrops", &fg_TestPostgresIntegrationColumnDrops}
			, {"foreign keys", "ForeignKeys", &fg_TestPostgresIntegrationForeignKeys}
			, {"indexes and constraints", "IndexesAndConstraints", &fg_TestPostgresIntegrationIndexesAndConstraints}
			, {"adoption", "Adoption", &fg_TestPostgresIntegrationAdoption}
			, {"adoption refusals", "AdoptionRefusals", &fg_TestPostgresIntegrationAdoptionRefusals}
			, {"raw SQL", "RawSql", &fg_TestPostgresIntegrationRawSql}
			, {"pooled connections", "PooledConnections", &fg_TestPostgresIntegrationPooledConnections}
			, {"rebuild concurrency", "RebuildConcurrency", &fg_TestPostgresIntegrationRebuildConcurrency}
			, {"untracked table objects", "UntrackedTableObjects", &fg_TestPostgresIntegrationUntrackedTableObjects}
			, {"untracked foreign keys", "UntrackedForeignKeys", &fg_TestPostgresIntegrationUntrackedForeignKeys}
		}
	;

	TCFuture<void> fg_RunPostgresDatabaseIntegrationScenario(bool _bTLS, CPostgresIntegrationGroup _Group)
	{
		DMibTestPath(_bTLS ? "runs typed backend tests with TLS" : "runs typed backend tests without TLS");
		co_await fg_WithPostgresTestServer
			(
				{
					.m_DirectoryName = fg_Format("PostgresDatabase_{}_{}", _Group.m_pDirectoryName, _bTLS ? "TLS" : "NoTLS")
					, .m_bTLS = _bTLS
					, .m_MissingExecutableWarning = "Warning: Failed to find postgres executables, disabling database backend tests\n"
				}
				, g_ActorFunctor / [fCases = _Group.m_fCases](CPostgresConnectionSettings _Settings) -> TCFuture<void>
				{
					auto CaptureScope = co_await g_CaptureExceptions;

					TCActor<CPostgresClientActor> Client = fg_CreatePostgresClient();
					auto CleanupClient = co_await fg_AsyncDestroy(Client);
					co_await Client(&CPostgresClientActor::f_Connect, CPostgresConnectionSettings(_Settings)).f_Timeout(gc_Timeout, "Timed out connecting PostgreSQL reset client");

					co_await fCases(Client, _Settings);

					co_await fg_Move(Client).f_Destroy();
					CleanupClient.f_Clear();

					co_return {};
				}
			)
		;

		co_return {};
	}
}

struct CPostgresDatabase_Tests : public NMib::NTest::CTest
{
	void f_DoTests();
};

void CPostgresDatabase_Tests::f_DoTests()
{
	DMibTestSuite("Postgres rejects zero-sized connection pool") -> TCFuture<void>
	{
		CPostgresDatabaseBackendSettings Settings;
		Settings.m_ConnectionPoolSize = 0;

		CSqlDatabaseClient Database(fg_CreateDatabaseBackendPostgres(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings)));
		auto OpenResult = co_await Database.f_Open().f_Wrap();

		DMibExpectException(OpenResult.f_Access(), DMibErrorDatabaseInstance("PostgreSQL connection pool size must be at least 1"));

		co_return {};
	};

	DMibTestSuite("Postgres rejects zero select rows per batch") -> TCFuture<void>
	{
		CPostgresDatabaseBackendSettings Settings;
		Settings.m_nSelectRowsPerBatch = 0;

		CSqlDatabaseClient Database(fg_CreateDatabaseBackendPostgres(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings)));
		auto OpenResult = co_await Database.f_Open().f_Wrap();

		DMibExpectException(OpenResult.f_Access(), DMibErrorDatabaseInstance("PostgreSQL select rows per batch must be at least 1"));

		co_return {};
	};

	DMibTestSuite("Postgres rejects zero pipeline length") -> TCFuture<void>
	{
		CPostgresDatabaseBackendSettings Settings;
		Settings.m_nPipelineLength = 0;

		CSqlDatabaseClient Database(fg_CreateDatabaseBackendPostgres(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings)));
		auto OpenResult = co_await Database.f_Open().f_Wrap();

		DMibExpectException(OpenResult.f_Access(), DMibErrorDatabaseInstance("PostgreSQL pipeline length must be at least 1"));

		co_return {};
	};

	for (CPostgresIntegrationGroup const &Group : gc_PostgresIntegrationGroups)
	{
		DMibTestSuite("Postgres database backend integration {} no TLS"_f << Group.m_pName) -> TCFuture<void>
		{
			co_await fg_RunPostgresDatabaseIntegrationScenario(false, Group);

			co_return {};
		};

		DMibTestSuite("Postgres database backend integration {} TLS"_f << Group.m_pName) -> TCFuture<void>
		{
			co_await fg_RunPostgresDatabaseIntegrationScenario(true, Group);

			co_return {};
		};
	}
}

DMibTestRegister(CPostgresDatabase_Tests, Malterlib::SQL);
