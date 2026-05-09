// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

#include <Mib/SQL/PostgresClient>
#include <Mib/SQL/PostgresDatabase>
#include <Mib/Concurrency/AsyncDestroy>

#include "Test_Malterlib_SQL_DatabaseBackendShared.h"
#include "Test_Malterlib_SQL_DatabaseBackendShared_Internal.h"
#include "Test_Malterlib_SQL_PostgresShared.h"

namespace NMib::NSQL::NTest::NPostgresDatabase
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
			NStr::gc_Str<"fk_retarget_a">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CFkRetargetParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;

	constexpr auto gc_FkRetargetBTable = fg_SqlTable<CFkRetargetParentRow>
		(
			NStr::gc_Str<"fk_retarget_b">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CFkRetargetParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;

	constexpr auto gc_FkRetargetChildV1Table = fg_SqlTable<CFkRetargetChildRow>
		(
			NStr::gc_Str<"fk_retarget_child">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CFkRetargetChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"parent_id">, &CFkRetargetChildRow::m_ParentID)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints
			(
				fg_SqlForeignKey<&CFkRetargetChildRow::m_ParentID>(NStr::gc_Str<"fk_retarget_child_parent_fk">, fg_SqlReferences(NStr::gc_Str<"fk_retarget_a">, NStr::gc_Str<"id">))
			)
		)
	;

	constexpr auto gc_FkRetargetChildV2Table = fg_SqlTable<CFkRetargetChildRow>
		(
			NStr::gc_Str<"fk_retarget_child">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CFkRetargetChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"parent_id">, &CFkRetargetChildRow::m_ParentID)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints
			(
				fg_SqlForeignKey<&CFkRetargetChildRow::m_ParentID>(NStr::gc_Str<"fk_retarget_child_parent_fk">, fg_SqlReferences(NStr::gc_Str<"fk_retarget_b">, NStr::gc_Str<"id">))
			)
		)
	;

	constexpr auto gc_FkRetargetV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"fk_retarget_0001">
			, fg_SqlDatabase(NStr::gc_Str<"fk_retarget_database">, gc_FkRetargetATable, gc_FkRetargetBTable, gc_FkRetargetChildV1Table)
		)
	;
	constexpr auto gc_FkRetargetV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"fk_retarget_0002">
			, fg_SqlDatabase(NStr::gc_Str<"fk_retarget_database">, gc_FkRetargetATable, gc_FkRetargetBTable, gc_FkRetargetChildV2Table)
		)
	;
	constexpr auto gc_FkRetargetV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_FkRetargetV1SchemaVersion));
	constexpr auto gc_FkRetargetSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_FkRetargetV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_FkRetargetV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"fk_retarget_a">))
		)
	;

	struct CUntrackedRebuildRow
	{
		int64 m_ID = 0;
		NStorage::TCOptional<NStr::CStr> m_Note;
	};

	constexpr auto gc_UntrackedRebuildTable = fg_SqlTable<CUntrackedRebuildRow>
		(
			NStr::gc_Str<"untracked_rebuild">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CUntrackedRebuildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"note">, &CUntrackedRebuildRow::m_Note))
		)
	;
	constexpr auto gc_UntrackedRebuildMarkerTable = fg_SqlTable<CFkRetargetParentRow>
		(
			NStr::gc_Str<"untracked_rebuild_marker">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CFkRetargetParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;
	constexpr auto gc_UntrackedRebuildV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"untracked_rebuild_0001">
			, fg_SqlDatabase(NStr::gc_Str<"untracked_rebuild_database">, gc_UntrackedRebuildMarkerTable, gc_UntrackedRebuildTable)
		)
	;
	constexpr auto gc_UntrackedRebuildV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"untracked_rebuild_0002">
			, fg_SqlDatabase(NStr::gc_Str<"untracked_rebuild_database">, gc_UntrackedRebuildMarkerTable, gc_UntrackedRebuildTable)
		)
	;
	constexpr auto gc_UntrackedRebuildV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_UntrackedRebuildV1SchemaVersion));
	constexpr auto gc_UntrackedRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_UntrackedRebuildV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_UntrackedRebuildV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"untracked_rebuild">))
		)
	;

	struct CReturningNarrowRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Code;
		int8 m_Small = 0;
		CSqlDate m_Day;
		NTime::CTime m_At;
		TCSqlArray<CSqlDate> m_Days;
	};

	constexpr auto gc_ReturningNarrowTable = fg_SqlTable<CReturningNarrowRow>
		(
			NStr::gc_Str<"returning_narrow">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CReturningNarrowRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CReturningNarrowRow::m_Code)
				, fg_SqlColumn(NStr::gc_Str<"small">, &CReturningNarrowRow::m_Small)
				, fg_SqlColumn(NStr::gc_Str<"day">, &CReturningNarrowRow::m_Day)
				, fg_SqlColumn(NStr::gc_Str<"at">, &CReturningNarrowRow::m_At)
				, fg_SqlColumn(NStr::gc_Str<"days">, &CReturningNarrowRow::m_Days)
			)
		)
	;
	constexpr auto gc_ReturningNarrowSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration
			(
				fg_SqlSchemaVersion(NStr::gc_Str<"returning_narrow_0001">, fg_SqlDatabase<ESqlDialect::mc_Postgres>(NStr::gc_Str<"returning_narrow_database">, gc_ReturningNarrowTable))
			)
		)
	;
	constexpr auto gc_DeleteReturningNarrowByCode = fg_SqlPreparedDelete(gc_ReturningNarrowTable).f_Where(fg_SqlParamEq<&CReturningNarrowRow::m_Code>());
	constexpr auto gc_UpdateReturningNarrowCodeByCode = fg_SqlPreparedUpdate(gc_ReturningNarrowTable)
		.f_Where(fg_SqlParamEq<&CReturningNarrowRow::m_Code>())
		.f_Set<&CReturningNarrowRow::m_Code>()
	;

	NConcurrency::TCFuture<int32> fg_PostgresServerVersionNum(NConcurrency::TCActor<CPostgresClientActor> _Client);
	NConcurrency::TCFuture<void> fg_ResetPostgresBackendTestSchema(NConcurrency::TCActor<CPostgresClientActor> _Client);
	auto fg_PostgresBackendFactory(CPostgresConnectionSettings const &_Settings)
		-> NFunction::TCFunction<NConcurrency::TCActor<ICSqlDatabaseBackendActor> (ICSqlSchemaVersions const *_pSchemaVersions)>
	;
	NConcurrency::TCFuture<void> fg_TestPostgresIntegrationMigrations(NConcurrency::TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings);
	NConcurrency::TCFuture<void> fg_TestPostgresIntegrationSchemaValidation(NConcurrency::TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings);
	NConcurrency::TCFuture<void> fg_TestPostgresIntegrationColumnDrops(NConcurrency::TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings);
	NConcurrency::TCFuture<void> fg_TestPostgresIntegrationForeignKeys(NConcurrency::TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings);
	NConcurrency::TCFuture<void> fg_TestPostgresIntegrationIndexesAndConstraints(NConcurrency::TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings);
	NConcurrency::TCFuture<void> fg_TestPostgresIntegrationAdoption(NConcurrency::TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings);
	NConcurrency::TCFuture<void> fg_TestPostgresIntegrationAdoptionRefusals(NConcurrency::TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings);
	NConcurrency::TCFuture<void> fg_TestPostgresIntegrationRawSql(NConcurrency::TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings);
	NConcurrency::TCFuture<void> fg_TestPostgresIntegrationPooledConnections(NConcurrency::TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings);
	NConcurrency::TCFuture<void> fg_TestPostgresIntegrationRebuildConcurrency(NConcurrency::TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings);
	NConcurrency::TCFuture<void> fg_TestPostgresIntegrationUntrackedTableObjects(NConcurrency::TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings);
	NConcurrency::TCFuture<void> fg_TestPostgresIntegrationUntrackedForeignKeys(NConcurrency::TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings);
}
