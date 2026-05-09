// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Test_Malterlib_SQL_DatabaseBackendShared.h"
#include "Test_Malterlib_SQL_DatabaseBackendShared_MigrationSchemas.h"

namespace NMib::NSQL::NTest::NDatabaseBackend
{
	constexpr auto gc_SelectVersion1SessionByToken = fg_SqlPreparedSelect(NMib::NSQL::NTest::NVersion1::gc_SessionTable).f_Where
		(
			fg_SqlParamEq<&NMib::NSQL::NTest::NVersion1::CSessionRow::m_Token>()
		)
	;

	constexpr auto gc_SelectLatestSessionByToken = fg_SqlPreparedSelect(NMib::NSQL::NTest::gc_SessionTable).f_Where(fg_SqlParamEq<&NMib::NSQL::NTest::CSessionRow::m_Token>());
	constexpr auto gc_InsertVersion1User = fg_SqlPreparedInsert(NMib::NSQL::NTest::NVersion1::gc_UserTable);

	constexpr auto gc_SelectRenameVersion1ByToken = fg_SqlPreparedSelect(gc_RenameVersion1Table).f_Where(fg_SqlParamEq<&CRenameVersion1Row::m_OldToken>());

	constexpr auto gc_SelectRenameVersion2ByToken = fg_SqlPreparedSelect(gc_RenameVersion2Table).f_Where(fg_SqlParamEq<&CRenameVersion2Row::m_Token>());

	struct CRenameConstrainedVersion2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Token;
	};

	constexpr auto gc_RenameConstrainedVersion2Table = fg_SqlTable<CRenameConstrainedVersion2Row>
		(
			NStr::gc_Str<"constrained_sessions_renamed">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRenameConstrainedVersion2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"token">, &CRenameConstrainedVersion2Row::m_Token)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlCheck(NStr::gc_Str<"constrained_sessions_token_check">, NStr::gc_Str<"length(token) > 0">))
		)
	;

	constexpr auto gc_RenameConstrainedVersion1Database = fg_SqlDatabase(NStr::gc_Str<"database_backend_constrained_rename_test">, gc_RenameConstrainedVersion1Table);
	constexpr auto gc_RenameConstrainedVersion2Database = fg_SqlDatabase(NStr::gc_Str<"database_backend_constrained_rename_test">, gc_RenameConstrainedVersion2Table);
	constexpr auto gc_RenameConstrainedVersion1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"rename_constrained_0001">, gc_RenameConstrainedVersion1Database);
	constexpr auto gc_RenameConstrainedVersion2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"rename_constrained_0002">, gc_RenameConstrainedVersion2Database);
	constexpr auto gc_RenameConstrainedVersion1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RenameConstrainedVersion1SchemaVersion));
	constexpr auto gc_RenameConstrainedSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RenameConstrainedVersion1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RenameConstrainedVersion2SchemaVersion, fg_SqlRenameTable(NStr::gc_Str<"legacy_constrained_sessions">, NStr::gc_Str<"constrained_sessions_renamed">))
		)
	;

	constexpr auto gc_SelectRenameConstrainedVersion2ByToken = fg_SqlPreparedSelect(gc_RenameConstrainedVersion2Table).f_Where(fg_SqlParamEq<&CRenameConstrainedVersion2Row::m_Token>());

	struct CChecksumMismatchRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Email;
		NStr::CStr m_Name;
	};

	constexpr auto gc_ChecksumMismatchTable = fg_SqlTable<CChecksumMismatchRow>
		(
			NStr::gc_Str<"people">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CChecksumMismatchRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"email">, &CChecksumMismatchRow::m_Email)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CChecksumMismatchRow::m_Name)
			)
		)
	;

	constexpr auto gc_ChecksumMismatchDatabase = fg_SqlDatabase(NStr::gc_Str<"database_backend_test">, gc_ChecksumMismatchTable);

	constexpr auto gc_ChecksumMismatchSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"0001">, gc_ChecksumMismatchDatabase);
	constexpr auto gc_ChecksumMismatchSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_ChecksumMismatchSchemaVersion));

	struct CRequiredColumnVersion1Row
	{
		int64 m_ID = 0;
	};

	struct CRequiredColumnVersion2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_RequiredValue;
	};

	constexpr auto gc_RequiredColumnVersion1Table = fg_SqlTable<CRequiredColumnVersion1Row>
		(
			NStr::gc_Str<"required_column_test">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRequiredColumnVersion1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement))
		)
	;

	constexpr auto gc_RequiredColumnVersion2Table = fg_SqlTable<CRequiredColumnVersion2Row>
		(
			NStr::gc_Str<"required_column_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRequiredColumnVersion2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"required_value">, &CRequiredColumnVersion2Row::m_RequiredValue)
			)
		)
	;

	constexpr auto gc_RequiredColumnVersion1Database = fg_SqlDatabase(NStr::gc_Str<"required_column_database">, gc_RequiredColumnVersion1Table);
	constexpr auto gc_RequiredColumnVersion2Database = fg_SqlDatabase(NStr::gc_Str<"required_column_database">, gc_RequiredColumnVersion2Table);
	constexpr auto gc_RequiredColumnVersion1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"required_0001">, gc_RequiredColumnVersion1Database);
	constexpr auto gc_RequiredColumnVersion2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"required_0002">, gc_RequiredColumnVersion2Database);
	constexpr auto gc_RequiredColumnVersion1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RequiredColumnVersion1SchemaVersion));
	constexpr auto gc_RequiredColumnSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RequiredColumnVersion1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RequiredColumnVersion2SchemaVersion)
		)
	;

	// SQLite needs a rebuild to add a UNIQUE column.
	struct CUniqueAddV1Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Name;
	};

	struct CUniqueAddV2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Name;
		NStorage::TCOptional<NStr::CStr> m_Code;
	};

	constexpr auto gc_UniqueAddV1Table = fg_SqlTable<CUniqueAddV1Row>
		(
			NStr::gc_Str<"unique_add_migration">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CUniqueAddV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CUniqueAddV1Row::m_Name)
			)
		)
	;

	constexpr auto gc_UniqueAddV2Table = fg_SqlTable<CUniqueAddV2Row>
		(
			NStr::gc_Str<"unique_add_migration">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CUniqueAddV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CUniqueAddV2Row::m_Name)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CUniqueAddV2Row::m_Code, ESqlColumnFlag::mc_Unique)
			)
		)
	;

	constexpr auto gc_UniqueAddV1Database = fg_SqlDatabase(NStr::gc_Str<"unique_add_database">, gc_UniqueAddV1Table);
	constexpr auto gc_UniqueAddV2Database = fg_SqlDatabase(NStr::gc_Str<"unique_add_database">, gc_UniqueAddV2Table);
	constexpr auto gc_UniqueAddV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"unique_add_0001">, gc_UniqueAddV1Database);
	constexpr auto gc_UniqueAddV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"unique_add_0002">, gc_UniqueAddV2Database);
	constexpr auto gc_UniqueAddV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_UniqueAddV1SchemaVersion));
	constexpr auto gc_UniqueAddSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_UniqueAddV1SchemaVersion), fg_SqlSchemaMigration(gc_UniqueAddV2SchemaVersion));

	constexpr auto gc_InsertUniqueAddV1 = fg_SqlPreparedInsert(gc_UniqueAddV1Table);
	constexpr auto gc_InsertUniqueAddV2 = fg_SqlPreparedInsert(gc_UniqueAddV2Table);
	constexpr auto gc_SelectUniqueAddByName = fg_SqlPreparedSelect(gc_UniqueAddV2Table).f_Where(fg_SqlParamEq<&CUniqueAddV2Row::m_Name>());

	struct CBackfillV1Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Value;
	};

	struct CBackfillV2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Value;
		NStorage::TCOptional<NStr::CStr> m_Copy;
	};

	constexpr auto gc_BackfillV1Table = fg_SqlTable<CBackfillV1Row>
		(
			NStr::gc_Str<"backfill_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CBackfillV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CBackfillV1Row::m_Value)
			)
		)
	;

	constexpr auto gc_BackfillV2Table = fg_SqlTable<CBackfillV2Row>
		(
			NStr::gc_Str<"backfill_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CBackfillV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CBackfillV2Row::m_Value)
				, fg_SqlColumn(NStr::gc_Str<"copy">, &CBackfillV2Row::m_Copy)
			)
		)
	;

	constexpr auto gc_InsertBackfillV1 = fg_SqlPreparedInsert(gc_BackfillV1Table);
	constexpr auto gc_BackfillV1Database = fg_SqlDatabase(NStr::gc_Str<"backfill_database">, gc_BackfillV1Table);
	constexpr auto gc_BackfillV2Database = fg_SqlDatabase(NStr::gc_Str<"backfill_database">, gc_BackfillV2Table);
	constexpr auto gc_BackfillV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"backfill_0001">, gc_BackfillV1Database);
	constexpr auto gc_BackfillV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"backfill_0002">, gc_BackfillV2Database);
	constexpr auto gc_BackfillV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_BackfillV1SchemaVersion));
	// This backfill fails because migration operations run before the additive pass creates the new copy column.
	constexpr auto gc_BackfillV2SchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_BackfillV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_BackfillV2SchemaVersion, fg_SqlUpdateColumnSql(NStr::gc_Str<"backfill_test">, NStr::gc_Str<"copy">, NStr::gc_Str<"value">))
		)
	;

	struct CAddDefaultV1Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Name;
	};

	struct CAddDefaultV2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Name;
		NStorage::TCOptional<NStr::CStr> m_CreatedAt;
	};

	constexpr auto gc_AddDefaultV1Table = fg_SqlTable<CAddDefaultV1Row>
		(
			NStr::gc_Str<"add_default_expr">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAddDefaultV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CAddDefaultV1Row::m_Name)
			)
		)
	;

	constexpr auto gc_AddDefaultV2Table = fg_SqlTable<CAddDefaultV2Row>
		(
			NStr::gc_Str<"add_default_expr">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAddDefaultV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CAddDefaultV2Row::m_Name)
				, fg_SqlColumn(NStr::gc_Str<"created_at">, &CAddDefaultV2Row::m_CreatedAt, ESqlColumnFlag::mc_None, NStr::gc_Str<"CURRENT_TIMESTAMP">)
			)
		)
	;

	constexpr auto gc_InsertAddDefaultV1 = fg_SqlPreparedInsert(gc_AddDefaultV1Table);
	constexpr auto gc_SelectAddDefaultV2ByName = fg_SqlPreparedSelect(gc_AddDefaultV2Table).f_Where(fg_SqlParamEq<&CAddDefaultV2Row::m_Name>());

	constexpr auto gc_AddDefaultV1Database = fg_SqlDatabase(NStr::gc_Str<"add_default_database">, gc_AddDefaultV1Table);
	constexpr auto gc_AddDefaultV2Database = fg_SqlDatabase(NStr::gc_Str<"add_default_database">, gc_AddDefaultV2Table);
	constexpr auto gc_AddDefaultV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"add_default_0001">, gc_AddDefaultV1Database);
	constexpr auto gc_AddDefaultV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"add_default_0002">, gc_AddDefaultV2Database);
	constexpr auto gc_AddDefaultV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AddDefaultV1SchemaVersion));
	constexpr auto gc_AddDefaultV2SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AddDefaultV1SchemaVersion), fg_SqlSchemaMigration(gc_AddDefaultV2SchemaVersion));

	// The new table appears first in the declaration but needs the key names that the renamed table still holds.
	constexpr auto gc_ReusedKeyNamesOrdersTable = fg_SqlTable<CRebuildKeepParentRow>
		(
			NStr::gc_Str<"reused_key_orders">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepParentRow::m_ID), fg_SqlColumn(NStr::gc_Str<"code">, &CRebuildKeepParentRow::m_Code))
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlPrimaryKey(NStr::gc_Str<"reused_key_orders_pk">, NStr::gc_Str<"id">), fg_SqlUnique(NStr::gc_Str<"reused_key_orders_code_key">, NStr::gc_Str<"code">))
		)
	;

	constexpr auto gc_ReusedKeyNamesArchivedTable = fg_SqlTable<CRebuildKeepParentRow>
		(
			NStr::gc_Str<"reused_key_archived_orders">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepParentRow::m_ID), fg_SqlColumn(NStr::gc_Str<"code">, &CRebuildKeepParentRow::m_Code))
			, fg_SqlIndexes()
			, fg_SqlConstraints
			(
				fg_SqlPrimaryKey(NStr::gc_Str<"reused_key_archived_orders_pk">, NStr::gc_Str<"id">)
				, fg_SqlUnique(NStr::gc_Str<"reused_key_archived_orders_code_key">, NStr::gc_Str<"code">)
			)
		)
	;

	constexpr auto gc_InsertReusedKeyNamesOrders = fg_SqlPreparedInsert(gc_ReusedKeyNamesOrdersTable);
	constexpr auto gc_InsertReusedKeyNamesArchived = fg_SqlPreparedInsert(gc_ReusedKeyNamesArchivedTable);
	constexpr auto gc_ReusedKeyNamesV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"reused_key_names_0001">
			, fg_SqlDatabase(NStr::gc_Str<"reused_key_names_database">, gc_ReusedKeyNamesOrdersTable)
		)
	;
	constexpr auto gc_ReusedKeyNamesV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"reused_key_names_0002">
			, fg_SqlDatabase(NStr::gc_Str<"reused_key_names_database">, gc_ReusedKeyNamesOrdersTable, gc_ReusedKeyNamesArchivedTable)
		)
	;
	constexpr auto gc_ReusedKeyNamesV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_ReusedKeyNamesV1SchemaVersion));
	constexpr auto gc_ReusedKeyNamesSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_ReusedKeyNamesV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_ReusedKeyNamesV2SchemaVersion, fg_SqlRenameTable(NStr::gc_Str<"reused_key_orders">, NStr::gc_Str<"reused_key_archived_orders">))
		)
	;

	// The rebuild needs the key names that the retained table still holds.
	constexpr auto gc_MovedKeyNamesAccountsV1Table = fg_SqlTable<CRebuildKeepParentRow>
		(
			NStr::gc_Str<"moved_key_accounts">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepParentRow::m_ID), fg_SqlColumn(NStr::gc_Str<"code">, &CRebuildKeepParentRow::m_Code))
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlPrimaryKey(NStr::gc_Str<"moved_key_shared_pk">, NStr::gc_Str<"id">), fg_SqlUnique(NStr::gc_Str<"moved_key_shared_code_key">, NStr::gc_Str<"code">))
		)
	;

	constexpr auto gc_MovedKeyNamesAccountsV2Table = fg_SqlTable<CRebuildKeepParentRow>
		(
			NStr::gc_Str<"moved_key_accounts">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepParentRow::m_ID), fg_SqlColumn(NStr::gc_Str<"code">, &CRebuildKeepParentRow::m_Code))
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlPrimaryKey(NStr::gc_Str<"moved_key_accounts_pk">, NStr::gc_Str<"id">), fg_SqlUnique(NStr::gc_Str<"moved_key_accounts_code_key">, NStr::gc_Str<"code">))
		)
	;

	constexpr auto gc_MovedKeyNamesProfilesV1Table = fg_SqlTable<CRebuildKeepParentRow>
		(
			NStr::gc_Str<"moved_key_profiles">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepParentRow::m_ID), fg_SqlColumn(NStr::gc_Str<"code">, &CRebuildKeepParentRow::m_Code))
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlPrimaryKey(NStr::gc_Str<"moved_key_profiles_pk">, NStr::gc_Str<"id">), fg_SqlUnique(NStr::gc_Str<"moved_key_profiles_code_key">, NStr::gc_Str<"code">))
		)
	;

	constexpr auto gc_MovedKeyNamesProfilesV2Table = fg_SqlTable<CRebuildKeepParentRow>
		(
			NStr::gc_Str<"moved_key_profiles">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepParentRow::m_ID), fg_SqlColumn(NStr::gc_Str<"code">, &CRebuildKeepParentRow::m_Code))
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlPrimaryKey(NStr::gc_Str<"moved_key_shared_pk">, NStr::gc_Str<"id">), fg_SqlUnique(NStr::gc_Str<"moved_key_shared_code_key">, NStr::gc_Str<"code">))
		)
	;

	constexpr auto gc_InsertMovedKeyNamesAccountsV1 = fg_SqlPreparedInsert(gc_MovedKeyNamesAccountsV1Table);
	constexpr auto gc_InsertMovedKeyNamesProfilesV1 = fg_SqlPreparedInsert(gc_MovedKeyNamesProfilesV1Table);
	constexpr auto gc_InsertMovedKeyNamesAccounts = fg_SqlPreparedInsert(gc_MovedKeyNamesAccountsV2Table);
	constexpr auto gc_InsertMovedKeyNamesProfiles = fg_SqlPreparedInsert(gc_MovedKeyNamesProfilesV2Table);
	constexpr auto gc_MovedKeyNamesV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"moved_key_names_0001">
			, fg_SqlDatabase(NStr::gc_Str<"moved_key_names_database">, gc_MovedKeyNamesAccountsV1Table, gc_MovedKeyNamesProfilesV1Table)
		)
	;
	constexpr auto gc_MovedKeyNamesV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"moved_key_names_0002">
			, fg_SqlDatabase(NStr::gc_Str<"moved_key_names_database">, gc_MovedKeyNamesAccountsV2Table, gc_MovedKeyNamesProfilesV2Table)
		)
	;
	constexpr auto gc_MovedKeyNamesV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_MovedKeyNamesV1SchemaVersion));
	constexpr auto gc_MovedKeyNamesSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_MovedKeyNamesV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_MovedKeyNamesV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"moved_key_profiles">))
		)
	;

	struct CDropFunctionIndexV1Row
	{
		int64 m_ID = 0;
		int64 m_Length = 0;
		NStr::CStr m_Title;
	};

	struct CDropFunctionIndexV2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Title;
	};

	// The dropped column shares a name with a function in an unrelated index expression.
	constexpr auto gc_DropFunctionIndexV1Table = fg_SqlTable<CDropFunctionIndexV1Row>
		(
			NStr::gc_Str<"drop_function_index_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropFunctionIndexV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"length">, &CDropFunctionIndexV1Row::m_Length)
				, fg_SqlColumn(NStr::gc_Str<"title">, &CDropFunctionIndexV1Row::m_Title)
			)
		)
	;

	constexpr auto gc_DropFunctionIndexV2Table = fg_SqlTable<CDropFunctionIndexV2Row>
		(
			NStr::gc_Str<"drop_function_index_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropFunctionIndexV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"title">, &CDropFunctionIndexV2Row::m_Title)
			)
		)
	;

	constexpr auto gc_InsertDropFunctionIndexV1 = fg_SqlPreparedInsert(gc_DropFunctionIndexV1Table);
	constexpr auto gc_InsertDropFunctionIndexV2 = fg_SqlPreparedInsert(gc_DropFunctionIndexV2Table);
	constexpr auto gc_DropFunctionIndexV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"drop_function_index_0001">
			, fg_SqlDatabase(NStr::gc_Str<"drop_function_index_database">, gc_DropFunctionIndexV1Table)
		)
	;
	constexpr auto gc_DropFunctionIndexV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"drop_function_index_0002">
			, fg_SqlDatabase(NStr::gc_Str<"drop_function_index_database">, gc_DropFunctionIndexV2Table)
		)
	;
	constexpr auto gc_DropFunctionIndexV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_DropFunctionIndexV1SchemaVersion));
	constexpr auto gc_DropFunctionIndexSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_DropFunctionIndexV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_DropFunctionIndexV2SchemaVersion, fg_SqlDropColumn(NStr::gc_Str<"drop_function_index_test">, NStr::gc_Str<"length">))
		)
	;

	// Identical layouts on different tables still need separate prepared statements.
	struct CSameShapeRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Value;
	};

	constexpr auto gc_SameShapeATable = fg_SqlTable<CSameShapeRow>
		(
			NStr::gc_Str<"same_shape_a">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CSameShapeRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CSameShapeRow::m_Value)
			)
		)
	;

	constexpr auto gc_SameShapeBTable = fg_SqlTable<CSameShapeRow>
		(
			NStr::gc_Str<"same_shape_b">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CSameShapeRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CSameShapeRow::m_Value)
			)
		)
	;

	constexpr auto gc_InsertSameShapeA = fg_SqlPreparedInsert(gc_SameShapeATable);
	constexpr auto gc_InsertSameShapeB = fg_SqlPreparedInsert(gc_SameShapeBTable);

	constexpr auto gc_SameShapeDatabase = fg_SqlDatabase(NStr::gc_Str<"same_shape_database">, gc_SameShapeATable, gc_SameShapeBTable);
	constexpr auto gc_SameShapeSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"same_shape_0001">, gc_SameShapeDatabase);
	constexpr auto gc_SameShapeSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_SameShapeSchemaVersion));

	constexpr auto gc_TransformVersion1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"transform_0001">, gc_RebuildVersion2Database);
	constexpr auto gc_TransformVersion2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"transform_0002">, gc_RebuildVersion2Database);
	constexpr auto gc_TransformVersion1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_TransformVersion1SchemaVersion));
	constexpr auto gc_TransformSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_TransformVersion1SchemaVersion)
			, fg_SqlSchemaMigration(gc_TransformVersion2SchemaVersion, fg_SqlUpdateColumnSql(NStr::gc_Str<"rebuild_test">, NStr::gc_Str<"token">, NStr::gc_Str<"'transformed-token'">))
		)
	;

	// Inserting version 2 changes version 3's predecessor in the compiled schema, so its checksum differs from the one already recorded.
	constexpr auto gc_HistoryGapV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"history_gap_0001">, gc_RebuildVersion2Database);
	constexpr auto gc_HistoryGapV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"history_gap_0002">, gc_RebuildVersion2Database);
	constexpr auto gc_HistoryGapV3SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"history_gap_0003">, gc_RebuildVersion2Database);
	constexpr auto gc_HistoryGapAppliedSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_HistoryGapV1SchemaVersion), fg_SqlSchemaMigration(gc_HistoryGapV3SchemaVersion));
	constexpr auto gc_HistoryGapSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_HistoryGapV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_HistoryGapV2SchemaVersion, fg_SqlUpdateColumnSql(NStr::gc_Str<"rebuild_test">, NStr::gc_Str<"token">, NStr::gc_Str<"'history-gap-backfilled'">))
			, fg_SqlSchemaMigration(gc_HistoryGapV3SchemaVersion)
		)
	;

	// Every version ID is present. Only the recorded order reveals that the database followed a different history.
	constexpr auto gc_HistoryOrderV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"history_order_0001">, gc_RebuildVersion2Database);
	constexpr auto gc_HistoryOrderV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"history_order_0002">, gc_RebuildVersion2Database);
	constexpr auto gc_HistoryOrderV3SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"history_order_0003">, gc_RebuildVersion2Database);
	constexpr auto gc_HistoryOrderAppliedSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_HistoryOrderV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_HistoryOrderV2SchemaVersion)
			, fg_SqlSchemaMigration(gc_HistoryOrderV3SchemaVersion)
		)
	;
	constexpr auto gc_HistoryOrderSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_HistoryOrderV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_HistoryOrderV3SchemaVersion)
			, fg_SqlSchemaMigration(gc_HistoryOrderV2SchemaVersion)
		)
	;

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseMigration(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_Version1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			auto Version1UserID = co_await Version1Database.template f_InsertReturning<&NMib::NSQL::NTest::NVersion1::CUserRow::m_ID, gc_InsertVersion1User>
				(
					NStr::CStr("migration-user@example.com")
					, NStorage::TCOptional<NStr::CStr>()
				)
			;

			NMib::NSQL::NTest::NVersion1::CSessionRow Version1Session;
			Version1Session.m_UserID = Version1UserID;
			Version1Session.m_Token = "migration-token";
			co_await Version1Database.f_Insert(NMib::NSQL::NTest::NVersion1::gc_SessionTable, fg_Move(Version1Session));

			DMibTestCategory("Before migration data check") -> NConcurrency::TCFuture<void>
			{
				auto Rows = Version1Database.template f_Query<gc_SelectVersion1SessionByToken>(NStr::CStr("migration-token"));
				umint nRows = 0;

				for (auto iBatch = co_await fg_Move(Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
				{
					for (auto const &pRow : *iBatch)
					{
						++nRows;
						DMibExpect(pRow->m_Data.m_UserID, ==, Version1UserID)(ETestFlag_Aggregated);
						DMibExpect(pRow->m_Data.m_Token, ==, NStr::CStr("migration-token"))(ETestFlag_Aggregated);
					}
				}

				DMibExpect(nRows, ==, umint(1));

				co_return {};
			};
		}

		CSqlDatabaseClient LatestDatabase(_fCreateBackend(&NMib::NSQL::NTest::NMigrations::gc_SchemaVersions));
		co_await LatestDatabase.f_Open();
		co_await LatestDatabase.f_ApplySchema();

		DMibTestCategory("After migration data check") -> NConcurrency::TCFuture<void>
		{
			auto Rows = LatestDatabase.template f_Query<gc_SelectLatestSessionByToken>(NStr::CStr("migration-token"));
			umint nRows = 0;

			for (auto iBatch = co_await fg_Move(Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
			{
				for (auto const &pRow : *iBatch)
				{
					++nRows;
					DMibExpect(pRow->m_Data.m_UserID, ==, uint64(1))(ETestFlag_Aggregated);
					DMibExpect(pRow->m_Data.m_Token, ==, NStr::CStr("migration-token"))(ETestFlag_Aggregated);
				}
			}

			DMibExpect(nRows, ==, umint(1));

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRenameMigration(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_RenameVersion1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			CRenameVersion1Row Row;
			Row.m_OldToken = "rename-token";
			co_await Version1Database.f_Insert(gc_RenameVersion1Table, fg_Move(Row));

			DMibTestCategory("Before rename migration data check") -> NConcurrency::TCFuture<void>
			{
				auto Rows = Version1Database.template f_Query<gc_SelectRenameVersion1ByToken>(NStr::CStr("rename-token"));
				umint nRows = 0;

				for (auto iBatch = co_await fg_Move(Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
				{
					for (auto const &pRow : *iBatch)
					{
						++nRows;
						DMibExpect(pRow->m_Data.m_OldToken, ==, NStr::CStr("rename-token"))(ETestFlag_Aggregated);
					}
				}

				DMibExpect(nRows, ==, umint(1));

				co_return {};
			};
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_RenameSchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("After rename migration data check") -> NConcurrency::TCFuture<void>
		{
			auto Rows = Version2Database.template f_Query<gc_SelectRenameVersion2ByToken>(NStr::CStr("rename-token"));
			umint nRows = 0;

			for (auto iBatch = co_await fg_Move(Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
			{
				for (auto const &pRow : *iBatch)
				{
					++nRows;
					DMibExpect(pRow->m_Data.m_Token, ==, NStr::CStr("rename-token"))(ETestFlag_Aggregated);
				}
			}

			DMibExpect(nRows, ==, umint(1));

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRenameConstrainedMigration(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_RenameConstrainedVersion1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			CRenameConstrainedVersion1Row Row;
			Row.m_Token = "rename-constrained-token";
			co_await Version1Database.f_Insert(gc_RenameConstrainedVersion1Table, fg_Move(Row));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_RenameConstrainedSchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("After constrained rename migration data check") -> NConcurrency::TCFuture<void>
		{
			auto Rows = Version2Database.template f_Query<gc_SelectRenameConstrainedVersion2ByToken>(NStr::CStr("rename-constrained-token"));
			umint nRows = 0;

			for (auto iBatch = co_await fg_Move(Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
			{
				for (auto const &pRow : *iBatch)
				{
					++nRows;
					DMibExpect(pRow->m_Data.m_Token, ==, NStr::CStr("rename-constrained-token"))(ETestFlag_Aggregated);
				}
			}

			DMibExpect(nRows, ==, umint(1));

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseReusedKeyNamesMigration(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_ReusedKeyNamesV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();
			co_await Version1Database.template f_Insert<gc_InsertReusedKeyNamesOrders>(int64(1), NStr::CStr("archived"));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_ReusedKeyNamesSchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("Both tables enforce their keys after the names move") -> NConcurrency::TCFuture<void>
		{
			auto DuplicateArchived = co_await Version2Database.template f_Insert<gc_InsertReusedKeyNamesArchived>(int64(2), NStr::CStr("archived")).f_Wrap();
			DMibExpect(bool(DuplicateArchived), ==, false);

			co_await Version2Database.template f_Insert<gc_InsertReusedKeyNamesOrders>(int64(1), NStr::CStr("archived"));

			auto DuplicateOrder = co_await Version2Database.template f_Insert<gc_InsertReusedKeyNamesOrders>(int64(1), NStr::CStr("other")).f_Wrap();
			DMibExpect(bool(DuplicateOrder), ==, false);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseMovedKeyNamesMigration(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_MovedKeyNamesV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();
			co_await Version1Database.template f_Insert<gc_InsertMovedKeyNamesAccountsV1>(int64(1), NStr::CStr("account"));
			co_await Version1Database.template f_Insert<gc_InsertMovedKeyNamesProfilesV1>(int64(1), NStr::CStr("profile"));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_MovedKeyNamesSchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("Both tables enforce their keys after the names move") -> NConcurrency::TCFuture<void>
		{
			auto DuplicateAccountID = co_await Version2Database.template f_Insert<gc_InsertMovedKeyNamesAccounts>(int64(1), NStr::CStr("other")).f_Wrap();
			DMibExpect(bool(DuplicateAccountID), ==, false);

			auto DuplicateAccountCode = co_await Version2Database.template f_Insert<gc_InsertMovedKeyNamesAccounts>(int64(2), NStr::CStr("account")).f_Wrap();
			DMibExpect(bool(DuplicateAccountCode), ==, false);

			auto DuplicateProfileID = co_await Version2Database.template f_Insert<gc_InsertMovedKeyNamesProfiles>(int64(1), NStr::CStr("other")).f_Wrap();
			DMibExpect(bool(DuplicateProfileID), ==, false);

			auto DuplicateProfileCode = co_await Version2Database.template f_Insert<gc_InsertMovedKeyNamesProfiles>(int64(2), NStr::CStr("profile")).f_Wrap();
			DMibExpect(bool(DuplicateProfileCode), ==, false);

			co_await Version2Database.template f_Insert<gc_InsertMovedKeyNamesAccounts>(int64(2), NStr::CStr("profile"));
			co_await Version2Database.template f_Insert<gc_InsertMovedKeyNamesProfiles>(int64(2), NStr::CStr("account"));

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropColumnKeepsFunctionIndex(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_DropFunctionIndexV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();
			co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE UNIQUE INDEX drop_function_index_title_length ON drop_function_index_test (length /* count characters */ (title))"));
			co_await Version1Database.template f_Insert<gc_InsertDropFunctionIndexV1>(int64(3), NStr::CStr("abc"));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_DropFunctionIndexSchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("Index on a function named like the dropped column still enforces uniqueness") -> NConcurrency::TCFuture<void>
		{
			auto SameLength = co_await Version2Database.template f_Insert<gc_InsertDropFunctionIndexV2>(NStr::CStr("xyz")).f_Wrap();
			DMibExpect(bool(SameLength), ==, false);

			co_await Version2Database.template f_Insert<gc_InsertDropFunctionIndexV2>(NStr::CStr("abcd"));

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseUnknownVersionValidation(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_RenameVersion1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();
		}

		CSqlDatabaseClient UnknownVersionDatabase(_fCreateBackend(&gc_SchemaVersions));
		co_await UnknownVersionDatabase.f_Open();

		auto ApplySchemaResult = co_await UnknownVersionDatabase.f_ApplySchema().f_Wrap();

		DMibExpect(bool(ApplySchemaResult), ==, false);

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseChecksumValidation(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Database(_fCreateBackend(&gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();
		}

		CSqlDatabaseClient ChecksumMismatchDatabase(_fCreateBackend(&gc_ChecksumMismatchSchemaVersions));
		co_await ChecksumMismatchDatabase.f_Open();

		auto ApplySchemaResult = co_await ChecksumMismatchDatabase.f_ApplySchema().f_Wrap();

		DMibExpect(bool(ApplySchemaResult), ==, false);

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRequiredColumnValidation(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_RequiredColumnVersion1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_RequiredColumnSchemaVersions));
		co_await Version2Database.f_Open();

		auto ApplySchemaResult = co_await Version2Database.f_ApplySchema().f_Wrap();

		DMibExpect(bool(ApplySchemaResult), ==, false);

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseAddUniqueColumnMigration(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_UniqueAddV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.template f_Insert<gc_InsertUniqueAddV1>(NStr::CStr("first"));
			co_await Version1Database.template f_Insert<gc_InsertUniqueAddV1>(NStr::CStr("second"));
		}

		// SQLite needs a rebuild to add UNIQUE because ALTER TABLE ADD COLUMN rejects a unique column.
		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_UniqueAddSchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("Unique column added and enforced") -> NConcurrency::TCFuture<void>
		{
			umint nFirst = co_await Version2Database.template f_Count<gc_SelectUniqueAddByName>(NStr::CStr("first"));
			DMibExpect(nFirst, ==, umint(1))(ETestFlag_Aggregated);

			co_await Version2Database.template f_Insert<gc_InsertUniqueAddV2>(NStr::CStr("third"), NStorage::TCOptional<NStr::CStr>(NStr::CStr("CODE")));

			auto DuplicateResult = co_await Version2Database.template f_Insert<gc_InsertUniqueAddV2>(NStr::CStr("fourth"), NStorage::TCOptional<NStr::CStr>(NStr::CStr("CODE"))).f_Wrap();
			DMibExpect(bool(DuplicateResult), ==, false)(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseBackfillOfAddedColumn(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_BackfillV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.template f_Insert<gc_InsertBackfillV1>(NStr::CStr("backfill"));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_BackfillV2SchemaVersions));
		co_await Version2Database.f_Open();

		DMibTestCategory("Backfill of a column the same version adds is rejected") -> NConcurrency::TCFuture<void>
		{
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseAddColumnWithExpressionDefault(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_AddDefaultV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.template f_Insert<gc_InsertAddDefaultV1>(NStr::CStr("row-one"));
		}

		// SQLite needs a rebuild to add a nonconstant default to a populated table.
		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_AddDefaultV2SchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("Column with expression default added to existing rows") -> NConcurrency::TCFuture<void>
		{
			auto Row = co_await Version2Database.template f_QueryOne<gc_SelectAddDefaultV2ByName>(NStr::CStr("row-one"));
			DMibExpect(Row.m_Name, ==, NStr::CStr("row-one"))(ETestFlag_Aggregated);
			DMibExpect(bool(Row.m_CreatedAt), ==, true)(ETestFlag_Aggregated);
			if (Row.m_CreatedAt)
				DMibExpect(Row.m_CreatedAt->f_IsEmpty(), ==, false)(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseSameShapedTablePreparedCache(FCreateBackend _fCreateBackend)
	{
		CSqlDatabaseClient Database(_fCreateBackend(&gc_SameShapeSchemaVersions));
		co_await Database.f_Open();
		co_await Database.f_ApplySchema();

		co_await Database.template f_Insert<gc_InsertSameShapeA>(NStr::CStr("a-value"));
		co_await Database.template f_Insert<gc_InsertSameShapeB>(NStr::CStr("b-value"));

		DMibTestCategory("Same-shaped tables keep separate prepared SQL") -> NConcurrency::TCFuture<void>
		{
			// Raw SQL bypasses the prepared cache under test.
			auto CountA = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM same_shape_a"));
			DMibExpect(CountA.m_Rows.f_GetLen(), ==, umint(1))(ETestFlag_Aggregated);
			DMibExpect(CountA.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1))(ETestFlag_Aggregated);

			auto CountB = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM same_shape_b"));
			DMibExpect(CountB.m_Rows.f_GetLen(), ==, umint(1))(ETestFlag_Aggregated);
			DMibExpect(CountB.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1))(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRenameColumnWithCheck(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_RenamedCheckV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_RenamedCheckSchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("Renamed column keeps its CHECK") -> NConcurrency::TCFuture<void>
		{
			auto ShortResult = co_await Version2Database.template f_Insert<gc_InsertRenamedCheckV2>(NStr::CStr("abc")).f_Wrap();
			DMibExpect(bool(ShortResult), ==, false)(ETestFlag_Aggregated);

			co_await Version2Database.template f_Insert<gc_InsertRenamedCheckV2>(NStr::CStr("abcd"));

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseHistoryGapValidation(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient AppliedDatabase(_fCreateBackend(&gc_HistoryGapAppliedSchemaVersions));
			co_await AppliedDatabase.f_Open();
			co_await AppliedDatabase.f_ApplySchema();

			CRebuildVersion2Row Row;
			Row.m_Token = "history-gap-original";
			co_await AppliedDatabase.f_Insert(gc_RebuildVersion2Table, fg_Move(Row));
		}

		CSqlDatabaseClient Database(_fCreateBackend(&gc_HistoryGapSchemaVersions));
		co_await Database.f_Open();

		auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
		DMibExpect(bool(ApplyResult), ==, false);
		if (!ApplyResult)
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("history_gap_0003") >= aint(0), ==, true);

		umint nOriginal = co_await Database.template f_Count<gc_SelectRebuildVersion2ByToken>(NStr::CStr("history-gap-original"));
		DMibExpect(nOriginal, ==, umint(1));

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseHistoryOrderValidation(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient AppliedDatabase(_fCreateBackend(&gc_HistoryOrderAppliedSchemaVersions));
			co_await AppliedDatabase.f_Open();
			co_await AppliedDatabase.f_ApplySchema();
		}

		CSqlDatabaseClient Database(_fCreateBackend(&gc_HistoryOrderSchemaVersions));
		co_await Database.f_Open();

		auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
		DMibExpect(bool(ApplyResult), ==, false);
		if (!ApplyResult)
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("checksum mismatch") >= aint(0), ==, true);

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseTransformMigration(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_TransformVersion1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			CRebuildVersion2Row Row;
			Row.m_Token = "original-token";
			co_await Version1Database.f_Insert(gc_RebuildVersion2Table, fg_Move(Row));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_TransformSchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		auto Rows = Version2Database.template f_Query<gc_SelectRebuildVersion2ByToken>(NStr::CStr("transformed-token"));
		umint nRows = 0;

		for (auto iBatch = co_await fg_Move(Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
		{
			for (auto const &pRow : *iBatch)
			{
				++nRows;
				DMibExpect(pRow->m_Data.m_Token, ==, NStr::CStr("transformed-token"))(ETestFlag_Aggregated);
			}
		}

		DMibExpect(nRows, ==, umint(1));

		co_return {};
	}
}
