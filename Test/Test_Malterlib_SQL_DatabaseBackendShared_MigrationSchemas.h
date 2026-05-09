// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

#include "Test_Malterlib_SQL_DatabaseBackendShared.h"

namespace NMib::NSQL::NTest::NDatabaseBackend
{
	struct CRenameVersion1Row
	{
		int64 m_ID = 0;
		NStr::CStr m_OldToken;
	};

	struct CRenameVersion2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Token;
	};

	constexpr auto gc_RenameVersion1Table = fg_SqlTable<CRenameVersion1Row>
		(
			NStr::gc_Str<"legacy_sessions">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRenameVersion1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"old_token">, &CRenameVersion1Row::m_OldToken)
			)
		)
	;

	constexpr auto gc_RenameVersion2Table = fg_SqlTable<CRenameVersion2Row>
		(
			NStr::gc_Str<"sessions_renamed">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRenameVersion2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"token">, &CRenameVersion2Row::m_Token)
			)
		)
	;

	constexpr auto gc_RenameVersion1Database = fg_SqlDatabase(NStr::gc_Str<"database_backend_rename_test">, gc_RenameVersion1Table);

	constexpr auto gc_RenameVersion2Database = fg_SqlDatabase(NStr::gc_Str<"database_backend_rename_test">, gc_RenameVersion2Table);

	constexpr auto gc_RenameVersion1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"rename_0001">, gc_RenameVersion1Database);
	constexpr auto gc_RenameVersion2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"rename_0002">, gc_RenameVersion2Database);
	constexpr auto gc_RenameVersion1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RenameVersion1SchemaVersion));
	constexpr auto gc_RenameSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RenameVersion1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_RenameVersion2SchemaVersion
				, fg_SqlRenameTable(NStr::gc_Str<"legacy_sessions">, NStr::gc_Str<"sessions_renamed">)
				, fg_SqlRenameColumn(NStr::gc_Str<"sessions_renamed">, NStr::gc_Str<"old_token">, NStr::gc_Str<"token">)
			)
		)
	;
	constexpr auto gc_RenameRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RenameVersion1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_RenameVersion2SchemaVersion
				, fg_SqlRenameTable(NStr::gc_Str<"legacy_sessions">, NStr::gc_Str<"sessions_renamed">)
				, fg_SqlRenameColumn(NStr::gc_Str<"sessions_renamed">, NStr::gc_Str<"old_token">, NStr::gc_Str<"token">)
				, fg_SqlRebuildTable(NStr::gc_Str<"sessions_renamed">)
			)
		)
	;
	// Rebuilding first could discard old_token before the rename.
	constexpr auto gc_RebuildThenRenameSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RenameVersion1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_RenameVersion2SchemaVersion
				, fg_SqlRenameTable(NStr::gc_Str<"legacy_sessions">, NStr::gc_Str<"sessions_renamed">)
				, fg_SqlRebuildTable(NStr::gc_Str<"sessions_renamed">)
				, fg_SqlRenameColumn(NStr::gc_Str<"sessions_renamed">, NStr::gc_Str<"old_token">, NStr::gc_Str<"token">)
			)
		)
	;

	struct CRenameConstrainedVersion1Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Token;
	};

	constexpr auto gc_RenameConstrainedVersion1Table = fg_SqlTable<CRenameConstrainedVersion1Row>
		(
			NStr::gc_Str<"legacy_constrained_sessions">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRenameConstrainedVersion1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"token">, &CRenameConstrainedVersion1Row::m_Token)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlCheck(NStr::gc_Str<"constrained_sessions_token_check">, NStr::gc_Str<"length(token) > 0">))
		)
	;

	constexpr auto gc_SelectRenameConstrainedVersion1ByToken = fg_SqlPreparedSelect(gc_RenameConstrainedVersion1Table).f_Where(fg_SqlParamEq<&CRenameConstrainedVersion1Row::m_Token>());

	struct CBackendDefaultVersion1Row
	{
		int64 m_ID = 0;
	};

	struct CBackendDefaultVersion2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_BackendValue;
	};

	constexpr auto gc_BackendDefaultVersion1Table = fg_SqlTable<CBackendDefaultVersion1Row>
		(
			NStr::gc_Str<"backend_default_test">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CBackendDefaultVersion1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement))
		)
	;

	constexpr auto gc_BackendDefaultVersion2Table = fg_SqlTable<CBackendDefaultVersion2Row>
		(
			NStr::gc_Str<"backend_default_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CBackendDefaultVersion2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn
				(
					NStr::gc_Str<"backend_value">
					, &CBackendDefaultVersion2Row::m_BackendValue
					, fg_SqlColumnOptions
					(
						ESqlColumnFlag::mc_None
						, NStr::gc_Str<"">
						,
						{
							{
								.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str
								, .m_pDefaultSql = &NStr::gc_Str<"'sqlite-default'">.m_Str
							}
							,
							{
								.m_pBackendID = &NStr::gc_Str<"postgres">.m_Str
								, .m_pDefaultSql = &NStr::gc_Str<"'postgres-default'">.m_Str
							}
						}
					)
				)
			)
		)
	;

	constexpr auto gc_BackendDefaultVersion1Database = fg_SqlDatabase(NStr::gc_Str<"backend_default_database">, gc_BackendDefaultVersion1Table);
	constexpr auto gc_BackendDefaultVersion2Database = fg_SqlDatabase(NStr::gc_Str<"backend_default_database">, gc_BackendDefaultVersion2Table);
	constexpr auto gc_BackendDefaultVersion1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"backend_default_0001">, gc_BackendDefaultVersion1Database);
	constexpr auto gc_BackendDefaultVersion2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"backend_default_0002">, gc_BackendDefaultVersion2Database);
	constexpr auto gc_BackendDefaultVersion1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_BackendDefaultVersion1SchemaVersion));
	constexpr auto gc_BackendDefaultSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_BackendDefaultVersion1SchemaVersion)
			, fg_SqlSchemaMigration(gc_BackendDefaultVersion2SchemaVersion)
		)
	;

	struct CGenColV1Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Value;
		NStorage::TCOptional<NStr::CStr> m_ValueLower;
	};

	struct CGenColV2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Value;
		NStorage::TCOptional<NStr::CStr> m_ValueLower;
		NStorage::TCOptional<NStr::CStr> m_Note;
	};

	constexpr auto gc_GenColValueLowerOptions = fg_SqlColumnOptions
		(
			ESqlColumnFlag::mc_None
			, NStr::gc_Str<"">
			,
			{
				{
					.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str
					, .m_pGeneratedSql = &NStr::gc_Str<"lower(value)">.m_Str
				}
				,
				{
					.m_pBackendID = &NStr::gc_Str<"postgres">.m_Str
					, .m_pGeneratedSql = &NStr::gc_Str<"lower(value)">.m_Str
				}
			}
		)
	;

	constexpr auto gc_GenColV1Table = fg_SqlTable<CGenColV1Row>
		(
			NStr::gc_Str<"gen_col_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CGenColV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CGenColV1Row::m_Value)
				, fg_SqlColumn(NStr::gc_Str<"value_lower">, &CGenColV1Row::m_ValueLower, gc_GenColValueLowerOptions)
			)
		)
	;

	constexpr auto gc_GenColV2Table = fg_SqlTable<CGenColV2Row>
		(
			NStr::gc_Str<"gen_col_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CGenColV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CGenColV2Row::m_Value)
				, fg_SqlColumn(NStr::gc_Str<"value_lower">, &CGenColV2Row::m_ValueLower, gc_GenColValueLowerOptions)
				, fg_SqlColumn(NStr::gc_Str<"note">, &CGenColV2Row::m_Note)
			)
		)
	;

	constexpr auto gc_GenColV1Database = fg_SqlDatabase(NStr::gc_Str<"gen_col_database">, gc_GenColV1Table);
	constexpr auto gc_GenColV2Database = fg_SqlDatabase(NStr::gc_Str<"gen_col_database">, gc_GenColV2Table);
	constexpr auto gc_GenColV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"gen_col_0001">, gc_GenColV1Database);
	constexpr auto gc_GenColV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"gen_col_0002">, gc_GenColV2Database);
	constexpr auto gc_GenColV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_GenColV1SchemaVersion));
	constexpr auto gc_GenColSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_GenColV1SchemaVersion), fg_SqlSchemaMigration(gc_GenColV2SchemaVersion));

	struct CGenColUpsertRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Value;
		NStorage::TCOptional<NStr::CStr> m_ValueLower;
		NStr::CStr m_Note;
	};

	constexpr auto gc_GenColUpsertTable = fg_SqlTable<CGenColUpsertRow>
		(
			NStr::gc_Str<"gen_col_upsert">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CGenColUpsertRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CGenColUpsertRow::m_Value)
				, fg_SqlColumn(NStr::gc_Str<"value_lower">, &CGenColUpsertRow::m_ValueLower, gc_GenColValueLowerOptions)
				, fg_SqlColumn(NStr::gc_Str<"note">, &CGenColUpsertRow::m_Note)
			)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"idx_gen_col_upsert_value">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"value">))
		)
	;

	constexpr auto gc_UpsertGenColNoteByValue = fg_SqlPreparedUpsert(gc_GenColUpsertTable).f_OnConflict<&CGenColUpsertRow::m_Value>().f_Update<&CGenColUpsertRow::m_Note>();
	constexpr auto gc_SelectGenColUpsertByValue = fg_SqlPreparedSelect(gc_GenColUpsertTable).f_Where(fg_SqlParamEq<&CGenColUpsertRow::m_Value>());

	static_assert(NPrivate::fg_SqlPreparedUpsertValuesMatch<gc_UpsertGenColNoteByValue, NStr::CStr, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedUpsertValuesMatch<gc_UpsertGenColNoteByValue, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedUpsertValuesMatch<gc_UpsertGenColNoteByValue, NStr::CStr, NStr::CStr, NStr::CStr>());
	static_assert(NPrivate::fg_SqlTableImplicitInsertValuesMatch<gc_GenColUpsertTable, NStr::CStr, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlTableImplicitInsertValuesMatch<gc_GenColUpsertTable, NStr::CStr, NStr::CStr, NStr::CStr>());

	// The binary parameter for the generated key must match the column's declared width.
	struct CNarrowKeyRow
	{
		int32 m_ID = 0;
		NStr::CStr m_Value;
	};

	constexpr auto gc_NarrowKeyTable = fg_SqlTable<CNarrowKeyRow>
		(
			NStr::gc_Str<"narrow_keys">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CNarrowKeyRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CNarrowKeyRow::m_Value)
			)
		)
	;
	constexpr auto gc_InsertNarrowKey = fg_SqlPreparedInsert(gc_NarrowKeyTable);

	struct CKeyOnlyRow
	{
		int64 m_ID = 0;
	};

	constexpr auto gc_KeyOnlyTable = fg_SqlTable<CKeyOnlyRow>
		(
			NStr::gc_Str<"key_only">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CKeyOnlyRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement))
		)
	;
	constexpr auto gc_InsertKeyOnly = fg_SqlPreparedInsert(gc_KeyOnlyTable);

	constexpr auto gc_NarrowKeyDatabase = fg_SqlDatabase(NStr::gc_Str<"narrow_key_database">, gc_NarrowKeyTable, gc_KeyOnlyTable);
	constexpr auto gc_NarrowKeySchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"narrow_key_0001">, gc_NarrowKeyDatabase);
	constexpr auto gc_NarrowKeySchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_NarrowKeySchemaVersion));

	struct CRebuildKeepV1Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Code;
	};

	struct CRebuildKeepV2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Code;
		NStr::CStr m_CodeLower;
	};

	struct CRebuildRenameAllV1Row
	{
		int64 m_OldID = 0;
	};

	struct CRebuildRenameAllV2Row
	{
		int64 m_NewID = 0;
	};

	constexpr auto gc_RebuildKeepCodeLowerOptions = fg_SqlColumnOptions
		(
			ESqlColumnFlag::mc_None
			, NStr::gc_Str<"">
			,
			{
				{
					.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str
					, .m_pGeneratedSql = &NStr::gc_Str<"lower(code)">.m_Str
				}
				,
				{
					.m_pBackendID = &NStr::gc_Str<"postgres">.m_Str
					, .m_pGeneratedSql = &NStr::gc_Str<"lower(code)">.m_Str
				}
			}
		)
	;

	constexpr auto gc_RebuildKeepV1Table = fg_SqlTable<CRebuildKeepV1Row>
		(
			NStr::gc_Str<"rebuild_keep">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CRebuildKeepV1Row::m_Code)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlUnique<&CRebuildKeepV1Row::m_Code>(gc_SqlUniqueName<"rebuild_keep", "code">))
		)
	;

	constexpr auto gc_RebuildKeepV2Table = fg_SqlTable<CRebuildKeepV2Row>
		(
			NStr::gc_Str<"rebuild_keep">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CRebuildKeepV2Row::m_Code)
				, fg_SqlColumn(NStr::gc_Str<"code_lower">, &CRebuildKeepV2Row::m_CodeLower, gc_RebuildKeepCodeLowerOptions)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlUnique<&CRebuildKeepV2Row::m_Code>(gc_SqlUniqueName<"rebuild_keep", "code">))
		)
	;

	constexpr auto gc_RebuildRenameAllV1Table = fg_SqlTable<CRebuildRenameAllV1Row>
		(
			NStr::gc_Str<"rebuild_rename_all">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"old_id">, &CRebuildRenameAllV1Row::m_OldID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;

	constexpr auto gc_RebuildRenameAllV2Table = fg_SqlTable<CRebuildRenameAllV2Row>
		(
			NStr::gc_Str<"rebuild_rename_all">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"new_id">, &CRebuildRenameAllV2Row::m_NewID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement))
		)
	;

	// The child key depends on a standalone unique index on the parent.
	struct CRebuildKeepParentRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Code;
	};

	struct CRebuildKeepChildRow
	{
		int64 m_ID = 0;
		NStr::CStr m_ParentCode;
	};

	constexpr auto gc_RebuildKeepParentTable = fg_SqlTable<CRebuildKeepParentRow>
		(
			NStr::gc_Str<"rebuild_keep_parent">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CRebuildKeepParentRow::m_Code)
			)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"idx_rebuild_keep_parent_code">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"code">))
		)
	;

	constexpr auto gc_RebuildKeepChildTable = fg_SqlTable<CRebuildKeepChildRow>
		(
			NStr::gc_Str<"rebuild_keep_child">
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
					NStr::gc_Str<"rebuild_keep_child_parent_fk">
					, fg_SqlReferences<&CRebuildKeepParentRow::m_Code>(gc_RebuildKeepParentTable)
				)
			)
		)
	;

	struct CRebuildKeepLongNameRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Value;
	};

	constexpr auto gc_RebuildKeepLongNameTable = fg_SqlTable<CRebuildKeepLongNameRow>
		(
			// The table name fits PostgreSQL's 63-byte limit before the scratch prefix is added.
			NStr::gc_Str<"rebuild_keep_table_with_a_long_name_near_the_identifier_limit">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepLongNameRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CRebuildKeepLongNameRow::m_Value)
			)
		)
	;
	constexpr auto gc_InsertRebuildKeepLongName = fg_SqlPreparedInsert(gc_RebuildKeepLongNameTable);
	constexpr auto gc_SelectRebuildKeepLongNameByValue = fg_SqlPreparedSelect(gc_RebuildKeepLongNameTable).f_Where(fg_SqlParamEq<&CRebuildKeepLongNameRow::m_Value>());

	constexpr auto gc_RebuildKeepV1Database = fg_SqlDatabase
		(
			NStr::gc_Str<"rebuild_keep_database">
			, gc_RebuildKeepV1Table
			, gc_RebuildRenameAllV1Table
			, gc_RebuildKeepParentTable
			, gc_RebuildKeepChildTable
			, gc_RebuildKeepLongNameTable
		)
	;
	constexpr auto gc_RebuildKeepV2Database = fg_SqlDatabase
		(
			NStr::gc_Str<"rebuild_keep_database">
			, gc_RebuildKeepV2Table
			, gc_RebuildRenameAllV1Table
			, gc_RebuildKeepParentTable
			, gc_RebuildKeepChildTable
			, gc_RebuildKeepLongNameTable
		)
	;
	constexpr auto gc_RebuildKeepV3Database = fg_SqlDatabase
		(
			NStr::gc_Str<"rebuild_keep_database">
			, gc_RebuildKeepV2Table
			, gc_RebuildRenameAllV2Table
			, gc_RebuildKeepParentTable
			, gc_RebuildKeepChildTable
			, gc_RebuildKeepLongNameTable
		)
	;
	constexpr auto gc_RebuildKeepV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"rebuild_keep_0001">, gc_RebuildKeepV1Database);
	constexpr auto gc_RebuildKeepV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"rebuild_keep_0002">, gc_RebuildKeepV2Database);
	constexpr auto gc_RebuildKeepV3SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"rebuild_keep_0003">, gc_RebuildKeepV3Database);
	constexpr auto gc_RebuildKeepV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RebuildKeepV1SchemaVersion));
	constexpr auto gc_RebuildKeepV2SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RebuildKeepV1SchemaVersion), fg_SqlSchemaMigration(gc_RebuildKeepV2SchemaVersion));
	constexpr auto gc_RebuildKeepV3SchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RebuildKeepV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RebuildKeepV2SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_RebuildKeepV3SchemaVersion
				, fg_SqlRebuildTable(NStr::gc_Str<"rebuild_keep">)
				, fg_SqlRebuildTable(NStr::gc_Str<"rebuild_rename_all">)
				, fg_SqlRebuildTable(NStr::gc_Str<"rebuild_keep_parent">)
				, fg_SqlRebuildTable(NStr::gc_Str<"rebuild_keep_table_with_a_long_name_near_the_identifier_limit">)
			)
		)
	;

	struct CIndexChangeRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Code;
	};

	// The first version leaves the index undeclared. A later declaration under the same name must preserve the live uniqueness rule.
	constexpr auto gc_UntrackedUniqueV1Table = fg_SqlTable<CIndexChangeRow>
		(
			NStr::gc_Str<"untracked_unique">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CIndexChangeRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CIndexChangeRow::m_Code)
			)
		)
	;

	template <ESqlIndexFlag t_IndexFlags>
	constexpr auto gc_UntrackedUniqueV2Table = fg_SqlTable<CIndexChangeRow>
		(
			NStr::gc_Str<"untracked_unique">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CIndexChangeRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CIndexChangeRow::m_Code)
			)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"idx_untracked_unique_code">, t_IndexFlags, NStr::gc_Str<"code">))
		)
	;

	constexpr auto gc_InsertUntrackedUnique = fg_SqlPreparedInsert(gc_UntrackedUniqueV1Table);
	constexpr auto gc_UntrackedUniqueV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"untracked_unique_0001">
			, fg_SqlDatabase(NStr::gc_Str<"untracked_unique_database">, gc_UntrackedUniqueV1Table)
		)
	;

	template <ESqlIndexFlag t_IndexFlags>
	constexpr auto gc_UntrackedUniqueV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"untracked_unique_0002">
			, fg_SqlDatabase(NStr::gc_Str<"untracked_unique_database">, gc_UntrackedUniqueV2Table<t_IndexFlags>)
		)
	;

	constexpr auto gc_UntrackedUniqueV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_UntrackedUniqueV1SchemaVersion));

	template <ESqlIndexFlag t_IndexFlags>
	constexpr auto gc_UntrackedUniqueV2SchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_UntrackedUniqueV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_UntrackedUniqueV2SchemaVersion<t_IndexFlags>)
		)
	;

	template <ESqlIndexFlag t_IndexFlags>
	constexpr auto gc_UntrackedUniqueRebuildV2SchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_UntrackedUniqueV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_UntrackedUniqueV2SchemaVersion<t_IndexFlags>, fg_SqlRebuildTable(NStr::gc_Str<"untracked_unique">))
		)
	;

	// One table loses its code index in place and the other during a rebuild. The label constraints still enforce uniqueness. The note index
	// moves to the rebuilt table without changing names.
	struct CRemovedIndexRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Code;
		NStr::CStr m_Name;
		NStr::CStr m_Label;
		NStr::CStr m_Note;
	};

	constexpr auto gc_RemovedIndexSyncV1Table = fg_SqlTable<CRemovedIndexRow>
		(
			NStr::gc_Str<"removed_index_sync">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRemovedIndexRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CRemovedIndexRow::m_Code)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CRemovedIndexRow::m_Name)
				, fg_SqlColumn(NStr::gc_Str<"label">, &CRemovedIndexRow::m_Label)
				, fg_SqlColumn(NStr::gc_Str<"note">, &CRemovedIndexRow::m_Note)
			)
			, fg_SqlIndexes
			(
				fg_SqlIndex(NStr::gc_Str<"idx_removed_index_sync_code">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"code">)
				, fg_SqlIndex(NStr::gc_Str<"idx_removed_index_sync_name">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"name">)
				, fg_SqlIndex(NStr::gc_Str<"idx_removed_index_moved">, NStr::gc_Str<"note">)
			)
			, fg_SqlConstraints(fg_SqlUnique(NStr::gc_Str<"removed_index_sync_label_key">, NStr::gc_Str<"label">))
		)
	;

	constexpr auto gc_RemovedIndexSyncV2Table = fg_SqlTable<CRemovedIndexRow>
		(
			NStr::gc_Str<"removed_index_sync">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRemovedIndexRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CRemovedIndexRow::m_Code)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CRemovedIndexRow::m_Name)
				, fg_SqlColumn(NStr::gc_Str<"label">, &CRemovedIndexRow::m_Label)
				, fg_SqlColumn(NStr::gc_Str<"note">, &CRemovedIndexRow::m_Note)
			)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"idx_removed_index_sync_name">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"name">))
			, fg_SqlConstraints(fg_SqlUnique(NStr::gc_Str<"removed_index_sync_label_key">, NStr::gc_Str<"label">))
		)
	;

	constexpr auto gc_RemovedIndexRebuildV1Table = fg_SqlTable<CRemovedIndexRow>
		(
			NStr::gc_Str<"removed_index_rebuild">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRemovedIndexRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CRemovedIndexRow::m_Code)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CRemovedIndexRow::m_Name)
				, fg_SqlColumn(NStr::gc_Str<"label">, &CRemovedIndexRow::m_Label)
				, fg_SqlColumn(NStr::gc_Str<"note">, &CRemovedIndexRow::m_Note)
			)
			, fg_SqlIndexes
			(
				fg_SqlIndex(NStr::gc_Str<"idx_removed_index_rebuild_code">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"code">)
				, fg_SqlIndex(NStr::gc_Str<"idx_removed_index_rebuild_name">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"name">)
			)
			, fg_SqlConstraints(fg_SqlUnique(NStr::gc_Str<"removed_index_rebuild_label_key">, NStr::gc_Str<"label">))
		)
	;

	constexpr auto gc_RemovedIndexRebuildV2Table = fg_SqlTable<CRemovedIndexRow>
		(
			NStr::gc_Str<"removed_index_rebuild">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRemovedIndexRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CRemovedIndexRow::m_Code)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CRemovedIndexRow::m_Name)
				, fg_SqlColumn(NStr::gc_Str<"label">, &CRemovedIndexRow::m_Label)
				, fg_SqlColumn(NStr::gc_Str<"note">, &CRemovedIndexRow::m_Note)
			)
			, fg_SqlIndexes
			(
				fg_SqlIndex(NStr::gc_Str<"idx_removed_index_rebuild_name">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"name">)
				, fg_SqlIndex(NStr::gc_Str<"idx_removed_index_moved">, NStr::gc_Str<"note">)
			)
			, fg_SqlConstraints(fg_SqlUnique(NStr::gc_Str<"removed_index_rebuild_label_key">, NStr::gc_Str<"label">))
		)
	;

	constexpr auto gc_InsertRemovedIndexSyncV1 = fg_SqlPreparedInsert(gc_RemovedIndexSyncV1Table);
	constexpr auto gc_InsertRemovedIndexSyncV2 = fg_SqlPreparedInsert(gc_RemovedIndexSyncV2Table);
	constexpr auto gc_InsertRemovedIndexRebuildV1 = fg_SqlPreparedInsert(gc_RemovedIndexRebuildV1Table);
	constexpr auto gc_InsertRemovedIndexRebuildV2 = fg_SqlPreparedInsert(gc_RemovedIndexRebuildV2Table);
	constexpr auto gc_RemovedIndexV1Database = fg_SqlDatabase(NStr::gc_Str<"removed_index_database">, gc_RemovedIndexSyncV1Table, gc_RemovedIndexRebuildV1Table);
	constexpr auto gc_RemovedIndexV2Database = fg_SqlDatabase(NStr::gc_Str<"removed_index_database">, gc_RemovedIndexSyncV2Table, gc_RemovedIndexRebuildV2Table);
	constexpr auto gc_RemovedIndexV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"removed_index_0001">, gc_RemovedIndexV1Database);
	constexpr auto gc_RemovedIndexV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"removed_index_0002">, gc_RemovedIndexV2Database);
	constexpr auto gc_RemovedIndexV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RemovedIndexV1SchemaVersion));
	constexpr auto gc_RemovedIndexV2SchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RemovedIndexV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RemovedIndexV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"removed_index_rebuild">))
		)
	;
	// The backfill fires the restored triggers before SQLite recreates the declared indexes.
	constexpr auto gc_RemovedIndexBackfillV2SchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RemovedIndexV1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_RemovedIndexV2SchemaVersion
				, fg_SqlRebuildTable(NStr::gc_Str<"removed_index_rebuild">)
				, fg_SqlUpdateColumnSql(NStr::gc_Str<"removed_index_rebuild">, NStr::gc_Str<"note">, NStr::gc_Str<"'backfilled'">)
			)
		)
	;

	// PostgreSQL drops the old UNIQUE constraint with its column, freeing the name the new definition reuses.
	struct CDropConstraintV1Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Code;
		NStr::CStr m_Name;
	};

	struct CDropConstraintV2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Name;
	};

	constexpr auto gc_OmittedRequiredColumnV1Table = fg_SqlTable<CDropConstraintV1Row>
		(
			NStr::gc_Str<"omitted_required_column_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropConstraintV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CDropConstraintV1Row::m_Code)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropConstraintV1Row::m_Name)
			)
		)
	;
	constexpr auto gc_OmittedRequiredColumnV2Table = fg_SqlTable<CDropConstraintV2Row>
		(
			NStr::gc_Str<"omitted_required_column_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropConstraintV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropConstraintV2Row::m_Name)
			)
		)
	;
	constexpr auto gc_OmittedRequiredColumnV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"omitted_required_column_0001">
			, fg_SqlDatabase(NStr::gc_Str<"omitted_required_column_database">, gc_OmittedRequiredColumnV1Table)
		)
	;
	constexpr auto gc_OmittedRequiredColumnV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"omitted_required_column_0002">
			, fg_SqlDatabase(NStr::gc_Str<"omitted_required_column_database">, gc_OmittedRequiredColumnV2Table)
		)
	;
	constexpr auto gc_OmittedRequiredColumnV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_OmittedRequiredColumnV1SchemaVersion));
	constexpr auto gc_OmittedRequiredColumnSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_OmittedRequiredColumnV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_OmittedRequiredColumnV2SchemaVersion)
		)
	;

	constexpr auto gc_OmittedPrimaryKeyV1Table = fg_SqlTable<CDropConstraintV1Row>
		(
			NStr::gc_Str<"omitted_primary_key_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"code">, &CDropConstraintV1Row::m_Code, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropConstraintV1Row::m_Name)
			)
		)
	;
	constexpr auto gc_OmittedPrimaryKeyV2Table = fg_SqlTable<CDropConstraintV2Row>
		(
			NStr::gc_Str<"omitted_primary_key_test">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"name">, &CDropConstraintV2Row::m_Name))
		)
	;
	constexpr auto gc_OmittedPrimaryKeyV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"omitted_primary_key_0001">
			, fg_SqlDatabase(NStr::gc_Str<"omitted_primary_key_database">, gc_OmittedPrimaryKeyV1Table)
		)
	;
	constexpr auto gc_OmittedPrimaryKeyV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"omitted_primary_key_0002">
			, fg_SqlDatabase(NStr::gc_Str<"omitted_primary_key_database">, gc_OmittedPrimaryKeyV2Table)
		)
	;
	constexpr auto gc_OmittedPrimaryKeyV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_OmittedPrimaryKeyV1SchemaVersion));
	constexpr auto gc_OmittedPrimaryKeySchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_OmittedPrimaryKeyV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_OmittedPrimaryKeyV2SchemaVersion)
		)
	;

	constexpr auto gc_RenamedCheckV1Table = fg_SqlTable<CDropConstraintV2Row>
		(
			NStr::gc_Str<"renamed_check_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropConstraintV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"old_name">, &CDropConstraintV2Row::m_Name)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlCheck(NStr::gc_Str<"renamed_check">, NStr::gc_Str<"length(old_name) > 3">))
		)
	;

	constexpr auto gc_RenamedCheckV2Table = fg_SqlTable<CDropConstraintV2Row>
		(
			NStr::gc_Str<"renamed_check_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropConstraintV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"new_name">, &CDropConstraintV2Row::m_Name)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlCheck(NStr::gc_Str<"renamed_check">, NStr::gc_Str<"length(new_name) > 3">))
		)
	;

	constexpr auto gc_InsertRenamedCheckV2 = fg_SqlPreparedInsert(gc_RenamedCheckV2Table);
	constexpr auto gc_RenamedCheckV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"renamed_check_0001">, fg_SqlDatabase(NStr::gc_Str<"renamed_check_database">, gc_RenamedCheckV1Table));
	constexpr auto gc_RenamedCheckV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"renamed_check_0002">, fg_SqlDatabase(NStr::gc_Str<"renamed_check_database">, gc_RenamedCheckV2Table));
	constexpr auto gc_RenamedCheckV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RenamedCheckV1SchemaVersion));
	constexpr auto gc_RenamedCheckSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RenamedCheckV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RenamedCheckV2SchemaVersion, fg_SqlRenameColumn(NStr::gc_Str<"renamed_check_test">, NStr::gc_Str<"old_name">, NStr::gc_Str<"new_name">))
		)
	;

	constexpr auto gc_ChangedCheckV1Table = fg_SqlTable<CDropConstraintV2Row>
		(
			NStr::gc_Str<"changed_check_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropConstraintV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropConstraintV2Row::m_Name)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlCheck(NStr::gc_Str<"changed_check">, NStr::gc_Str<"length(name) > 0">))
		)
	;

	constexpr auto gc_ChangedCheckV2Table = fg_SqlTable<CDropConstraintV2Row>
		(
			NStr::gc_Str<"changed_check_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropConstraintV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropConstraintV2Row::m_Name)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlCheck(NStr::gc_Str<"changed_check">, NStr::gc_Str<"length(name) > 3">))
		)
	;

	constexpr auto gc_InsertChangedCheckV2 = fg_SqlPreparedInsert(gc_ChangedCheckV2Table);
	constexpr auto gc_ChangedCheckV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"changed_check_0001">, fg_SqlDatabase(NStr::gc_Str<"changed_check_database">, gc_ChangedCheckV1Table));
	constexpr auto gc_ChangedCheckV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"changed_check_0002">, fg_SqlDatabase(NStr::gc_Str<"changed_check_database">, gc_ChangedCheckV2Table));
	constexpr auto gc_ChangedCheckV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_ChangedCheckV1SchemaVersion));
	constexpr auto gc_ChangedCheckSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_ChangedCheckV1SchemaVersion), fg_SqlSchemaMigration(gc_ChangedCheckV2SchemaVersion));

	constexpr auto gc_RemovedCheckV1Table = fg_SqlTable<CDropConstraintV2Row>
		(
			NStr::gc_Str<"removed_check_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropConstraintV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropConstraintV2Row::m_Name)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlCheck(NStr::gc_Str<"removed_check">, NStr::gc_Str<"length(name) > 3">))
		)
	;

	constexpr auto gc_RemovedCheckV2Table = fg_SqlTable<CDropConstraintV2Row>
		(
			NStr::gc_Str<"removed_check_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropConstraintV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropConstraintV2Row::m_Name)
			)
		)
	;

	constexpr auto gc_RemovedCheckV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"removed_check_0001">, fg_SqlDatabase(NStr::gc_Str<"removed_check_database">, gc_RemovedCheckV1Table));
	constexpr auto gc_RemovedCheckV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"removed_check_0002">, fg_SqlDatabase(NStr::gc_Str<"removed_check_database">, gc_RemovedCheckV2Table));
	constexpr auto gc_RemovedCheckV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RemovedCheckV1SchemaVersion));
	constexpr auto gc_RemovedCheckSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RemovedCheckV1SchemaVersion), fg_SqlSchemaMigration(gc_RemovedCheckV2SchemaVersion));

	// The SQLite rebuild creates note from the target while dropping code.
	struct CDropAddV1Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Code;
		NStr::CStr m_Name;
	};

	struct CDropAddV2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Name;
		NStorage::TCOptional<NStr::CStr> m_Note;
	};

	constexpr auto gc_DropAddV1Table = fg_SqlTable<CDropAddV1Row>
		(
			NStr::gc_Str<"drop_add_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropAddV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CDropAddV1Row::m_Code)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropAddV1Row::m_Name)
			)
		)
	;

	constexpr auto gc_DropAddV2Table = fg_SqlTable<CDropAddV2Row>
		(
			NStr::gc_Str<"drop_add_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropAddV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropAddV2Row::m_Name)
				, fg_SqlColumn(NStr::gc_Str<"note">, &CDropAddV2Row::m_Note)
			)
		)
	;

	constexpr auto gc_DropAddV1Database = fg_SqlDatabase(NStr::gc_Str<"drop_add_database">, gc_DropAddV1Table);
	constexpr auto gc_DropAddV2Database = fg_SqlDatabase(NStr::gc_Str<"drop_add_database">, gc_DropAddV2Table);
	constexpr auto gc_DropAddV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"drop_add_0001">, gc_DropAddV1Database);
	constexpr auto gc_DropAddV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"drop_add_0002">, gc_DropAddV2Database);
	constexpr auto gc_DropAddV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_DropAddV1SchemaVersion));
	constexpr auto gc_DropAddV2SchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_DropAddV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_DropAddV2SchemaVersion, fg_SqlDropColumn(NStr::gc_Str<"drop_add_test">, NStr::gc_Str<"code">))
		)
	;

	// The migration drops priority, and the next version declares a new priority of another type.
	struct CDropRedeclareV1Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Name;
		NStr::CStr m_Priority;
	};

	struct CDropRedeclareV2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Name;
		int64 m_Priority = 0;
	};

	constexpr auto gc_DropRedeclareV1Table = fg_SqlTable<CDropRedeclareV1Row>
		(
			NStr::gc_Str<"drop_redeclare_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropRedeclareV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropRedeclareV1Row::m_Name)
				, fg_SqlColumn(NStr::gc_Str<"priority">, &CDropRedeclareV1Row::m_Priority)
			)
		)
	;

	constexpr auto gc_DropRedeclareV2Table = fg_SqlTable<CDropRedeclareV2Row>
		(
			NStr::gc_Str<"drop_redeclare_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropRedeclareV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropRedeclareV2Row::m_Name)
				, fg_SqlColumn(NStr::gc_Str<"priority">, &CDropRedeclareV2Row::m_Priority, ESqlColumnFlag::mc_None, NStr::gc_Str<"0">)
			)
		)
	;

	constexpr auto gc_DropRedeclareV1Database = fg_SqlDatabase(NStr::gc_Str<"drop_redeclare_database">, gc_DropRedeclareV1Table);
	constexpr auto gc_DropRedeclareV2Database = fg_SqlDatabase(NStr::gc_Str<"drop_redeclare_database">, gc_DropRedeclareV2Table);
	constexpr auto gc_DropRedeclareV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"drop_redeclare_0001">, gc_DropRedeclareV1Database);
	constexpr auto gc_DropRedeclareV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"drop_redeclare_0002">, gc_DropRedeclareV2Database);
	constexpr auto gc_DropRedeclareV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_DropRedeclareV1SchemaVersion));
	constexpr auto gc_DropRedeclareV2SchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_DropRedeclareV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_DropRedeclareV2SchemaVersion, fg_SqlDropColumn(NStr::gc_Str<"drop_redeclare_test">, NStr::gc_Str<"priority">))
		)
	;

	struct CAdoptRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Value;
	};

	constexpr auto gc_AdoptTable = fg_SqlTable<CAdoptRow>
		(
			NStr::gc_Str<"adopt_existing">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CAdoptRow::m_Value)
			)
		)
	;

	constexpr auto gc_AdoptDatabase = fg_SqlDatabase(NStr::gc_Str<"adopt_database">, gc_AdoptTable);
	constexpr auto gc_AdoptSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"adopt_0001">, gc_AdoptDatabase);
	constexpr auto gc_AdoptSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptSchemaVersion));

	struct CAdoptNullableParentRow
	{
		NStr::CStr m_Code;
	};

	struct CAdoptNullableRow
	{
		int64 m_ID = 0;
		NStorage::TCOptional<NStr::CStr> m_Code;
		NStr::CStr m_ParentCode;
	};

	constexpr auto gc_AdoptNullableParentTable = fg_SqlTable<CAdoptNullableParentRow>
		(
			NStr::gc_Str<"adopt_nullable_parent">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"code">, &CAdoptNullableParentRow::m_Code, ESqlColumnFlag::mc_PrimaryKey))
		)
	;

	constexpr auto gc_AdoptNullableTable = fg_SqlTable<CAdoptNullableRow>
		(
			NStr::gc_Str<"adopt_nullable">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptNullableRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CAdoptNullableRow::m_Code)
				, fg_SqlColumn(NStr::gc_Str<"parent_code">, &CAdoptNullableRow::m_ParentCode)
			)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"adopt_nullable_code">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"code">))
			, fg_SqlConstraints
			(
				fg_SqlForeignKey<&CAdoptNullableRow::m_ParentCode>(NStr::gc_Str<"adopt_nullable_parent_fk">, fg_SqlReferences<&CAdoptNullableParentRow::m_Code>(gc_AdoptNullableParentTable))
			)
		)
	;

	constexpr auto gc_AdoptNullableDatabase = fg_SqlDatabase(NStr::gc_Str<"adopt_nullable_database">, gc_AdoptNullableParentTable, gc_AdoptNullableTable);
	constexpr auto gc_AdoptNullableSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"adopt_nullable_0001">, gc_AdoptNullableDatabase);
	constexpr auto gc_AdoptNullableSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptNullableSchemaVersion));

	struct CRebuildVersion1Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Token;
		NStr::CStr m_LegacyValue;
	};

	struct CRebuildVersion2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Token;
	};

	constexpr auto gc_RebuildVersion1Table = fg_SqlTable<CRebuildVersion1Row>
		(
			NStr::gc_Str<"rebuild_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildVersion1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"token">, &CRebuildVersion1Row::m_Token)
				, fg_SqlColumn(NStr::gc_Str<"legacy_value">, &CRebuildVersion1Row::m_LegacyValue)
			)
		)
	;

	constexpr auto gc_RebuildVersion2Table = fg_SqlTable<CRebuildVersion2Row>
		(
			NStr::gc_Str<"rebuild_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildVersion2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"token">, &CRebuildVersion2Row::m_Token)
			)
		)
	;

	constexpr auto gc_RebuildVersion1Database = fg_SqlDatabase(NStr::gc_Str<"rebuild_database">, gc_RebuildVersion1Table);
	constexpr auto gc_RebuildVersion2Database = fg_SqlDatabase(NStr::gc_Str<"rebuild_database">, gc_RebuildVersion2Table);
	constexpr auto gc_RebuildVersion1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"rebuild_0001">, gc_RebuildVersion1Database);
	constexpr auto gc_RebuildVersion2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"rebuild_0002">, gc_RebuildVersion2Database);
	constexpr auto gc_RebuildVersion1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RebuildVersion1SchemaVersion));
	constexpr auto gc_RebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RebuildVersion1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RebuildVersion2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"rebuild_test">))
		)
	;
	constexpr auto gc_DropColumnSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RebuildVersion1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RebuildVersion2SchemaVersion, fg_SqlDropColumn(NStr::gc_Str<"rebuild_test">, NStr::gc_Str<"legacy_value">))
		)
	;

	constexpr auto gc_SelectRebuildVersion2ByToken = fg_SqlPreparedSelect(gc_RebuildVersion2Table).f_Where(fg_SqlParamEq<&CRebuildVersion2Row::m_Token>());

	struct CFkParentRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Name;
	};

	struct CFkChildRow
	{
		int64 m_ID = 0;
		int64 m_ParentID = 0;
	};

	constexpr auto gc_FkParentTable = fg_SqlTable<CFkParentRow>
		(
			NStr::gc_Str<"fk_parent">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CFkParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CFkParentRow::m_Name)
			)
		)
	;

	constexpr auto gc_FkChildTable = fg_SqlTable<CFkChildRow>
		(
			NStr::gc_Str<"fk_child">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CFkChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"parent_id">, &CFkChildRow::m_ParentID)
			)
			, fg_SqlIndexes(fg_SqlIndex<&CFkChildRow::m_ParentID>(NStr::gc_Str<"fk_child_parent_id">))
			, fg_SqlConstraints
			(
				fg_SqlForeignKey<&CFkChildRow::m_ParentID>(NStr::gc_Str<"fk_child_parent_fk">, fg_SqlReferences<&CFkParentRow::m_ID>(gc_FkParentTable), ESqlForeignKeyAction::mc_Cascade)
			)
		)
	;

	constexpr auto gc_InsertFkParent = fg_SqlPreparedInsert(gc_FkParentTable);
	constexpr auto gc_InsertFkChild = fg_SqlPreparedInsert(gc_FkChildTable);
	constexpr auto gc_SelectFkChildByParent = fg_SqlPreparedSelect(gc_FkChildTable).f_Where(fg_SqlParamEq<&CFkChildRow::m_ParentID>());

	constexpr auto gc_FkDatabase = fg_SqlDatabase(NStr::gc_Str<"fk_database">, gc_FkParentTable, gc_FkChildTable);
	constexpr auto gc_FkVersion1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"fk_0001">, gc_FkDatabase);
	constexpr auto gc_FkVersion2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"fk_0002">, gc_FkDatabase);
	constexpr auto gc_FkVersion1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_FkVersion1SchemaVersion));
	constexpr auto gc_FkParentRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration(gc_FkVersion2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"fk_parent">))
		)
	;
	constexpr auto gc_FkUnchangedUpgradeSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_FkVersion1SchemaVersion), fg_SqlSchemaMigration(gc_FkVersion2SchemaVersion));
	constexpr auto gc_FkViolationSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration(gc_FkVersion2SchemaVersion, fg_SqlUpdateColumnSql(NStr::gc_Str<"fk_child">, NStr::gc_Str<"parent_id">, NStr::gc_Str<"999999">))
		)
	;

	// A later operation changes the child table after the parent rebuild drops a foreign key omitted by the target.
	struct CFkChildRenamedRow
	{
		int64 m_ID = 0;
		int64 m_OwnerID = 0;
	};

	struct CFkChildDroppedRow
	{
		int64 m_ID = 0;
	};

	constexpr auto gc_FkChildRenamedTable = fg_SqlTable<CFkChildRenamedRow>
		(
			NStr::gc_Str<"fk_child">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CFkChildRenamedRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"owner_id">, &CFkChildRenamedRow::m_OwnerID)
			)
		)
	;

	constexpr auto gc_FkChildDroppedTable = fg_SqlTable<CFkChildDroppedRow>
		(
			NStr::gc_Str<"fk_child">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CFkChildDroppedRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement))
		)
	;

	constexpr auto gc_FkChildRenamedDatabase = fg_SqlDatabase(NStr::gc_Str<"fk_database">, gc_FkParentTable, gc_FkChildRenamedTable);
	constexpr auto gc_FkChildDroppedColumnDatabase = fg_SqlDatabase(NStr::gc_Str<"fk_database">, gc_FkParentTable, gc_FkChildDroppedTable);
	constexpr auto gc_FkChildDroppedTableDatabase = fg_SqlDatabase(NStr::gc_Str<"fk_database">, gc_FkParentTable);
	constexpr auto gc_FkChildRenamedSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"fk_0002">, gc_FkChildRenamedDatabase);
	constexpr auto gc_FkChildDroppedColumnSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"fk_0002">, gc_FkChildDroppedColumnDatabase);
	constexpr auto gc_FkChildDroppedTableSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"fk_0002">, gc_FkChildDroppedTableDatabase);
	constexpr auto gc_FkChildRenameAfterParentRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_FkChildRenamedSchemaVersion
				, fg_SqlRebuildTable(NStr::gc_Str<"fk_parent">)
				, fg_SqlRenameColumn(NStr::gc_Str<"fk_child">, NStr::gc_Str<"parent_id">, NStr::gc_Str<"owner_id">)
			)
		)
	;
	constexpr auto gc_FkChildDropColumnAfterParentRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_FkChildDroppedColumnSchemaVersion
				, fg_SqlRebuildTable(NStr::gc_Str<"fk_parent">)
				, fg_SqlDropColumn(NStr::gc_Str<"fk_child">, NStr::gc_Str<"parent_id">)
			)
		)
	;
	constexpr auto gc_FkChildDropTableAfterParentRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration(gc_FkChildDroppedTableSchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"fk_parent">), fg_SqlDropTable(NStr::gc_Str<"fk_child">))
		)
	;

	// The child's name changes but the foreign key retains its constraint name.
	constexpr auto gc_FkChildMovedTable = fg_SqlTable<CFkChildRow>
		(
			NStr::gc_Str<"fk_child_moved">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CFkChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"parent_id">, &CFkChildRow::m_ParentID)
			)
			, fg_SqlIndexes(fg_SqlIndex<&CFkChildRow::m_ParentID>(NStr::gc_Str<"fk_child_parent_id">))
			, fg_SqlConstraints
			(
				fg_SqlForeignKey<&CFkChildRow::m_ParentID>(NStr::gc_Str<"fk_child_parent_fk">, fg_SqlReferences<&CFkParentRow::m_ID>(gc_FkParentTable), ESqlForeignKeyAction::mc_Cascade)
			)
		)
	;

	constexpr auto gc_FkChildMovedDatabase = fg_SqlDatabase(NStr::gc_Str<"fk_database">, gc_FkParentTable, gc_FkChildMovedTable);
	constexpr auto gc_FkChildMovedSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"fk_0002">, gc_FkChildMovedDatabase);
	constexpr auto gc_FkChildTableRenameAfterParentRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration(gc_FkChildMovedSchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"fk_parent">), fg_SqlRenameTable(NStr::gc_Str<"fk_child">, NStr::gc_Str<"fk_child_moved">))
		)
	;

	// The live child retains a foreign key omitted by the target when the parent drop runs.
	constexpr auto gc_FkChildWithoutForeignKeyTable = fg_SqlTable<CFkChildRow>
		(
			NStr::gc_Str<"fk_child">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CFkChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"parent_id">, &CFkChildRow::m_ParentID)
			)
			, fg_SqlIndexes(fg_SqlIndex<&CFkChildRow::m_ParentID>(NStr::gc_Str<"fk_child_parent_id">))
		)
	;

	// The migration must account for both omitted and renamed foreign keys when it rebuilds the parent.
	constexpr auto gc_FkChildKeyRenamedTable = fg_SqlTable<CFkChildRow>
		(
			NStr::gc_Str<"fk_child">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CFkChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"parent_id">, &CFkChildRow::m_ParentID)
			)
			, fg_SqlIndexes(fg_SqlIndex<&CFkChildRow::m_ParentID>(NStr::gc_Str<"fk_child_parent_id">))
			, fg_SqlConstraints
			(
				fg_SqlForeignKey<&CFkChildRow::m_ParentID>
				(
					NStr::gc_Str<"fk_child_parent_renamed_fk">
					, fg_SqlReferences<&CFkParentRow::m_ID>(gc_FkParentTable)
					, ESqlForeignKeyAction::mc_Cascade
				)
			)
		)
	;

	constexpr auto gc_FkChildKeyOmittedSchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"fk_0002">
			, fg_SqlDatabase(NStr::gc_Str<"fk_database">, gc_FkParentTable, gc_FkChildWithoutForeignKeyTable)
		)
	;
	constexpr auto gc_FkChildKeyOmittedAfterParentRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration(gc_FkChildKeyOmittedSchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"fk_parent">))
		)
	;
	constexpr auto gc_FkChildKeyRenamedSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"fk_0002">, fg_SqlDatabase(NStr::gc_Str<"fk_database">, gc_FkParentTable, gc_FkChildKeyRenamedTable));
	constexpr auto gc_FkChildKeyRenamedAfterParentRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration(gc_FkChildKeyRenamedSchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"fk_parent">))
		)
	;

	// The rebuild creates note before the additive pass, where ADD COLUMN would fail as a duplicate.
	struct CRebuildAddColumnRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Token;
		NStorage::TCOptional<NStr::CStr> m_Note;
	};

	constexpr auto gc_RebuildAddColumnV1Table = fg_SqlTable<CRebuildVersion2Row>
		(
			NStr::gc_Str<"rebuild_add_column">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildVersion2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"token">, &CRebuildVersion2Row::m_Token)
			)
		)
	;

	constexpr auto gc_RebuildAddColumnV2Table = fg_SqlTable<CRebuildAddColumnRow>
		(
			NStr::gc_Str<"rebuild_add_column">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildAddColumnRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"token">, &CRebuildAddColumnRow::m_Token)
				, fg_SqlColumn(NStr::gc_Str<"note">, &CRebuildAddColumnRow::m_Note)
			)
		)
	;

	constexpr auto gc_RebuildAddColumnV1Database = fg_SqlDatabase(NStr::gc_Str<"rebuild_add_database">, gc_RebuildAddColumnV1Table);
	constexpr auto gc_RebuildAddColumnV2Database = fg_SqlDatabase(NStr::gc_Str<"rebuild_add_database">, gc_RebuildAddColumnV2Table);
	constexpr auto gc_RebuildAddColumnV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"rebuild_add_0001">, gc_RebuildAddColumnV1Database);
	constexpr auto gc_RebuildAddColumnV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"rebuild_add_0002">, gc_RebuildAddColumnV2Database);
	constexpr auto gc_RebuildAddColumnV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RebuildAddColumnV1SchemaVersion));
	constexpr auto gc_RebuildAddColumnSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RebuildAddColumnV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RebuildAddColumnV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"rebuild_add_column">))
		)
	;

	constexpr auto gc_InsertRebuildAddColumnV1 = fg_SqlPreparedInsert(gc_RebuildAddColumnV1Table);
	constexpr auto gc_SelectRebuildAddColumnByToken = fg_SqlPreparedSelect(gc_RebuildAddColumnV2Table).f_Where(fg_SqlParamEq<&CRebuildAddColumnRow::m_Token>());

	struct CIndexedRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Email;
	};

	constexpr auto gc_IndexVersion1Table = fg_SqlTable<CIndexedRow>
		(
			NStr::gc_Str<"indexed_people">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CIndexedRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"email">, &CIndexedRow::m_Email)
			)
		)
	;

	constexpr auto gc_IndexVersion2Table = fg_SqlTable<CIndexedRow>
		(
			NStr::gc_Str<"indexed_people">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CIndexedRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"email">, &CIndexedRow::m_Email)
			)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"idx_indexed_people_email">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"email">))
		)
	;

	constexpr auto gc_IndexVersion1Database = fg_SqlDatabase(NStr::gc_Str<"index_database">, gc_IndexVersion1Table);
	constexpr auto gc_IndexVersion2Database = fg_SqlDatabase(NStr::gc_Str<"index_database">, gc_IndexVersion2Table);
	constexpr auto gc_IndexVersion1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"index_0001">, gc_IndexVersion1Database);
	constexpr auto gc_IndexVersion2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"index_0002">, gc_IndexVersion2Database);
	constexpr auto gc_IndexVersion1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_IndexVersion1SchemaVersion));
	constexpr auto gc_IndexSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_IndexVersion1SchemaVersion), fg_SqlSchemaMigration(gc_IndexVersion2SchemaVersion));

	// An intervening operation still needs the column removed by the final drop.
	struct CDropLaterV1Row
	{
		int64 m_ID = 0;
		NStorage::TCOptional<NStr::CStr> m_First;
		NStorage::TCOptional<NStr::CStr> m_Second;
		NStorage::TCOptional<NStr::CStr> m_Kept;
	};

	struct CDropLaterV2Row
	{
		int64 m_ID = 0;
		NStorage::TCOptional<NStr::CStr> m_Kept;
	};

	constexpr auto gc_DropLaterV1Table = fg_SqlTable<CDropLaterV1Row>
		(
			NStr::gc_Str<"drop_later">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropLaterV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"first">, &CDropLaterV1Row::m_First)
				, fg_SqlColumn(NStr::gc_Str<"second">, &CDropLaterV1Row::m_Second)
				, fg_SqlColumn(NStr::gc_Str<"kept">, &CDropLaterV1Row::m_Kept)
			)
		)
	;

	constexpr auto gc_DropLaterV2Table = fg_SqlTable<CDropLaterV2Row>
		(
			NStr::gc_Str<"drop_later">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropLaterV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"kept">, &CDropLaterV2Row::m_Kept)
			)
		)
	;

	constexpr auto gc_DropLaterV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"drop_later_0001">, fg_SqlDatabase(NStr::gc_Str<"drop_later_database">, gc_DropLaterV1Table));
	constexpr auto gc_DropLaterV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"drop_later_0002">, fg_SqlDatabase(NStr::gc_Str<"drop_later_database">, gc_DropLaterV2Table));
	constexpr auto gc_DropLaterV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_DropLaterV1SchemaVersion));
	constexpr auto gc_DropLaterSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_DropLaterV1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_DropLaterV2SchemaVersion
				, fg_SqlDropColumn(NStr::gc_Str<"drop_later">, NStr::gc_Str<"first">)
				, fg_SqlUpdateColumnSql(NStr::gc_Str<"drop_later">, NStr::gc_Str<"kept">, NStr::gc_Str<"second">)
				, fg_SqlDropColumn(NStr::gc_Str<"drop_later">, NStr::gc_Str<"second">)
			)
		)
	;

	constexpr auto gc_InsertDropLaterV1 = fg_SqlPreparedInsert(gc_DropLaterV1Table);
}
