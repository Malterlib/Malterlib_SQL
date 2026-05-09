// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include <Mib/SQL/SQLiteDatabase>
#include <Mib/File/File>

#include "Test_Malterlib_SQL_DatabaseBackendShared.h"
#include "Test_Malterlib_SQL_DatabaseBackendShared_Internal.h"

#include "../Source/SQLiteDatabase/Malterlib_SQL_SQLiteDatabase_Internal.h"

using namespace NMib;
using namespace NMib::NConcurrency;
using namespace NMib::NSQL;
using namespace NMib::NStr;

namespace NMib::NSQL::NTest::NSQLiteDatabase
{
	void fg_DeleteSqliteDatabaseFiles(CStr const &_DatabasePath)
	{
		fg_TestAddCleanupPath(_DatabasePath);
		fg_TestAddCleanupPath(_DatabasePath + "-wal");
		fg_TestAddCleanupPath(_DatabasePath + "-shm");

		if (NFile::CFile::fs_FileExists(_DatabasePath))
			NFile::CFile::fs_DeleteFile(_DatabasePath);

		if (NFile::CFile::fs_FileExists(_DatabasePath + "-wal"))
			NFile::CFile::fs_DeleteFile(_DatabasePath + "-wal");

		if (NFile::CFile::fs_FileExists(_DatabasePath + "-shm"))
			NFile::CFile::fs_DeleteFile(_DatabasePath + "-shm");
	}

	struct CTextKeyRow
	{
		NStr::CStr m_Key;
		NStr::CStr m_Value;
	};

	constexpr auto gc_TextKeyTable = fg_SqlTable<CTextKeyRow>
		(
			NStr::gc_Str<"text_keys">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"key">, &CTextKeyRow::m_Key, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"value">, &CTextKeyRow::m_Value))
		)
	;
	constexpr auto gc_TextKeyDatabase = fg_SqlDatabase(NStr::gc_Str<"text_key_database">, gc_TextKeyTable);
	constexpr auto gc_TextKeySchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"text_key_0001">, gc_TextKeyDatabase);
	constexpr auto gc_TextKeySchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_TextKeySchemaVersion));

	struct CIntegerKeyRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Value;
	};

	constexpr auto gc_IntegerKeyTable = fg_SqlTable<CIntegerKeyRow>
		(
			NStr::gc_Str<"integer_keys">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CIntegerKeyRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"value">, &CIntegerKeyRow::m_Value))
		)
	;
	constexpr auto gc_IntegerKeyDatabase = fg_SqlDatabase(NStr::gc_Str<"integer_key_database">, gc_IntegerKeyTable);
	constexpr auto gc_IntegerKeySchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"integer_key_0001">, gc_IntegerKeyDatabase);
	constexpr auto gc_IntegerKeySchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_IntegerKeySchemaVersion));

	struct CIntegerKeyOmittedRow
	{
		NStr::CStr m_Value;
	};

	// The next version of integer_keys leaves out its INTEGER PRIMARY KEY, which fills itself only in a rowid table.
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

	// SQLite reads a name after DEFAULT, quoted or not, as a string with the name's case.
	struct CAdoptStringDefaultRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Status;
	};

	constexpr auto gc_AdoptStringDefaultTable = fg_SqlTable<CAdoptStringDefaultRow>
		(
			NStr::gc_Str<"adopt_string_default">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptStringDefaultRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"status">, &CAdoptStringDefaultRow::m_Status, ESqlColumnFlag::mc_None, NStr::gc_Str<"\"pending\"">)
			)
		)
	;
	constexpr auto gc_AdoptStringDefaultSchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"adopt_string_default_0001">
			, fg_SqlDatabase(NStr::gc_Str<"adopt_string_default_database">, gc_AdoptStringDefaultTable)
		)
	;
	constexpr auto gc_AdoptStringDefaultSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptStringDefaultSchemaVersion));
	constexpr auto gc_AdoptStringDefaultV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"adopt_string_default_0002">
			, fg_SqlDatabase(NStr::gc_Str<"adopt_string_default_database">, gc_AdoptStringDefaultTable)
		)
	;

	// Rebuilds adopt_string_default with the same declaration.
	constexpr auto gc_RebuildStringDefaultSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_AdoptStringDefaultSchemaVersion)
			, fg_SqlSchemaMigration(gc_AdoptStringDefaultV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"adopt_string_default">))
		)
	;

	// The migration drops offset, a keyword that SQLite also reads as a column name, and the next version declares a new offset that defaults to 0.
	struct CDropRedeclareKeywordRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Name;
		int64 m_Offset = 0;
	};

	constexpr auto gc_DropRedeclareKeywordV1Table = fg_SqlTable<CDropRedeclareKeywordRow>
		(
			NStr::gc_Str<"drop_redeclare_keyword">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropRedeclareKeywordRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropRedeclareKeywordRow::m_Name)
				, fg_SqlColumn(NStr::gc_Str<"offset">, &CDropRedeclareKeywordRow::m_Offset)
			)
		)
	;
	constexpr auto gc_DropRedeclareKeywordV2Table = fg_SqlTable<CDropRedeclareKeywordRow>
		(
			NStr::gc_Str<"drop_redeclare_keyword">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropRedeclareKeywordRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropRedeclareKeywordRow::m_Name)
				, fg_SqlColumn(NStr::gc_Str<"offset">, &CDropRedeclareKeywordRow::m_Offset, ESqlColumnFlag::mc_None, NStr::gc_Str<"0">)
			)
		)
	;
	constexpr auto gc_DropRedeclareKeywordV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"drop_redeclare_keyword_0001">
			, fg_SqlDatabase(NStr::gc_Str<"drop_redeclare_keyword_database">, gc_DropRedeclareKeywordV1Table)
		)
	;
	constexpr auto gc_DropRedeclareKeywordV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"drop_redeclare_keyword_0002">
			, fg_SqlDatabase(NStr::gc_Str<"drop_redeclare_keyword_database">, gc_DropRedeclareKeywordV2Table)
		)
	;
	constexpr auto gc_DropRedeclareKeywordV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_DropRedeclareKeywordV1SchemaVersion));
	constexpr auto gc_DropRedeclareKeywordSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_DropRedeclareKeywordV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_DropRedeclareKeywordV2SchemaVersion, fg_SqlDropColumn(NStr::gc_Str<"drop_redeclare_keyword">, NStr::gc_Str<"offset">))
		)
	;

	// The migration renames offset, which the CHECK and the generated column name unquoted, and SQLite rewrites both expressions.
	struct CRenameKeywordRow
	{
		int64 m_ID = 0;
		int64 m_Offset = 0;
		NStorage::TCOptional<int64> m_Doubled;
	};

	constexpr auto gc_RenameKeywordV1DoubledOptions = fg_SqlColumnOptions
		(
			ESqlColumnFlag::mc_None
			, NStr::gc_Str<"">
			, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pGeneratedSql = &NStr::gc_Str<"offset * 2">.m_Str}}
		)
	;
	constexpr auto gc_RenameKeywordV2DoubledOptions = fg_SqlColumnOptions
		(
			ESqlColumnFlag::mc_None
			, NStr::gc_Str<"">
			, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pGeneratedSql = &NStr::gc_Str<"position * 2">.m_Str}}
		)
	;
	constexpr auto gc_RenameKeywordV1Table = fg_SqlTable<CRenameKeywordRow>
		(
			NStr::gc_Str<"rename_keyword">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRenameKeywordRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"offset">, &CRenameKeywordRow::m_Offset)
				, fg_SqlColumn(NStr::gc_Str<"doubled">, &CRenameKeywordRow::m_Doubled, gc_RenameKeywordV1DoubledOptions)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlCheck(NStr::gc_Str<"rename_keyword_offset">, NStr::gc_Str<"offset >= 0">))
		)
	;
	constexpr auto gc_RenameKeywordV2Table = fg_SqlTable<CRenameKeywordRow>
		(
			NStr::gc_Str<"rename_keyword">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRenameKeywordRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"position">, &CRenameKeywordRow::m_Offset)
				, fg_SqlColumn(NStr::gc_Str<"doubled">, &CRenameKeywordRow::m_Doubled, gc_RenameKeywordV2DoubledOptions)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlCheck(NStr::gc_Str<"rename_keyword_offset">, NStr::gc_Str<"position >= 0">))
		)
	;
	constexpr auto gc_RenameKeywordV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"rename_keyword_0001">
			, fg_SqlDatabase(NStr::gc_Str<"rename_keyword_database">, gc_RenameKeywordV1Table)
		)
	;
	constexpr auto gc_RenameKeywordV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"rename_keyword_0002">
			, fg_SqlDatabase(NStr::gc_Str<"rename_keyword_database">, gc_RenameKeywordV2Table)
		)
	;
	constexpr auto gc_RenameKeywordV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RenameKeywordV1SchemaVersion));
	constexpr auto gc_RenameKeywordSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RenameKeywordV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RenameKeywordV2SchemaVersion, fg_SqlRenameColumn(NStr::gc_Str<"rename_keyword">, NStr::gc_Str<"offset">, NStr::gc_Str<"position">))
		)
	;

	// The migration drops seed and the next version declares a new seed that defaults to 0, so the rebuild computes code as id for every row.
	struct CDropRedeclareGeneratedRow
	{
		int64 m_ID = 0;
		int64 m_Seed = 0;
		NStorage::TCOptional<int64> m_Code;
	};

	constexpr auto gc_DropRedeclareGeneratedCodeOptions = fg_SqlColumnOptions
		(
			ESqlColumnFlag::mc_Unique
			, NStr::gc_Str<"">
			, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pGeneratedSql = &NStr::gc_Str<"seed + id">.m_Str}}
		)
	;
	constexpr auto gc_DropRedeclareGeneratedV1Table = fg_SqlTable<CDropRedeclareGeneratedRow>
		(
			NStr::gc_Str<"drop_redeclare_generated">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropRedeclareGeneratedRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"seed">, &CDropRedeclareGeneratedRow::m_Seed)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CDropRedeclareGeneratedRow::m_Code, gc_DropRedeclareGeneratedCodeOptions)
			)
		)
	;
	constexpr auto gc_DropRedeclareGeneratedV2Table = fg_SqlTable<CDropRedeclareGeneratedRow>
		(
			NStr::gc_Str<"drop_redeclare_generated">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropRedeclareGeneratedRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"seed">, &CDropRedeclareGeneratedRow::m_Seed, ESqlColumnFlag::mc_None, NStr::gc_Str<"0">)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CDropRedeclareGeneratedRow::m_Code, gc_DropRedeclareGeneratedCodeOptions)
			)
		)
	;
	constexpr auto gc_DropRedeclareGeneratedV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"drop_redeclare_generated_0001">
			, fg_SqlDatabase(NStr::gc_Str<"drop_redeclare_generated_database">, gc_DropRedeclareGeneratedV1Table)
		)
	;
	constexpr auto gc_DropRedeclareGeneratedV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"drop_redeclare_generated_0002">
			, fg_SqlDatabase(NStr::gc_Str<"drop_redeclare_generated_database">, gc_DropRedeclareGeneratedV2Table)
		)
	;
	constexpr auto gc_DropRedeclareGeneratedV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_DropRedeclareGeneratedV1SchemaVersion));
	constexpr auto gc_DropRedeclareGeneratedSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_DropRedeclareGeneratedV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_DropRedeclareGeneratedV2SchemaVersion, fg_SqlDropColumn(NStr::gc_Str<"drop_redeclare_generated">, NStr::gc_Str<"seed">))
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

	struct CReplacedViewSourceV2Row
	{
		int64 m_ID = 0;
	};

	constexpr auto gc_ReplacedViewSourceV1Table = fg_SqlTable<CIntegerKeyRow>
		(
			NStr::gc_Str<"replaced_view_source">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CIntegerKeyRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"value">, &CIntegerKeyRow::m_Value))
		)
	;
	constexpr auto gc_ReplacedViewSourceV2Table = fg_SqlTable<CReplacedViewSourceV2Row>
		(
			NStr::gc_Str<"replaced_view_source">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CReplacedViewSourceV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;
	constexpr auto gc_ReplacedViewSourceV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"replaced_view_source_0001">
			, fg_SqlDatabase(NStr::gc_Str<"replaced_view_source_database">, gc_ReplacedViewSourceV1Table)
		)
	;
	constexpr auto gc_ReplacedViewSourceV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"replaced_view_source_0002">
			, fg_SqlDatabase(NStr::gc_Str<"replaced_view_source_database">, gc_ReplacedViewSourceV2Table)
		)
	;
	constexpr auto gc_ReplacedViewSourceV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_ReplacedViewSourceV1SchemaVersion));
	constexpr auto gc_ReplacedViewSourceSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_ReplacedViewSourceV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_ReplacedViewSourceV2SchemaVersion, fg_SqlDropTable(NStr::gc_Str<"replaced_view_source">))
		)
	;

	// The migration drops the parent, and the additive pass creates it again from the declaration.
	constexpr auto gc_FkParentReplacedSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(NDatabaseBackend::gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration(NDatabaseBackend::gc_FkVersion2SchemaVersion, fg_SqlDropTable(NStr::gc_Str<"fk_parent">))
		)
	;

	struct CRetargetRow
	{
		int64 m_ID = 0;
	};

	constexpr auto gc_RetargetParentTable = fg_SqlTable<CRetargetRow>
		(
			NStr::gc_Str<"retarget_parent">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRetargetRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;
	constexpr auto gc_RetargetReplacementTable = fg_SqlTable<CRetargetRow>
		(
			NStr::gc_Str<"retarget_replacement">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRetargetRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;
	constexpr auto gc_RetargetSuccessorTable = fg_SqlTable<CRetargetRow>
		(
			NStr::gc_Str<"retarget_successor">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRetargetRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;
	constexpr auto gc_RetargetV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"retarget_0001">
			, fg_SqlDatabase(NStr::gc_Str<"retarget_database">, gc_RetargetParentTable, gc_RetargetReplacementTable)
		)
	;
	constexpr auto gc_RetargetV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"retarget_0002">, fg_SqlDatabase(NStr::gc_Str<"retarget_database">, gc_RetargetSuccessorTable));
	constexpr auto gc_RetargetV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RetargetV1SchemaVersion));

	// The replacement takes the name of the dropped parent and then moves on to another name, which SQLite carries the parent's references along to.
	constexpr auto gc_RetargetSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RetargetV1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_RetargetV2SchemaVersion
				, fg_SqlDropTable(NStr::gc_Str<"retarget_parent">)
				, fg_SqlRenameTable(NStr::gc_Str<"retarget_replacement">, NStr::gc_Str<"retarget_parent">)
				, fg_SqlRenameTable(NStr::gc_Str<"retarget_parent">, NStr::gc_Str<"retarget_successor">)
			)
		)
	;

	struct CSpellingRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Title;
	};

	// Version 2 drops spelling_source and declares it again with its column spelled in lowercase.
	constexpr auto gc_SpellingV1Table = fg_SqlTable<CSpellingRow>
		(
			NStr::gc_Str<"spelling_source">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CSpellingRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"Title">, &CSpellingRow::m_Title))
		)
	;
	constexpr auto gc_SpellingV2Table = fg_SqlTable<CSpellingRow>
		(
			NStr::gc_Str<"spelling_source">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CSpellingRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"title">, &CSpellingRow::m_Title))
		)
	;
	constexpr auto gc_SpellingV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"spelling_0001">, fg_SqlDatabase(NStr::gc_Str<"spelling_database">, gc_SpellingV1Table));
	constexpr auto gc_SpellingV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"spelling_0002">, fg_SqlDatabase(NStr::gc_Str<"spelling_database">, gc_SpellingV2Table));
	constexpr auto gc_SpellingV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_SpellingV1SchemaVersion));
	constexpr auto gc_SpellingSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_SpellingV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_SpellingV2SchemaVersion, fg_SqlDropTable(NStr::gc_Str<"spelling_source">))
		)
	;

	struct CSwapSourceRow
	{
		int64 m_ID = 0;
		NStr::CStr m_First;
		NStr::CStr m_Second;
	};

	// Version 2 drops swap_source and declares it again with its text columns in the other order.
	constexpr auto gc_SwapSourceV1Table = fg_SqlTable<CSwapSourceRow>
		(
			NStr::gc_Str<"swap_source">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CSwapSourceRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"first">, &CSwapSourceRow::m_First)
				, fg_SqlColumn(NStr::gc_Str<"second">, &CSwapSourceRow::m_Second)
			)
		)
	;
	constexpr auto gc_SwapSourceV2Table = fg_SqlTable<CSwapSourceRow>
		(
			NStr::gc_Str<"swap_source">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CSwapSourceRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"second">, &CSwapSourceRow::m_Second)
				, fg_SqlColumn(NStr::gc_Str<"first">, &CSwapSourceRow::m_First)
			)
		)
	;
	constexpr auto gc_SwapSourceV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"swap_source_0001">, fg_SqlDatabase(NStr::gc_Str<"swap_source_database">, gc_SwapSourceV1Table));
	constexpr auto gc_SwapSourceV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"swap_source_0002">, fg_SqlDatabase(NStr::gc_Str<"swap_source_database">, gc_SwapSourceV2Table));
	constexpr auto gc_SwapSourceV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_SwapSourceV1SchemaVersion));
	constexpr auto gc_SwapSourceSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_SwapSourceV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_SwapSourceV2SchemaVersion, fg_SqlDropTable(NStr::gc_Str<"swap_source">))
		)
	;

	struct CThrowingMoveRow
	{
		CThrowingMoveRow() = default;
		CThrowingMoveRow(CThrowingMoveRow const &_Other) = default;
		CThrowingMoveRow(CThrowingMoveRow &&_Other);

		CThrowingMoveRow &operator = (CThrowingMoveRow const &_Other) = default;
		CThrowingMoveRow &operator = (CThrowingMoveRow &&_Other);

		int64 m_ID = 0;
		NStr::CStr m_Value;
	};

	CThrowingMoveRow::CThrowingMoveRow(CThrowingMoveRow &&_Other)
		: m_ID(_Other.m_ID)
		, m_Value(fg_Move(_Other.m_Value))
	{
		if (m_Value == "throw")
			DMibError("Throwing row move");
	}

	CThrowingMoveRow &CThrowingMoveRow::operator = (CThrowingMoveRow &&_Other)
	{
		m_ID = _Other.m_ID;
		m_Value = fg_Move(_Other.m_Value);
		if (m_Value == "throw")
			DMibError("Throwing row move");

		return *this;
	}

	constexpr auto gc_ThrowingMoveTable = fg_SqlTable<CThrowingMoveRow>
		(
			NStr::gc_Str<"throwing_move">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CThrowingMoveRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"value">, &CThrowingMoveRow::m_Value))
		)
	;
	constexpr auto gc_SelectThrowingMove = fg_SqlPreparedSelect(gc_ThrowingMoveTable).f_Where(fg_SqlParamEq<&CThrowingMoveRow::m_ID>());
	constexpr auto gc_ThrowingMoveSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"throwing_move_0001">, fg_SqlDatabase(NStr::gc_Str<"throwing_move_database">, gc_ThrowingMoveTable));
	constexpr auto gc_ThrowingMoveSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_ThrowingMoveSchemaVersion));

	struct CAdoptCollationRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Name;
		NStorage::TCOptional<int64> m_Featured;
	};

	// The declaration gives the name column NOCASE, which a live BINARY column can take unless an expression compares it.
	constexpr auto gc_AdoptCollationGeneratedTable = fg_SqlTable<CAdoptCollationRow>
		(
			NStr::gc_Str<"adopt_collation">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptCollationRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn
				(
					NStr::gc_Str<"name">
					, &CAdoptCollationRow::m_Name
					, fg_SqlColumnOptions(ESqlColumnFlag::mc_None, NStr::gc_Str<"">, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pCollationSql = &NStr::gc_Str<"NOCASE">.m_Str}})
				)
				, fg_SqlColumn
				(
					NStr::gc_Str<"featured">
					, &CAdoptCollationRow::m_Featured
					, fg_SqlColumnOptions
					(
						ESqlColumnFlag::mc_None
						, NStr::gc_Str<"">
						, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pGeneratedSql = &NStr::gc_Str<"name = 'featured'">.m_Str}}
					)
				)
			)
		)
	;
	constexpr auto gc_AdoptCollationGeneratedSchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"adopt_collation_generated_0001">
			, fg_SqlDatabase(NStr::gc_Str<"adopt_collation_generated_database">, gc_AdoptCollationGeneratedTable)
		)
	;
	constexpr auto gc_AdoptCollationGeneratedSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptCollationGeneratedSchemaVersion));

	// SQLite reads the unquoted keyword offset in the generated expression as the column.
	constexpr auto gc_AdoptCollationKeywordGeneratedTable = fg_SqlTable<CAdoptCollationRow>
		(
			NStr::gc_Str<"adopt_collation">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptCollationRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn
				(
					NStr::gc_Str<"offset">
					, &CAdoptCollationRow::m_Name
					, fg_SqlColumnOptions(ESqlColumnFlag::mc_None, NStr::gc_Str<"">, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pCollationSql = &NStr::gc_Str<"NOCASE">.m_Str}})
				)
				, fg_SqlColumn
				(
					NStr::gc_Str<"featured">
					, &CAdoptCollationRow::m_Featured
					, fg_SqlColumnOptions
					(
						ESqlColumnFlag::mc_None
						, NStr::gc_Str<"">
						, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pGeneratedSql = &NStr::gc_Str<"offset = 'featured'">.m_Str}}
					)
				)
			)
		)
	;
	constexpr auto gc_AdoptCollationKeywordGeneratedSchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"adopt_collation_keyword_generated_0001">
			, fg_SqlDatabase(NStr::gc_Str<"adopt_collation_keyword_generated_database">, gc_AdoptCollationKeywordGeneratedTable)
		)
	;
	constexpr auto gc_AdoptCollationKeywordGeneratedSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptCollationKeywordGeneratedSchemaVersion));

	struct CAdoptCaptureRow
	{
		int64 m_ID = 0;
		int64 m_True = 0;
		NStorage::TCOptional<int64> m_Flag;
	};

	// The declaration adds a column named true, which SQLite reads for TRUE in the expressions of the table.
	constexpr auto gc_AdoptCaptureGeneratedTable = fg_SqlTable<CAdoptCaptureRow>
		(
			NStr::gc_Str<"adopt_capture">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptCaptureRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"true">, &CAdoptCaptureRow::m_True, ESqlColumnFlag::mc_None, NStr::gc_Str<"0">)
				, fg_SqlColumn
				(
					NStr::gc_Str<"flag">
					, &CAdoptCaptureRow::m_Flag
					, fg_SqlColumnOptions(ESqlColumnFlag::mc_None, NStr::gc_Str<"">, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pGeneratedSql = &NStr::gc_Str<"TRUE">.m_Str}})
				)
			)
		)
	;
	constexpr auto gc_AdoptCaptureGeneratedSchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"adopt_capture_generated_0001">
			, fg_SqlDatabase(NStr::gc_Str<"adopt_capture_generated_database">, gc_AdoptCaptureGeneratedTable)
		)
	;
	constexpr auto gc_AdoptCaptureGeneratedSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptCaptureGeneratedSchemaVersion));

	constexpr auto gc_AdoptCaptureTable = fg_SqlTable<CAdoptCaptureRow>
		(
			NStr::gc_Str<"adopt_capture">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptCaptureRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"true">, &CAdoptCaptureRow::m_True, ESqlColumnFlag::mc_None, NStr::gc_Str<"0">)
			)
		)
	;
	constexpr auto gc_AdoptCaptureSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"adopt_capture_0001">, fg_SqlDatabase(NStr::gc_Str<"adopt_capture_database">, gc_AdoptCaptureTable));
	constexpr auto gc_AdoptCaptureSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptCaptureSchemaVersion));

	constexpr auto gc_AdoptCollationCheckTable = fg_SqlTable<CIntegerKeyRow>
		(
			NStr::gc_Str<"adopt_collation">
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
						,
						{
							{
								.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str
								, .m_pCollationSql = &NStr::gc_Str<"NOCASE">.m_Str
								, .m_pCustomSql = &NStr::gc_Str<"CHECK (value IN ('draft', 'done'))">.m_Str
							}
						}
					)
				)
			)
		)
	;
	constexpr auto gc_AdoptCollationCheckSchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"adopt_collation_check_0001">
			, fg_SqlDatabase(NStr::gc_Str<"adopt_collation_check_database">, gc_AdoptCollationCheckTable)
		)
	;
	constexpr auto gc_AdoptCollationCheckSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptCollationCheckSchemaVersion));

	constexpr auto gc_AdoptCollationIndexTable = fg_SqlTable<CIntegerKeyRow>
		(
			NStr::gc_Str<"adopt_collation">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CIntegerKeyRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn
				(
					NStr::gc_Str<"value">
					, &CIntegerKeyRow::m_Value
					, fg_SqlColumnOptions(ESqlColumnFlag::mc_None, NStr::gc_Str<"">, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pCollationSql = &NStr::gc_Str<"NOCASE">.m_Str}})
				)
			)
		)
	;
	constexpr auto gc_AdoptCollationIndexSchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"adopt_collation_index_0001">
			, fg_SqlDatabase(NStr::gc_Str<"adopt_collation_index_database">, gc_AdoptCollationIndexTable)
		)
	;
	constexpr auto gc_AdoptCollationIndexSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptCollationIndexSchemaVersion));

	constexpr auto gc_AdoptCollationUniqueTable = fg_SqlTable<CIntegerKeyRow>
		(
			NStr::gc_Str<"adopt_collation_unique">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CIntegerKeyRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn
				(
					NStr::gc_Str<"value">
					, &CIntegerKeyRow::m_Value
					, fg_SqlColumnOptions(ESqlColumnFlag::mc_Unique, NStr::gc_Str<"">, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pCollationSql = &NStr::gc_Str<"NOCASE">.m_Str}})
				)
			)
		)
	;
	constexpr auto gc_AdoptCollationUniqueSchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"adopt_collation_unique_0001">
			, fg_SqlDatabase(NStr::gc_Str<"adopt_collation_unique_database">, gc_AdoptCollationUniqueTable)
		)
	;
	constexpr auto gc_AdoptCollationUniqueSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptCollationUniqueSchemaVersion));

	// The second version declares integer_keys and rebuilds it, so a live integer_keys table is adopted by the rebuild.
	constexpr auto gc_RebuildAdoptMarkerTable = fg_SqlTable<CIntegerKeyRow>
		(
			NStr::gc_Str<"rebuild_adopt_marker">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CIntegerKeyRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"value">, &CIntegerKeyRow::m_Value))
		)
	;
	constexpr auto gc_RebuildAdoptV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"rebuild_adopt_0001">
			, fg_SqlDatabase(NStr::gc_Str<"rebuild_adopt_database">, gc_RebuildAdoptMarkerTable)
		)
	;
	constexpr auto gc_RebuildAdoptV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"rebuild_adopt_0002">
			, fg_SqlDatabase(NStr::gc_Str<"rebuild_adopt_database">, gc_RebuildAdoptMarkerTable, gc_IntegerKeyTable)
		)
	;
	constexpr auto gc_RebuildAdoptV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RebuildAdoptV1SchemaVersion));
	constexpr auto gc_RebuildAdoptSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RebuildAdoptV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RebuildAdoptV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"integer_keys">))
		)
	;

	struct CRawChangeRow
	{
		int64 m_ID = 0;
		NStorage::TCOptional<NStr::CStr> m_Note;
	};

	constexpr auto gc_RawChangeNarrowTable = fg_SqlTable<CRawChangeRow>
		(
			NStr::gc_Str<"raw_change">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRawChangeRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;
	constexpr auto gc_RawChangeTable = fg_SqlTable<CRawChangeRow>
		(
			NStr::gc_Str<"raw_change">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRawChangeRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"note">, &CRawChangeRow::m_Note))
		)
	;
	constexpr auto gc_RawChangeReorderedTable = fg_SqlTable<CRawChangeRow>
		(
			NStr::gc_Str<"raw_change">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"note">, &CRawChangeRow::m_Note), fg_SqlColumn(NStr::gc_Str<"id">, &CRawChangeRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;
	constexpr auto gc_RawChangeNarrowSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"raw_change_0001">, fg_SqlDatabase(NStr::gc_Str<"raw_change_database">, gc_RawChangeNarrowTable));
	constexpr auto gc_RawChangeV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"raw_change_0001">, fg_SqlDatabase(NStr::gc_Str<"raw_change_database">, gc_RawChangeTable));
	constexpr auto gc_RawChangeV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"raw_change_0002">, fg_SqlDatabase(NStr::gc_Str<"raw_change_database">, gc_RawChangeTable));
	constexpr auto gc_RawChangeReorderedSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"raw_change_0002">, fg_SqlDatabase(NStr::gc_Str<"raw_change_database">, gc_RawChangeReorderedTable));
	constexpr auto gc_RawChangeNarrowSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RawChangeNarrowSchemaVersion));
	constexpr auto gc_RawChangeV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RawChangeV1SchemaVersion));

	// Rebuilds raw_change and adds the note column.
	constexpr auto gc_RawChangeAddSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RawChangeNarrowSchemaVersion)
			, fg_SqlSchemaMigration(gc_RawChangeV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"raw_change">))
		)
	;

	// Rebuilds raw_change with the same columns.
	constexpr auto gc_RawChangeSameSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RawChangeV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RawChangeV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"raw_change">))
		)
	;

	// Rebuilds raw_change with its columns in another order.
	constexpr auto gc_RawChangeReorderSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RawChangeV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RawChangeReorderedSchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"raw_change">))
		)
	;

	// Drops note and declares a new note column of the same name and type.
	constexpr auto gc_RawChangeReplaceSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RawChangeV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RawChangeV2SchemaVersion, fg_SqlDropColumn(NStr::gc_Str<"raw_change">, NStr::gc_Str<"note">))
		)
	;

	// Rebuilds raw_change with a note that custom SQL gives the NOCASE collation.
	constexpr auto gc_RawChangeCustomCollationTable = fg_SqlTable<CRawChangeRow>
		(
			NStr::gc_Str<"raw_change">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRawChangeRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn
				(
					NStr::gc_Str<"note">
					, &CRawChangeRow::m_Note
					, fg_SqlColumnOptions(ESqlColumnFlag::mc_None, NStr::gc_Str<"">, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pCustomSql = &NStr::gc_Str<"COLLATE NOCASE">.m_Str}})
				)
			)
		)
	;
	constexpr auto gc_RawChangeCustomCollationSchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"raw_change_0002">
			, fg_SqlDatabase(NStr::gc_Str<"raw_change_database">, gc_RawChangeCustomCollationTable)
		)
	;
	constexpr auto gc_RawChangeCustomCollationSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RawChangeV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RawChangeCustomCollationSchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"raw_change">))
		)
	;

	// Custom SQL gives code the NOCASE collation, so the unique index that the second version declares compares codes without case.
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

	struct CDropCastIndexV1Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Email;
		NStorage::TCOptional<NStr::CStr> m_Text;
	};

	struct CDropCastIndexV2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Email;
	};

	// The dropped column is named like the type of a cast in an index expression that does not use the column.
	constexpr auto gc_DropCastIndexV1Table = fg_SqlTable<CDropCastIndexV1Row>
		(
			NStr::gc_Str<"drop_cast_index">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropCastIndexV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"email">, &CDropCastIndexV1Row::m_Email)
				, fg_SqlColumn(NStr::gc_Str<"text">, &CDropCastIndexV1Row::m_Text)
			)
		)
	;
	constexpr auto gc_DropCastIndexV2Table = fg_SqlTable<CDropCastIndexV2Row>
		(
			NStr::gc_Str<"drop_cast_index">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CDropCastIndexV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"email">, &CDropCastIndexV2Row::m_Email))
		)
	;
	constexpr auto gc_DropCastIndexV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"drop_cast_index_0001">
			, fg_SqlDatabase(NStr::gc_Str<"drop_cast_index_database">, gc_DropCastIndexV1Table)
		)
	;
	constexpr auto gc_DropCastIndexV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"drop_cast_index_0002">
			, fg_SqlDatabase(NStr::gc_Str<"drop_cast_index_database">, gc_DropCastIndexV2Table)
		)
	;
	// Rebuilds fk_child, which declares an index.
	constexpr auto gc_FkChildRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(NDatabaseBackend::gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration(NDatabaseBackend::gc_FkVersion2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"fk_child">))
		)
	;

	constexpr auto gc_DropCastIndexV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_DropCastIndexV1SchemaVersion));
	constexpr auto gc_DropCastIndexSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_DropCastIndexV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_DropCastIndexV2SchemaVersion, fg_SqlDropColumn(NStr::gc_Str<"drop_cast_index">, NStr::gc_Str<"text">))
		)
	;

	struct CAffinityIndexV1Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Email;
		int64 m_Rank = 0;
	};

	struct CAffinityIndexV2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Email;
		NStr::CStr m_Rank;
	};

	// Changing rank to TEXT makes a partial index WHERE rank < 10 compare text, so it would stop covering rank 2.
	constexpr auto gc_AffinityIndexV1Table = fg_SqlTable<CAffinityIndexV1Row>
		(
			NStr::gc_Str<"affinity_index">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAffinityIndexV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"email">, &CAffinityIndexV1Row::m_Email)
				, fg_SqlColumn(NStr::gc_Str<"rank">, &CAffinityIndexV1Row::m_Rank)
			)
		)
	;
	constexpr auto gc_AffinityIndexV2Table = fg_SqlTable<CAffinityIndexV2Row>
		(
			NStr::gc_Str<"affinity_index">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAffinityIndexV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"email">, &CAffinityIndexV2Row::m_Email)
				, fg_SqlColumn(NStr::gc_Str<"rank">, &CAffinityIndexV2Row::m_Rank)
			)
		)
	;
	constexpr auto gc_AffinityIndexV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"affinity_index_0001">
			, fg_SqlDatabase(NStr::gc_Str<"affinity_index_database">, gc_AffinityIndexV1Table)
		)
	;
	constexpr auto gc_AffinityIndexV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"affinity_index_0002">
			, fg_SqlDatabase(NStr::gc_Str<"affinity_index_database">, gc_AffinityIndexV2Table)
		)
	;
	constexpr auto gc_AffinityIndexV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AffinityIndexV1SchemaVersion));
	constexpr auto gc_AffinityIndexSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_AffinityIndexV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_AffinityIndexV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"affinity_index">))
		)
	;

	constexpr auto gc_GeneratedIndexFeaturedOptions = fg_SqlColumnOptions
		(
			ESqlColumnFlag::mc_None
			, NStr::gc_Str<"">
			, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pGeneratedSql = &NStr::gc_Str<"name = 'featured'">.m_Str}}
		)
	;

	// Changing name from NOCASE to BINARY recomputes featured, so a partial index WHERE featured = 1 would stop covering a row named FEATURED.
	constexpr auto gc_GeneratedIndexV1Table = fg_SqlTable<CAdoptCollationRow>
		(
			NStr::gc_Str<"generated_index">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptCollationRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn
				(
					NStr::gc_Str<"name">
					, &CAdoptCollationRow::m_Name
					, fg_SqlColumnOptions(ESqlColumnFlag::mc_None, NStr::gc_Str<"">, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pCollationSql = &NStr::gc_Str<"NOCASE">.m_Str}})
				)
				, fg_SqlColumn(NStr::gc_Str<"featured">, &CAdoptCollationRow::m_Featured, gc_GeneratedIndexFeaturedOptions)
			)
		)
	;
	constexpr auto gc_GeneratedIndexV2Table = fg_SqlTable<CAdoptCollationRow>
		(
			NStr::gc_Str<"generated_index">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptCollationRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CAdoptCollationRow::m_Name)
				, fg_SqlColumn(NStr::gc_Str<"featured">, &CAdoptCollationRow::m_Featured, gc_GeneratedIndexFeaturedOptions)
			)
		)
	;
	constexpr auto gc_GeneratedIndexV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"generated_index_0001">
			, fg_SqlDatabase(NStr::gc_Str<"generated_index_database">, gc_GeneratedIndexV1Table)
		)
	;
	constexpr auto gc_GeneratedIndexV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"generated_index_0002">
			, fg_SqlDatabase(NStr::gc_Str<"generated_index_database">, gc_GeneratedIndexV2Table)
		)
	;
	constexpr auto gc_GeneratedIndexV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_GeneratedIndexV1SchemaVersion));
	constexpr auto gc_GeneratedIndexSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_GeneratedIndexV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_GeneratedIndexV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"generated_index">))
		)
	;

	constexpr auto gc_GeneratedIndexKeywordFeaturedOptions = fg_SqlColumnOptions
		(
			ESqlColumnFlag::mc_None
			, NStr::gc_Str<"">
			, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pGeneratedSql = &NStr::gc_Str<"offset = 'featured'">.m_Str}}
		)
	;

	// As gc_GeneratedIndexV1Table, with a column named offset that SQLite reads as a column where the generated expression leaves the keyword unquoted.
	constexpr auto gc_GeneratedIndexKeywordV1Table = fg_SqlTable<CAdoptCollationRow>
		(
			NStr::gc_Str<"generated_index">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptCollationRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn
				(
					NStr::gc_Str<"offset">
					, &CAdoptCollationRow::m_Name
					, fg_SqlColumnOptions(ESqlColumnFlag::mc_None, NStr::gc_Str<"">, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pCollationSql = &NStr::gc_Str<"NOCASE">.m_Str}})
				)
				, fg_SqlColumn(NStr::gc_Str<"featured">, &CAdoptCollationRow::m_Featured, gc_GeneratedIndexKeywordFeaturedOptions)
			)
		)
	;
	constexpr auto gc_GeneratedIndexKeywordV2Table = fg_SqlTable<CAdoptCollationRow>
		(
			NStr::gc_Str<"generated_index">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptCollationRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"offset">, &CAdoptCollationRow::m_Name)
				, fg_SqlColumn(NStr::gc_Str<"featured">, &CAdoptCollationRow::m_Featured, gc_GeneratedIndexKeywordFeaturedOptions)
			)
		)
	;
	constexpr auto gc_GeneratedIndexKeywordV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"generated_index_keyword_0001">
			, fg_SqlDatabase(NStr::gc_Str<"generated_index_keyword_database">, gc_GeneratedIndexKeywordV1Table)
		)
	;
	constexpr auto gc_GeneratedIndexKeywordV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"generated_index_keyword_0002">
			, fg_SqlDatabase(NStr::gc_Str<"generated_index_keyword_database">, gc_GeneratedIndexKeywordV2Table)
		)
	;
	constexpr auto gc_GeneratedIndexKeywordV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_GeneratedIndexKeywordV1SchemaVersion));
	constexpr auto gc_GeneratedIndexKeywordSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_GeneratedIndexKeywordV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_GeneratedIndexKeywordV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"generated_index">))
		)
	;

	struct CGeneratedRebindRow
	{
		int64 m_ID = 0;
		int64 m_Code = 0;
		int64 m_True = 0;
		NStorage::TCOptional<int64> m_CodeKey;
	};

	constexpr auto gc_GeneratedRebindCodeKeyOptions = fg_SqlColumnOptions
		(
			ESqlColumnFlag::mc_None
			, NStr::gc_Str<"">
			, {{.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str, .m_pGeneratedSql = &NStr::gc_Str<"code + true">.m_Str}}
		)
	;

	// Version 2 adds a column named true, which SQLite reads for TRUE in code_key, so the rebuild changes every key by one.
	constexpr auto gc_GeneratedRebindV1Table = fg_SqlTable<CGeneratedRebindRow>
		(
			NStr::gc_Str<"generated_rebind">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CGeneratedRebindRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CGeneratedRebindRow::m_Code)
				, fg_SqlColumn(NStr::gc_Str<"code_key">, &CGeneratedRebindRow::m_CodeKey, gc_GeneratedRebindCodeKeyOptions)
			)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"generated_rebind_code_key">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"code_key">))
		)
	;
	constexpr auto gc_GeneratedRebindV2Table = fg_SqlTable<CGeneratedRebindRow>
		(
			NStr::gc_Str<"generated_rebind">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CGeneratedRebindRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CGeneratedRebindRow::m_Code)
				, fg_SqlColumn(NStr::gc_Str<"true">, &CGeneratedRebindRow::m_True, ESqlColumnFlag::mc_None, NStr::gc_Str<"0">)
				, fg_SqlColumn(NStr::gc_Str<"code_key">, &CGeneratedRebindRow::m_CodeKey, gc_GeneratedRebindCodeKeyOptions)
			)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"generated_rebind_code_key">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"code_key">))
		)
	;
	constexpr auto gc_GeneratedRebindV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"generated_rebind_0001">
			, fg_SqlDatabase(NStr::gc_Str<"generated_rebind_database">, gc_GeneratedRebindV1Table)
		)
	;
	constexpr auto gc_GeneratedRebindV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"generated_rebind_0002">
			, fg_SqlDatabase(NStr::gc_Str<"generated_rebind_database">, gc_GeneratedRebindV2Table)
		)
	;
	constexpr auto gc_GeneratedRebindV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_GeneratedRebindV1SchemaVersion));
	constexpr auto gc_GeneratedRebindSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_GeneratedRebindV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_GeneratedRebindV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"generated_rebind">))
		)
	;

	struct CImplicitReferenceParentRow
	{
		int64 m_ID = 0;
		int64 m_Code = 0;
	};

	// A child that references implicit_reference_parent without naming columns references its primary key, which version 2 moves from id to code.
	constexpr auto gc_ImplicitReferenceParentV1Table = fg_SqlTable<CImplicitReferenceParentRow>
		(
			NStr::gc_Str<"implicit_reference_parent">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CImplicitReferenceParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CImplicitReferenceParentRow::m_Code)
			)
		)
	;
	constexpr auto gc_ImplicitReferenceParentV2Table = fg_SqlTable<CImplicitReferenceParentRow>
		(
			NStr::gc_Str<"implicit_reference_parent">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CImplicitReferenceParentRow::m_ID)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CImplicitReferenceParentRow::m_Code, ESqlColumnFlag::mc_PrimaryKey)
			)
		)
	;
	constexpr auto gc_ImplicitReferenceV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"implicit_reference_0001">
			, fg_SqlDatabase(NStr::gc_Str<"implicit_reference_database">, gc_ImplicitReferenceParentV1Table)
		)
	;
	constexpr auto gc_ImplicitReferenceV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"implicit_reference_0002">
			, fg_SqlDatabase(NStr::gc_Str<"implicit_reference_database">, gc_ImplicitReferenceParentV2Table)
		)
	;
	constexpr auto gc_ImplicitReferenceV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_ImplicitReferenceV1SchemaVersion));
	constexpr auto gc_ImplicitReferenceSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_ImplicitReferenceV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_ImplicitReferenceV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"implicit_reference_parent">))
		)
	;

	struct CAdoptBlobRow
	{
		int64 m_ID = 0;
		NContainer::CIOByteVector m_Value;
	};

	constexpr auto gc_AdoptBlobTable = fg_SqlTable<CAdoptBlobRow>
		(
			NStr::gc_Str<"adopt_blob">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptBlobRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CAdoptBlobRow::m_Value, ESqlColumnFlag::mc_Unique)
			)
		)
	;
	constexpr auto gc_AdoptBlobSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"adopt_blob_0001">, fg_SqlDatabase(NStr::gc_Str<"adopt_blob_database">, gc_AdoptBlobTable));
	constexpr auto gc_AdoptBlobSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptBlobSchemaVersion));

	TCFuture<umint> fg_CountRawStreamRows(CSqlRawStream _Stream)
	{
		umint nRows = 0;
		for (auto iBatch = co_await fg_Move(_Stream.m_Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
			nRows += (*iBatch).f_GetLen();

		co_return nRows;
	}

	auto fg_CreateSqliteBackendFactory(CStr const &_Path)
	{
		return [Path = _Path](ICSqlSchemaVersions const *_pSchemaVersions)
			{
				CSQLiteDatabaseBackendSettings Settings;
				Settings.m_Path = Path;

				return fg_CreateDatabaseBackendSQLite(_pSchemaVersions, fg_Move(Settings));
			}
		;
	}

	struct CSQLiteDatabase_Tests : public NMib::NTest::CTest
	{
		void f_DoTests();
	};

	void CSQLiteDatabase_Tests::f_DoTests()
	{
		DMibTestSuite("Typed SQLite database in memory") -> TCFuture<void>
		{
			co_await NDatabaseBackend::fg_TestSqlDatabase(fg_CreateSqliteBackendFactory(":memory:"));

			co_return {};
		};

		DMibTestSuite("Typed SQLite database file") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabase.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabase(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite file database syncs every commit unless the settings choose NORMAL") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pName;
				bool m_bSynchronousNormal;
				int64 m_ExpectedSynchronous; // PRAGMA synchronous reports NORMAL as 1 and FULL as 2.
			};

			static constexpr CCase c_Cases[] =
				{
					{"Default", false, 2}
					, {"NORMAL", true, 1}
				}
			;

			for (umint iCase = 0; iCase < fg_ArraySize(c_Cases); ++iCase)
			{
				auto const &Case = c_Cases[iCase];
				DMibTestPath(CStr(Case.m_pName));

				// Windows cannot delete the database while a client from an earlier iteration still has it open.
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteSynchronous{}.sqlite"_f << iCase);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				CSQLiteDatabaseBackendSettings Settings;
				Settings.m_Path = DatabasePath;
				Settings.m_bSynchronousNormal = Case.m_bSynchronousNormal;
				CSqlDatabaseClient Database(fg_CreateDatabaseBackendSQLite(&NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings)));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				// Raw SQL in a write transaction runs on the connection that commits.
				for (umint iTransaction = 0; iTransaction < 2; ++iTransaction)
				{
					DMibTestPath("Transaction {}"_f << iTransaction);

					auto Transaction = co_await Database.f_BeginTransaction();
					CSqlRawResult Synchronous = co_await Transaction.f_QueryRaw(CStr("PRAGMA synchronous"));
					co_await Transaction.f_Commit();
					DMibAssert(Synchronous.m_Rows.f_GetLen(), ==, umint(1));
					DMibExpect(Synchronous.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, Case.m_ExpectedSynchronous);
				}
			}

			co_return {};
		};

		DMibTestSuite("SQLite typed insert into autoincrement-only table") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions);
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			co_await Database.f_ExecuteRaw("CREATE TABLE id_only_default (id INTEGER PRIMARY KEY AUTOINCREMENT)");

			co_await Database.f_Insert(NDatabaseBackend::gc_IdOnlyTable, NDatabaseBackend::CIdOnlyRow{});
			co_await Database.f_Insert(NDatabaseBackend::gc_IdOnlyTable, NDatabaseBackend::CIdOnlyRow{});

			CSqlRawResult Result = co_await Database.f_QueryRaw("SELECT COUNT(*) AS row_count, MIN(id) AS min_id, MAX(id) AS max_id FROM id_only_default");
			DMibExpect(Result.m_Rows.f_GetLen(), ==, umint(1));
			if (Result.m_Rows.f_GetLen() == 1 && Result.m_Rows[0].m_Values.f_GetLen() == 3)
			{
				DMibExpect(Result.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));
				DMibExpect(Result.m_Rows[0].m_Values[1].f_GetAsType<int64>(), ==, int64(1));
				DMibExpect(Result.m_Rows[0].m_Values[2].f_GetAsType<int64>(), ==, int64(2));
			}

			co_return {};
		};

		DMibTestSuite("SQLite empty path uses a single shared connection") -> TCFuture<void>
		{
			CSQLiteDatabaseBackendSettings Settings;
			Settings.m_Path = "";
			Settings.m_nReadConnections = 4;

			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendSQLite(&NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings));
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			// An empty path gives each connection a private temporary database.
			co_await Database.f_Insert<NDatabaseBackend::gc_InsertPerson>(NStr::CStr("empty-path@example.com"));

			umint nCount = co_await Database.f_Count<NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("empty-path@example.com"));
			DMibExpect(nCount, ==, umint(1));

			co_return {};
		};

		DMibTestSuite("SQLite unique column flag is enforced") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions);
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			CStr CreateSql = co_await NMib::NSQL::NPrivate::fg_SqliteCreateTable(NDatabaseBackend::gc_UniqueColumnTable.f_Describe(), false);
			co_await Database.f_ExecuteRaw(fg_Move(CreateSql));

			NDatabaseBackend::CUniqueColumnRow Row;
			Row.m_Code = "duplicate-code";
			co_await Database.f_Insert(NDatabaseBackend::gc_UniqueColumnTable, fg_TempCopy(Row));

			auto DuplicateResult = co_await Database.f_Insert(NDatabaseBackend::gc_UniqueColumnTable, fg_TempCopy(Row)).f_Wrap();
			DMibExpect(bool(DuplicateResult), ==, false);

			co_return {};
		};

		DMibTestSuite("SQLite raw query routes a returning mutation to the write connection") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRawReturning.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			CSqlRawResult Result = co_await Database.f_QueryRaw(NStr::CStr("INSERT INTO people (email) VALUES ('raw-returning@example.com') RETURNING id"));
			DMibExpect(Result.m_Rows.f_GetLen(), ==, umint(1));

			umint nCount = co_await Database.f_Count<NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("raw-returning@example.com"));
			DMibExpect(nCount, ==, umint(1));

			co_return {};
		};

		DMibTestSuite("SQLite raw stream bounds null-column type inference") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRawStreamNullInference.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			co_await Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE null_stream (id INTEGER PRIMARY KEY, late_value INTEGER)"));
			// SQLite reports no declared type for late_value + 0. Its first non-NULL value is beyond the inference limit.
			co_await Database.f_ExecuteRaw
				(
					NStr::CStr("WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 200) INSERT INTO null_stream (id, late_value) SELECT n, NULL FROM seq")
				)
			;
			co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO null_stream (id, late_value) VALUES (201, 42)"));

			CSqlRawOperation Operation;
			Operation.m_Sql = "SELECT late_value + 0 AS value FROM null_stream ORDER BY id";
			Operation.m_nRowsPerBatch = 16;

			auto Stream = co_await Database.f_QueryRawStream(fg_Move(Operation));
			DMibExpect(Stream.m_Columns.f_GetLen(), ==, umint(1));
			DMibExpect(Stream.m_Columns[0].m_ValueType, ==, ESqlValueType::mc_Null);

			umint nRows = 0;
			umint nNonNull = 0;
			int64 LastValue = 0;
			for (auto iBatch = co_await fg_Move(Stream.m_Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
			{
				for (auto const &Row : *iBatch)
				{
					++nRows;
					if (Row.m_Values[0].f_GetTypeID() != ESqlValueType::mc_Null)
					{
						++nNonNull;
						LastValue = Row.m_Values[0].f_GetAsType<int64>();
					}
				}
			}

			DMibExpect(nRows, ==, umint(201));
			DMibExpect(nNonNull, ==, umint(1));
			DMibExpect(LastValue, ==, int64(42));

			co_return {};
		};

		DMibTestSuite("SQLite raw bind parameter count is enforced") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteBindParameterCount.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			// SQLite itself would bind the missing value as NULL.
			auto MissingValueResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT ? AS value")).f_Wrap();
			DMibExpect(bool(MissingValueResult), ==, false);

			NContainer::TCVector<CSqlValue> OneValue;
			OneValue.f_InsertLast(NStr::CStr("only-one@example.com"));
			auto TooFewResult = co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO people (email) VALUES (?), (?)"), fg_Move(OneValue)).f_Wrap();
			DMibExpect(bool(TooFewResult), ==, false);

			co_return {};
		};

		DMibTestSuite("SQLite open can be retried after WAL setup fails") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteOpenRetry.sqlite";
			auto WritableAttributes = NFile::EFileAttrib_UnixAttributesValid | NFile::EFileAttrib_UserRead | NFile::EFileAttrib_UserWrite;
			if (NFile::CFile::fs_FileExists(DatabasePath))
				NFile::CFile::fs_SetAttributes(DatabasePath, WritableAttributes);
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			// SQLite can open a read-only empty file as an empty database but cannot switch it to WAL.
			auto ReadOnlyAttributes = NFile::EFileAttrib_UnixAttributesValid | NFile::EFileAttrib_UserRead;
#ifdef DPlatformFamily_Windows
			// Windows ignores Unix permissions. On macOS an immutable read-only file prevents restoring its mode.
			ReadOnlyAttributes |= NFile::EFileAttrib_ReadOnly;
#endif
			NFile::CFile::fs_WriteFile(DatabasePath, NContainer::CByteVector());
			NFile::CFile::fs_SetAttributes(DatabasePath, ReadOnlyAttributes);
			auto RestoreWritable = g_OnScopeExit / [&]
				{
					NFile::CFile::fs_SetAttributes(DatabasePath, WritableAttributes);
				}
			;

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
			for (umint iAttempt = 0; iAttempt < 2; ++iAttempt)
			{
				DMibTestPath("Attempt {}"_f << iAttempt);

				auto OpenResult = co_await Database.f_Open().f_Wrap();
				DMibExpect(bool(OpenResult), ==, false);
				if (!OpenResult)
					DMibExpect(OpenResult.f_GetExceptionStr().f_Find("readonly") >= aint(0), ==, true);
			}

			NFile::CFile::fs_SetAttributes(DatabasePath, WritableAttributes);
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			CSqlRawResult Count = co_await Database.f_QueryRaw(CStr("SELECT count(*) AS value FROM people"));
			DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

			co_return {};
		};

		DMibTestSuite("SQLite raw columns follow a schema change between prepare and step") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRawReprepare.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			NPrivate::CSQLiteDatabaseHandle Reader;
			NPrivate::CSQLiteDatabaseHandle Writer;
			co_await Writer.f_Open(DatabasePath);
			co_await Reader.f_Open(DatabasePath);
			co_await Writer.f_Execute(CStr("CREATE TABLE reprepare (a INTEGER)"));
			co_await Writer.f_Execute(CStr("INSERT INTO reprepare (a) VALUES (1)"));

			// The first step can reprepare SELECT * after the schema change and expose a new column.
			{
				auto Statement = co_await Reader.f_PrepareRaw(CStr("SELECT * FROM reprepare"), {});
				co_await Writer.f_Execute(CStr("ALTER TABLE reprepare ADD COLUMN b INTEGER DEFAULT 2"));

				auto Result = co_await Reader.f_SelectRaw(fg_Move(Statement));
				DMibExpect(Result.m_Columns.f_GetLen(), ==, umint(2));
				DMibAssert(Result.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Result.m_Rows[0].m_Values.f_GetLen(), ==, umint(2));
			}

			{
				auto Statement = co_await Reader.f_PrepareRaw(CStr("SELECT * FROM reprepare"), {});
				co_await Writer.f_Execute(CStr("ALTER TABLE reprepare ADD COLUMN c INTEGER DEFAULT 3"));

				auto Start = co_await NPrivate::fg_SqliteRawStreamStart(Reader, *Statement.m_pStatement);
				DMibExpect(Start.m_Columns.f_GetLen(), ==, umint(3));
				DMibAssert(Start.m_FirstRows.f_GetLen(), ==, umint(1));
				DMibExpect(Start.m_FirstRows[0].m_Values.f_GetLen(), ==, umint(3));
			}

			co_return {};
		};

		DMibTestSuite("SQLite rejects zero pipeline length") -> TCFuture<void>
		{
			CSQLiteDatabaseBackendSettings Settings;
			Settings.m_Path = ":memory:";
			Settings.m_nPipelineLength = 0;

			CSqlDatabaseClient Database(fg_CreateDatabaseBackendSQLite(&NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings)));
			auto OpenResult = co_await Database.f_Open().f_Wrap();
			DMibExpect(bool(OpenResult), ==, false);
			if (!OpenResult)
				DMibExpect(OpenResult.f_GetExceptionStr().f_Find("pipeline length must be at least one") >= aint(0), ==, true);

			co_return {};
		};

		DMibTestSuite("SQLite raw empty statement is rejected") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteEmptyStatement.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			// An empty or comment-only string prepares no statement. Stepping that null statement would report SQLITE_MISUSE instead of the prepare-time error.
			auto EmptyQuery = co_await Database.f_QueryRaw(NStr::CStr("")).f_Wrap();
			DMibExpect(bool(EmptyQuery), ==, false);
			DMibExpect(EmptyQuery.f_GetExceptionStr().f_Find("no statement to execute") >= aint(0), ==, true);

			auto WhitespaceQuery = co_await Database.f_QueryRaw(NStr::CStr("   \n\t")).f_Wrap();
			DMibExpect(bool(WhitespaceQuery), ==, false);
			DMibExpect(WhitespaceQuery.f_GetExceptionStr().f_Find("no statement to execute") >= aint(0), ==, true);

			auto CommentQuery = co_await Database.f_QueryRaw(NStr::CStr("-- just a comment")).f_Wrap();
			DMibExpect(bool(CommentQuery), ==, false);
			DMibExpect(CommentQuery.f_GetExceptionStr().f_Find("no statement to execute") >= aint(0), ==, true);

			CSqlRawResult TrailingCommentQuery = co_await Database.f_QueryRaw
				(
					NStr::CStr
					(
						"SELECT 1 AS value; -- trailing comment\n"
						"/* and another */"
					)
				)
			;
			DMibExpect(TrailingCommentQuery.m_Rows.f_GetLen(), ==, umint(1));

			auto TrailingStatementQuery = co_await Database.f_QueryRaw
				(
					NStr::CStr
					(
						"SELECT 1 AS value; -- comment\n"
						"SELECT 2 AS value"
					)
				)
				.f_Wrap()
			;
			DMibExpect(bool(TrailingStatementQuery), ==, false);

			// SQLite skips leading empty statements when preparing SQL.
			CSqlRawResult LeadingEmptyQuery = co_await Database.f_QueryRaw(NStr::CStr(";SELECT 1 AS value"));
			DMibExpect(LeadingEmptyQuery.m_Rows.f_GetLen(), ==, umint(1));

			CSqlRawResult LeadingEmptiesQuery = co_await Database.f_QueryRaw
				(
					NStr::CStr
					(
						" ; -- comment\n"
						" ; SELECT 1 AS value;"
					)
				)
			;
			DMibExpect(LeadingEmptiesQuery.m_Rows.f_GetLen(), ==, umint(1));

			auto LeadingEmptyTrailingQuery = co_await Database.f_QueryRaw(NStr::CStr(";SELECT 1 AS value; SELECT 2 AS value")).f_Wrap();
			DMibExpect(bool(LeadingEmptyTrailingQuery), ==, false);

			auto SemicolonQuery = co_await Database.f_QueryRaw(NStr::CStr(";")).f_Wrap();
			DMibExpect(bool(SemicolonQuery), ==, false);

			auto TrailingPragmaExecute = co_await Database.f_ExecuteRaw(NStr::CStr("SELECT 1; PRAGMA foreign_keys=OFF")).f_Wrap();
			DMibExpect(bool(TrailingPragmaExecute), ==, false);
			auto LeadingPragmaExecute = co_await Database.f_ExecuteRaw(NStr::CStr("PRAGMA foreign_keys=OFF; SELECT 1")).f_Wrap();
			DMibExpect(bool(LeadingPragmaExecute), ==, false);
			CSqlRawResult ForeignKeys = co_await Database.f_QueryRaw(NStr::CStr("PRAGMA foreign_keys"));
			DMibExpect(ForeignKeys.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			auto EmptyExecute = co_await Database.f_ExecuteRaw(NStr::CStr("")).f_Wrap();
			DMibExpect(bool(EmptyExecute), ==, false);
			DMibExpect(EmptyExecute.f_GetExceptionStr().f_Find("no statement to execute") >= aint(0), ==, true);

			umint nInserted = co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO people (email) VALUES ('empty-stmt-after@example.com')"));
			DMibExpect(nInserted, ==, umint(1));

			co_return {};
		};

		DMibTestSuite("SQLite raw DROP TABLE of a referenced table reports zero affected rows") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRawDropReferencedTable.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			co_await Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE raw_drop_parent (id INTEGER PRIMARY KEY)"));
			co_await Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE raw_drop_child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES raw_drop_parent (id) ON DELETE CASCADE)"));
			co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO raw_drop_parent (id) VALUES (1), (2)"));
			co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO raw_drop_child (id, parent_id) VALUES (1, 1)"));

			umint nDropped = co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE raw_drop_parent"));
			DMibExpect(nDropped, ==, umint(0));

			umint nInserted = co_await Database.f_ExecuteRaw
				(
					NStr::CStr
					(
						" ; /* comment */ -- comment\n"
						" insert INTO people (email) VALUES ('raw-drop-after@example.com')"
					)
				)
			;
			DMibExpect(nInserted, ==, umint(1));

			umint nDeleted = co_await Database.f_ExecuteRaw
				(
					NStr::CStr("WITH Target_ AS (SELECT 'raw-drop-after@example.com' AS email) DELETE FROM people WHERE email IN (SELECT email FROM Target_)")
				)
			;
			DMibExpect(nDeleted, ==, umint(1));

			co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE raw_drop_child"));

			co_return {};
		};

		DMibTestSuite("SQLite reports a rowid collision as a duplicate key") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			co_await Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE rowid_collision (value TEXT)"));
			co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO rowid_collision (rowid, value) VALUES (1, 'first')"));

			auto CollisionResult = co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO rowid_collision (rowid, value) VALUES (1, 'second')")).f_Wrap();
			NDatabaseBackend::fg_TestExpectSqlError
				(
					CollisionResult
					, NStr::CStr("rowid collision")
					, ESqlErrorCategory::mc_DuplicateKey
					, ESqlErrorRetryClass::mc_Permanent
					, NStr::CStr("sqlite")
					, NStr::CStr::fs_ToStr(SQLITE_CONSTRAINT_ROWID)
				)
			;

			co_return {};
		};

		DMibTestSuite("SQLite raw mutation after a byte order mark reports its affected rows") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			umint nInserted = co_await Database.f_ExecuteRaw(NStr::CStr("\xEF\xBB\xBF" "INSERT INTO people (email) VALUES ('raw-bom@example.com')"));
			DMibExpect(nInserted, ==, umint(1));

			umint nDeleted = co_await Database.f_ExecuteRaw(NStr::CStr(" ; \xEF\xBB\xBF DELETE FROM people WHERE email = 'raw-bom@example.com'"));
			DMibExpect(nDeleted, ==, umint(1));

			co_return {};
		};

		DMibTestSuite("SQLite mapped conversion that throws fails the operation") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_CheckedSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto Repository = Database.f_Repository<NDatabaseBackend::gc_CheckedRepository>();

			DMibTestCategory("Save of a new row with an invalid member") -> TCFuture<void>
			{
				NDatabaseBackend::CCheckedRow Row;
				Row.m_Value.m_Value = -1;

				CStr Error = co_await NDatabaseBackend::fg_CallOnOtherActor
					(
						[Repository, Row = fg_Move(Row)]() mutable -> TCFuture<CStr>
						{
							auto Result = co_await Repository.f_Save(fg_Move(Row)).f_Wrap();
							co_return Result ? CStr() : Result.f_GetExceptionStr();
						}
					)
				;
				DMibExpect(Error, ==, CStr("Checked value is out of range"));

				co_return {};
			};

			NDatabaseBackend::CCheckedRow Row;
			Row.m_Value.m_Value = 5;
			auto InsertResult = co_await Repository.f_Save(fg_Move(Row));
			DMibAssert(InsertResult.m_Result, ==, ESqlSaveResult::mc_Inserted);

			DMibTestCategory("Save of an existing row with an invalid member") -> TCFuture<void>
			{
				NDatabaseBackend::CCheckedRow Invalid = InsertResult.m_Row;
				Invalid.m_Value.m_Value = -1;

				CStr Error = co_await NDatabaseBackend::fg_CallOnOtherActor
					(
						[Repository, Invalid = fg_Move(Invalid)]() mutable -> TCFuture<CStr>
						{
							auto Result = co_await Repository.f_Save(fg_Move(Invalid)).f_Wrap();
							co_return Result ? CStr() : Result.f_GetExceptionStr();
						}
					)
				;
				DMibExpect(Error, ==, CStr("Checked value is out of range"));

				co_return {};
			};

			DMibTestCategory("Insert returning an invalid generated key") -> TCFuture<void>
			{
				co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO checked_values (id, version, value) VALUES (2000000, 1, 1)"));

				CStr Error = co_await NDatabaseBackend::fg_CallOnOtherActor
					(
						[Database]() mutable -> TCFuture<CStr>
						{
							auto Result = co_await Database.f_InsertReturning<&NDatabaseBackend::CCheckedRow::m_ID, NDatabaseBackend::gc_InsertCheckedRow>
								(
									int64(1)
									, NDatabaseBackend::CCheckedValue{.m_Value = 1}
								)
								.f_Wrap()
							;
							co_return Result ? CStr() : Result.f_GetExceptionStr();
						}
					)
				;
				DMibExpect(Error, ==, CStr("Stored checked value is out of range"));

				co_return {};
			};

			DMibTestCategory("Typed calls with an invalid parameter fail their futures") -> TCFuture<void>
			{
				NContainer::TCVector<CStr> Errors = co_await NDatabaseBackend::fg_CallOnOtherActor
					(
						[Database]() mutable -> TCFuture<NContainer::TCVector<CStr>>
						{
							CSqlDatabaseClient LocalDatabase = fg_Move(Database);
							auto LocalRepository = LocalDatabase.f_Repository<NDatabaseBackend::gc_CheckedRepository>();
							NContainer::TCVector<CStr> Errors;
							NDatabaseBackend::CCheckedValue Invalid{.m_Value = -1};

							auto InsertResult = co_await LocalDatabase.f_Insert<NDatabaseBackend::gc_InsertCheckedRow>(int64(1), Invalid).f_Wrap();
							Errors.f_InsertLast(InsertResult ? CStr() : InsertResult.f_GetExceptionStr());

							auto GetResult = co_await LocalRepository.f_Get(Invalid).f_Wrap();
							Errors.f_InsertLast(GetResult ? CStr() : GetResult.f_GetExceptionStr());

							auto UpdateResult = co_await LocalDatabase.f_UpdateReturning<&NDatabaseBackend::CCheckedRow::m_Value, NDatabaseBackend::gc_UpdateCheckedVersionByID>
								(
									int64(2)
									, Invalid
								)
								.f_Wrap()
							;
							Errors.f_InsertLast(UpdateResult ? CStr() : UpdateResult.f_GetExceptionStr());

							co_return fg_Move(Errors);
						}
					)
				;
				DMibExpect(Errors, ==, (NContainer::TCVector<CStr>{"Checked value is out of range", "Checked value is out of range", "Checked value is out of range"}));

				co_return {};
			};

			co_return {};
		};

		DMibTestSuite("SQLite custom backend settings") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseSettings.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSQLiteDatabaseBackendSettings Settings;
			Settings.m_Path = DatabasePath;
			Settings.m_nReadConnections = 2;
			Settings.m_nSelectRowsPerBatch = 1;

			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendSQLite(&NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings));
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			NDatabaseBackend::CPersonRow Person;
			Person.m_Email = "settings-batch@example.com";
			co_await Database.f_Insert(NDatabaseBackend::gc_PersonTable, fg_TempCopy(Person));
			co_await Database.f_Insert(NDatabaseBackend::gc_PersonTable, fg_TempCopy(Person));

			auto Rows = Database.template f_Query<NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("settings-batch@example.com"));
			umint nBatches = 0;
			umint nRows = 0;
			for (auto iBatch = co_await fg_Move(Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
			{
				++nBatches;
				DMibTestPath("Batch {}"_f << nBatches);
				DMibExpect((*iBatch).f_GetLen(), ==, umint(1));

				for (auto const &pRow : *iBatch)
				{
					++nRows;
					DMibExpect(pRow->m_Data.m_Email, ==, NStr::CStr("settings-batch@example.com"));
				}
			}

			DMibExpect(nBatches, ==, umint(2));
			DMibExpect(nRows, ==, umint(2));

			co_return {};
		};

		DMibTestSuite("SQLite raw query transaction-control does not leak an open transaction") -> TCFuture<void>
		{
			// SQLite classifies BEGIN as read-only, so it can leave an open transaction on either pool's connection.
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRawQueryLeak.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSQLiteDatabaseBackendSettings Settings;
			Settings.m_Path = DatabasePath;
			Settings.m_nReadConnections = 1;

			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendSQLite(&NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings));
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto FirstBegin = co_await Database.f_QueryRaw(NStr::CStr("BEGIN")).f_Wrap();
			DMibExpect(bool(FirstBegin), ==, true);
			auto SecondBegin = co_await Database.f_QueryRaw(NStr::CStr("BEGIN")).f_Wrap();
			DMibExpect(bool(SecondBegin), ==, true);

			auto StreamResult = co_await Database.f_QueryRawStream(NStr::CStr("BEGIN")).f_Wrap();
			DMibExpect(bool(StreamResult), ==, true);
			if (StreamResult)
			{
				// Even an empty stream holds a checkout. Drain it to start releasing that checkout before the next BEGIN.
				for (auto iBatch = co_await fg_Move(StreamResult->m_Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
				{
				}
			}
			auto ThirdBegin = co_await Database.f_QueryRaw(NStr::CStr("BEGIN")).f_Wrap();
			DMibExpect(bool(ThirdBegin), ==, true);

			co_return {};
		};

		DMibTestSuite("SQLite raw queries use the write connection while the read pool is busy") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteBusyReadPool.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSQLiteDatabaseBackendSettings Settings;
			Settings.m_Path = DatabasePath;
			Settings.m_nReadConnections = 1;

			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendSQLite(&NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings));
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			for (umint iIteration = 0; iIteration < 3; ++iIteration)
				co_await Database.f_ExecuteRaw(CStr::CFormat("INSERT INTO people (email) VALUES ('busy-read-pool-{}@example.com')") << iIteration);

			CSqlRawOperation FirstOperation;
			FirstOperation.m_Sql = "SELECT email FROM people WHERE email LIKE 'busy-read-pool-%' ORDER BY email";
			FirstOperation.m_nRowsPerBatch = 1;
			auto FirstStream = co_await Database.f_QueryRawStream(fg_Move(FirstOperation));
			auto iFirstBatch = co_await fg_Move(FirstStream.m_Rows).f_GetSimpleIterator();

			CSqlRawOperation SecondOperation;
			SecondOperation.m_Sql = "SELECT email FROM people WHERE email LIKE 'busy-read-pool-%' ORDER BY email";
			auto SecondStream = co_await Database.f_QueryRawStream(fg_Move(SecondOperation));
			umint nSecondRows = 0;
			for (auto iBatch = co_await fg_Move(SecondStream.m_Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
				nSecondRows += (*iBatch).f_GetLen();
			DMibExpect(nSecondRows, ==, umint(3));

			auto Inserted = co_await Database.f_QueryRaw(CStr("INSERT INTO people (email) VALUES ('busy-read-pool-returning@example.com') RETURNING id"));
			DMibExpect(Inserted.m_Rows.f_GetLen(), ==, umint(1));

			for (; iFirstBatch; co_await ++iFirstBatch)
			{
			}

			co_return {};
		};

		DMibTestSuite("SQLite raw query takes the connection that frees first while both pools are busy") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteBusyBothPools.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSQLiteDatabaseBackendSettings Settings;
			Settings.m_Path = DatabasePath;
			Settings.m_nReadConnections = 1;

			CSqlDatabaseClient Database(fg_CreateDatabaseBackendSQLite(&NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings)));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			for (umint iIteration = 0; iIteration < 3; ++iIteration)
				co_await Database.f_ExecuteRaw(CStr::CFormat("INSERT INTO people (email) VALUES ('busy-both-pools-{}@example.com')") << iIteration);

			CSqlRawOperation StreamOperation;
			StreamOperation.m_Sql = "SELECT email FROM people WHERE email LIKE 'busy-both-pools-%' ORDER BY email";
			StreamOperation.m_nRowsPerBatch = 1;
			auto Stream = co_await Database.f_QueryRawStream(fg_Move(StreamOperation));
			auto iBatch = co_await fg_Move(Stream.m_Rows).f_GetSimpleIterator();

			// The transaction holds the writer during the query, so the query must use a reader.
			auto Transaction = co_await Database.f_BeginTransaction();
			auto Query = Database.f_QueryRaw(CStr("SELECT count(*) AS value FROM people WHERE email LIKE 'busy-both-pools-%'"));

			for (; iBatch; co_await ++iBatch)
			{
			}

			CSqlRawResult Count = co_await fg_Move(Query).f_Timeout(10.0, "Timed out waiting for the read connection the stream released");
			DMibAssert(Count.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(3));

			co_await Transaction.f_Commit();

			co_return {};
		};

		DMibTestSuite("SQLite a wait for either pool leaves both lists when one pool wakes it") -> TCFuture<void>
		{
			NPrivate::CSQLiteDatabasePool ReadPool;
			NPrivate::CSQLiteDatabasePool WritePool;

			auto First = NPrivate::fg_SqliteWaitForEitherPool(ReadPool, WritePool);
			auto Second = NPrivate::fg_SqliteWaitForEitherPool(ReadPool, WritePool);

			NPrivate::fg_SqliteWakePoolWaiter(WritePool, ReadPool);
			DMibExpect(ReadPool.m_Waiters.f_GetLen(), ==, umint(1));
			DMibExpect(WritePool.m_Waiters.f_GetLen(), ==, umint(1));
			co_await fg_Move(First).f_Timeout(10.0, "Timed out waiting for the first waiter");

			NPrivate::fg_SqliteWakePoolWaiter(ReadPool, WritePool);
			DMibExpect(ReadPool.m_Waiters.f_GetLen(), ==, umint(0));
			DMibExpect(WritePool.m_Waiters.f_GetLen(), ==, umint(0));
			co_await fg_Move(Second).f_Timeout(10.0, "Timed out waiting for the second waiter");

			co_return {};
		};

		DMibTestSuite("SQLite read issued while the database opens gets a read connection") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReadDuringOpen.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();
				co_await Database.f_Insert<NDatabaseBackend::gc_InsertPerson>(NStr::CStr("read-during-open@example.com"));
			}

			// Sent from the test's thread, the read can reach the backend after the open has finished. Sent from the backend's own actor, it arrives
			// before the open can resume there with its result.
			TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions);
			umint nCount = co_await
				(
					g_Dispatch(Backend) / [Backend]() -> TCFuture<umint>
					{
						CSqlDatabaseClient Database(fg_TempCopy(Backend));
						auto Open = Database.f_Open();
						auto Count = Database.f_Count<NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("read-during-open@example.com"));
						co_await fg_Move(Open);

						co_return co_await fg_Move(Count).f_Timeout(10.0, "Timed out waiting for a read connection after opening");
					}
				)
			;
			DMibExpect(nCount, ==, umint(1));

			co_return {};
		};

		DMibTestSuite("SQLite read issued while the database opens fails when opening fails") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReadDuringFailedOpen" / "Missing" / "Database.sqlite";

			struct CResults
			{
				TCAsyncResult<void> m_Open;
				TCAsyncResult<umint> m_Count;
			};

			// Sent from the test's thread, the read can reach the backend after the failed open has finished, and then fails with "not open" instead.
			// Sent from the backend's own actor, the read arrives before the open can resume there with its error.
			TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions);
			CResults Results = co_await
				(
					g_Dispatch(Backend) / [Backend]() -> TCFuture<CResults>
					{
						CSqlDatabaseClient Database(fg_TempCopy(Backend));
						auto Open = Database.f_Open();
						auto Count = Database.f_Count<NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("read-during-failed-open@example.com"));

						CResults Results;
						Results.m_Open = co_await fg_Move(Open).f_Wrap();
						Results.m_Count = co_await fg_Move(Count).f_Timeout(10.0, "Timed out waiting for a read queued during a failed open").f_Wrap();

						co_return fg_Move(Results);
					}
				)
			;

			DMibExpect(bool(Results.m_Open), ==, false);
			DMibAssert(bool(Results.m_Count), ==, false);
			DMibExpect(Results.m_Count.f_GetExceptionStr(), ==, Results.m_Open.f_GetExceptionStr());

			co_return {};
		};

		DMibTestSuite("SQLite operations issued while the database opens fail when opening fails") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteWriteDuringFailedOpen" / "Missing" / "Database.sqlite";

			struct CResults
			{
				TCAsyncResult<void> m_Open;
				TCAsyncResult<umint> m_Execute;
				TCAsyncResult<CSqlRawResult> m_Query;
			};

			// Sent from the test's thread, the operations can reach the backend after the open has failed. Sent from the backend's own actor, they arrive
			// before the open can resume there with its error.
			TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions);
			CResults Results = co_await
				(
					g_Dispatch(Backend) / [Backend]() -> TCFuture<CResults>
					{
						CSqlDatabaseClient Database(fg_TempCopy(Backend));
						auto Open = Database.f_Open();
						auto Execute = Database.f_ExecuteRaw(CStr("CREATE TABLE never_created (id INTEGER)"));
						auto Query = Database.f_QueryRaw(CStr("SELECT 1 AS value"));

						CResults Results;
						Results.m_Open = co_await fg_Move(Open).f_Wrap();
						Results.m_Execute = co_await fg_Move(Execute).f_Timeout(10.0, "Timed out waiting for a write queued during a failed open").f_Wrap();
						Results.m_Query = co_await fg_Move(Query).f_Timeout(10.0, "Timed out waiting for a raw query queued during a failed open").f_Wrap();

						co_return fg_Move(Results);
					}
				)
			;

			DMibExpect(bool(Results.m_Open), ==, false);

			DMibAssert(bool(Results.m_Execute), ==, false);
			DMibExpect(Results.m_Execute.f_GetExceptionStr().f_Find("SQLite database is not open") >= aint(0), ==, true);

			DMibAssert(bool(Results.m_Query), ==, false);
			DMibExpect(Results.m_Query.f_GetExceptionStr().f_Find("SQLite database is not open") >= aint(0), ==, true);

			// A read sent after the failed open has finished finds no open in progress.
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			auto CountResult = co_await Database.f_Count<NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("after-failed-open@example.com"))
				.f_Timeout(10.0, "Timed out waiting for a read after a failed open")
				.f_Wrap()
			;
			DMibAssert(bool(CountResult), ==, false);
			DMibExpect(CountResult.f_GetExceptionStr().f_Find("SQLite database is not open") >= aint(0), ==, true);

			co_return {};
		};

		DMibTestSuite("SQLite raw SQL page limit does not carry over to the next user") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			CSqlRawResult Before = co_await Database.f_QueryRaw(CStr("PRAGMA max_page_count"));
			DMibAssert(Before.m_Rows.f_GetLen(), ==, umint(1));

			// SQLite raises a page limit below the database size to the current page count.
			CSqlRawResult Limited = co_await Database.f_QueryRaw(CStr("PRAGMA max_page_count=1"));
			DMibAssert(Limited.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Limited.m_Rows[0].m_Values[0].f_GetAsType<int64>(), <, Before.m_Rows[0].m_Values[0].f_GetAsType<int64>());

			CSqlRawResult After = co_await Database.f_QueryRaw(CStr("PRAGMA max_page_count"));
			DMibAssert(After.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(After.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, Before.m_Rows[0].m_Values[0].f_GetAsType<int64>());

			co_return {};
		};

		DMibTestSuite("SQLite raw SQL schema trust settings do not carry over to the next user") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			CSqlRawResult TrustedBefore = co_await Database.f_QueryRaw(CStr("PRAGMA trusted_schema"));
			DMibAssert(TrustedBefore.m_Rows.f_GetLen(), ==, umint(1));
			bool bTrustedBefore = TrustedBefore.m_Rows[0].m_Values[0].f_GetAsType<int64>() != 0;

			co_await Database.f_ExecuteRaw(CStr("PRAGMA writable_schema=ON"));
			co_await Database.f_ExecuteRaw(CStr(bTrustedBefore ? "PRAGMA trusted_schema=OFF" : "PRAGMA trusted_schema=ON"));

			CSqlRawResult WritableAfter = co_await Database.f_QueryRaw(CStr("PRAGMA writable_schema"));
			DMibAssert(WritableAfter.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(WritableAfter.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

			CSqlRawResult TrustedAfter = co_await Database.f_QueryRaw(CStr("PRAGMA trusted_schema"));
			DMibAssert(TrustedAfter.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(TrustedAfter.m_Rows[0].m_Values[0].f_GetAsType<int64>() != 0, ==, bTrustedBefore);

			co_return {};
		};

		DMibTestSuite("SQLite raw SQL performance and storage settings do not carry over to the next user") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			static constexpr ch8 const *c_Pragmas[] = {"automatic_index", "cache_size", "cell_size_check", "secure_delete"};
			static constexpr ch8 const *c_ChangeSql[] = {"PRAGMA automatic_index=OFF", "PRAGMA cache_size=123", "PRAGMA cell_size_check=ON", "PRAGMA secure_delete=FAST"};
			for (umint iPragma = 0; iPragma < 4; ++iPragma)
			{
				DMibTestPath(CStr(c_Pragmas[iPragma]));

				CStr QuerySql = "PRAGMA {}"_f << c_Pragmas[iPragma];
				CSqlRawResult Before = co_await Database.f_QueryRaw(fg_TempCopy(QuerySql));
				DMibAssert(Before.m_Rows.f_GetLen(), ==, umint(1));

				// The post-commit query uses the same connection and would see any pragma changes that cleanup missed.
				auto Transaction = co_await Database.f_BeginTransaction();
				co_await Transaction.f_ExecuteRaw(CStr(c_ChangeSql[iPragma]));
				CSqlRawResult Changed = co_await Transaction.f_QueryRaw(fg_TempCopy(QuerySql));
				co_await Transaction.f_Commit();
				DMibAssert(Changed.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Changed.m_Rows[0].m_Values[0].f_GetAsType<int64>(), !=, Before.m_Rows[0].m_Values[0].f_GetAsType<int64>());

				CSqlRawResult After = co_await Database.f_QueryRaw(fg_TempCopy(QuerySql));
				DMibAssert(After.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(After.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, Before.m_Rows[0].m_Values[0].f_GetAsType<int64>());
			}

			co_return {};
		};

		DMibTestSuite("SQLite raw SQL cleanup keeps LIKE usable in the schema") -> TCFuture<void>
		{
			{
				DMibTestPath("partial index using LIKE");

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				// The cleanup after raw SQL reloads the schema, which fails for this index if LIKE is no longer the deterministic built-in.
				co_await Database.f_ExecuteRaw(CStr("CREATE TABLE like_names (name TEXT)"));
				co_await Database.f_ExecuteRaw(CStr("CREATE INDEX like_names_x ON like_names (name) WHERE name LIKE 'x%'"));
				co_await Database.f_ExecuteRaw(CStr("INSERT INTO like_names VALUES ('xa'), ('Xb'), ('y')"));

				CSqlRawResult Matched = co_await Database.f_QueryRaw(CStr("SELECT count(*) FROM like_names WHERE name LIKE 'x%'"));
				DMibAssert(Matched.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Matched.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));
			}
			{
				DMibTestPath("PRAGMA case_sensitive_like is refused");

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				co_await Database.f_ExecuteRaw(CStr("CREATE TABLE like_names (name TEXT)"));
				co_await Database.f_ExecuteRaw(CStr("CREATE INDEX like_names_x ON like_names (name) WHERE name LIKE 'x%'"));

				// Turning case sensitivity off also replaces the built-in LIKE.
				for (ch8 const *pSql : {"PRAGMA case_sensitive_like=ON", "PRAGMA case_sensitive_like=OFF", "PRAGMA main.CASE_SENSITIVE_LIKE = 1"})
				{
					DMibTestPath(CStr(pSql));

					auto PragmaResult = co_await Database.f_ExecuteRaw(CStr(pSql)).f_Wrap();
					DMibExpect(bool(PragmaResult), ==, false);
				}

				co_await Database.f_ExecuteRaw(CStr("INSERT INTO like_names VALUES ('xa'), ('Xb'), ('y')"));

				CSqlRawResult Matched = co_await Database.f_QueryRaw(CStr("SELECT count(*) FROM like_names WHERE name LIKE 'x%'"));
				DMibAssert(Matched.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Matched.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));
			}

			co_return {};
		};

		DMibTestSuite("SQLite single-connection raw query transaction-control does not leak") -> TCFuture<void>
		{
			// With no read pool, f_QueryRaw runs on the writer. A BEGIN left open there would prevent the next transaction from starting.
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions);
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto RawBegin = co_await Database.f_QueryRaw(NStr::CStr("BEGIN")).f_Wrap();
			DMibExpect(bool(RawBegin), ==, true);

			// Preparing the pragma changes the setting before binding rejects the extra parameter.
			NContainer::TCVector<CSqlValue> ExtraParameters;
			ExtraParameters.f_InsertLast(int64(1));
			auto FailedPragma = co_await Database.f_ExecuteRaw(NStr::CStr("PRAGMA foreign_keys=OFF"), fg_Move(ExtraParameters)).f_Wrap();
			DMibExpect(bool(FailedPragma), ==, false);
			CSqlRawResult ForeignKeys = co_await Database.f_QueryRaw(NStr::CStr("PRAGMA foreign_keys"));
			DMibExpect(ForeignKeys.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_await Database.f_ExecuteRaw(NStr::CStr("PRAGMA full_column_names=ON"));
			co_await Database.f_ExecuteRaw(NStr::CStr("PRAGMA short_column_names=OFF"));
			CSqlRawResult ColumnNames = co_await Database.f_QueryRaw(NStr::CStr("SELECT email FROM people"));
			DMibAssert(ColumnNames.m_Columns.f_GetLen(), ==, umint(1));
			DMibExpect(ColumnNames.m_Columns[0].m_Name, ==, CStr("email"));

			// If cleanup leaves this temporary table in place, it shadows main.people for the typed insert.
			co_await Database.f_ExecuteRaw(NStr::CStr("CREATE TEMP TABLE people (id INTEGER PRIMARY KEY, email TEXT)"));
			co_await Database.f_Insert<NDatabaseBackend::gc_InsertPerson>(NStr::CStr("temp-shadow@example.com"));

			// SQLite refuses to drop temp.sqlite_sequence. A temporary trigger can act on main, and query_only prevents dropping temporary objects.
			co_await Database.f_WithTransaction
				(
					[](CSqlTransaction _Transaction) -> NConcurrency::TCFuture<void>
					{
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("CREATE TEMP TABLE scratch (id INTEGER PRIMARY KEY AUTOINCREMENT)"));
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("INSERT INTO scratch DEFAULT VALUES"));
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("CREATE TEMP TRIGGER ignore_people BEFORE INSERT ON main.people BEGIN SELECT RAISE(IGNORE); END"));
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("CREATE TEMP TABLE temp_parent (id INTEGER PRIMARY KEY)"));
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("CREATE TEMP TABLE temp_child (parent INTEGER REFERENCES temp_parent(id))"));
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("INSERT INTO temp_parent VALUES (1)"));
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("INSERT INTO temp_child VALUES (1)"));
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("PRAGMA query_only=ON"));

						co_return {};
					}
				)
			;
			co_await Database.f_Insert<NDatabaseBackend::gc_InsertPerson>(NStr::CStr("temp-shadow@example.com"));
			CSqlRawResult MainCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) FROM main.people WHERE email = 'temp-shadow@example.com'"));
			DMibExpect(MainCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));

			auto TransactionResult = co_await Database.f_WithTransaction
				(
					[](CSqlTransaction _Transaction) -> NConcurrency::TCFuture<void>
					{
						co_return {};
					}
				)
				.f_Wrap()
			;
			DMibExpect(bool(TransactionResult), ==, true);

			co_await Database.f_ExecuteRaw(NStr::CStr("PRAGMA journal_mode=OFF"));
			auto RolledBack = co_await Database.f_WithTransaction
				(
					[](CSqlTransaction _Transaction) -> NConcurrency::TCFuture<void>
					{
						co_await _Transaction.f_Insert<NDatabaseBackend::gc_InsertPerson>(NStr::CStr("journal-off@example.com"));
						co_return DMibErrorInstance("Roll back");
					}
				)
				.f_Wrap()
			;
			DMibExpect(bool(RolledBack), ==, false);
			CSqlRawResult JournalOffCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) FROM main.people WHERE email = 'journal-off@example.com'"));
			DMibExpect(JournalOffCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

			co_await Database.f_Open();
			CSqlRawResult ReopenedCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) FROM main.people WHERE email = 'temp-shadow@example.com'"));
			DMibExpect(ReopenedCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));

			co_return {};
		};

		DMibTestSuite("SQLite type capabilities") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions);
			CSqlDatabaseBackendCapabilities Capabilities = co_await Backend(&ICSqlDatabaseBackendActor::f_Capabilities);

			DMibExpect(Capabilities.m_bUUID, ==, false);
			DMibExpect(Capabilities.m_bDate, ==, false);
			DMibExpect(Capabilities.m_bTimeOfDay, ==, false);
			DMibExpect(Capabilities.m_bTimestamp, ==, false);
			DMibExpect(Capabilities.m_bTimestampTz, ==, false);
			DMibExpect(Capabilities.m_bInterval, ==, false);
			DMibExpect(Capabilities.m_bJSON, ==, false);
			DMibExpect(Capabilities.m_bJSONB, ==, false);
			DMibExpect(Capabilities.m_bArrays, ==, false);
			DMibExpect(Capabilities.m_bUnrecognizedBackend, ==, false);
			DMibExpect(Capabilities.m_bForeignKeyEnforcement, ==, true);
			DMibExpect(Capabilities.m_bNumberedPlaceholders, ==, false);

			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_Integer32), ==, true);
			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_Text), ==, true);
			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_UUID), ==, false);
			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_Json), ==, false);
			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_Array_Integer32), ==, false);

			co_return {};
		};

		DMibTestSuite("SQLite schema migration applies additive changes") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseMigration.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseMigration(fg_CreateSqliteBackendFactory(DatabasePath));

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();

			CSqlRawResult Result = co_await Database.f_QueryRaw("SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND tbl_name = 'user_roles' AND name = 'user_roles_role'");
			DMibExpect(Result.m_Rows.f_GetLen(), ==, umint(1));
			if (Result.m_Rows.f_GetLen() == 1 && Result.m_Rows[0].m_Values.f_GetLen() == 1)
				DMibExpect(Result.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestSuite("SQLite schema migration applies renames") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseRenameMigration.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseRenameMigration(fg_CreateSqliteBackendFactory(DatabasePath));

			DMibTestCategory("Renamed table frees its key names for a table declared before it") -> TCFuture<void>
			{
				CStr ReusedKeyNamesPath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseReusedKeyNames.sqlite";
				fg_DeleteSqliteDatabaseFiles(ReusedKeyNamesPath);

				co_await NDatabaseBackend::fg_TestSqlDatabaseReusedKeyNamesMigration(fg_CreateSqliteBackendFactory(ReusedKeyNamesPath));

				co_return {};
			};

			DMibTestCategory("Rebuilt table takes key names that a retained table renames away") -> TCFuture<void>
			{
				CStr MovedKeyNamesPath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseMovedKeyNames.sqlite";
				fg_DeleteSqliteDatabaseFiles(MovedKeyNamesPath);

				co_await NDatabaseBackend::fg_TestSqlDatabaseMovedKeyNamesMigration(fg_CreateSqliteBackendFactory(MovedKeyNamesPath));

				co_return {};
			};

			DMibTestCategory("Column drop keeps an index on a function named like the column") -> TCFuture<void>
			{
				CStr FunctionIndexPath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseDropFunctionIndex.sqlite";
				fg_DeleteSqliteDatabaseFiles(FunctionIndexPath);

				co_await NDatabaseBackend::fg_TestSqlDatabaseDropColumnKeepsFunctionIndex(fg_CreateSqliteBackendFactory(FunctionIndexPath));

				co_return {};
			};

			DMibTestCategory("Column drop keeps indexes whose cast type a comment separates from AS") -> TCFuture<void>
			{
				CStr CastIndexPath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseDropCastIndex.sqlite";
				fg_DeleteSqliteDatabaseFiles(CastIndexPath);
				{
					CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(CastIndexPath)(&gc_DropCastIndexV1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
					co_await Version1Database.f_ExecuteRaw(CStr("CREATE UNIQUE INDEX drop_cast_index_email ON drop_cast_index (CAST(email AS /* normalize keys */ TEXT))"));
					co_await Version1Database.f_ExecuteRaw(CStr("CREATE INDEX drop_cast_index_lookup ON drop_cast_index (CAST(id AS /* lookup */ TEXT))"));
					co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO drop_cast_index (id, email) VALUES (1, 'a@example.com')"));
				}

				CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(CastIndexPath)(&gc_DropCastIndexSchemaVersions));
				co_await Version2Database.f_Open();
				co_await Version2Database.f_ApplySchema();

				auto Indexes = co_await Version2Database.f_QueryRaw
					(
						CStr("SELECT count(*) AS value FROM sqlite_master WHERE type = 'index' AND name IN ('drop_cast_index_email', 'drop_cast_index_lookup')")
					)
				;
				DMibExpect(Indexes.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));

				auto DuplicateResult = co_await Version2Database.f_ExecuteRaw(CStr("INSERT INTO drop_cast_index (id, email) VALUES (2, 'a@example.com')")).f_Wrap();
				DMibExpect(bool(DuplicateResult), ==, false);

				co_return {};
			};

			DMibTestCategory("Column drop refuses an index whose expression may use the column") -> TCFuture<void>
			{
				CStr ExpressionIndexPath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseDropExpressionIndex.sqlite";
				fg_DeleteSqliteDatabaseFiles(ExpressionIndexPath);
				{
					CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(ExpressionIndexPath)(&gc_DropCastIndexV1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
					co_await Version1Database.f_ExecuteRaw(CStr("CREATE INDEX drop_cast_index_text ON drop_cast_index (lower(text))"));
				}

				CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(ExpressionIndexPath)(&gc_DropCastIndexSchemaVersions));
				co_await Version2Database.f_Open();
				auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, false);
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("SQLite index 'drop_cast_index_text' may use column 'drop_cast_index.text'") >= aint(0), ==, true);

				auto Indexes = co_await Version2Database.f_QueryRaw(CStr("SELECT count(*) AS value FROM sqlite_master WHERE type = 'index' AND name = 'drop_cast_index_text'"));
				DMibExpect(Indexes.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

				co_return {};
			};

			DMibTestCategory("Rebuild refuses a declared index that raw SQL created again as unique") -> TCFuture<void>
			{
				CStr DeclaredIndexPath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseRebuildChangedDeclaredIndex.sqlite";
				fg_DeleteSqliteDatabaseFiles(DeclaredIndexPath);
				{
					CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DeclaredIndexPath)(&NDatabaseBackend::gc_FkVersion1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
					co_await Version1Database.f_ExecuteRaw(CStr("DROP INDEX fk_child_parent_id"));
					co_await Version1Database.f_ExecuteRaw(CStr("CREATE UNIQUE INDEX fk_child_parent_id ON fk_child (parent_id)"));
				}

				CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DeclaredIndexPath)(&gc_FkChildRebuildSchemaVersions));
				co_await Version2Database.f_Open();
				auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, false);
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("has index 'fk_child_parent_id'") >= aint(0), ==, true);

				auto Indexes = co_await Version2Database.f_QueryRaw
					(
						CStr("SELECT count(*) AS value FROM sqlite_master WHERE type = 'index' AND name = 'fk_child_parent_id' AND sql LIKE 'CREATE UNIQUE INDEX%'")
					)
				;
				DMibExpect(Indexes.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

				co_return {};
			};

			DMibTestCategory("Type change refuses to change what a unique index enforces") -> TCFuture<void>
			{
				CStr AffinityIndexPath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseAffinityIndex.sqlite";
				fg_DeleteSqliteDatabaseFiles(AffinityIndexPath);
				{
					CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(AffinityIndexPath)(&gc_AffinityIndexV1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
					co_await Version1Database.f_ExecuteRaw(CStr("CREATE UNIQUE INDEX affinity_index_email ON affinity_index (email) WHERE rank < 10"));
					co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO affinity_index (id, email, rank) VALUES (1, 'a@example.com', 2)"));
				}

				CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(AffinityIndexPath)(&gc_AffinityIndexSchemaVersions));
				co_await Version2Database.f_Open();
				auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, false);
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("whose collation or affinity the schema changes") >= aint(0), ==, true);

				auto DuplicateResult = co_await Version2Database.f_ExecuteRaw(CStr("INSERT INTO affinity_index (id, email, rank) VALUES (2, 'a@example.com', '2')")).f_Wrap();
				DMibExpect(bool(DuplicateResult), ==, false);

				co_return {};
			};

			DMibTestCategory("Type change refuses to change what a unique index on a column named with a single-quoted string enforces") -> TCFuture<void>
			{
				CStr AffinityIndexPath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseAffinityQuotedIndex.sqlite";
				fg_DeleteSqliteDatabaseFiles(AffinityIndexPath);
				{
					CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(AffinityIndexPath)(&gc_AffinityIndexV1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
					co_await Version1Database.f_ExecuteRaw(CStr("CREATE UNIQUE INDEX affinity_index_rank ON affinity_index ('rank')"));
					co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO affinity_index (id, email, rank) VALUES (1, 'a@example.com', 2)"));
				}

				CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(AffinityIndexPath)(&gc_AffinityIndexSchemaVersions));
				co_await Version2Database.f_Open();
				auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
				DMibAssert(bool(ApplyResult), ==, false);
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("SQLite unique index 'affinity_index_rank' uses column 'affinity_index.rank'") >= aint(0), ==, true);

				auto DuplicateResult = co_await Version2Database.f_ExecuteRaw(CStr("INSERT INTO affinity_index (id, email, rank) VALUES (2, 'b@example.com', '2')")).f_Wrap();
				DMibExpect(bool(DuplicateResult), ==, false);

				co_return {};
			};

			DMibTestCategory("Collation change refuses to change what a unique index on a generated column enforces") -> TCFuture<void>
			{
				struct CCase
				{
					ch8 const *m_pName;
					ICSqlSchemaVersions const *m_pVersion1;
					ICSqlSchemaVersions const *m_pSchemaVersions;
					ch8 const *m_pInsertSql;
					ch8 const *m_pDuplicateSql;
				};

				static constexpr CCase c_Cases[] =
					{
						{
							"Column with an ordinary name"
							, &gc_GeneratedIndexV1SchemaVersions
							, &gc_GeneratedIndexSchemaVersions
							, "INSERT INTO generated_index (id, name) VALUES (1, 'FEATURED')"
							, "INSERT INTO generated_index (id, name) VALUES (2, 'featured')"
						}
						,
						{
							"Column named like a keyword"
							, &gc_GeneratedIndexKeywordV1SchemaVersions
							, &gc_GeneratedIndexKeywordSchemaVersions
							, "INSERT INTO generated_index (id, \"offset\") VALUES (1, 'FEATURED')"
							, "INSERT INTO generated_index (id, \"offset\") VALUES (2, 'featured')"
						}
					}
				;

				for (umint iCase = 0; iCase < fg_ArraySize(c_Cases); ++iCase)
				{
					auto const &Case = c_Cases[iCase];
					DMibTestPath(CStr(Case.m_pName));

					CStr GeneratedIndexPath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteDatabaseGeneratedIndex{}.sqlite"_f << iCase);
					fg_DeleteSqliteDatabaseFiles(GeneratedIndexPath);
					{
						CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(GeneratedIndexPath)(Case.m_pVersion1));
						co_await Version1Database.f_Open();
						co_await Version1Database.f_ApplySchema();
						co_await Version1Database.f_ExecuteRaw(CStr("CREATE UNIQUE INDEX generated_index_featured ON generated_index (featured) WHERE featured = 1"));
						co_await Version1Database.f_ExecuteRaw(CStr(Case.m_pInsertSql));
					}

					CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(GeneratedIndexPath)(Case.m_pSchemaVersions));
					co_await Version2Database.f_Open();
					auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
					DMibExpect(bool(ApplyResult), ==, false);
					if (!ApplyResult)
						DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("generated from such a column") >= aint(0), ==, true);

					auto DuplicateResult = co_await Version2Database.f_ExecuteRaw(CStr(Case.m_pDuplicateSql)).f_Wrap();
					DMibExpect(bool(DuplicateResult), ==, false);
				}

				co_return {};
			};

			DMibTestCategory("Added column refuses to change a generated key that an undeclared table references") -> TCFuture<void>
			{
				CStr GeneratedRebindPath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseGeneratedRebind.sqlite";
				fg_DeleteSqliteDatabaseFiles(GeneratedRebindPath);
				{
					CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(GeneratedRebindPath)(&gc_GeneratedRebindV1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
					co_await Version1Database.f_ExecuteRaw(CStr("CREATE TABLE generated_rebind_child (parent_key INTEGER REFERENCES generated_rebind (code_key))"));
					co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO generated_rebind (id, code) VALUES (1, 10), (2, 11)"));
					co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO generated_rebind_child (parent_key) VALUES (11)"));
				}

				CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(GeneratedRebindPath)(&gc_GeneratedRebindSchemaVersions));
				co_await Version2Database.f_Open();
				auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
				DMibAssert(bool(ApplyResult), ==, false);
				DMibExpect
					(
						ApplyResult.f_GetExceptionStr().f_Find("SQLite table 'generated_rebind_child', which the schema does not declare, references column 'generated_rebind.code_key'")
						>= aint(0)
						, ==
						, true
					)
				;

				auto Parent = co_await Version2Database.f_QueryRaw
					(
						CStr("SELECT Parent_.id AS value FROM generated_rebind_child AS Child_ JOIN generated_rebind AS Parent_ ON Parent_.code_key = Child_.parent_key")
					)
				;
				DMibAssert(Parent.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Parent.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

				co_return {};
			};

			DMibTestCategory("Primary key change refuses to retarget a reference that names no columns") -> TCFuture<void>
			{
				CStr ImplicitReferencePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseImplicitReference.sqlite";
				fg_DeleteSqliteDatabaseFiles(ImplicitReferencePath);
				{
					CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(ImplicitReferencePath)(&gc_ImplicitReferenceV1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
					co_await Version1Database.f_ExecuteRaw(CStr("CREATE TABLE implicit_reference_child (parent_id INTEGER REFERENCES implicit_reference_parent)"));
					co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO implicit_reference_parent (id, code) VALUES (1, 2), (2, 1)"));
					co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO implicit_reference_child (parent_id) VALUES (1)"));
				}

				CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(ImplicitReferencePath)(&gc_ImplicitReferenceSchemaVersions));
				co_await Version2Database.f_Open();
				auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, false);
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("without naming its columns") >= aint(0), ==, true);

				auto PrimaryKey = co_await Version2Database.f_QueryRaw(CStr("SELECT name AS value FROM pragma_table_info('implicit_reference_parent') WHERE pk > 0"));
				DMibAssert(PrimaryKey.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(PrimaryKey.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("id"));

				co_return {};
			};

			co_return {};
		};

		DMibTestSuite("SQLite rejects unknown schema version") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseUnknownVersion.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseUnknownVersionValidation(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite rejects schema checksum mismatch") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseChecksumMismatch.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseChecksumValidation(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite rejects required column without default") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseRequiredColumn.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseRequiredColumnValidation(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite schema migration accepts backend-specific default") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseBackendDefault.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_BackendDefaultVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
				co_await Version1Database.f_ExecuteRaw("INSERT INTO backend_default_test DEFAULT VALUES");
			}

			CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_BackendDefaultSchemaVersions));
			co_await Version2Database.f_Open();
			co_await Version2Database.f_ApplySchema();

			CSqlRawResult Result = co_await Version2Database.f_QueryRaw("SELECT backend_value FROM backend_default_test WHERE id = 1");
			DMibExpect(Result.m_Rows.f_GetLen(), ==, umint(1));
			if (Result.m_Rows.f_GetLen() == 1 && Result.m_Rows[0].m_Values.f_GetLen() == 1)
				DMibExpect(Result.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("sqlite-default"));

			co_return {};
		};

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

		DMibTestSuite("SQLite migration adds a column with an expression default") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteAddExpressionDefault.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseAddColumnWithExpressionDefault(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite migration drops a column alongside an added column") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDropColumnWithAddedColumn.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseDropColumnWithAddedColumn(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite migration drops a column that the schema declares again") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDropColumnRedeclared.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseDropColumnRedeclared(fg_CreateSqliteBackendFactory(DatabasePath));

			DMibTestCategory("An undeclared index on the dropped column goes with it") -> TCFuture<void>
			{
				CStr IndexPath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDropColumnRedeclaredIndex.sqlite";
				fg_DeleteSqliteDatabaseFiles(IndexPath);
				{
					CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(IndexPath)(&NDatabaseBackend::gc_DropRedeclareV1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
					co_await Version1Database.f_ExecuteRaw(CStr("CREATE UNIQUE INDEX drop_redeclare_priority ON drop_redeclare_test (priority)"));
					co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO drop_redeclare_test (id, name, priority) VALUES (1, 'name-one', 'high'), (2, 'name-two', 'low')"));
				}

				CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(IndexPath)(&NDatabaseBackend::gc_DropRedeclareV2SchemaVersions));
				co_await Version2Database.f_Open();
				co_await Version2Database.f_ApplySchema();

				auto Indexes = co_await Version2Database.f_QueryRaw(CStr("SELECT count(*) AS value FROM sqlite_master WHERE type = 'index' AND name = 'drop_redeclare_priority'"));
				DMibExpect(Indexes.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

				auto Priorities = co_await Version2Database.f_QueryRaw(CStr("SELECT count(*) AS value FROM drop_redeclare_test WHERE priority = 0"));
				DMibExpect(Priorities.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));

				co_return {};
			};

			DMibTestCategory("An undeclared unique index whose WHERE clause names the dropped column with a keyword is refused") -> TCFuture<void>
			{
				CStr IndexPath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDropColumnRedeclaredKeywordIndex.sqlite";
				fg_DeleteSqliteDatabaseFiles(IndexPath);
				{
					CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(IndexPath)(&gc_DropRedeclareKeywordV1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
					co_await Version1Database.f_ExecuteRaw(CStr("CREATE UNIQUE INDEX drop_redeclare_keyword_name ON drop_redeclare_keyword (name) WHERE offset > 0"));
					co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO drop_redeclare_keyword (id, name, \"offset\") VALUES (1, 'name-one', 1)"));
				}

				CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(IndexPath)(&gc_DropRedeclareKeywordSchemaVersions));
				co_await Version2Database.f_Open();
				auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, false);
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("unique index 'drop_redeclare_keyword_name' may use column"), >=, aint(0));

				auto DuplicateResult = co_await Version2Database.f_ExecuteRaw(CStr("INSERT INTO drop_redeclare_keyword (id, name, \"offset\") VALUES (2, 'name-one', 1)")).f_Wrap();
				DMibExpect(bool(DuplicateResult), ==, false);

				co_return {};
			};

			DMibTestCategory("An undeclared nonunique index whose WHERE clause names the dropped column with a keyword is refused") -> TCFuture<void>
			{
				CStr IndexPath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDropColumnRedeclaredKeywordNonuniqueIndex.sqlite";
				fg_DeleteSqliteDatabaseFiles(IndexPath);
				{
					CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(IndexPath)(&gc_DropRedeclareKeywordV1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
					co_await Version1Database.f_ExecuteRaw(CStr("CREATE INDEX drop_redeclare_keyword_name ON drop_redeclare_keyword (name) WHERE offset > 0"));
					co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO drop_redeclare_keyword (id, name, \"offset\") VALUES (1, 'name-one', 1)"));
				}

				CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(IndexPath)(&gc_DropRedeclareKeywordSchemaVersions));
				co_await Version2Database.f_Open();
				auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, false);
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("index 'drop_redeclare_keyword_name' may use column 'drop_redeclare_keyword.offset'"), >=, aint(0));

				auto Offsets = co_await Version2Database.f_QueryRaw(CStr("SELECT \"offset\" AS value FROM drop_redeclare_keyword WHERE id = 1"));
				DMibExpect(Offsets.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

				co_return {};
			};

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

		DMibTestSuite("SQLite migration drops a key that the schema declares again") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDropKeyRedeclared.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseDropKeyRedeclared(fg_CreateSqliteBackendFactory(DatabasePath));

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

		DMibTestSuite("SQLite rejects a CHECK removed without a rebuild") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRemovedCheck.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);
			auto fCreateBackend = fg_CreateSqliteBackendFactory(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&NDatabaseBackend::gc_RemovedCheckV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&NDatabaseBackend::gc_RemovedCheckSchemaVersions));
			co_await Version2Database.f_Open();

			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("no longer declared") >= aint(0), ==, true);

			co_return {};
		};

		DMibTestSuite("SQLite rejects a required column removed without a migration") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteOmittedRequiredColumn.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);
			auto fCreateBackend = fg_CreateSqliteBackendFactory(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&NDatabaseBackend::gc_OmittedRequiredColumnV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&NDatabaseBackend::gc_OmittedRequiredColumnSchemaVersions));
			co_await Version2Database.f_Open();

			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("no longer declared") >= aint(0), ==, true);

			co_return {};
		};

		DMibTestSuite("SQLite rejects a required primary key removed without a migration") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteOmittedPrimaryKey.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);
			auto fCreateBackend = fg_CreateSqliteBackendFactory(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&NDatabaseBackend::gc_OmittedPrimaryKeyV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&NDatabaseBackend::gc_OmittedPrimaryKeySchemaVersions));
			co_await Version2Database.f_Open();

			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("no longer declared") >= aint(0), ==, true);

			co_return {};
		};

		DMibTestSuite("SQLite renames a column used by a CHECK") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRenamedCheck.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseRenameColumnWithCheck(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite renames a column named by an unquoted keyword in a CHECK and a generated column") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRenameKeyword.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);
			auto fCreateBackend = fg_CreateSqliteBackendFactory(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&gc_RenameKeywordV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();

				co_await Version1Database.f_ExecuteRaw(CStr("INSERT INTO rename_keyword (id, offset) VALUES (1, 3)"));
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&gc_RenameKeywordSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr(), ==, CStr());
			DMibAssert(bool(ApplyResult), ==, true);

			CSqlRawResult Doubled = co_await Version2Database.f_QueryRaw(CStr("SELECT doubled FROM rename_keyword WHERE id = 1"));
			DMibAssert(Doubled.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Doubled.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(6));

			auto NegativeResult = co_await Version2Database.f_ExecuteRaw(CStr("INSERT INTO rename_keyword (id, position) VALUES (2, -1)")).f_Wrap();
			DMibExpect(bool(NegativeResult), ==, false);

			co_return {};
		};

		DMibTestSuite("SQLite adopts an existing untracked table") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteAdoptUntrackedTable.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseAdoptUntrackedExistingTable(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite upsert into a table named excluded") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteUpsertExcludedName.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseUpsertIntoTableNamedExcluded(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption rejects undeclared constraints") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteAdoptUndeclaredConstraints.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseAdoptRejectsUndeclaredConstraints(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption keeps foreign key behavior") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteAdoptForeignKeyBehavior.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseAdoptKeepsForeignKeyBehavior(fg_CreateSqliteBackendFactory(DatabasePath), false);

			co_return {};
		};

		DMibTestSuite("SQLite schema rejects a view named like a declared table") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteViewNamedLikeTable.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseRejectsViewNamedLikeTable(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption rejects a unique key with a coarser collation") -> TCFuture<void>
		{
			// Replacing the live key with BINARY collation would admit values that differ only in case.
			static constexpr ch8 const *c_CreateSqls[] =
				{
					"CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, value TEXT NOT NULL COLLATE NOCASE UNIQUE)"
					, "CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, value TEXT NOT NULL, UNIQUE (value COLLATE NOCASE))"
					, "CREATE TABLE adopt_existing (id INTEGER NOT NULL, value TEXT NOT NULL COLLATE NOCASE PRIMARY KEY)"
				}
			;

			for (umint iCreateSql = 0; iCreateSql < fg_ArraySize(c_CreateSqls); ++iCreateSql)
			{
				ch8 const *pCreateSql = c_CreateSqls[iCreateSql];
				DMibTestPath(CStr(pCreateSql));

				// Windows cannot delete the database while a client from an earlier iteration still has it open.
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteAdoptUniqueCollation{}.sqlite"_f << iCreateSql);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);
				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptSchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ExecuteRaw(CStr(pCreateSql));
					co_await Database.f_ExecuteRaw(CStr("INSERT INTO adopt_existing (id, value) VALUES (1, 'Name')"));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, false);
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("COLLATE NOCASE") >= aint(0), ==, true);

				auto DuplicateResult = co_await Database.f_ExecuteRaw(CStr("INSERT INTO adopt_existing (id, value) VALUES (2, 'name')")).f_Wrap();
				DMibExpect(bool(DuplicateResult), ==, false);
			}

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption rejects a column collation the schema does not declare") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pCreateSql;
				bool m_bAdopted;
			};

			// Replacing the live NOCASE collation with BINARY would change which rows a lookup of the column finds.
			static constexpr CCase c_Cases[] =
				{
					{"CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, value TEXT NOT NULL COLLATE NOCASE)", false}
					, {"CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, \"Value\" TEXT CONSTRAINT named NOT NULL COLLATE \"nocase\")", false}
					, {"CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, value TEXT NOT NULL COLLATE binary)", true}
				}
			;

			for (umint iCase = 0; iCase < fg_ArraySize(c_Cases); ++iCase)
			{
				auto const &Case = c_Cases[iCase];
				DMibTestPath(CStr(Case.m_pCreateSql));

				// Windows cannot delete the database while a client from an earlier iteration still has it open.
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteAdoptColumnCollation{}.sqlite"_f << iCase);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);
				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptSchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ExecuteRaw(CStr(Case.m_pCreateSql));
					co_await Database.f_ExecuteRaw(CStr("INSERT INTO adopt_existing (id, value) VALUES (1, 'Name')"));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, Case.m_bAdopted);
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("COLLATE NOCASE") >= aint(0), ==, true);
			}

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption keeps the case of a string default") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pCreateSql;
				bool m_bAdopted;
			};

			// The schema declares the default "pending".
			static constexpr CCase c_Cases[] =
				{
					{"CREATE TABLE adopt_string_default (id INTEGER PRIMARY KEY, status TEXT NOT NULL DEFAULT \"pending\")", true}
					, {"CREATE TABLE adopt_string_default (id INTEGER PRIMARY KEY, status TEXT NOT NULL DEFAULT 'pending')", true}
					, {"CREATE TABLE adopt_string_default (id INTEGER PRIMARY KEY, status TEXT NOT NULL DEFAULT pending)", true}
					, {"CREATE TABLE adopt_string_default (id INTEGER PRIMARY KEY, status TEXT NOT NULL DEFAULT \"Pending\")", false}
					, {"CREATE TABLE adopt_string_default (id INTEGER PRIMARY KEY, status TEXT NOT NULL DEFAULT 'Pending')", false}
					, {"CREATE TABLE adopt_string_default (id INTEGER PRIMARY KEY, status TEXT NOT NULL DEFAULT Pending)", false}
					, {"CREATE TABLE adopt_string_default (id INTEGER PRIMARY KEY, status TEXT NOT NULL DEFAULT [Pending])", false}
				}
			;

			for (umint iCase = 0; iCase < fg_ArraySize(c_Cases); ++iCase)
			{
				auto const &Case = c_Cases[iCase];
				DMibTestPath(CStr(Case.m_pCreateSql));

				// Windows cannot delete the database while a client from an earlier iteration still has it open.
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteAdoptStringDefault{}.sqlite"_f << iCase);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);
				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_AdoptStringDefaultSchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ExecuteRaw(CStr(Case.m_pCreateSql));
					co_await Database.f_ExecuteRaw(CStr("INSERT INTO adopt_string_default (id) VALUES (1)"));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_AdoptStringDefaultSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, Case.m_bAdopted);
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("fills column 'status' with a default") >= aint(0), ==, true);
			}

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption rejects a collation change that an expression uses") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pName;
				ICSqlSchemaVersions const *m_pSchemaVersions;
				ch8 const *m_pCreateSql;
				ch8 const *m_pIndexSql;
				ch8 const *m_pInsertSql;
				ch8 const *m_pCheckSql;
				ch8 const *m_pExpectedValue;
				ch8 const *m_pRejectedInsertSql;
				ch8 const *m_pExpectedError;
				bool m_bAdopted;
			};

			// A NOCASE comparison would make the generated value 1, the CHECK would accept 'DRAFT', and the partial index would stop covering 'OFF'.
			static constexpr CCase c_Cases[] =
				{
					{
						"Generated column"
						, &gc_AdoptCollationGeneratedSchemaVersions
						, "CREATE TABLE adopt_collation (id INTEGER PRIMARY KEY, name TEXT NOT NULL, featured INTEGER GENERATED ALWAYS AS (name = 'featured') STORED)"
						, nullptr
						, "INSERT INTO adopt_collation (id, name) VALUES (1, 'Featured')"
						, "SELECT CAST(featured AS TEXT) AS value FROM adopt_collation"
						, "0"
						, nullptr
						, "would change that expression's results"
						, false
					}
					,
					{
						"Generated column with the declared collation"
						, &gc_AdoptCollationGeneratedSchemaVersions
						, "CREATE TABLE adopt_collation (id INTEGER PRIMARY KEY, name TEXT NOT NULL COLLATE NOCASE, featured INTEGER GENERATED ALWAYS AS (name = 'featured') STORED)"
						, nullptr
						, "INSERT INTO adopt_collation (id, name) VALUES (1, 'Featured')"
						, "SELECT CAST(featured AS TEXT) AS value FROM adopt_collation"
						, "1"
						, nullptr
						, nullptr
						, true
					}
					,
					{
						"Generated column that uses a column named like a keyword"
						, &gc_AdoptCollationKeywordGeneratedSchemaVersions
						, "CREATE TABLE adopt_collation (id INTEGER PRIMARY KEY, offset TEXT NOT NULL, featured INTEGER GENERATED ALWAYS AS (offset = 'featured') STORED)"
						, nullptr
						, "INSERT INTO adopt_collation (id, offset) VALUES (1, 'Featured')"
						, "SELECT CAST(featured AS TEXT) AS value FROM adopt_collation"
						, "0"
						, nullptr
						, "would change that expression's results"
						, false
					}
					,
					{
						"CHECK"
						, &gc_AdoptCollationCheckSchemaVersions
						, "CREATE TABLE adopt_collation (id INTEGER PRIMARY KEY, value TEXT NOT NULL CHECK (value IN ('draft', 'done')))"
						, nullptr
						, "INSERT INTO adopt_collation (id, value) VALUES (1, 'draft')"
						, "SELECT CAST(count(*) AS TEXT) AS value FROM adopt_collation"
						, "1"
						, "INSERT INTO adopt_collation (id, value) VALUES (2, 'DRAFT')"
						, "would change that expression's results"
						, false
					}
					,
					{
						"Partial unique index"
						, &gc_AdoptCollationIndexSchemaVersions
						, "CREATE TABLE adopt_collation (id INTEGER PRIMARY KEY, value TEXT NOT NULL)"
						, "CREATE UNIQUE INDEX adopt_collation_value ON adopt_collation (value) WHERE value <> 'off'"
						, "INSERT INTO adopt_collation (id, value) VALUES (1, 'OFF')"
						, "SELECT CAST(count(*) AS TEXT) AS value FROM adopt_collation"
						, "1"
						, "INSERT INTO adopt_collation (id, value) VALUES (2, 'OFF')"
						, "whose collation or affinity the schema changes"
						, false
					}
					,
					{
						"Collation of a column whose definition names it with a single-quoted string"
						, &gc_AdoptCollationIndexSchemaVersions
						, "CREATE TABLE adopt_collation (id INTEGER PRIMARY KEY, 'value' TEXT NOT NULL COLLATE RTRIM)"
						, nullptr
						, "INSERT INTO adopt_collation (id, value) VALUES (1, 'OFF')"
						, "SELECT CAST(count(*) AS TEXT) AS value FROM adopt_collation WHERE value = 'OFF  '"
						, "1"
						, nullptr
						, "COLLATE RTRIM on column 'value'"
						, false
					}
					,
					{
						"Generated column whose definition names it with a single-quoted string"
						, &gc_AdoptCollationGeneratedSchemaVersions
						, "CREATE TABLE adopt_collation (id INTEGER PRIMARY KEY, name TEXT NOT NULL COLLATE NOCASE, 'featured' INTEGER GENERATED ALWAYS AS (name = 'other') STORED)"
						, nullptr
						, "INSERT INTO adopt_collation (id, name) VALUES (1, 'Other')"
						, "SELECT CAST(featured AS TEXT) AS value FROM adopt_collation"
						, "1"
						, nullptr
						, "generates column 'featured' as"
						, false
					}
				}
			;

			for (umint iCase = 0; iCase < fg_ArraySize(c_Cases); ++iCase)
			{
				auto const &Case = c_Cases[iCase];
				DMibTestPath(CStr(Case.m_pName));

				// Windows cannot delete the database while a client from an earlier iteration still has it open.
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteAdoptCollationExpression{}.sqlite"_f << iCase);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);
				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(Case.m_pSchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ExecuteRaw(CStr(Case.m_pCreateSql));
					if (Case.m_pIndexSql)
						co_await Database.f_ExecuteRaw(CStr(Case.m_pIndexSql));
					co_await Database.f_ExecuteRaw(CStr(Case.m_pInsertSql));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(Case.m_pSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, Case.m_bAdopted);
				if (!ApplyResult && !Case.m_bAdopted)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find(Case.m_pExpectedError) >= aint(0), ==, true);

				auto Value = co_await Database.f_QueryRaw(CStr(Case.m_pCheckSql));
				DMibAssert(Value.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Value.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr(Case.m_pExpectedValue));

				if (Case.m_pRejectedInsertSql)
				{
					auto RejectedResult = co_await Database.f_ExecuteRaw(CStr(Case.m_pRejectedInsertSql)).f_Wrap();
					DMibExpect(bool(RejectedResult), ==, false);
				}
			}

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption rejects an added column that takes over a name of a live expression") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pName;
				ICSqlSchemaVersions const *m_pSchemaVersions;
				ch8 const *m_rSetupSql[3];
				ch8 const *m_pCheckSql;
				ch8 const *m_pExpectedValue;
				ch8 const *m_pExpectedError;
			};

			// The added column true has the default 0, so TRUE would read 0 instead of 1 after the rebuild.
			static constexpr CCase c_Cases[] =
				{
					{
						"Generated column"
						, &gc_AdoptCaptureGeneratedSchemaVersions
						, {"CREATE TABLE adopt_capture (id INTEGER PRIMARY KEY, flag INTEGER GENERATED ALWAYS AS (TRUE) STORED)", "INSERT INTO adopt_capture (id) VALUES (1)", nullptr}
						, "SELECT CAST(flag AS TEXT) AS value FROM adopt_capture"
						, "1"
						, "reads 'true' in (TRUE) as something other than a column"
					}
					,
					{
						"Partial index"
						, &gc_AdoptCaptureSchemaVersions
						,
						{
							"CREATE TABLE adopt_capture (id INTEGER PRIMARY KEY)"
							, "CREATE INDEX adopt_capture_all ON adopt_capture (id) WHERE TRUE"
							, "INSERT INTO adopt_capture (id) VALUES (1)"
						}
						, "SELECT CAST(count(*) AS TEXT) AS value FROM sqlite_master WHERE name = 'adopt_capture_all'"
						, "1"
						, "SQLite index 'adopt_capture_all' reads 'true' as something other than a column"
					}
				}
			;

			for (umint iCase = 0; iCase < fg_ArraySize(c_Cases); ++iCase)
			{
				auto const &Case = c_Cases[iCase];
				DMibTestPath(CStr(Case.m_pName));

				// Windows cannot delete the database while a client from an earlier iteration still has it open.
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteAdoptCapture{}.sqlite"_f << iCase);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);
				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(Case.m_pSchemaVersions));
					co_await Database.f_Open();
					for (ch8 const *pSql : Case.m_rSetupSql)
					{
						if (pSql)
							co_await Database.f_ExecuteRaw(CStr(pSql));
					}
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(Case.m_pSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpectFalse(bool(ApplyResult));
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find(Case.m_pExpectedError) >= aint(0), ==, true);

				auto Value = co_await Database.f_QueryRaw(CStr(Case.m_pCheckSql));
				DMibAssert(Value.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Value.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr(Case.m_pExpectedValue));
			}

			co_return {};
		};

		DMibTestSuite("SQLite rebuild keeps untracked triggers, views and foreign keys only when they keep their meaning") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pName;
				ICSqlSchemaVersions const *m_pVersion1; // Applied before the setup, or null to adopt the tables that the setup creates.
				ICSqlSchemaVersions const *m_pSchemaVersions;
				ch8 const *m_rSetupSql[3];
				ch8 const *m_pAfterSql;                 // Runs after a successful application.
				ch8 const *m_pCheckSql;
				ch8 const *m_pExpectedValue;
				ch8 const *m_pExpectedError;            // Null when the application succeeds.
			};

			static constexpr CCase c_Cases[] =
				{
					{
						"View that selects distinct values of a column that custom SQL gives another collation"
						, &gc_RawChangeV1SchemaVersions
						, &gc_RawChangeCustomCollationSchemaVersions
						,
						{
							"INSERT INTO raw_change (id, note) VALUES (1, 'a'), (2, 'A')"
							, "CREATE VIEW raw_change_distinct AS SELECT DISTINCT note FROM raw_change"
						}
						, nullptr
						, "SELECT CAST(count(*) AS TEXT) AS value FROM raw_change_distinct"
						, "2"
						, "is used by view 'raw_change_distinct'"
					}
					,
					{
						"Trigger that fills another table by column name while the column list stays"
						, &gc_RawChangeV1SchemaVersions
						, &gc_RawChangeSameSchemaVersions
						,
						{
							"CREATE TABLE raw_change_audit (id INTEGER)"
							, "CREATE TRIGGER raw_change_insert AFTER INSERT ON raw_change BEGIN INSERT INTO raw_change_audit (id) VALUES (NEW.id); END"
						}
						, "INSERT INTO raw_change (id) VALUES (1)"
						, "SELECT CAST(count(*) AS TEXT) AS value FROM raw_change_audit"
						, "1"
						, nullptr
					}
					,
					{
						"View that selects all columns while the column list stays"
						, &gc_RawChangeV1SchemaVersions
						, &gc_RawChangeSameSchemaVersions
						, {"CREATE VIEW raw_change_all AS SELECT * FROM raw_change", nullptr}
						, nullptr
						, "SELECT CAST(count(*) AS TEXT) AS value FROM pragma_table_info('raw_change_all')"
						, "2"
						, nullptr
					}
					,
					{
						"Trigger that fills another table by column name while the column list changes"
						, &NDatabaseBackend::gc_RebuildVersion1SchemaVersions
						, &NDatabaseBackend::gc_RebuildSchemaVersions
						,
						{
							"CREATE TABLE rebuild_audit (token TEXT)"
							, "CREATE TRIGGER rebuild_audit_insert AFTER INSERT ON rebuild_test BEGIN INSERT INTO rebuild_audit (token) VALUES (NEW.token); END"
						}
						, nullptr
						, "SELECT CAST(count(*) AS TEXT) AS value FROM sqlite_master WHERE name = 'rebuild_audit_insert'"
						, "1"
						, "is used by trigger 'rebuild_audit_insert'"
					}
					,
					{
						"Trigger that copies the table by position"
						, &NDatabaseBackend::gc_RebuildVersion1SchemaVersions
						, &NDatabaseBackend::gc_RebuildSchemaVersions
						,
						{
							"CREATE TABLE rebuild_audit (a, b, c)"
							, "CREATE TRIGGER rebuild_audit_insert AFTER INSERT ON rebuild_test BEGIN INSERT INTO rebuild_audit SELECT * FROM rebuild_test WHERE id = NEW.id; END"
						}
						, nullptr
						, "SELECT CAST(count(*) AS TEXT) AS value FROM sqlite_master WHERE name = 'rebuild_audit_insert'"
						, "1"
						, "is used by trigger 'rebuild_audit_insert'"
					}
					,
					{
						"Trigger of another table that inserts without a column list"
						, &NDatabaseBackend::gc_RebuildVersion1SchemaVersions
						, &NDatabaseBackend::gc_RebuildSchemaVersions
						,
						{
							"CREATE TABLE rebuild_feed (token TEXT)"
							, "CREATE TRIGGER rebuild_feed_insert AFTER INSERT ON rebuild_feed BEGIN INSERT INTO rebuild_test VALUES (NULL, NEW.token, 'fed'); END"
						}
						, nullptr
						, "SELECT CAST(count(*) AS TEXT) AS value FROM sqlite_master WHERE name = 'rebuild_feed_insert'"
						, "1"
						, "is used by trigger 'rebuild_feed_insert'"
					}
					,
					{
						"View that selects all columns while the column list changes"
						, &NDatabaseBackend::gc_RebuildVersion1SchemaVersions
						, &NDatabaseBackend::gc_RebuildSchemaVersions
						, {"CREATE VIEW rebuild_plain_view AS SELECT * FROM rebuild_test", nullptr}
						, nullptr
						, "SELECT CAST(count(*) AS TEXT) AS value FROM pragma_table_info('rebuild_plain_view')"
						, "3"
						, "is used by view 'rebuild_plain_view'"
					}
					,
					{
						"View whose natural join gains a column"
						, &gc_RawChangeNarrowSchemaVersions
						, &gc_RawChangeAddSchemaVersions
						,
						{
							"CREATE TABLE raw_change_labels (id INTEGER, note TEXT)"
							, "CREATE VIEW raw_change_natural AS SELECT raw_change.id FROM raw_change NATURAL JOIN raw_change_labels"
						}
						, nullptr
						, "SELECT CAST(count(*) AS TEXT) AS value FROM sqlite_master WHERE name = 'raw_change_natural'"
						, "1"
						, "is used by view 'raw_change_natural'"
					}
					,
					{
						"View that orders by column position while the columns move"
						, &gc_RawChangeV1SchemaVersions
						, &gc_RawChangeReorderSchemaVersions
						, {"CREATE VIEW raw_change_first AS SELECT * FROM raw_change ORDER BY 1 LIMIT 1", nullptr}
						, nullptr
						, "SELECT name AS value FROM pragma_table_info('raw_change') WHERE cid = 0"
						, "id"
						, "is used by view 'raw_change_first'"
					}
					,
					{
						"View that names the columns of a common table expression while the columns move"
						, &gc_RawChangeV1SchemaVersions
						, &gc_RawChangeReorderSchemaVersions
						, {"CREATE VIEW raw_change_feed AS WITH feed(a, b) AS (SELECT * FROM raw_change) SELECT b FROM feed", nullptr}
						, nullptr
						, "SELECT name AS value FROM pragma_table_info('raw_change') WHERE cid = 0"
						, "id"
						, "is used by view 'raw_change_feed'"
					}
					,
					{
						"Trigger of a column that the migration replaces with one of the same name"
						, &gc_RawChangeV1SchemaVersions
						, &gc_RawChangeReplaceSchemaVersions
						,
						{
							"CREATE TABLE raw_change_audit (id INTEGER)"
							, "CREATE TRIGGER raw_change_note AFTER UPDATE OF note ON raw_change BEGIN INSERT INTO raw_change_audit (id) VALUES (NEW.id); END"
						}
						, nullptr
						, "SELECT CAST(count(*) AS TEXT) AS value FROM sqlite_master WHERE name = 'raw_change_note'"
						, "1"
						, "is used by trigger 'raw_change_note'"
					}
					,
					{
						"Trigger that compares a column whose collation changes"
						, nullptr
						, &gc_AdoptCollationIndexSchemaVersions
						,
						{
							"CREATE TABLE adopt_collation (id INTEGER PRIMARY KEY, value TEXT NOT NULL)"
							, "CREATE TRIGGER adopt_collation_guard BEFORE INSERT ON adopt_collation WHEN NEW.value = 'off' BEGIN SELECT RAISE(ABORT, 'off'); END"
						}
						, nullptr
						, "SELECT CAST(count(*) AS TEXT) AS value FROM sqlite_master WHERE name = 'adopt_collation_guard'"
						, "1"
						, "is used by trigger 'adopt_collation_guard'"
					}
					,
					{
						"Trigger that leaves a column whose collation changes alone"
						, nullptr
						, &gc_AdoptCollationIndexSchemaVersions
						,
						{
							"CREATE TABLE adopt_collation (id INTEGER PRIMARY KEY, value TEXT NOT NULL)"
							, "CREATE TRIGGER adopt_collation_guard BEFORE INSERT ON adopt_collation WHEN NEW.id < 0 BEGIN SELECT RAISE(ABORT, 'negative'); END"
						}
						, nullptr
						, "SELECT CAST(count(*) AS TEXT) AS value FROM sqlite_master WHERE name = 'adopt_collation_guard'"
						, "1"
						, "is used by trigger 'adopt_collation_guard'"
					}
					,
					{
						"View that names an index that the rebuild leaves out with INDEXED BY"
						, &NDatabaseBackend::gc_RemovedIndexV1SchemaVersions
						, &NDatabaseBackend::gc_RemovedIndexV2SchemaVersions
						, {"CREATE VIEW removed_index_view AS SELECT code FROM removed_index_rebuild INDEXED BY idx_removed_index_rebuild_code WHERE code > ''"}
						, nullptr
						, "SELECT CAST(count(*) AS TEXT) AS value FROM removed_index_view"
						, "0"
						, "view 'removed_index_view' uses index 'idx_removed_index_rebuild_code' with INDEXED BY"
					}
					,
					{
						"Trigger that names an index that the migration drops with INDEXED BY"
						, &NDatabaseBackend::gc_RemovedIndexV1SchemaVersions
						, &NDatabaseBackend::gc_RemovedIndexV2SchemaVersions
						,
						{
							"CREATE TABLE removed_index_audit (code TEXT)"
							, "CREATE TRIGGER removed_index_lookup AFTER INSERT ON removed_index_audit BEGIN "
							"SELECT count(*) FROM removed_index_sync INDEXED BY idx_removed_index_sync_code WHERE code = NEW.code; END"
							, "INSERT INTO removed_index_audit (code) VALUES ('a')"
						}
						, nullptr
						, "SELECT CAST(count(*) AS TEXT) AS value FROM removed_index_audit"
						, "1"
						, "trigger 'removed_index_lookup' uses index 'idx_removed_index_sync_code' with INDEXED BY"
					}
					,
					{
						"View that names an index with INDEXED BY on the table that the migration moves the index from"
						, &NDatabaseBackend::gc_RemovedIndexV1SchemaVersions
						, &NDatabaseBackend::gc_RemovedIndexV2SchemaVersions
						, {"CREATE VIEW moved_index_view AS SELECT note FROM removed_index_sync INDEXED BY idx_removed_index_moved WHERE note > ''"}
						, nullptr
						, "SELECT CAST(count(*) AS TEXT) AS value FROM sqlite_master WHERE name = 'idx_removed_index_moved' AND tbl_name = 'removed_index_sync'"
						, "1"
						, "view 'moved_index_view' uses index 'idx_removed_index_moved' with INDEXED BY on table 'removed_index_sync'"
					}
					,
					{
						"Views that name kept indexes with INDEXED BY after aliases and on a WITHOUT ROWID primary key"
						, &NDatabaseBackend::gc_RemovedIndexV1SchemaVersions
						, &NDatabaseBackend::gc_RemovedIndexV2SchemaVersions
						,
						{
							"CREATE TABLE raw_inventory (code TEXT PRIMARY KEY, amount INTEGER) WITHOUT ROWID"
							, "CREATE VIEW raw_inventory_view AS SELECT code FROM raw_inventory INDEXED BY sqlite_autoindex_raw_inventory_1"
							, "CREATE VIEW removed_index_alias_view AS SELECT r.name FROM main.removed_index_rebuild AS r INDEXED BY idx_removed_index_rebuild_name "
							"JOIN removed_index_sync s INDEXED BY idx_removed_index_sync_name ON s.name = r.name"
						}
						, nullptr
						, "SELECT CAST((SELECT count(*) FROM raw_inventory_view) + (SELECT count(*) FROM removed_index_alias_view) AS TEXT) AS value"
						, "0"
						, nullptr
					}
					,
					{
						"Adoption that replaces an inline UNIQUE constraint with a declared index that a view names with INDEXED BY"
						, nullptr
						, &NDatabaseBackend::gc_UntrackedUniqueV2SchemaVersions<ESqlIndexFlag::mc_Unique>
						,
						{
							"CREATE TABLE untracked_unique (id INTEGER PRIMARY KEY AUTOINCREMENT, code TEXT NOT NULL UNIQUE)"
							, "CREATE VIEW untracked_unique_view AS SELECT code FROM untracked_unique INDEXED BY sqlite_autoindex_untracked_unique_1"
						}
						, nullptr
						, "SELECT CAST(count(*) AS TEXT) AS value FROM untracked_unique_view"
						, "0"
						, "view 'untracked_unique_view' uses index 'sqlite_autoindex_untracked_unique_1' with INDEXED BY"
					}
					,
					{
						"Kept trigger that a later backfill fires and that names a declared index with INDEXED BY"
						, &NDatabaseBackend::gc_RemovedIndexV1SchemaVersions
						, &NDatabaseBackend::gc_RemovedIndexBackfillV2SchemaVersions
						,
						{
							"INSERT INTO removed_index_rebuild (code, name, label, note) VALUES ('a', 'a', 'a', 'a')"
							, "CREATE TRIGGER removed_index_backfill_lookup AFTER UPDATE OF note ON removed_index_rebuild BEGIN "
							"SELECT count(*) FROM removed_index_rebuild INDEXED BY idx_removed_index_rebuild_name WHERE name = NEW.name; END"
						}
						, nullptr
						, "SELECT note AS value FROM removed_index_rebuild"
						, "a"
						, "no such index: idx_removed_index_rebuild_name"
					}
					,
					{
						"Column that raw SQL added with the declared definition"
						, &gc_RawChangeNarrowSchemaVersions
						, &gc_RawChangeAddSchemaVersions
						, {"ALTER TABLE raw_change ADD COLUMN note TEXT", "INSERT INTO raw_change (id, note) VALUES (1, 'kept')"}
						, nullptr
						, "SELECT note AS value FROM raw_change"
						, "kept"
						, nullptr
					}
					,
					{
						"Column that raw SQL added with a NOT NULL that the schema does not declare"
						, &gc_RawChangeNarrowSchemaVersions
						, &gc_RawChangeAddSchemaVersions
						, {"ALTER TABLE raw_change ADD COLUMN note TEXT NOT NULL DEFAULT 'pending'", nullptr}
						, nullptr
						, "SELECT CAST(\"notnull\" AS TEXT) AS value FROM pragma_table_info('raw_change') WHERE name = 'note'"
						, "1"
						, "has 'note TEXT NOT NULL DEFAULT 'pending'', which its declaration in the previous schema version does not create"
					}
					,
					{
						"Table that raw SQL created again as declared"
						, &gc_RawChangeV1SchemaVersions
						, &gc_RawChangeSameSchemaVersions
						, {"DROP TABLE raw_change", "CREATE TABLE raw_change (id INTEGER PRIMARY KEY, note TEXT)"}
						, nullptr
						, "SELECT CAST(count(*) AS TEXT) AS value FROM schema_migrations"
						, "2"
						, nullptr
					}
					,
					{
						"Table that raw SQL created again with a CHECK"
						, &gc_RawChangeV1SchemaVersions
						, &gc_RawChangeSameSchemaVersions
						, {"DROP TABLE raw_change", "CREATE TABLE raw_change (id INTEGER PRIMARY KEY, note TEXT CHECK (note <> ''))"}
						, nullptr
						, "SELECT sql AS value FROM sqlite_master WHERE name = 'raw_change'"
						, "CREATE TABLE raw_change (id INTEGER PRIMARY KEY, note TEXT CHECK (note <> ''))"
						, "has 'note TEXT CHECK (note <> '')', which its declaration in the previous schema version does not create"
					}
					,
					{
						"Table that raw SQL created again with the declared string default in other quotes"
						, &gc_AdoptStringDefaultSchemaVersions
						, &gc_RebuildStringDefaultSchemaVersions
						, {"DROP TABLE adopt_string_default", "CREATE TABLE adopt_string_default (id INTEGER PRIMARY KEY, status TEXT NOT NULL DEFAULT 'pending')"}
						, "INSERT INTO adopt_string_default (id) VALUES (1)"
						, "SELECT status AS value FROM adopt_string_default"
						, "pending"
						, nullptr
					}
					,
					{
						"Table that raw SQL created again with a quoted string default in another case"
						, &gc_AdoptStringDefaultSchemaVersions
						, &gc_RebuildStringDefaultSchemaVersions
						, {"DROP TABLE adopt_string_default", "CREATE TABLE adopt_string_default (id INTEGER PRIMARY KEY, status TEXT NOT NULL DEFAULT \"Pending\")"}
						, nullptr
						, "SELECT dflt_value AS value FROM pragma_table_info('adopt_string_default') WHERE name = 'status'"
						, "\"Pending\""
						, "has 'status TEXT NOT NULL DEFAULT \"Pending\"', which its declaration in the previous schema version does not create"
					}
					,
					{
						"Table that raw SQL created again with a lone name default in another case"
						, &gc_AdoptStringDefaultSchemaVersions
						, &gc_RebuildStringDefaultSchemaVersions
						, {"DROP TABLE adopt_string_default", "CREATE TABLE adopt_string_default (id INTEGER PRIMARY KEY, status TEXT NOT NULL DEFAULT Pending)"}
						, nullptr
						, "SELECT dflt_value AS value FROM pragma_table_info('adopt_string_default') WHERE name = 'status'"
						, "Pending"
						, "has 'status TEXT NOT NULL DEFAULT Pending', which its declaration in the previous schema version does not create"
					}
					,
					{
						"Table that raw SQL created again without a declared column"
						, &gc_RawChangeV1SchemaVersions
						, &gc_RawChangeSameSchemaVersions
						, {"DROP TABLE raw_change", "CREATE TABLE raw_change (id INTEGER PRIMARY KEY)"}
						, nullptr
						, "SELECT CAST(count(*) AS TEXT) AS value FROM pragma_table_info('raw_change')"
						, "1"
						, "lacks '\"note\" TEXT', which its declaration in the previous schema version creates"
					}
					,
					{
						"Foreign key of an undeclared table to a column whose collation changes"
						, nullptr
						, &gc_AdoptCollationUniqueSchemaVersions
						,
						{
							"CREATE TABLE adopt_collation_unique (id INTEGER PRIMARY KEY, value TEXT NOT NULL UNIQUE)"
							, "CREATE TABLE adopt_collation_child (value TEXT REFERENCES adopt_collation_unique (value))"
						}
						, nullptr
						, "SELECT sql AS value FROM sqlite_master WHERE name = 'adopt_collation_unique'"
						, "CREATE TABLE adopt_collation_unique (id INTEGER PRIMARY KEY, value TEXT NOT NULL UNIQUE)"
						, "references column 'adopt_collation_unique.value'"
					}
					,
					{
						"Foreign key of an undeclared table to an unchanged column"
						, nullptr
						, &gc_AdoptCollationUniqueSchemaVersions
						,
						{
							"CREATE TABLE adopt_collation_unique (id INTEGER PRIMARY KEY, value TEXT NOT NULL UNIQUE)"
							, "CREATE TABLE adopt_collation_child (parent_id INTEGER REFERENCES adopt_collation_unique (id))"
						}
						, nullptr
						, "SELECT CAST(count(*) AS TEXT) AS value FROM pragma_foreign_key_list('adopt_collation_child')"
						, "1"
						, nullptr
					}
					,
					{
						"Foreign key of an undeclared table to a generated column whose input the migration drops and declares again"
						, &gc_DropRedeclareGeneratedV1SchemaVersions
						, &gc_DropRedeclareGeneratedSchemaVersions
						,
						{
							"INSERT INTO drop_redeclare_generated (id, seed) VALUES (1, 1), (2, -1)"
							, "CREATE TABLE drop_redeclare_generated_child (code INTEGER REFERENCES drop_redeclare_generated (code))"
							, "INSERT INTO drop_redeclare_generated_child (code) VALUES (2)"
						}
						, nullptr
						, "SELECT CAST(p.id AS TEXT) AS value FROM drop_redeclare_generated_child AS c JOIN drop_redeclare_generated AS p ON p.code = c.code"
						, "1"
						, "references column 'drop_redeclare_generated.code'"
					}
					,
					{
						"Adoption of a VIRTUAL generated column that the schema declares STORED"
						, nullptr
						, &NDatabaseBackend::gc_GenColV1SchemaVersions
						, {"CREATE TABLE gen_col_test (id INTEGER PRIMARY KEY, value TEXT NOT NULL, value_lower TEXT GENERATED ALWAYS AS (lower(value)) VIRTUAL)"}
						, nullptr
						, "SELECT CAST(hidden AS TEXT) AS value FROM pragma_table_xinfo('gen_col_test') WHERE name = 'value_lower'"
						, "2"
						, "computes generated column 'value_lower' when it is read (VIRTUAL)"
					}
					,
					{
						"Migration that rebuilds a table the previous version doesn't declare"
						, &gc_RebuildAdoptV1SchemaVersions
						, &gc_RebuildAdoptSchemaVersions
						, {"CREATE TABLE integer_keys (id INTEGER PRIMARY KEY, value TEXT NOT NULL CHECK (value <> ''))", nullptr}
						, nullptr
						, "SELECT sql AS value FROM sqlite_master WHERE name = 'integer_keys'"
						, "CREATE TABLE integer_keys (id INTEGER PRIMARY KEY, value TEXT NOT NULL CHECK (value <> ''))"
						, "that the schema does not declare"
					}
				}
			;

			for (umint iCase = 0; iCase < fg_ArraySize(c_Cases); ++iCase)
			{
				auto const &Case = c_Cases[iCase];
				DMibTestPath(CStr(Case.m_pName));

				// Windows cannot delete the database while a client from an earlier iteration still has it open.
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteRebuildUntrackedObjects{}.sqlite"_f << iCase);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);
				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(Case.m_pVersion1 ? Case.m_pVersion1 : Case.m_pSchemaVersions));
					co_await Database.f_Open();
					if (Case.m_pVersion1)
						co_await Database.f_ApplySchema();

					for (ch8 const *pSql : Case.m_rSetupSql)
					{
						if (pSql)
							co_await Database.f_ExecuteRaw(CStr(pSql));
					}
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(Case.m_pSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, Case.m_pExpectedError == nullptr);
				if (!ApplyResult && Case.m_pExpectedError)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find(Case.m_pExpectedError) >= aint(0), ==, true);

				if (ApplyResult && Case.m_pAfterSql)
					co_await Database.f_ExecuteRaw(CStr(Case.m_pAfterSql));

				auto Value = co_await Database.f_QueryRaw(CStr(Case.m_pCheckSql));
				DMibExpect(Value.m_Rows.f_GetLen(), ==, umint(1));
				if (Value.m_Rows.f_GetLen() == 1)
					DMibExpect(Value.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr(Case.m_pExpectedValue));
			}

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption rejects text in a column declared as BLOB") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pCreateSql;
				ch8 const *m_pInsertSql;
				bool m_bAdopted;
			};

			// Text copied into a BLOB column stays text, which a bound blob of the same bytes neither finds nor collides with.
			static constexpr CCase c_Cases[] =
				{
					{"CREATE TABLE adopt_blob (id INTEGER PRIMARY KEY, value TEXT NOT NULL UNIQUE)", "INSERT INTO adopt_blob (id, value) VALUES (1, 'abc')", false}
					, {"CREATE TABLE adopt_blob (id INTEGER PRIMARY KEY, value BLOB NOT NULL UNIQUE)", "INSERT INTO adopt_blob (id, value) VALUES (1, x'616263')", true}
				}
			;

			for (umint iCase = 0; iCase < fg_ArraySize(c_Cases); ++iCase)
			{
				auto const &Case = c_Cases[iCase];
				DMibTestPath(CStr(Case.m_pCreateSql));

				// Windows cannot delete the database while a client from an earlier iteration still has it open.
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteAdoptBlob{}.sqlite"_f << iCase);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);
				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_AdoptBlobSchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ExecuteRaw(CStr(Case.m_pCreateSql));
					co_await Database.f_ExecuteRaw(CStr(Case.m_pInsertSql));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_AdoptBlobSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, Case.m_bAdopted);
				if (!ApplyResult && !Case.m_bAdopted)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("would convert its values") >= aint(0), ==, true);
			}

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption rejects a column type that converts values") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pCreateSql;
				ch8 const *m_pInsertSql;
				ch8 const *m_pSelectSql;
				ch8 const *m_pExpectedValue;
				bool m_bAdopted;
			};

			static constexpr CCase c_Cases[] =
				{
					{
						"CREATE TABLE adopt_existing (id TEXT PRIMARY KEY, value TEXT NOT NULL)"
						, "INSERT INTO adopt_existing (id, value) VALUES ('00123', 'seed')"
						, "SELECT typeof(id) || ':' || id AS value FROM adopt_existing"
						, "text:00123"
						, false
					}
					,
					{
						"CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, value INTEGER NOT NULL)"
						, "INSERT INTO adopt_existing (id, value) VALUES (1, 7)"
						, "SELECT typeof(value) || ':' || value AS value FROM adopt_existing"
						, "integer:7"
						, false
					}
					,
					{
						"CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, value VARCHAR(20) NOT NULL)"
						, "INSERT INTO adopt_existing (id, value) VALUES (1, 'seed')"
						, "SELECT typeof(value) || ':' || value AS value FROM adopt_existing"
						, "text:seed"
						, true
					}
				}
			;

			for (umint iCase = 0; iCase < fg_ArraySize(c_Cases); ++iCase)
			{
				auto const &Case = c_Cases[iCase];
				DMibTestPath(CStr(Case.m_pCreateSql));

				// Windows cannot delete the database while a client from an earlier iteration still has it open.
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteAdoptColumnAffinity{}.sqlite"_f << iCase);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);
				{
					CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptSchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ExecuteRaw(CStr(Case.m_pCreateSql));
					co_await Database.f_ExecuteRaw(CStr(Case.m_pInsertSql));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, Case.m_bAdopted);
				if (!ApplyResult && !Case.m_bAdopted)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("would convert its values") >= aint(0), ==, true);

				auto Value = co_await Database.f_QueryRaw(CStr(Case.m_pSelectSql));
				DMibAssert(Value.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Value.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr(Case.m_pExpectedValue));
			}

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

		DMibTestSuite("SQLite query of a row type whose move throws fails the query") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&gc_ThrowingMoveSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();
			co_await Database.f_ExecuteRaw(CStr("INSERT INTO throwing_move (id, value) VALUES (1, 'throw')"));

			{
				DMibTestPath("Vector");
				auto Result = co_await Database.f_QueryVector<gc_SelectThrowingMove>(int64(1)).f_Wrap();
				DMibAssert(bool(Result), ==, false);
				DMibExpect(Result.f_GetExceptionStr(), ==, CStr("Throwing row move"));
			}

			{
				DMibTestPath("Optional");
				auto Result = co_await Database.f_QueryOptional<gc_SelectThrowingMove>(int64(1)).f_Wrap();
				DMibAssert(bool(Result), ==, false);
				DMibExpect(Result.f_GetExceptionStr(), ==, CStr("Throwing row move"));
			}

			{
				DMibTestPath("One");
				auto Result = co_await Database.f_QueryOne<gc_SelectThrowingMove>(int64(1)).f_Wrap();
				DMibAssert(bool(Result), ==, false);
				DMibExpect(Result.f_GetExceptionStr(), ==, CStr("Throwing row move"));
			}

			co_return {};
		};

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

		DMibTestSuite("SQLite backfill of an added column") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteBackfillAddedColumn.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseBackfillOfAddedColumn(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite adopted table enforces a column constraint") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteAdoptColumnConstraint.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseAdoptExistingColumnConstraint(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite adopts a table missing a declared constraint") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteAdoptMissingConstraint.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient UntrackedDatabase(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptUniqueSchemaVersions));
				co_await UntrackedDatabase.f_Open();
				co_await UntrackedDatabase.f_ExecuteRaw(NStr::CStr("CREATE TABLE \"adopt_unique\" (\"id\" INTEGER PRIMARY KEY AUTOINCREMENT, \"code\" TEXT NOT NULL)"));
				co_await UntrackedDatabase.f_ExecuteRaw(NStr::CStr("INSERT INTO \"adopt_unique\" (\"code\") VALUES ('first')"));
			}

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptUniqueSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			DMibTestPath("Adopted table enforces its declared UNIQUE constraint");

			CSqlRawResult AdoptedCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM adopt_unique"));
			DMibExpect(AdoptedCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			auto DuplicateResult = co_await Database.template f_Insert<NDatabaseBackend::gc_InsertAdoptUnique>(NStr::CStr("first")).f_Wrap();
			DMibExpect(bool(DuplicateResult), ==, false);

			co_await Database.template f_Insert<NDatabaseBackend::gc_InsertAdoptUnique>(NStr::CStr("second"));

			co_return {};
		};

		DMibTestSuite("SQLite adoption keeps conflict resolution") -> TCFuture<void>
		{
			struct CConflictCase
			{
				ch8 const *m_pName;
				ch8 const *m_pColumns;
				ch8 const *m_pExpectedInError; // Names the clause expected in the error. A null pointer means adoption succeeds.
			};

			static constexpr CConflictCase c_Cases[] =
				{
					{"UniqueIgnore", "\"code\" TEXT NOT NULL UNIQUE ON CONFLICT IGNORE", "\"code\" TEXT NOT NULL UNIQUE ON CONFLICT IGNORE"}
					, {"NotNullFail", "\"code\" TEXT NOT NULL ON CONFLICT FAIL UNIQUE", "NOT NULL ON CONFLICT FAIL"}
					, {"TableUniqueReplace", "\"code\" TEXT NOT NULL, UNIQUE (\"code\") ON CONFLICT REPLACE", "UNIQUE (\"code\") ON CONFLICT REPLACE"}
					, {"TableUniqueAbort", "\"code\" TEXT NOT NULL, UNIQUE (\"code\") ON CONFLICT ABORT", nullptr}
				}
			;

			umint iCase = 0;
			for (auto const &Case : c_Cases)
			{
				DMibTestPath(CStr(Case.m_pName));
				++iCase;

				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / (CStr::CFormat("TestSQLiteAdoptConflictResolution{}.sqlite") << iCase);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				{
					CSqlDatabaseClient UntrackedDatabase(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptUniqueSchemaVersions));
					co_await UntrackedDatabase.f_Open();
					co_await UntrackedDatabase.f_ExecuteRaw(CStr::CFormat("CREATE TABLE \"adopt_unique\" (\"id\" INTEGER PRIMARY KEY AUTOINCREMENT, {})") << Case.m_pColumns);
					co_await UntrackedDatabase.f_ExecuteRaw(NStr::CStr("INSERT INTO \"adopt_unique\" (\"code\") VALUES ('first')"));
				}

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptUniqueSchemaVersions));
				co_await Database.f_Open();

				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				if (Case.m_pExpectedInError)
				{
					DMibAssert(bool(ApplyResult), ==, false);
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find(Case.m_pExpectedInError) >= aint(0), ==, true);
				}
				else
					DMibExpect(bool(ApplyResult), ==, true);

				CSqlRawResult Count = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM adopt_unique"));
				DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));
			}

			co_return {};
		};

		DMibTestSuite("SQLite schema adoption rejects an undeclared NOT NULL on a generated column") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteAdoptGeneratedNotNull.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_GenColV1SchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ExecuteRaw
					(
						CStr
						(
							"CREATE TABLE gen_col_test (id INTEGER PRIMARY KEY AUTOINCREMENT, value TEXT NOT NULL, "
							"value_lower TEXT GENERATED ALWAYS AS (lower(value)) STORED NOT NULL)"
						)
					)
				;
				co_await Database.f_ExecuteRaw(CStr("INSERT INTO gen_col_test (value) VALUES ('Name')"));
			}

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_GenColV1SchemaVersions));
			co_await Database.f_Open();
			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("value_lower") >= aint(0), ==, true);

			CSqlRawResult NotNull = co_await Database.f_QueryRaw(CStr("SELECT \"notnull\" FROM pragma_table_xinfo('gen_col_test') WHERE name = 'value_lower'"));
			DMibAssert(NotNull.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(NotNull.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestSuite("SQLite migration adds a unique column") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseAddUniqueColumnMigration.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseAddUniqueColumnMigration(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite generated column") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseGeneratedColumn.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseGeneratedColumn(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite generated column insert paths") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseGeneratedColumnInsertPaths.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseGeneratedColumnInsertPaths(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite generated column rebuild migration") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseGeneratedColumnRebuildMigration.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseGeneratedColumnRebuildMigration(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite transaction ended by SQLite stays ended") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&gc_TextKeySchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO text_keys (key, value) VALUES ('taken', 'first')"));

			auto Transaction = co_await Database.f_BeginTransaction();
			co_await Transaction.f_ExecuteRaw(NStr::CStr("INSERT INTO text_keys (key, value) VALUES ('in-transaction', 'value')"));

			// OR ROLLBACK ends the whole SQLite transaction on conflict.
			auto ConflictResult = co_await Transaction.f_ExecuteRaw(NStr::CStr("INSERT OR ROLLBACK INTO text_keys (key, value) VALUES ('taken', 'second')")).f_Wrap();
			DMibExpect(bool(ConflictResult), ==, false);

			auto AfterEndResult = co_await Transaction.f_ExecuteRaw(NStr::CStr("INSERT INTO text_keys (key, value) VALUES ('after-end', 'value')")).f_Wrap();
			DMibExpect(bool(AfterEndResult), ==, false);

			auto CommitResult = co_await Transaction.f_Commit().f_Wrap();
			DMibExpect(bool(CommitResult), ==, false);
			co_await Transaction.f_Rollback();

			CSqlRawResult Count = co_await Database.f_QueryRaw(NStr::CStr("SELECT COUNT(*) FROM text_keys"));
			DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestSuite("SQLite non-integer primary key rejects NULL") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&gc_TextKeySchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto NullKeyResult = co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO text_keys (key, value) VALUES (NULL, 'value')")).f_Wrap();
			DMibExpect(bool(NullKeyResult), ==, false);

			co_return {};
		};

		DMibTestSuite("SQLite narrow autoincrement key") -> TCFuture<void>
		{
			co_await NDatabaseBackend::fg_TestSqlDatabaseNarrowAutoIncrementKey(fg_CreateSqliteBackendFactory(":memory:"));

			co_return {};
		};

		DMibTestSuite("SQLite narrow generated key outside its field fails the insert") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_NarrowKeySchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			// The next generated key will exceed the int32 field's range.
			co_await Database.f_ExecuteRaw(CStr("INSERT INTO narrow_keys (id, value) VALUES (2147483647, 'largest')"));

			auto StandaloneResult = co_await Database.template f_InsertReturning<&NDatabaseBackend::CNarrowKeyRow::m_ID, NDatabaseBackend::gc_InsertNarrowKey>(CStr("outside-standalone"))
				.f_Wrap()
			;
			DMibExpect(bool(StandaloneResult), ==, false);

			{
				auto Transaction = co_await Database.f_BeginTransaction();
				auto TransactionResult = co_await Transaction.template f_InsertReturning<&NDatabaseBackend::CNarrowKeyRow::m_ID, NDatabaseBackend::gc_InsertNarrowKey>
					(
						CStr("outside-transaction")
					)
					.f_Wrap()
				;
				DMibExpect(bool(TransactionResult), ==, false);

				co_await Transaction.f_ExecuteRaw(CStr("INSERT INTO narrow_keys (id, value) VALUES (1, 'after-outside')"));
				co_await Transaction.f_Commit();
			}

			CSqlRawResult Outside = co_await Database.f_QueryRaw(CStr("SELECT count(*) FROM narrow_keys WHERE value LIKE 'outside-%'"));
			DMibExpect(Outside.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

			CSqlRawResult After = co_await Database.f_QueryRaw(CStr("SELECT count(*) FROM narrow_keys WHERE value = 'after-outside'"));
			DMibExpect(After.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestSuite("SQLite rebuild keeps table guarantees") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseRebuildKeepsTableGuarantees.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseRebuildKeepsTableGuarantees(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite schema apply restores legacy_alter_table") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseRestoresLegacyAlterTable.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_RebuildVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_RebuildSchemaVersions));
			co_await Database.f_Open();

			co_await Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE \"legacy_parent\" (id INTEGER PRIMARY KEY)"));
			co_await Database.f_ExecuteRaw(NStr::CStr("CREATE VIEW \"legacy_view\" AS SELECT id FROM \"legacy_parent\""));
			co_await Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE \"__mib_rebuild_old_rebuild_test\" (id INTEGER)"));

			// The scratch-name collision aborts the rebuild before its normal legacy_alter_table reset, so migration cleanup must restore the setting.
			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpectFalse(bool(ApplyResult));

			// With legacy_alter_table enabled, renaming a table leaves views referring to the old name.
			co_await Database.f_ExecuteRaw(NStr::CStr("ALTER TABLE \"legacy_parent\" RENAME TO \"legacy_parent_renamed\""));

			CSqlRawResult ViewSchema = co_await Database.f_QueryRaw(NStr::CStr("SELECT sql FROM sqlite_master WHERE name = 'legacy_view'"));
			DMibAssert(ViewSchema.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(ViewSchema.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>().f_Find("legacy_parent_renamed") >= aint(0), ==, true);

			co_return {};
		};

		DMibTestSuite("SQLite schema migration rebuilds a referenced table") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseForeignKeyRebuildMigration.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseForeignKeyRebuildMigration(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite schema migration rebuilds a referenced table with child foreign key changes") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteParentRebuildChildForeignKeyChanges.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseParentRebuildChildForeignKeyChanges(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite schema upgrade recreates a dropped table with its foreign keys") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRecreatedTableForeignKeys.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseRecreatedTableForeignKeys(fg_CreateSqliteBackendFactory(DatabasePath), NStr::CStr("DROP TABLE fk_parent"));

			co_return {};
		};

		DMibTestSuite("SQLite schema migration rejects dropping a referenced table") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDropReferencedTable.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseDropReferencedTable(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite schema applies forward foreign-key reference") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseForeignKeyOrdering.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseForeignKeyOrderingSchema(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite schema migration rebuilds a self-referential table") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseSelfReferentialForeignKeyRebuildMigration.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseSelfReferentialForeignKeyRebuildMigration(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite schema migration drops column") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseDropColumnMigration.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseDropColumnMigration(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite schema migration drop column keeps undeclared columns") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseDropColumnUndeclaredMigration.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseDropColumnKeepsUndeclaredColumn(fg_CreateSqliteBackendFactory(DatabasePath));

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
				// The key of a rowid table fills itself, so leaving it out there keeps inserts working.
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
						DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("the rowids of its rows"), >=, aint(0));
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
						DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("the rowids of its rows"), >=, aint(0));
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

		DMibTestSuite("SQLite schema migration transforms data") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseTransformMigration.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseTransformMigration(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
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

		DMibTestSuite("SQLite migration rejects foreign key violations") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteFkViolation.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();

				co_await Version1Database.f_Insert<NDatabaseBackend::gc_InsertFkParent>(NStr::CStr("parent"));
				co_await Version1Database.f_Insert<NDatabaseBackend::gc_InsertFkChild>(int64(1));
			}

			// Foreign key enforcement is off during this backfill. Only the pre-commit foreign_key_check can detect its dangling references.
			CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkViolationSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);

			co_return {};
		};

		DMibTestSuite("SQLite migration rejects dropping a table that a view reads") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDropTableView.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE VIEW fk_child_view AS SELECT id FROM fk_child"));
			}

			CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkChildDropTableAfterParentRebuildSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("fk_child_view"), >=, aint(0));

			CSqlRawResult Children = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM fk_child_view"));
			DMibExpect(Children.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

			co_return {};
		};

		DMibTestSuite("SQLite migration rejects replacing a dropped table without a column that a view reads") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReplacedTableView.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_ReplacedViewSourceV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("INSERT INTO replaced_view_source (id, value) VALUES (1, 'value')"));
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE VIEW replaced_view_values AS SELECT value FROM replaced_view_source"));
			}

			CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_ReplacedViewSourceSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("replaced_view_values"), >=, aint(0));

			CSqlRawResult Values = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM replaced_view_values"));
			DMibExpect(Values.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestSuite("SQLite migration replacing a dropped table keeps only the foreign keys that the schema declares to it") -> TCFuture<void>
		{
			DMibTestCategory("A declared key follows the table that takes the name") -> TCFuture<void>
			{
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReplacedParentDeclaredKey.sqlite";
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				{
					CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkVersion1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
				}

				CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_FkParentReplacedSchemaVersions));
				co_await Version2Database.f_Open();
				co_await Version2Database.f_ApplySchema();

				co_await Version2Database.f_ExecuteRaw(NStr::CStr("INSERT INTO fk_parent (id, name) VALUES (1, 'parent')"));
				co_await Version2Database.f_ExecuteRaw(NStr::CStr("INSERT INTO fk_child (id, parent_id) VALUES (1, 1)"));
				auto OrphanResult = co_await Version2Database.f_ExecuteRaw(NStr::CStr("INSERT INTO fk_child (id, parent_id) VALUES (2, 2)")).f_Wrap();
				DMibExpect(bool(OrphanResult), ==, false);

				co_return {};
			};

			DMibTestCategory("A key of an undeclared table that leaves out the parent columns is refused") -> TCFuture<void>
			{
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReplacedParentUndeclaredKey.sqlite";
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				{
					CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkVersion1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
					co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE fk_raw_child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES fk_parent)"));
				}

				CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_FkParentReplacedSchemaVersions));
				co_await Version2Database.f_Open();
				auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
				DMibAssert(bool(ApplyResult), ==, false);
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("SQLite table 'fk_raw_child' has a foreign key that references table 'fk_parent'"), >=, aint(0));

				CSqlRawResult Versions = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM schema_migrations WHERE id = 'fk_0002'"));
				DMibExpect(Versions.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

				co_return {};
			};

			DMibTestCategory("A key that follows the table that took the name to another name is refused") -> TCFuture<void>
			{
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReplacedParentRetargetedKey.sqlite";
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				{
					CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_RetargetV1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
					co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE retarget_child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES retarget_parent (id))"));
					co_await Version1Database.f_ExecuteRaw(NStr::CStr("INSERT INTO retarget_parent (id) VALUES (1)"));
					co_await Version1Database.f_ExecuteRaw(NStr::CStr("INSERT INTO retarget_replacement (id) VALUES (1)"));
					co_await Version1Database.f_ExecuteRaw(NStr::CStr("INSERT INTO retarget_child (id, parent_id) VALUES (1, 1)"));
				}

				CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_RetargetSchemaVersions));
				co_await Version2Database.f_Open();
				auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
				DMibAssert(bool(ApplyResult), ==, false);
				DMibExpect
					(
						ApplyResult.f_GetExceptionStr().f_Find
						(
							"SQLite table 'retarget_child' has a foreign key that references table 'retarget_successor', which took the place of table 'retarget_parent'"
						)
						, >=
						, aint(0)
					)
				;

				CSqlRawResult Parents = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT \"table\" AS value FROM pragma_foreign_key_list('retarget_child')"));
				DMibAssert(Parents.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Parents.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("retarget_parent"));

				co_return {};
			};

			co_return {};
		};

		DMibTestSuite("SQLite failed first schema application leaves no migration history") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteFailedFirstApplication.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_AdoptSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, value TEXT NOT NULL, extra_data TEXT)"));

			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);

			CSqlRawResult History = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM sqlite_master WHERE name = 'schema_migrations'"));
			DMibExpect(History.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

			co_return {};
		};

		DMibTestSuite("SQLite migration rejects replacing a dropped table without a column that a view reads through another view") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReplacedTableIndirectView.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_ReplacedViewSourceV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("INSERT INTO replaced_view_source (id, value) VALUES (1, 'value')"));
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE VIEW replaced_view_rows AS SELECT * FROM replaced_view_source"));
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE VIEW replaced_view_labels AS SELECT value FROM replaced_view_rows"));
			}

			CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_ReplacedViewSourceSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("replaced_view_labels"), >=, aint(0));

			CSqlRawResult Values = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM replaced_view_labels"));
			DMibExpect(Values.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestSuite("SQLite migration rejects replacing a dropped table with a column spelled in another case that a view selects with *") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReplacedTableSpelling.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_SpellingV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE VIEW spelling_rows AS SELECT * FROM spelling_source"));
			}

			CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_SpellingSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("SQLite view 'spelling_rows' uses table 'spelling_source'"), >=, aint(0));

			CSqlRawResult Columns = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT name AS value FROM pragma_table_info('spelling_source') WHERE cid = 1"));
			DMibAssert(Columns.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Columns.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("Title"));

			co_return {};
		};

		DMibTestSuite("SQLite migration rejects replacing a dropped table with another column list that a trigger uses") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReplacedTableTrigger.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_SwapSourceV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE swap_audit (id INTEGER PRIMARY KEY)"));
				co_await Version1Database.f_ExecuteRaw
					(
						NStr::CStr("CREATE TRIGGER swap_audit_insert AFTER INSERT ON swap_audit BEGIN INSERT INTO swap_source VALUES (NEW.id, 'first', 'second'); END")
					)
				;
			}

			CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&gc_SwapSourceSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("swap_audit_insert"), >=, aint(0));

			co_await Version2Database.f_ExecuteRaw(NStr::CStr("INSERT INTO swap_audit (id) VALUES (1)"));
			CSqlRawResult Values = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT first AS value FROM swap_source WHERE id = 1"));
			DMibAssert(Values.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Values.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("first"));

			co_return {};
		};

		DMibTestSuite("SQLite rebuild refuses a virtual table that names the table") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRebuildVirtualTable.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_RebuildVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			// The build has no virtual table module that reads another table, and SQLite loads the schema entry of a virtual table without its module, so the
			// entry is written directly.
			{
				sqlite3 *pDatabase = nullptr;
				int OpenResult = sqlite3_open_v2(DatabasePath.f_GetStr(), &pDatabase, SQLITE_OPEN_READWRITE, nullptr);
				auto Close = g_OnScopeExit / [&]
					{
						sqlite3_close_v2(pDatabase);
					}
				;
				DMibAssert(OpenResult, ==, SQLITE_OK);

				// The connections of the first client close after it is destroyed and can still hold a lock.
				sqlite3_busy_timeout(pDatabase, NPrivate::gc_SqliteBusyTimeoutMilliseconds);

				ch8 const *pSql
					= "PRAGMA writable_schema=ON; INSERT INTO sqlite_master (type, name, tbl_name, rootpage, sql) VALUES ('table', 'rebuild_test_search', "
						"'rebuild_test_search', 0, 'CREATE VIRTUAL TABLE rebuild_test_search USING fts5(token, content=''rebuild_test'')'); PRAGMA writable_schema=OFF;"
				;
				DMibAssert(sqlite3_exec(pDatabase, pSql, nullptr, nullptr, nullptr), ==, SQLITE_OK);
			}

			CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_RebuildSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("virtual table 'rebuild_test_search'"), >=, aint(0));

			co_return {};
		};

		DMibTestSuite("SQLite adoption refuses a generated column of another affinity") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteAdoptGeneratedAffinity.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_GenColV1SchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE gen_col_test"));
				co_await Database.f_ExecuteRaw
					(
						NStr::CStr("CREATE TABLE gen_col_test (id INTEGER PRIMARY KEY, value TEXT NOT NULL, value_lower INTEGER GENERATED ALWAYS AS (lower(value)) STORED)")
					)
				;
				co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO gen_col_test (id, value) VALUES (1, '007')"));
				co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
			}

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_GenColV1SchemaVersions));
			co_await Database.f_Open();
			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("would convert"), >=, aint(0));

			CSqlRawResult Types = co_await Database.f_QueryRaw(NStr::CStr("SELECT typeof(value_lower) AS value FROM gen_col_test"));
			DMibAssert(Types.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Types.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("integer"));

			co_return {};
		};

		DMibTestSuite("SQLite migration rejects dropping a table that a trigger on a kept table uses") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDropTableTrigger.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
				co_await Version1Database.f_ExecuteRaw(NStr::CStr("CREATE TRIGGER fk_parent_audit AFTER INSERT ON fk_parent BEGIN INSERT INTO fk_child (parent_id) VALUES (NEW.id); END"));
			}

			CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkChildDropTableAfterParentRebuildSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("fk_parent_audit"), >=, aint(0));

			co_await Version2Database.f_ExecuteRaw(NStr::CStr("INSERT INTO fk_parent (name) VALUES ('parent')"));
			CSqlRawResult Children = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM fk_child"));
			DMibExpect(Children.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestSuite("SQLite rebuild of referenced table preserves child foreign key") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteFkRebuild.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();

				co_await Version1Database.f_Insert<NDatabaseBackend::gc_InsertFkParent>(NStr::CStr("parent"));
				co_await Version1Database.f_Insert<NDatabaseBackend::gc_InsertFkChild>(int64(1));
			}

			// Without legacy_alter_table, SQLite can rewrite a child's reference to the scratch table. Dropping that table leaves the key dangling.
			CSqlDatabaseClient Version2Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_FkParentRebuildSchemaVersions));
			co_await Version2Database.f_Open();
			co_await Version2Database.f_ApplySchema();

			co_await Version2Database.f_Insert<NDatabaseBackend::gc_InsertFkChild>(int64(1));

			umint nChildren = co_await Version2Database.f_Count<NDatabaseBackend::gc_SelectFkChildByParent>(int64(1));
			DMibExpect(nChildren, ==, umint(2));

			co_return {};
		};

		DMibTestSuite("SQLite savepoint commit, release, rollback-to") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions);
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			CStr const KeyOuter = "sqlite-savepoint-outer@example.com";
			CStr const KeyInnerA = "sqlite-savepoint-inner-a@example.com";
			CStr const KeyInnerB = "sqlite-savepoint-inner-b@example.com";
			CStr const KeyInnerBSibling = "sqlite-savepoint-inner-b-sibling@example.com";

			{
				auto Transaction = co_await Database.f_BeginTransaction();
				co_await Transaction.f_Insert<NDatabaseBackend::gc_InsertPerson>(KeyOuter);

				CStr NameA = co_await Transaction.f_CreateSavepoint();
				co_await Transaction.f_Insert<NDatabaseBackend::gc_InsertPerson>(KeyInnerA);

				CStr NameB = co_await Transaction.f_CreateSavepoint();
				co_await Transaction.f_Insert<NDatabaseBackend::gc_InsertPerson>(KeyInnerB);

				co_await Transaction.f_RollbackToSavepoint(NameB);
				co_await Transaction.f_Insert<NDatabaseBackend::gc_InsertPerson>(KeyInnerBSibling);
				co_await Transaction.f_ReleaseSavepoint(NameB);

				co_await Transaction.f_ReleaseSavepoint(NameA);
				co_await Transaction.f_Commit();
			}

			DMibExpect(co_await Database.template f_Exists<NDatabaseBackend::gc_SelectPersonByEmail>(KeyOuter), ==, true);
			DMibExpect(co_await Database.template f_Exists<NDatabaseBackend::gc_SelectPersonByEmail>(KeyInnerA), ==, true);
			DMibExpect(co_await Database.template f_Exists<NDatabaseBackend::gc_SelectPersonByEmail>(KeyInnerB), ==, false);
			DMibExpect(co_await Database.template f_Exists<NDatabaseBackend::gc_SelectPersonByEmail>(KeyInnerBSibling), ==, true);

			CStr const KeyAbandoned = "sqlite-savepoint-abandoned@example.com";
			{
				auto Transaction = co_await Database.f_BeginTransaction();
				CStr Name = co_await Transaction.f_CreateSavepoint();
				co_await Transaction.f_Insert<NDatabaseBackend::gc_InsertPerson>(KeyAbandoned);
				co_await Transaction.f_RollbackToSavepoint(Name);
				co_await Transaction.f_ReleaseSavepoint(Name);
				co_await Transaction.f_Commit();
			}
			DMibExpect(co_await Database.template f_Exists<NDatabaseBackend::gc_SelectPersonByEmail>(KeyAbandoned), ==, false);

			co_return {};
		};

		DMibTestSuite("SQLite read transaction rejects mutating raw queries") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions);
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			CStr const KeyQuery = "sqlite-read-raw-query@example.com";
			CStr const KeyStream = "sqlite-read-raw-stream@example.com";

			{
				DMibTestPath("QueryRaw");

				auto Transaction = co_await Database.f_BeginReadTransaction();
				auto Result = co_await Transaction.f_QueryRaw("INSERT INTO people (email) VALUES ('sqlite-read-raw-query@example.com') RETURNING email").f_Wrap();
				DMibExpect(bool(Result), ==, false);
				co_await Transaction.f_Rollback();
			}

			{
				DMibTestPath("QueryRawStream");

				auto Transaction = co_await Database.f_BeginReadTransaction();
				auto Result = co_await Transaction.f_QueryRawStream("INSERT INTO people (email) VALUES ('sqlite-read-raw-stream@example.com') RETURNING email").f_Wrap();
				DMibExpect(bool(Result), ==, false);
				co_await Transaction.f_Rollback();
			}

			DMibExpect(co_await Database.template f_Exists<NDatabaseBackend::gc_SelectPersonByEmail>(KeyQuery), ==, false);
			DMibExpect(co_await Database.template f_Exists<NDatabaseBackend::gc_SelectPersonByEmail>(KeyStream), ==, false);

			co_return {};
		};

		DMibTestSuite("SQLite file-backed read transaction waits for the open") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReadTransactionOpen.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));

			{
				DMibTestPath("BeforeOpen");
				auto Result = co_await Database.f_BeginReadTransaction().f_Wrap();
				DMibExpect(bool(Result), ==, false);
			}

			{
				DMibTestPath("DuringOpen");
				auto Open = Database.f_Open();
				auto TransactionResult = co_await Database.f_BeginReadTransaction().f_Wrap();
				co_await fg_Move(Open);

				DMibAssert(bool(TransactionResult), ==, true);
				auto Result = co_await TransactionResult->f_QueryRaw("SELECT 1 AS value");
				DMibExpect(Result.m_Rows.f_GetLen(), ==, umint(1));
				co_await TransactionResult->f_Rollback();
			}

			co_return {};
		};

		DMibTestSuite("SQLite file-backed read transaction queued during open does not wait for the read connection") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReadTransactionOpenBehindStream.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSQLiteDatabaseBackendSettings Settings;
			Settings.m_Path = DatabasePath;
			Settings.m_nReadConnections = 1;

			CSqlDatabaseClient Database(fg_CreateDatabaseBackendSQLite(&NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings)));

			CSqlRawOperation StreamOperation;
			StreamOperation.m_Sql = "SELECT 1 AS value UNION ALL SELECT 2 AS value";
			StreamOperation.m_nRowsPerBatch = 1;

			auto Open = Database.f_Open();
			auto StreamFuture = Database.f_QueryRawStream(fg_Move(StreamOperation));
			auto TransactionFuture = Database.f_BeginReadTransaction();
			co_await fg_Move(Open);

			// The stream holds the only read connection until it is drained.
			auto Stream = co_await fg_Move(StreamFuture);
			auto iBatch = co_await fg_Move(Stream.m_Rows).f_GetSimpleIterator();

			auto Transaction = co_await fg_Move(TransactionFuture).f_Timeout(10.0, "Timed out waiting for a read transaction queued behind a stream during open");
			auto Result = co_await Transaction.f_QueryRaw("SELECT 1 AS value");
			DMibExpect(Result.m_Rows.f_GetLen(), ==, umint(1));
			co_await Transaction.f_Rollback();

			for (; iBatch; co_await ++iBatch)
			{
			}

			co_return {};
		};

		DMibTestSuite("SQLite raw column value types") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions);
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			CSqlRawResult NullFirstResult = co_await Database.f_QueryRaw("SELECT NULL AS value UNION ALL SELECT 'text' AS value");
			DMibExpect(NullFirstResult.m_Columns.f_GetLen(), ==, umint(1));
			if (NullFirstResult.m_Columns.f_GetLen() == 1)
				DMibExpect(NullFirstResult.m_Columns[0].m_ValueType, ==, ESqlValueType::mc_Text);

			CSqlRawStream NullFirstStream = co_await Database.f_QueryRawStream("SELECT NULL AS value UNION ALL SELECT 'text' AS value");
			DMibExpect(NullFirstStream.m_Columns.f_GetLen(), ==, umint(1));
			if (NullFirstStream.m_Columns.f_GetLen() == 1)
				DMibExpect(NullFirstStream.m_Columns[0].m_ValueType, ==, ESqlValueType::mc_Text);

			umint nStreamRows = 0;
			for (auto iBatch = co_await fg_Move(NullFirstStream.m_Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
				nStreamRows += (*iBatch).f_GetLen();
			DMibExpect(nStreamRows, ==, umint(2));

			DMibTestCategory("Raw mutation with RETURNING reports its affected rows") -> TCFuture<void>
			{
				umint nAffected = co_await Database.f_ExecuteRaw
					(
						NStr::CStr("INSERT INTO people (email) VALUES ('sqlite-returning-affected-1@example.com'), ('sqlite-returning-affected-2@example.com') RETURNING id")
					)
				;
				DMibExpect(nAffected, ==, umint(2));

				co_return {};
			};

			DMibTestCategory("Typed fields reject values of another storage class") -> TCFuture<void>
			{
				auto Row = NDatabaseBackend::fg_TestValueTypesRow("sqlite-storage-class@example.com");
				co_await Database.f_Insert<NDatabaseBackend::gc_InsertValueTypes>(fg_TempCopy(Row));
				co_await Database.f_ExecuteRaw(NStr::CStr("UPDATE value_types SET float64_value = 'not a number' WHERE key = 'sqlite-storage-class@example.com'"));

				auto Result = co_await Database.f_QueryOne<NDatabaseBackend::gc_SelectValueTypesByKey>(NStr::CStr(Row.m_Key)).f_Wrap();
				DMibExpect(bool(Result), ==, false);

				co_return {};
			};

			DMibTestCategory("Time fields accept CURRENT_TIMESTAMP values") -> TCFuture<void>
			{
				auto Row = NDatabaseBackend::fg_TestValueTypesRow("sqlite-current-timestamp@example.com");
				co_await Database.f_Insert<NDatabaseBackend::gc_InsertValueTypes>(fg_TempCopy(Row));
				co_await Database.f_ExecuteRaw(NStr::CStr("UPDATE value_types SET time_value = CURRENT_TIMESTAMP WHERE key = 'sqlite-current-timestamp@example.com'"));

				auto Result = co_await Database.f_QueryOne<NDatabaseBackend::gc_SelectValueTypesByKey>(NStr::CStr(Row.m_Key)).f_Wrap();
				DMibExpect(bool(Result), ==, true);

				co_return {};
			};

			DMibTestCategory("Text keeps embedded NUL characters") -> TCFuture<void>
			{
				NStr::CStr const TextWithNul("a\0b", 3);
				DMibExpect(TextWithNul.f_GetLen(), ==, umint(3))(NMib::NTest::ETest_FailAndStop);

				NContainer::TCVector<CSqlValue> Parameters;
				Parameters.f_InsertLast(TextWithNul);
				Parameters.f_InsertLast(TextWithNul);
				CSqlRawResult Result = co_await Database.f_QueryRaw(NStr::CStr("SELECT ? AS value, length(CAST(? AS BLOB)) AS bytes"), fg_Move(Parameters));
				DMibExpect(Result.m_Rows.f_GetLen(), ==, umint(1))(NMib::NTest::ETest_FailAndStop);
				DMibExpect(Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>().f_GetLen(), ==, umint(3));
				DMibExpect(Result.m_Rows[0].m_Values[1].f_GetAsType<int64>(), ==, int64(3));

				co_return {};
			};

			DMibTestCategory("Inference reaching the end does not execute the statement again") -> TCFuture<void>
			{
				DMibExpect(co_await fg_CountRawStreamRows(co_await Database.f_QueryRawStream("SELECT NULL AS value")), ==, umint(1));

				NStr::CStr const InsertReturningNull = "INSERT INTO people (email) VALUES ('sqlite-raw-stream-returning-null@example.com') RETURNING NULL";
				DMibExpect(co_await fg_CountRawStreamRows(co_await Database.f_QueryRawStream(InsertReturningNull)), ==, umint(1));

				{
					auto Transaction = co_await Database.f_BeginTransaction();
					DMibExpect(co_await fg_CountRawStreamRows(co_await Transaction.f_QueryRawStream("SELECT NULL AS value")), ==, umint(1));
					DMibExpect(co_await fg_CountRawStreamRows(co_await Transaction.f_QueryRawStream(InsertReturningNull)), ==, umint(1));
					co_await Transaction.f_Commit();
				}

				umint nInserted = co_await Database.f_Count<NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("sqlite-raw-stream-returning-null@example.com"));
				DMibExpect(nInserted, ==, umint(2));

				co_return {};
			};

			co_await Database.f_Insert<NDatabaseBackend::gc_InsertPerson>(NStr::CStr("sqlite-raw-column-type@example.com"));

			CSqlRawStream Stream = co_await Database.f_QueryRawStream("SELECT email FROM people WHERE email = 'sqlite-raw-column-type@example.com'");
			DMibExpect(Stream.m_Columns.f_GetLen(), ==, umint(1));
			if (Stream.m_Columns.f_GetLen() == 1)
				DMibExpect(Stream.m_Columns[0].m_ValueType, ==, ESqlValueType::mc_Text);

			co_return {};
		};

		DMibTestSuite("SQLite rowid autoincrement is monotonic across inserts") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRowidAutoincrement.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			NContainer::TCVector<int64> IDs;
			for (umint iIteration = 0; iIteration < 16; ++iIteration)
			{
				NStr::CStr Email = "sqlite-rowid-{}@example.com"_f << iIteration;
				int64 ID = co_await Database.template f_InsertReturning<&NDatabaseBackend::CPersonRow::m_ID, NDatabaseBackend::gc_InsertPerson>(Email);
				IDs.f_InsertLast(ID);
			}

			DMibExpect(IDs.f_GetLen(), ==, umint(16));
			for (umint iID = 1; iID < IDs.f_GetLen(); ++iID)
			{
				DMibTestPath("step {}"_f << iID);
				DMibExpect(IDs[iID], >, IDs[iID - 1]);
			}

			int64 const LastID = IDs[IDs.f_GetLen() - 1];

			co_await Database.template f_DeleteByID<NDatabaseBackend::gc_PersonTable, &NDatabaseBackend::CPersonRow::m_ID>(LastID);

			int64 NextID = co_await Database.template f_InsertReturning<&NDatabaseBackend::CPersonRow::m_ID, NDatabaseBackend::gc_InsertPerson>
				(
					NStr::CStr("sqlite-rowid-post-delete@example.com")
				)
			;
			DMibExpect(NextID, >, LastID);

			co_return {};
		};

		DMibTestSuite("SQLite statement cache reuses prepared select across calls") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions);
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			for (umint iIteration = 0; iIteration < 8; ++iIteration)
			{
				NStr::CStr Email = "sqlite-cache-{}@example.com"_f << iIteration;
				co_await Database.f_Insert<NDatabaseBackend::gc_InsertPerson>(Email);
			}

			for (umint Pass = 0; Pass < 32; ++Pass)
			{
				DMibTestPath("pass {}"_f << Pass);

				umint nMatching = 0;
				for (umint iIteration = 0; iIteration < 8; ++iIteration)
				{
					NStr::CStr Key = "sqlite-cache-{}@example.com"_f << iIteration;
					auto Person = co_await Database.template f_QueryOptional<NDatabaseBackend::gc_SelectPersonByEmail>(Key);
					if (bool(Person))
						++nMatching;
				}
				DMibExpect(nMatching, ==, umint(8));

				umint nCount = co_await Database.template f_Count<NDatabaseBackend::gc_SelectPersonByEmailLike>(NStr::CStr("sqlite-cache-%"));
				DMibExpect(nCount, ==, umint(8));
			}

			co_return {};
		};

		DMibTestSuite("SQLite foreign key pragma enforces references") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteForeignKeys.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			NMib::NSQL::NTest::CUserRow User;
			User.m_Email = "sqlite-fk-user@example.com";
			co_await Database.f_Insert(NMib::NSQL::NTest::gc_UserTable, fg_TempCopy(User));

			NMib::NSQL::NTest::CUserRoleRow ValidRole;
			ValidRole.m_UserID = 1;
			ValidRole.m_Role = "admin";
			co_await Database.f_Insert(NMib::NSQL::NTest::gc_UserRoleTable, fg_TempCopy(ValidRole));

			NMib::NSQL::NTest::CUserRoleRow OrphanRole;
			OrphanRole.m_UserID = 999999;
			OrphanRole.m_Role = "ghost";
			auto Bad = co_await Database.f_Insert(NMib::NSQL::NTest::gc_UserRoleTable, fg_Move(OrphanRole)).f_Wrap();
			NDatabaseBackend::fg_TestExpectSqlError(Bad, NStr::CStr("foreign key violation"), ESqlErrorCategory::mc_ForeignKeyViolation);

			co_return {};
		};

		DMibTestSuite("SQLite rolls back a failed commit and reuses the connection") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteFailedCommit.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			// The role insert needs a user with ID 1 to satisfy its foreign key.
			NMib::NSQL::NTest::CUserRow User;
			User.m_Email = "sqlite-failed-commit-user@example.com";
			co_await Database.f_Insert(NMib::NSQL::NTest::gc_UserTable, fg_TempCopy(User));

			{
				DMibTestPath("Commit fails on a deferred foreign key violation");

				auto Transaction = co_await Database.f_BeginTransaction();

				co_await Transaction.f_ExecuteRaw(NStr::CStr("PRAGMA defer_foreign_keys=ON"));

				NMib::NSQL::NTest::CUserRoleRow OrphanRole;
				OrphanRole.m_UserID = 999999;
				OrphanRole.m_Role = "ghost";
				co_await Transaction.f_Insert(NMib::NSQL::NTest::gc_UserRoleTable, fg_Move(OrphanRole));

				auto CommitResult = co_await Transaction.f_Commit().f_Wrap();
				DMibExpect(bool(CommitResult), ==, false);
			}

			{
				DMibTestPath("The pooled connection is rolled back and reusable");

				auto Transaction = co_await Database.f_BeginTransaction();

				NMib::NSQL::NTest::CUserRoleRow ValidRole;
				ValidRole.m_UserID = 1;
				ValidRole.m_Role = "admin";
				co_await Transaction.f_Insert(NMib::NSQL::NTest::gc_UserRoleTable, fg_Move(ValidRole));

				co_await Transaction.f_Commit();
			}

			CSqlRawResult OrphanCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT COUNT(*) FROM user_roles WHERE user_id = 999999"));
			DMibExpect(OrphanCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

			CSqlRawResult ValidCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT COUNT(*) FROM user_roles WHERE user_id = 1"));
			DMibExpect(ValidCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};
	}

	DMibTestRegister(CSQLiteDatabase_Tests, Malterlib::SQL);
}
