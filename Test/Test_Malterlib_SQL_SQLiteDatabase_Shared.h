// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

#include <Mib/SQL/SQLiteDatabase>
#include <Mib/File/File>

#include "Test_Malterlib_SQL_DatabaseBackendShared.h"
#include "Test_Malterlib_SQL_DatabaseBackendShared_Internal.h"

#include "../Source/SQLiteDatabase/Malterlib_SQL_SQLiteDatabase_Internal.h"

namespace NMib::NSQL::NTest::NSQLiteDatabase
{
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

	// SQLite preserves case when it interprets a name after DEFAULT as a string.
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

	struct CAdoptCollationRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Name;
		NStorage::TCOptional<int64> m_Featured;
	};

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

	struct CRawChangeRow
	{
		int64 m_ID = 0;
		NStorage::TCOptional<NStr::CStr> m_Note;
	};

	void fg_DeleteSqliteDatabaseFiles(NStr::CStr const &_DatabasePath);
	auto fg_CreateSqliteBackendFactory(NStr::CStr const &_Path) -> NFunction::TCFunction<NConcurrency::TCActor<ICSqlDatabaseBackendActor> (ICSqlSchemaVersions const *_pSchemaVersions)>;
}
