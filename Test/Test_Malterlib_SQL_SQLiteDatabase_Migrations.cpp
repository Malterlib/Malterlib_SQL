// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Test_Malterlib_SQL_SQLiteDatabase_Shared.h"
#include "Test_Malterlib_SQL_DatabaseBackendShared_MigrationSchemas.h"

using namespace NMib;
using namespace NMib::NConcurrency;
using namespace NMib::NSQL;
using namespace NMib::NStr;

namespace NMib::NSQL::NTest::NSQLiteDatabase
{
	// The dropped column and its replacement are both named offset, which SQLite can read as a column without quotes. The replacement
	// would start at zero, so reusing an index with WHERE offset > 0 would change which rows it covers.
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

	// SQLite rewrites the unquoted references to offset in both the CHECK and the generated expression.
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

	// The dropped column shares its name with the cast type in an unrelated index expression.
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

	// SQLite reads the unquoted keyword offset as a column in this generated expression.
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

	// Adding a column named true with a default of zero would make code_key read that column in place of the Boolean literal. That would
	// reduce each generated key by one.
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

	// The child names no parent columns. If the rebuild were allowed, its foreign key would follow the primary key from id to code.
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

	struct CSQLiteDatabase_Migrations_Tests : public NMib::NTest::CTest
	{
		void f_DoTests();
	};

	void CSQLiteDatabase_Migrations_Tests::f_DoTests()
	{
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
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("changing the column's affinity, collation") >= aint(0), ==, true);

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
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("SQLite unique index 'affinity_index_rank' may use column 'affinity_index.rank'") >= aint(0), ==, true);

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
						DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("source of values") >= aint(0), ==, true);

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

		DMibTestSuite("SQLite migration drops a key that the schema declares again") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDropKeyRedeclared.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseDropKeyRedeclared(fg_CreateSqliteBackendFactory(DatabasePath));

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

		DMibTestSuite("SQLite backfill of an added column") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteBackfillAddedColumn.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseBackfillOfAddedColumn(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite migration adds a unique column") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseAddUniqueColumnMigration.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseAddUniqueColumnMigration(fg_CreateSqliteBackendFactory(DatabasePath));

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

		DMibTestSuite("SQLite schema applies forward foreign-key reference") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseForeignKeyOrdering.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseForeignKeyOrderingSchema(fg_CreateSqliteBackendFactory(DatabasePath));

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

		DMibTestSuite("SQLite schema migration transforms data") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseTransformMigration.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseTransformMigration(fg_CreateSqliteBackendFactory(DatabasePath));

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
	}

	DMibTestRegister(CSQLiteDatabase_Migrations_Tests, Malterlib::SQL);
}
