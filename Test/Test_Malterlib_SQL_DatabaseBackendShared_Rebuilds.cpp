// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Test_Malterlib_SQL_DatabaseBackendShared.h"
#include "Test_Malterlib_SQL_DatabaseBackendShared_MigrationSchemas.h"

namespace NMib::NSQL::NTest::NDatabaseBackend
{
	constexpr auto gc_InsertRebuildKeepParent = fg_SqlPreparedInsert(gc_RebuildKeepParentTable);
	constexpr auto gc_InsertRebuildKeepChild = fg_SqlPreparedInsert(gc_RebuildKeepChildTable);

	constexpr auto gc_InsertRebuildKeepV1 = fg_SqlPreparedInsert(gc_RebuildKeepV1Table);
	constexpr auto gc_InsertRebuildKeepV2 = fg_SqlPreparedInsert(gc_RebuildKeepV2Table);
	constexpr auto gc_SelectRebuildKeepV2ByCode = fg_SqlPreparedSelect(gc_RebuildKeepV2Table).f_Where(fg_SqlParamEq<&CRebuildKeepV2Row::m_Code>());

	// The child key depends on the old index until the rebuild detaches it, even though a replacement index enforces the same rule.
	constexpr auto gc_RebuildKeepParentV4Table = fg_SqlTable<CRebuildKeepParentRow>
		(
			NStr::gc_Str<"rebuild_keep_parent">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildKeepParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CRebuildKeepParentRow::m_Code)
			)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"idx_rebuild_keep_parent_unique_code">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"code">))
		)
	;
	constexpr auto gc_RebuildKeepV4Database = fg_SqlDatabase
		(
			NStr::gc_Str<"rebuild_keep_database">
			, gc_RebuildKeepV2Table
			, gc_RebuildRenameAllV2Table
			, gc_RebuildKeepParentV4Table
			, gc_RebuildKeepChildTable
			, gc_RebuildKeepLongNameTable
		)
	;
	constexpr auto gc_RebuildKeepV4SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"rebuild_keep_0004">, gc_RebuildKeepV4Database);
	constexpr auto gc_RebuildKeepV4SchemaVersions = fg_SqlSchemaVersions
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
			, fg_SqlSchemaMigration(gc_RebuildKeepV4SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"rebuild_keep_parent">))
		)
	;

	constexpr auto gc_SelectRebuildVersion1ByToken = fg_SqlPreparedSelect(gc_RebuildVersion1Table).f_Where(fg_SqlParamEq<&CRebuildVersion1Row::m_Token>());

	// The rebuild introduces a foreign key whose target is created later in the same version.
	struct CRebuildFkItemV1Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Token;
	};

	struct CRebuildFkCategoryRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Name;
	};

	struct CRebuildFkItemV2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Token;
		NStorage::TCOptional<int64> m_CategoryID;
	};

	constexpr auto gc_RebuildFkItemV1Table = fg_SqlTable<CRebuildFkItemV1Row>
		(
			NStr::gc_Str<"rebuild_fk_item">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildFkItemV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"token">, &CRebuildFkItemV1Row::m_Token)
			)
		)
	;

	constexpr auto gc_RebuildFkCategoryTable = fg_SqlTable<CRebuildFkCategoryRow>
		(
			NStr::gc_Str<"rebuild_fk_category">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildFkCategoryRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CRebuildFkCategoryRow::m_Name)
			)
		)
	;

	constexpr auto gc_RebuildFkItemV2Table = fg_SqlTable<CRebuildFkItemV2Row>
		(
			NStr::gc_Str<"rebuild_fk_item">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildFkItemV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"token">, &CRebuildFkItemV2Row::m_Token)
				, fg_SqlColumn(NStr::gc_Str<"category_id">, &CRebuildFkItemV2Row::m_CategoryID)
			)
			, fg_SqlIndexes(fg_SqlIndex<&CRebuildFkItemV2Row::m_CategoryID>(NStr::gc_Str<"rebuild_fk_item_category_id">))
			, fg_SqlConstraints
			(
				fg_SqlForeignKey<&CRebuildFkItemV2Row::m_CategoryID>
				(
					NStr::gc_Str<"rebuild_fk_item_category_fk">
					, fg_SqlReferences<&CRebuildFkCategoryRow::m_ID>(gc_RebuildFkCategoryTable)
					, ESqlForeignKeyAction::mc_Cascade
				)
			)
		)
	;

	constexpr auto gc_SelectRebuildFkItemByToken = fg_SqlPreparedSelect(gc_RebuildFkItemV2Table).f_Where(fg_SqlParamEq<&CRebuildFkItemV2Row::m_Token>());
	constexpr auto gc_InsertRebuildFkItemV1 = fg_SqlPreparedInsert(gc_RebuildFkItemV1Table);
	constexpr auto gc_InsertRebuildFkCategory = fg_SqlPreparedInsert(gc_RebuildFkCategoryTable);
	constexpr auto gc_InsertRebuildFkItemV2 = fg_SqlPreparedInsert(gc_RebuildFkItemV2Table);

	constexpr auto gc_RebuildFkV1Database = fg_SqlDatabase(NStr::gc_Str<"rebuild_fk_database">, gc_RebuildFkItemV1Table);
	constexpr auto gc_RebuildFkV2Database = fg_SqlDatabase(NStr::gc_Str<"rebuild_fk_database">, gc_RebuildFkCategoryTable, gc_RebuildFkItemV2Table);
	constexpr auto gc_RebuildFkV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"rebuild_fk_0001">, gc_RebuildFkV1Database);
	constexpr auto gc_RebuildFkV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"rebuild_fk_0002">, gc_RebuildFkV2Database);
	constexpr auto gc_RebuildFkV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RebuildFkV1SchemaVersion));
	constexpr auto gc_RebuildFkSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RebuildFkV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RebuildFkV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"rebuild_fk_item">))
		)
	;

	constexpr auto gc_RebuildDropLaterSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_DropLaterV1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_DropLaterV2SchemaVersion
				, fg_SqlRebuildTable(NStr::gc_Str<"drop_later">)
				, fg_SqlUpdateColumnSql(NStr::gc_Str<"drop_later">, NStr::gc_Str<"kept">, NStr::gc_Str<"second">)
				, fg_SqlDropColumn(NStr::gc_Str<"drop_later">, NStr::gc_Str<"second">)
			)
		)
	;

	constexpr auto gc_DropLaterRenamedV2Table = fg_SqlTable<CDropLaterV2Row>
		(
			NStr::gc_Str<"drop_later_renamed">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropLaterV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"kept">, &CDropLaterV2Row::m_Kept)
			)
		)
	;

	constexpr auto gc_DropLaterRenamedV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"drop_later_0002">, fg_SqlDatabase(NStr::gc_Str<"drop_later_database">, gc_DropLaterRenamedV2Table));

	// The drop uses the table's new name even though the rebuild ran under the old one.
	constexpr auto gc_RebuildRenameDropLaterSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_DropLaterV1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_DropLaterRenamedV2SchemaVersion
				, fg_SqlRebuildTable(NStr::gc_Str<"drop_later">)
				, fg_SqlRenameTable(NStr::gc_Str<"drop_later">, NStr::gc_Str<"drop_later_renamed">)
				, fg_SqlUpdateColumnSql(NStr::gc_Str<"drop_later_renamed">, NStr::gc_Str<"kept">, NStr::gc_Str<"second">)
				, fg_SqlDropColumn(NStr::gc_Str<"drop_later_renamed">, NStr::gc_Str<"second">)
			)
		)
	;

	// Another table takes the old name after the rebuild. The rebuild needs the definition under the final name.
	constexpr auto gc_RebuildRenamedAwayV1Table = fg_SqlTable<CRebuildAddColumnRow>
		(
			NStr::gc_Str<"rebuild_renamed_away">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildAddColumnRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"token">, &CRebuildAddColumnRow::m_Token)
				, fg_SqlColumn(NStr::gc_Str<"note">, &CRebuildAddColumnRow::m_Note)
			)
		)
	;

	constexpr auto gc_RebuildRenamedAwayStagedV1Table = fg_SqlTable<CRebuildVersion2Row>
		(
			NStr::gc_Str<"rebuild_renamed_away_staged">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildVersion2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"token">, &CRebuildVersion2Row::m_Token))
		)
	;

	constexpr auto gc_RebuildRenamedAwayArchiveV2Table = fg_SqlTable<CRebuildAddColumnRow>
		(
			NStr::gc_Str<"rebuild_renamed_away_archive">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildAddColumnRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"token">, &CRebuildAddColumnRow::m_Token)
				, fg_SqlColumn(NStr::gc_Str<"note">, &CRebuildAddColumnRow::m_Note)
			)
		)
	;

	constexpr auto gc_RebuildRenamedAwayV2Table = fg_SqlTable<CRebuildVersion2Row>
		(
			NStr::gc_Str<"rebuild_renamed_away">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildVersion2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"token">, &CRebuildVersion2Row::m_Token))
		)
	;

	constexpr auto gc_RebuildRenamedAwayV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"rebuild_renamed_away_0001">
			, fg_SqlDatabase(NStr::gc_Str<"rebuild_renamed_away_database">, gc_RebuildRenamedAwayV1Table, gc_RebuildRenamedAwayStagedV1Table)
		)
	;
	constexpr auto gc_RebuildRenamedAwayV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"rebuild_renamed_away_0002">
			, fg_SqlDatabase(NStr::gc_Str<"rebuild_renamed_away_database">, gc_RebuildRenamedAwayArchiveV2Table, gc_RebuildRenamedAwayV2Table)
		)
	;
	constexpr auto gc_RebuildRenamedAwayV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RebuildRenamedAwayV1SchemaVersion));
	constexpr auto gc_RebuildRenamedAwaySchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RebuildRenamedAwayV1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_RebuildRenamedAwayV2SchemaVersion
				, fg_SqlRebuildTable(NStr::gc_Str<"rebuild_renamed_away">)
				, fg_SqlRenameTable(NStr::gc_Str<"rebuild_renamed_away">, NStr::gc_Str<"rebuild_renamed_away_archive">)
				, fg_SqlRenameTable(NStr::gc_Str<"rebuild_renamed_away_staged">, NStr::gc_Str<"rebuild_renamed_away">)
			)
		)
	;

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildMigration(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_RebuildVersion1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			CRebuildVersion1Row Row;
			Row.m_Token = "rebuild-token";
			Row.m_LegacyValue = "legacy-value";
			co_await Version1Database.f_Insert(gc_RebuildVersion1Table, fg_Move(Row));

			DMibTestCategory("Before rebuild migration data check") -> NConcurrency::TCFuture<void>
			{
				auto Rows = Version1Database.template f_Query<gc_SelectRebuildVersion1ByToken>(NStr::CStr("rebuild-token"));
				umint nRows = 0;

				for (auto iBatch = co_await fg_Move(Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
				{
					for (auto const &pRow : *iBatch)
					{
						++nRows;
						DMibExpect(pRow->m_Data.m_Token, ==, NStr::CStr("rebuild-token"))(ETestFlag_Aggregated);
						DMibExpect(pRow->m_Data.m_LegacyValue, ==, NStr::CStr("legacy-value"))(ETestFlag_Aggregated);
					}
				}

				DMibExpect(nRows, ==, umint(1));

				co_return {};
			};
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_RebuildSchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("After rebuild migration data check") -> NConcurrency::TCFuture<void>
		{
			auto Rows = Version2Database.template f_Query<gc_SelectRebuildVersion2ByToken>(NStr::CStr("rebuild-token"));
			umint nRows = 0;

			for (auto iBatch = co_await fg_Move(Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
			{
				for (auto const &pRow : *iBatch)
				{
					++nRows;
					DMibExpect(pRow->m_Data.m_Token, ==, NStr::CStr("rebuild-token"))(ETestFlag_Aggregated);
				}
			}

			DMibExpect(nRows, ==, umint(1));

			co_return {};
		};

		DMibTestCategory("Insert after rebuild does not reuse copied ids") -> NConcurrency::TCFuture<void>
		{
			// PostgreSQL does not advance BIGSERIAL when rows are copied with explicit IDs.
			CRebuildVersion2Row NewRow;
			NewRow.m_Token = "post-rebuild-token";
			co_await Version2Database.f_Insert(gc_RebuildVersion2Table, fg_Move(NewRow));

			umint nRows = co_await Version2Database.template f_Count<gc_SelectRebuildVersion2ByToken>(NStr::CStr("post-rebuild-token"));
			DMibExpect(nRows, ==, umint(1));

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildScratchNameCollision(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_RebuildVersion1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			CRebuildVersion1Row Row;
			Row.m_Token = "scratch-collision-token";
			Row.m_LegacyValue = "legacy-value";
			co_await Version1Database.f_Insert(gc_RebuildVersion1Table, fg_Move(Row));

			// The table is user-owned and happens to have the same name as rebuild_test's scratch table.
			co_await Version1Database.f_QueryRaw(NStr::CStr("CREATE TABLE \"__mib_rebuild_old_rebuild_test\" (id INTEGER)"));
			co_await Version1Database.f_QueryRaw(NStr::CStr("INSERT INTO \"__mib_rebuild_old_rebuild_test\" (id) VALUES (4242)"));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_RebuildSchemaVersions));
		co_await Version2Database.f_Open();

		auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
		DMibExpect(bool(ApplyResult), ==, false)(ETestFlag_Aggregated);

		DMibTestCategory("Colliding user table survives the aborted rebuild") -> NConcurrency::TCFuture<void>
		{
			auto DecoyResult = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT id FROM \"__mib_rebuild_old_rebuild_test\"")).f_Wrap();
			DMibExpect(bool(DecoyResult), ==, true)(ETestFlag_Aggregated);
			if (DecoyResult)
				DMibExpect(DecoyResult->m_Rows.f_GetLen(), ==, umint(1))(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildAddsForeignKeyToNewTable(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_RebuildFkV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.template f_Insert<gc_InsertRebuildFkItemV1>(NStr::CStr("rebuild-fk-token"));
		}

		// The new foreign key references a table created after the rebuild starts.
		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_RebuildFkSchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("Rebuilt row preserved and deferred foreign key enforced") -> NConcurrency::TCFuture<void>
		{
			umint nItems = co_await Version2Database.template f_Count<gc_SelectRebuildFkItemByToken>(NStr::CStr("rebuild-fk-token"));
			DMibExpect(nItems, ==, umint(1))(ETestFlag_Aggregated);

			co_await Version2Database.template f_Insert<gc_InsertRebuildFkCategory>(NStr::CStr("category-1"));

			auto ValidResult = co_await Version2Database.template f_Insert<gc_InsertRebuildFkItemV2>(NStr::CStr("valid-item"), NStorage::TCOptional<int64>(int64(1))).f_Wrap();
			DMibExpect(bool(ValidResult), ==, true)(ETestFlag_Aggregated);

			auto OrphanResult = co_await Version2Database.template f_Insert<gc_InsertRebuildFkItemV2>(NStr::CStr("orphan-item"), NStorage::TCOptional<int64>(int64(999999))).f_Wrap();
			DMibExpect(bool(OrphanResult), ==, false)(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildKeepsTableGuarantees(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_RebuildKeepV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.template f_Insert<gc_InsertRebuildKeepV1>(NStr::CStr("A"));
			co_await Version1Database.template f_Insert<gc_InsertRebuildKeepV1>(NStr::CStr("B"));
			int64 HighestID = co_await Version1Database.template f_InsertReturning<&CRebuildKeepV1Row::m_ID, gc_InsertRebuildKeepV1>(NStr::CStr("C"));
			DMibExpect(HighestID, ==, int64(3));
			// Deleting the greatest ID distinguishes restoring the sequence from using the maximum surviving ID.
			co_await Version1Database.f_ExecuteRaw(NStr::CStr("DELETE FROM rebuild_keep WHERE code = 'C'"));

			co_await Version1Database.f_ExecuteRaw(NStr::CStr("INSERT INTO rebuild_rename_all (old_id) VALUES (10), (11)"));

			co_await Version1Database.template f_Insert<gc_InsertRebuildKeepParent>(NStr::CStr("parent"));
			co_await Version1Database.template f_Insert<gc_InsertRebuildKeepChild>(NStr::CStr("parent"));
			co_await Version1Database.template f_Insert<gc_InsertRebuildKeepLongName>(NStr::CStr("long-name-value"));
		}

		{
			CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_RebuildKeepV2SchemaVersions));
			co_await Version2Database.f_Open();

			DMibTestCategory("Migration adds a required generated column") -> NConcurrency::TCFuture<void>
			{
				co_await Version2Database.f_ApplySchema();

				auto Row = co_await Version2Database.template f_QueryOne<gc_SelectRebuildKeepV2ByCode>(NStr::CStr("A"));
				DMibExpect(Row.m_CodeLower, ==, NStr::CStr("a"));

				co_return {};
			};
		}

		CSqlDatabaseClient Version3Database(_fCreateBackend(&gc_RebuildKeepV3SchemaVersions));
		co_await Version3Database.f_Open();
		co_await Version3Database.f_ApplySchema();

		DMibTestCategory("Rebuild keeps the autoincrement high-water mark") -> NConcurrency::TCFuture<void>
		{
			int64 NextID = co_await Version3Database.template f_InsertReturning<&CRebuildKeepV2Row::m_ID, gc_InsertRebuildKeepV2>(NStr::CStr("D"));
			DMibExpect(NextID, ==, int64(4));

			co_return {};
		};

		DMibTestCategory("Rebuild keeps a named unique constraint") -> NConcurrency::TCFuture<void>
		{
			auto DuplicateResult = co_await Version3Database.template f_Insert<gc_InsertRebuildKeepV2>(NStr::CStr("A")).f_Wrap();
			DMibExpect(bool(DuplicateResult), ==, false);

			co_return {};
		};

		DMibTestCategory("Rebuild keeps foreign keys to a column unique through an index") -> NConcurrency::TCFuture<void>
		{
			auto MissingParentResult = co_await Version3Database.template f_Insert<gc_InsertRebuildKeepChild>(NStr::CStr("missing-parent")).f_Wrap();
			DMibExpect(bool(MissingParentResult), ==, false);

			CSqlRawResult Count = co_await Version3Database.f_QueryRaw(NStr::CStr("SELECT COUNT(*) FROM rebuild_keep_child"));
			DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestCategory("Rebuild of a table with a long name keeps its values") -> NConcurrency::TCFuture<void>
		{
			DMibExpect(co_await Version3Database.template f_Exists<gc_SelectRebuildKeepLongNameByValue>(NStr::CStr("long-name-value")), ==, true);

			co_return {};
		};

		DMibTestCategory("Rebuild without shared columns keeps the rows") -> NConcurrency::TCFuture<void>
		{
			CSqlRawResult Count = co_await Version3Database.f_QueryRaw(NStr::CStr("SELECT COUNT(*) FROM rebuild_rename_all"));
			DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));

			co_return {};
		};

		DMibTestCategory("Rebuild replaces a unique index that a child foreign key uses") -> NConcurrency::TCFuture<void>
		{
			CSqlDatabaseClient Version4Database(_fCreateBackend(&gc_RebuildKeepV4SchemaVersions));
			co_await Version4Database.f_Open();
			co_await Version4Database.f_ApplySchema();

			auto MissingParentResult = co_await Version4Database.template f_Insert<gc_InsertRebuildKeepChild>(NStr::CStr("missing-parent")).f_Wrap();
			DMibExpect(bool(MissingParentResult), ==, false);

			co_await Version4Database.template f_Insert<gc_InsertRebuildKeepChild>(NStr::CStr("parent"));
			CSqlRawResult Count = co_await Version4Database.f_QueryRaw(NStr::CStr("SELECT COUNT(*) FROM rebuild_keep_child"));
			DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildKeepsLaterDroppedColumn(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_DropLaterV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.template f_Insert<gc_InsertDropLaterV1>
				(
					NStorage::TCOptional<NStr::CStr>(NStr::CStr("first-value"))
					, NStorage::TCOptional<NStr::CStr>(NStr::CStr("second-value"))
					, NStorage::TCOptional<NStr::CStr>()
				)
			;
		}

		// The intervening backfill depends on the column that the final drop removes.
		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_RebuildDropLaterSchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		CSqlRawResult Rows = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT kept FROM drop_later"));
		DMibAssert(Rows.m_Rows.f_GetLen(), ==, umint(1));
		DMibExpect(Rows.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, NStr::CStr("second-value"));

		auto SecondResult = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT second FROM drop_later")).f_Wrap();
		DMibExpect(bool(SecondResult), ==, false);

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildKeepsColumnDroppedAfterTableRename(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_DropLaterV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.template f_Insert<gc_InsertDropLaterV1>
				(
					NStorage::TCOptional<NStr::CStr>(NStr::CStr("first-value"))
					, NStorage::TCOptional<NStr::CStr>(NStr::CStr("second-value"))
					, NStorage::TCOptional<NStr::CStr>()
				)
			;
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_RebuildRenameDropLaterSchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		CSqlRawResult Rows = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT kept FROM drop_later_renamed"));
		DMibAssert(Rows.m_Rows.f_GetLen(), ==, umint(1));
		DMibExpect(Rows.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, NStr::CStr("second-value"));

		auto SecondResult = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT second FROM drop_later_renamed")).f_Wrap();
		DMibExpect(bool(SecondResult), ==, false);

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildOfTableRenamedAway(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_RebuildRenamedAwayV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.f_ExecuteRaw(NStr::CStr("INSERT INTO rebuild_renamed_away (id, token, note) VALUES (1, 'archived', 'archived-note')"));
			co_await Version1Database.f_ExecuteRaw(NStr::CStr("INSERT INTO rebuild_renamed_away_staged (id, token) VALUES (2, 'promoted')"));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_RebuildRenamedAwaySchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		CSqlRawResult Archived = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT token, note FROM rebuild_renamed_away_archive"));
		DMibAssert(Archived.m_Rows.f_GetLen(), ==, umint(1));
		DMibExpect(Archived.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, NStr::CStr("archived"));
		DMibAssert(Archived.m_Rows[0].m_Values[1].f_GetTypeID(), !=, ESqlValueType::mc_Null);
		DMibExpect(Archived.m_Rows[0].m_Values[1].f_GetAsType<NStr::CStr>(), ==, NStr::CStr("archived-note"));

		CSqlRawResult Promoted = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT token FROM rebuild_renamed_away"));
		DMibAssert(Promoted.m_Rows.f_GetLen(), ==, umint(1));
		DMibExpect(Promoted.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, NStr::CStr("promoted"));

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildKeepsUndeclaredColumn(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_RebuildVersion1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			CRebuildVersion1Row Row;
			Row.m_Token = "rebuild-undeclared-token";
			Row.m_LegacyValue = "legacy-value";
			co_await Version1Database.f_Insert(gc_RebuildVersion1Table, fg_Move(Row));

			co_await Version1Database.f_QueryRaw(NStr::CStr("ALTER TABLE rebuild_test ADD COLUMN undeclared_value TEXT"));
			co_await Version1Database.f_QueryRaw(NStr::CStr("UPDATE rebuild_test SET undeclared_value = 'undeclared-kept'"));
		}

		// The previous schema declared legacy_value. Dropping undeclared_value would also erase data outside the schema.
		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_RebuildSchemaVersions));
		co_await Version2Database.f_Open();

		auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
		DMibExpect(bool(ApplyResult), ==, false);
		if (!ApplyResult)
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("undeclared_value") >= aint(0), ==, true);

		auto UndeclaredResult = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT undeclared_value FROM rebuild_test")).f_Wrap();
		DMibExpect(bool(UndeclaredResult), ==, true);
		if (UndeclaredResult)
		{
			DMibAssert(UndeclaredResult->m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(UndeclaredResult->m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, NStr::CStr("undeclared-kept"));
		}

		co_return {};
	}
}
