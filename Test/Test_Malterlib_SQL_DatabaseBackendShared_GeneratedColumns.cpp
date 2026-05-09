// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Test_Malterlib_SQL_DatabaseBackendShared.h"
#include "Test_Malterlib_SQL_DatabaseBackendShared_MigrationSchemas.h"

namespace NMib::NSQL::NTest::NDatabaseBackend
{
	constexpr auto gc_InsertGenCol = fg_SqlPreparedInsert(gc_GenColV1Table);
	constexpr auto gc_SelectGenColV1ByValue = fg_SqlPreparedSelect(gc_GenColV1Table).f_Where(fg_SqlParamEq<&CGenColV1Row::m_Value>());
	constexpr auto gc_SelectGenColV2ByValue = fg_SqlPreparedSelect(gc_GenColV2Table).f_Where(fg_SqlParamEq<&CGenColV2Row::m_Value>());

	constexpr auto gc_GenColOtherBackendTable = fg_SqlTable<CGenColV1Row>
		(
			NStr::gc_Str<"gen_col_other_backend">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CGenColV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CGenColV1Row::m_Value)
				, fg_SqlColumn
				(
					NStr::gc_Str<"value_lower">
					, &CGenColV1Row::m_ValueLower
					, fg_SqlColumnOptions
					(
						ESqlColumnFlag::mc_None
						, NStr::gc_Str<"">
						,
						{
							{
								.m_pBackendID = &NStr::gc_Str<"other">.m_Str
								, .m_pGeneratedSql = &NStr::gc_Str<"lower(value)">.m_Str
							}
						}
					)
				)
			)
		)
	;
	constexpr auto gc_GenColOtherBackendDatabase = fg_SqlDatabase(NStr::gc_Str<"gen_col_other_backend_database">, gc_GenColOtherBackendTable);
	constexpr auto gc_GenColOtherBackendSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"gen_col_other_backend_0001">, gc_GenColOtherBackendDatabase);
	constexpr auto gc_GenColOtherBackendSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_GenColOtherBackendSchemaVersion));

	constexpr auto gc_GenColUpsertDatabase = fg_SqlDatabase(NStr::gc_Str<"gen_col_upsert_database">, gc_GenColUpsertTable);
	constexpr auto gc_GenColUpsertSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"gen_col_upsert_0001">, gc_GenColUpsertDatabase);
	constexpr auto gc_GenColUpsertSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_GenColUpsertSchemaVersion));

	// The generated column exists before the final rebuild. The replacement must recompute it.
	struct CGenColMigrateV1Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Value;
	};

	struct CGenColMigrateV2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Value;
		NStorage::TCOptional<NStr::CStr> m_ValueLower;
	};

	constexpr auto gc_GenColMigrateV1Table = fg_SqlTable<CGenColMigrateV1Row>
		(
			NStr::gc_Str<"gen_col_migrate">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CGenColMigrateV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CGenColMigrateV1Row::m_Value)
			)
		)
	;

	constexpr auto gc_GenColMigrateV2Table = fg_SqlTable<CGenColMigrateV2Row>
		(
			NStr::gc_Str<"gen_col_migrate">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CGenColMigrateV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CGenColMigrateV2Row::m_Value)
				, fg_SqlColumn(NStr::gc_Str<"value_lower">, &CGenColMigrateV2Row::m_ValueLower, gc_GenColValueLowerOptions)
			)
		)
	;

	constexpr auto gc_InsertGenColMigrateV1 = fg_SqlPreparedInsert(gc_GenColMigrateV1Table);
	constexpr auto gc_SelectGenColMigrateV2ByValue = fg_SqlPreparedSelect(gc_GenColMigrateV2Table).f_Where(fg_SqlParamEq<&CGenColMigrateV2Row::m_Value>());

	constexpr auto gc_GenColMigrateV1Database = fg_SqlDatabase(NStr::gc_Str<"gen_col_migrate_database">, gc_GenColMigrateV1Table);
	constexpr auto gc_GenColMigrateV2Database = fg_SqlDatabase(NStr::gc_Str<"gen_col_migrate_database">, gc_GenColMigrateV2Table);
	constexpr auto gc_GenColMigrateV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"gen_col_migrate_0001">, gc_GenColMigrateV1Database);
	constexpr auto gc_GenColMigrateV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"gen_col_migrate_0002">, gc_GenColMigrateV2Database);
	constexpr auto gc_GenColMigrateV3SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"gen_col_migrate_0003">, gc_GenColMigrateV2Database);
	constexpr auto gc_GenColMigrateV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_GenColMigrateV1SchemaVersion));
	constexpr auto gc_GenColMigrateV2SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_GenColMigrateV1SchemaVersion), fg_SqlSchemaMigration(gc_GenColMigrateV2SchemaVersion));
	constexpr auto gc_GenColMigrateV3SchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_GenColMigrateV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_GenColMigrateV2SchemaVersion)
			, fg_SqlSchemaMigration(gc_GenColMigrateV3SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"gen_col_migrate">))
		)
	;

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseGeneratedColumn(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_GenColV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.template f_Insert<gc_InsertGenCol>(NStr::CStr("HELLO"));

			DMibTestCategory("Generated column computed on insert") -> NConcurrency::TCFuture<void>
			{
				auto Row = co_await Version1Database.template f_QueryOne<gc_SelectGenColV1ByValue>(NStr::CStr("HELLO"));
				DMibExpect(bool(Row.m_ValueLower), ==, true)(ETestFlag_Aggregated);
				if (Row.m_ValueLower)
					DMibExpect(*Row.m_ValueLower, ==, NStr::CStr("hello"))(ETestFlag_Aggregated);

				co_return {};
			};
		}

		// SQLite's table_info omits generated columns. Using it here would make the backend mistake value_lower for a missing column and
		// rebuild the table during an otherwise additive upgrade.
		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_GenColSchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("Generated column survives additive migration") -> NConcurrency::TCFuture<void>
		{
			auto Row = co_await Version2Database.template f_QueryOne<gc_SelectGenColV2ByValue>(NStr::CStr("HELLO"));
			DMibExpect(bool(Row.m_ValueLower), ==, true)(ETestFlag_Aggregated);
			if (Row.m_ValueLower)
				DMibExpect(*Row.m_ValueLower, ==, NStr::CStr("hello"))(ETestFlag_Aggregated);

			co_return {};
		};

		DMibTestCategory("Column generated only on another backend is rejected") -> NConcurrency::TCFuture<void>
		{
			CSqlDatabaseClient OtherBackendDatabase(_fCreateBackend(&gc_GenColOtherBackendSchemaVersions));
			co_await OtherBackendDatabase.f_Open();
			auto ApplySchemaResult = co_await OtherBackendDatabase.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplySchemaResult), ==, false)(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseGeneratedColumnInsertPaths(FCreateBackend _fCreateBackend)
	{
		CSqlDatabaseClient Database(_fCreateBackend(&gc_GenColUpsertSchemaVersions));
		co_await Database.f_Open();
		co_await Database.f_ApplySchema();

		DMibTestCategory("Whole-row insert omits the generated column") -> NConcurrency::TCFuture<void>
		{
			// A stale generated value makes recomputation distinguishable from a copy.
			CGenColUpsertRow Row;
			Row.m_Value = NStr::CStr("WHOLEROW");
			Row.m_ValueLower = NStr::CStr("ignored-stale-value");
			Row.m_Note = NStr::CStr("first");
			co_await Database.f_Insert(gc_GenColUpsertTable, fg_Move(Row));

			auto Stored = co_await Database.template f_QueryOne<gc_SelectGenColUpsertByValue>(NStr::CStr("WHOLEROW"));
			DMibExpect(bool(Stored.m_ValueLower), ==, true)(ETestFlag_Aggregated);
			if (Stored.m_ValueLower)
				DMibExpect(*Stored.m_ValueLower, ==, NStr::CStr("wholerow"))(ETestFlag_Aggregated);
			DMibExpect(Stored.m_Note, ==, NStr::CStr("first"))(ETestFlag_Aggregated);

			co_return {};
		};

		DMibTestCategory("Upsert binds only the implicit insert columns") -> NConcurrency::TCFuture<void>
		{
			co_await Database.template f_Upsert<gc_UpsertGenColNoteByValue>(NStr::CStr("UPSERT"), NStr::CStr("inserted"));

			auto Inserted = co_await Database.template f_QueryOne<gc_SelectGenColUpsertByValue>(NStr::CStr("UPSERT"));
			DMibExpect(Inserted.m_Note, ==, NStr::CStr("inserted"))(ETestFlag_Aggregated);
			DMibExpect(bool(Inserted.m_ValueLower), ==, true)(ETestFlag_Aggregated);
			if (Inserted.m_ValueLower)
				DMibExpect(*Inserted.m_ValueLower, ==, NStr::CStr("upsert"))(ETestFlag_Aggregated);

			co_await Database.template f_Upsert<gc_UpsertGenColNoteByValue>(NStr::CStr("UPSERT"), NStr::CStr("updated"));

			auto Updated = co_await Database.template f_QueryOne<gc_SelectGenColUpsertByValue>(NStr::CStr("UPSERT"));
			DMibExpect(Updated.m_Note, ==, NStr::CStr("updated"))(ETestFlag_Aggregated);
			DMibExpect(bool(Updated.m_ValueLower), ==, true)(ETestFlag_Aggregated);
			if (Updated.m_ValueLower)
				DMibExpect(*Updated.m_ValueLower, ==, NStr::CStr("upsert"))(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseGeneratedColumnRebuildMigration(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_GenColMigrateV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.template f_Insert<gc_InsertGenColMigrateV1>(NStr::CStr("MIGRATE"));
		}

		// SQLite needs a rebuild to add a STORED generated column to a populated table.
		{
			CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_GenColMigrateV2SchemaVersions));
			co_await Version2Database.f_Open();
			co_await Version2Database.f_ApplySchema();

			DMibTestCategory("Migration adds a generated column") -> NConcurrency::TCFuture<void>
			{
				auto Row = co_await Version2Database.template f_QueryOne<gc_SelectGenColMigrateV2ByValue>(NStr::CStr("MIGRATE"));
				DMibExpect(bool(Row.m_ValueLower), ==, true)(ETestFlag_Aggregated);
				if (Row.m_ValueLower)
					DMibExpect(*Row.m_ValueLower, ==, NStr::CStr("migrate"))(ETestFlag_Aggregated);

				co_return {};
			};
		}

		// The rebuild must recompute the existing generated column because INSERT cannot supply it.
		CSqlDatabaseClient Version3Database(_fCreateBackend(&gc_GenColMigrateV3SchemaVersions));
		co_await Version3Database.f_Open();
		co_await Version3Database.f_ApplySchema();

		DMibTestCategory("Rebuild of a table with a generated column preserves data") -> NConcurrency::TCFuture<void>
		{
			auto Row = co_await Version3Database.template f_QueryOne<gc_SelectGenColMigrateV2ByValue>(NStr::CStr("MIGRATE"));
			DMibExpect(Row.m_Value, ==, NStr::CStr("MIGRATE"))(ETestFlag_Aggregated);
			DMibExpect(bool(Row.m_ValueLower), ==, true)(ETestFlag_Aggregated);
			if (Row.m_ValueLower)
				DMibExpect(*Row.m_ValueLower, ==, NStr::CStr("migrate"))(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseNarrowAutoIncrementKey(FCreateBackend _fCreateBackend)
	{
		CSqlDatabaseClient Database(_fCreateBackend(&gc_NarrowKeySchemaVersions));
		co_await Database.f_Open();
		co_await Database.f_ApplySchema();

		int32 ID = co_await Database.template f_InsertReturning<&CNarrowKeyRow::m_ID, gc_InsertNarrowKey>(NStr::CStr("narrow"));
		DMibExpect(ID, >, int32(0));

		auto Row = co_await Database.template f_GetByID<gc_NarrowKeyTable, &CNarrowKeyRow::m_ID>(ID);
		DMibExpect(bool(Row), ==, true);

		DMibExpect((co_await Database.template f_UpdateByID<gc_NarrowKeyTable, &CNarrowKeyRow::m_ID, &CNarrowKeyRow::m_Value>(NStr::CStr("narrow-updated"), ID)), ==, umint(1));
		DMibExpect((co_await Database.template f_DeleteByID<gc_NarrowKeyTable, &CNarrowKeyRow::m_ID>(ID)), ==, umint(1));

		{
			DMibTestPath("out-of-range ID");

			// 2^32 + ID narrows to the int32 ID of the row just deleted if the range check is bypassed.
			NStorage::TCOptional<NConcurrency::TCFuture<umint>> OutOfRangeDelete;
			bool bRejected = false;
			try
			{
				OutOfRangeDelete = Database.template f_DeleteByID<gc_NarrowKeyTable, &CNarrowKeyRow::m_ID>(int64(4294967296) + ID);
			}
			catch (NException::CException const &)
			{
				bRejected = true;
			}

			if (OutOfRangeDelete)
			{
				auto DeleteResult = co_await fg_Move(*OutOfRangeDelete).f_Wrap();
				DMibExpect(bool(DeleteResult), ==, false);
			}
			else
				DMibExpect(bRejected, ==, true);
		}

		{
			auto Transaction = co_await Database.f_BeginTransaction();
			int32 TransactionID = co_await Transaction.template f_InsertReturning<&CNarrowKeyRow::m_ID, gc_InsertNarrowKey>(NStr::CStr("narrow-transaction"));
			umint nUpdated = co_await Transaction.template f_UpdateByID<gc_NarrowKeyTable, &CNarrowKeyRow::m_ID, &CNarrowKeyRow::m_Value>
				(
					NStr::CStr("narrow-transaction-updated")
					, TransactionID
				)
			;
			DMibExpect(nUpdated, ==, umint(1));
			DMibExpect((co_await Transaction.template f_DeleteByID<gc_NarrowKeyTable, &CNarrowKeyRow::m_ID>(TransactionID)), ==, umint(1));
			co_await Transaction.f_Commit();
		}

		DMibTestCategory("Prepared insert without values") -> NConcurrency::TCFuture<void>
		{
			co_await Database.template f_Insert<gc_InsertKeyOnly>();
			int64 KeyOnlyID = co_await Database.template f_InsertReturning<&CKeyOnlyRow::m_ID, gc_InsertKeyOnly>();
			DMibExpect(KeyOnlyID, ==, int64(2));

			co_return {};
		};

		co_return {};
	}
}
