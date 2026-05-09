// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Test_Malterlib_SQL_DatabaseBackendShared.h"
#include "Test_Malterlib_SQL_DatabaseBackendShared_MigrationSchemas.h"

namespace NMib::NSQL::NTest::NDatabaseBackend
{
	constexpr auto gc_DropConstraintV1Table = fg_SqlTable<CDropConstraintV1Row>
		(
			NStr::gc_Str<"drop_constraint_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropConstraintV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CDropConstraintV1Row::m_Code)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropConstraintV1Row::m_Name)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlUnique(NStr::gc_Str<"dct_unique">, NStr::gc_Str<"code">))
		)
	;

	constexpr auto gc_DropConstraintV2Table = fg_SqlTable<CDropConstraintV2Row>
		(
			NStr::gc_Str<"drop_constraint_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropConstraintV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropConstraintV2Row::m_Name)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlUnique(NStr::gc_Str<"dct_unique">, NStr::gc_Str<"name">))
		)
	;

	constexpr auto gc_InsertDropConstraintV1 = fg_SqlPreparedInsert(gc_DropConstraintV1Table);
	constexpr auto gc_InsertDropConstraintV2 = fg_SqlPreparedInsert(gc_DropConstraintV2Table);

	constexpr auto gc_DropConstraintV1Database = fg_SqlDatabase(NStr::gc_Str<"drop_constraint_database">, gc_DropConstraintV1Table);
	constexpr auto gc_DropConstraintV2Database = fg_SqlDatabase(NStr::gc_Str<"drop_constraint_database">, gc_DropConstraintV2Table);
	constexpr auto gc_DropConstraintV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"drop_constraint_0001">, gc_DropConstraintV1Database);
	constexpr auto gc_DropConstraintV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"drop_constraint_0002">, gc_DropConstraintV2Database);
	constexpr auto gc_DropConstraintV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_DropConstraintV1SchemaVersion));
	constexpr auto gc_DropConstraintV2SchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_DropConstraintV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_DropConstraintV2SchemaVersion, fg_SqlDropColumn(NStr::gc_Str<"drop_constraint_test">, NStr::gc_Str<"code">))
		)
	;

	constexpr auto gc_InsertDropAddV1 = fg_SqlPreparedInsert(gc_DropAddV1Table);
	constexpr auto gc_InsertDropAddV2 = fg_SqlPreparedInsert(gc_DropAddV2Table);
	constexpr auto gc_SelectDropAddV2ByName = fg_SqlPreparedSelect(gc_DropAddV2Table).f_Where(fg_SqlParamEq<&CDropAddV2Row::m_Name>());

	constexpr auto gc_InsertDropRedeclareV1 = fg_SqlPreparedInsert(gc_DropRedeclareV1Table);
	constexpr auto gc_SelectDropRedeclareV2ByName = fg_SqlPreparedSelect(gc_DropRedeclareV2Table).f_Where(fg_SqlParamEq<&CDropRedeclareV2Row::m_Name>());

	// The migration drops the key, and the next version declares it again.
	struct CDropKeyRedeclareRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Name;
	};

	constexpr auto gc_DropKeyRedeclareTable = fg_SqlTable<CDropKeyRedeclareRow>
		(
			NStr::gc_Str<"drop_key_redeclare_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropKeyRedeclareRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropKeyRedeclareRow::m_Name)
			)
		)
	;

	constexpr auto gc_DropKeyRedeclareDatabase = fg_SqlDatabase(NStr::gc_Str<"drop_key_redeclare_database">, gc_DropKeyRedeclareTable);
	constexpr auto gc_DropKeyRedeclareV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"drop_key_redeclare_0001">, gc_DropKeyRedeclareDatabase);
	constexpr auto gc_DropKeyRedeclareV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"drop_key_redeclare_0002">, gc_DropKeyRedeclareDatabase);
	constexpr auto gc_DropKeyRedeclareV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_DropKeyRedeclareV1SchemaVersion));
	constexpr auto gc_DropKeyRedeclareV2SchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_DropKeyRedeclareV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_DropKeyRedeclareV2SchemaVersion, fg_SqlDropColumn(NStr::gc_Str<"drop_key_redeclare_test">, NStr::gc_Str<"id">))
		)
	;

	// The new label column rejects the old values. The earlier rebuild must preserve those values only until the drop.
	struct CRebuildDropRedeclareV1Row
	{
		int64 m_ID = 0;
		NStorage::TCOptional<NStr::CStr> m_Label;
	};

	struct CRebuildDropRedeclareV2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Label;
	};

	constexpr auto gc_RebuildDropRedeclareV1Table = fg_SqlTable<CRebuildDropRedeclareV1Row>
		(
			NStr::gc_Str<"rebuild_drop_redeclare">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildDropRedeclareV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"label">, &CRebuildDropRedeclareV1Row::m_Label)
			)
		)
	;

	constexpr auto gc_RebuildDropRedeclareV2Table = fg_SqlTable<CRebuildDropRedeclareV2Row>
		(
			NStr::gc_Str<"rebuild_drop_redeclare">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildDropRedeclareV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"label">, &CRebuildDropRedeclareV2Row::m_Label, ESqlColumnFlag::mc_None, NStr::gc_Str<"'fresh'">)
			)
			, fg_SqlIndexes(fg_SqlIndex<&CRebuildDropRedeclareV2Row::m_Label>(NStr::gc_Str<"rebuild_drop_redeclare_label">))
			, fg_SqlConstraints(fg_SqlCheck(NStr::gc_Str<"rebuild_drop_redeclare_label_check">, NStr::gc_Str<"label <> 'stale'">))
		)
	;

	constexpr auto gc_RebuildDropRedeclareV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"rebuild_drop_redeclare_0001">
			, fg_SqlDatabase(NStr::gc_Str<"rebuild_drop_redeclare_database">, gc_RebuildDropRedeclareV1Table)
		)
	;
	constexpr auto gc_RebuildDropRedeclareV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"rebuild_drop_redeclare_0002">
			, fg_SqlDatabase(NStr::gc_Str<"rebuild_drop_redeclare_database">, gc_RebuildDropRedeclareV2Table)
		)
	;
	constexpr auto gc_RebuildDropRedeclareV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RebuildDropRedeclareV1SchemaVersion));
	constexpr auto gc_RebuildDropRedeclareV2SchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RebuildDropRedeclareV1SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_RebuildDropRedeclareV2SchemaVersion
				, fg_SqlRebuildTable(NStr::gc_Str<"rebuild_drop_redeclare">)
				, fg_SqlDropColumn(NStr::gc_Str<"rebuild_drop_redeclare">, NStr::gc_Str<"label">)
			)
		)
	;

	// The second version leaves out payload, which stays on disk. The third rebuilds the table, fills summary from payload and then drops payload.
	struct CRebuildOmittedDropV1Row
	{
		int64 m_ID = 0;
		NStorage::TCOptional<NStr::CStr> m_Payload;
	};

	struct CRebuildOmittedDropV2Row
	{
		int64 m_ID = 0;
	};

	struct CRebuildOmittedDropV3Row
	{
		int64 m_ID = 0;
		NStorage::TCOptional<NStr::CStr> m_Summary;
	};

	constexpr auto gc_RebuildOmittedDropV1Table = fg_SqlTable<CRebuildOmittedDropV1Row>
		(
			NStr::gc_Str<"rebuild_omitted_drop">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildOmittedDropV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"payload">, &CRebuildOmittedDropV1Row::m_Payload)
			)
		)
	;

	constexpr auto gc_RebuildOmittedDropV2Table = fg_SqlTable<CRebuildOmittedDropV2Row>
		(
			NStr::gc_Str<"rebuild_omitted_drop">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildOmittedDropV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;

	constexpr auto gc_RebuildOmittedDropV3Table = fg_SqlTable<CRebuildOmittedDropV3Row>
		(
			NStr::gc_Str<"rebuild_omitted_drop">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildOmittedDropV3Row::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"summary">, &CRebuildOmittedDropV3Row::m_Summary)
			)
		)
	;

	constexpr auto gc_RebuildOmittedDropV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"rebuild_omitted_drop_0001">
			, fg_SqlDatabase(NStr::gc_Str<"rebuild_omitted_drop_database">, gc_RebuildOmittedDropV1Table)
		)
	;
	constexpr auto gc_RebuildOmittedDropV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"rebuild_omitted_drop_0002">
			, fg_SqlDatabase(NStr::gc_Str<"rebuild_omitted_drop_database">, gc_RebuildOmittedDropV2Table)
		)
	;
	constexpr auto gc_RebuildOmittedDropV3SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"rebuild_omitted_drop_0003">
			, fg_SqlDatabase(NStr::gc_Str<"rebuild_omitted_drop_database">, gc_RebuildOmittedDropV3Table)
		)
	;
	constexpr auto gc_RebuildOmittedDropV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RebuildOmittedDropV1SchemaVersion));
	constexpr auto gc_RebuildOmittedDropV3SchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RebuildOmittedDropV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RebuildOmittedDropV2SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_RebuildOmittedDropV3SchemaVersion
				, fg_SqlRebuildTable(NStr::gc_Str<"rebuild_omitted_drop">)
				, fg_SqlUpdateColumnSql(NStr::gc_Str<"rebuild_omitted_drop">, NStr::gc_Str<"summary">, NStr::gc_Str<"payload">)
				, fg_SqlDropColumn(NStr::gc_Str<"rebuild_omitted_drop">, NStr::gc_Str<"payload">)
			)
		)
	;

	// The table changes names between the rebuild and the drop of payload.
	constexpr auto gc_RebuildOmittedDropMovedV3Table = fg_SqlTable<CRebuildOmittedDropV3Row>
		(
			NStr::gc_Str<"rebuild_omitted_drop_moved">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CRebuildOmittedDropV3Row::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"summary">, &CRebuildOmittedDropV3Row::m_Summary)
			)
		)
	;

	constexpr auto gc_RebuildOmittedDropMovedV3SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"rebuild_omitted_drop_0003">
			, fg_SqlDatabase(NStr::gc_Str<"rebuild_omitted_drop_database">, gc_RebuildOmittedDropMovedV3Table)
		)
	;
	constexpr auto gc_RebuildOmittedDropMovedV3SchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RebuildOmittedDropV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RebuildOmittedDropV2SchemaVersion)
			, fg_SqlSchemaMigration
			(
				gc_RebuildOmittedDropMovedV3SchemaVersion
				, fg_SqlRebuildTable(NStr::gc_Str<"rebuild_omitted_drop">)
				, fg_SqlRenameTable(NStr::gc_Str<"rebuild_omitted_drop">, NStr::gc_Str<"rebuild_omitted_drop_moved">)
				, fg_SqlUpdateColumnSql(NStr::gc_Str<"rebuild_omitted_drop_moved">, NStr::gc_Str<"summary">, NStr::gc_Str<"payload">)
				, fg_SqlDropColumn(NStr::gc_Str<"rebuild_omitted_drop_moved">, NStr::gc_Str<"payload">)
			)
		)
	;

	// Version 2 leaves note on disk. Dropping it in version 3 rebuilds the SQLite table and applies the stricter CHECK. PostgreSQL needs an
	// explicit rebuild to change the CHECK.
	struct CDropOmittedCheckV1Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Name;
		NStorage::TCOptional<NStr::CStr> m_Note;
	};

	struct CDropOmittedCheckV2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Name;
	};

	constexpr auto gc_DropOmittedCheckV1Table = fg_SqlTable<CDropOmittedCheckV1Row>
		(
			NStr::gc_Str<"drop_omitted_check">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropOmittedCheckV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropOmittedCheckV1Row::m_Name)
				, fg_SqlColumn(NStr::gc_Str<"note">, &CDropOmittedCheckV1Row::m_Note)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlCheck(NStr::gc_Str<"drop_omitted_check_name">, NStr::gc_Str<"length(name) > 0">))
		)
	;

	constexpr auto gc_DropOmittedCheckV2Table = fg_SqlTable<CDropOmittedCheckV2Row>
		(
			NStr::gc_Str<"drop_omitted_check">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropOmittedCheckV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropOmittedCheckV2Row::m_Name)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlCheck(NStr::gc_Str<"drop_omitted_check_name">, NStr::gc_Str<"length(name) > 0">))
		)
	;

	constexpr auto gc_DropOmittedCheckV3Table = fg_SqlTable<CDropOmittedCheckV2Row>
		(
			NStr::gc_Str<"drop_omitted_check">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDropOmittedCheckV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"name">, &CDropOmittedCheckV2Row::m_Name)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlCheck(NStr::gc_Str<"drop_omitted_check_name">, NStr::gc_Str<"length(name) > 3">))
		)
	;

	constexpr auto gc_InsertDropOmittedCheckV3 = fg_SqlPreparedInsert(gc_DropOmittedCheckV3Table);
	constexpr auto gc_DropOmittedCheckV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"drop_omitted_check_0001">
			, fg_SqlDatabase(NStr::gc_Str<"drop_omitted_check_database">, gc_DropOmittedCheckV1Table)
		)
	;
	constexpr auto gc_DropOmittedCheckV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"drop_omitted_check_0002">
			, fg_SqlDatabase(NStr::gc_Str<"drop_omitted_check_database">, gc_DropOmittedCheckV2Table)
		)
	;
	constexpr auto gc_DropOmittedCheckV3SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"drop_omitted_check_0003">
			, fg_SqlDatabase(NStr::gc_Str<"drop_omitted_check_database">, gc_DropOmittedCheckV3Table)
		)
	;
	constexpr auto gc_DropOmittedCheckV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_DropOmittedCheckV1SchemaVersion));
	constexpr auto gc_DropOmittedCheckV3SchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_DropOmittedCheckV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_DropOmittedCheckV2SchemaVersion)
			, fg_SqlSchemaMigration(gc_DropOmittedCheckV3SchemaVersion, fg_SqlDropColumn(NStr::gc_Str<"drop_omitted_check">, NStr::gc_Str<"note">))
		)
	;

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropColumnReusedConstraint(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_DropConstraintV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.template f_Insert<gc_InsertDropConstraintV1>(NStr::CStr("code-one"), NStr::CStr("name-one"));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_DropConstraintV2SchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("Reused constraint name applies to its new column") -> NConcurrency::TCFuture<void>
		{
			co_await Version2Database.template f_Insert<gc_InsertDropConstraintV2>(NStr::CStr("name-two"));

			auto DuplicateResult = co_await Version2Database.template f_Insert<gc_InsertDropConstraintV2>(NStr::CStr("name-one")).f_Wrap();
			DMibExpect(bool(DuplicateResult), ==, false)(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropColumnWithAddedColumn(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_DropAddV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.template f_Insert<gc_InsertDropAddV1>(NStr::CStr("code-one"), NStr::CStr("name-one"));
		}

		// The SQLite rebuild already creates note. Adding it again would produce a duplicate column.
		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_DropAddV2SchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("Drop column alongside an added column preserves rows") -> NConcurrency::TCFuture<void>
		{
			auto ExistingRow = co_await Version2Database.template f_QueryOne<gc_SelectDropAddV2ByName>(NStr::CStr("name-one"));
			DMibExpect(ExistingRow.m_Name, ==, NStr::CStr("name-one"))(ETestFlag_Aggregated);
			DMibExpect(bool(ExistingRow.m_Note), ==, false)(ETestFlag_Aggregated);

			co_await Version2Database.template f_Insert<gc_InsertDropAddV2>(NStr::CStr("name-two"), NStorage::TCOptional<NStr::CStr>(NStr::CStr("note-two")));

			auto AddedRow = co_await Version2Database.template f_QueryOne<gc_SelectDropAddV2ByName>(NStr::CStr("name-two"));
			DMibExpect(bool(AddedRow.m_Note), ==, true)(ETestFlag_Aggregated);
			if (AddedRow.m_Note)
				DMibExpect(*AddedRow.m_Note, ==, NStr::CStr("note-two"))(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropColumnRedeclared(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_DropRedeclareV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.template f_Insert<gc_InsertDropRedeclareV1>(NStr::CStr("name-one"), NStr::CStr("high"));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_DropRedeclareV2SchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("Dropped column declared again takes its default") -> NConcurrency::TCFuture<void>
		{
			auto Row = co_await Version2Database.template f_QueryOne<gc_SelectDropRedeclareV2ByName>(NStr::CStr("name-one"));
			DMibExpect(Row.m_Priority, ==, int64(0))(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropKeyRedeclared(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_DropKeyRedeclareV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.f_ExecuteRaw(NStr::CStr("INSERT INTO drop_key_redeclare_test (id, name) VALUES (42, 'first'), (63, 'second')"));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_DropKeyRedeclareV2SchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("Dropped key declared again takes new values") -> NConcurrency::TCFuture<void>
		{
			CSqlRawResult Keys = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT id FROM drop_key_redeclare_test ORDER BY id"));
			DMibAssert(Keys.m_Rows.f_GetLen(), ==, umint(2));
			DMibExpect(Keys.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1))(ETestFlag_Aggregated);
			DMibExpect(Keys.m_Rows[1].m_Values[0].f_GetAsType<int64>(), ==, int64(2))(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildBeforeDropOfRedeclaredColumn(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_RebuildDropRedeclareV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.f_ExecuteRaw(NStr::CStr("INSERT INTO rebuild_drop_redeclare (id, label) VALUES (1, NULL), (2, 'stale')"));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_RebuildDropRedeclareV2SchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("A rebuild before the drop keeps the dropped column's definition") -> NConcurrency::TCFuture<void>
		{
			CSqlRawResult Labels = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT label FROM rebuild_drop_redeclare WHERE id = 1"));
			DMibAssert(Labels.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Labels.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, NStr::CStr("fresh"))(ETestFlag_Aggregated);

			auto NullResult = co_await Version2Database.f_ExecuteRaw(NStr::CStr("UPDATE rebuild_drop_redeclare SET label = NULL WHERE id = 1")).f_Wrap();
			DMibExpect(bool(NullResult), ==, false)(ETestFlag_Aggregated);

			auto StaleResult = co_await Version2Database.f_ExecuteRaw(NStr::CStr("UPDATE rebuild_drop_redeclare SET label = 'stale' WHERE id = 1")).f_Wrap();
			DMibExpect(bool(StaleResult), ==, false)(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildBeforeDropOfOmittedColumn(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_RebuildOmittedDropV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.f_ExecuteRaw(NStr::CStr("INSERT INTO rebuild_omitted_drop (id, payload) VALUES (1, 'first'), (2, NULL)"));
		}

		CSqlDatabaseClient Version3Database(_fCreateBackend(&gc_RebuildOmittedDropV3SchemaVersions));
		co_await Version3Database.f_Open();
		auto ApplyResult = co_await Version3Database.f_ApplySchema().f_Wrap();
		if (!ApplyResult)
			DMibExpect(ApplyResult.f_GetExceptionStr(), ==, NStr::CStr());
		DMibAssert(bool(ApplyResult), ==, true);

		DMibTestCategory("A rebuild keeps a column that the previous version leaves out until the migration drops it") -> NConcurrency::TCFuture<void>
		{
			CSqlRawResult Summaries = co_await Version3Database.f_QueryRaw(NStr::CStr("SELECT summary FROM rebuild_omitted_drop WHERE id = 1"));
			DMibAssert(Summaries.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Summaries.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, NStr::CStr("first"))(ETestFlag_Aggregated);

			auto PayloadResult = co_await Version3Database.f_QueryRaw(NStr::CStr("SELECT payload FROM rebuild_omitted_drop")).f_Wrap();
			DMibExpect(bool(PayloadResult), ==, false)(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildBeforeDropOfOmittedColumnAfterRename(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_RebuildOmittedDropV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.f_ExecuteRaw(NStr::CStr("INSERT INTO rebuild_omitted_drop (id, payload) VALUES (1, 'first'), (2, NULL)"));
		}

		CSqlDatabaseClient Version3Database(_fCreateBackend(&gc_RebuildOmittedDropMovedV3SchemaVersions));
		co_await Version3Database.f_Open();
		auto ApplyResult = co_await Version3Database.f_ApplySchema().f_Wrap();
		if (!ApplyResult)
			DMibExpect(ApplyResult.f_GetExceptionStr(), ==, NStr::CStr());
		DMibAssert(bool(ApplyResult), ==, true);

		DMibTestCategory("A rebuild keeps a column that the previous version leaves out until the migration drops it under the table's new name") -> NConcurrency::TCFuture<void>
		{
			CSqlRawResult Summaries = co_await Version3Database.f_QueryRaw(NStr::CStr("SELECT summary FROM rebuild_omitted_drop_moved WHERE id = 1"));
			DMibAssert(Summaries.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Summaries.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, NStr::CStr("first"))(ETestFlag_Aggregated);

			auto PayloadResult = co_await Version3Database.f_QueryRaw(NStr::CStr("SELECT payload FROM rebuild_omitted_drop_moved")).f_Wrap();
			DMibExpect(bool(PayloadResult), ==, false)(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropOmittedColumnWithChangedCheck(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_DropOmittedCheckV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.f_ExecuteRaw(NStr::CStr("INSERT INTO drop_omitted_check (name, note) VALUES ('first-name', 'note')"));
		}

		CSqlDatabaseClient Version3Database(_fCreateBackend(&gc_DropOmittedCheckV3SchemaVersions));
		co_await Version3Database.f_Open();
		auto ApplyResult = co_await Version3Database.f_ApplySchema().f_Wrap();
		if (!ApplyResult)
			DMibExpect(ApplyResult.f_GetExceptionStr(), ==, NStr::CStr());
		DMibAssert(bool(ApplyResult), ==, true);

		DMibTestCategory("A drop of a column that the previous version leaves out applies the target's CHECK") -> NConcurrency::TCFuture<void>
		{
			auto ShortResult = co_await Version3Database.template f_Insert<gc_InsertDropOmittedCheckV3>(NStr::CStr("abc")).f_Wrap();
			DMibExpect(bool(ShortResult), ==, false)(ETestFlag_Aggregated);

			co_await Version3Database.template f_Insert<gc_InsertDropOmittedCheckV3>(NStr::CStr("abcd"));

			CSqlRawResult Names = co_await Version3Database.f_QueryRaw(NStr::CStr("SELECT name FROM drop_omitted_check ORDER BY id"));
			DMibAssert(Names.m_Rows.f_GetLen(), ==, umint(2));
			DMibExpect(Names.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, NStr::CStr("first-name"))(ETestFlag_Aggregated);

			auto NoteResult = co_await Version3Database.f_QueryRaw(NStr::CStr("SELECT note FROM drop_omitted_check")).f_Wrap();
			DMibExpect(bool(NoteResult), ==, false)(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropColumnMigration(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_RebuildVersion1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			CRebuildVersion1Row Row;
			Row.m_Token = "drop-column-token";
			Row.m_LegacyValue = "legacy-value";
			co_await Version1Database.f_Insert(gc_RebuildVersion1Table, fg_Move(Row));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_DropColumnSchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		auto Rows = Version2Database.template f_Query<gc_SelectRebuildVersion2ByToken>(NStr::CStr("drop-column-token"));
		umint nRows = 0;

		for (auto iBatch = co_await fg_Move(Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
		{
			for (auto const &pRow : *iBatch)
			{
				++nRows;
				DMibExpect(pRow->m_Data.m_Token, ==, NStr::CStr("drop-column-token"))(ETestFlag_Aggregated);
			}
		}

		DMibExpect(nRows, ==, umint(1));

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropColumnKeepsUndeclaredColumn(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_RebuildVersion1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			CRebuildVersion1Row Row;
			Row.m_Token = "drop-column-undeclared-token";
			Row.m_LegacyValue = "legacy-value";
			co_await Version1Database.f_Insert(gc_RebuildVersion1Table, fg_Move(Row));

			co_await Version1Database.f_QueryRaw(NStr::CStr("ALTER TABLE rebuild_test ADD COLUMN undeclared_value TEXT"));
			co_await Version1Database.f_QueryRaw(NStr::CStr("UPDATE rebuild_test SET undeclared_value = 'undeclared-kept'"));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_DropColumnSchemaVersions));
		co_await Version2Database.f_Open();

		// The SQLite column drop rebuilds from the declaration and would also erase undeclared data.
		auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
		if (!ApplyResult)
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("undeclared_value") >= aint(0), ==, true)(ETestFlag_Aggregated);

		auto UndeclaredResult = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT undeclared_value FROM rebuild_test")).f_Wrap();
		DMibExpect(bool(UndeclaredResult), ==, true);
		if (UndeclaredResult)
		{
			DMibExpect(UndeclaredResult->m_Rows.f_GetLen(), ==, umint(1));
			if (UndeclaredResult->m_Rows.f_GetLen() == 1)
				DMibExpect(UndeclaredResult->m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, NStr::CStr("undeclared-kept"));
		}

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropColumnKeepsLaterDroppedColumn(FCreateBackend _fCreateBackend)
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
		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_DropLaterSchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		CSqlRawResult Rows = co_await Version2Database.f_QueryRaw(NStr::CStr("SELECT kept FROM drop_later"));
		DMibAssert(Rows.m_Rows.f_GetLen(), ==, umint(1));
		DMibExpect(Rows.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, NStr::CStr("second-value"));

		co_return {};
	}
}
