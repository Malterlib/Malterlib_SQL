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
	constexpr auto gc_RebuildStringDefaultSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_AdoptStringDefaultSchemaVersion)
			, fg_SqlSchemaMigration(gc_AdoptStringDefaultV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"adopt_string_default">))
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

	// The first version to declare integer_keys must check the existing table even when the migration explicitly rebuilds it.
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

	constexpr auto gc_RawChangeAddSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RawChangeNarrowSchemaVersion)
			, fg_SqlSchemaMigration(gc_RawChangeV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"raw_change">))
		)
	;

	constexpr auto gc_RawChangeSameSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RawChangeV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RawChangeV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"raw_change">))
		)
	;

	constexpr auto gc_RawChangeReorderSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RawChangeV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RawChangeReorderedSchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"raw_change">))
		)
	;

	constexpr auto gc_RawChangeReplaceSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RawChangeV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RawChangeV2SchemaVersion, fg_SqlDropColumn(NStr::gc_Str<"raw_change">, NStr::gc_Str<"note">))
		)
	;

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

	struct CSQLiteDatabase_UntrackedObjects_Tests : public NMib::NTest::CTest
	{
		void f_DoTests();
	};

	void CSQLiteDatabase_UntrackedObjects_Tests::f_DoTests()
	{
		DMibTestSuite("SQLite rebuild keeps untracked triggers, views and foreign keys only when they keep their meaning") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pName;
				ICSqlSchemaVersions const *m_pVersion1; // Apply this schema before the setup SQL when the pointer is non-null.
				ICSqlSchemaVersions const *m_pSchemaVersions;
				ch8 const *m_rSetupSql[3];
				ch8 const *m_pAfterSql;                 // Run this SQL if schema application succeeds.
				ch8 const *m_pCheckSql;
				ch8 const *m_pExpectedValue;
				ch8 const *m_pExpectedError;            // A null pointer means schema application should succeed.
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
						, "may be used by view 'raw_change_distinct'"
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
						, "may be used by trigger 'rebuild_audit_insert'"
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
						, "may be used by trigger 'rebuild_audit_insert'"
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
						, "may be used by trigger 'rebuild_feed_insert'"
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
						, "may be used by view 'rebuild_plain_view'"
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
						, "may be used by view 'raw_change_natural'"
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
						, "may be used by view 'raw_change_first'"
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
						, "may be used by view 'raw_change_feed'"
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
						, "may be used by trigger 'raw_change_note'"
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
						, "may be used by trigger 'adopt_collation_guard'"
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
						, "may be used by trigger 'adopt_collation_guard'"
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
						, "has 'note TEXT NOT NULL DEFAULT 'pending'' with no matching definition for this rebuild"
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
						, "has 'note TEXT CHECK (note <> '')' with no matching definition for this rebuild"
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
						, "has 'status TEXT NOT NULL DEFAULT \"Pending\"' with no matching definition for this rebuild"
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
						, "has 'status TEXT NOT NULL DEFAULT Pending' with no matching definition for this rebuild"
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
						, "lacks '\"note\" TEXT' required by the rebuild"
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

		DMibTestSuite("SQLite rebuild refuses a virtual table that names the table") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRebuildVirtualTable.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Version1Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_RebuildVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			// Write the virtual table entry directly because the test build lacks a module that reads another table. SQLite can load the entry
			// without that module.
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
	}

	DMibTestRegister(CSQLiteDatabase_UntrackedObjects_Tests, Malterlib::SQL);
}
