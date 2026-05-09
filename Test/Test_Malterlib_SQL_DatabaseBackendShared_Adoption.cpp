// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Test_Malterlib_SQL_DatabaseBackendShared.h"
#include "Test_Malterlib_SQL_DatabaseBackendShared_MigrationSchemas.h"

namespace NMib::NSQL::NTest::NDatabaseBackend
{
	constexpr auto gc_GenColOrdinaryTable = fg_SqlTable<CGenColV1Row>
		(
			NStr::gc_Str<"gen_col_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CGenColV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CGenColV1Row::m_Value)
				, fg_SqlColumn(NStr::gc_Str<"value_lower">, &CGenColV1Row::m_ValueLower)
			)
		)
	;
	constexpr auto gc_GenColOrdinarySchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"gen_col_ordinary_0001">
			, fg_SqlDatabase(NStr::gc_Str<"gen_col_ordinary_database">, gc_GenColOrdinaryTable)
		)
	;
	constexpr auto gc_GenColOrdinarySchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_GenColOrdinarySchemaVersion));

	// Version 2 would generate value_lower without folding case. Replaying the unique index would then allow values that differ only in case.
	constexpr auto gc_GenColValueOptions = fg_SqlColumnOptions
		(
			ESqlColumnFlag::mc_None
			, NStr::gc_Str<"">
			,
			{
				{
					.m_pBackendID = &NStr::gc_Str<"sqlite">.m_Str
					, .m_pGeneratedSql = &NStr::gc_Str<"value">.m_Str
				}
				,
				{
					.m_pBackendID = &NStr::gc_Str<"postgres">.m_Str
					, .m_pGeneratedSql = &NStr::gc_Str<"value">.m_Str
				}
			}
		)
	;
	constexpr auto gc_GenColExpressionTable = fg_SqlTable<CGenColV1Row>
		(
			NStr::gc_Str<"gen_col_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CGenColV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CGenColV1Row::m_Value)
				, fg_SqlColumn(NStr::gc_Str<"value_lower">, &CGenColV1Row::m_ValueLower, gc_GenColValueOptions)
			)
		)
	;
	constexpr auto gc_GenColExpressionSchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"gen_col_expression_0002">
			, fg_SqlDatabase(NStr::gc_Str<"gen_col_database">, gc_GenColExpressionTable)
		)
	;
	constexpr auto gc_GenColExpressionSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_GenColV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_GenColExpressionSchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"gen_col_test">))
		)
	;

	struct CIndexRetypeV1Row
	{
		int64 m_ID = 0;
		int64 m_Code = 0;
	};

	struct CIndexRetypeV2Row
	{
		int64 m_ID = 0;
		NStr::CStr m_Code;
	};

	// The new text index would treat 1 and 01 as distinct. The existing integer index under the same name treats them as equal.
	constexpr auto gc_IndexRetypeV1Table = fg_SqlTable<CIndexRetypeV1Row>
		(
			NStr::gc_Str<"index_retype">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CIndexRetypeV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"code">, &CIndexRetypeV1Row::m_Code))
		)
	;
	constexpr auto gc_IndexRetypeV2Table = fg_SqlTable<CIndexRetypeV2Row>
		(
			NStr::gc_Str<"index_retype">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CIndexRetypeV2Row::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"code">, &CIndexRetypeV2Row::m_Code))
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"index_retype_code">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"code">))
		)
	;
	constexpr auto gc_IndexRetypeV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"index_retype_0001">, fg_SqlDatabase(NStr::gc_Str<"index_retype_database">, gc_IndexRetypeV1Table));
	constexpr auto gc_IndexRetypeV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"index_retype_0002">, fg_SqlDatabase(NStr::gc_Str<"index_retype_database">, gc_IndexRetypeV2Table));
	constexpr auto gc_IndexRetypeV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_IndexRetypeV1SchemaVersion));
	constexpr auto gc_IndexRetypeSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_IndexRetypeV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_IndexRetypeV2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"index_retype">))
		)
	;

	// Version 2 declares value_lower as an ordinary column. If the rebuild were allowed, callers could supply mixed-case values and defeat
	// the existing index's uniqueness rule for lowercase values.
	constexpr auto gc_GenColMadeOrdinaryTable = fg_SqlTable<CGenColV1Row>
		(
			NStr::gc_Str<"gen_col_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CGenColV1Row::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CGenColV1Row::m_Value)
				, fg_SqlColumn(NStr::gc_Str<"value_lower">, &CGenColV1Row::m_ValueLower)
			)
		)
	;
	constexpr auto gc_GenColMadeOrdinarySchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"gen_col_made_ordinary_0002">
			, fg_SqlDatabase(NStr::gc_Str<"gen_col_database">, gc_GenColMadeOrdinaryTable)
		)
	;
	constexpr auto gc_GenColMadeOrdinarySchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_GenColV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_GenColMadeOrdinarySchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"gen_col_test">))
		)
	;

	struct CAdoptConstraintRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Code;
	};

	constexpr auto gc_AdoptConstraintV1Table = fg_SqlTable<CAdoptConstraintRow>
		(
			NStr::gc_Str<"adopt_constraint">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptConstraintRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CAdoptConstraintRow::m_Code)
			)
		)
	;

	constexpr auto gc_AdoptConstraintV2Table = fg_SqlTable<CAdoptConstraintRow>
		(
			NStr::gc_Str<"adopt_constraint">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptConstraintRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CAdoptConstraintRow::m_Code)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlUnique(NStr::gc_Str<"adopt_constraint_code_key">, NStr::gc_Str<"code">))
		)
	;

	constexpr auto gc_InsertAdoptConstraintV1 = fg_SqlPreparedInsert(gc_AdoptConstraintV1Table);
	constexpr auto gc_InsertAdoptConstraintV2 = fg_SqlPreparedInsert(gc_AdoptConstraintV2Table);

	constexpr auto gc_AdoptConstraintV1Database = fg_SqlDatabase(NStr::gc_Str<"adopt_constraint_database">, gc_AdoptConstraintV1Table);
	constexpr auto gc_AdoptConstraintV2Database = fg_SqlDatabase(NStr::gc_Str<"adopt_constraint_database">, gc_AdoptConstraintV2Table);
	constexpr auto gc_AdoptConstraintV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"adopt_constraint_0001">, gc_AdoptConstraintV1Database);
	constexpr auto gc_AdoptConstraintV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"adopt_constraint_0002">, gc_AdoptConstraintV2Database);
	constexpr auto gc_AdoptConstraintV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptConstraintV1SchemaVersion));
	constexpr auto gc_AdoptConstraintV2SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptConstraintV2SchemaVersion));

	constexpr auto gc_AdoptColumnConstraintTable = fg_SqlTable<CAdoptConstraintRow>
		(
			NStr::gc_Str<"adopt_constraint">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptConstraintRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CAdoptConstraintRow::m_Code, ESqlColumnFlag::mc_Unique)
			)
		)
	;
	constexpr auto gc_InsertAdoptColumnConstraint = fg_SqlPreparedInsert(gc_AdoptColumnConstraintTable);
	constexpr auto gc_AdoptColumnConstraintDatabase = fg_SqlDatabase(NStr::gc_Str<"adopt_constraint_database">, gc_AdoptColumnConstraintTable);
	constexpr auto gc_AdoptColumnConstraintSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"adopt_column_constraint_0001">, gc_AdoptColumnConstraintDatabase);
	constexpr auto gc_AdoptColumnConstraintSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptColumnConstraintSchemaVersion));

	constexpr auto gc_InsertAdopt = fg_SqlPreparedInsert(gc_AdoptTable);

	struct CAdoptForeignKeyParentRow
	{
		int64 m_TenantID = 0;
		int64 m_ID = 0;
	};

	struct CAdoptForeignKeyChildRow
	{
		int64 m_ID = 0;
		int64 m_TenantID = 0;
		NStorage::TCOptional<int64> m_ParentID;
	};

	constexpr auto gc_AdoptForeignKeyParentTable = fg_SqlTable<CAdoptForeignKeyParentRow>
		(
			NStr::gc_Str<"adopt_fk_parent">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"tenant_id">, &CAdoptForeignKeyParentRow::m_TenantID), fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptForeignKeyParentRow::m_ID))
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlPrimaryKey(NStr::gc_Str<"adopt_fk_parent_pk">, NStr::gc_Str<"tenant_id">, NStr::gc_Str<"id">))
		)
	;

	constexpr auto gc_AdoptForeignKeyChildTable = fg_SqlTable<CAdoptForeignKeyChildRow>
		(
			NStr::gc_Str<"adopt_fk_child">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptForeignKeyChildRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(NStr::gc_Str<"tenant_id">, &CAdoptForeignKeyChildRow::m_TenantID)
				, fg_SqlColumn(NStr::gc_Str<"parent_id">, &CAdoptForeignKeyChildRow::m_ParentID)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints
			(
				fg_SqlForeignKey
				(
					NStr::gc_Str<"adopt_fk_child_parent_fk">
					, fg_SqlColumnNames(NStr::gc_Str<"tenant_id">, NStr::gc_Str<"parent_id">)
					, fg_SqlReferences(NStr::gc_Str<"adopt_fk_parent">, NStr::gc_Str<"tenant_id">, NStr::gc_Str<"id">)
					, ESqlForeignKeyAction::mc_SetNull
				)
			)
		)
	;

	constexpr auto gc_AdoptForeignKeyDatabase = fg_SqlDatabase(NStr::gc_Str<"adopt_fk_database">, gc_AdoptForeignKeyParentTable, gc_AdoptForeignKeyChildTable);
	constexpr auto gc_AdoptForeignKeySchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"adopt_fk_0001">, gc_AdoptForeignKeyDatabase);
	constexpr auto gc_AdoptForeignKeySchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptForeignKeySchemaVersion));

	// The first version tracks the child, whose foreign key references a parent that only the second version declares.
	constexpr auto gc_AdoptForeignKeyParentLaterV1SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"adopt_fk_parent_later_0001">
			, fg_SqlDatabase(NStr::gc_Str<"adopt_fk_database">, gc_AdoptForeignKeyChildTable)
		)
	;
	constexpr auto gc_AdoptForeignKeyParentLaterV2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"adopt_fk_parent_later_0002">, gc_AdoptForeignKeyDatabase);
	constexpr auto gc_AdoptForeignKeyParentLaterV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptForeignKeyParentLaterV1SchemaVersion));
	constexpr auto gc_AdoptForeignKeyParentLaterSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_AdoptForeignKeyParentLaterV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_AdoptForeignKeyParentLaterV2SchemaVersion)
		)
	;

	constexpr auto gc_AdoptLaterMarkerTable = fg_SqlTable<CAdoptRow>
		(
			NStr::gc_Str<"adopt_later_marker">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CAdoptRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CAdoptRow::m_Value)
			)
		)
	;

	// The live table needs adoption even though an earlier version of the schema has already been applied.
	constexpr auto gc_AdoptLaterV1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"adopt_later_0001">, fg_SqlDatabase(NStr::gc_Str<"adopt_database">, gc_AdoptLaterMarkerTable));
	constexpr auto gc_AdoptLaterV2SchemaVersion = fg_SqlSchemaVersion
		(
			NStr::gc_Str<"adopt_later_0002">
			, fg_SqlDatabase(NStr::gc_Str<"adopt_database">, gc_AdoptLaterMarkerTable, gc_AdoptTable)
		)
	;
	constexpr auto gc_AdoptLaterV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptLaterV1SchemaVersion));
	constexpr auto gc_AdoptLaterSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptLaterV1SchemaVersion), fg_SqlSchemaMigration(gc_AdoptLaterV2SchemaVersion));

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseAdoptExistingColumnConstraint(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_AdoptConstraintV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.template f_Insert<gc_InsertAdoptConstraintV1>(NStr::CStr("dup"));

			co_await Version1Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
		}

		CSqlDatabaseClient AdoptingDatabase(_fCreateBackend(&gc_AdoptColumnConstraintSchemaVersions));
		co_await AdoptingDatabase.f_Open();
		co_await AdoptingDatabase.f_ApplySchema();

		DMibTestCategory("Adopted table enforces a column constraint") -> NConcurrency::TCFuture<void>
		{
			co_await AdoptingDatabase.template f_Insert<gc_InsertAdoptColumnConstraint>(NStr::CStr("unique-column-code"));

			auto DuplicateResult = co_await AdoptingDatabase.template f_Insert<gc_InsertAdoptColumnConstraint>(NStr::CStr("dup")).f_Wrap();
			DMibExpect(bool(DuplicateResult), ==, false);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseAdoptExistingTableConstraint(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_AdoptConstraintV1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.template f_Insert<gc_InsertAdoptConstraintV1>(NStr::CStr("dup"));

			co_await Version1Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_AdoptConstraintV2SchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("Adopted table enforces the declared constraint") -> NConcurrency::TCFuture<void>
		{
			co_await Version2Database.template f_Insert<gc_InsertAdoptConstraintV2>(NStr::CStr("unique-code"));

			auto DuplicateResult = co_await Version2Database.template f_Insert<gc_InsertAdoptConstraintV2>(NStr::CStr("dup")).f_Wrap();
			DMibExpect(bool(DuplicateResult), ==, false)(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseAdoptUntrackedExistingTable(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Database(_fCreateBackend(&gc_AdoptSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			co_await Database.template f_Insert<gc_InsertAdopt>(NStr::CStr("seed"));

			co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
		}

		CSqlDatabaseClient Database(_fCreateBackend(&gc_AdoptSchemaVersions));
		co_await Database.f_Open();
		co_await Database.f_ApplySchema();

		DMibTestCategory("Existing untracked table is adopted, not recreated") -> NConcurrency::TCFuture<void>
		{
			auto AdoptedCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM adopt_existing"));
			DMibExpect(AdoptedCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1))(ETestFlag_Aggregated);

			co_await Database.template f_Insert<gc_InsertAdopt>(NStr::CStr("after-adoption"));

			auto FinalCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM adopt_existing"));
			DMibExpect(FinalCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2))(ETestFlag_Aggregated);

			co_return {};
		};

		DMibTestCategory("Adoption rejects a column the schema does not declare") -> NConcurrency::TCFuture<void>
		{
			co_await Database.f_ExecuteRaw(NStr::CStr("ALTER TABLE adopt_existing ADD COLUMN extra_data TEXT"));
			co_await Database.f_ExecuteRaw(NStr::CStr("UPDATE adopt_existing SET extra_data = 'kept'"));
			co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));

			CSqlDatabaseClient ReadoptingDatabase(_fCreateBackend(&gc_AdoptSchemaVersions));
			co_await ReadoptingDatabase.f_Open();
			auto ApplySchemaResult = co_await ReadoptingDatabase.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplySchemaResult), ==, false)(ETestFlag_Aggregated);

			auto KeptCount = co_await ReadoptingDatabase.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM adopt_existing WHERE extra_data = 'kept'"));
			DMibExpect(KeptCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2))(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseAdoptRejectsUndeclaredConstraints(FCreateBackend _fCreateBackend)
	{
		struct CAdoptionCase
		{
			ch8 const *m_pName;
			ch8 const *m_pCreateSql;
			ch8 const *m_pExtraSql;        // Run this SQL after creating the table if the pointer is non-null.
			ch8 const *m_pExpectedInError; // A null pointer means adoption should succeed. Otherwise the error must contain this text.
		};

		static constexpr CAdoptionCase c_Cases[] =
			{
				{
					"Unique constraint"
					, "CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, value TEXT NOT NULL, CONSTRAINT adopt_extra_unique UNIQUE (value))"
					, nullptr
					, "UNIQUE (value)"
				}
				, {"Column check constraint", "CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, value TEXT NOT NULL CHECK (value <> 'forbidden'))", nullptr, "forbidden"}
				,
				{
					"Named table check constraint"
					, "CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, value TEXT NOT NULL, CONSTRAINT adopt_extra_check CHECK (length(value) > 0))"
					, nullptr
					, "adopt_extra_check"
				}
				,
				{
					"Foreign key"
					, "CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, value TEXT NOT NULL REFERENCES adopt_parent_codes (code))"
					, nullptr
					, "adopt_parent_codes"
				}
				, {"Primary key on another column", "CREATE TABLE adopt_existing (id INTEGER NOT NULL, value TEXT NOT NULL PRIMARY KEY)", nullptr, "PRIMARY KEY"}
				, {"Column default", "CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, value TEXT NOT NULL DEFAULT 'queued')", nullptr, "'queued'"}
				,
				{
					"Separately created unique index survives adoption"
					, "CREATE TABLE adopt_existing (id INTEGER PRIMARY KEY, value TEXT NOT NULL)"
					, "CREATE UNIQUE INDEX adopt_value_unique ON adopt_existing (value)"
					, nullptr
				}
			}
		;

		for (bool bLaterVersion : {false, true})
		{
			DMibTestPath(bLaterVersion ? "Later version" : "Initial version");

			auto const *pSetupVersions = bLaterVersion ? static_cast<ICSqlSchemaVersions const *>(&gc_AdoptLaterV1SchemaVersions) : &gc_AdoptSchemaVersions;
			auto const *pAdoptingVersions = bLaterVersion ? static_cast<ICSqlSchemaVersions const *>(&gc_AdoptLaterSchemaVersions) : &gc_AdoptSchemaVersions;

			for (auto const &Case : c_Cases)
			{
				DMibTestPath(NStr::CStr(Case.m_pName));

				{
					CSqlDatabaseClient Database(_fCreateBackend(pSetupVersions));
					co_await Database.f_Open();
					co_await Database.f_ApplySchema();

					co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE IF EXISTS adopt_existing"));
					co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE IF EXISTS adopt_parent_codes"));
					co_await Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE adopt_parent_codes (code TEXT PRIMARY KEY)"));
					co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_parent_codes (code) VALUES ('seed')"));
					co_await Database.f_ExecuteRaw(NStr::CStr(Case.m_pCreateSql));
					if (Case.m_pExtraSql)
						co_await Database.f_ExecuteRaw(NStr::CStr(Case.m_pExtraSql));
					co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_existing (id, value) VALUES (1, 'seed')"));
					if (!bLaterVersion)
						co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
				}

				CSqlDatabaseClient Database(_fCreateBackend(pAdoptingVersions));
				co_await Database.f_Open();

				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				if (Case.m_pExpectedInError)
				{
					DMibExpect(bool(ApplyResult), ==, false);
					if (!ApplyResult)
					{
						NStr::CStr Error = ApplyResult.f_GetExceptionStr();
						DMibExpect(Error.f_Find("does not declare") >= aint(0), ==, true);
						DMibExpect(Error.f_Find(Case.m_pExpectedInError) >= aint(0), ==, true);
					}
				}
				else
				{
					DMibExpect(bool(ApplyResult), ==, true);

					auto DuplicateResult = co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_existing (id, value) VALUES (2, 'seed')")).f_Wrap();
					DMibExpect(bool(DuplicateResult), ==, false);
				}

				auto Count = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM adopt_existing"));
				DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

				co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE adopt_existing"));
				co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE IF EXISTS adopt_later_marker"));
				co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
			}
		}

		DMibTestCategory("NOT NULL on a column the schema declares nullable") -> NConcurrency::TCFuture<void>
		{
			{
				CSqlDatabaseClient Database(_fCreateBackend(&gc_AdoptNullableSchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE adopt_nullable"));
				co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_nullable_parent (code) VALUES ('seed')"));
				co_await Database.f_ExecuteRaw
					(
						NStr::CStr("CREATE TABLE adopt_nullable (id INTEGER PRIMARY KEY, code TEXT NOT NULL, parent_code TEXT NOT NULL REFERENCES adopt_nullable_parent (code))")
					)
				;
				co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_nullable (id, code, parent_code) VALUES (1, 'live-code', 'seed')"));
				co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
			}

			CSqlDatabaseClient Database(_fCreateBackend(&gc_AdoptNullableSchemaVersions));
			co_await Database.f_Open();

			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
			{
				NStr::CStr Error = ApplyResult.f_GetExceptionStr();
				DMibExpect(Error.f_Find("NOT NULL") >= aint(0), ==, true);
				DMibExpect(Error.f_Find("'code'") >= aint(0), ==, true);
			}

			auto NullResult = co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_nullable (id, code, parent_code) VALUES (2, NULL, 'seed')")).f_Wrap();
			DMibExpect(bool(NullResult), ==, false);

			co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE adopt_nullable"));
			co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE adopt_nullable_parent"));
			co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));

			co_return {};
		};

		DMibTestCategory("Stored column the schema declares as generated") -> NConcurrency::TCFuture<void>
		{
			{
				CSqlDatabaseClient Database(_fCreateBackend(&gc_GenColV1SchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE gen_col_test"));
				co_await Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE gen_col_test (id INTEGER PRIMARY KEY, value TEXT NOT NULL, value_lower TEXT)"));
				co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO gen_col_test (id, value, value_lower) VALUES (1, 'ABC', 'stored')"));
				co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
			}

			CSqlDatabaseClient Database(_fCreateBackend(&gc_GenColV1SchemaVersions));
			co_await Database.f_Open();

			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("declares as generated") >= aint(0), ==, true);

			auto StoredCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM gen_col_test WHERE value_lower = 'stored'"));
			DMibExpect(StoredCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE gen_col_test"));
			co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));

			co_return {};
		};

		DMibTestCategory("Generated column made ordinary under a kept unique index") -> NConcurrency::TCFuture<void>
		{
			{
				CSqlDatabaseClient Database(_fCreateBackend(&gc_GenColV1SchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE IF EXISTS gen_col_test"));
				co_await Database.f_ApplySchema();
				co_await Database.f_ExecuteRaw(NStr::CStr("CREATE UNIQUE INDEX gen_col_test_value_lower ON gen_col_test (value_lower)"));
				co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO gen_col_test (value) VALUES ('Alice')"));
			}

			CSqlDatabaseClient Database(_fCreateBackend(&gc_GenColMadeOrdinarySchemaVersions));
			co_await Database.f_Open();

			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("source of values") >= aint(0), ==, true);

			auto DuplicateResult = co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO gen_col_test (value) VALUES ('alice')")).f_Wrap();
			DMibExpect(bool(DuplicateResult), ==, false);

			co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE gen_col_test"));
			co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));

			co_return {};
		};

		DMibTestCategory("Declared index that replaces an undeclared unique index keeps how its columns compare") -> NConcurrency::TCFuture<void>
		{
			{
				CSqlDatabaseClient Database(_fCreateBackend(&gc_IndexRetypeV1SchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE IF EXISTS index_retype"));
				co_await Database.f_ApplySchema();
				co_await Database.f_ExecuteRaw(NStr::CStr("CREATE UNIQUE INDEX index_retype_code ON index_retype (code)"));
				co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO index_retype (id, code) VALUES (1, 1)"));
			}

			CSqlDatabaseClient Database(_fCreateBackend(&gc_IndexRetypeSchemaVersions));
			co_await Database.f_Open();

			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("could change which values count as duplicates") >= aint(0), ==, true);

			auto DuplicateResult = co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO index_retype (id, code) VALUES (2, 1)")).f_Wrap();
			DMibExpect(bool(DuplicateResult), ==, false);

			co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE index_retype"));
			co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));

			co_return {};
		};

		DMibTestCategory("Generated column expression change under a kept unique index") -> NConcurrency::TCFuture<void>
		{
			{
				CSqlDatabaseClient Database(_fCreateBackend(&gc_GenColV1SchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE IF EXISTS gen_col_test"));
				co_await Database.f_ApplySchema();
				co_await Database.f_ExecuteRaw(NStr::CStr("CREATE UNIQUE INDEX gen_col_test_value_lower ON gen_col_test (value_lower)"));
				co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO gen_col_test (value) VALUES ('Alice')"));
			}

			CSqlDatabaseClient Database(_fCreateBackend(&gc_GenColExpressionSchemaVersions));
			co_await Database.f_Open();

			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("source of values") >= aint(0), ==, true);

			auto DuplicateResult = co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO gen_col_test (value) VALUES ('alice')")).f_Wrap();
			DMibExpect(bool(DuplicateResult), ==, false);

			co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE gen_col_test"));
			co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));

			co_return {};
		};

		DMibTestCategory("Generated column the schema declares as ordinary") -> NConcurrency::TCFuture<void>
		{
			{
				CSqlDatabaseClient Database(_fCreateBackend(&gc_GenColOrdinarySchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE gen_col_test"));
				co_await Database.f_ExecuteRaw
					(
						NStr::CStr("CREATE TABLE gen_col_test (id INTEGER PRIMARY KEY, value TEXT NOT NULL, value_lower TEXT GENERATED ALWAYS AS (lower(value)) STORED)")
					)
				;
				co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO gen_col_test (id, value) VALUES (1, 'ABC')"));
				co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
			}

			CSqlDatabaseClient Database(_fCreateBackend(&gc_GenColOrdinarySchemaVersions));
			co_await Database.f_Open();

			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("declares as ordinary") >= aint(0), ==, true);

			co_await Database.f_ExecuteRaw(NStr::CStr("UPDATE gen_col_test SET value = 'XYZ' WHERE id = 1"));
			auto ValueLower = co_await Database.f_QueryRaw(NStr::CStr("SELECT value_lower AS value FROM gen_col_test WHERE id = 1"));
			DMibAssert(ValueLower.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(ValueLower.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, NStr::CStr("xyz"));

			co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE gen_col_test"));
			co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));

			co_return {};
		};

		DMibTestCategory("Generated column whose expression differs from the declared one") -> NConcurrency::TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pName;
				ch8 const *m_pGeneratedSql;
				ch8 const *m_pExpectedValueLower;
				bool m_bAdopted;
			};

			static constexpr CCase c_Cases[] =
				{
					{"Same expression spelled differently", "LOWER( value )", "abc", true}
					, {"Different expression", "upper(value)", "ABC", false}
				}
			;

			for (auto const &Case : c_Cases)
			{
				DMibTestPath(NStr::CStr(Case.m_pName));

				{
					CSqlDatabaseClient Database(_fCreateBackend(&gc_GenColV1SchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ApplySchema();

					co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE gen_col_test"));
					co_await Database.f_ExecuteRaw
						(
							NStr::CStr::CFormat("CREATE TABLE gen_col_test (id INTEGER PRIMARY KEY, value TEXT NOT NULL, value_lower TEXT GENERATED ALWAYS AS ({}) STORED)")
							<< Case.m_pGeneratedSql
						)
					;
					co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO gen_col_test (id, value) VALUES (1, 'ABC')"));
					co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
				}

				CSqlDatabaseClient Database(_fCreateBackend(&gc_GenColV1SchemaVersions));
				co_await Database.f_Open();

				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, Case.m_bAdopted);
				if (!ApplyResult && !Case.m_bAdopted)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("generates column 'value_lower'") >= aint(0), ==, true);

				auto ValueLower = co_await Database.f_QueryRaw(NStr::CStr("SELECT value_lower AS value FROM gen_col_test WHERE id = 1"));
				DMibAssert(ValueLower.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(ValueLower.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, NStr::CStr(Case.m_pExpectedValueLower));

				co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE gen_col_test"));
				co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
			}

			co_return {};
		};

		DMibTestCategory("Foreign key whose actions differ from the declared one") -> NConcurrency::TCFuture<void>
		{
			// The fixture's live foreign key cascades deletes, but the declaration uses the default action.
			{
				CSqlDatabaseClient Database(_fCreateBackend(&gc_AdoptNullableSchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE adopt_nullable"));
				co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_nullable_parent (code) VALUES ('seed')"));
				co_await Database.f_ExecuteRaw
					(
						NStr::CStr
						(
							"CREATE TABLE adopt_nullable (id INTEGER PRIMARY KEY, code TEXT, parent_code TEXT NOT NULL, "
							"CONSTRAINT adopt_nullable_parent_fk FOREIGN KEY (parent_code) REFERENCES adopt_nullable_parent (code) ON DELETE CASCADE)"
						)
					)
				;
				co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_nullable (id, code, parent_code) VALUES (1, 'live-code', 'seed')"));
				co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
			}

			CSqlDatabaseClient Database(_fCreateBackend(&gc_AdoptNullableSchemaVersions));
			co_await Database.f_Open();

			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
			{
				NStr::CStr Error = ApplyResult.f_GetExceptionStr();
				DMibExpect(Error.f_Find("does not declare") >= aint(0), ==, true);
				DMibExpect(Error.f_Find("CASCADE") >= aint(0), ==, true);
			}

			co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM adopt_nullable_parent WHERE code = 'seed'"));
			auto Count = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM adopt_nullable"));
			DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

			co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE adopt_nullable"));
			co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE adopt_nullable_parent"));
			co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseAdoptKeepsForeignKeyBehavior(FCreateBackend _fCreateBackend, bool _bDeleteSetColumns)
	{
		struct CAdoptionCase
		{
			ch8 const *m_pName;
			ch8 const *m_pClauses;         // Append these clauses to ON DELETE SET NULL.
			ch8 const *m_pExpectedInError; // A null pointer means adoption should succeed. Otherwise the error must contain this text.
			bool m_bDeleteSetColumns;      // Only PostgreSQL can list columns for ON DELETE SET NULL.
		};

		static constexpr CAdoptionCase c_Cases[] =
			{
				{"Declared foreign key", "", nullptr, false}
				, {"Deferred foreign key", " DEFERRABLE INITIALLY DEFERRED", "DEFERRABLE INITIALLY DEFERRED", false}
				, {"Delete sets some key columns", " (parent_id)", "SET NULL (parent_id)", true}
			}
		;

		for (auto const &Case : c_Cases)
		{
			if (Case.m_bDeleteSetColumns && !_bDeleteSetColumns)
				continue;

			DMibTestPath(NStr::CStr(Case.m_pName));

			{
				CSqlDatabaseClient Database(_fCreateBackend(&gc_AdoptForeignKeySchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE adopt_fk_child"));
				co_await Database.f_ExecuteRaw
					(
						NStr::CStr::CFormat
						(
							"CREATE TABLE adopt_fk_child (id INTEGER PRIMARY KEY, tenant_id INTEGER NOT NULL, parent_id INTEGER, "
							"FOREIGN KEY (tenant_id, parent_id) REFERENCES adopt_fk_parent (tenant_id, id) ON DELETE SET NULL{})"
						)
						<< Case.m_pClauses
					)
				;
				co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_fk_parent (tenant_id, id) VALUES (1, 1)"));
				co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_fk_child (id, tenant_id, parent_id) VALUES (1, 1, 1)"));
				co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
			}

			CSqlDatabaseClient Database(_fCreateBackend(&gc_AdoptForeignKeySchemaVersions));
			co_await Database.f_Open();

			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			if (Case.m_pExpectedInError)
			{
				DMibExpect(bool(ApplyResult), ==, false);
				if (!ApplyResult)
				{
					NStr::CStr Error = ApplyResult.f_GetExceptionStr();
					DMibExpect(Error.f_Find("does not declare") >= aint(0), ==, true);
					DMibExpect(Error.f_Find(Case.m_pExpectedInError) >= aint(0), ==, true);
				}
			}
			else
				DMibExpect(bool(ApplyResult), ==, true);

			auto Count = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM adopt_fk_child"));
			DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE adopt_fk_child"));
			co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE adopt_fk_parent"));
			co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
		}

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseAdoptParentKeepsTrackedChildForeignKey(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Database(_fCreateBackend(&gc_AdoptForeignKeySchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE adopt_fk_child"));
			co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
		}

		{
			CSqlDatabaseClient Database(_fCreateBackend(&gc_AdoptForeignKeyParentLaterV1SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();
		}

		CSqlDatabaseClient Database(_fCreateBackend(&gc_AdoptForeignKeyParentLaterSchemaVersions));
		co_await Database.f_Open();
		co_await Database.f_ApplySchema();

		co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_fk_parent (tenant_id, id) VALUES (1, 1)"));
		co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_fk_child (id, tenant_id, parent_id) VALUES (1, 1, 1)"));

		auto OrphanResult = co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_fk_child (id, tenant_id, parent_id) VALUES (2, 1, 2)")).f_Wrap();
		DMibExpect(bool(OrphanResult), ==, false);

		co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE adopt_fk_child"));
		co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE adopt_fk_parent"));
		co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRejectsViewNamedLikeTable(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Database(_fCreateBackend(&gc_AdoptSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ExecuteRaw(NStr::CStr("CREATE VIEW adopt_existing AS SELECT 1 AS id, 'seed' AS value"));
		}

		CSqlDatabaseClient Database(_fCreateBackend(&gc_AdoptSchemaVersions));
		co_await Database.f_Open();

		auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
		DMibExpect(bool(ApplyResult), ==, false);

		auto Rows = co_await Database.f_QueryRaw(NStr::CStr("SELECT value FROM adopt_existing"));
		DMibAssert(Rows.m_Rows.f_GetLen(), ==, umint(1));
		DMibExpect(Rows.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, NStr::CStr("seed"));

		co_await Database.f_ExecuteRaw(NStr::CStr("DROP VIEW adopt_existing"));

		co_return {};
	}
}
