// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Test_Malterlib_SQL_PostgresDatabase_Shared.h"
#include "Test_Malterlib_SQL_DatabaseBackendShared_MigrationSchemas.h"

using namespace NMib;
using namespace NMib::NContainer;
using namespace NMib::NConcurrency;
using namespace NMib::NSQL;
using namespace NMib::NSQL::NTest::NPostgres;
using namespace NMib::NStr;

namespace NMib::NSQL::NTest::NPostgresDatabase
{
	constexpr auto gc_AdoptSerialTable = fg_SqlTable<CFkRetargetParentRow>
		(
			gc_Str<"adopt_serial">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey))
		)
	;
	constexpr auto gc_AdoptSerialSchemaVersion = fg_SqlSchemaVersion(gc_Str<"adopt_serial_0001">, fg_SqlDatabase(gc_Str<"adopt_serial_database">, gc_AdoptSerialTable));
	constexpr auto gc_AdoptSerialSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptSerialSchemaVersion));

	constexpr auto gc_AdoptIdentityTable = fg_SqlTable<CFkRetargetParentRow>
		(
			gc_Str<"adopt_identity">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement))
		)
	;
	constexpr auto gc_AdoptIdentitySchemaVersion = fg_SqlSchemaVersion(gc_Str<"adopt_identity_0001">, fg_SqlDatabase(gc_Str<"adopt_identity_database">, gc_AdoptIdentityTable));
	constexpr auto gc_AdoptIdentitySchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptIdentitySchemaVersion));

	struct CAdoptCollationRow
	{
		int64 m_ID = 0;
		CStr m_Code;
		NStorage::TCOptional<bool> m_Featured;
		NStorage::TCOptional<CStr> m_State;
	};

	// Adoption refuses the live column when its nondefault collation differs from the declaration.
	constexpr auto gc_AdoptCollationTable = fg_SqlTable<CAdoptCollationRow>
		(
			gc_Str<"adopt_collation">
			, fg_SqlColumns
			(
				fg_SqlColumn(gc_Str<"id">, &CAdoptCollationRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(gc_Str<"code">, &CAdoptCollationRow::m_Code)
				, fg_SqlColumn
				(
					gc_Str<"featured">
					, &CAdoptCollationRow::m_Featured
					, fg_SqlColumnOptions(ESqlColumnFlag::mc_None, gc_Str<"">, {{.m_pBackendID = &gc_Str<"postgres">.m_Str, .m_pGeneratedSql = &gc_Str<"code = 'featured'">.m_Str}})
				)
				, fg_SqlColumn
				(
					gc_Str<"state">
					, &CAdoptCollationRow::m_State
					, fg_SqlColumnOptions
					(
						ESqlColumnFlag::mc_None
						, gc_Str<"">
						, {{.m_pBackendID = &gc_Str<"postgres">.m_Str, .m_pCustomSql = &gc_Str<"CHECK (state IN ('draft', 'done'))">.m_Str}}
					)
				)
			)
		)
	;
	constexpr auto gc_AdoptCollationSchemaVersion = fg_SqlSchemaVersion(gc_Str<"adopt_collation_0001">, fg_SqlDatabase(gc_Str<"adopt_collation_database">, gc_AdoptCollationTable));
	constexpr auto gc_AdoptCollationSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptCollationSchemaVersion));

	struct CAdoptGeneratedTypeRow
	{
		int64 m_ID = 0;
		int64 m_Amount = 0;
		NStorage::TCOptional<CStr> m_Hex;
	};

	// The declaration widens amount to bigint, which keeps its values but makes to_hex select its bigint overload.
	constexpr auto gc_AdoptGeneratedTypeTable = fg_SqlTable<CAdoptGeneratedTypeRow>
		(
			gc_Str<"adopt_generated_type">
			, fg_SqlColumns
			(
				fg_SqlColumn(gc_Str<"id">, &CAdoptGeneratedTypeRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(gc_Str<"amount">, &CAdoptGeneratedTypeRow::m_Amount)
				, fg_SqlColumn
				(
					gc_Str<"hex">
					, &CAdoptGeneratedTypeRow::m_Hex
					, fg_SqlColumnOptions(ESqlColumnFlag::mc_None, gc_Str<"">, {{.m_pBackendID = &gc_Str<"postgres">.m_Str, .m_pGeneratedSql = &gc_Str<"to_hex(amount)">.m_Str}})
				)
			)
		)
	;
	constexpr auto gc_AdoptGeneratedTypeSchemaVersion = fg_SqlSchemaVersion
		(
			gc_Str<"adopt_generated_type_0001">
			, fg_SqlDatabase(gc_Str<"adopt_generated_type_database">, gc_AdoptGeneratedTypeTable)
		)
	;
	constexpr auto gc_AdoptGeneratedTypeSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_AdoptGeneratedTypeSchemaVersion));

	constexpr auto gc_GeneratedUniqueFeaturedOptions = fg_SqlColumnOptions
		(
			ESqlColumnFlag::mc_None
			, gc_Str<"">
			, {{.m_pBackendID = &gc_Str<"postgres">.m_Str, .m_pGeneratedSql = &gc_Str<"code = 'featured'">.m_Str}}
		)
	;

	// The generation expression for featured stays the same, but the new collation would make it false for the stored 'Featured' row.
	// The partial unique index on featured would stop covering that row.
	constexpr auto gc_GeneratedUniqueV1Table = fg_SqlTable<CAdoptCollationRow>
		(
			gc_Str<"generated_unique">
			, fg_SqlColumns
			(
				fg_SqlColumn(gc_Str<"id">, &CAdoptCollationRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn
				(
					gc_Str<"code">
					, &CAdoptCollationRow::m_Code
					, fg_SqlColumnOptions(ESqlColumnFlag::mc_None, gc_Str<"">, {{.m_pBackendID = &gc_Str<"postgres">.m_Str, .m_pCollationSql = &gc_Str<"adopt_case_insensitive">.m_Str}})
				)
				, fg_SqlColumn(gc_Str<"featured">, &CAdoptCollationRow::m_Featured, gc_GeneratedUniqueFeaturedOptions)
			)
		)
	;
	constexpr auto gc_GeneratedUniqueV2Table = fg_SqlTable<CAdoptCollationRow>
		(
			gc_Str<"generated_unique">
			, fg_SqlColumns
			(
				fg_SqlColumn(gc_Str<"id">, &CAdoptCollationRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(gc_Str<"code">, &CAdoptCollationRow::m_Code)
				, fg_SqlColumn(gc_Str<"featured">, &CAdoptCollationRow::m_Featured, gc_GeneratedUniqueFeaturedOptions)
			)
		)
	;
	constexpr auto gc_GeneratedUniqueV1SchemaVersion = fg_SqlSchemaVersion(gc_Str<"generated_unique_0001">, fg_SqlDatabase(gc_Str<"generated_unique_database">, gc_GeneratedUniqueV1Table));
	constexpr auto gc_GeneratedUniqueV2SchemaVersion = fg_SqlSchemaVersion(gc_Str<"generated_unique_0002">, fg_SqlDatabase(gc_Str<"generated_unique_database">, gc_GeneratedUniqueV2Table));
	constexpr auto gc_GeneratedUniqueV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_GeneratedUniqueV1SchemaVersion));
	constexpr auto gc_GeneratedUniqueSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_GeneratedUniqueV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_GeneratedUniqueV2SchemaVersion, fg_SqlRebuildTable(gc_Str<"generated_unique">))
		)
	;

	TCFuture<void> fg_TestPostgresIntegrationAdoption(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings)
	{
		auto CaptureScope = co_await g_CaptureExceptions;
		auto fCreateBackend = fg_PostgresBackendFactory(_Settings);

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adopt existing table adds missing constraint") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseAdoptExistingTableConstraint(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adopt existing table enforces a column constraint") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseAdoptExistingColumnConstraint(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Existing untracked table is adopted") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseAdoptUntrackedExistingTable(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption rejects undeclared constraints") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseAdoptRejectsUndeclaredConstraints(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption keeps foreign key behavior") -> TCFuture<void>
		{
			// PostgreSQL 15 adds the column list of ON DELETE SET NULL.
			bool bDeleteSetColumns = co_await fg_PostgresServerVersionNum(_Client) >= 150000;
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseAdoptKeepsForeignKeyBehavior(fCreateBackend, bDeleteSetColumns);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adopting a parent keeps the foreign key of a tracked child") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseAdoptParentKeepsTrackedChildForeignKey(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("View named like a declared table is rejected") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseRejectsViewNamedLikeTable(fCreateBackend);

			co_return {};
		};

		co_return {};
	}

	TCFuture<void> fg_TestPostgresIntegrationAdoptionRefusals(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings)
	{
		auto CaptureScope = co_await g_CaptureExceptions;
		auto fCreateBackend = fg_PostgresBackendFactory(_Settings);

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption keeps NULL uniqueness, collations and foreign key targets") -> TCFuture<void>
		{
			struct CAdoptionCase
			{
				ch8 const *m_pName;
				ch8 const *m_pCreateSql;
				ch8 const *m_pExtraSql;           // Run this SQL after creating the table if the pointer is non-null.
				ch8 const *m_pExpectedInError;    // A null pointer means adoption should succeed. Otherwise the error must contain this text.
				int32 m_MinimumServerVersion = 0; // Use zero to run the case on all server versions.
			};

			static constexpr CAdoptionCase c_Cases[] =
				{
					{
						"Declared shape"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY, code text, parent_code text NOT NULL REFERENCES adopt_nullable_parent (code))"
						, nullptr
						, nullptr
					}
					,
					{
						"Unique constraint with NULLS NOT DISTINCT"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY, code text, parent_code text NOT NULL REFERENCES adopt_nullable_parent (code), "
						"CONSTRAINT adopt_nullable_code_key UNIQUE NULLS NOT DISTINCT (code))"
						, nullptr
						, "NULLS NOT DISTINCT"
						, 150000
					}
					,
					{
						"Same-named unique index"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY, code text, parent_code text NOT NULL REFERENCES adopt_nullable_parent (code))"
						, "CREATE UNIQUE INDEX adopt_nullable_code ON adopt_nullable (code)"
						, nullptr
					}
					,
					{
						"Same-named unique index with NULLS NOT DISTINCT"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY, code text, parent_code text NOT NULL REFERENCES adopt_nullable_parent (code))"
						, "CREATE UNIQUE INDEX adopt_nullable_code ON adopt_nullable (code) NULLS NOT DISTINCT"
						, "NULLS NOT DISTINCT"
						, 150000
					}
					,
					{
						"Deferrable primary key"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY DEFERRABLE, code text, parent_code text NOT NULL REFERENCES adopt_nullable_parent (code))"
						, nullptr
						, "DEFERRABLE"
					}
					,
					{
						"Deferred unique constraint replaced by a declared unique index"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY, code text, parent_code text NOT NULL REFERENCES adopt_nullable_parent (code), "
						"CONSTRAINT adopt_nullable_code_key UNIQUE (code) DEFERRABLE INITIALLY DEFERRED)"
						, nullptr
						, "DEFERRABLE"
					}
					,
					{
						"Unique key in a nondeterministic collation"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY, code text COLLATE adopt_case_insensitive UNIQUE, "
						"parent_code text NOT NULL REFERENCES adopt_nullable_parent (code))"
						, nullptr
						, "UNIQUE (code)"
					}
					,
					{
						"Column in a nondeterministic collation"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY, code text COLLATE adopt_case_insensitive, "
						"parent_code text NOT NULL REFERENCES adopt_nullable_parent (code))"
						, nullptr
						, "collation 'adopt_case_insensitive'"
					}
					,
					{
						"Same-named unique index with another operator class"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY, code text, parent_code text NOT NULL REFERENCES adopt_nullable_parent (code))"
						, "CREATE UNIQUE INDEX adopt_nullable_code ON adopt_nullable (code text_pattern_ops)"
						, "text_pattern_ops"
					}
					,
					{
						"Foreign key to a same-named table in another schema"
						, "CREATE TABLE adopt_nullable (id bigint PRIMARY KEY, code text, parent_code text NOT NULL REFERENCES adopt_other.adopt_nullable_parent (code))"
						, nullptr
						, "adopt_other"
					}
				}
			;

			int32 ServerVersion = co_await fg_PostgresServerVersionNum(_Client);
			for (auto const &Case : c_Cases)
			{
				if (ServerVersion < Case.m_MinimumServerVersion)
					continue;

				DMibTestPath(NStr::CStr(Case.m_pName));

				{
					CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptNullableSchemaVersions));
					co_await Database.f_Open();
					co_await Database.f_ApplySchema();

					co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE adopt_nullable"));
					co_await Database.f_ExecuteRaw(NStr::CStr("CREATE COLLATION IF NOT EXISTS adopt_case_insensitive (provider = icu, locale = 'und-u-ks-level2', deterministic = false)"));
					co_await Database.f_ExecuteRaw(NStr::CStr("CREATE SCHEMA IF NOT EXISTS adopt_other"));
					co_await Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE IF NOT EXISTS adopt_other.adopt_nullable_parent (code text PRIMARY KEY)"));
					co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_other.adopt_nullable_parent (code) VALUES ('seed') ON CONFLICT DO NOTHING"));
					co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_nullable_parent (code) VALUES ('seed') ON CONFLICT DO NOTHING"));
					co_await Database.f_ExecuteRaw(NStr::CStr(Case.m_pCreateSql));
					if (Case.m_pExtraSql)
						co_await Database.f_ExecuteRaw(NStr::CStr(Case.m_pExtraSql));
					co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_nullable (id, code, parent_code) VALUES (1, NULL, 'seed')"));
					co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
				}

				CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptNullableSchemaVersions));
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

				auto Count = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM adopt_nullable"));
				DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

				co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE adopt_nullable"));
				co_await Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
			}

			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("DROP SCHEMA IF EXISTS adopt_other CASCADE"));
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("DROP COLLATION IF EXISTS adopt_case_insensitive"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption refuses to rebuild a partition") -> TCFuture<void>
		{
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("CREATE TABLE adopt_partitioned (id bigint NOT NULL, value text NOT NULL) PARTITION BY RANGE (id)"));
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("CREATE TABLE adopt_existing PARTITION OF adopt_partitioned FOR VALUES FROM (0) TO (100)"));
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("INSERT INTO adopt_partitioned (id, value) VALUES (1, 'seed')"));

			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions));
			co_await Database.f_Open();

			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("a partition") >= aint(0), ==, true);

			auto Count = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM adopt_partitioned"));
			DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestCategory("Adoption refuses a column type that converts values") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pCreateSql;
				ch8 const *m_pInsertSql;
				ch8 const *m_pExpectedValue;
				bool m_bAdopted;
			};

			static constexpr CCase c_Cases[] =
				{
					{
						"CREATE TABLE adopt_existing (id numeric PRIMARY KEY, value text NOT NULL)"
						, "INSERT INTO adopt_existing (id, value) VALUES (12.75, 'seed')"
						, "12.75:seed"
						, false
					}
					,
					{
						"CREATE TABLE adopt_existing (id integer PRIMARY KEY, value varchar(20) NOT NULL)"
						, "INSERT INTO adopt_existing (id, value) VALUES (7, 'seed')"
						, "7:seed"
						, true
					}
				}
			;

			for (auto const &Case : c_Cases)
			{
				DMibTestPath(NStr::CStr(Case.m_pCreateSql));

				co_await fg_ResetPostgresBackendTestSchema(_Client);
				co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr(Case.m_pCreateSql));
				co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr(Case.m_pInsertSql));

				CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions));
				co_await Database.f_Open();

				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, Case.m_bAdopted);
				if (!ApplyResult && !Case.m_bAdopted)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("Adoption refuses this type change") >= aint(0), ==, true);

				auto Value = co_await Database.f_QueryRaw(NStr::CStr("SELECT id::text || ':' || value AS value FROM adopt_existing"));
				DMibAssert(Value.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Value.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, NStr::CStr(Case.m_pExpectedValue));
			}

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption refuses to drop the sequence of a serial key") -> TCFuture<void>
		{
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("CREATE TABLE adopt_serial (id BIGSERIAL PRIMARY KEY)"));
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("INSERT INTO adopt_serial DEFAULT VALUES"));

			CSqlDatabaseClient Database(fCreateBackend(&gc_AdoptSerialSchemaVersions));
			co_await Database.f_Open();

			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("from a sequence") >= aint(0), ==, true);

			co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_serial DEFAULT VALUES"));
			auto Count = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM adopt_serial"));
			DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption refuses to turn an identity key into a serial key") -> TCFuture<void>
		{
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("CREATE TABLE adopt_identity (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY)"));
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("INSERT INTO adopt_identity DEFAULT VALUES"));

			CSqlDatabaseClient Database(fCreateBackend(&gc_AdoptIdentitySchemaVersions));
			co_await Database.f_Open();

			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("identity column") >= aint(0), ==, true);

			auto ExplicitResult = co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO adopt_identity (id) VALUES (100)")).f_Wrap();
			DMibExpect(bool(ExplicitResult), ==, false);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption refuses a generated column of another type") -> TCFuture<void>
		{
			{
				CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_GenColV1SchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				co_await Database.f_ExecuteRaw(CStr("DROP TABLE gen_col_test"));
				co_await Database.f_ExecuteRaw
					(
						CStr("CREATE TABLE gen_col_test (id INTEGER PRIMARY KEY, value TEXT NOT NULL, value_lower character(5) GENERATED ALWAYS AS (lower(value)) STORED)")
					)
				;
				co_await Database.f_ExecuteRaw(CStr("INSERT INTO gen_col_test (id, value) VALUES (1, 'ABC')"));
				co_await Database.f_ExecuteRaw(CStr("DELETE FROM schema_migrations"));
			}

			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_GenColV1SchemaVersions));
			co_await Database.f_Open();
			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("Adoption refuses this type change"), >=, aint(0));

			CSqlRawResult Types = co_await Database.f_QueryRaw
				(
					CStr("SELECT format_type(atttypid, atttypmod)::text FROM pg_attribute WHERE attrelid = 'gen_col_test'::regclass AND attname = 'value_lower'")
				)
			;
			DMibAssert(Types.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Types.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("character(5)"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption refuses a VIRTUAL generated column") -> TCFuture<void>
		{
			// PostgreSQL 18 adds VIRTUAL generated columns.
			if (co_await fg_PostgresServerVersionNum(_Client) < 180000)
				co_return {};

			{
				CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_GenColV1SchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				co_await Database.f_ExecuteRaw(CStr("DROP TABLE gen_col_test"));
				co_await Database.f_ExecuteRaw(CStr("CREATE TABLE gen_col_test (id INTEGER PRIMARY KEY, value TEXT NOT NULL, value_lower TEXT GENERATED ALWAYS AS (lower(value)) VIRTUAL)"));
				co_await Database.f_ExecuteRaw(CStr("INSERT INTO gen_col_test (id, value) VALUES (1, 'ABC')"));
				co_await Database.f_ExecuteRaw(CStr("DELETE FROM schema_migrations"));
			}

			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_GenColV1SchemaVersions));
			co_await Database.f_Open();
			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibAssert(bool(ApplyResult), ==, false);
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("computes generated column 'value_lower' when it is read (VIRTUAL)"), >=, aint(0));

			CSqlRawResult Generated = co_await Database.f_QueryRaw
				(
					CStr("SELECT attgenerated::text AS value FROM pg_attribute WHERE attrelid = 'gen_col_test'::regclass AND attname = 'value_lower'")
				)
			;
			DMibAssert(Generated.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Generated.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("v"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption refuses a collation change that a generated column or CHECK uses") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pName;
				ch8 const *m_pCreateSql;
				ch8 const *m_pExpectedFeatured;
				bool m_bAdopted;
			};

			// The case-insensitive comparison makes the generated value true for 'Featured', and the CHECK accepts 'DRAFT'.
			static constexpr CCase c_Cases[] =
				{
					{
						"Generated column"
						, "CREATE TABLE adopt_collation (id bigint PRIMARY KEY, code text COLLATE adopt_case_insensitive NOT NULL, "
						"featured boolean GENERATED ALWAYS AS (code = 'featured') STORED, state text CHECK (state IN ('draft', 'done')))"
						, "true"
						, false
					}
					,
					{
						"CHECK"
						, "CREATE TABLE adopt_collation (id bigint PRIMARY KEY, code text NOT NULL, "
						"featured boolean GENERATED ALWAYS AS (code = 'featured') STORED, state text COLLATE adopt_case_insensitive CHECK (state IN ('draft', 'done')))"
						, "false"
						, false
					}
					,
					{
						"Declared collation"
						, "CREATE TABLE adopt_collation (id bigint PRIMARY KEY, code text NOT NULL, "
						"featured boolean GENERATED ALWAYS AS (code = 'featured') STORED, state text CHECK (state IN ('draft', 'done')))"
						, "false"
						, true
					}
				}
			;

			co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, CStr("CREATE COLLATION IF NOT EXISTS adopt_case_insensitive (provider = icu, locale = 'und-u-ks-level2', deterministic = false)")
				)
			;

			for (auto const &Case : c_Cases)
			{
				DMibTestPath(CStr(Case.m_pName));

				co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS adopt_collation"));
				co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS schema_migrations"));
				co_await _Client(&CPostgresClientActor::f_Execute, CStr(Case.m_pCreateSql));
				co_await _Client(&CPostgresClientActor::f_Execute, CStr("INSERT INTO adopt_collation (id, code, state) VALUES (1, 'Featured', 'draft')"));

				CSqlDatabaseClient Database(fCreateBackend(&gc_AdoptCollationSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, Case.m_bAdopted);
				if (!ApplyResult && !Case.m_bAdopted)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("Adoption requires matching types and collations"), >=, aint(0));

				CSqlRawResult Featured = co_await Database.f_QueryRaw(CStr("SELECT featured::text AS value FROM adopt_collation"));
				DMibAssert(Featured.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Featured.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr(Case.m_pExpectedFeatured));
			}

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS adopt_collation"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP COLLATION IF EXISTS adopt_case_insensitive"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption refuses a type change that a generated column uses") -> TCFuture<void>
		{
			co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, CStr("CREATE TABLE adopt_generated_type (id bigint PRIMARY KEY, amount integer NOT NULL, hex text GENERATED ALWAYS AS (to_hex(amount)) STORED)")
				)
			;
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("INSERT INTO adopt_generated_type (id, amount) VALUES (1, -1)"));

			CSqlDatabaseClient Database(fCreateBackend(&gc_AdoptGeneratedTypeSchemaVersions));
			co_await Database.f_Open();
			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("Adoption requires matching types and collations"), >=, aint(0));

			CSqlRawResult Hex = co_await Database.f_QueryRaw(CStr("SELECT hex AS value FROM adopt_generated_type"));
			DMibAssert(Hex.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Hex.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("ffffffff"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Adoption refuses a collation change that a kept unique index uses") -> TCFuture<void>
		{
			co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, CStr("CREATE COLLATION IF NOT EXISTS adopt_case_insensitive (provider = icu, locale = 'und-u-ks-level2', deterministic = false)")
				)
			;
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("CREATE TABLE adopt_existing (id bigint PRIMARY KEY, value text COLLATE adopt_case_insensitive NOT NULL)"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("CREATE UNIQUE INDEX adopt_existing_seed ON adopt_existing (value) WHERE value = 'seed'"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("INSERT INTO adopt_existing (id, value) VALUES (1, 'seed')"));

			{
				CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, false);
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("could change how its values compare"), >=, aint(0));

				// The deterministic collation would leave 'SEED' outside the index.
				auto DuplicateResult = co_await Database.f_ExecuteRaw(CStr("INSERT INTO adopt_existing (id, value) VALUES (2, 'SEED')")).f_Wrap();
				DMibExpect(bool(DuplicateResult), ==, false);
			}

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS adopt_existing"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP COLLATION IF EXISTS adopt_case_insensitive"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild refuses a collation change that a generated column of a kept unique index uses") -> TCFuture<void>
		{
			co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, CStr("CREATE COLLATION IF NOT EXISTS adopt_case_insensitive (provider = icu, locale = 'und-u-ks-level2', deterministic = false)")
				)
			;
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS generated_unique"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS schema_migrations"));

			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&gc_GeneratedUniqueV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("CREATE UNIQUE INDEX generated_unique_featured ON generated_unique (featured) WHERE featured"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("INSERT INTO generated_unique (id, code) VALUES (1, 'Featured')"));

			{
				CSqlDatabaseClient Database(fCreateBackend(&gc_GeneratedUniqueSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, false);
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("uses column 'generated_unique.featured'"), >=, aint(0));

				// The default collation would compute false for 'Featured' and leave the row outside the index.
				auto DuplicateResult = co_await Database.f_ExecuteRaw(CStr("INSERT INTO generated_unique (id, code) VALUES (2, 'featured')")).f_Wrap();
				DMibExpect(bool(DuplicateResult), ==, false);
			}

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS generated_unique"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP COLLATION IF EXISTS adopt_case_insensitive"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild refuses a column change that the whole row in a kept unique index sees") -> TCFuture<void>
		{
			using namespace NMib::NSQL::NTest::NDatabaseBackend;

			// The new column starts out NULL, so existing rows would fail the whole-row IS NOT NULL predicate and leave the index.
			static constexpr ch8 const *c_Predicates[] = {"rebuild_add_column IS NOT NULL", "id IS NOT NULL"};
			for (umint iPredicate = 0; iPredicate < 2; ++iPredicate)
			{
				bool bWholeRow = iPredicate == 0;
				DMibTestPath(bWholeRow ? "whole row" : "column");

				co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS rebuild_add_column"));
				co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS schema_migrations"));

				{
					CSqlDatabaseClient Version1Database(fCreateBackend(&gc_RebuildAddColumnV1SchemaVersions));
					co_await Version1Database.f_Open();
					co_await Version1Database.f_ApplySchema();
				}

				co_await _Client
					(
						&CPostgresClientActor::f_Execute
						, CStr::CFormat("CREATE UNIQUE INDEX rebuild_add_column_token ON rebuild_add_column (token) WHERE {}") << c_Predicates[iPredicate]
					)
				;
				co_await _Client(&CPostgresClientActor::f_Execute, CStr("INSERT INTO rebuild_add_column (token) VALUES ('seed')"));

				CSqlDatabaseClient Database(fCreateBackend(&gc_RebuildAddColumnSchemaVersions));
				co_await Database.f_Open();
				auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
				DMibExpect(bool(ApplyResult), ==, !bWholeRow);
				if (!ApplyResult)
					DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("unique index 'rebuild_add_column_token' uses the whole row of table 'rebuild_add_column'"), >=, aint(0));

				auto DuplicateResult = co_await Database.f_ExecuteRaw(CStr("INSERT INTO rebuild_add_column (token) VALUES ('seed')")).f_Wrap();
				DMibExpect(bool(DuplicateResult), ==, false);
			}

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS rebuild_add_column"));

			co_return {};
		};

		co_return {};
	}
}
