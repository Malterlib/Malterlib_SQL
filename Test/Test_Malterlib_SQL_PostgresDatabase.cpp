// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Test_Malterlib_SQL_PostgresDatabase_Shared.h"
#include "Test_Malterlib_SQL_PostgresDatabase_Parity.h"

using namespace NMib;
using namespace NMib::NContainer;
using namespace NMib::NConcurrency;
using namespace NMib::NSQL;
using namespace NMib::NSQL::NTest::NPostgres;
using namespace NMib::NStr;

namespace NMib::NSQL::NTest::NPostgresDatabase
{
	struct CJsonValueRow
	{
		int64 m_ID = 0;
		NEncoding::CJsonOrdered m_Json;
		NEncoding::CJsonSorted m_Jsonb;
		TCSqlArray<NEncoding::CJsonSorted> m_JsonbArray;
	};

	struct CUUIDValueRow
	{
		int64 m_ID = 0;
		NStorage::TCOptional<NCryptography::CUniversallyUniqueIdentifier> m_UUID;
	};

	constexpr auto gc_UUIDValueTable = fg_SqlTable<CUUIDValueRow>
		(
			gc_Str<"uuid_values">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CUUIDValueRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(gc_Str<"uuid">, &CUUIDValueRow::m_UUID))
		)
	;
	constexpr auto gc_UUIDValueSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(fg_SqlSchemaVersion(gc_Str<"uuid_values_0001">, fg_SqlDatabase<ESqlDialect::mc_Postgres>(gc_Str<"uuid_values_database">, gc_UUIDValueTable)))
		)
	;
	constexpr auto gc_SelectUUIDValueMinMax = fg_SqlPreparedSelect(gc_UUIDValueTable)
		.f_Where(CSqlAllRowsPredicate{})
		.f_Select(fg_SqlMin<&CUUIDValueRow::m_UUID>(), fg_SqlMax<&CUUIDValueRow::m_UUID>())
	;

	constexpr auto gc_JsonValueTable = fg_SqlTable<CJsonValueRow>
		(
			gc_Str<"json_values">
			, fg_SqlColumns
			(
				fg_SqlColumn(gc_Str<"id">, &CJsonValueRow::m_ID, ESqlColumnFlag::mc_PrimaryKey)
				, fg_SqlColumn(gc_Str<"json">, &CJsonValueRow::m_Json)
				, fg_SqlColumn(gc_Str<"jsonb">, &CJsonValueRow::m_Jsonb)
				, fg_SqlColumn(gc_Str<"jsonb_array">, &CJsonValueRow::m_JsonbArray)
			)
		)
	;
	constexpr auto gc_JsonValueSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(fg_SqlSchemaVersion(gc_Str<"json_values_0001">, fg_SqlDatabase<ESqlDialect::mc_Postgres>(gc_Str<"json_values_database">, gc_JsonValueTable)))
		)
	;
	constexpr auto gc_InsertJsonValue = fg_SqlPreparedInsert(gc_JsonValueTable);
	constexpr auto gc_SelectJsonValueByID = fg_SqlPreparedSelect(gc_JsonValueTable).f_Where(fg_SqlParamEq<&CJsonValueRow::m_ID>());

	// Use server_version_num to account for catalog features and lock behavior that vary by server version.
	TCFuture<int32> fg_PostgresServerVersionNum(TCActor<CPostgresClientActor> _Client)
	{
		auto Result = co_await _Client(&CPostgresClientActor::f_Execute, CStr("SELECT current_setting('server_version_num')::text"));
		if (Result.m_Rows.f_GetLen() != 1)
			co_return DMibErrorInstance("Reading server_version_num returned no row");

		co_return Result.m_Rows[0].m_Values[0].f_GetAsType<CStr>().f_ToIntExact(int32(0));
	}

	TCFuture<void> fg_ResetPostgresBackendTestSchema(TCActor<CPostgresClientActor> _Client)
	{
		NContainer::TCVector<CStr> TableNames;
		TableNames.f_InsertLast("people");
		TableNames.f_InsertLast("renamed_check_test");
		TableNames.f_InsertLast("changed_check_test");
		TableNames.f_InsertLast("keyword_check");
		TableNames.f_InsertLast("value_types");
		TableNames.f_InsertLast("nullable_types");
		TableNames.f_InsertLast("default_values");
		TableNames.f_InsertLast("conversion_failures");
		TableNames.f_InsertLast("users");
		TableNames.f_InsertLast("sessions");
		TableNames.f_InsertLast("user_roles");
		TableNames.f_InsertLast("legacy_sessions");
		TableNames.f_InsertLast("sessions_renamed");
		TableNames.f_InsertLast("legacy_constrained_sessions");
		TableNames.f_InsertLast("constrained_sessions_renamed");
		TableNames.f_InsertLast("required_column_test");
		TableNames.f_InsertLast("rebuild_test");
		TableNames.f_InsertLast("__mib_rebuild_old_rebuild_test");
		TableNames.f_InsertLast("narrow_keys");
		TableNames.f_InsertLast("generated_unique");
		TableNames.f_InsertLast("rebuild_pause");
		TableNames.f_InsertLast("__mib_rebuild_old_rebuild_pause");
		TableNames.f_InsertLast("untracked_check");
		TableNames.f_InsertLast("key_only");
		TableNames.f_InsertLast("backfill_test");
		TableNames.f_InsertLast("index_collision");
		TableNames.f_InsertLast("index_change");
		TableNames.f_InsertLast("rebuild_keep_child");
		TableNames.f_InsertLast("rebuild_keep_table_with_a_long_name_near_the_identifier_limit");
		TableNames.f_InsertLast("rebuild_keep_parent");
		TableNames.f_InsertLast("__mib_rebuild_old_rebuild_keep_parent");
		TableNames.f_InsertLast("rebuild_keep");
		TableNames.f_InsertLast("__mib_rebuild_old_rebuild_keep");
		TableNames.f_InsertLast("rebuild_rename_all");
		TableNames.f_InsertLast("__mib_rebuild_old_rebuild_rename_all");
		TableNames.f_InsertLast("renamed_index_child");
		TableNames.f_InsertLast("renamed_index_parent");
		TableNames.f_InsertLast("renamed_index_parent_renamed");
		TableNames.f_InsertLast("rebuild_fk_item");
		TableNames.f_InsertLast("rebuild_fk_category");
		TableNames.f_InsertLast("unique_add_migration");
		TableNames.f_InsertLast("gen_col_test");
		TableNames.f_InsertLast("gen_col_upsert");
		TableNames.f_InsertLast("gen_col_migrate");
		TableNames.f_InsertLast("__mib_rebuild_old_gen_col_migrate");
		TableNames.f_InsertLast("adopt_constraint");
		TableNames.f_InsertLast("add_default_expr");
		TableNames.f_InsertLast("__mib_rebuild_old_add_default_expr");
		TableNames.f_InsertLast("drop_constraint_test");
		TableNames.f_InsertLast("drop_add_test");
		TableNames.f_InsertLast("__mib_rebuild_old_drop_add_test");
		TableNames.f_InsertLast("drop_redeclare_test");
		TableNames.f_InsertLast("drop_key_redeclare_test");
		TableNames.f_InsertLast("adopt_existing");
		TableNames.f_InsertLast("adopt_later_marker");
		TableNames.f_InsertLast("adopt_parent_codes");
		TableNames.f_InsertLast("adopt_fk_child");
		TableNames.f_InsertLast("adopt_fk_parent");
		TableNames.f_InsertLast("excluded");
		TableNames.f_InsertLast("adopt_nullable");
		TableNames.f_InsertLast("adopt_nullable_parent");
		TableNames.f_InsertLast("adopt_partitioned");
		TableNames.f_InsertLast("adopt_collation");
		TableNames.f_InsertLast("same_shape_a");
		TableNames.f_InsertLast("same_shape_b");
		TableNames.f_InsertLast("fk_partitioned_child");
		TableNames.f_InsertLast("fk_raw_child");
		TableNames.f_InsertLast("fk_child");
		TableNames.f_InsertLast("fk_parent");
		TableNames.f_InsertLast("fk_other_parent");
		TableNames.f_InsertLast("rebuild_drop_redeclare");
		TableNames.f_InsertLast("__mib_rebuild_old_rebuild_drop_redeclare");
		TableNames.f_InsertLast("rebuild_omitted_drop");
		TableNames.f_InsertLast("__mib_rebuild_old_rebuild_omitted_drop");
		TableNames.f_InsertLast("rebuild_omitted_drop_moved");
		TableNames.f_InsertLast("untracked_unique");
		TableNames.f_InsertLast("rename_collision");
		TableNames.f_InsertLast("fk_widen_child");
		TableNames.f_InsertLast("fk_widen_parent");
		TableNames.f_InsertLast("self_ref");
		TableNames.f_InsertLast("indexed_people");
		TableNames.f_InsertLast("drop_later");
		TableNames.f_InsertLast("__mib_rebuild_old_drop_later");
		TableNames.f_InsertLast("fk_retarget_child");
		TableNames.f_InsertLast("fk_retarget_a");
		TableNames.f_InsertLast("__mib_rebuild_old_fk_retarget_a");
		TableNames.f_InsertLast("fk_retarget_b");
		TableNames.f_InsertLast("returning_narrow");
		TableNames.f_InsertLast("checked_values");
		TableNames.f_InsertLast("uuid_values");
		TableNames.f_InsertLast("json_values");
		TableNames.f_InsertLast("moved_key_accounts");
		TableNames.f_InsertLast("moved_key_profiles");
		TableNames.f_InsertLast("adopt_existing_child");
		TableNames.f_InsertLast("untracked_rebuild");
		TableNames.f_InsertLast("untracked_rebuild_marker");
		TableNames.f_InsertLast("schema_migrations");

		for (CStr const &TableName : TableNames)
			co_await _Client(&CPostgresClientActor::f_Execute, "DROP TABLE IF EXISTS \"{}\" CASCADE"_f << TableName);

		co_return {};
	}

	auto fg_PostgresBackendFactory(CPostgresConnectionSettings const &_Settings)
		-> NFunction::TCFunction<NConcurrency::TCActor<ICSqlDatabaseBackendActor> (ICSqlSchemaVersions const *_pSchemaVersions)>
	{
		return [_Settings](ICSqlSchemaVersions const *_pSchemaVersions)
			{
				return fg_CreateDatabaseBackendPostgres(_pSchemaVersions, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings)});
			}
		;
	}

	TCFuture<void> fg_TestPostgresIntegrationBasics(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings)
	{
		auto CaptureScope = co_await g_CaptureExceptions;
		auto fCreateBackend = fg_PostgresBackendFactory(_Settings);

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Type capabilities") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions);
			CSqlDatabaseBackendCapabilities Capabilities = co_await Backend(&ICSqlDatabaseBackendActor::f_Capabilities);

			DMibExpect(Capabilities.m_bUUID, ==, true);
			DMibExpect(Capabilities.m_bDate, ==, true);
			DMibExpect(Capabilities.m_bTimeOfDay, ==, true);
			DMibExpect(Capabilities.m_bTimestamp, ==, true);
			DMibExpect(Capabilities.m_bTimestampTz, ==, true);
			DMibExpect(Capabilities.m_bInterval, ==, true);
			DMibExpect(Capabilities.m_bJSON, ==, true);
			DMibExpect(Capabilities.m_bJSONB, ==, true);
			DMibExpect(Capabilities.m_bArrays, ==, true);
			DMibExpect(Capabilities.m_bUnrecognizedBackend, ==, true);
			DMibExpect(Capabilities.m_bNumberedPlaceholders, ==, true);

			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_UUID), ==, true);
			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_Json), ==, true);
			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_Array_Integer32), ==, true);
			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_Array_UUID), ==, true);
			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_UnrecognizedBackend), ==, true);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Basic typed database") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabase(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Transaction finish rejects queued operations") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			// The transaction waits for the advisory lock that the other session holds, so the commit stays queued until the test releases it.
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("SELECT pg_advisory_lock(7316002)"));

			auto Transaction = co_await Database.f_BeginTransaction();
			auto BlockingQuery = Transaction.f_QueryRaw(NStr::CStr("SELECT pg_advisory_xact_lock(7316002)"));
			auto Commit = Transaction.f_Commit();
			auto InsertAfterCommit = co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-queued-after-commit@example.com")).f_Wrap();

			DMibExpect(bool(InsertAfterCommit), ==, false);

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("SELECT pg_advisory_unlock(7316002)"));
			co_await fg_Move(BlockingQuery);
			co_await fg_Move(Commit);

			DMibExpect(co_await Database.template f_Exists<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("postgres-queued-after-commit@example.com")), ==, false);

			co_return {};
		};

		DMibTestCategory("Raw SQL failing in a read transaction keeps its error") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto Transaction = co_await Database.f_BeginReadTransaction();
			auto Result = co_await Transaction.f_QueryRaw(NStr::CStr("SELECT 1 / 0")).f_Wrap();
			DMibExpect(bool(Result), ==, false);
			if (!Result)
				DMibExpect(Result.f_GetExceptionStr().f_Find("division by zero"), >=, 0);

			co_await Transaction.f_Rollback();

			co_return {};
		};

		DMibTestCategory("Empty bulk insert on a cold connection keeps the transaction usable") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			// Preparing the insert fails while the table is renamed, which would abort the transaction.
			auto Transaction = co_await Database.f_BeginTransaction();
			co_await Transaction.f_ExecuteRaw(NStr::CStr("ALTER TABLE profiles RENAME TO profiles_hidden"));

			umint nInserted = co_await Transaction.template f_InsertMany<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertProfile>
				(
					NMib::NSQL::NTest::NDatabaseBackend::fg_VectorAsBatchGenerator(TCVector<NMib::NSQL::NTest::NDatabaseBackend::CProfileRow>())
				)
			;
			DMibExpect(nInserted, ==, umint(0));

			auto Result = co_await Transaction.f_QueryRaw(NStr::CStr("SELECT 1 AS value")).f_Wrap();
			DMibExpect(bool(Result), ==, true);

			co_await Transaction.f_Rollback();

			co_return {};
		};

		DMibTestCategory("Aliased selects on different connections are not conflated") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			// Keeping the first transaction open forces the second to use another pooled connection.
			auto Row = NMib::NSQL::NTest::NDatabaseBackend::fg_TestValueTypesRow("alias-reuse-xconn@example.com");
			Row.m_Int32 = 7;
			Row.m_Int16 = 35;
			co_await Database.template f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertValueTypes>(fg_TempCopy(Row));

			int64 Expected = int64(Row.m_Int32) + int64(Row.m_Int16);

			auto FirstTransaction = co_await Database.f_BeginReadTransaction();
			auto FirstRow = co_await FirstTransaction.template f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectAliasReuseFirst>(NStr::CStr("alias-reuse-xconn@example.com"));
			DMibExpect(FirstRow.m_First, ==, Expected);
			DMibExpect(FirstRow.m_Second, ==, int64(-1));

			auto SecondTransaction = co_await Database.f_BeginReadTransaction();
			auto SecondRow = co_await SecondTransaction.template f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectAliasReuseSecond>(NStr::CStr("alias-reuse-xconn@example.com"));
			DMibExpect(SecondRow.m_Second, ==, Expected);
			DMibExpect(SecondRow.m_First, ==, int64(-1));

			auto SecondRowAgain = co_await SecondTransaction.template f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectAliasReuseSecond>(NStr::CStr("alias-reuse-xconn@example.com"));
			DMibExpect(SecondRowAgain.m_Second, ==, Expected);
			DMibExpect(SecondRowAgain.m_First, ==, int64(-1));

			co_await FirstTransaction.f_Commit();
			co_await SecondTransaction.f_Commit();

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("MIN and MAX of a UUID member") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&gc_UUIDValueSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto Empty = co_await Database.f_QueryOne<gc_SelectUUIDValueMinMax>();
			DMibExpect(bool(fg_Get<0>(Empty)), ==, false);
			DMibExpect(bool(fg_Get<1>(Empty)), ==, false);

			co_await Database.f_ExecuteRaw
				(
					CStr
					(
						"INSERT INTO uuid_values (id, uuid) VALUES (1, '7fffffff-0000-0000-0000-000000000000'), "
						"(2, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'), (3, '00000000-0000-0000-0000-0000000000ff')"
					)
				)
			;

			auto MinMax = co_await Database.f_QueryOne<gc_SelectUUIDValueMinMax>();
			DMibAssertTrue(bool(fg_Get<0>(MinMax)));
			DMibExpect(*fg_Get<0>(MinMax), ==, NCryptography::CUniversallyUniqueIdentifier(0x00000000u, 0x0000, 0x0000, 0x0000, constant_uint64(0x0000000000ff)));
			DMibAssertTrue(bool(fg_Get<1>(MinMax)));
			DMibExpect(*fg_Get<1>(MinMax), ==, NCryptography::CUniversallyUniqueIdentifier(0xA0EEBC99u, 0x9C0B, 0x4EF8, 0xBB6D, constant_uint64(0x6BB9BD380A11)));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("JSON whole-number floats that JSONB prints as integers") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&gc_JsonValueSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			struct CValue
			{
				CStr m_Name;
				fp64 m_Value;
			};

			CValue const WholeNumbers[] =
				{
					{"HundredThousand", fp64(1e5)}
					, {"NegativeTwoMillion", fp64(-2e6)}
					, {"FifteenBillion", fp64(1.5e10)}
					, {"FiveQuintillion", fp64(5e18)}
					, {"WholeFixed", fp64(12000.0)}
				}
			;

			CValue const Floats[] =
				{
					{"AboveInt64", fp64(1e19)}
					, {"Large", fp64(1e20)}
					, {"NegativeLarge", fp64(-1e20)}
					, {"Huge", fp64(1e300)}
					, {"Fraction", fp64(0.125)}
					, {"Small", fp64(1.5e-7)}
				}
			;

			NEncoding::CJsonSorted Numbers(NEncoding::EJsonType_Object);
			for (auto const &Value : WholeNumbers)
				Numbers[Value.m_Name] = Value.m_Value;
			for (auto const &Value : Floats)
				Numbers[Value.m_Name] = Value.m_Value;
			Numbers["MaxInt64"] = TCLimitsInt<int64>::mc_Max;
			Numbers["Exponent text"] = "1e5";
			Numbers["Escaped text"] = "\\\"1e5\\";

			NEncoding::CJsonOrdered OrderedNumbers(NEncoding::EJsonType_Object);
			OrderedNumbers["Large"] = fp64(1e20);
			OrderedNumbers["HundredThousand"] = fp64(1e5);

			CJsonValueRow Expected{.m_ID = 1, .m_Json = OrderedNumbers, .m_Jsonb = Numbers};
			Expected.m_JsonbArray.m_Values.f_Insert(Numbers);
			co_await Database.f_Insert<gc_InsertJsonValue>(fg_TempCopy(Expected));

			CSqlRawResult JsonbText = co_await Database.f_QueryRaw
				(
					CStr
					(
						"SELECT (jsonb->'Large')::text, (jsonb->'HundredThousand')::text, (jsonb->'Exponent text')::text, (json->'HundredThousand')::text "
						"FROM json_values"
					)
				)
			;
			DMibExpect(JsonbText.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("100000000000000000000"));
			DMibExpect(JsonbText.m_Rows[0].m_Values[1].f_GetAsType<CStr>(), ==, CStr("100000"));
			DMibExpect(JsonbText.m_Rows[0].m_Values[2].f_GetAsType<CStr>(), ==, CStr("\"1e5\""));
			DMibExpect(JsonbText.m_Rows[0].m_Values[3].f_GetAsType<CStr>(), ==, CStr("1e5"));

			auto Actual = co_await Database.f_QueryOne<gc_SelectJsonValueByID>(int64(1));
			DMibExpect(Actual.m_Json["HundredThousand"].f_IsFloat(), ==, true);
			DMibExpect(Actual.m_Json, ==, Expected.m_Json);
			DMibAssert(Actual.m_JsonbArray.m_Values.f_GetLen(), ==, umint(1));

			auto fCheck = [&](CStr const &_Column, NEncoding::CJsonSorted const &_Json)
				{
					DMibTestPath(_Column);
					for (auto const &Value : WholeNumbers)
					{
						DMibTestPath(Value.m_Name);
						auto const *pMember = _Json.f_GetMember(Value.m_Name);
						DMibAssertTrue(pMember && (pMember->f_IsInteger() || pMember->f_IsFloat()));
						fp64 ReadValue = pMember->f_IsInteger() ? fp64(pMember->f_Integer()) : pMember->f_Float();
						DMibExpect(fg_BitCast<uint64>(ReadValue), ==, fg_BitCast<uint64>(Value.m_Value));
					}

					for (auto const &Value : Floats)
					{
						DMibTestPath(Value.m_Name);
						auto const *pMember = _Json.f_GetMember(Value.m_Name);
						DMibAssertTrue(pMember && pMember->f_IsFloat());
						DMibExpect(fg_BitCast<uint64>(pMember->f_Float()), ==, fg_BitCast<uint64>(Value.m_Value));
					}

					for (CStr const &Name : {CStr("MaxInt64"), CStr("Exponent text"), CStr("Escaped text")})
					{
						DMibTestPath(Name);
						auto const *pMember = _Json.f_GetMember(Name);
						DMibAssertTrue(pMember);
						DMibExpect(*pMember, ==, *Numbers.f_GetMember(Name));
					}
				}
			;

			fCheck("jsonb", Actual.m_Jsonb);
			fCheck("jsonb[]", *Actual.m_JsonbArray.m_Values[0]);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("JSON floats that need 17 significant digits read back exactly") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&gc_JsonValueSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			struct CValue
			{
				CStr m_Name;
				fp64 m_Value;
			};

			CValue const Values[] =
				{
					{"Max", fp64::fs_LimitMax()}
					, {"NegativeMax", -fp64::fs_LimitMax()}
					, {"TenthPlusFifth", fp64(0.1) + fp64(0.2)}
					, {"SeventeenDigits", fp64(1.2345678901234567)}
					, {"Third", fp64(1.0 / 3.0)}
					, {"LargeSeventeenDigits", fp64(1.2345678901234567e200)}
					, {"SmallSeventeenDigits", fp64(1.2345678901234567e-200)}
					, {"MinNormal", fp64(2.2250738585072014e-308)}
					, {"MinDenormal", fp64(4.9406564584124654e-324)}
				}
			;

			NEncoding::CJsonSorted Numbers(NEncoding::EJsonType_Object);
			NEncoding::CJsonOrdered OrderedNumbers(NEncoding::EJsonType_Object);
			for (auto const &Value : Values)
			{
				Numbers[Value.m_Name] = Value.m_Value;
				OrderedNumbers[Value.m_Name] = Value.m_Value;
			}

			CJsonValueRow Expected{.m_ID = 1, .m_Json = OrderedNumbers, .m_Jsonb = Numbers};
			Expected.m_JsonbArray.m_Values.f_Insert(Numbers);
			co_await Database.f_Insert<gc_InsertJsonValue>(fg_TempCopy(Expected));

			CSqlRawResult Text = co_await Database.f_QueryRaw(CStr("SELECT (jsonb->'TenthPlusFifth')::text, (json->'TenthPlusFifth')::text FROM json_values"));
			DMibExpect(Text.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("0.30000000000000004"));
			DMibExpect(Text.m_Rows[0].m_Values[1].f_GetAsType<CStr>(), ==, CStr("0.30000000000000004"));

			auto Actual = co_await Database.f_QueryOne<gc_SelectJsonValueByID>(int64(1));
			DMibAssert(Actual.m_JsonbArray.m_Values.f_GetLen(), ==, umint(1));

			auto fCheck = [&](CStr const &_Column, auto const &_Json)
				{
					DMibTestPath(_Column);
					for (auto const &Value : Values)
					{
						DMibTestPath(Value.m_Name);
						auto const *pMember = _Json.f_GetMember(Value.m_Name);
						DMibAssertTrue(pMember && pMember->f_IsFloat());
						DMibExpect(fg_BitCast<uint64>(pMember->f_Float()), ==, fg_BitCast<uint64>(Value.m_Value));
					}
				}
			;

			fCheck("json", Actual.m_Json);
			fCheck("jsonb", Actual.m_Jsonb);
			fCheck("jsonb[]", *Actual.m_JsonbArray.m_Values[0]);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Mutation returning a value whose mapped conversion throws fails the operation") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_CheckedSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			co_await Database.f_ExecuteRaw(CStr("INSERT INTO checked_values (id, version, value) VALUES (1, 1, -5)"));

			CStr Error = co_await NMib::NSQL::NTest::NDatabaseBackend::fg_CallOnOtherActor
				(
					[Database]() mutable -> TCFuture<CStr>
					{
						auto Result = co_await Database.template f_UpdateReturning
							<
								&NMib::NSQL::NTest::NDatabaseBackend::CCheckedRow::m_Value
								, NMib::NSQL::NTest::NDatabaseBackend::gc_UpdateCheckedVersionByID
							>
							(int64(2), NMib::NSQL::NTest::NDatabaseBackend::CCheckedValue{.m_Value = 1}).f_Wrap()
						;
						co_return Result ? CStr() : Result.f_GetExceptionStr();
					}
				)
			;
			DMibExpect(Error, ==, CStr("Stored checked value is out of range"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Same-shaped tables keep separate prepared statements") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseSameShapedTablePreparedCache(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Upsert into a table named excluded") -> TCFuture<void>
		{
			co_await NMib::NSQL::NTest::NDatabaseBackend::fg_TestSqlDatabaseUpsertIntoTableNamedExcluded(fCreateBackend);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Transaction scope that handled a failed statement rolls back to its savepoint") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto Transaction = co_await Database.f_BeginTransaction();
			co_await Transaction.f_ExecuteRaw(CStr("INSERT INTO people (id, email) VALUES (1001, 'scope-release-before@example.com')"));

			auto ScopeResult = co_await Transaction.f_WithTransaction
				(
					[](CSqlTransaction _Transaction) -> TCFuture<void>
					{
						co_await _Transaction.f_ExecuteRaw(CStr("INSERT INTO people (id, email) VALUES (1002, 'scope-release-inside@example.com')"));

						auto DuplicateResult = co_await _Transaction.f_ExecuteRaw(CStr("INSERT INTO people (id, email) VALUES (1001, 'scope-release-duplicate@example.com')")).f_Wrap();
						DMibExpect(bool(DuplicateResult), ==, false);

						co_return {};
					}
				)
				.f_Wrap()
			;
			DMibExpect(bool(ScopeResult), ==, false);

			co_await Transaction.f_ExecuteRaw(CStr("INSERT INTO people (id, email) VALUES (1003, 'scope-release-after@example.com')"));
			co_await Transaction.f_Commit();

			CSqlRawResult People = co_await Database.f_QueryRaw(CStr("SELECT id FROM people WHERE id IN (1001, 1002, 1003) ORDER BY id"));
			DMibAssert(People.m_Rows.f_GetLen(), ==, umint(2));
			DMibExpect(People.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1001));
			DMibExpect(People.m_Rows[1].m_Values[0].f_GetAsType<int64>(), ==, int64(1003));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Returned value outside its field's range or infinite fails the mutation") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&gc_ReturningNarrowSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			// The SQL SMALLINT can hold a value that the mapped int8 field cannot.
			co_await Database.f_ExecuteRaw
				(
					CStr
					(
						"INSERT INTO returning_narrow (code, small, day, at, days) VALUES "
						"('wide', 200, '2020-01-01', '2020-01-01 00:00:00+00', '{2020-01-01}'), "
						"('narrow', 5, '2020-01-02', '2020-01-02 00:00:00+00', '{2020-01-02}'), "
						"('infinite_day', 1, 'infinity', '2020-01-03 00:00:00+00', '{2020-01-03}'), "
						"('infinite_at', 1, '2020-01-04', '-infinity', '{2020-01-04}'), "
						"('infinite_days', 1, '2020-01-05', '2020-01-05 00:00:00+00', '{2020-01-05,infinity}')"
					)
				)
			;

			{
				DMibTestPath("Standalone");

				auto DeleteResult = co_await Database.template f_DeleteReturning<&CReturningNarrowRow::m_Small, gc_DeleteReturningNarrowByCode>(CStr("wide")).f_Wrap();
				DMibExpect(bool(DeleteResult), ==, false);

				auto UpdateResult = co_await Database.template f_UpdateReturning<&CReturningNarrowRow::m_Small, gc_UpdateReturningNarrowCodeByCode>(CStr("wide-updated"), CStr("wide"))
					.f_Wrap()
				;
				DMibExpect(bool(UpdateResult), ==, false);

				CSqlRawResult Codes = co_await Database.f_QueryRaw(CStr("SELECT code FROM returning_narrow WHERE small = 200"));
				DMibAssert(Codes.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Codes.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("wide"));
			}

			{
				DMibTestPath("In a transaction");

				auto Transaction = co_await Database.f_BeginTransaction();
				auto DeleteResult = co_await Transaction.template f_DeleteReturning<&CReturningNarrowRow::m_Small, gc_DeleteReturningNarrowByCode>(CStr("wide")).f_Wrap();
				DMibExpect(bool(DeleteResult), ==, false);
				co_await Transaction.f_Rollback();

				CSqlRawResult Count = co_await Database.f_QueryRaw(CStr("SELECT count(*) FROM returning_narrow WHERE code = 'wide'"));
				DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));
			}

			{
				DMibTestPath("Infinite");

				auto DayResult = co_await Database.template f_DeleteReturning<&CReturningNarrowRow::m_Day, gc_DeleteReturningNarrowByCode>(CStr("infinite_day")).f_Wrap();
				DMibExpect(bool(DayResult), ==, false);

				auto AtResult = co_await Database.template f_DeleteReturning<&CReturningNarrowRow::m_At, gc_DeleteReturningNarrowByCode>(CStr("infinite_at")).f_Wrap();
				DMibExpect(bool(AtResult), ==, false);

				auto DaysResult = co_await Database.template f_DeleteReturning<&CReturningNarrowRow::m_Days, gc_DeleteReturningNarrowByCode>(CStr("infinite_days")).f_Wrap();
				DMibExpect(bool(DaysResult), ==, false);

				CSqlRawResult Count = co_await Database.f_QueryRaw(CStr("SELECT count(*) FROM returning_narrow WHERE code LIKE 'infinite%'"));
				DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(3));
			}

			CSqlDate Day = co_await Database.template f_UpdateReturning<&CReturningNarrowRow::m_Day, gc_UpdateReturningNarrowCodeByCode>(CStr("narrow"), CStr("narrow"));
			DMibExpect(Day.m_Time, ==, NTime::CTimeConvert::fs_CreateTime(2020, 1, 2));

			NTime::CTime At = co_await Database.template f_UpdateReturning<&CReturningNarrowRow::m_At, gc_UpdateReturningNarrowCodeByCode>(CStr("narrow"), CStr("narrow"));
			DMibExpect(At, ==, NTime::CTimeConvert::fs_CreateTime(2020, 1, 2));

			TCSqlArray<CSqlDate> Days = co_await Database.template f_UpdateReturning<&CReturningNarrowRow::m_Days, gc_UpdateReturningNarrowCodeByCode>(CStr("narrow"), CStr("narrow"));
			DMibAssert(Days.m_Values.f_GetLen(), ==, umint(1));
			DMibExpect((*Days.m_Values[0]).m_Time, ==, NTime::CTimeConvert::fs_CreateTime(2020, 1, 2));

			int8 Small = co_await Database.template f_DeleteReturning<&CReturningNarrowRow::m_Small, gc_DeleteReturningNarrowByCode>(CStr("narrow"));
			DMibExpect(Small, ==, int8(5));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Abandoned select stream") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			for (uint64 iIteration = 0; iIteration < 129; ++iIteration)
			{
				NMib::NSQL::NTest::NDatabaseBackend::CPersonRow Person;
				Person.m_Email = "abandoned-stream@example.com";
				co_await Database.f_Insert(NMib::NSQL::NTest::NDatabaseBackend::gc_PersonTable, fg_Move(Person));
			}

			{
				auto Rows = Database.f_Query<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("abandoned-stream@example.com"));
				auto iBatch = co_await fg_Move(Rows).f_GetSimpleIterator();
				DMibExpect(bool(iBatch), ==, true);
			}

			NMib::NSQL::NTest::NDatabaseBackend::CPersonRow Person;
			Person.m_Email = "after-abandoned-stream@example.com";
			co_await Database.f_Insert(NMib::NSQL::NTest::NDatabaseBackend::gc_PersonTable, fg_Move(Person));

			auto Rows = Database.f_Query<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("after-abandoned-stream@example.com"));
			umint nRows = 0;
			for (auto iBatch = co_await fg_Move(Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
			{
				for (auto const &pRow : *iBatch)
				{
					++nRows;
					DMibExpect(pRow->m_Data.m_Email, ==, NStr::CStr("after-abandoned-stream@example.com"));
				}
			}

			DMibExpect(nRows, ==, umint(1));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("PostgreSQL parity") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			co_await NMib::NSQL::NTest::NPostgresDatabase::fg_RunPostgresParityTests(fg_Move(Database));

			co_return {};
		};

		co_return {};
	}

	using FPostgresIntegrationCases = TCFuture<void>(*)(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings);

	struct CPostgresIntegrationGroup
	{
		ch8 const *m_pName;
		ch8 const *m_pDirectoryName;
		FPostgresIntegrationCases m_fCases;
	};

	constexpr CPostgresIntegrationGroup gc_PostgresIntegrationGroups[] =
		{
			{"basics", "Basics", &fg_TestPostgresIntegrationBasics}
			, {"migrations", "Migrations", &fg_TestPostgresIntegrationMigrations}
			, {"schema validation", "SchemaValidation", &fg_TestPostgresIntegrationSchemaValidation}
			, {"column drops", "ColumnDrops", &fg_TestPostgresIntegrationColumnDrops}
			, {"foreign keys", "ForeignKeys", &fg_TestPostgresIntegrationForeignKeys}
			, {"indexes and constraints", "IndexesAndConstraints", &fg_TestPostgresIntegrationIndexesAndConstraints}
			, {"adoption", "Adoption", &fg_TestPostgresIntegrationAdoption}
			, {"adoption refusals", "AdoptionRefusals", &fg_TestPostgresIntegrationAdoptionRefusals}
			, {"raw SQL", "RawSql", &fg_TestPostgresIntegrationRawSql}
			, {"pooled connections", "PooledConnections", &fg_TestPostgresIntegrationPooledConnections}
			, {"rebuild concurrency", "RebuildConcurrency", &fg_TestPostgresIntegrationRebuildConcurrency}
			, {"untracked table objects", "UntrackedTableObjects", &fg_TestPostgresIntegrationUntrackedTableObjects}
			, {"untracked foreign keys", "UntrackedForeignKeys", &fg_TestPostgresIntegrationUntrackedForeignKeys}
		}
	;

	TCFuture<void> fg_RunPostgresDatabaseIntegrationScenario(bool _bTLS, CPostgresIntegrationGroup _Group)
	{
		DMibTestPath(_bTLS ? "runs typed backend tests with TLS" : "runs typed backend tests without TLS");
		co_await fg_WithPostgresTestServer
			(
				{
					.m_DirectoryName = fg_Format("PostgresDatabase_{}_{}", _Group.m_pDirectoryName, _bTLS ? "TLS" : "NoTLS")
					, .m_bTLS = _bTLS
					, .m_MissingExecutableWarning = "Warning: Failed to find postgres executables, disabling database backend tests\n"
				}
				, g_ActorFunctor / [fCases = _Group.m_fCases](CPostgresConnectionSettings _Settings) -> TCFuture<void>
				{
					auto CaptureScope = co_await g_CaptureExceptions;

					TCActor<CPostgresClientActor> Client = fg_CreatePostgresClient();
					auto CleanupClient = co_await fg_AsyncDestroy(Client);
					co_await Client(&CPostgresClientActor::f_Connect, CPostgresConnectionSettings(_Settings)).f_Timeout(gc_Timeout, "Timed out connecting PostgreSQL reset client");

					co_await fCases(Client, _Settings);

					co_await fg_Move(Client).f_Destroy();
					CleanupClient.f_Clear();

					co_return {};
				}
			)
		;

		co_return {};
	}

	struct CPostgresDatabase_Tests : public NMib::NTest::CTest
	{
		void f_DoTests();
	};

	void CPostgresDatabase_Tests::f_DoTests()
	{
		DMibTestSuite("Postgres rejects zero-sized connection pool") -> TCFuture<void>
		{
			CPostgresDatabaseBackendSettings Settings;
			Settings.m_ConnectionPoolSize = 0;

			CSqlDatabaseClient Database(fg_CreateDatabaseBackendPostgres(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings)));
			auto OpenResult = co_await Database.f_Open().f_Wrap();

			DMibExpectException(OpenResult.f_Access(), DMibErrorDatabaseInstance("PostgreSQL connection pool size must be at least 1"));

			co_return {};
		};

		DMibTestSuite("Postgres rejects zero select rows per batch") -> TCFuture<void>
		{
			CPostgresDatabaseBackendSettings Settings;
			Settings.m_nSelectRowsPerBatch = 0;

			CSqlDatabaseClient Database(fg_CreateDatabaseBackendPostgres(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings)));
			auto OpenResult = co_await Database.f_Open().f_Wrap();

			DMibExpectException(OpenResult.f_Access(), DMibErrorDatabaseInstance("PostgreSQL select rows per batch must be at least 1"));

			co_return {};
		};

		DMibTestSuite("Postgres rejects zero pipeline length") -> TCFuture<void>
		{
			CPostgresDatabaseBackendSettings Settings;
			Settings.m_nPipelineLength = 0;

			CSqlDatabaseClient Database(fg_CreateDatabaseBackendPostgres(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings)));
			auto OpenResult = co_await Database.f_Open().f_Wrap();

			DMibExpectException(OpenResult.f_Access(), DMibErrorDatabaseInstance("PostgreSQL pipeline length must be at least 1"));

			co_return {};
		};

		for (CPostgresIntegrationGroup const &Group : gc_PostgresIntegrationGroups)
		{
			DMibTestSuite("Postgres database backend integration {} no TLS"_f << Group.m_pName) -> TCFuture<void>
			{
				co_await fg_RunPostgresDatabaseIntegrationScenario(false, Group);

				co_return {};
			};

			DMibTestSuite("Postgres database backend integration {} TLS"_f << Group.m_pName) -> TCFuture<void>
			{
				co_await fg_RunPostgresDatabaseIntegrationScenario(true, Group);

				co_return {};
			};
		}
	}

	DMibTestRegister(CPostgresDatabase_Tests, Malterlib::SQL);
}
