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
	// The CHECK waits for an advisory lock, which lets a test hold the rebuild in the middle of copying the rows.
	constexpr auto gc_RebuildPauseTable = fg_SqlTable<CFkRetargetParentRow>
		(
			gc_Str<"rebuild_pause">
			, fg_SqlColumns(fg_SqlColumn(gc_Str<"id">, &CFkRetargetParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement))
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlCheck(gc_Str<"rebuild_pause_check">, gc_Str<"rebuild_pause_wait(id)">))
		)
	;
	constexpr auto gc_RebuildPauseV1SchemaVersion = fg_SqlSchemaVersion(gc_Str<"rebuild_pause_0001">, fg_SqlDatabase(gc_Str<"rebuild_pause_database">, gc_RebuildPauseTable));
	constexpr auto gc_RebuildPauseV2SchemaVersion = fg_SqlSchemaVersion(gc_Str<"rebuild_pause_0002">, fg_SqlDatabase(gc_Str<"rebuild_pause_database">, gc_RebuildPauseTable));
	constexpr auto gc_RebuildPauseV1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_RebuildPauseV1SchemaVersion));
	constexpr auto gc_RebuildPauseSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_RebuildPauseV1SchemaVersion)
			, fg_SqlSchemaMigration(gc_RebuildPauseV2SchemaVersion, fg_SqlRebuildTable(gc_Str<"rebuild_pause">))
		)
	;

	// Poll pg_locks on the server so the test can wait until another session blocks on the specified lock.
	TCFuture<void> fg_PostgresWaitForUngrantedLock(TCActor<CPostgresClientActor> _Client, CStr _Condition)
	{
		co_await _Client
			(
				&CPostgresClientActor::f_Execute
				, "DO $$DECLARE Deadline timestamptz := clock_timestamp() + interval '10 seconds'; BEGIN "
				"WHILE NOT EXISTS (SELECT FROM pg_locks WHERE NOT granted AND {}) LOOP "
				"IF clock_timestamp() > Deadline THEN RAISE EXCEPTION 'No session waited for the lock'; END IF; "
				"PERFORM pg_sleep(0.001); "
				"END LOOP; END$$"_f
				<< _Condition
			)
			.f_Timeout(gc_Timeout + gc_Timeout, "Timed out waiting for a blocked lock request in pg_locks")
		;

		co_return {};
	}

	TCFuture<void> fg_TestPostgresIntegrationPooledConnections(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings)
	{
		auto CaptureScope = co_await g_CaptureExceptions;
		auto fCreateBackend = fg_PostgresBackendFactory(_Settings);

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Pooled statements are prepared again after a schema change") -> TCFuture<void>
		{
			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_Version1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			CSqlDatabaseClient LatestDatabase
				(
					fg_CreateDatabaseBackendPostgres
					(
						&NMib::NSQL::NTest::NMigrations::gc_SchemaVersions
						, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1}
					)
				)
			;
			co_await LatestDatabase.f_Open();

			auto Before = co_await LatestDatabase.f_QueryRaw(CStr("SELECT * FROM users"));
			DMibExpect(Before.m_Columns.f_GetLen(), ==, umint(3));

			co_await LatestDatabase.f_ApplySchema();

			auto After = co_await LatestDatabase.f_QueryRaw(CStr("SELECT * FROM users")).f_Wrap();
			DMibAssertTrue(bool(After));
			DMibExpect(After->m_Columns.f_GetLen(), ==, umint(4));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Failed apply rolls back and keeps its pooled connection") -> TCFuture<void>
		{
			CSqlDatabaseClient Database
				(
					fg_CreateDatabaseBackendPostgres(&gc_ReturningNarrowSchemaVersions, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1})
				)
			;
			co_await Database.f_Open();

			co_await Database.f_ExecuteRaw(CStr("CREATE MATERIALIZED VIEW returning_narrow AS SELECT 1::int8 AS id"));

			auto FirstPidResult = co_await Database.f_QueryRaw(CStr("SELECT pg_backend_pid()::int8 AS value"));
			int64 FirstPid = FirstPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();

			auto SecondPidResult = co_await Database.f_QueryRaw(CStr("SELECT pg_backend_pid()::int8 AS value"));
			int64 SecondPid = SecondPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			co_await Database.f_ExecuteRaw(CStr("DROP MATERIALIZED VIEW returning_narrow"));

			DMibExpectFalse(bool(ApplyResult));
			DMibExpect(SecondPid, ==, FirstPid);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Concurrent schema application") -> TCFuture<void>
		{
			CSqlDatabaseClient FirstDatabase(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			CSqlDatabaseClient SecondDatabase(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await FirstDatabase.f_Open();
			co_await SecondDatabase.f_Open();

			auto FirstApply = FirstDatabase.f_ApplySchema();
			auto SecondApply = SecondDatabase.f_ApplySchema();
			auto FirstResult = co_await fg_Move(FirstApply).f_Wrap();
			auto SecondResult = co_await fg_Move(SecondApply).f_Wrap();
			DMibExpect(bool(FirstResult), ==, true);
			DMibExpect(bool(SecondResult), ==, true);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Pooled connection the server closed is connected again at checkout") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendPostgres
				(
					&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions
					, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1}
				)
			;
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();

			// The server can report termination before the pool receives the socket close. A checkout during that gap can fail and trigger a
			// reconnect. Retry with a fresh session until the pool handles the close first or the deadline expires.
			NTime::CStopwatch Stopwatch(true);
			int64 FirstPid = 0;
			umint nTerminatedRows = 0;
			CStr TerminatedValue;
			TCAsyncResult<CSqlRawResult> SecondPidResult;
			for (;;)
			{
				auto FirstPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
				FirstPid = FirstPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

				// With a timeout, the server returns once the session has ended.
				auto Terminated = co_await _Client(&CPostgresClientActor::f_Execute, "SELECT pg_terminate_backend({}, 10000)::text AS value"_f << FirstPid);
				nTerminatedRows = Terminated.m_Rows.f_GetLen();
				if (nTerminatedRows != 1)
					break;

				TerminatedValue = Terminated.m_Rows[0].m_Values[0].f_GetAsType<CStr>();
				if (TerminatedValue != "true")
					break;

				SecondPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value")).f_Wrap();
				if (SecondPidResult || Stopwatch.f_GetTime() > gc_Timeout)
					break;
			}

			DMibAssert(nTerminatedRows, ==, umint(1));
			DMibExpect(TerminatedValue, ==, CStr("true"));
			DMibExpect(bool(SecondPidResult), ==, true);
			if (SecondPidResult)
				DMibExpect(SecondPidResult->m_Rows[0].m_Values[0].f_GetAsType<int64>(), !=, FirstPid);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Prepared select whose result type changed recovers") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendPostgres
				(
					&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions
					, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1}
				)
			;
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			NStr::CStr Email("stale-prepared@example.com");
			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(fg_TempCopy(Email));

			// Both transactions use the same connection, so the second can reuse the first transaction's prepared statement.
			for (umint iTransaction = 0; iTransaction < 2; ++iTransaction)
			{
				DMibTestPath("Transaction {}"_f << iTransaction);
				auto Transaction = co_await Database.f_BeginReadTransaction();
				auto Row = co_await Transaction.template f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
				DMibExpect(Row.m_Email, ==, Email);
				co_await Transaction.f_Commit();
			}

			co_await Database.f_ExecuteRaw(NStr::CStr("ALTER TABLE people ALTER COLUMN email TYPE varchar(320)"));

			{
				auto Transaction = co_await Database.f_BeginReadTransaction();
				auto StaleResult = co_await Transaction.template f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email)).f_Wrap();
				DMibExpect(bool(StaleResult) || StaleResult.f_GetExceptionStr().f_Find("cached plan") >= aint(0), ==, true);
				co_await Transaction.f_Rollback();
			}

			auto Transaction = co_await Database.f_BeginReadTransaction();
			auto Row = co_await Transaction.template f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
			DMibExpect(Row.m_Email, ==, Email);
			co_await Transaction.f_Commit();

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Statement error keeps the pooled connection") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendPostgres
				(
					&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions
					, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1}
				)
			;
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();
			co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("CREATE UNIQUE INDEX people_email_unique ON people (email)"));

			NStr::CStr Email("unique-violation@example.com");
			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(fg_TempCopy(Email));

			auto FirstPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			int64 FirstPid = FirstPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			auto DuplicateResult = co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(fg_TempCopy(Email)).f_Wrap();
			DMibAssertFalse(bool(DuplicateResult));
			auto ErrorData = fg_TryGetSqlErrorData(DuplicateResult.f_GetException());
			DMibAssertTrue(bool(ErrorData));
			DMibExpect(ErrorData->m_BackendCode, ==, NStr::CStr("23505"));

			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("after-unique-violation@example.com"));
			auto Row = co_await Database.f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
			DMibExpect(Row.m_Email, ==, Email);

			auto SecondPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			DMibExpect(SecondPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, FirstPid);

			// A zero socket timeout also removes the deadline for waiting on a command during session recovery.
			CPostgresConnectionSettings NoTimeoutSettings(_Settings);
			NoTimeoutSettings.m_SocketTimeout = 0.0;
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> NoTimeoutBackend = fg_CreateDatabaseBackendPostgres
				(
					&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions
					, {.m_ConnectionSettings = fg_Move(NoTimeoutSettings), .m_ConnectionPoolSize = 1}
				)
			;
			CSqlDatabaseClient NoTimeoutDatabase(fg_TempCopy(NoTimeoutBackend));
			co_await NoTimeoutDatabase.f_Open();
			co_await NoTimeoutDatabase.f_ApplySchema();

			auto NoTimeoutPidResult = co_await NoTimeoutDatabase.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			int64 NoTimeoutPid = NoTimeoutPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			auto NoTimeoutDuplicateResult = co_await NoTimeoutDatabase.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(fg_TempCopy(Email)).f_Wrap();
			DMibExpect(bool(NoTimeoutDuplicateResult), ==, false);

			co_await NoTimeoutDatabase.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("after-unique-violation-no-timeout@example.com"));
			auto NoTimeoutSecondPidResult = co_await NoTimeoutDatabase.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			DMibExpect(NoTimeoutSecondPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, NoTimeoutPid);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Stale cached statement recovers without connecting again") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendPostgres
				(
					&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions
					, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1}
				)
			;
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			NStr::CStr Email("stale-pooled@example.com");
			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(fg_TempCopy(Email));

			auto FirstPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			int64 FirstPid = FirstPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			{
				DMibTestPath("Standalone");
				auto WarmRow = co_await Database.f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
				DMibExpect(WarmRow.m_Email, ==, Email);

				co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("ALTER TABLE people ALTER COLUMN email TYPE varchar(320)"));

				auto StaleResult = co_await Database.f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email)).f_Wrap();
				DMibAssertFalse(bool(StaleResult));
				auto ErrorData = fg_TryGetSqlErrorData(StaleResult.f_GetException());
				DMibAssertTrue(bool(ErrorData));
				DMibExpect(ErrorData->m_BackendCode, ==, NStr::CStr("0A000"));

				auto Row = co_await Database.f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
				DMibExpect(Row.m_Email, ==, Email);
			}

			// Transactions run their selects as statements the pool caches by name.
			{
				DMibTestPath("Transaction");
				for (umint iTransaction = 0; iTransaction < 2; ++iTransaction)
				{
					DMibTestPath("Transaction {}"_f << iTransaction);
					auto Transaction = co_await Database.f_BeginReadTransaction();
					auto Row = co_await Transaction.template f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
					DMibExpect(Row.m_Email, ==, Email);
					co_await Transaction.f_Commit();
				}

				co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("ALTER TABLE people ALTER COLUMN email TYPE text"));

				{
					auto Transaction = co_await Database.f_BeginReadTransaction();
					auto StaleResult = co_await Transaction.template f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email)).f_Wrap();
					DMibAssertFalse(bool(StaleResult));
					auto ErrorData = fg_TryGetSqlErrorData(StaleResult.f_GetException());
					DMibAssertTrue(bool(ErrorData));
					DMibExpect(ErrorData->m_BackendCode, ==, NStr::CStr("0A000"));
					co_await Transaction.f_Rollback();
				}

				auto Transaction = co_await Database.f_BeginReadTransaction();
				auto Row = co_await Transaction.template f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
				DMibExpect(Row.m_Email, ==, Email);
				co_await Transaction.f_Commit();
			}

			auto SecondPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			DMibExpect(SecondPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, FirstPid);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Connection lost during an operation is connected again") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendPostgres
				(
					&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions
					, {.m_ConnectionSettings = CPostgresConnectionSettings(_Settings), .m_ConnectionPoolSize = 1}
				)
			;
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto FirstPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			int64 FirstPid = FirstPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			// The server reports the termination with an ErrorResponse and closes the socket before ReadyForQuery.
			auto TerminateResult = co_await Database.f_ExecuteRaw(NStr::CStr("SELECT pg_terminate_backend(pg_backend_pid())")).f_Wrap();
			DMibExpectFalse(bool(TerminateResult));

			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("after-connection-lost@example.com"));

			auto SecondPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			DMibExpect(SecondPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), !=, FirstPid);

			co_return {};
		};

		co_return {};
	}

	TCFuture<void> fg_TestPostgresIntegrationRebuildConcurrency(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings)
	{
		auto CaptureScope = co_await g_CaptureExceptions;
		auto fCreateBackend = fg_PostgresBackendFactory(_Settings);

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild restores the table privileges exactly") -> TCFuture<void>
		{
			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_RebuildVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();

				co_await Version1Database.f_ExecuteRaw(CStr("REVOKE ALL ON rebuild_test FROM PUBLIC"));
				co_await Version1Database.f_ExecuteRaw(CStr("GRANT SELECT ON rebuild_test TO PUBLIC"));
				co_await Version1Database.f_ExecuteRaw(CStr("GRANT UPDATE (token) ON rebuild_test TO PUBLIC"));
				co_await Version1Database.f_ExecuteRaw(CStr("GRANT SELECT (ctid) ON rebuild_test TO PUBLIC"));
				co_await Version1Database.f_ExecuteRaw(CStr("ALTER DEFAULT PRIVILEGES GRANT INSERT ON TABLES TO PUBLIC"));
			}

			CSqlDatabaseClient Version2Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_RebuildSchemaVersions));
			co_await Version2Database.f_Open();
			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			co_await Version2Database.f_ExecuteRaw(CStr("ALTER DEFAULT PRIVILEGES REVOKE INSERT ON TABLES FROM PUBLIC"));
			DMibAssertTrue(bool(ApplyResult));

			auto Privileges = co_await Version2Database.f_QueryRaw
				(
					CStr
					(
						"SELECT has_table_privilege('public', 'rebuild_test', 'SELECT')::text AS select_value, "
						"has_table_privilege('public', 'rebuild_test', 'INSERT')::text AS insert_value, "
						"has_column_privilege('public', 'rebuild_test', 'token', 'UPDATE')::text AS update_value"
					)
				)
			;
			DMibExpect(Privileges.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("true"));
			DMibExpect(Privileges.m_Rows[0].m_Values[1].f_GetAsType<CStr>(), ==, CStr("false"));
			DMibExpect(Privileges.m_Rows[0].m_Values[2].f_GetAsType<CStr>(), ==, CStr("true"));

			auto SystemColumnPrivileges = co_await Version2Database.f_QueryRaw
				(
					CStr
					(
						"SELECT count(*)::text AS value FROM pg_attribute AS Column_ CROSS JOIN LATERAL aclexplode(Column_.attacl) AS Grant_ "
						"WHERE Column_.attrelid = 'rebuild_test'::regclass AND Column_.attname = 'ctid' AND Grant_.grantee = 0 AND Grant_.privilege_type = 'SELECT'"
					)
				)
			;
			DMibExpect(SystemColumnPrivileges.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("1"));

			// The sequence owner retains SELECT and UPDATE, including the UPDATE privilege needed by setval.
			auto SequencePrivileges = co_await Version2Database.f_QueryRaw
				(
					CStr
					(
						"SELECT string_agg(Grant_.privilege_type, ',' ORDER BY Grant_.privilege_type) AS value FROM pg_class AS Sequence_ "
						"CROSS JOIN LATERAL aclexplode(COALESCE(Sequence_.relacl, acldefault('s', Sequence_.relowner))) AS Grant_ "
						"WHERE Sequence_.oid = pg_get_serial_sequence('rebuild_test', 'id')::regclass AND Grant_.grantee = Sequence_.relowner"
					)
				)
			;
			DMibExpect(SequencePrivileges.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("SELECT,UPDATE,USAGE"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild keeps other sessions from allocating from the sequence it replaces") -> TCFuture<void>
		{
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS rebuild_pause"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS schema_migrations"));
			co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, CStr
					(
						"CREATE OR REPLACE FUNCTION rebuild_pause_wait(bigint) RETURNS boolean LANGUAGE plpgsql "
						"AS $$BEGIN PERFORM pg_advisory_xact_lock_shared(7316001); RETURN true; END$$"
					)
				)
			;

			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&gc_RebuildPauseV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("INSERT INTO rebuild_pause DEFAULT VALUES"));

			// The rebuild waits in the CHECK while it copies the rows, after it has read the sequence.
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("SELECT pg_advisory_lock(7316001)"));

			CSqlDatabaseClient Database(fCreateBackend(&gc_RebuildPauseSchemaVersions));
			co_await Database.f_Open();
			auto Apply = Database.f_ApplySchema();

			co_await fg_PostgresWaitForUngrantedLock
				(
					_Client
					, CStr("locktype = 'advisory' AND objid = 7316001 AND database = (SELECT oid FROM pg_database WHERE datname = current_database())")
				)
			;

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("SET lock_timeout = '200ms'"));
			auto NextResult = co_await _Client(&CPostgresClientActor::f_Execute, CStr("SELECT nextval('rebuild_pause_id_seq')::text")).f_Wrap();
			DMibExpect(bool(NextResult), ==, false);
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("RESET lock_timeout"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("SELECT pg_advisory_unlock(7316001)"));

			auto ApplyResult = co_await fg_Move(Apply).f_Wrap();
			DMibExpect(bool(ApplyResult), ==, true);

			co_await Database.f_ExecuteRaw(CStr("INSERT INTO rebuild_pause DEFAULT VALUES"));
			CSqlRawResult Inserted = co_await Database.f_QueryRaw(CStr("SELECT max(id)::text AS value FROM rebuild_pause"));
			DMibAssert(Inserted.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Inserted.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("2"));

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS rebuild_pause"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP FUNCTION IF EXISTS rebuild_pause_wait(bigint)"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild replays a foreign key of another table that another session changes while the rebuild waits for it") -> TCFuture<void>
		{
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("CREATE TABLE adopt_existing (id bigint PRIMARY KEY, value text NOT NULL)"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("CREATE TABLE adopt_existing_child (parent_id bigint REFERENCES adopt_existing (id))"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("INSERT INTO adopt_existing (id, value) VALUES (1, 'seed')"));

			TCActor<CPostgresClientActor> OtherClient = fg_CreatePostgresClient();
			auto CleanupOtherClient = co_await fg_AsyncDestroy(OtherClient);
			co_await OtherClient(&CPostgresClientActor::f_Connect, CPostgresConnectionSettings(_Settings)).f_Timeout(gc_Timeout, "Timed out connecting PostgreSQL client");

			// Keep the foreign key change uncommitted until adoption blocks on a table lock.
			co_await OtherClient(&CPostgresClientActor::f_Execute, CStr("BEGIN"));
			co_await OtherClient
				(
					&CPostgresClientActor::f_Execute
					, CStr("ALTER TABLE adopt_existing_child ALTER CONSTRAINT adopt_existing_child_parent_id_fkey DEFERRABLE INITIALLY DEFERRED")
				)
			;

			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_AdoptSchemaVersions));
			co_await Database.f_Open();
			auto Apply = Database.f_ApplySchema();

			co_await fg_PostgresWaitForUngrantedLock(_Client, CStr("locktype = 'relation' AND relation IN ('adopt_existing'::regclass, 'adopt_existing_child'::regclass)"));

			co_await OtherClient(&CPostgresClientActor::f_Execute, CStr("COMMIT"));

			auto ApplyResult = co_await fg_Move(Apply).f_Wrap();
			DMibExpect(bool(ApplyResult), ==, true);

			CSqlRawResult Definition = co_await Database.f_QueryRaw
				(
					CStr("SELECT pg_get_constraintdef(oid)::text AS value FROM pg_constraint WHERE conrelid = 'adopt_existing_child'::regclass AND contype = 'f'")
				)
			;
			DMibAssert(Definition.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Definition.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("FOREIGN KEY (parent_id) REFERENCES adopt_existing(id) DEFERRABLE INITIALLY DEFERRED"));

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS adopt_existing_child CASCADE"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS adopt_existing CASCADE"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild keeps the privileges that another session changes on a sequence while the rebuild waits for it") -> TCFuture<void>
		{
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP ROLE IF EXISTS mib_rebuild_sequence_user"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("CREATE ROLE mib_rebuild_sequence_user"));

			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_FkVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("GRANT SELECT ON SEQUENCE fk_parent_id_seq TO mib_rebuild_sequence_user"));

			TCActor<CPostgresClientActor> OtherClient = fg_CreatePostgresClient();
			auto CleanupOtherClient = co_await fg_AsyncDestroy(OtherClient);
			co_await OtherClient(&CPostgresClientActor::f_Connect, CPostgresConnectionSettings(_Settings)).f_Timeout(gc_Timeout, "Timed out connecting PostgreSQL client");

			// Commit the privilege changes only after the rebuild blocks. On PostgreSQL 18 the rebuild waits for a sequence lock. On earlier
			// servers it waits for the transaction and then encounters a concurrent catalog update.
			bool bPrivilegeChangesLock = co_await fg_PostgresServerVersionNum(_Client) >= 180000;
			co_await OtherClient(&CPostgresClientActor::f_Execute, CStr("BEGIN"));
			co_await OtherClient(&CPostgresClientActor::f_Execute, CStr("REVOKE SELECT ON SEQUENCE fk_parent_id_seq FROM mib_rebuild_sequence_user"));
			co_await OtherClient(&CPostgresClientActor::f_Execute, CStr("GRANT USAGE ON SEQUENCE fk_parent_id_seq TO mib_rebuild_sequence_user"));

			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_FkParentRebuildSchemaVersions));
			co_await Database.f_Open();
			auto Apply = Database.f_ApplySchema();

			co_await fg_PostgresWaitForUngrantedLock(_Client, CStr("((locktype = 'relation' AND relation = 'fk_parent_id_seq'::regclass) OR locktype = 'transactionid')"));

			co_await OtherClient(&CPostgresClientActor::f_Execute, CStr("COMMIT"));

			auto ApplyResult = co_await fg_Move(Apply).f_Wrap();
			DMibExpect(bool(ApplyResult), ==, bPrivilegeChangesLock);
			if (!ApplyResult)
				DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("tuple concurrently updated"), >=, aint(0));

			CSqlRawResult Privileges = co_await Database.f_QueryRaw
				(
					CStr
					(
						"SELECT has_sequence_privilege('mib_rebuild_sequence_user', 'fk_parent_id_seq', 'USAGE')::text || ':' "
						"|| has_sequence_privilege('mib_rebuild_sequence_user', 'fk_parent_id_seq', 'SELECT')::text AS value"
					)
				)
			;
			DMibAssert(Privileges.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Privileges.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("true:false"));

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS fk_child CASCADE"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS fk_parent CASCADE"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP ROLE IF EXISTS mib_rebuild_sequence_user"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild keeps another session from changing the privileges of a sequence after it has read them") -> TCFuture<void>
		{
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS rebuild_pause"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS schema_migrations"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP ROLE IF EXISTS mib_rebuild_sequence_user"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("CREATE ROLE mib_rebuild_sequence_user"));
			co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, CStr
					(
						"CREATE OR REPLACE FUNCTION rebuild_pause_wait(bigint) RETURNS boolean LANGUAGE plpgsql "
						"AS $$BEGIN PERFORM pg_advisory_xact_lock_shared(7316001); RETURN true; END$$"
					)
				)
			;

			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&gc_RebuildPauseV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("INSERT INTO rebuild_pause DEFAULT VALUES"));

			TCActor<CPostgresClientActor> OtherClient = fg_CreatePostgresClient();
			auto CleanupOtherClient = co_await fg_AsyncDestroy(OtherClient);
			co_await OtherClient(&CPostgresClientActor::f_Connect, CPostgresConnectionSettings(_Settings)).f_Timeout(gc_Timeout, "Timed out connecting PostgreSQL client");

			// The rebuild waits in the CHECK while it copies the rows, after it has read the privileges of the sequence.
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("SELECT pg_advisory_lock(7316001)"));

			CSqlDatabaseClient Database(fCreateBackend(&gc_RebuildPauseSchemaVersions));
			co_await Database.f_Open();
			auto Apply = Database.f_ApplySchema();

			co_await fg_PostgresWaitForUngrantedLock(_Client, CStr("locktype = 'advisory' AND objid = 7316001"));

			// On PostgreSQL 18 the grant waits for the sequence lock and applies to the replacement. On earlier servers the grant waits for the
			// catalog update and then fails.
			bool bPrivilegeChangesLock = co_await fg_PostgresServerVersionNum(_Client) >= 180000;
			TCFuture<CPostgresQueryResult> Grant = OtherClient(&CPostgresClientActor::f_Execute, CStr("GRANT USAGE ON SEQUENCE rebuild_pause_id_seq TO mib_rebuild_sequence_user"));
			co_await fg_PostgresWaitForUngrantedLock(_Client, CStr("locktype <> 'advisory'"));

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("SELECT pg_advisory_unlock(7316001)"));

			auto ApplyResult = co_await fg_Move(Apply).f_Wrap();
			DMibExpect(bool(ApplyResult), ==, true);

			auto GrantResult = co_await fg_Move(Grant).f_Wrap();
			DMibExpect(bool(GrantResult), ==, bPrivilegeChangesLock);
			if (!GrantResult)
				DMibExpect(GrantResult.f_GetExceptionStr().f_Find("tuple concurrently updated"), >=, aint(0));

			CSqlRawResult Privileges = co_await Database.f_QueryRaw(CStr("SELECT has_sequence_privilege('mib_rebuild_sequence_user', 'rebuild_pause_id_seq', 'USAGE')::text AS value"));
			DMibAssert(Privileges.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Privileges.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr(bPrivilegeChangesLock ? "true" : "false"));

			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS rebuild_pause"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP FUNCTION IF EXISTS rebuild_pause_wait(bigint)"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP ROLE IF EXISTS mib_rebuild_sequence_user"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Rebuild refuses to move a table to the session's default tablespace") -> TCFuture<void>
		{
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS untracked_rebuild CASCADE"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS untracked_rebuild_marker CASCADE"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS schema_migrations"));

			{
				CSqlDatabaseClient Version1Database(fCreateBackend(&gc_UntrackedRebuildV1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();
			}
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("INSERT INTO untracked_rebuild (id, note) VALUES (1, 'kept')"));

			// New sessions take the role's default_tablespace, and the client that cleans up must not create anything in it.
			auto CleanupTablespace = co_await fg_AsyncDestroy
				(
					[&]() -> TCFuture<void>
					{
						TCActor<CPostgresClientActor> ResetClient = _Client;
						co_await ResetClient(&CPostgresClientActor::f_Execute, CStr("ALTER ROLE CURRENT_USER RESET default_tablespace"));
						co_await ResetClient(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS untracked_rebuild CASCADE"));
						co_await ResetClient(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS untracked_rebuild_marker CASCADE"));
						co_await ResetClient(&CPostgresClientActor::f_Execute, CStr("DROP TABLE IF EXISTS schema_migrations"));
						co_await ResetClient(&CPostgresClientActor::f_Execute, CStr("DROP TABLESPACE IF EXISTS mib_rebuild_other"));
						co_return {};
					}
				)
			;
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("SET allow_in_place_tablespaces = on"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("CREATE TABLESPACE mib_rebuild_other LOCATION ''"));
			co_await _Client(&CPostgresClientActor::f_Execute, CStr("ALTER ROLE CURRENT_USER SET default_tablespace TO mib_rebuild_other"));

			CSqlDatabaseClient Database(fCreateBackend(&gc_UntrackedRebuildSchemaVersions));
			co_await Database.f_Open();
			auto ApplyResult = co_await Database.f_ApplySchema().f_Wrap();
			DMibAssertFalse(bool(ApplyResult));
			DMibExpect(ApplyResult.f_GetExceptionStr().f_Find("while default_tablespace is mib_rebuild_other"), >=, aint(0));

			auto Placement = co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, CStr("SELECT (reltablespace::text || ' ' || (SELECT count(*) FROM untracked_rebuild)::text)::text FROM pg_class WHERE oid = 'untracked_rebuild'::regclass")
				)
			;
			DMibAssert(Placement.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Placement.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("0 1"));

			co_return {};
		};

		co_return {};
	}
}
