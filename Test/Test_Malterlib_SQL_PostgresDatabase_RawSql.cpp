// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Test_Malterlib_SQL_PostgresDatabase_Shared.h"

using namespace NMib;
using namespace NMib::NContainer;
using namespace NMib::NConcurrency;
using namespace NMib::NSQL;
using namespace NMib::NSQL::NTest::NPostgres;
using namespace NMib::NStr;

namespace NMib::NSQL::NTest::NPostgresDatabase
{
	TCFuture<umint> fg_CountRawStreamRows(CSqlRawStream _Stream)
	{
		umint nRows = 0;
		for (auto iBatch = co_await fg_Move(_Stream.m_Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
			nRows += (*iBatch).f_GetLen();

		co_return nRows;
	}

	TCFuture<void> fg_TestPostgresIntegrationRawSql(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _Settings)
	{
		auto CaptureScope = co_await g_CaptureExceptions;
		auto fCreateBackend = fg_PostgresBackendFactory(_Settings);

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Raw DEALLOCATE ALL keeps ORM statements usable") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			for (umint iIteration = 0; iIteration < 3; ++iIteration)
				co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-deallocate-before@example.com"));

			co_await Database.f_ExecuteRaw(NStr::CStr("DEALLOCATE ALL"));

			for (umint iIteration = 0; iIteration < 3; ++iIteration)
				co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-deallocate-after@example.com"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Raw COPY fails without stalling the connection pool") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto CopyIn = co_await Database.f_QueryRawStream(NStr::CStr("COPY people (email) FROM STDIN")).f_Wrap();
			DMibExpect(bool(CopyIn), ==, false);

			auto CopyInExecute = co_await Database.f_ExecuteRaw(NStr::CStr("COPY people (email) FROM STDIN")).f_Wrap();
			DMibExpect(bool(CopyInExecute), ==, false);

			auto CopyOut = co_await Database.f_QueryRaw(NStr::CStr("COPY (SELECT 1) TO STDOUT")).f_Wrap();
			DMibExpect(bool(CopyOut), ==, false);

			auto After = co_await Database.f_QueryRaw(NStr::CStr("SELECT 1::int8 AS value"));
			DMibExpect(After.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestCategory("Raw COMMIT AND CHAIN ends the transaction but ROLLBACK TO SAVEPOINT does not") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			{
				auto Transaction = co_await Database.f_BeginTransaction();
				co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-chain-savepoint-before@example.com"));
				co_await Transaction.f_ExecuteRaw(NStr::CStr("SAVEPOINT postgres_chain_savepoint"));
				co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-chain-savepoint-undone@example.com"));
				co_await Transaction.f_ExecuteRaw(NStr::CStr("ROLLBACK TO SAVEPOINT postgres_chain_savepoint"));
				co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-chain-savepoint-after@example.com"));
				co_await Transaction.f_Commit();
			}

			auto SavepointCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM people WHERE email LIKE 'postgres-chain-savepoint-%'"));
			DMibExpect(SavepointCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));

			// This savepoint predates the first raw statement and must still preserve the transaction marker.
			{
				auto Transaction = co_await Database.f_BeginTransaction();
				co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-typed-savepoint-before@example.com"));
				NStr::CStr Savepoint = co_await Transaction.f_CreateSavepoint();
				co_await Transaction.f_ExecuteRaw("ROLLBACK TO SAVEPOINT {}"_f << Savepoint);
				co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-typed-savepoint-after@example.com"));
				co_await Transaction.f_Commit();
			}

			auto TypedSavepointCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM people WHERE email LIKE 'postgres-typed-savepoint-%'"));
			DMibExpect(TypedSavepointCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));

			// RESET ALL clears the marker. A later ROLLBACK TO SAVEPOINT must still distinguish the original transaction from a chained one.
			{
				auto Transaction = co_await Database.f_BeginTransaction();
				co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-reset-savepoint-before@example.com"));
				co_await Transaction.f_ExecuteRaw(NStr::CStr("RESET ALL"));
				co_await Transaction.f_ExecuteRaw(NStr::CStr("SAVEPOINT postgres_reset_savepoint"));
				co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-reset-savepoint-undone@example.com"));
				co_await Transaction.f_ExecuteRaw(NStr::CStr("ROLLBACK TO SAVEPOINT postgres_reset_savepoint"));
				co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-reset-savepoint-after@example.com"));
				co_await Transaction.f_Commit();
			}

			auto ResetSavepointCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM people WHERE email LIKE 'postgres-reset-savepoint-%'"));
			DMibExpect(ResetSavepointCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));

			// PostgreSQL accepts a snapshot import only before the transaction's first query.
			{
				CSqlTransactionSettings Settings;
				Settings.m_Isolation = ESqlTransactionIsolation::mc_RepeatableRead;

				auto Exporting = co_await Database.f_BeginReadTransaction(Settings);
				auto Snapshot = co_await Exporting.f_QueryRaw(NStr::CStr("SELECT pg_export_snapshot()"));
				NStr::CStr SnapshotID = Snapshot.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>();

				auto Importing = co_await Database.f_BeginReadTransaction(Settings);
				auto ImportResult = co_await Importing.f_QueryRaw("SET TRANSACTION SNAPSHOT '{}'"_f << SnapshotID).f_Wrap();
				DMibExpect(bool(ImportResult), ==, true);

				co_await Importing.f_Commit();
				co_await Exporting.f_Commit();
			}

			{
				DMibTestPath("Snapshot import after SET LOCAL");

				CSqlTransactionSettings Settings;
				Settings.m_Isolation = ESqlTransactionIsolation::mc_RepeatableRead;

				auto Exporting = co_await Database.f_BeginReadTransaction(Settings);
				auto Snapshot = co_await Exporting.f_QueryRaw(NStr::CStr("SELECT pg_export_snapshot()"));
				NStr::CStr SnapshotID = Snapshot.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>();

				auto Importing = co_await Database.f_BeginReadTransaction(Settings);
				co_await Importing.f_QueryRaw(NStr::CStr("SET LOCAL lock_timeout = '10s'"));
				auto ImportResult = co_await Importing.f_QueryRaw("SET TRANSACTION SNAPSHOT '{}'"_f << SnapshotID).f_Wrap();
				DMibExpect(bool(ImportResult), ==, true);

				co_await Importing.f_Commit();
				co_await Exporting.f_Commit();
			}

			// The transaction marker probe after a raw ROLLBACK TO SAVEPOINT takes no snapshot.
			{
				DMibTestPath("Snapshot import after a raw savepoint rollback");

				CSqlTransactionSettings Settings;
				Settings.m_Isolation = ESqlTransactionIsolation::mc_RepeatableRead;

				auto Exporting = co_await Database.f_BeginReadTransaction(Settings);
				auto Snapshot = co_await Exporting.f_QueryRaw(NStr::CStr("SELECT pg_export_snapshot()"));
				NStr::CStr SnapshotID = Snapshot.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>();

				auto Importing = co_await Database.f_BeginReadTransaction(Settings);
				co_await Importing.f_QueryRaw(NStr::CStr("SAVEPOINT postgres_snapshot_savepoint"));
				co_await Importing.f_QueryRaw(NStr::CStr("ROLLBACK TO SAVEPOINT postgres_snapshot_savepoint"));
				co_await Importing.f_QueryRaw(NStr::CStr("RELEASE SAVEPOINT postgres_snapshot_savepoint"));
				auto ImportResult = co_await Importing.f_QueryRaw("SET TRANSACTION SNAPSHOT '{}'"_f << SnapshotID).f_Wrap();
				DMibExpect(bool(ImportResult), ==, true);

				co_await Importing.f_Commit();
				co_await Exporting.f_Commit();
			}

			{
				auto Transaction = co_await Database.f_BeginTransaction();
				co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-chain-committed@example.com"));
				co_await Transaction.f_ExecuteRaw(NStr::CStr("COMMIT AND CHAIN"));

				auto AfterChain = co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-chain-after@example.com")).f_Wrap();
				DMibExpect(bool(AfterChain), ==, false);
			}

			auto ChainCount = co_await Database.f_QueryRaw
				(
					NStr::CStr("SELECT count(*) AS value FROM people WHERE email LIKE 'postgres-chain-%' AND email NOT LIKE 'postgres-chain-savepoint-%'")
				)
			;
			DMibExpect(ChainCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestCategory("Raw DEALLOCATE ALL in a transaction keeps ORM statements usable") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto Transaction = co_await Database.f_BeginTransaction();
			co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-transaction-deallocate-before@example.com"));

			co_await Transaction.f_ExecuteRaw(NStr::CStr("DEALLOCATE ALL"));

			co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-transaction-deallocate-after@example.com"));

			co_await Transaction.f_ExecuteRaw(NStr::CStr("DEALLOCATE ALL"));

			co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-transaction-deallocate-again@example.com"));

			co_await Transaction.f_ExecuteRaw(NStr::CStr("PREPARE postgres_transaction_dummy AS SELECT 1"));
			co_await Transaction.f_ExecuteRaw(NStr::CStr("DEALLOCATE postgres_transaction_dummy"));

			co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-transaction-deallocate-named@example.com"));
			co_await Transaction.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("postgres-transaction-deallocate-named2@example.com"));
			co_await Transaction.f_Commit();

			auto Count = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) AS value FROM people WHERE email LIKE 'postgres-transaction-deallocate-%'"));
			DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(5));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Raw execute ignores returned rows it can't decode") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fCreateBackend(&NMib::NSQL::NTest::NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			NStr::CStr const Sql("SELECT 'infinity'::timestamptz AS value");
			DMibExpect(co_await Database.f_ExecuteRaw(Sql), ==, umint(0));

			auto Transaction = co_await Database.f_BeginTransaction();
			DMibExpect(co_await Transaction.f_ExecuteRaw(Sql), ==, umint(0));
			co_await Transaction.f_Rollback();

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Raw stream without row description reuses the connection") -> TCFuture<void>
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
			DMibExpect(FirstPidResult.m_Rows.f_GetLen(), ==, umint(1));
			int64 FirstPid = FirstPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			CSqlRawOperation StreamOperation;
			StreamOperation.m_Sql = "UPDATE people SET email = email WHERE false";
			auto StreamResult = co_await Database.f_QueryRawStream(fg_Move(StreamOperation)).f_Wrap();
			DMibAssert(bool(StreamResult), ==, true);
			DMibExpect(StreamResult->m_Columns.f_GetLen(), ==, umint(0));
			DMibExpect(co_await fg_CountRawStreamRows(fg_Move(*StreamResult)), ==, umint(0));

			auto SecondPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			DMibExpect(SecondPidResult.m_Rows.f_GetLen(), ==, umint(1));
			int64 SecondPid = SecondPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			DMibExpect(SecondPid, ==, FirstPid);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Raw stream BEGIN returns its connection with the transaction rolled back") -> TCFuture<void>
		{
			// BEGIN opens a transaction without sending a RowDescription.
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
			DMibExpect(FirstPidResult.m_Rows.f_GetLen(), ==, umint(1));
			int64 FirstPid = FirstPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			CSqlRawOperation StreamOperation;
			StreamOperation.m_Sql = "BEGIN";
			auto StreamResult = co_await Database.f_QueryRawStream(fg_Move(StreamOperation)).f_Wrap();
			DMibExpect(bool(StreamResult), ==, true);

			// An insert that ran in the transaction BEGIN left open would not be visible to another session.
			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("raw-stream-begin@example.com"));
			auto Visible = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT count(*)::int8 AS value FROM people WHERE email = 'raw-stream-begin@example.com'"));
			DMibExpect(Visible.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			auto SecondPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			DMibExpect(SecondPidResult.m_Rows.f_GetLen(), ==, umint(1));
			int64 SecondPid = SecondPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			DMibExpect(SecondPid, ==, FirstPid);

			co_return {};
		};

		DMibTestCategory("Raw transaction-control returns its connection with the transaction rolled back") -> TCFuture<void>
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
			DMibExpect(FirstPidResult.m_Rows.f_GetLen(), ==, umint(1));
			int64 FirstPid = FirstPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			co_await Database.f_ExecuteRaw(NStr::CStr("BEGIN"));

			// An insert that ran in the transaction BEGIN left open would not be visible to another session.
			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("raw-begin@example.com"));
			auto Visible = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT count(*)::int8 AS value FROM people WHERE email = 'raw-begin@example.com'"));
			DMibExpect(Visible.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			auto SecondPidResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT pg_backend_pid()::int8 AS value"));
			DMibExpect(SecondPidResult.m_Rows.f_GetLen(), ==, umint(1));
			int64 SecondPid = SecondPidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

			DMibExpect(SecondPid, ==, FirstPid);

			co_return {};
		};

		DMibTestCategory("Raw PREPARE does not leave its statement on a pooled connection") -> TCFuture<void>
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

			co_await Database.f_ExecuteRaw(NStr::CStr("PREPARE raw_pooled_prepare_probe AS SELECT 1"));

			auto SecondPrepareResult = co_await Database.f_ExecuteRaw(NStr::CStr("PREPARE raw_pooled_prepare_probe AS SELECT 1")).f_Wrap();
			DMibExpect(bool(SecondPrepareResult), ==, true);

			auto TransactionResult = co_await Database.f_WithTransaction
				(
					[](CSqlTransaction _Transaction) -> TCFuture<void>
					{
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("PREPARE raw_pooled_transaction_probe AS SELECT 1"));
						co_return {};
					}
				)
				.f_Wrap()
			;
			DMibExpect(bool(TransactionResult), ==, true);

			auto SecondTransactionPrepareResult = co_await Database.f_ExecuteRaw(NStr::CStr("PREPARE raw_pooled_transaction_probe AS SELECT 1")).f_Wrap();
			DMibExpect(bool(SecondTransactionPrepareResult), ==, true);

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Abandoned raw stream returns its connection with the session settings reset") -> TCFuture<void>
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

			NStr::CStr Email("abandoned-stream@example.com");
			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(fg_TempCopy(Email));
			auto WarmRow = co_await Database.f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
			DMibExpect(WarmRow.m_Email, ==, Email);

			auto DefaultsResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT current_setting('search_path') AS value, pg_backend_pid()::int8 AS pid"));
			NStr::CStr DefaultSearchPath = DefaultsResult.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>();
			int64 FirstPid = DefaultsResult.m_Rows[0].m_Values[1].f_GetAsType<int64>();

			// The server commits the implicit transaction when the abandoned portal is synced, so the setting outlives the stream.
			{
				CSqlRawOperation StreamOperation;
				StreamOperation.m_Sql = "SELECT set_config('search_path', 'mib_missing_schema', false) AS value FROM generate_series(1, 1000)";
				StreamOperation.m_nRowsPerBatch = 1;
				auto Stream = co_await Database.f_QueryRawStream(fg_Move(StreamOperation));
				auto iBatch = co_await fg_Move(Stream.m_Rows).f_GetSimpleIterator();
				DMibAssertTrue(bool(iBatch));
				DMibExpect((*iBatch).f_GetLen(), ==, umint(1));
			}

			// The raw query reads the session before its own reset.
			auto StateResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT current_setting('search_path') AS value, pg_backend_pid()::int8 AS pid"));
			DMibExpect(StateResult.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, DefaultSearchPath);
			DMibExpect(StateResult.m_Rows[0].m_Values[1].f_GetAsType<int64>(), ==, FirstPid);

			auto Row = co_await Database.f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
			DMibExpect(Row.m_Email, ==, Email);
			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("after-abandoned-stream@example.com"));

			co_return {};
		};

		co_await fg_ResetPostgresBackendTestSchema(_Client);
		DMibTestCategory("Session state raw SQL left is discarded before a failed operation reuses the connection") -> TCFuture<void>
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

			NStr::CStr Email("discarded-session@example.com");
			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(fg_TempCopy(Email));
			auto WarmRow = co_await Database.f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
			DMibExpect(WarmRow.m_Email, ==, Email);

			auto DefaultsResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT current_setting('search_path') AS value, pg_backend_pid()::int8 AS pid"));
			NStr::CStr DefaultSearchPath = DefaultsResult.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>();
			int64 FirstPid = DefaultsResult.m_Rows[0].m_Values[1].f_GetAsType<int64>();

			// This transaction prepares a statement outside the cache. Cleanup must account for both kinds of statement.
			auto TransactionResult = co_await Database.f_WithTransaction
				(
					[](CSqlTransaction _Transaction) -> TCFuture<void>
					{
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("CREATE TEMP TABLE discarded_session_temp (value int8)"));
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("PREPARE discarded_session_prepared AS SELECT 1"));
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("SET search_path TO mib_missing_schema"));
						co_return {};
					}
				)
				.f_Wrap()
			;
			DMibAssertTrue(bool(TransactionResult));

			auto DuplicateResult = co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(fg_TempCopy(Email)).f_Wrap();
			DMibAssertFalse(bool(DuplicateResult));
			auto ErrorData = fg_TryGetSqlErrorData(DuplicateResult.f_GetException());
			DMibAssertTrue(bool(ErrorData));
			DMibExpect(ErrorData->m_BackendCode, ==, NStr::CStr("23505"));

			// The raw query reads the session before its own reset.
			auto StateResult = co_await Database.f_QueryRaw
				(
					NStr::CStr
					(
						"SELECT current_setting('search_path') AS value, pg_backend_pid()::int8 AS pid"
						", (SELECT count(*) FROM pg_prepared_statements WHERE from_sql)::int8 AS prepared"
						", (to_regclass('pg_temp.discarded_session_temp') IS NULL) AS temp_gone"
					)
				)
			;
			DMibExpect(StateResult.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, DefaultSearchPath);
			DMibExpect(StateResult.m_Rows[0].m_Values[1].f_GetAsType<int64>(), ==, FirstPid);
			DMibExpect(StateResult.m_Rows[0].m_Values[2].f_GetAsType<int64>(), ==, int64(0));
			DMibExpect(StateResult.m_Rows[0].m_Values[3].f_GetAsType<bool>(), ==, true);

			auto Row = co_await Database.f_QueryOne<NMib::NSQL::NTest::NDatabaseBackend::gc_SelectPersonByEmail>(fg_TempCopy(Email));
			DMibExpect(Row.m_Email, ==, Email);
			co_await Database.f_Insert<NMib::NSQL::NTest::NDatabaseBackend::gc_InsertPerson>(NStr::CStr("after-discarded-session@example.com"));

			co_return {};
		};

		co_return {};
	}
}
