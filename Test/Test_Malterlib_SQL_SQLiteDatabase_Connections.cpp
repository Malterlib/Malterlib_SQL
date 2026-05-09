// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Test_Malterlib_SQL_SQLiteDatabase_Shared.h"

using namespace NMib;
using namespace NMib::NConcurrency;
using namespace NMib::NSQL;
using namespace NMib::NStr;

namespace NMib::NSQL::NTest::NSQLiteDatabase
{
	struct CSQLiteDatabase_Connections_Tests : public NMib::NTest::CTest
	{
		void f_DoTests();
	};

	void CSQLiteDatabase_Connections_Tests::f_DoTests()
	{
		DMibTestSuite("SQLite file database syncs every commit unless the settings choose NORMAL") -> TCFuture<void>
		{
			struct CCase
			{
				ch8 const *m_pName;
				bool m_bSynchronousNormal;
				int64 m_ExpectedSynchronous; // PRAGMA synchronous reports NORMAL as 1 and FULL as 2.
			};

			static constexpr CCase c_Cases[] =
				{
					{"Default", false, 2}
					, {"NORMAL", true, 1}
				}
			;

			for (umint iCase = 0; iCase < fg_ArraySize(c_Cases); ++iCase)
			{
				auto const &Case = c_Cases[iCase];
				DMibTestPath(CStr(Case.m_pName));

				// Windows cannot delete the database while a client from an earlier iteration still has it open.
				CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / CStr("TestSQLiteSynchronous{}.sqlite"_f << iCase);
				fg_DeleteSqliteDatabaseFiles(DatabasePath);

				CSQLiteDatabaseBackendSettings Settings;
				Settings.m_Path = DatabasePath;
				Settings.m_bSynchronousNormal = Case.m_bSynchronousNormal;
				CSqlDatabaseClient Database(fg_CreateDatabaseBackendSQLite(&NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings)));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				// Raw SQL in a write transaction runs on the connection that commits.
				for (umint iTransaction = 0; iTransaction < 2; ++iTransaction)
				{
					DMibTestPath("Transaction {}"_f << iTransaction);

					auto Transaction = co_await Database.f_BeginTransaction();
					CSqlRawResult Synchronous = co_await Transaction.f_QueryRaw(CStr("PRAGMA synchronous"));
					co_await Transaction.f_Commit();
					DMibAssert(Synchronous.m_Rows.f_GetLen(), ==, umint(1));
					DMibExpect(Synchronous.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, Case.m_ExpectedSynchronous);
				}
			}

			co_return {};
		};

		DMibTestSuite("SQLite empty path uses a single shared connection") -> TCFuture<void>
		{
			CSQLiteDatabaseBackendSettings Settings;
			Settings.m_Path = "";
			Settings.m_nReadConnections = 4;

			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendSQLite(&NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings));
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			// An empty path gives each connection a private temporary database.
			co_await Database.f_Insert<NDatabaseBackend::gc_InsertPerson>(NStr::CStr("empty-path@example.com"));

			umint nCount = co_await Database.f_Count<NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("empty-path@example.com"));
			DMibExpect(nCount, ==, umint(1));

			co_return {};
		};

		DMibTestSuite("SQLite open can be retried after WAL setup fails") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteOpenRetry.sqlite";
			auto WritableAttributes = NFile::EFileAttrib_UnixAttributesValid | NFile::EFileAttrib_UserRead | NFile::EFileAttrib_UserWrite;
			if (NFile::CFile::fs_FileExists(DatabasePath))
				NFile::CFile::fs_SetAttributes(DatabasePath, WritableAttributes);
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			// SQLite can open a read-only empty file as an empty database but cannot switch it to WAL.
			auto ReadOnlyAttributes = NFile::EFileAttrib_UnixAttributesValid | NFile::EFileAttrib_UserRead;
#ifdef DPlatformFamily_Windows
			// Windows ignores Unix permissions. On macOS an immutable read-only file prevents restoring its mode.
			ReadOnlyAttributes |= NFile::EFileAttrib_ReadOnly;
#endif
			NFile::CFile::fs_WriteFile(DatabasePath, NContainer::CByteVector());
			NFile::CFile::fs_SetAttributes(DatabasePath, ReadOnlyAttributes);
			auto RestoreWritable = g_OnScopeExit / [&]
				{
					NFile::CFile::fs_SetAttributes(DatabasePath, WritableAttributes);
				}
			;

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
			for (umint iAttempt = 0; iAttempt < 2; ++iAttempt)
			{
				DMibTestPath("Attempt {}"_f << iAttempt);

				auto OpenResult = co_await Database.f_Open().f_Wrap();
				DMibExpect(bool(OpenResult), ==, false);
				if (!OpenResult)
					DMibExpect(OpenResult.f_GetExceptionStr().f_Find("readonly") >= aint(0), ==, true);
			}

			NFile::CFile::fs_SetAttributes(DatabasePath, WritableAttributes);
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			CSqlRawResult Count = co_await Database.f_QueryRaw(CStr("SELECT count(*) AS value FROM people"));
			DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

			co_return {};
		};

		DMibTestSuite("SQLite rejects zero pipeline length") -> TCFuture<void>
		{
			CSQLiteDatabaseBackendSettings Settings;
			Settings.m_Path = ":memory:";
			Settings.m_nPipelineLength = 0;

			CSqlDatabaseClient Database(fg_CreateDatabaseBackendSQLite(&NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings)));
			auto OpenResult = co_await Database.f_Open().f_Wrap();
			DMibExpect(bool(OpenResult), ==, false);
			if (!OpenResult)
				DMibExpect(OpenResult.f_GetExceptionStr().f_Find("pipeline length must be at least one") >= aint(0), ==, true);

			co_return {};
		};

		DMibTestSuite("SQLite custom backend settings") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseSettings.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSQLiteDatabaseBackendSettings Settings;
			Settings.m_Path = DatabasePath;
			Settings.m_nReadConnections = 2;
			Settings.m_nSelectRowsPerBatch = 1;

			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendSQLite(&NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings));
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			NDatabaseBackend::CPersonRow Person;
			Person.m_Email = "settings-batch@example.com";
			co_await Database.f_Insert(NDatabaseBackend::gc_PersonTable, fg_TempCopy(Person));
			co_await Database.f_Insert(NDatabaseBackend::gc_PersonTable, fg_TempCopy(Person));

			auto Rows = Database.template f_Query<NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("settings-batch@example.com"));
			umint nBatches = 0;
			umint nRows = 0;
			for (auto iBatch = co_await fg_Move(Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
			{
				++nBatches;
				DMibTestPath("Batch {}"_f << nBatches);
				DMibExpect((*iBatch).f_GetLen(), ==, umint(1));

				for (auto const &pRow : *iBatch)
				{
					++nRows;
					DMibExpect(pRow->m_Data.m_Email, ==, NStr::CStr("settings-batch@example.com"));
				}
			}

			DMibExpect(nBatches, ==, umint(2));
			DMibExpect(nRows, ==, umint(2));

			co_return {};
		};

		DMibTestSuite("SQLite raw queries use the write connection while the read pool is busy") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteBusyReadPool.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSQLiteDatabaseBackendSettings Settings;
			Settings.m_Path = DatabasePath;
			Settings.m_nReadConnections = 1;

			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendSQLite(&NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings));
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			for (umint iIteration = 0; iIteration < 3; ++iIteration)
				co_await Database.f_ExecuteRaw(CStr::CFormat("INSERT INTO people (email) VALUES ('busy-read-pool-{}@example.com')") << iIteration);

			CSqlRawOperation FirstOperation;
			FirstOperation.m_Sql = "SELECT email FROM people WHERE email LIKE 'busy-read-pool-%' ORDER BY email";
			FirstOperation.m_nRowsPerBatch = 1;
			auto FirstStream = co_await Database.f_QueryRawStream(fg_Move(FirstOperation));
			auto iFirstBatch = co_await fg_Move(FirstStream.m_Rows).f_GetSimpleIterator();

			CSqlRawOperation SecondOperation;
			SecondOperation.m_Sql = "SELECT email FROM people WHERE email LIKE 'busy-read-pool-%' ORDER BY email";
			auto SecondStream = co_await Database.f_QueryRawStream(fg_Move(SecondOperation));
			umint nSecondRows = 0;
			for (auto iBatch = co_await fg_Move(SecondStream.m_Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
				nSecondRows += (*iBatch).f_GetLen();
			DMibExpect(nSecondRows, ==, umint(3));

			auto Inserted = co_await Database.f_QueryRaw(CStr("INSERT INTO people (email) VALUES ('busy-read-pool-returning@example.com') RETURNING id"));
			DMibExpect(Inserted.m_Rows.f_GetLen(), ==, umint(1));

			for (; iFirstBatch; co_await ++iFirstBatch)
			{
			}

			co_return {};
		};

		DMibTestSuite("SQLite raw query takes the connection that frees first while both pools are busy") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteBusyBothPools.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSQLiteDatabaseBackendSettings Settings;
			Settings.m_Path = DatabasePath;
			Settings.m_nReadConnections = 1;

			CSqlDatabaseClient Database(fg_CreateDatabaseBackendSQLite(&NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings)));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			for (umint iIteration = 0; iIteration < 3; ++iIteration)
				co_await Database.f_ExecuteRaw(CStr::CFormat("INSERT INTO people (email) VALUES ('busy-both-pools-{}@example.com')") << iIteration);

			CSqlRawOperation StreamOperation;
			StreamOperation.m_Sql = "SELECT email FROM people WHERE email LIKE 'busy-both-pools-%' ORDER BY email";
			StreamOperation.m_nRowsPerBatch = 1;
			auto Stream = co_await Database.f_QueryRawStream(fg_Move(StreamOperation));
			auto iBatch = co_await fg_Move(Stream.m_Rows).f_GetSimpleIterator();

			// The transaction holds the writer during the query, so the query must use a reader.
			auto Transaction = co_await Database.f_BeginTransaction();
			auto Query = Database.f_QueryRaw(CStr("SELECT count(*) AS value FROM people WHERE email LIKE 'busy-both-pools-%'"));

			for (; iBatch; co_await ++iBatch)
			{
			}

			CSqlRawResult Count = co_await fg_Move(Query).f_Timeout(10.0, "Timed out waiting for the read connection the stream released");
			DMibAssert(Count.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(3));

			co_await Transaction.f_Commit();

			co_return {};
		};

		DMibTestSuite("SQLite a wait for either pool leaves both lists when one pool wakes it") -> TCFuture<void>
		{
			NPrivate::CSQLiteDatabasePool ReadPool;
			NPrivate::CSQLiteDatabasePool WritePool;

			auto First = NPrivate::fg_SqliteWaitForEitherPool(ReadPool, WritePool);
			auto Second = NPrivate::fg_SqliteWaitForEitherPool(ReadPool, WritePool);

			NPrivate::fg_SqliteWakePoolWaiter(WritePool, ReadPool);
			DMibExpect(ReadPool.m_Waiters.f_GetLen(), ==, umint(1));
			DMibExpect(WritePool.m_Waiters.f_GetLen(), ==, umint(1));
			co_await fg_Move(First).f_Timeout(10.0, "Timed out waiting for the first waiter");

			NPrivate::fg_SqliteWakePoolWaiter(ReadPool, WritePool);
			DMibExpect(ReadPool.m_Waiters.f_GetLen(), ==, umint(0));
			DMibExpect(WritePool.m_Waiters.f_GetLen(), ==, umint(0));
			co_await fg_Move(Second).f_Timeout(10.0, "Timed out waiting for the second waiter");

			co_return {};
		};

		DMibTestSuite("SQLite read issued while the database opens gets a read connection") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReadDuringOpen.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			{
				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();
				co_await Database.f_Insert<NDatabaseBackend::gc_InsertPerson>(NStr::CStr("read-during-open@example.com"));
			}

			// Queue both calls from the backend actor so the read arrives before f_Open can resume.
			TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions);
			umint nCount = co_await
				(
					g_Dispatch(Backend) / [Backend]() -> TCFuture<umint>
					{
						CSqlDatabaseClient Database(fg_TempCopy(Backend));
						auto Open = Database.f_Open();
						auto Count = Database.f_Count<NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("read-during-open@example.com"));
						co_await fg_Move(Open);

						co_return co_await fg_Move(Count).f_Timeout(10.0, "Timed out waiting for a read connection after opening");
					}
				)
			;
			DMibExpect(nCount, ==, umint(1));

			co_return {};
		};

		DMibTestSuite("SQLite read issued while the database opens fails when opening fails") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReadDuringFailedOpen" / "Missing" / "Database.sqlite";

			struct CResults
			{
				TCAsyncResult<void> m_Open;
				TCAsyncResult<umint> m_Count;
			};

			// Queue the read from the backend actor while f_Open is pending. A later read would see a closed database and miss the open error.
			TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions);
			CResults Results = co_await
				(
					g_Dispatch(Backend) / [Backend]() -> TCFuture<CResults>
					{
						CSqlDatabaseClient Database(fg_TempCopy(Backend));
						auto Open = Database.f_Open();
						auto Count = Database.f_Count<NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("read-during-failed-open@example.com"));

						CResults Results;
						Results.m_Open = co_await fg_Move(Open).f_Wrap();
						Results.m_Count = co_await fg_Move(Count).f_Timeout(10.0, "Timed out waiting for a read queued during a failed open").f_Wrap();

						co_return fg_Move(Results);
					}
				)
			;

			DMibExpect(bool(Results.m_Open), ==, false);
			DMibAssert(bool(Results.m_Count), ==, false);
			DMibExpect(Results.m_Count.f_GetExceptionStr(), ==, Results.m_Open.f_GetExceptionStr());

			co_return {};
		};

		DMibTestSuite("SQLite operations issued while the database opens fail when opening fails") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteWriteDuringFailedOpen" / "Missing" / "Database.sqlite";

			struct CResults
			{
				TCAsyncResult<void> m_Open;
				TCAsyncResult<umint> m_Execute;
				TCAsyncResult<CSqlRawResult> m_Query;
			};

			// Queue both operations from the backend actor so they arrive before f_Open resumes with the error.
			TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions);
			CResults Results = co_await
				(
					g_Dispatch(Backend) / [Backend]() -> TCFuture<CResults>
					{
						CSqlDatabaseClient Database(fg_TempCopy(Backend));
						auto Open = Database.f_Open();
						auto Execute = Database.f_ExecuteRaw(CStr("CREATE TABLE never_created (id INTEGER)"));
						auto Query = Database.f_QueryRaw(CStr("SELECT 1 AS value"));

						CResults Results;
						Results.m_Open = co_await fg_Move(Open).f_Wrap();
						Results.m_Execute = co_await fg_Move(Execute).f_Timeout(10.0, "Timed out waiting for a write queued during a failed open").f_Wrap();
						Results.m_Query = co_await fg_Move(Query).f_Timeout(10.0, "Timed out waiting for a raw query queued during a failed open").f_Wrap();

						co_return fg_Move(Results);
					}
				)
			;

			DMibExpect(bool(Results.m_Open), ==, false);

			DMibAssert(bool(Results.m_Execute), ==, false);
			DMibExpect(Results.m_Execute.f_GetExceptionStr().f_Find("SQLite database is not open") >= aint(0), ==, true);

			DMibAssert(bool(Results.m_Query), ==, false);
			DMibExpect(Results.m_Query.f_GetExceptionStr().f_Find("SQLite database is not open") >= aint(0), ==, true);

			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			auto CountResult = co_await Database.f_Count<NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("after-failed-open@example.com"))
				.f_Timeout(10.0, "Timed out waiting for a read after a failed open")
				.f_Wrap()
			;
			DMibAssert(bool(CountResult), ==, false);
			DMibExpect(CountResult.f_GetExceptionStr().f_Find("SQLite database is not open") >= aint(0), ==, true);

			co_return {};
		};
	}

	DMibTestRegister(CSQLiteDatabase_Connections_Tests, Malterlib::SQL);
}
