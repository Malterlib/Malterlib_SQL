// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Test_Malterlib_SQL_SQLiteDatabase_Shared.h"

using namespace NMib;
using namespace NMib::NConcurrency;
using namespace NMib::NSQL;
using namespace NMib::NStr;

namespace NMib::NSQL::NTest::NSQLiteDatabase
{
	struct CSQLiteDatabase_Transactions_Tests : public NMib::NTest::CTest
	{
		void f_DoTests();
	};

	void CSQLiteDatabase_Transactions_Tests::f_DoTests()
	{
		DMibTestSuite("SQLite transaction ended by SQLite stays ended") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&gc_TextKeySchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO text_keys (key, value) VALUES ('taken', 'first')"));

			auto Transaction = co_await Database.f_BeginTransaction();
			co_await Transaction.f_ExecuteRaw(NStr::CStr("INSERT INTO text_keys (key, value) VALUES ('in-transaction', 'value')"));

			// OR ROLLBACK ends the whole SQLite transaction on conflict.
			auto ConflictResult = co_await Transaction.f_ExecuteRaw(NStr::CStr("INSERT OR ROLLBACK INTO text_keys (key, value) VALUES ('taken', 'second')")).f_Wrap();
			DMibExpect(bool(ConflictResult), ==, false);

			auto AfterEndResult = co_await Transaction.f_ExecuteRaw(NStr::CStr("INSERT INTO text_keys (key, value) VALUES ('after-end', 'value')")).f_Wrap();
			DMibExpect(bool(AfterEndResult), ==, false);

			auto CommitResult = co_await Transaction.f_Commit().f_Wrap();
			DMibExpect(bool(CommitResult), ==, false);
			co_await Transaction.f_Rollback();

			CSqlRawResult Count = co_await Database.f_QueryRaw(NStr::CStr("SELECT COUNT(*) FROM text_keys"));
			DMibExpect(Count.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestSuite("SQLite savepoint commit, release, rollback-to") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions);
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			CStr const KeyOuter = "sqlite-savepoint-outer@example.com";
			CStr const KeyInnerA = "sqlite-savepoint-inner-a@example.com";
			CStr const KeyInnerB = "sqlite-savepoint-inner-b@example.com";
			CStr const KeyInnerBSibling = "sqlite-savepoint-inner-b-sibling@example.com";

			{
				auto Transaction = co_await Database.f_BeginTransaction();
				co_await Transaction.f_Insert<NDatabaseBackend::gc_InsertPerson>(KeyOuter);

				CStr NameA = co_await Transaction.f_CreateSavepoint();
				co_await Transaction.f_Insert<NDatabaseBackend::gc_InsertPerson>(KeyInnerA);

				CStr NameB = co_await Transaction.f_CreateSavepoint();
				co_await Transaction.f_Insert<NDatabaseBackend::gc_InsertPerson>(KeyInnerB);

				co_await Transaction.f_RollbackToSavepoint(NameB);
				co_await Transaction.f_Insert<NDatabaseBackend::gc_InsertPerson>(KeyInnerBSibling);
				co_await Transaction.f_ReleaseSavepoint(NameB);

				co_await Transaction.f_ReleaseSavepoint(NameA);
				co_await Transaction.f_Commit();
			}

			DMibExpect(co_await Database.template f_Exists<NDatabaseBackend::gc_SelectPersonByEmail>(KeyOuter), ==, true);
			DMibExpect(co_await Database.template f_Exists<NDatabaseBackend::gc_SelectPersonByEmail>(KeyInnerA), ==, true);
			DMibExpect(co_await Database.template f_Exists<NDatabaseBackend::gc_SelectPersonByEmail>(KeyInnerB), ==, false);
			DMibExpect(co_await Database.template f_Exists<NDatabaseBackend::gc_SelectPersonByEmail>(KeyInnerBSibling), ==, true);

			CStr const KeyAbandoned = "sqlite-savepoint-abandoned@example.com";
			{
				auto Transaction = co_await Database.f_BeginTransaction();
				CStr Name = co_await Transaction.f_CreateSavepoint();
				co_await Transaction.f_Insert<NDatabaseBackend::gc_InsertPerson>(KeyAbandoned);
				co_await Transaction.f_RollbackToSavepoint(Name);
				co_await Transaction.f_ReleaseSavepoint(Name);
				co_await Transaction.f_Commit();
			}
			DMibExpect(co_await Database.template f_Exists<NDatabaseBackend::gc_SelectPersonByEmail>(KeyAbandoned), ==, false);

			co_return {};
		};

		DMibTestSuite("SQLite read transaction rejects mutating raw queries") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions);
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			CStr const KeyQuery = "sqlite-read-raw-query@example.com";
			CStr const KeyStream = "sqlite-read-raw-stream@example.com";

			{
				DMibTestPath("QueryRaw");

				auto Transaction = co_await Database.f_BeginReadTransaction();
				auto Result = co_await Transaction.f_QueryRaw("INSERT INTO people (email) VALUES ('sqlite-read-raw-query@example.com') RETURNING email").f_Wrap();
				DMibExpect(bool(Result), ==, false);
				co_await Transaction.f_Rollback();
			}

			{
				DMibTestPath("QueryRawStream");

				auto Transaction = co_await Database.f_BeginReadTransaction();
				auto Result = co_await Transaction.f_QueryRawStream("INSERT INTO people (email) VALUES ('sqlite-read-raw-stream@example.com') RETURNING email").f_Wrap();
				DMibExpect(bool(Result), ==, false);
				co_await Transaction.f_Rollback();
			}

			DMibExpect(co_await Database.template f_Exists<NDatabaseBackend::gc_SelectPersonByEmail>(KeyQuery), ==, false);
			DMibExpect(co_await Database.template f_Exists<NDatabaseBackend::gc_SelectPersonByEmail>(KeyStream), ==, false);

			co_return {};
		};

		DMibTestSuite("SQLite file-backed read transaction waits for the open") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReadTransactionOpen.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));

			{
				DMibTestPath("BeforeOpen");
				auto Result = co_await Database.f_BeginReadTransaction().f_Wrap();
				DMibExpect(bool(Result), ==, false);
			}

			{
				DMibTestPath("DuringOpen");
				auto Open = Database.f_Open();
				auto TransactionResult = co_await Database.f_BeginReadTransaction().f_Wrap();
				co_await fg_Move(Open);

				DMibAssert(bool(TransactionResult), ==, true);
				auto Result = co_await TransactionResult->f_QueryRaw("SELECT 1 AS value");
				DMibExpect(Result.m_Rows.f_GetLen(), ==, umint(1));
				co_await TransactionResult->f_Rollback();
			}

			co_return {};
		};

		DMibTestSuite("SQLite file-backed read transaction queued during open does not wait for the read connection") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteReadTransactionOpenBehindStream.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSQLiteDatabaseBackendSettings Settings;
			Settings.m_Path = DatabasePath;
			Settings.m_nReadConnections = 1;

			CSqlDatabaseClient Database(fg_CreateDatabaseBackendSQLite(&NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings)));

			CSqlRawOperation StreamOperation;
			StreamOperation.m_Sql = "SELECT 1 AS value UNION ALL SELECT 2 AS value";
			StreamOperation.m_nRowsPerBatch = 1;

			auto Open = Database.f_Open();
			auto StreamFuture = Database.f_QueryRawStream(fg_Move(StreamOperation));
			auto TransactionFuture = Database.f_BeginReadTransaction();
			co_await fg_Move(Open);

			// The stream holds the only read connection until it is drained.
			auto Stream = co_await fg_Move(StreamFuture);
			auto iBatch = co_await fg_Move(Stream.m_Rows).f_GetSimpleIterator();

			auto Transaction = co_await fg_Move(TransactionFuture).f_Timeout(10.0, "Timed out waiting for a read transaction queued behind a stream during open");
			auto Result = co_await Transaction.f_QueryRaw("SELECT 1 AS value");
			DMibExpect(Result.m_Rows.f_GetLen(), ==, umint(1));
			co_await Transaction.f_Rollback();

			for (; iBatch; co_await ++iBatch)
			{
			}

			co_return {};
		};

		DMibTestSuite("SQLite rolls back a failed commit and reuses the connection") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteFailedCommit.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			// The role insert needs a user with ID 1 to satisfy its foreign key.
			NMib::NSQL::NTest::CUserRow User;
			User.m_Email = "sqlite-failed-commit-user@example.com";
			co_await Database.f_Insert(NMib::NSQL::NTest::gc_UserTable, fg_TempCopy(User));

			{
				DMibTestPath("Commit fails on a deferred foreign key violation");

				auto Transaction = co_await Database.f_BeginTransaction();

				co_await Transaction.f_ExecuteRaw(NStr::CStr("PRAGMA defer_foreign_keys=ON"));

				NMib::NSQL::NTest::CUserRoleRow OrphanRole;
				OrphanRole.m_UserID = 999999;
				OrphanRole.m_Role = "ghost";
				co_await Transaction.f_Insert(NMib::NSQL::NTest::gc_UserRoleTable, fg_Move(OrphanRole));

				auto CommitResult = co_await Transaction.f_Commit().f_Wrap();
				DMibExpect(bool(CommitResult), ==, false);
			}

			{
				DMibTestPath("The pooled connection is rolled back and reusable");

				auto Transaction = co_await Database.f_BeginTransaction();

				NMib::NSQL::NTest::CUserRoleRow ValidRole;
				ValidRole.m_UserID = 1;
				ValidRole.m_Role = "admin";
				co_await Transaction.f_Insert(NMib::NSQL::NTest::gc_UserRoleTable, fg_Move(ValidRole));

				co_await Transaction.f_Commit();
			}

			CSqlRawResult OrphanCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT COUNT(*) FROM user_roles WHERE user_id = 999999"));
			DMibExpect(OrphanCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

			CSqlRawResult ValidCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT COUNT(*) FROM user_roles WHERE user_id = 1"));
			DMibExpect(ValidCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};
	}

	DMibTestRegister(CSQLiteDatabase_Transactions_Tests, Malterlib::SQL);
}
