// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Test_Malterlib_SQL_SQLiteDatabase_Shared.h"

using namespace NMib;
using namespace NMib::NConcurrency;
using namespace NMib::NSQL;
using namespace NMib::NStr;

namespace NMib::NSQL::NTest::NSQLiteDatabase
{
	struct CSQLiteDatabase_RawSql_Tests : public NMib::NTest::CTest
	{
		void f_DoTests();
	};

	void CSQLiteDatabase_RawSql_Tests::f_DoTests()
	{
		DMibTestSuite("SQLite raw query routes a returning mutation to the write connection") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRawReturning.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			CSqlRawResult Result = co_await Database.f_QueryRaw(NStr::CStr("INSERT INTO people (email) VALUES ('raw-returning@example.com') RETURNING id"));
			DMibExpect(Result.m_Rows.f_GetLen(), ==, umint(1));

			umint nCount = co_await Database.f_Count<NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("raw-returning@example.com"));
			DMibExpect(nCount, ==, umint(1));

			co_return {};
		};

		DMibTestSuite("SQLite raw stream bounds null-column type inference") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRawStreamNullInference.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			co_await Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE null_stream (id INTEGER PRIMARY KEY, late_value INTEGER)"));
			// SQLite reports no declared type for late_value + 0. Its first non-NULL value is beyond the inference limit.
			co_await Database.f_ExecuteRaw
				(
					NStr::CStr("WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 200) INSERT INTO null_stream (id, late_value) SELECT n, NULL FROM seq")
				)
			;
			co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO null_stream (id, late_value) VALUES (201, 42)"));

			CSqlRawOperation Operation;
			Operation.m_Sql = "SELECT late_value + 0 AS value FROM null_stream ORDER BY id";
			Operation.m_nRowsPerBatch = 16;

			auto Stream = co_await Database.f_QueryRawStream(fg_Move(Operation));
			DMibExpect(Stream.m_Columns.f_GetLen(), ==, umint(1));
			DMibExpect(Stream.m_Columns[0].m_ValueType, ==, ESqlValueType::mc_Null);

			umint nRows = 0;
			umint nNonNull = 0;
			int64 LastValue = 0;
			for (auto iBatch = co_await fg_Move(Stream.m_Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
			{
				for (auto const &Row : *iBatch)
				{
					++nRows;
					if (Row.m_Values[0].f_GetTypeID() != ESqlValueType::mc_Null)
					{
						++nNonNull;
						LastValue = Row.m_Values[0].f_GetAsType<int64>();
					}
				}
			}

			DMibExpect(nRows, ==, umint(201));
			DMibExpect(nNonNull, ==, umint(1));
			DMibExpect(LastValue, ==, int64(42));

			co_return {};
		};

		DMibTestSuite("SQLite raw bind parameter count is enforced") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteBindParameterCount.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			// SQLite itself would bind the missing value as NULL.
			auto MissingValueResult = co_await Database.f_QueryRaw(NStr::CStr("SELECT ? AS value")).f_Wrap();
			DMibExpect(bool(MissingValueResult), ==, false);

			NContainer::TCVector<CSqlValue> OneValue;
			OneValue.f_InsertLast(NStr::CStr("only-one@example.com"));
			auto TooFewResult = co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO people (email) VALUES (?), (?)"), fg_Move(OneValue)).f_Wrap();
			DMibExpect(bool(TooFewResult), ==, false);

			co_return {};
		};

		DMibTestSuite("SQLite raw columns follow a schema change between prepare and step") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRawReprepare.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			NPrivate::CSQLiteDatabaseHandle Reader;
			NPrivate::CSQLiteDatabaseHandle Writer;
			co_await Writer.f_Open(DatabasePath);
			co_await Reader.f_Open(DatabasePath);
			co_await Writer.f_Execute(CStr("CREATE TABLE reprepare (a INTEGER)"));
			co_await Writer.f_Execute(CStr("INSERT INTO reprepare (a) VALUES (1)"));

			// The first step can reprepare SELECT * after the schema change and expose a new column.
			{
				auto Statement = co_await Reader.f_PrepareRaw(CStr("SELECT * FROM reprepare"), {});
				co_await Writer.f_Execute(CStr("ALTER TABLE reprepare ADD COLUMN b INTEGER DEFAULT 2"));

				auto Result = co_await Reader.f_SelectRaw(fg_Move(Statement));
				DMibExpect(Result.m_Columns.f_GetLen(), ==, umint(2));
				DMibAssert(Result.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Result.m_Rows[0].m_Values.f_GetLen(), ==, umint(2));
			}

			{
				auto Statement = co_await Reader.f_PrepareRaw(CStr("SELECT * FROM reprepare"), {});
				co_await Writer.f_Execute(CStr("ALTER TABLE reprepare ADD COLUMN c INTEGER DEFAULT 3"));

				auto Start = co_await NPrivate::fg_SqliteRawStreamStart(Reader, *Statement.m_pStatement);
				DMibExpect(Start.m_Columns.f_GetLen(), ==, umint(3));
				DMibAssert(Start.m_FirstRows.f_GetLen(), ==, umint(1));
				DMibExpect(Start.m_FirstRows[0].m_Values.f_GetLen(), ==, umint(3));
			}

			co_return {};
		};

		DMibTestSuite("SQLite raw empty statement is rejected") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteEmptyStatement.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			// An empty or comment-only string prepares no statement. Stepping that null statement would report SQLITE_MISUSE instead of the prepare-time error.
			auto EmptyQuery = co_await Database.f_QueryRaw(NStr::CStr("")).f_Wrap();
			DMibExpect(bool(EmptyQuery), ==, false);
			DMibExpect(EmptyQuery.f_GetExceptionStr().f_Find("no statement to execute") >= aint(0), ==, true);

			auto WhitespaceQuery = co_await Database.f_QueryRaw(NStr::CStr("   \n\t")).f_Wrap();
			DMibExpect(bool(WhitespaceQuery), ==, false);
			DMibExpect(WhitespaceQuery.f_GetExceptionStr().f_Find("no statement to execute") >= aint(0), ==, true);

			auto CommentQuery = co_await Database.f_QueryRaw(NStr::CStr("-- just a comment")).f_Wrap();
			DMibExpect(bool(CommentQuery), ==, false);
			DMibExpect(CommentQuery.f_GetExceptionStr().f_Find("no statement to execute") >= aint(0), ==, true);

			CSqlRawResult TrailingCommentQuery = co_await Database.f_QueryRaw
				(
					NStr::CStr
					(
						"SELECT 1 AS value; -- trailing comment\n"
						"/* and another */"
					)
				)
			;
			DMibExpect(TrailingCommentQuery.m_Rows.f_GetLen(), ==, umint(1));

			auto TrailingStatementQuery = co_await Database.f_QueryRaw
				(
					NStr::CStr
					(
						"SELECT 1 AS value; -- comment\n"
						"SELECT 2 AS value"
					)
				)
				.f_Wrap()
			;
			DMibExpect(bool(TrailingStatementQuery), ==, false);

			// SQLite skips leading empty statements when preparing SQL.
			CSqlRawResult LeadingEmptyQuery = co_await Database.f_QueryRaw(NStr::CStr(";SELECT 1 AS value"));
			DMibExpect(LeadingEmptyQuery.m_Rows.f_GetLen(), ==, umint(1));

			CSqlRawResult LeadingEmptiesQuery = co_await Database.f_QueryRaw
				(
					NStr::CStr
					(
						" ; -- comment\n"
						" ; SELECT 1 AS value;"
					)
				)
			;
			DMibExpect(LeadingEmptiesQuery.m_Rows.f_GetLen(), ==, umint(1));

			auto LeadingEmptyTrailingQuery = co_await Database.f_QueryRaw(NStr::CStr(";SELECT 1 AS value; SELECT 2 AS value")).f_Wrap();
			DMibExpect(bool(LeadingEmptyTrailingQuery), ==, false);

			auto SemicolonQuery = co_await Database.f_QueryRaw(NStr::CStr(";")).f_Wrap();
			DMibExpect(bool(SemicolonQuery), ==, false);

			auto TrailingPragmaExecute = co_await Database.f_ExecuteRaw(NStr::CStr("SELECT 1; PRAGMA foreign_keys=OFF")).f_Wrap();
			DMibExpect(bool(TrailingPragmaExecute), ==, false);
			auto LeadingPragmaExecute = co_await Database.f_ExecuteRaw(NStr::CStr("PRAGMA foreign_keys=OFF; SELECT 1")).f_Wrap();
			DMibExpect(bool(LeadingPragmaExecute), ==, false);
			CSqlRawResult ForeignKeys = co_await Database.f_QueryRaw(NStr::CStr("PRAGMA foreign_keys"));
			DMibExpect(ForeignKeys.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			auto EmptyExecute = co_await Database.f_ExecuteRaw(NStr::CStr("")).f_Wrap();
			DMibExpect(bool(EmptyExecute), ==, false);
			DMibExpect(EmptyExecute.f_GetExceptionStr().f_Find("no statement to execute") >= aint(0), ==, true);

			umint nInserted = co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO people (email) VALUES ('empty-stmt-after@example.com')"));
			DMibExpect(nInserted, ==, umint(1));

			co_return {};
		};

		DMibTestSuite("SQLite raw DROP TABLE of a referenced table reports zero affected rows") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRawDropReferencedTable.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			co_await Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE raw_drop_parent (id INTEGER PRIMARY KEY)"));
			co_await Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE raw_drop_child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES raw_drop_parent (id) ON DELETE CASCADE)"));
			co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO raw_drop_parent (id) VALUES (1), (2)"));
			co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO raw_drop_child (id, parent_id) VALUES (1, 1)"));

			umint nDropped = co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE raw_drop_parent"));
			DMibExpect(nDropped, ==, umint(0));

			umint nInserted = co_await Database.f_ExecuteRaw
				(
					NStr::CStr
					(
						" ; /* comment */ -- comment\n"
						" insert INTO people (email) VALUES ('raw-drop-after@example.com')"
					)
				)
			;
			DMibExpect(nInserted, ==, umint(1));

			umint nDeleted = co_await Database.f_ExecuteRaw
				(
					NStr::CStr("WITH Target_ AS (SELECT 'raw-drop-after@example.com' AS email) DELETE FROM people WHERE email IN (SELECT email FROM Target_)")
				)
			;
			DMibExpect(nDeleted, ==, umint(1));

			co_await Database.f_ExecuteRaw(NStr::CStr("DROP TABLE raw_drop_child"));

			co_return {};
		};

		DMibTestSuite("SQLite raw mutation after a byte order mark reports its affected rows") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			umint nInserted = co_await Database.f_ExecuteRaw(NStr::CStr("\xEF\xBB\xBF" "INSERT INTO people (email) VALUES ('raw-bom@example.com')"));
			DMibExpect(nInserted, ==, umint(1));

			umint nDeleted = co_await Database.f_ExecuteRaw(NStr::CStr(" ; \xEF\xBB\xBF DELETE FROM people WHERE email = 'raw-bom@example.com'"));
			DMibExpect(nDeleted, ==, umint(1));

			co_return {};
		};

		DMibTestSuite("SQLite raw query transaction-control does not leak an open transaction") -> TCFuture<void>
		{
			// SQLite classifies BEGIN as read-only, so it can leave an open transaction on either pool's connection.
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRawQueryLeak.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSQLiteDatabaseBackendSettings Settings;
			Settings.m_Path = DatabasePath;
			Settings.m_nReadConnections = 1;

			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateDatabaseBackendSQLite(&NDatabaseBackend::gc_SchemaVersions, fg_Move(Settings));
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto FirstBegin = co_await Database.f_QueryRaw(NStr::CStr("BEGIN")).f_Wrap();
			DMibExpect(bool(FirstBegin), ==, true);
			auto SecondBegin = co_await Database.f_QueryRaw(NStr::CStr("BEGIN")).f_Wrap();
			DMibExpect(bool(SecondBegin), ==, true);

			auto StreamResult = co_await Database.f_QueryRawStream(NStr::CStr("BEGIN")).f_Wrap();
			DMibExpect(bool(StreamResult), ==, true);
			if (StreamResult)
			{
				// Even an empty stream holds a checkout. Drain it to start releasing that checkout before the next BEGIN.
				for (auto iBatch = co_await fg_Move(StreamResult->m_Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
				{
				}
			}
			auto ThirdBegin = co_await Database.f_QueryRaw(NStr::CStr("BEGIN")).f_Wrap();
			DMibExpect(bool(ThirdBegin), ==, true);

			co_return {};
		};

		DMibTestSuite("SQLite raw SQL page limit does not carry over to the next user") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			CSqlRawResult Before = co_await Database.f_QueryRaw(CStr("PRAGMA max_page_count"));
			DMibAssert(Before.m_Rows.f_GetLen(), ==, umint(1));

			// SQLite raises a page limit below the database size to the current page count.
			CSqlRawResult Limited = co_await Database.f_QueryRaw(CStr("PRAGMA max_page_count=1"));
			DMibAssert(Limited.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(Limited.m_Rows[0].m_Values[0].f_GetAsType<int64>(), <, Before.m_Rows[0].m_Values[0].f_GetAsType<int64>());

			CSqlRawResult After = co_await Database.f_QueryRaw(CStr("PRAGMA max_page_count"));
			DMibAssert(After.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(After.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, Before.m_Rows[0].m_Values[0].f_GetAsType<int64>());

			co_return {};
		};

		DMibTestSuite("SQLite raw SQL schema trust settings do not carry over to the next user") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			CSqlRawResult TrustedBefore = co_await Database.f_QueryRaw(CStr("PRAGMA trusted_schema"));
			DMibAssert(TrustedBefore.m_Rows.f_GetLen(), ==, umint(1));
			bool bTrustedBefore = TrustedBefore.m_Rows[0].m_Values[0].f_GetAsType<int64>() != 0;

			co_await Database.f_ExecuteRaw(CStr("PRAGMA writable_schema=ON"));
			co_await Database.f_ExecuteRaw(CStr(bTrustedBefore ? "PRAGMA trusted_schema=OFF" : "PRAGMA trusted_schema=ON"));

			CSqlRawResult WritableAfter = co_await Database.f_QueryRaw(CStr("PRAGMA writable_schema"));
			DMibAssert(WritableAfter.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(WritableAfter.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

			CSqlRawResult TrustedAfter = co_await Database.f_QueryRaw(CStr("PRAGMA trusted_schema"));
			DMibAssert(TrustedAfter.m_Rows.f_GetLen(), ==, umint(1));
			DMibExpect(TrustedAfter.m_Rows[0].m_Values[0].f_GetAsType<int64>() != 0, ==, bTrustedBefore);

			co_return {};
		};

		DMibTestSuite("SQLite raw SQL performance and storage settings do not carry over to the next user") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			static constexpr ch8 const *c_Pragmas[] = {"automatic_index", "cache_size", "cell_size_check", "secure_delete"};
			static constexpr ch8 const *c_ChangeSql[] = {"PRAGMA automatic_index=OFF", "PRAGMA cache_size=123", "PRAGMA cell_size_check=ON", "PRAGMA secure_delete=FAST"};
			for (umint iPragma = 0; iPragma < 4; ++iPragma)
			{
				DMibTestPath(CStr(c_Pragmas[iPragma]));

				CStr QuerySql = "PRAGMA {}"_f << c_Pragmas[iPragma];
				CSqlRawResult Before = co_await Database.f_QueryRaw(fg_TempCopy(QuerySql));
				DMibAssert(Before.m_Rows.f_GetLen(), ==, umint(1));

				// The post-commit query uses the same connection and would see any pragma changes that cleanup missed.
				auto Transaction = co_await Database.f_BeginTransaction();
				co_await Transaction.f_ExecuteRaw(CStr(c_ChangeSql[iPragma]));
				CSqlRawResult Changed = co_await Transaction.f_QueryRaw(fg_TempCopy(QuerySql));
				co_await Transaction.f_Commit();
				DMibAssert(Changed.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Changed.m_Rows[0].m_Values[0].f_GetAsType<int64>(), !=, Before.m_Rows[0].m_Values[0].f_GetAsType<int64>());

				CSqlRawResult After = co_await Database.f_QueryRaw(fg_TempCopy(QuerySql));
				DMibAssert(After.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(After.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, Before.m_Rows[0].m_Values[0].f_GetAsType<int64>());
			}

			co_return {};
		};

		DMibTestSuite("SQLite raw SQL cleanup keeps LIKE usable in the schema") -> TCFuture<void>
		{
			{
				DMibTestPath("partial index using LIKE");

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				// The cleanup after raw SQL reloads the schema, which fails for this index if LIKE is no longer the deterministic built-in.
				co_await Database.f_ExecuteRaw(CStr("CREATE TABLE like_names (name TEXT)"));
				co_await Database.f_ExecuteRaw(CStr("CREATE INDEX like_names_x ON like_names (name) WHERE name LIKE 'x%'"));
				co_await Database.f_ExecuteRaw(CStr("INSERT INTO like_names VALUES ('xa'), ('Xb'), ('y')"));

				CSqlRawResult Matched = co_await Database.f_QueryRaw(CStr("SELECT count(*) FROM like_names WHERE name LIKE 'x%'"));
				DMibAssert(Matched.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Matched.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));
			}
			{
				DMibTestPath("PRAGMA case_sensitive_like is refused");

				CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions));
				co_await Database.f_Open();
				co_await Database.f_ApplySchema();

				co_await Database.f_ExecuteRaw(CStr("CREATE TABLE like_names (name TEXT)"));
				co_await Database.f_ExecuteRaw(CStr("CREATE INDEX like_names_x ON like_names (name) WHERE name LIKE 'x%'"));

				// Turning case sensitivity off also replaces the built-in LIKE.
				for (ch8 const *pSql : {"PRAGMA case_sensitive_like=ON", "PRAGMA case_sensitive_like=OFF", "PRAGMA main.CASE_SENSITIVE_LIKE = 1"})
				{
					DMibTestPath(CStr(pSql));

					auto PragmaResult = co_await Database.f_ExecuteRaw(CStr(pSql)).f_Wrap();
					DMibExpect(bool(PragmaResult), ==, false);
				}

				co_await Database.f_ExecuteRaw(CStr("INSERT INTO like_names VALUES ('xa'), ('Xb'), ('y')"));

				CSqlRawResult Matched = co_await Database.f_QueryRaw(CStr("SELECT count(*) FROM like_names WHERE name LIKE 'x%'"));
				DMibAssert(Matched.m_Rows.f_GetLen(), ==, umint(1));
				DMibExpect(Matched.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));
			}

			co_return {};
		};

		DMibTestSuite("SQLite single-connection raw query transaction-control does not leak") -> TCFuture<void>
		{
			// With no read pool, f_QueryRaw runs on the writer. A BEGIN left open there would prevent the next transaction from starting.
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions);
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto RawBegin = co_await Database.f_QueryRaw(NStr::CStr("BEGIN")).f_Wrap();
			DMibExpect(bool(RawBegin), ==, true);

			// Preparing the pragma changes the setting before binding rejects the extra parameter.
			NContainer::TCVector<CSqlValue> ExtraParameters;
			ExtraParameters.f_InsertLast(int64(1));
			auto FailedPragma = co_await Database.f_ExecuteRaw(NStr::CStr("PRAGMA foreign_keys=OFF"), fg_Move(ExtraParameters)).f_Wrap();
			DMibExpect(bool(FailedPragma), ==, false);
			CSqlRawResult ForeignKeys = co_await Database.f_QueryRaw(NStr::CStr("PRAGMA foreign_keys"));
			DMibExpect(ForeignKeys.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_await Database.f_ExecuteRaw(NStr::CStr("PRAGMA full_column_names=ON"));
			co_await Database.f_ExecuteRaw(NStr::CStr("PRAGMA short_column_names=OFF"));
			CSqlRawResult ColumnNames = co_await Database.f_QueryRaw(NStr::CStr("SELECT email FROM people"));
			DMibAssert(ColumnNames.m_Columns.f_GetLen(), ==, umint(1));
			DMibExpect(ColumnNames.m_Columns[0].m_Name, ==, CStr("email"));

			// If cleanup leaves this temporary table in place, it shadows main.people for the typed insert.
			co_await Database.f_ExecuteRaw(NStr::CStr("CREATE TEMP TABLE people (id INTEGER PRIMARY KEY, email TEXT)"));
			co_await Database.f_Insert<NDatabaseBackend::gc_InsertPerson>(NStr::CStr("temp-shadow@example.com"));

			// SQLite refuses to drop temp.sqlite_sequence. A temporary trigger can act on main, and query_only prevents dropping temporary objects.
			co_await Database.f_WithTransaction
				(
					[](CSqlTransaction _Transaction) -> NConcurrency::TCFuture<void>
					{
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("CREATE TEMP TABLE scratch (id INTEGER PRIMARY KEY AUTOINCREMENT)"));
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("INSERT INTO scratch DEFAULT VALUES"));
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("CREATE TEMP TRIGGER ignore_people BEFORE INSERT ON main.people BEGIN SELECT RAISE(IGNORE); END"));
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("CREATE TEMP TABLE temp_parent (id INTEGER PRIMARY KEY)"));
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("CREATE TEMP TABLE temp_child (parent INTEGER REFERENCES temp_parent(id))"));
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("INSERT INTO temp_parent VALUES (1)"));
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("INSERT INTO temp_child VALUES (1)"));
						co_await _Transaction.f_ExecuteRaw(NStr::CStr("PRAGMA query_only=ON"));

						co_return {};
					}
				)
			;
			co_await Database.f_Insert<NDatabaseBackend::gc_InsertPerson>(NStr::CStr("temp-shadow@example.com"));
			CSqlRawResult MainCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) FROM main.people WHERE email = 'temp-shadow@example.com'"));
			DMibExpect(MainCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));

			auto TransactionResult = co_await Database.f_WithTransaction
				(
					[](CSqlTransaction _Transaction) -> NConcurrency::TCFuture<void>
					{
						co_return {};
					}
				)
				.f_Wrap()
			;
			DMibExpect(bool(TransactionResult), ==, true);

			co_await Database.f_ExecuteRaw(NStr::CStr("PRAGMA journal_mode=OFF"));
			auto RolledBack = co_await Database.f_WithTransaction
				(
					[](CSqlTransaction _Transaction) -> NConcurrency::TCFuture<void>
					{
						co_await _Transaction.f_Insert<NDatabaseBackend::gc_InsertPerson>(NStr::CStr("journal-off@example.com"));
						co_return DMibErrorInstance("Roll back");
					}
				)
				.f_Wrap()
			;
			DMibExpect(bool(RolledBack), ==, false);
			CSqlRawResult JournalOffCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) FROM main.people WHERE email = 'journal-off@example.com'"));
			DMibExpect(JournalOffCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

			co_await Database.f_Open();
			CSqlRawResult ReopenedCount = co_await Database.f_QueryRaw(NStr::CStr("SELECT count(*) FROM main.people WHERE email = 'temp-shadow@example.com'"));
			DMibExpect(ReopenedCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));

			co_return {};
		};
	}

	DMibTestRegister(CSQLiteDatabase_RawSql_Tests, Malterlib::SQL);
}
