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
	void fg_DeleteSqliteDatabaseFiles(CStr const &_DatabasePath)
	{
		fg_TestAddCleanupPath(_DatabasePath);
		fg_TestAddCleanupPath(_DatabasePath + "-wal");
		fg_TestAddCleanupPath(_DatabasePath + "-shm");

		if (NFile::CFile::fs_FileExists(_DatabasePath))
			NFile::CFile::fs_DeleteFile(_DatabasePath);

		if (NFile::CFile::fs_FileExists(_DatabasePath + "-wal"))
			NFile::CFile::fs_DeleteFile(_DatabasePath + "-wal");

		if (NFile::CFile::fs_FileExists(_DatabasePath + "-shm"))
			NFile::CFile::fs_DeleteFile(_DatabasePath + "-shm");
	}

	struct CThrowingMoveRow
	{
		CThrowingMoveRow() = default;
		CThrowingMoveRow(CThrowingMoveRow const &_Other) = default;
		CThrowingMoveRow(CThrowingMoveRow &&_Other);

		CThrowingMoveRow &operator = (CThrowingMoveRow const &_Other) = default;
		CThrowingMoveRow &operator = (CThrowingMoveRow &&_Other);

		int64 m_ID = 0;
		NStr::CStr m_Value;
	};

	CThrowingMoveRow::CThrowingMoveRow(CThrowingMoveRow &&_Other)
		: m_ID(_Other.m_ID)
		, m_Value(fg_Move(_Other.m_Value))
	{
		if (m_Value == "throw")
			DMibError("Throwing row move");
	}

	CThrowingMoveRow &CThrowingMoveRow::operator = (CThrowingMoveRow &&_Other)
	{
		m_ID = _Other.m_ID;
		m_Value = fg_Move(_Other.m_Value);
		if (m_Value == "throw")
			DMibError("Throwing row move");

		return *this;
	}

	constexpr auto gc_ThrowingMoveTable = fg_SqlTable<CThrowingMoveRow>
		(
			NStr::gc_Str<"throwing_move">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CThrowingMoveRow::m_ID, ESqlColumnFlag::mc_PrimaryKey), fg_SqlColumn(NStr::gc_Str<"value">, &CThrowingMoveRow::m_Value))
		)
	;
	constexpr auto gc_SelectThrowingMove = fg_SqlPreparedSelect(gc_ThrowingMoveTable).f_Where(fg_SqlParamEq<&CThrowingMoveRow::m_ID>());
	constexpr auto gc_ThrowingMoveSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"throwing_move_0001">, fg_SqlDatabase(NStr::gc_Str<"throwing_move_database">, gc_ThrowingMoveTable));
	constexpr auto gc_ThrowingMoveSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_ThrowingMoveSchemaVersion));

	TCFuture<umint> fg_CountRawStreamRows(CSqlRawStream _Stream)
	{
		umint nRows = 0;
		for (auto iBatch = co_await fg_Move(_Stream.m_Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
			nRows += (*iBatch).f_GetLen();

		co_return nRows;
	}

	auto fg_CreateSqliteBackendFactory(CStr const &_Path) -> NFunction::TCFunction<NConcurrency::TCActor<ICSqlDatabaseBackendActor> (ICSqlSchemaVersions const *_pSchemaVersions)>
	{
		return [Path = _Path](ICSqlSchemaVersions const *_pSchemaVersions)
			{
				CSQLiteDatabaseBackendSettings Settings;
				Settings.m_Path = Path;

				return fg_CreateDatabaseBackendSQLite(_pSchemaVersions, fg_Move(Settings));
			}
		;
	}

	struct CSQLiteDatabase_General_Tests : public NMib::NTest::CTest
	{
		void f_DoTests();
	};

	void CSQLiteDatabase_General_Tests::f_DoTests()
	{
		DMibTestSuite("Typed SQLite database in memory") -> TCFuture<void>
		{
			co_await NDatabaseBackend::fg_TestSqlDatabase(fg_CreateSqliteBackendFactory(":memory:"));

			co_return {};
		};

		DMibTestSuite("Typed SQLite database file") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabase.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabase(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite typed insert into autoincrement-only table") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions);
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			co_await Database.f_ExecuteRaw("CREATE TABLE id_only_default (id INTEGER PRIMARY KEY AUTOINCREMENT)");

			co_await Database.f_Insert(NDatabaseBackend::gc_IdOnlyTable, NDatabaseBackend::CIdOnlyRow{});
			co_await Database.f_Insert(NDatabaseBackend::gc_IdOnlyTable, NDatabaseBackend::CIdOnlyRow{});

			CSqlRawResult Result = co_await Database.f_QueryRaw("SELECT COUNT(*) AS row_count, MIN(id) AS min_id, MAX(id) AS max_id FROM id_only_default");
			DMibExpect(Result.m_Rows.f_GetLen(), ==, umint(1));
			if (Result.m_Rows.f_GetLen() == 1 && Result.m_Rows[0].m_Values.f_GetLen() == 3)
			{
				DMibExpect(Result.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(2));
				DMibExpect(Result.m_Rows[0].m_Values[1].f_GetAsType<int64>(), ==, int64(1));
				DMibExpect(Result.m_Rows[0].m_Values[2].f_GetAsType<int64>(), ==, int64(2));
			}

			co_return {};
		};

		DMibTestSuite("SQLite unique column flag is enforced") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions);
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			CStr CreateSql = co_await NMib::NSQL::NPrivate::fg_SqliteCreateTable(NDatabaseBackend::gc_UniqueColumnTable.f_Describe(), false);
			co_await Database.f_ExecuteRaw(fg_Move(CreateSql));

			NDatabaseBackend::CUniqueColumnRow Row;
			Row.m_Code = "duplicate-code";
			co_await Database.f_Insert(NDatabaseBackend::gc_UniqueColumnTable, fg_TempCopy(Row));

			auto DuplicateResult = co_await Database.f_Insert(NDatabaseBackend::gc_UniqueColumnTable, fg_TempCopy(Row)).f_Wrap();
			DMibExpect(bool(DuplicateResult), ==, false);

			co_return {};
		};

		DMibTestSuite("SQLite reports a rowid collision as a duplicate key") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			co_await Database.f_ExecuteRaw(NStr::CStr("CREATE TABLE rowid_collision (value TEXT)"));
			co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO rowid_collision (rowid, value) VALUES (1, 'first')"));

			auto CollisionResult = co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO rowid_collision (rowid, value) VALUES (1, 'second')")).f_Wrap();
			NDatabaseBackend::fg_TestExpectSqlError
				(
					CollisionResult
					, NStr::CStr("rowid collision")
					, ESqlErrorCategory::mc_DuplicateKey
					, ESqlErrorRetryClass::mc_Permanent
					, NStr::CStr("sqlite")
					, NStr::CStr::fs_ToStr(SQLITE_CONSTRAINT_ROWID)
				)
			;

			co_return {};
		};

		DMibTestSuite("SQLite mapped conversion that throws fails the operation") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_CheckedSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto Repository = Database.f_Repository<NDatabaseBackend::gc_CheckedRepository>();

			DMibTestCategory("Save of a new row with an invalid member") -> TCFuture<void>
			{
				NDatabaseBackend::CCheckedRow Row;
				Row.m_Value.m_Value = -1;

				CStr Error = co_await NDatabaseBackend::fg_CallOnOtherActor
					(
						[Repository, Row = fg_Move(Row)]() mutable -> TCFuture<CStr>
						{
							auto Result = co_await Repository.f_Save(fg_Move(Row)).f_Wrap();
							co_return Result ? CStr() : Result.f_GetExceptionStr();
						}
					)
				;
				DMibExpect(Error, ==, CStr("Checked value is out of range"));

				co_return {};
			};

			NDatabaseBackend::CCheckedRow Row;
			Row.m_Value.m_Value = 5;
			auto InsertResult = co_await Repository.f_Save(fg_Move(Row));
			DMibAssert(InsertResult.m_Result, ==, ESqlSaveResult::mc_Inserted);

			DMibTestCategory("Save of an existing row with an invalid member") -> TCFuture<void>
			{
				NDatabaseBackend::CCheckedRow Invalid = InsertResult.m_Row;
				Invalid.m_Value.m_Value = -1;

				CStr Error = co_await NDatabaseBackend::fg_CallOnOtherActor
					(
						[Repository, Invalid = fg_Move(Invalid)]() mutable -> TCFuture<CStr>
						{
							auto Result = co_await Repository.f_Save(fg_Move(Invalid)).f_Wrap();
							co_return Result ? CStr() : Result.f_GetExceptionStr();
						}
					)
				;
				DMibExpect(Error, ==, CStr("Checked value is out of range"));

				co_return {};
			};

			DMibTestCategory("Insert returning an invalid generated key") -> TCFuture<void>
			{
				co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO checked_values (id, version, value) VALUES (2000000, 1, 1)"));

				CStr Error = co_await NDatabaseBackend::fg_CallOnOtherActor
					(
						[Database]() mutable -> TCFuture<CStr>
						{
							auto Result = co_await Database.f_InsertReturning<&NDatabaseBackend::CCheckedRow::m_ID, NDatabaseBackend::gc_InsertCheckedRow>
								(
									int64(1)
									, NDatabaseBackend::CCheckedValue{.m_Value = 1}
								)
								.f_Wrap()
							;
							co_return Result ? CStr() : Result.f_GetExceptionStr();
						}
					)
				;
				DMibExpect(Error, ==, CStr("Stored checked value is out of range"));

				co_return {};
			};

			DMibTestCategory("Typed calls with an invalid parameter fail their futures") -> TCFuture<void>
			{
				NContainer::TCVector<CStr> Errors = co_await NDatabaseBackend::fg_CallOnOtherActor
					(
						[Database]() mutable -> TCFuture<NContainer::TCVector<CStr>>
						{
							CSqlDatabaseClient LocalDatabase = fg_Move(Database);
							auto LocalRepository = LocalDatabase.f_Repository<NDatabaseBackend::gc_CheckedRepository>();
							NContainer::TCVector<CStr> Errors;
							NDatabaseBackend::CCheckedValue Invalid{.m_Value = -1};

							auto InsertResult = co_await LocalDatabase.f_Insert<NDatabaseBackend::gc_InsertCheckedRow>(int64(1), Invalid).f_Wrap();
							Errors.f_InsertLast(InsertResult ? CStr() : InsertResult.f_GetExceptionStr());

							auto GetResult = co_await LocalRepository.f_Get(Invalid).f_Wrap();
							Errors.f_InsertLast(GetResult ? CStr() : GetResult.f_GetExceptionStr());

							auto UpdateResult = co_await LocalDatabase.f_UpdateReturning<&NDatabaseBackend::CCheckedRow::m_Value, NDatabaseBackend::gc_UpdateCheckedVersionByID>
								(
									int64(2)
									, Invalid
								)
								.f_Wrap()
							;
							Errors.f_InsertLast(UpdateResult ? CStr() : UpdateResult.f_GetExceptionStr());

							co_return fg_Move(Errors);
						}
					)
				;
				DMibExpect(Errors, ==, (NContainer::TCVector<CStr>{"Checked value is out of range", "Checked value is out of range", "Checked value is out of range"}));

				co_return {};
			};

			co_return {};
		};

		DMibTestSuite("SQLite type capabilities") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions);
			CSqlDatabaseBackendCapabilities Capabilities = co_await Backend(&ICSqlDatabaseBackendActor::f_Capabilities);

			DMibExpect(Capabilities.m_bUUID, ==, false);
			DMibExpect(Capabilities.m_bDate, ==, false);
			DMibExpect(Capabilities.m_bTimeOfDay, ==, false);
			DMibExpect(Capabilities.m_bTimestamp, ==, false);
			DMibExpect(Capabilities.m_bTimestampTz, ==, false);
			DMibExpect(Capabilities.m_bInterval, ==, false);
			DMibExpect(Capabilities.m_bJSON, ==, false);
			DMibExpect(Capabilities.m_bJSONB, ==, false);
			DMibExpect(Capabilities.m_bArrays, ==, false);
			DMibExpect(Capabilities.m_bUnrecognizedBackend, ==, false);
			DMibExpect(Capabilities.m_bForeignKeyEnforcement, ==, true);
			DMibExpect(Capabilities.m_bNumberedPlaceholders, ==, false);

			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_Integer32), ==, true);
			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_Text), ==, true);
			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_UUID), ==, false);
			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_Json), ==, false);
			DMibExpect(Capabilities.f_SupportsValueType(ESqlValueType::mc_Array_Integer32), ==, false);

			co_return {};
		};

		DMibTestSuite("SQLite upsert into a table named excluded") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteUpsertExcludedName.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseUpsertIntoTableNamedExcluded(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite query of a row type whose move throws fails the query") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&gc_ThrowingMoveSchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();
			co_await Database.f_ExecuteRaw(CStr("INSERT INTO throwing_move (id, value) VALUES (1, 'throw')"));

			{
				DMibTestPath("Vector");
				auto Result = co_await Database.f_QueryVector<gc_SelectThrowingMove>(int64(1)).f_Wrap();
				DMibAssert(bool(Result), ==, false);
				DMibExpect(Result.f_GetExceptionStr(), ==, CStr("Throwing row move"));
			}

			{
				DMibTestPath("Optional");
				auto Result = co_await Database.f_QueryOptional<gc_SelectThrowingMove>(int64(1)).f_Wrap();
				DMibAssert(bool(Result), ==, false);
				DMibExpect(Result.f_GetExceptionStr(), ==, CStr("Throwing row move"));
			}

			{
				DMibTestPath("One");
				auto Result = co_await Database.f_QueryOne<gc_SelectThrowingMove>(int64(1)).f_Wrap();
				DMibAssert(bool(Result), ==, false);
				DMibExpect(Result.f_GetExceptionStr(), ==, CStr("Throwing row move"));
			}

			co_return {};
		};

		DMibTestSuite("SQLite generated column") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseGeneratedColumn.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseGeneratedColumn(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite generated column insert paths") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteDatabaseGeneratedColumnInsertPaths.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			co_await NDatabaseBackend::fg_TestSqlDatabaseGeneratedColumnInsertPaths(fg_CreateSqliteBackendFactory(DatabasePath));

			co_return {};
		};

		DMibTestSuite("SQLite non-integer primary key rejects NULL") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&gc_TextKeySchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			auto NullKeyResult = co_await Database.f_ExecuteRaw(NStr::CStr("INSERT INTO text_keys (key, value) VALUES (NULL, 'value')")).f_Wrap();
			DMibExpect(bool(NullKeyResult), ==, false);

			co_return {};
		};

		DMibTestSuite("SQLite narrow autoincrement key") -> TCFuture<void>
		{
			co_await NDatabaseBackend::fg_TestSqlDatabaseNarrowAutoIncrementKey(fg_CreateSqliteBackendFactory(":memory:"));

			co_return {};
		};

		DMibTestSuite("SQLite narrow generated key outside its field fails the insert") -> TCFuture<void>
		{
			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_NarrowKeySchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			// The next generated key will exceed the int32 field's range.
			co_await Database.f_ExecuteRaw(CStr("INSERT INTO narrow_keys (id, value) VALUES (2147483647, 'largest')"));

			auto StandaloneResult = co_await Database.template f_InsertReturning<&NDatabaseBackend::CNarrowKeyRow::m_ID, NDatabaseBackend::gc_InsertNarrowKey>(CStr("outside-standalone"))
				.f_Wrap()
			;
			DMibExpect(bool(StandaloneResult), ==, false);

			{
				auto Transaction = co_await Database.f_BeginTransaction();
				auto TransactionResult = co_await Transaction.template f_InsertReturning<&NDatabaseBackend::CNarrowKeyRow::m_ID, NDatabaseBackend::gc_InsertNarrowKey>
					(
						CStr("outside-transaction")
					)
					.f_Wrap()
				;
				DMibExpect(bool(TransactionResult), ==, false);

				co_await Transaction.f_ExecuteRaw(CStr("INSERT INTO narrow_keys (id, value) VALUES (1, 'after-outside')"));
				co_await Transaction.f_Commit();
			}

			CSqlRawResult Outside = co_await Database.f_QueryRaw(CStr("SELECT count(*) FROM narrow_keys WHERE value LIKE 'outside-%'"));
			DMibExpect(Outside.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

			CSqlRawResult After = co_await Database.f_QueryRaw(CStr("SELECT count(*) FROM narrow_keys WHERE value = 'after-outside'"));
			DMibExpect(After.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

			co_return {};
		};

		DMibTestSuite("SQLite raw column value types") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions);
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			CSqlRawResult NullFirstResult = co_await Database.f_QueryRaw("SELECT NULL AS value UNION ALL SELECT 'text' AS value");
			DMibExpect(NullFirstResult.m_Columns.f_GetLen(), ==, umint(1));
			if (NullFirstResult.m_Columns.f_GetLen() == 1)
				DMibExpect(NullFirstResult.m_Columns[0].m_ValueType, ==, ESqlValueType::mc_Text);

			CSqlRawStream NullFirstStream = co_await Database.f_QueryRawStream("SELECT NULL AS value UNION ALL SELECT 'text' AS value");
			DMibExpect(NullFirstStream.m_Columns.f_GetLen(), ==, umint(1));
			if (NullFirstStream.m_Columns.f_GetLen() == 1)
				DMibExpect(NullFirstStream.m_Columns[0].m_ValueType, ==, ESqlValueType::mc_Text);

			umint nStreamRows = 0;
			for (auto iBatch = co_await fg_Move(NullFirstStream.m_Rows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
				nStreamRows += (*iBatch).f_GetLen();
			DMibExpect(nStreamRows, ==, umint(2));

			DMibTestCategory("Raw mutation with RETURNING reports its affected rows") -> TCFuture<void>
			{
				umint nAffected = co_await Database.f_ExecuteRaw
					(
						NStr::CStr("INSERT INTO people (email) VALUES ('sqlite-returning-affected-1@example.com'), ('sqlite-returning-affected-2@example.com') RETURNING id")
					)
				;
				DMibExpect(nAffected, ==, umint(2));

				co_return {};
			};

			DMibTestCategory("Typed fields reject values of another storage class") -> TCFuture<void>
			{
				auto Row = NDatabaseBackend::fg_TestValueTypesRow("sqlite-storage-class@example.com");
				co_await Database.f_Insert<NDatabaseBackend::gc_InsertValueTypes>(fg_TempCopy(Row));
				co_await Database.f_ExecuteRaw(NStr::CStr("UPDATE value_types SET float64_value = 'not a number' WHERE key = 'sqlite-storage-class@example.com'"));

				auto Result = co_await Database.f_QueryOne<NDatabaseBackend::gc_SelectValueTypesByKey>(NStr::CStr(Row.m_Key)).f_Wrap();
				DMibExpect(bool(Result), ==, false);

				co_return {};
			};

			DMibTestCategory("Time fields accept CURRENT_TIMESTAMP values") -> TCFuture<void>
			{
				auto Row = NDatabaseBackend::fg_TestValueTypesRow("sqlite-current-timestamp@example.com");
				co_await Database.f_Insert<NDatabaseBackend::gc_InsertValueTypes>(fg_TempCopy(Row));
				co_await Database.f_ExecuteRaw(NStr::CStr("UPDATE value_types SET time_value = CURRENT_TIMESTAMP WHERE key = 'sqlite-current-timestamp@example.com'"));

				auto Result = co_await Database.f_QueryOne<NDatabaseBackend::gc_SelectValueTypesByKey>(NStr::CStr(Row.m_Key)).f_Wrap();
				DMibExpect(bool(Result), ==, true);

				co_return {};
			};

			DMibTestCategory("Text keeps embedded NUL characters") -> TCFuture<void>
			{
				NStr::CStr const TextWithNul("a\0b", 3);
				DMibExpect(TextWithNul.f_GetLen(), ==, umint(3))(NMib::NTest::ETest_FailAndStop);

				NContainer::TCVector<CSqlValue> Parameters;
				Parameters.f_InsertLast(TextWithNul);
				Parameters.f_InsertLast(TextWithNul);
				CSqlRawResult Result = co_await Database.f_QueryRaw(NStr::CStr("SELECT ? AS value, length(CAST(? AS BLOB)) AS bytes"), fg_Move(Parameters));
				DMibExpect(Result.m_Rows.f_GetLen(), ==, umint(1))(NMib::NTest::ETest_FailAndStop);
				DMibExpect(Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>().f_GetLen(), ==, umint(3));
				DMibExpect(Result.m_Rows[0].m_Values[1].f_GetAsType<int64>(), ==, int64(3));

				co_return {};
			};

			DMibTestCategory("Inference reaching the end does not execute the statement again") -> TCFuture<void>
			{
				auto SelectStream = co_await Database.f_QueryRawStream("SELECT NULL AS value");
				DMibExpect(co_await fg_CountRawStreamRows(fg_Move(SelectStream)), ==, umint(1));

				NStr::CStr const InsertReturningNull = "INSERT INTO people (email) VALUES ('sqlite-raw-stream-returning-null@example.com') RETURNING NULL";
				auto InsertStream = co_await Database.f_QueryRawStream(InsertReturningNull);
				DMibExpect(co_await fg_CountRawStreamRows(fg_Move(InsertStream)), ==, umint(1));

				{
					auto Transaction = co_await Database.f_BeginTransaction();
					auto TransactionSelectStream = co_await Transaction.f_QueryRawStream("SELECT NULL AS value");
					DMibExpect(co_await fg_CountRawStreamRows(fg_Move(TransactionSelectStream)), ==, umint(1));
					auto TransactionInsertStream = co_await Transaction.f_QueryRawStream(InsertReturningNull);
					DMibExpect(co_await fg_CountRawStreamRows(fg_Move(TransactionInsertStream)), ==, umint(1));
					co_await Transaction.f_Commit();
				}

				umint nInserted = co_await Database.f_Count<NDatabaseBackend::gc_SelectPersonByEmail>(NStr::CStr("sqlite-raw-stream-returning-null@example.com"));
				DMibExpect(nInserted, ==, umint(2));

				co_return {};
			};

			co_await Database.f_Insert<NDatabaseBackend::gc_InsertPerson>(NStr::CStr("sqlite-raw-column-type@example.com"));

			CSqlRawStream Stream = co_await Database.f_QueryRawStream("SELECT email FROM people WHERE email = 'sqlite-raw-column-type@example.com'");
			DMibExpect(Stream.m_Columns.f_GetLen(), ==, umint(1));
			if (Stream.m_Columns.f_GetLen() == 1)
				DMibExpect(Stream.m_Columns[0].m_ValueType, ==, ESqlValueType::mc_Text);

			co_return {};
		};

		DMibTestSuite("SQLite rowid autoincrement is monotonic across inserts") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteRowidAutoincrement.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			NContainer::TCVector<int64> IDs;
			for (umint iIteration = 0; iIteration < 16; ++iIteration)
			{
				NStr::CStr Email = "sqlite-rowid-{}@example.com"_f << iIteration;
				int64 ID = co_await Database.template f_InsertReturning<&NDatabaseBackend::CPersonRow::m_ID, NDatabaseBackend::gc_InsertPerson>(Email);
				IDs.f_InsertLast(ID);
			}

			DMibExpect(IDs.f_GetLen(), ==, umint(16));
			for (umint iID = 1; iID < IDs.f_GetLen(); ++iID)
			{
				DMibTestPath("step {}"_f << iID);
				DMibExpect(IDs[iID], >, IDs[iID - 1]);
			}

			int64 const LastID = IDs[IDs.f_GetLen() - 1];

			co_await Database.template f_DeleteByID<NDatabaseBackend::gc_PersonTable, &NDatabaseBackend::CPersonRow::m_ID>(LastID);

			int64 NextID = co_await Database.template f_InsertReturning<&NDatabaseBackend::CPersonRow::m_ID, NDatabaseBackend::gc_InsertPerson>
				(
					NStr::CStr("sqlite-rowid-post-delete@example.com")
				)
			;
			DMibExpect(NextID, >, LastID);

			co_return {};
		};

		DMibTestSuite("SQLite statement cache reuses prepared select across calls") -> TCFuture<void>
		{
			NConcurrency::TCActor<ICSqlDatabaseBackendActor> Backend = fg_CreateSqliteBackendFactory(":memory:")(&NDatabaseBackend::gc_SchemaVersions);
			CSqlDatabaseClient Database(fg_TempCopy(Backend));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			for (umint iIteration = 0; iIteration < 8; ++iIteration)
			{
				NStr::CStr Email = "sqlite-cache-{}@example.com"_f << iIteration;
				co_await Database.f_Insert<NDatabaseBackend::gc_InsertPerson>(Email);
			}

			for (umint Pass = 0; Pass < 32; ++Pass)
			{
				DMibTestPath("pass {}"_f << Pass);

				umint nMatching = 0;
				for (umint iIteration = 0; iIteration < 8; ++iIteration)
				{
					NStr::CStr Key = "sqlite-cache-{}@example.com"_f << iIteration;
					auto Person = co_await Database.template f_QueryOptional<NDatabaseBackend::gc_SelectPersonByEmail>(Key);
					if (bool(Person))
						++nMatching;
				}
				DMibExpect(nMatching, ==, umint(8));

				umint nCount = co_await Database.template f_Count<NDatabaseBackend::gc_SelectPersonByEmailLike>(NStr::CStr("sqlite-cache-%"));
				DMibExpect(nCount, ==, umint(8));
			}

			co_return {};
		};

		DMibTestSuite("SQLite foreign key pragma enforces references") -> TCFuture<void>
		{
			CStr DatabasePath = NFile::CFile::fs_GetProgramDirectory() / "TestSQLiteForeignKeys.sqlite";
			fg_DeleteSqliteDatabaseFiles(DatabasePath);

			CSqlDatabaseClient Database(fg_CreateSqliteBackendFactory(DatabasePath)(&NDatabaseBackend::gc_SchemaVersions));
			co_await Database.f_Open();
			co_await Database.f_ApplySchema();

			NMib::NSQL::NTest::CUserRow User;
			User.m_Email = "sqlite-fk-user@example.com";
			co_await Database.f_Insert(NMib::NSQL::NTest::gc_UserTable, fg_TempCopy(User));

			NMib::NSQL::NTest::CUserRoleRow ValidRole;
			ValidRole.m_UserID = 1;
			ValidRole.m_Role = "admin";
			co_await Database.f_Insert(NMib::NSQL::NTest::gc_UserRoleTable, fg_TempCopy(ValidRole));

			NMib::NSQL::NTest::CUserRoleRow OrphanRole;
			OrphanRole.m_UserID = 999999;
			OrphanRole.m_Role = "ghost";
			auto Bad = co_await Database.f_Insert(NMib::NSQL::NTest::gc_UserRoleTable, fg_Move(OrphanRole)).f_Wrap();
			NDatabaseBackend::fg_TestExpectSqlError(Bad, NStr::CStr("foreign key violation"), ESqlErrorCategory::mc_ForeignKeyViolation);

			co_return {};
		};
	}

	DMibTestRegister(CSQLiteDatabase_General_Tests, Malterlib::SQL);
}
