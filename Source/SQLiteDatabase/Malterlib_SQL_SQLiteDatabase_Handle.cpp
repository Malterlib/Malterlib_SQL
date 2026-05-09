// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_SQLiteDatabase_Internal.h"

#include "../Malterlib_SQL_SQLite_Init.h"

namespace NMib::NSQL::NPrivate
{
	// SQLite can include leading empty statements, comments and byte order marks in the SQL it reports. Skip them before looking for a data
	// change or WITH.
	static bool fsg_SqliteIsDataModification(sqlite3_stmt *_pStatement)
	{
		ch8 const *pSql = sqlite3_sql(_pStatement);
		if (!pSql)
			return true;

		while (*pSql)
		{
			if (*pSql == ' ' || *pSql == '\t' || *pSql == '\n' || *pSql == '\r' || *pSql == '\f' || *pSql == '\v' || *pSql == ';')
				++pSql;
			else if (uint8(pSql[0]) == 0xEF && uint8(pSql[1]) == 0xBB && uint8(pSql[2]) == 0xBF)
				pSql += 3;
			else if (pSql[0] == '-' && pSql[1] == '-')
			{
				while (*pSql && *pSql != '\n')
					++pSql;
			}
			else if (pSql[0] == '/' && pSql[1] == '*')
			{
				pSql += 2;
				while (*pSql && !(pSql[0] == '*' && pSql[1] == '/'))
					++pSql;

				if (*pSql)
					pSql += 2;
			}
			else
				break;
		}

		// Allow one more letter than the longest keyword so a longer word cannot match its prefix.
		ch8 Keyword[8];
		umint nKeyword = 0;
		for (; nKeyword < 8; ++nKeyword)
		{
			ch8 Char = pSql[nKeyword];
			if (Char >= 'A' && Char <= 'Z')
				Char = ch8(Char - 'A' + 'a');
			else if (Char < 'a' || Char > 'z')
				break;

			Keyword[nKeyword] = Char;
		}

		auto fIsKeyword = [&](ch8 const *_pKeyword)
			{
				umint iChar = 0;
				for (; iChar < nKeyword; ++iChar)
				{
					if (_pKeyword[iChar] != Keyword[iChar])
						return false;
				}

				return _pKeyword[iChar] == 0;
			}
		;

		return fIsKeyword("insert") || fIsKeyword("update") || fIsKeyword("delete") || fIsKeyword("replace") || fIsKeyword("with");
	}

	static umint fsg_SqliteAffectedRows(sqlite3 *_pDatabase, sqlite3_stmt *_pStatement, int64 _TotalChangesBefore)
	{
		// Most non-DML statements leave sqlite3_changes64() at an earlier count. An unchanged total means the current statement counted no rows.
		if (sqlite3_total_changes64(_pDatabase) == _TotalChangesBefore)
			return umint(0);

		// With foreign keys enforced, DROP TABLE can delete rows and change the total without updating sqlite3_changes64().
		if (!fsg_SqliteIsDataModification(_pStatement))
			return umint(0);

		return umint(sqlite3_changes64(_pDatabase));
	}

	// A mutation with RETURNING yields rows before completion. SQLite sets sqlite3_changes64() only at completion.
	static int fsg_SqliteStepToDone(sqlite3_stmt *_pStatement)
	{
		int Result = sqlite3_step(_pStatement);
		while (Result == SQLITE_ROW)
			Result = sqlite3_step(_pStatement);

		return Result;
	}

	CSqliteStatement::CSqliteStatement(sqlite3_stmt *_pStatement)
		: m_pStatement(_pStatement)
	{
	}

	CSqliteStatement::CSqliteStatement(CSqliteStatement &&_Other)
		: m_pStatement(_Other.m_pStatement)
	{
		_Other.m_pStatement = nullptr;
	}

	CSqliteStatement::~CSqliteStatement()
	{
		if (m_pStatement)
			sqlite3_finalize(m_pStatement);
	}

	CSqliteStatement &CSqliteStatement::operator = (CSqliteStatement &&_Other)
	{
		if (this == &_Other)
			return *this;

		if (m_pStatement)
			sqlite3_finalize(m_pStatement);

		m_pStatement = _Other.m_pStatement;
		_Other.m_pStatement = nullptr;

		return *this;
	}

	CSqliteCachedStatement::CSqliteCachedStatement(sqlite3_stmt *_pStatement)
		: m_pStatement(_pStatement)
	{
	}

	CSqliteCachedStatement::CSqliteCachedStatement(CSqliteCachedStatement &&_Other)
		: m_pStatement(_Other.m_pStatement)
	{
		_Other.m_pStatement = nullptr;
	}

	CSqliteCachedStatement::~CSqliteCachedStatement()
	{
		if (m_pStatement)
		{
			sqlite3_reset(m_pStatement);
			sqlite3_clear_bindings(m_pStatement);
		}
	}

	CSqliteCachedStatement &CSqliteCachedStatement::operator = (CSqliteCachedStatement &&_Other)
	{
		if (this == &_Other)
			return *this;

		if (m_pStatement)
		{
			sqlite3_reset(m_pStatement);
			sqlite3_clear_bindings(m_pStatement);
		}

		m_pStatement = _Other.m_pStatement;
		_Other.m_pStatement = nullptr;

		return *this;
	}

	// Setting case_sensitive_like to either value replaces the built-in LIKE. On a schema reload, SQLite can then reject an index or generated
	// column that uses LIKE.
	static int fsg_SqliteAuthorize(void *_pContext, int _Action, ch8 const *_pArgument0, ch8 const *_pArgument1, ch8 const *_pDatabase, ch8 const *_pTrigger)
	{
		if (_Action == SQLITE_PRAGMA && _pArgument0 && _pArgument1 && sqlite3_stricmp(_pArgument0, "case_sensitive_like") == 0)
			return SQLITE_DENY;

		return SQLITE_OK;
	}

	CSQLiteDatabaseHandle::~CSQLiteDatabaseHandle()
	{
		fp_Close();
	}

	NConcurrency::TCWrapped<void> CSQLiteDatabaseHandle::f_Open(NStr::CStr const &_Path)
	{
		DMibCheck(!mp_pDatabase);

		fg_SqliteEnsureInitialized();

		if (sqlite3_open(_Path.f_GetStr(), &mp_pDatabase) != SQLITE_OK)
		{
			auto Error = fg_SqliteError(mp_pDatabase, "Failed to open SQLite database");
			fp_Close();

			co_return Error;
		}

		// SQLite can read an unknown double-quoted identifier as a string literal, hiding a schema mismatch.
		sqlite3_db_config(mp_pDatabase, SQLITE_DBCONFIG_DQS_DML, 0, nullptr);
		sqlite3_db_config(mp_pDatabase, SQLITE_DBCONFIG_DQS_DDL, 0, nullptr);
		sqlite3_set_authorizer(mp_pDatabase, fsg_SqliteAuthorize, nullptr);

		co_await f_Execute("PRAGMA foreign_keys=ON");

		sqlite3_busy_timeout(mp_pDatabase, gc_SqliteBusyTimeoutMilliseconds);

		co_await f_RecordJournalMode();
		m_MaxPageCount = co_await f_SelectInteger(NStr::CStr("PRAGMA max_page_count"), {});
		m_bTrustedSchema = co_await f_SelectInteger(NStr::CStr("PRAGMA trusted_schema"), {}) != 0;

		m_RestorePragmaSql.f_Clear();
		for (ch8 const *pPragma : gc_SqliteRestoredPragmas)
		{
			// A pragma such as mmap_size can return no value when it does not apply to the database.
			auto Reported = co_await f_SelectRaw(NStr::CStr::CFormat("PRAGMA {}") << pPragma, {});
			if (Reported.m_Rows.f_IsEmpty())
				continue;

			if (Reported.m_Rows.f_GetLen() != 1 || Reported.m_Rows[0].m_Values.f_GetLen() != 1 || Reported.m_Rows[0].m_Values[0].f_GetTypeID() != ESqlValueType::mc_Integer64)
				co_return DMibErrorDatabaseInstance(NStr::CStr::CFormat("SQLite did not report its {} setting as one integer") << pPragma);

			int64 Value = Reported.m_Rows[0].m_Values[0].f_GetAsType<int64>();
			// secure_delete reports FAST as 2, but setting it to 2 enables ON.
			if (NStr::CStr(pPragma) == "secure_delete" && Value == 2)
				m_RestorePragmaSql.f_InsertLast(NStr::CStr("PRAGMA secure_delete=FAST"));
			else
				m_RestorePragmaSql.f_InsertLast(NStr::CStr::CFormat("PRAGMA {}={}") << pPragma << Value);
		}

		co_return {};
	}

	NConcurrency::TCWrapped<void> CSQLiteDatabaseHandle::f_RecordJournalMode()
	{
		auto Result = co_await f_SelectRaw(NStr::CStr("PRAGMA journal_mode"), {});
		if (Result.m_Rows.f_GetLen() != 1 || Result.m_Rows[0].m_Values.f_GetLen() != 1)
			co_return DMibErrorDatabaseInstance("SQLite did not report its journal mode");

		m_JournalMode = Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>().f_LowerCase();

		co_return {};
	}

	NConcurrency::TCWrapped<void> CSQLiteDatabaseHandle::f_Execute(NStr::CStr const &_Sql)
	{
		auto Statement = co_await fp_Prepare(_Sql);
		auto Result = sqlite3_step(Statement.m_pStatement);

		if (Result != SQLITE_DONE && Result != SQLITE_ROW)
			co_return fg_SqliteError(mp_pDatabase, "Failed to execute SQLite statement");

		co_return {};
	}

	NConcurrency::TCWrapped<void> CSQLiteDatabaseHandle::f_Execute(NStr::CStr const &_Sql, NContainer::TCVector<CSqlValue> const &_Values)
	{
		auto Statement = co_await f_Prepare(_Sql, _Values);
		auto Result = sqlite3_step(Statement.m_pStatement);

		if (Result != SQLITE_DONE && Result != SQLITE_ROW)
			co_return fg_SqliteError(mp_pDatabase, "Failed to execute SQLite statement");

		co_return {};
	}

	NConcurrency::TCWrapped<void> CSQLiteDatabaseHandle::f_Execute(NStr::CStr const &_Sql, NContainer::TCVector<CSqlColumnValue> const &_Values)
	{
		auto Statement = co_await f_Prepare(_Sql, _Values);
		auto Result = sqlite3_step(Statement.m_pStatement);

		if (Result != SQLITE_DONE && Result != SQLITE_ROW)
			co_return fg_SqliteError(mp_pDatabase, "Failed to execute SQLite statement");

		co_return {};
	}

	NConcurrency::TCWrapped<int64> CSQLiteDatabaseHandle::f_ExecuteReturningLastInsertID(NStr::CStr const &_Sql, NContainer::TCVector<CSqlColumnValue> const &_Values)
	{
		auto Statement = co_await f_Prepare(_Sql, _Values);
		// With count_changes enabled, SQLite updates the change counter only after the statement finishes.
		auto Result = fsg_SqliteStepToDone(Statement.m_pStatement);

		if (Result != SQLITE_DONE)
			co_return fg_SqliteError(mp_pDatabase, "Failed to execute SQLite insert");

		// A trigger can skip the insert with RAISE(IGNORE), leaving the previous insert's rowid in place.
		if (sqlite3_changes64(mp_pDatabase) == 0)
			co_return DMibErrorDatabaseInstance("SQLite insert did not insert a row");

		co_return int64(sqlite3_last_insert_rowid(mp_pDatabase));
	}

	NConcurrency::TCWrapped<umint> CSQLiteDatabaseHandle::f_ExecuteAffected(NStr::CStr const &_Sql, NContainer::TCVector<CSqlValue> const &_Values)
	{
		int64 TotalChangesBefore = sqlite3_total_changes64(mp_pDatabase);
		auto Statement = co_await f_Prepare(_Sql, _Values);
		auto Result = fsg_SqliteStepToDone(Statement.m_pStatement);

		if (Result != SQLITE_DONE)
			co_return fg_SqliteError(mp_pDatabase, "Failed to execute SQLite statement");

		co_return fsg_SqliteAffectedRows(mp_pDatabase, Statement.m_pStatement, TotalChangesBefore);
	}

	NConcurrency::TCWrapped<umint> CSQLiteDatabaseHandle::f_ExecuteAffected(NStr::CStr const &_Sql, NContainer::TCVector<CSqlColumnValue> const &_Values)
	{
		int64 TotalChangesBefore = sqlite3_total_changes64(mp_pDatabase);
		auto Statement = co_await f_Prepare(_Sql, _Values);
		auto Result = fsg_SqliteStepToDone(Statement.m_pStatement);

		if (Result != SQLITE_DONE)
			co_return fg_SqliteError(mp_pDatabase, "Failed to execute SQLite statement");

		co_return fsg_SqliteAffectedRows(mp_pDatabase, Statement.m_pStatement, TotalChangesBefore);
	}

	// An explicit BEGIN or SAVEPOINT disables autocommit. The implicit transaction for a single statement leaves it enabled.
	bool CSQLiteDatabaseHandle::f_IsAutocommit() const
	{
		return sqlite3_get_autocommit(mp_pDatabase) != 0;
	}

	bool CSQLiteDatabaseHandle::f_IsOpen() const
	{
		return mp_pDatabase != nullptr;
	}

	NConcurrency::TCWrapped<umint> CSQLiteDatabaseHandle::f_ExecuteBatchAffected(NStr::CStr const &_Sql, NContainer::TCVector<NContainer::TCVector<CSqlColumnValue>> const &_Rows)
	{
		if (_Rows.f_IsEmpty())
			co_return umint(0);

		auto Statement = co_await fp_Prepare(_Sql);

		umint nTotalAffected = 0;
		for (auto const &Row : _Rows)
		{
			int64 TotalChangesBefore = sqlite3_total_changes64(mp_pDatabase);
			co_await fp_BindValues(*Statement.m_pStatement, Row);

			auto StepResult = fsg_SqliteStepToDone(Statement.m_pStatement);
			if (StepResult != SQLITE_DONE)
				co_return fg_SqliteError(mp_pDatabase, "Failed to execute SQLite batch insert statement");

			nTotalAffected += fsg_SqliteAffectedRows(mp_pDatabase, Statement.m_pStatement, TotalChangesBefore);

			auto ResetResult = sqlite3_reset(Statement.m_pStatement);
			if (ResetResult != SQLITE_OK)
				co_return fg_SqliteError(mp_pDatabase, "Failed to reset SQLite batch insert statement");

			sqlite3_clear_bindings(Statement.m_pStatement);
		}

		co_return nTotalAffected;
	}

	NConcurrency::TCWrapped<CSqliteStatement> CSQLiteDatabaseHandle::f_Prepare(NStr::CStr const &_Sql, NContainer::TCVector<CSqlValue> const &_Values)
	{
		auto Statement = co_await fp_Prepare(_Sql);
		co_await fp_BindValues(*Statement.m_pStatement, _Values);

		co_return fg_Move(Statement);
	}

	NConcurrency::TCWrapped<CSqliteStatement> CSQLiteDatabaseHandle::f_Prepare(NStr::CStr const &_Sql, NContainer::TCVector<CSqlColumnValue> const &_Values)
	{
		auto Statement = co_await fp_Prepare(_Sql);
		co_await fp_BindValues(*Statement.m_pStatement, _Values);

		co_return fg_Move(Statement);
	}

	NConcurrency::TCWrapped<CSqliteCachedStatement> CSQLiteDatabaseHandle::f_PrepareCached(CSqliteCacheKey _Key, NStr::CStr const &_Sql, NContainer::TCVector<CSqlValue> const &_Values)
	{
		auto *pStatement = co_await fp_LookupOrPrepare(_Key, _Sql);
		CSqliteCachedStatement Borrowed(pStatement);
		co_await fp_BindValues(*pStatement, _Values);

		co_return fg_Move(Borrowed);
	}

	NConcurrency::TCWrapped<CSqliteCachedStatement> CSQLiteDatabaseHandle::f_PrepareCached(CSqliteCacheKey _Key, NStr::CStr const &_Sql, NContainer::TCVector<CSqlColumnValue> const &_Values)
	{
		auto *pStatement = co_await fp_LookupOrPrepare(_Key, _Sql);
		CSqliteCachedStatement Borrowed(pStatement);
		co_await fp_BindValues(*pStatement, _Values);

		co_return fg_Move(Borrowed);
	}

	NConcurrency::TCWrapped<void> CSQLiteDatabaseHandle::f_ExecuteCached(CSqliteCacheKey _Key, NStr::CStr const &_Sql, NContainer::TCVector<CSqlColumnValue> const &_Values)
	{
		auto Statement = co_await f_PrepareCached(_Key, _Sql, _Values);
		auto Result = sqlite3_step(Statement.m_pStatement);

		if (Result != SQLITE_DONE && Result != SQLITE_ROW)
			co_return fg_SqliteError(mp_pDatabase, "Failed to execute SQLite statement");

		co_return {};
	}

	auto CSQLiteDatabaseHandle::f_ExecuteReturningLastInsertIDCached(CSqliteCacheKey _Key, NStr::CStr const &_Sql, NContainer::TCVector<CSqlColumnValue> const &_Values)
		-> NConcurrency::TCWrapped<int64>
	{
		auto Statement = co_await f_PrepareCached(_Key, _Sql, _Values);
		// With count_changes enabled, SQLite updates the change counter only after the statement finishes.
		auto Result = fsg_SqliteStepToDone(Statement.m_pStatement);

		if (Result != SQLITE_DONE)
			co_return fg_SqliteError(mp_pDatabase, "Failed to execute SQLite insert");

		// A trigger can skip the insert with RAISE(IGNORE), leaving the previous insert's rowid in place.
		if (sqlite3_changes64(mp_pDatabase) == 0)
			co_return DMibErrorDatabaseInstance("SQLite insert did not insert a row");

		co_return int64(sqlite3_last_insert_rowid(mp_pDatabase));
	}

	NConcurrency::TCWrapped<umint> CSQLiteDatabaseHandle::f_ExecuteAffectedCached(CSqliteCacheKey _Key, NStr::CStr const &_Sql, NContainer::TCVector<CSqlValue> const &_Values)
	{
		int64 TotalChangesBefore = sqlite3_total_changes64(mp_pDatabase);
		auto Statement = co_await f_PrepareCached(_Key, _Sql, _Values);
		auto Result = fsg_SqliteStepToDone(Statement.m_pStatement);

		if (Result != SQLITE_DONE)
			co_return fg_SqliteError(mp_pDatabase, "Failed to execute SQLite statement");

		co_return fsg_SqliteAffectedRows(mp_pDatabase, Statement.m_pStatement, TotalChangesBefore);
	}

	NConcurrency::TCWrapped<umint> CSQLiteDatabaseHandle::f_ExecuteAffectedCached(CSqliteCacheKey _Key, NStr::CStr const &_Sql, NContainer::TCVector<CSqlColumnValue> const &_Values)
	{
		int64 TotalChangesBefore = sqlite3_total_changes64(mp_pDatabase);
		auto Statement = co_await f_PrepareCached(_Key, _Sql, _Values);
		auto Result = fsg_SqliteStepToDone(Statement.m_pStatement);

		if (Result != SQLITE_DONE)
			co_return fg_SqliteError(mp_pDatabase, "Failed to execute SQLite statement");

		co_return fsg_SqliteAffectedRows(mp_pDatabase, Statement.m_pStatement, TotalChangesBefore);
	}

	auto CSQLiteDatabaseHandle::f_ExecuteBatchAffectedCached(CSqliteCacheKey _Key, NStr::CStr const &_Sql, NContainer::TCVector<NContainer::TCVector<CSqlColumnValue>> const &_Rows)
		-> NConcurrency::TCWrapped<umint>
	{
		if (_Rows.f_IsEmpty())
			co_return umint(0);

		auto *pStatement = co_await fp_LookupOrPrepare(_Key, _Sql);
		CSqliteCachedStatement Borrowed(pStatement);

		umint nTotalAffected = 0;
		for (auto const &Row : _Rows)
		{
			int64 TotalChangesBefore = sqlite3_total_changes64(mp_pDatabase);
			co_await fp_BindValues(*pStatement, Row);

			auto StepResult = fsg_SqliteStepToDone(pStatement);
			if (StepResult != SQLITE_DONE)
				co_return fg_SqliteError(mp_pDatabase, "Failed to execute SQLite batch insert statement");

			nTotalAffected += fsg_SqliteAffectedRows(mp_pDatabase, pStatement, TotalChangesBefore);

			auto ResetResult = sqlite3_reset(pStatement);
			if (ResetResult != SQLITE_OK)
				co_return fg_SqliteError(mp_pDatabase, "Failed to reset SQLite batch insert statement");

			sqlite3_clear_bindings(pStatement);
		}

		co_return nTotalAffected;
	}

	NConcurrency::TCWrapped<int64> CSQLiteDatabaseHandle::f_SelectIntegerCached(CSqliteCacheKey _Key, NStr::CStr const &_Sql, NContainer::TCVector<CSqlValue> const &_Values)
	{
		auto Statement = co_await f_PrepareCached(_Key, _Sql, _Values);
		auto Result = sqlite3_step(Statement.m_pStatement);
		if (Result != SQLITE_ROW)
			co_return fg_SqliteError(mp_pDatabase, "Failed to execute SQLite scalar select");

		int64 Value = sqlite3_column_int64(Statement.m_pStatement, 0);

		Result = sqlite3_step(Statement.m_pStatement);
		if (Result != SQLITE_DONE)
			co_return fg_SqliteError(mp_pDatabase, "SQLite scalar select returned unexpected extra rows");

		co_return Value;
	}

	NConcurrency::TCWrapped<bool> CSQLiteDatabaseHandle::f_HasRows(NStr::CStr const &_Sql, NContainer::TCVector<CSqlValue> const &_Values)
	{
		auto Statement = co_await f_Prepare(_Sql, _Values);
		auto Result = sqlite3_step(Statement.m_pStatement);

		if (Result == SQLITE_ROW)
			co_return true;

		if (Result == SQLITE_DONE)
			co_return false;

		co_return fg_SqliteError(mp_pDatabase, "Failed to execute SQLite row check");
	}

	NConcurrency::TCWrapped<bool> CSQLiteDatabaseHandle::f_HasSchemaVersion(NStr::CStr const &_SchemaVersionID)
	{
		NContainer::TCVector<CSqlValue> VersionValues;
		VersionValues.f_InsertLast(_SchemaVersionID);

		co_return f_HasRows(fg_SqliteHasSchemaVersionSql(), VersionValues);
	}

	NConcurrency::TCWrapped<NContainer::TCVector<CSqliteAppliedSchemaVersion>> CSQLiteDatabaseHandle::f_ReadAppliedSchemaVersions()
	{
		NContainer::TCVector<CSqliteAppliedSchemaVersion> Versions;
		auto Statement = co_await fp_Prepare(fg_SqliteReadSchemaVersionsSql());

		for (;;)
		{
			auto Result = sqlite3_step(Statement.m_pStatement);

			if (Result == SQLITE_DONE)
				co_return Versions;

			if (Result != SQLITE_ROW)
				co_return fg_SqliteError(mp_pDatabase, "Failed to read SQLite schema versions");

			CSqliteAppliedSchemaVersion Version;
			auto const *pID = sqlite3_column_text(Statement.m_pStatement, 0);
			auto const *pChecksum = sqlite3_column_text(Statement.m_pStatement, 1);
			Version.m_ID = pID ? reinterpret_cast<ch8 const *>(pID) : "";
			Version.m_Checksum = pChecksum ? reinterpret_cast<ch8 const *>(pChecksum) : "";

			Versions.f_InsertLast(fg_Move(Version));
		}
	}

	NConcurrency::TCWrapped<void> CSQLiteDatabaseHandle::f_ValidateAppliedSchemaVersions(NContainer::TCVector<CSqlSchemaVersionDescription> const &_ExpectedVersions)
	{
		using namespace NStr;

		auto AppliedVersions = co_await f_ReadAppliedSchemaVersions();
		for (auto const &AppliedVersion : AppliedVersions)
		{
			auto const *pExpectedVersion = (CSqlSchemaVersionDescription const *)nullptr;

			for (auto const &ExpectedVersion : _ExpectedVersions)
			{
				if (ExpectedVersion.f_ID() == AppliedVersion.m_ID)
				{
					pExpectedVersion = &ExpectedVersion;

					break;
				}
			}

			if (!pExpectedVersion)
				co_return DMibErrorDatabaseInstance("SQLite database has unknown applied schema version '{}'"_f << AppliedVersion.m_ID);

			if (pExpectedVersion->m_Checksum != AppliedVersion.m_Checksum)
				co_return DMibErrorDatabaseInstance("SQLite schema version '{}' checksum mismatch"_f << AppliedVersion.m_ID);
		}

		co_return {};
	}

	NConcurrency::TCWrapped<bool> CSQLiteDatabaseHandle::f_HasTable(NStr::CStr const &_TableName)
	{
		NContainer::TCVector<CSqlValue> Values;
		Values.f_InsertLast(_TableName);

		co_return f_HasRows(fg_SqliteHasTableSql(), Values);
	}

	NConcurrency::TCWrapped<bool> CSQLiteDatabaseHandle::f_HasColumn(NStr::CStr const &_TableName, NStr::CStr const &_ColumnName)
	{
		auto ColumnNames = co_await f_ColumnNames(_TableName);
		for (auto const &ColumnName : ColumnNames)
		{
			if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(ColumnName, _ColumnName))
				co_return true;
		}

		co_return false;
	}

	NConcurrency::TCWrapped<NContainer::TCVector<NStr::CStr>> CSQLiteDatabaseHandle::f_ColumnNames(NStr::CStr const &_TableName)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			// table_xinfo includes generated and hidden columns omitted by table_info.
			Appender += "PRAGMA table_xinfo(";
			fg_SqliteAppendQuotedIdentifier(Appender, _TableName);
			Appender += ")";
		}

		NContainer::TCVector<NStr::CStr> ColumnNames;
		auto Statement = co_await fp_Prepare(Sql);
		for (;;)
		{
			auto Result = sqlite3_step(Statement.m_pStatement);

			if (Result == SQLITE_DONE)
				co_return fg_Move(ColumnNames);

			if (Result != SQLITE_ROW)
				co_return fg_SqliteError(mp_pDatabase, "Failed to inspect SQLite table columns");

			auto const *pText = reinterpret_cast<ch8 const *>(sqlite3_column_text(Statement.m_pStatement, 1));
			ColumnNames.f_InsertLast(NStr::CStr(pText, sqlite3_column_bytes(Statement.m_pStatement, 1)));
		}
	}

	NConcurrency::TCWrapped<void> CSQLiteDatabaseHandle::f_MarkSchemaVersionApplied(NStr::CStr const &_SchemaVersionID)
	{
		co_return DMibErrorDatabaseInstance("Internal SQLite schema version application requires checksum");
	}

	NConcurrency::TCWrapped<void> CSQLiteDatabaseHandle::f_MarkSchemaVersionApplied(CSqlSchemaVersionDescription const &_SchemaVersion)
	{
		NContainer::TCVector<CSqlValue> VersionValues;
		VersionValues.f_InsertLast(_SchemaVersion.f_ID());
		VersionValues.f_InsertLast(_SchemaVersion.f_DatabaseName());
		VersionValues.f_InsertLast(_SchemaVersion.m_Checksum);
		VersionValues.f_InsertLast(NStr::CStr("Malterlib"));

		co_return f_Execute(fg_SqliteInsertSchemaVersionSql(), VersionValues);
	}

	NConcurrency::TCWrapped<CSqlRowDataPointer> CSQLiteDatabaseHandle::f_SelectNext(sqlite3_stmt &_Statement, CSqlRowMapping const &_Mapping)
	{
		auto Result = sqlite3_step(&_Statement);

		if (Result == SQLITE_DONE)
			co_return nullptr;

		if (Result != SQLITE_ROW)
			co_return fg_SqliteError(mp_pDatabase, "Failed to execute SQLite select");

		auto pRow = _Mapping.f_CreateRow();
		if (auto pException = fp_MapRow(_Statement, _Mapping, *pRow))
			co_return pException;

		co_return pRow;
	}

	NConcurrency::TCWrapped<CSqlRowDataBatch> CSQLiteDatabaseHandle::f_Select(NStr::CStr const &_Sql, NContainer::TCVector<CSqlValue> const &_Values, CSqlRowMapping const &_Mapping)
	{
		auto Statement = co_await f_Prepare(_Sql, _Values);

		CSqlRowDataBatch Batch;
		for (;;)
		{
			auto pRow = co_await f_SelectNext(*Statement.m_pStatement, _Mapping);
			if (!pRow)
				break;
			Batch.f_InsertLast(fg_Move(pRow));
		}

		co_return Batch;
	}

	void CSQLiteDatabaseHandle::f_Close()
	{
		fp_Close();
		m_bNeedsRawSqlReset = false;
		m_bSynchronousNormal = false;
		m_JournalMode.f_Clear();
		m_MaxPageCount = 0;
	}

	void CSQLiteDatabaseHandle::fp_Close()
	{
		if (!mp_pDatabase)
			return;

		for (auto iEntry = mp_StatementCache.f_Entries().f_GetIterator(); iEntry; ++iEntry)
		{
			if (iEntry->f_Value())
				sqlite3_finalize(iEntry->f_Value());
		}
		mp_StatementCache.f_Clear();

		auto Result = sqlite3_close(mp_pDatabase);
		(void)Result;
		DMibSafeCheck(Result == SQLITE_OK, "Failed to close SQLite database");
		mp_pDatabase = nullptr;
	}

	static bool fsg_SqliteIsOnlyWhitespaceAndComments(ch8 const *_pSql)
	{
		ch8 const *pChar = _pSql;
		while (*pChar)
		{
			if (*pChar == ' ' || *pChar == '\t' || *pChar == '\n' || *pChar == '\r' || *pChar == '\f' || *pChar == '\v' || *pChar == ';')
				++pChar;
			else if (pChar[0] == '-' && pChar[1] == '-')
			{
				while (*pChar && *pChar != '\n')
					++pChar;
			}
			else if (pChar[0] == '/' && pChar[1] == '*')
			{
				pChar += 2;
				while (*pChar && !(pChar[0] == '*' && pChar[1] == '/'))
					++pChar;
				if (*pChar)
					pChar += 2;
			}
			else
				return false;
		}

		return true;
	}

	// Preparing a PRAGMA can change the connection, so scan trailing SQL without preparing it.
	// Use sqlite3_complete at semicolons outside quoted text and comments to distinguish trigger bodies from statement ends.
	static bool fsg_SqliteHasTrailingStatement(NStr::CStr const &_Sql)
	{
		ch8 const *pSql = _Sql.f_GetStr();
		aint Length = _Sql.f_GetLen();
		aint iChar = 0;
		auto fSkipQuoted = [&](ch8 _Close)
			{
				for (++iChar; iChar < Length; ++iChar)
				{
					if (pSql[iChar] == _Close)
					{
						if (_Close != ']' && iChar + 1 < Length && pSql[iChar + 1] == _Close)
							++iChar;
						else
							break;
					}
				}
				++iChar;
			}
		;

		// sqlite3_complete accepts empty statements that sqlite3_prepare_v2 skips. A byte order mark counts as the start of a statement in this
		// scan.
		bool bStatementStarted = false;
		while (iChar < Length)
		{
			ch8 Char = pSql[iChar];
			if (Char == '\'' || Char == '"' || Char == '`')
			{
				bStatementStarted = true;
				fSkipQuoted(Char);
			}
			else if (Char == '[')
			{
				bStatementStarted = true;
				fSkipQuoted(']');
			}
			else if (Char == '-' && iChar + 1 < Length && pSql[iChar + 1] == '-')
			{
				while (iChar < Length && pSql[iChar] != '\n')
					++iChar;
			}
			else if (Char == '/' && iChar + 1 < Length && pSql[iChar + 1] == '*')
			{
				iChar += 2;
				while (iChar < Length && !(pSql[iChar] == '*' && iChar + 1 < Length && pSql[iChar + 1] == '/'))
					++iChar;
				iChar += 2;
			}
			else if (Char == ';')
			{
				if (bStatementStarted)
				{
					NStr::CStr Prefix = _Sql.f_Left(umint(iChar + 1));
					if (sqlite3_complete(Prefix.f_GetStr()))
						return !fsg_SqliteIsOnlyWhitespaceAndComments(pSql + iChar + 1);
				}

				++iChar;
			}
			else
			{
				if (Char != ' ' && Char != '\t' && Char != '\n' && Char != '\r' && Char != '\f' && Char != '\v')
					bStatementStarted = true;

				++iChar;
			}
		}

		return false;
	}

	// SQLite stops compiling at a NUL and would silently discard the rest of the SQL.
	static bool fsg_SqliteHasEmbeddedNul(NStr::CStr const &_Sql)
	{
		ch8 const *pSql = _Sql.f_GetStr();
		for (aint iChar = 0; iChar < _Sql.f_GetLen(); ++iChar)
		{
			if (pSql[iChar] == 0)
				return true;
		}

		return false;
	}

	NConcurrency::TCWrapped<CSqliteStatement> CSQLiteDatabaseHandle::fp_Prepare(NStr::CStr const &_Sql)
	{
		if (fsg_SqliteHasEmbeddedNul(_Sql))
			co_return DMibErrorDatabaseInstance("SQLite SQL must not contain NUL characters");

		if (fsg_SqliteHasTrailingStatement(_Sql))
			co_return DMibErrorDatabaseInstance("The SQLite backend accepts one SQL statement at a time");

		sqlite3_stmt *pStatement = nullptr;
		char const *pTail = nullptr;
		auto Result = sqlite3_prepare_v2(mp_pDatabase, _Sql.f_GetStr(), -1, &pStatement, &pTail);

		if (Result != SQLITE_OK)
			co_return fg_SqliteError(mp_pDatabase, "Failed to prepare SQLite statement");

		if (pTail && !fsg_SqliteIsOnlyWhitespaceAndComments(pTail))
		{
			if (pStatement)
				sqlite3_finalize(pStatement);

			co_return DMibErrorDatabaseInstance("The SQLite backend accepts one SQL statement at a time");
		}

		// sqlite3_prepare_v2 can return SQLITE_OK with no statement.
		if (!pStatement)
			co_return DMibErrorDatabaseInstance("SQLite SQL contains no statement to execute");

		co_return CSqliteStatement(pStatement);
	}

	NConcurrency::TCWrapped<sqlite3_stmt *> CSQLiteDatabaseHandle::fp_LookupOrPrepare(CSqliteCacheKey _Key, NStr::CStr const &_Sql)
	{
		if (auto *pExisting = mp_StatementCache.f_FindEqual(_Key))
			co_return *pExisting;

		sqlite3_stmt *pStatement = nullptr;
		auto Result = sqlite3_prepare_v2(mp_pDatabase, _Sql.f_GetStr(), -1, &pStatement, nullptr);

		if (Result != SQLITE_OK)
			co_return fg_SqliteError(mp_pDatabase, "Failed to prepare SQLite statement");

		mp_StatementCache[_Key] = pStatement;
		co_return pStatement;
	}
}
