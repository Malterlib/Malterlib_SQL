// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_SQLiteDatabase_Internal.h"

#include "../Malterlib_SQL_SQLite_Init.h"

namespace NMib::NSQL::NPrivate
{
	// Restore readers too. SQLite classifies BEGIN as read-only, so a raw query can leave a transaction open on a reader.
	NConcurrency::TCWrapped<void> CSQLiteDatabaseHandle::f_RestoreAfterRawSql(bool _bReadConnection)
	{
		// Continue restoring settings after an error and return the first failure.
		NException::CExceptionPointer pFirstException;
		auto fExecute = [&](NStr::CStr const &_Sql)
			{
				auto Result = f_Execute(_Sql);
				if (!Result && !pFirstException)
					pFirstException = fg_Move(Result).f_GetException();
			}
		;

		if (!f_IsAutocommit())
			fExecute(NStr::CStr("ROLLBACK"));

		// Dropping temporary objects requires writes. Enforced foreign keys can also prevent dropping a temporary parent table.
		fExecute(NStr::CStr("PRAGMA query_only=OFF"));
		fExecute(NStr::CStr("PRAGMA foreign_keys=OFF"));

		// A temporary table can shadow one in main, and a temporary trigger can act on main's tables. SQLite's own objects, such as sqlite_sequence, cannot be dropped.
		auto TemporaryObjects = f_SelectRaw
			(
				NStr::CStr
				(
					"SELECT type, name FROM temp.sqlite_master WHERE type IN ('trigger', 'view', 'table') AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' "
					"ORDER BY CASE type WHEN 'trigger' THEN 0 WHEN 'view' THEN 1 ELSE 2 END"
				)
				, {}
			)
		;
		if (!TemporaryObjects)
		{
			if (!pFirstException)
				pFirstException = fg_Move(TemporaryObjects).f_GetException();
		}
		else
		{
			for (auto const &Object : TemporaryObjects->m_Rows)
			{
				NStr::CStr const &Type = Object.m_Values[0].f_GetAsType<NStr::CStr>();
				NStr::CStr DropSql;
				{
					NStr::CStr::CAppender Appender(DropSql);
					Appender += Type == "trigger" ? "DROP TRIGGER IF EXISTS temp." : Type == "view" ? "DROP VIEW IF EXISTS temp." : "DROP TABLE IF EXISTS temp.";
					fg_SqliteAppendQuotedIdentifier(Appender, Object.m_Values[1].f_GetAsType<NStr::CStr>());
				}
				fExecute(DropSql);
			}
		}

		auto Databases = f_SelectRaw(NStr::CStr("SELECT name FROM pragma_database_list WHERE name NOT IN ('main', 'temp')"), {});
		if (!Databases)
		{
			if (!pFirstException)
				pFirstException = fg_Move(Databases).f_GetException();
		}
		else
		{
			for (auto const &Database : Databases->m_Rows)
			{
				NStr::CStr DetachSql;
				{
					NStr::CStr::CAppender Appender(DetachSql);
					Appender += "DETACH DATABASE ";
					fg_SqliteAppendQuotedIdentifier(Appender, Database.m_Values[0].f_GetAsType<NStr::CStr>());
				}
				fExecute(DetachSql);
			}
		}

		fExecute(NStr::CStr("PRAGMA foreign_keys=ON"));
		fExecute(NStr::CStr("PRAGMA count_changes=OFF"));
		fExecute(NStr::CStr("PRAGMA recursive_triggers=OFF"));
		fExecute(NStr::CStr("PRAGMA reverse_unordered_selects=OFF"));
		fExecute(NStr::CStr("PRAGMA defer_foreign_keys=OFF"));
		fExecute(NStr::CStr("PRAGMA ignore_check_constraints=OFF"));
		fExecute(NStr::CStr("PRAGMA legacy_alter_table=OFF"));
		// Writable schema allows direct edits to sqlite_master and bypasses schema checks. RESET reloads a schema edited this way.
		fExecute(NStr::CStr("PRAGMA writable_schema=RESET"));
		// Without trusted_schema, views and triggers fail if they use functions that are not marked innocuous.
		fExecute(NStr::CStr(m_bTrustedSchema ? "PRAGMA trusted_schema=ON" : "PRAGMA trusted_schema=OFF"));
		fExecute(NStr::CStr("PRAGMA full_column_names=OFF"));
		fExecute(NStr::CStr("PRAGMA short_column_names=ON"));

		for (auto const &Sql : m_RestorePragmaSql)
			fExecute(Sql);

		// Exclusive locking mode retains a lock across commits. Restoring normal mode releases the old lock only on the next access.
		fExecute(NStr::CStr("PRAGMA locking_mode=NORMAL"));
		fExecute(NStr::CStr("SELECT 1 FROM sqlite_master LIMIT 1"));

		// SQLite does not guarantee rollback with journaling disabled.
		{
			auto JournalMode = f_SelectRaw(NStr::CStr("PRAGMA journal_mode"), {});
			if (!JournalMode)
			{
				if (!pFirstException)
					pFirstException = fg_Move(JournalMode).f_GetException();
			}
			else if (JournalMode->m_Rows.f_GetLen() != 1 || JournalMode->m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>().f_LowerCase() != m_JournalMode)
			{
				auto Restored = f_SelectRaw(NStr::CStr::CFormat("PRAGMA journal_mode={}") << m_JournalMode, {});
				if (!Restored)
				{
					if (!pFirstException)
						pFirstException = fg_Move(Restored).f_GetException();
				}
				else if (Restored->m_Rows.f_GetLen() != 1 || Restored->m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>().f_LowerCase() != m_JournalMode)
				{
					if (!pFirstException)
						pFirstException = DMibErrorDatabaseInstance("Failed to restore the SQLite journal mode after raw SQL");
				}
			}
		}

		// A lowered page limit can make a later write that grows the database fail with SQLITE_FULL.
		fExecute(NStr::CStr::CFormat("PRAGMA max_page_count={}") << m_MaxPageCount);

		sqlite3_busy_timeout(mp_pDatabase, gc_SqliteBusyTimeoutMilliseconds);
		fExecute(NStr::CStr(m_bSynchronousNormal ? "PRAGMA synchronous=NORMAL" : "PRAGMA synchronous=FULL"));
		if (_bReadConnection)
			fExecute(NStr::CStr("PRAGMA query_only=ON"));

		if (pFirstException)
			co_return fg_Move(pFirstException);

		co_return {};
	}

	CSqlValue fg_SqliteRawColumnValue(sqlite3_stmt &_Statement, int _iColumn)
	{
		int ColumnType = sqlite3_column_type(&_Statement, _iColumn);
		switch (ColumnType)
		{
		case SQLITE_NULL: return {};
		case SQLITE_INTEGER: return int64(sqlite3_column_int64(&_Statement, _iColumn));
		case SQLITE_FLOAT: return fp64(sqlite3_column_double(&_Statement, _iColumn));
		case SQLITE_TEXT:
			{
				auto const *pText = sqlite3_column_text(&_Statement, _iColumn);
				if (!pText)
					return NStr::CStr();

				return NStr::CStr(reinterpret_cast<ch8 const *>(pText), umint(sqlite3_column_bytes(&_Statement, _iColumn)));
			}
		case SQLITE_BLOB:
			{
				auto const *pData = static_cast<uint8 const *>(sqlite3_column_blob(&_Statement, _iColumn));
				auto nBytes = sqlite3_column_bytes(&_Statement, _iColumn);
				return NContainer::CIOByteVector(pData, umint(nBytes));
			}
		}

		return {};
	}

	ESqlValueType fg_SqliteRawColumnValueType(int _SqliteType)
	{
		switch (_SqliteType)
		{
		case SQLITE_NULL: return ESqlValueType::mc_Null;
		case SQLITE_INTEGER: return ESqlValueType::mc_Integer64;
		case SQLITE_FLOAT: return ESqlValueType::mc_Float64;
		case SQLITE_TEXT: return ESqlValueType::mc_Text;
		case SQLITE_BLOB: return ESqlValueType::mc_Blob;
		}

		return ESqlValueType::mc_Null;
	}

	ESqlValueType fg_SqliteRawDeclaredColumnValueType(ch8 const *_pDeclaredType)
	{
		if (!_pDeclaredType)
			return ESqlValueType::mc_Null;

		NStr::CStr DeclaredType(_pDeclaredType);
		if (DeclaredType.f_FindNoCase("INT") >= 0)
			return ESqlValueType::mc_Integer64;
		if (DeclaredType.f_FindNoCase("CHAR") >= 0 || DeclaredType.f_FindNoCase("CLOB") >= 0 || DeclaredType.f_FindNoCase("TEXT") >= 0)
			return ESqlValueType::mc_Text;
		if (DeclaredType.f_FindNoCase("BLOB") >= 0)
			return ESqlValueType::mc_Blob;
		if (DeclaredType.f_FindNoCase("REAL") >= 0 || DeclaredType.f_FindNoCase("FLOA") >= 0 || DeclaredType.f_FindNoCase("DOUB") >= 0)
			return ESqlValueType::mc_Float64;

		return ESqlValueType::mc_Null;
	}

	NContainer::TCVector<CSqlRawColumnDescription> fg_SqliteRawColumns(sqlite3_stmt &_Statement)
	{
		NContainer::TCVector<CSqlRawColumnDescription> Columns;
		int nColumns = sqlite3_column_count(&_Statement);
		Columns.f_Reserve(umint(nColumns));
		for (int iColumn = 0; iColumn < nColumns; ++iColumn)
		{
			CSqlRawColumnDescription Column;
			auto const *pName = sqlite3_column_name(&_Statement, iColumn);
			Column.m_Name = pName ? NStr::CStr(pName) : NStr::CStr();
			Column.m_BackendTypeID = 0;
			Column.m_ValueType = fg_SqliteRawDeclaredColumnValueType(sqlite3_column_decltype(&_Statement, iColumn));
			Columns.f_InsertLast(fg_Move(Column));
		}

		return Columns;
	}

	void fg_SqliteUpdateRawColumnTypes(NContainer::TCVector<CSqlRawColumnDescription> &_Columns, CSqlRawRow const &_Row)
	{
		umint nColumns = fg_Min(_Columns.f_GetLen(), _Row.m_Values.f_GetLen());
		for (umint iColumn = 0; iColumn < nColumns; ++iColumn)
		{
			if (_Columns[iColumn].m_ValueType == ESqlValueType::mc_Null && _Row.m_Values[iColumn].f_GetTypeID() != ESqlValueType::mc_Null)
				_Columns[iColumn].m_ValueType = _Row.m_Values[iColumn].f_GetTypeID();
		}
	}

	bool fg_SqliteRawColumnsHaveUnknownType(NContainer::TCVector<CSqlRawColumnDescription> const &_Columns)
	{
		for (auto const &Column : _Columns)
		{
			if (Column.m_ValueType == ESqlValueType::mc_Null)
				return true;
		}

		return false;
	}

	NConcurrency::TCWrapped<CSqlRawResult> CSQLiteDatabaseHandle::f_SelectRaw(NStr::CStr const &_Sql, NContainer::TCVector<CSqlValue> const &_Values)
	{
		auto Statement = co_await f_Prepare(_Sql, _Values);

		co_return co_await f_SelectRaw(fg_Move(Statement));
	}

	// If another connection changed the schema, the first step can reprepare the statement and change its columns, for example for SELECT *.
	NConcurrency::TCWrapped<CSqlRawResult> CSQLiteDatabaseHandle::f_SelectRaw(CSqliteStatement _Statement)
	{
		CSqlRawResult Result;
		int StepResult = sqlite3_step(_Statement.m_pStatement);
		Result.m_Columns = fg_SqliteRawColumns(*_Statement.m_pStatement);
		int nColumns = int(Result.m_Columns.f_GetLen());

		for (;; StepResult = sqlite3_step(_Statement.m_pStatement))
		{
			if (StepResult == SQLITE_DONE)
				break;

			if (StepResult != SQLITE_ROW)
				co_return fg_SqliteError(mp_pDatabase, "Failed to execute SQLite raw select");

			CSqlRawRow Row;
			Row.m_Values.f_Reserve(umint(nColumns));
			for (int iColumn = 0; iColumn < nColumns; ++iColumn)
				Row.m_Values.f_InsertLast(fg_SqliteRawColumnValue(*_Statement.m_pStatement, iColumn));

			fg_SqliteUpdateRawColumnTypes(Result.m_Columns, Row);

			Result.m_Rows.f_InsertLast(fg_Move(Row));
		}

		co_return Result;
	}

	// The first step can reprepare the statement and change its columns, so read the columns afterward.
	auto fg_SqliteRawStreamStart(CSQLiteDatabaseHandle &_Database, sqlite3_stmt &_Statement) -> NConcurrency::TCWrapped<CSqliteRawStreamStart>
	{
		CSqliteRawStreamStart Start;

		auto FirstRow = co_await _Database.f_SelectRawNext(_Statement);
		Start.m_Columns = fg_SqliteRawColumns(_Statement);
		if (!FirstRow)
		{
			Start.m_bExhausted = true;

			co_return fg_Move(Start);
		}

		fg_SqliteUpdateRawColumnTypes(Start.m_Columns, *FirstRow);
		Start.m_FirstRows.f_InsertLast(fg_Move(*FirstRow));

		while (fg_SqliteRawColumnsHaveUnknownType(Start.m_Columns) && Start.m_FirstRows.f_GetLen() < gc_nSqliteRawTypeInferenceRowLimit)
		{
			auto NextRow = co_await _Database.f_SelectRawNext(_Statement);
			if (!NextRow)
			{
				Start.m_bExhausted = true;
				break;
			}

			fg_SqliteUpdateRawColumnTypes(Start.m_Columns, *NextRow);
			Start.m_FirstRows.f_InsertLast(fg_Move(*NextRow));
		}

		co_return fg_Move(Start);
	}

	NConcurrency::TCWrapped<CSqliteStatement> CSQLiteDatabaseHandle::f_PrepareRaw(NStr::CStr const &_Sql, NContainer::TCVector<CSqlValue> const &_Values)
	{
		return f_Prepare(_Sql, _Values);
	}

	// sqlite3_stmt_readonly checks direct writes. A pragma such as optimize can still run ANALYZE and fail on a query_only reader. Use the
	// database client's f_ExecuteRaw for such commands.
	// ATTACH also counts as read-only and can create a missing file. In a read transaction, attach only existing databases.
	bool CSQLiteDatabaseHandle::f_RawStatementIsReadOnly(CSqliteStatement const &_Statement) const
	{
		return sqlite3_stmt_readonly(_Statement.m_pStatement) != 0;
	}

	NConcurrency::TCWrapped<NStorage::TCOptional<CSqlRawRow>> CSQLiteDatabaseHandle::f_SelectRawNext(sqlite3_stmt &_Statement)
	{
		int StepResult = sqlite3_step(&_Statement);
		if (StepResult == SQLITE_DONE)
			co_return NStorage::TCOptional<CSqlRawRow>();

		if (StepResult != SQLITE_ROW)
			co_return fg_SqliteError(mp_pDatabase, "Failed to execute SQLite raw select");

		int nColumns = sqlite3_column_count(&_Statement);
		CSqlRawRow Row;
		Row.m_Values.f_Reserve(umint(nColumns));
		for (int iColumn = 0; iColumn < nColumns; ++iColumn)
			Row.m_Values.f_InsertLast(fg_SqliteRawColumnValue(_Statement, iColumn));

		co_return NStorage::TCOptional<CSqlRawRow>(fg_Move(Row));
	}

	NConcurrency::TCWrapped<int64> CSQLiteDatabaseHandle::f_SelectInteger(NStr::CStr const &_Sql, NContainer::TCVector<CSqlValue> const &_Values)
	{
		auto Statement = co_await f_Prepare(_Sql, _Values);
		auto Result = sqlite3_step(Statement.m_pStatement);
		if (Result != SQLITE_ROW)
			co_return fg_SqliteError(mp_pDatabase, "Failed to execute SQLite scalar select");

		int64 Value = sqlite3_column_int64(Statement.m_pStatement, 0);

		Result = sqlite3_step(Statement.m_pStatement);
		if (Result != SQLITE_DONE)
			co_return fg_SqliteError(mp_pDatabase, "SQLite scalar select returned unexpected extra rows");

		co_return Value;
	}
}
