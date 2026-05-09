// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_SQLiteDatabase_Internal.h"

namespace NMib::NSQL::NPrivate
{
	NStr::CStr fg_SqliteColumnType(ESqlColumnType _Type, NException::CExceptionPointer &o_pError)
	{
		switch (_Type)
		{
		case ESqlColumnType::mc_Integer8:
		case ESqlColumnType::mc_Integer16:
		case ESqlColumnType::mc_Integer32:
		case ESqlColumnType::mc_Integer64:
		case ESqlColumnType::mc_UnsignedInteger8:
		case ESqlColumnType::mc_UnsignedInteger16:
		case ESqlColumnType::mc_UnsignedInteger32:
		case ESqlColumnType::mc_UnsignedInteger64:
		case ESqlColumnType::mc_Boolean:
			return NStr::gc_Str<"INTEGER">;
		case ESqlColumnType::mc_Float32:
		case ESqlColumnType::mc_Float64:
			return NStr::gc_Str<"REAL">;
		case ESqlColumnType::mc_Text:
		case ESqlColumnType::mc_Time:
			return NStr::gc_Str<"TEXT">;
		case ESqlColumnType::mc_Blob: return NStr::gc_Str<"BLOB">;
		case ESqlColumnType::mc_Invalid:
		case ESqlColumnType::mc_UUID:
		case ESqlColumnType::mc_Date:
		case ESqlColumnType::mc_TimeOfDay:
		case ESqlColumnType::mc_Timestamp:
		case ESqlColumnType::mc_TimestampTz:
		case ESqlColumnType::mc_Interval:
		case ESqlColumnType::mc_Json:
		case ESqlColumnType::mc_Jsonb:
		case ESqlColumnType::mc_Array_Integer16:
		case ESqlColumnType::mc_Array_Integer32:
		case ESqlColumnType::mc_Array_Integer64:
		case ESqlColumnType::mc_Array_Float32:
		case ESqlColumnType::mc_Array_Float64:
		case ESqlColumnType::mc_Array_Text:
		case ESqlColumnType::mc_Array_Boolean:
		case ESqlColumnType::mc_Array_Bytes:
		case ESqlColumnType::mc_Array_Date:
		case ESqlColumnType::mc_Array_TimeOfDay:
		case ESqlColumnType::mc_Array_Timestamp:
		case ESqlColumnType::mc_Array_TimestampTz:
		case ESqlColumnType::mc_Array_UUID:
		case ESqlColumnType::mc_Array_Json:
		case ESqlColumnType::mc_Array_Jsonb:
		case ESqlColumnType::mc_Array_Interval:
			if (!o_pError)
				o_pError = fg_SqliteUnsupportedColumnTypeError(_Type);
			return NStr::gc_Str<"TEXT">;
		}

		return NStr::gc_Str<"TEXT">;
	}

	NConcurrency::TCWrapped<void> fg_SqliteAppendColumnDefinition(NStr::CStr::CAppender &_Appender, CSqlColumnDescription const &_Column)
	{
		CNonPortableColumnOptions const *pNonPortableOptions = _Column.f_NonPortableOptions(NStr::gc_Str<"sqlite">.m_Str);

		fg_SqliteAppendQuotedIdentifier(_Appender, _Column.f_Name());
		_Appender += " ";

		NException::CExceptionPointer pException;
		NStr::CStr ColumnType = fg_SqliteColumnType(_Column.m_Type, pException);
		if (pException)
			return fg_Move(pException);

		_Appender += ColumnType;

		if (pNonPortableOptions && !pNonPortableOptions->m_pCollationSql->f_IsEmpty())
		{
			_Appender += " COLLATE ";
			_Appender += *pNonPortableOptions->m_pCollationSql;
		}

		if (pNonPortableOptions && !pNonPortableOptions->m_pGeneratedSql->f_IsEmpty())
		{
			_Appender += " GENERATED ALWAYS AS (";
			_Appender += *pNonPortableOptions->m_pGeneratedSql;
			_Appender += ") STORED";
		}

		if (fg_IsSet(_Column.m_Flags, ESqlColumnFlag::mc_PrimaryKey))
			_Appender += " PRIMARY KEY";

		if (fg_IsSet(_Column.m_Flags, ESqlColumnFlag::mc_AutoIncrement))
		{
			_Appender += " AUTOINCREMENT";

			// SQLite generates positive 64-bit AUTOINCREMENT keys. A narrower mapped field needs an upper bound so an oversized generated key fails before commit.
			ch8 const *pMaxKey = nullptr;
			if (_Column.m_Type == ESqlColumnType::mc_Integer16)
				pMaxKey = "32767";
			else if (_Column.m_Type == ESqlColumnType::mc_Integer32)
				pMaxKey = "2147483647";

			if (pMaxKey)
			{
				_Appender += " CHECK (";
				fg_SqliteAppendQuotedIdentifier(_Appender, _Column.f_Name());
				_Appender += " <= ";
				_Appender += pMaxKey;
				_Appender += ")";
			}
		}

		// SQLite assigns a rowid when NULL is inserted into its INTEGER PRIMARY KEY alias. Other primary keys in ordinary rowid tables need an explicit NOT NULL.
		bool bRowidAlias = fg_IsSet(_Column.m_Flags, ESqlColumnFlag::mc_PrimaryKey) && ColumnType == "INTEGER";
		if (!_Column.f_IsNullable() && !bRowidAlias)
			_Appender += " NOT NULL";

		if (fg_IsSet(_Column.m_Flags, ESqlColumnFlag::mc_Unique) && !fg_IsSet(_Column.m_Flags, ESqlColumnFlag::mc_PrimaryKey))
			_Appender += " UNIQUE";

		NStr::CStr const &DefaultSql = (pNonPortableOptions && !pNonPortableOptions->m_pDefaultSql->f_IsEmpty()) ? *pNonPortableOptions->m_pDefaultSql : _Column.f_DefaultSql();
		if (!DefaultSql.f_IsEmpty())
		{
			_Appender += " DEFAULT ";
			_Appender += DefaultSql;
		}

		if (pNonPortableOptions && !pNonPortableOptions->m_pCustomSql->f_IsEmpty())
		{
			_Appender += " ";
			_Appender += *pNonPortableOptions->m_pCustomSql;
		}

		return {};
	}

	void fg_SqliteAppendForeignKeyAction(NStr::CStr::CAppender &_Appender, ESqlForeignKeyAction _Action)
	{
		switch (_Action)
		{
		case ESqlForeignKeyAction::mc_Default: break;
		case ESqlForeignKeyAction::mc_Restrict: _Appender += " RESTRICT"; break;
		case ESqlForeignKeyAction::mc_Cascade: _Appender += " CASCADE"; break;
		case ESqlForeignKeyAction::mc_SetNull: _Appender += " SET NULL"; break;
		case ESqlForeignKeyAction::mc_SetDefault: _Appender += " SET DEFAULT"; break;
		case ESqlForeignKeyAction::mc_NoAction: _Appender += " NO ACTION"; break;
		}
	}

	void fg_SqliteAppendColumnList(NStr::CStr::CAppender &_Appender, NContainer::TCVector<NStr::CStr const *> const &_Columns)
	{
		_Appender += "(";
		for (umint iColumn = 0; iColumn < _Columns.f_GetLen(); ++iColumn)
		{
			if (iColumn != 0)
				_Appender += ", ";

			fg_SqliteAppendQuotedIdentifier(_Appender, *_Columns[iColumn]);
		}
		_Appender += ")";
	}

	NStr::CStr fg_SqliteConstraintDefinitionSql(CSqlConstraintDescription const &_Constraint)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			fg_SqliteAppendConstraintDefinition(Appender, _Constraint);
		}

		return Sql;
	}

	NConcurrency::TCWrapped<NStr::CStr> fg_SqliteColumnDefinitionSql(CSqlColumnDescription const &_Column)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			co_await fg_SqliteAppendColumnDefinition(Appender, _Column);
		}

		co_return fg_Move(Sql);
	}

	void fg_SqliteAppendConstraintDefinition(NStr::CStr::CAppender &_Appender, CSqlConstraintDescription const &_Constraint)
	{
		_Appender += "CONSTRAINT ";
		fg_SqliteAppendQuotedIdentifier(_Appender, _Constraint.f_Name());
		_Appender += " ";

		switch (_Constraint.m_Type)
		{
		case ESqlConstraintType::mc_PrimaryKey:
			_Appender += "PRIMARY KEY ";
			fg_SqliteAppendColumnList(_Appender, _Constraint.m_Columns);
			break;
		case ESqlConstraintType::mc_Unique:
			_Appender += "UNIQUE ";
			fg_SqliteAppendColumnList(_Appender, _Constraint.m_Columns);
			break;
		case ESqlConstraintType::mc_Check:
			_Appender += "CHECK (";
			_Appender += _Constraint.f_CheckSql();
			_Appender += ")";
			break;
		case ESqlConstraintType::mc_ForeignKey:
			_Appender += "FOREIGN KEY ";
			fg_SqliteAppendColumnList(_Appender, _Constraint.m_Columns);
			_Appender += " REFERENCES ";
			fg_SqliteAppendQuotedIdentifier(_Appender, _Constraint.f_ReferencedTable());
			_Appender += " ";
			fg_SqliteAppendColumnList(_Appender, _Constraint.m_ReferencedColumns);
			if (_Constraint.m_OnDelete != ESqlForeignKeyAction::mc_Default)
			{
				_Appender += " ON DELETE";
				fg_SqliteAppendForeignKeyAction(_Appender, _Constraint.m_OnDelete);
			}
			if (_Constraint.m_OnUpdate != ESqlForeignKeyAction::mc_Default)
			{
				_Appender += " ON UPDATE";
				fg_SqliteAppendForeignKeyAction(_Appender, _Constraint.m_OnUpdate);
			}
			break;
		}
	}

	NConcurrency::TCWrapped<NStr::CStr> fg_SqliteCreateTable(CSqlTableDescription const &_Table, bool _bIfNotExists)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "CREATE TABLE ";
			if (_bIfNotExists)
				Appender += "IF NOT EXISTS ";

			fg_SqliteAppendQuotedIdentifier(Appender, _Table.f_Name());
			Appender += " (";

			bool bNeedSeparator = false;
			for (umint iColumn = 0; iColumn < _Table.m_Columns.f_GetLen(); ++iColumn)
			{
				if (bNeedSeparator)
					Appender += ", ";

				co_await fg_SqliteAppendColumnDefinition(Appender, _Table.m_Columns[iColumn]);
				bNeedSeparator = true;
			}

			for (auto const &Constraint : _Table.m_Constraints)
			{
				if (bNeedSeparator)
					Appender += ", ";

				fg_SqliteAppendConstraintDefinition(Appender, Constraint);
				bNeedSeparator = true;
			}

			Appender += ")";
		}

		co_return fg_Move(Sql);
	}

	NStr::CStr fg_SqliteCreateIndex(CSqlTableDescription const &_Table, CSqlIndexDescription const &_Index, bool _bIfNotExists)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "CREATE ";
			if (_Index.f_IsUnique())
				Appender += "UNIQUE ";

			Appender += "INDEX ";

			if (_bIfNotExists)
				Appender += "IF NOT EXISTS ";

			fg_SqliteAppendQuotedIdentifier(Appender, _Index.f_Name());
			Appender += " ON ";
			fg_SqliteAppendQuotedIdentifier(Appender, _Table.f_Name());
			Appender += " (";

			for (umint iColumn = 0; iColumn < _Index.m_Columns.f_GetLen(); ++iColumn)
			{
				if (iColumn != 0)
					Appender += ", ";

				fg_SqliteAppendQuotedIdentifier(Appender, *_Index.m_Columns[iColumn]);
			}

			Appender += ")";
		}

		return Sql;
	}

	NConcurrency::TCWrapped<NStr::CStr> fg_SqliteAlterTableAddColumn(CSqlTableDescription const &_Table, CSqlColumnDescription const &_Column)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "ALTER TABLE ";
			fg_SqliteAppendQuotedIdentifier(Appender, _Table.f_Name());
			Appender += " ADD COLUMN ";
			co_await fg_SqliteAppendColumnDefinition(Appender, _Column);
		}

		co_return fg_Move(Sql);
	}

	// SQLite treats the target spelling as the existing table when only ASCII case changes. Use an intermediate name.
	NContainer::TCVector<NStr::CStr> fg_SqliteRenameTable(CSqlSchemaMigrationOperationDescription const &_Operation)
	{
		auto fRename = [](NStr::CStr const &_From, NStr::CStr const &_To)
			{
				NStr::CStr Sql;
				{
					NStr::CStr::CAppender Appender(Sql);
					Appender += "ALTER TABLE ";
					fg_SqliteAppendQuotedIdentifier(Appender, _From);
					Appender += " RENAME TO ";
					fg_SqliteAppendQuotedIdentifier(Appender, _To);
				}

				return Sql;
			}
		;

		NContainer::TCVector<NStr::CStr> Statements;
		if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*_Operation.m_pOldName, *_Operation.m_pNewName))
		{
			NStr::CStr IntermediateName = "__mib_rename_" + *_Operation.m_pNewName;
			Statements.f_InsertLast(fRename(*_Operation.m_pOldName, IntermediateName));
			Statements.f_InsertLast(fRename(IntermediateName, *_Operation.m_pNewName));
		}
		else
			Statements.f_InsertLast(fRename(*_Operation.m_pOldName, *_Operation.m_pNewName));

		return Statements;
	}

	NStr::CStr fg_SqliteRenameColumn(CSqlSchemaMigrationOperationDescription const &_Operation)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "ALTER TABLE ";
			fg_SqliteAppendQuotedIdentifier(Appender, *_Operation.m_pTableName);
			Appender += " RENAME COLUMN ";
			fg_SqliteAppendQuotedIdentifier(Appender, *_Operation.m_pOldName);
			Appender += " TO ";
			fg_SqliteAppendQuotedIdentifier(Appender, *_Operation.m_pNewName);
		}

		return Sql;
	}

	NConcurrency::TCWrapped<NContainer::TCVector<NStr::CStr>> fg_SqliteCreateSchemaStatements(CSqlSchemaVersionDescription const &_Schema)
	{
		NContainer::TCVector<NStr::CStr> Statements;
		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			Statements.f_InsertLast(co_await fg_SqliteCreateTable(Table, false));

			for (auto const &Index : Table.m_Indexes)
				Statements.f_InsertLast(fg_SqliteCreateIndex(Table, Index));
		}

		co_return fg_Move(Statements);
	}

	NStr::CStr fg_SqliteCreateSchemaVersionTableSql()
	{
		return
			"CREATE TABLE IF NOT EXISTS \"schema_migrations\" (\"id\" TEXT PRIMARY KEY, \"name\" TEXT NOT NULL, \"checksum\" TEXT NOT NULL, "
			"\"applied_at\" TEXT NOT NULL, \"applied_by_version\" TEXT NOT NULL)"
		;
	}

	NStr::CStr fg_SqliteHasSchemaVersionSql()
	{
		return NStr::gc_Str<"SELECT \"id\" FROM \"schema_migrations\" WHERE \"id\" = ?">;
	}

	NStr::CStr fg_SqliteReadSchemaVersionsSql()
	{
		return NStr::gc_Str<"SELECT \"id\", \"checksum\" FROM \"schema_migrations\" ORDER BY \"applied_at\", \"id\"">;
	}

	NStr::CStr fg_SqliteInsertSchemaVersionSql()
	{
		return NStr::gc_Str<"INSERT INTO \"schema_migrations\" (\"id\", \"name\", \"checksum\", \"applied_at\", \"applied_by_version\") VALUES (?, ?, ?, CURRENT_TIMESTAMP, ?)">;
	}

	NStr::CStr fg_SqliteDropTableSql(NStr::CStr const &_TableName)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "DROP TABLE ";
			fg_SqliteAppendQuotedIdentifier(Appender, _TableName);
		}

		return Sql;
	}

	NStr::CStr fg_SqliteUpdateColumnSql(CSqlSchemaMigrationOperationDescription const &_Operation)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "UPDATE ";
			fg_SqliteAppendQuotedIdentifier(Appender, *_Operation.m_pTableName);
			Appender += " SET ";
			fg_SqliteAppendQuotedIdentifier(Appender, *_Operation.m_pNewName);
			Appender += " = ";
			Appender += *_Operation.m_pSql;
		}

		return Sql;
	}

	NStr::CStr fg_SqliteHasTableSql()
	{
		// SQLite folds only ASCII letters when matching a table name in CREATE TABLE IF NOT EXISTS.
		return NStr::gc_Str<"SELECT \"name\" FROM \"sqlite_master\" WHERE \"type\" = 'table' AND \"name\" = ? COLLATE NOCASE">;
	}
}
