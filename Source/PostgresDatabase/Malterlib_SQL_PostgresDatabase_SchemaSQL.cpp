// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresDatabase_Internal.h"

namespace NMib::NSQL::NPrivate
{
	void fg_PostgresAppendQuotedIdentifier(NStr::CStr::CAppender &_Appender, NStr::CStr const &_Identifier)
	{
		_Appender += "\"";
		for (aint iChar = 0; iChar < _Identifier.f_GetLen(); ++iChar)
		{
			auto Character = _Identifier.f_GetAt(iChar);
			_Appender += Character;
			if (Character == '"')
				_Appender += "\"";
		}
		_Appender += "\"";
	}

	NStr::CStr fg_PostgresColumnType(CSqlColumnDescription const &_Column)
	{
		// The serial type must match the declared integer width used to bind keys in binary.
		if (fg_IsSet(_Column.m_Flags, ESqlColumnFlag::mc_AutoIncrement))
		{
			switch (_Column.m_Type)
			{
			case ESqlColumnType::mc_Integer16: return NStr::gc_Str<"SMALLSERIAL">;
			case ESqlColumnType::mc_Integer32: return NStr::gc_Str<"SERIAL">;
			default: return NStr::gc_Str<"BIGSERIAL">;
			}
		}

		switch (_Column.m_Type)
		{
		case ESqlColumnType::mc_Integer8: return NStr::gc_Str<"SMALLINT">;
		case ESqlColumnType::mc_Integer16: return NStr::gc_Str<"SMALLINT">;
		case ESqlColumnType::mc_Integer32: return NStr::gc_Str<"INTEGER">;
		case ESqlColumnType::mc_Integer64: return NStr::gc_Str<"BIGINT">;
		case ESqlColumnType::mc_UnsignedInteger8: return NStr::gc_Str<"SMALLINT">;
		case ESqlColumnType::mc_UnsignedInteger16: return NStr::gc_Str<"INTEGER">;
		case ESqlColumnType::mc_UnsignedInteger32: return NStr::gc_Str<"BIGINT">;
		case ESqlColumnType::mc_UnsignedInteger64: return NStr::gc_Str<"BIGINT">;
		case ESqlColumnType::mc_Float32: return NStr::gc_Str<"REAL">;
		case ESqlColumnType::mc_Float64: return NStr::gc_Str<"DOUBLE PRECISION">;
		case ESqlColumnType::mc_Boolean: return NStr::gc_Str<"BOOLEAN">;
		case ESqlColumnType::mc_Blob: return NStr::gc_Str<"BYTEA">;
		case ESqlColumnType::mc_Time: return NStr::gc_Str<"TIMESTAMPTZ">;
		case ESqlColumnType::mc_UUID: return NStr::gc_Str<"UUID">;
		case ESqlColumnType::mc_Date: return NStr::gc_Str<"DATE">;
		case ESqlColumnType::mc_TimeOfDay: return NStr::gc_Str<"TIME">;
		case ESqlColumnType::mc_Timestamp: return NStr::gc_Str<"TIMESTAMP">;
		case ESqlColumnType::mc_TimestampTz: return NStr::gc_Str<"TIMESTAMPTZ">;
		case ESqlColumnType::mc_Interval: return NStr::gc_Str<"INTERVAL">;
		case ESqlColumnType::mc_Json: return NStr::gc_Str<"JSON">;
		case ESqlColumnType::mc_Jsonb: return NStr::gc_Str<"JSONB">;
		case ESqlColumnType::mc_Array_Integer16: return NStr::gc_Str<"SMALLINT[]">;
		case ESqlColumnType::mc_Array_Integer32: return NStr::gc_Str<"INTEGER[]">;
		case ESqlColumnType::mc_Array_Integer64: return NStr::gc_Str<"BIGINT[]">;
		case ESqlColumnType::mc_Array_Float32: return NStr::gc_Str<"REAL[]">;
		case ESqlColumnType::mc_Array_Float64: return NStr::gc_Str<"DOUBLE PRECISION[]">;
		case ESqlColumnType::mc_Array_Text: return NStr::gc_Str<"TEXT[]">;
		case ESqlColumnType::mc_Array_Boolean: return NStr::gc_Str<"BOOLEAN[]">;
		case ESqlColumnType::mc_Array_Bytes: return NStr::gc_Str<"BYTEA[]">;
		case ESqlColumnType::mc_Array_Date: return NStr::gc_Str<"DATE[]">;
		case ESqlColumnType::mc_Array_TimeOfDay: return NStr::gc_Str<"TIME[]">;
		case ESqlColumnType::mc_Array_Timestamp: return NStr::gc_Str<"TIMESTAMP[]">;
		case ESqlColumnType::mc_Array_TimestampTz: return NStr::gc_Str<"TIMESTAMPTZ[]">;
		case ESqlColumnType::mc_Array_UUID: return NStr::gc_Str<"UUID[]">;
		case ESqlColumnType::mc_Array_Json: return NStr::gc_Str<"JSON[]">;
		case ESqlColumnType::mc_Array_Jsonb: return NStr::gc_Str<"JSONB[]">;
		case ESqlColumnType::mc_Array_Interval: return NStr::gc_Str<"INTERVAL[]">;
		default: return NStr::gc_Str<"TEXT">;
		}
	}

	NStr::CStr const &fg_PostgresColumnDefaultSql(CSqlColumnDescription const &_Column)
	{
		CNonPortableColumnOptions const *pNonPortableOptions = _Column.f_NonPortableOptions(NStr::gc_Str<"postgres">.m_Str);
		if (pNonPortableOptions && !pNonPortableOptions->m_pDefaultSql->f_IsEmpty())
			return *pNonPortableOptions->m_pDefaultSql;

		return _Column.f_DefaultSql();
	}

	bool fg_PostgresColumnIsGenerated(CSqlColumnDescription const &_Column)
	{
		CNonPortableColumnOptions const *pNonPortableOptions = _Column.f_NonPortableOptions(NStr::gc_Str<"postgres">.m_Str);
		return pNonPortableOptions && !pNonPortableOptions->m_pGeneratedSql->f_IsEmpty();
	}

	void fg_PostgresAppendColumnDefinition(NStr::CStr::CAppender &_Appender, CSqlColumnDescription const &_Column)
	{
		CNonPortableColumnOptions const *pNonPortableOptions = _Column.f_NonPortableOptions(NStr::gc_Str<"postgres">.m_Str);

		fg_PostgresAppendQuotedIdentifier(_Appender, _Column.f_Name());
		_Appender += " ";
		_Appender += fg_PostgresColumnType(_Column);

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

		if (!_Column.f_IsNullable() && !fg_IsSet(_Column.m_Flags, ESqlColumnFlag::mc_PrimaryKey))
			_Appender += " NOT NULL";

		if (fg_IsSet(_Column.m_Flags, ESqlColumnFlag::mc_Unique) && !fg_IsSet(_Column.m_Flags, ESqlColumnFlag::mc_PrimaryKey))
			_Appender += " UNIQUE";

		NStr::CStr const &DefaultSql = fg_PostgresColumnDefaultSql(_Column);
		if (!DefaultSql.f_IsEmpty())
		{
			_Appender += " DEFAULT ";

			if (_Column.m_Type == ESqlColumnType::mc_Boolean && DefaultSql == "0")
				_Appender += "FALSE";
			else if (_Column.m_Type == ESqlColumnType::mc_Boolean && DefaultSql == "1")
				_Appender += "TRUE";
			else
				_Appender += DefaultSql;
		}

		if (pNonPortableOptions && !pNonPortableOptions->m_pCustomSql->f_IsEmpty())
		{
			_Appender += " ";
			_Appender += *pNonPortableOptions->m_pCustomSql;
		}
	}

	void fg_PostgresAppendForeignKeyAction(NStr::CStr::CAppender &_Appender, ESqlForeignKeyAction _Action)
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

	void fg_PostgresAppendColumnList(NStr::CStr::CAppender &_Appender, NContainer::TCVector<NStr::CStr const *> const &_Columns)
	{
		_Appender += "(";
		for (umint iColumn = 0; iColumn < _Columns.f_GetLen(); ++iColumn)
		{
			if (iColumn != 0)
				_Appender += ", ";

			fg_PostgresAppendQuotedIdentifier(_Appender, *_Columns[iColumn]);
		}
		_Appender += ")";
	}

	NStr::CStr fg_PostgresConstraintDefinitionSql(CSqlConstraintDescription const &_Constraint)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			fg_PostgresAppendConstraintDefinition(Appender, _Constraint);
		}

		return Sql;
	}

	NStr::CStr fg_PostgresColumnDefinitionSql(CSqlColumnDescription const &_Column)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			fg_PostgresAppendColumnDefinition(Appender, _Column);
		}

		return Sql;
	}

	void fg_PostgresAppendConstraintDefinition(NStr::CStr::CAppender &_Appender, CSqlConstraintDescription const &_Constraint)
	{
		_Appender += "CONSTRAINT ";
		fg_PostgresAppendQuotedIdentifier(_Appender, _Constraint.f_Name());
		_Appender += " ";

		switch (_Constraint.m_Type)
		{
		case ESqlConstraintType::mc_PrimaryKey:
			_Appender += "PRIMARY KEY ";
			fg_PostgresAppendColumnList(_Appender, _Constraint.m_Columns);
			break;
		case ESqlConstraintType::mc_Unique:
			_Appender += "UNIQUE ";
			fg_PostgresAppendColumnList(_Appender, _Constraint.m_Columns);
			break;
		case ESqlConstraintType::mc_Check:
			_Appender += "CHECK (";
			_Appender += _Constraint.f_CheckSql();
			_Appender += ")";
			break;
		case ESqlConstraintType::mc_ForeignKey:
			_Appender += "FOREIGN KEY ";
			fg_PostgresAppendColumnList(_Appender, _Constraint.m_Columns);
			_Appender += " REFERENCES ";
			fg_PostgresAppendQuotedIdentifier(_Appender, _Constraint.f_ReferencedTable());
			_Appender += " ";
			fg_PostgresAppendColumnList(_Appender, _Constraint.m_ReferencedColumns);
			if (_Constraint.m_OnDelete != ESqlForeignKeyAction::mc_Default)
			{
				_Appender += " ON DELETE";
				fg_PostgresAppendForeignKeyAction(_Appender, _Constraint.m_OnDelete);
			}
			if (_Constraint.m_OnUpdate != ESqlForeignKeyAction::mc_Default)
			{
				_Appender += " ON UPDATE";
				fg_PostgresAppendForeignKeyAction(_Appender, _Constraint.m_OnUpdate);
			}
			break;
		}
	}

	NStr::CStr fg_PostgresColumnDefinition(CSqlColumnDescription const &_Column)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			fg_PostgresAppendColumnDefinition(Appender, _Column);
		}

		return Sql;
	}

	NStr::CStr fg_PostgresCreateTable(CSqlTableDescription const &_Table, bool _bIfNotExists, bool _bIncludeForeignKeys)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "CREATE TABLE ";
			if (_bIfNotExists)
				Appender += "IF NOT EXISTS ";

			fg_PostgresAppendQuotedIdentifier(Appender, _Table.f_Name());
			Appender += " (";

			bool bNeedSeparator = false;
			for (umint iColumn = 0; iColumn < _Table.m_Columns.f_GetLen(); ++iColumn)
			{
				if (bNeedSeparator)
					Appender += ", ";

				fg_PostgresAppendColumnDefinition(Appender, _Table.m_Columns[iColumn]);
				bNeedSeparator = true;
			}

			for (auto const &Constraint : _Table.m_Constraints)
			{
				// PostgreSQL resolves the target when creating a foreign key. Deferring keys until all tables exist supports forward references and cycles.
				if (!_bIncludeForeignKeys && Constraint.m_Type == ESqlConstraintType::mc_ForeignKey)
					continue;

				if (bNeedSeparator)
					Appender += ", ";

				fg_PostgresAppendConstraintDefinition(Appender, Constraint);
				bNeedSeparator = true;
			}

			Appender += ")";
		}

		return Sql;
	}

	NStr::CStr fg_PostgresCreateIndex(CSqlTableDescription const &_Table, CSqlIndexDescription const &_Index, bool _bIfNotExists)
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

			fg_PostgresAppendQuotedIdentifier(Appender, _Index.f_Name());
			Appender += " ON ";
			fg_PostgresAppendQuotedIdentifier(Appender, _Table.f_Name());
			Appender += " (";

			for (umint iColumn = 0; iColumn < _Index.m_Columns.f_GetLen(); ++iColumn)
			{
				if (iColumn != 0)
					Appender += ", ";

				fg_PostgresAppendQuotedIdentifier(Appender, *_Index.m_Columns[iColumn]);
			}

			Appender += ")";
		}

		return Sql;
	}

	NStr::CStr fg_PostgresAlterTableAddColumn(CSqlTableDescription const &_Table, CSqlColumnDescription const &_Column)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "ALTER TABLE ";
			fg_PostgresAppendQuotedIdentifier(Appender, _Table.f_Name());
			Appender += " ADD COLUMN ";
			fg_PostgresAppendColumnDefinition(Appender, _Column);
		}

		return Sql;
	}

	NStr::CStr fg_PostgresAlterTableAddConstraint(CSqlTableDescription const &_Table, CSqlConstraintDescription const &_Constraint)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "ALTER TABLE ";
			fg_PostgresAppendQuotedIdentifier(Appender, _Table.f_Name());
			Appender += " ADD ";
			fg_PostgresAppendConstraintDefinition(Appender, _Constraint);
		}

		return Sql;
	}

	NStr::CStr fg_PostgresRenameTable(CSqlSchemaMigrationOperationDescription const &_Operation)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "ALTER TABLE ";
			fg_PostgresAppendQuotedIdentifier(Appender, *_Operation.m_pOldName);
			Appender += " RENAME TO ";
			fg_PostgresAppendQuotedIdentifier(Appender, *_Operation.m_pNewName);
		}

		return Sql;
	}

	NStr::CStr fg_PostgresRenameColumn(CSqlSchemaMigrationOperationDescription const &_Operation)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "ALTER TABLE ";
			fg_PostgresAppendQuotedIdentifier(Appender, *_Operation.m_pTableName);
			Appender += " RENAME COLUMN ";
			fg_PostgresAppendQuotedIdentifier(Appender, *_Operation.m_pOldName);
			Appender += " TO ";
			fg_PostgresAppendQuotedIdentifier(Appender, *_Operation.m_pNewName);
		}

		return Sql;
	}

	NStr::CStr fg_PostgresDropTable(NStr::CStr const &_TableName)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "DROP TABLE ";
			fg_PostgresAppendQuotedIdentifier(Appender, _TableName);
		}

		return Sql;
	}

	NStr::CStr fg_PostgresDropColumn(CSqlSchemaMigrationOperationDescription const &_Operation)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "ALTER TABLE ";
			fg_PostgresAppendQuotedIdentifier(Appender, *_Operation.m_pTableName);
			Appender += " DROP COLUMN ";
			fg_PostgresAppendQuotedIdentifier(Appender, *_Operation.m_pOldName);
		}

		return Sql;
	}

	NStr::CStr fg_PostgresUpdateColumnSql(CSqlSchemaMigrationOperationDescription const &_Operation)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "UPDATE ";
			fg_PostgresAppendQuotedIdentifier(Appender, *_Operation.m_pTableName);
			Appender += " SET ";
			fg_PostgresAppendQuotedIdentifier(Appender, *_Operation.m_pNewName);
			Appender += " = ";
			Appender += *_Operation.m_pSql;
		}

		return Sql;
	}

	NContainer::TCVector<NStr::CStr> fg_PostgresCreateSchemaStatements(CSqlSchemaVersionDescription const &_Schema)
	{
		NContainer::TCVector<NStr::CStr> Statements;

		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			Statements.f_InsertLast(fg_PostgresCreateTable(Table, true, false));

			for (auto const &Index : Table.m_Indexes)
				Statements.f_InsertLast(fg_PostgresCreateIndex(Table, Index, true));
		}

		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			for (auto const &Constraint : Table.m_Constraints)
			{
				if (Constraint.m_Type == ESqlConstraintType::mc_ForeignKey)
					Statements.f_InsertLast(fg_PostgresAlterTableAddConstraint(Table, Constraint));
			}
		}

		return Statements;
	}

	NStr::CStr fg_PostgresCreateSchemaVersionTableSql()
	{
		return
			"CREATE TABLE IF NOT EXISTS \"schema_migrations\" (\"id\" TEXT PRIMARY KEY, \"name\" TEXT NOT NULL, \"checksum\" TEXT NOT NULL, "
			"\"applied_at\" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP, \"applied_by_version\" TEXT NOT NULL)"
		;
	}

	NStr::CStr fg_PostgresReadSchemaVersionsSql()
	{
		return NStr::gc_Str<"SELECT \"id\", \"checksum\" FROM \"schema_migrations\" ORDER BY \"applied_at\", \"id\"">;
	}

	NStr::CStr fg_PostgresHasTableSql()
	{
		return NStr::gc_Str<"SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = $1">;
	}

	NStr::CStr fg_PostgresHasColumnSql()
	{
		return NStr::gc_Str<"SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1 AND column_name = $2">;
	}

	NStr::CStr fg_PostgresHasConstraintSql()
	{
		return NStr::gc_Str<"SELECT constraint_name FROM information_schema.table_constraints WHERE table_schema = current_schema() AND table_name = $1 AND constraint_name = $2">;
	}

	NStr::CStr fg_PostgresInsertSchemaVersionSql()
	{
		return NStr::gc_Str<"INSERT INTO \"schema_migrations\" (\"id\", \"name\", \"checksum\", \"applied_by_version\") VALUES ($1, $2, $3, $4) ON CONFLICT (\"id\") DO NOTHING">;
	}
}
