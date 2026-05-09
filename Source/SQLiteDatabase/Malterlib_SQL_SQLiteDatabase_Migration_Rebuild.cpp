// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_SQLiteDatabase_Migration.h"

namespace NMib::NSQL::NPrivate
{
	bool fg_SqliteColumnIsGenerated(CSqlColumnDescription const &_Column)
	{
		CNonPortableColumnOptions const *pNonPortableOptions = _Column.f_NonPortableOptions(NStr::gc_Str<"sqlite">.m_Str);
		return pNonPortableOptions && !pNonPortableOptions->m_pGeneratedSql->f_IsEmpty();
	}

	NStr::CStr const &fg_SqliteColumnDefaultSql(CSqlColumnDescription const &_Column)
	{
		CNonPortableColumnOptions const *pNonPortableOptions = _Column.f_NonPortableOptions(NStr::gc_Str<"sqlite">.m_Str);
		if (pNonPortableOptions && !pNonPortableOptions->m_pDefaultSql->f_IsEmpty())
			return *pNonPortableOptions->m_pDefaultSql;

		return _Column.f_DefaultSql();
	}

	NConcurrency::TCWrapped<bool> fg_SqliteTableIsWithoutRowid(CSQLiteDatabaseHandle &_Database, NStr::CStr const &_TableName)
	{
		NContainer::TCVector<CSqlValue> TableValues;
		TableValues.f_InsertLast(_TableName);
		auto TableList = co_await _Database.f_SelectRaw(NStr::CStr("SELECT wr FROM pragma_table_list WHERE schema = 'main' AND type = 'table' AND name = ? COLLATE NOCASE"), TableValues);

		co_return TableList.m_Rows.f_GetLen() == 1 && TableList.m_Rows[0].m_Values[0].f_GetAsType<int64>() != 0;
	}

	// The backend uses a rebuild for changes SQLite cannot make in place. In a WITHOUT ROWID table, an INTEGER PRIMARY KEY needs an explicit value.
	auto fg_SqliteTableNeedsRebuild(CSqlTableDescription const &_Table, CSqlSchemaVersionDescription const *_pPreviousSchema, bool _bWithoutRowid) -> NConcurrency::TCWrapped<bool>
	{
		using namespace NStr;

		if (!_pPreviousSchema)
			co_return false;

		// A table first declared in a later version has no recorded definition and needs the same adoption checks.
		CSqlTableDescription const *pPreviousTable = fg_SqliteFindTable(*_pPreviousSchema, _Table.f_Name());
		if (!pPreviousTable)
			co_return true;

		// A rebuild checks for lost columns before copying. Check for omissions here before comparing column definitions that may require a rebuild.
		for (auto const &Constraint : _Table.m_Constraints)
		{
			bool bUnchanged = false;
			for (auto const &PreviousConstraint : pPreviousTable->m_Constraints)
			{
				if (PreviousConstraint.f_Name() == Constraint.f_Name())
					bUnchanged = fg_SqliteConstraintDefinitionSql(PreviousConstraint) == fg_SqliteConstraintDefinitionSql(Constraint);
			}

			if (!bUnchanged)
				co_return true;
		}

		// Omitting a constraint from the declaration leaves SQLite enforcing it. A rename alone preserves the rule.
		for (auto const &PreviousConstraint : pPreviousTable->m_Constraints)
		{
			bool bDeclared = false;
			for (auto const &Constraint : _Table.m_Constraints)
			{
				CSqlConstraintDescription NamedPreviousConstraint = PreviousConstraint;
				NamedPreviousConstraint.m_pName = Constraint.m_pName;
				if (Constraint.f_Name() == PreviousConstraint.f_Name() || fg_SqliteConstraintDefinitionSql(NamedPreviousConstraint) == fg_SqliteConstraintDefinitionSql(Constraint))
				{
					bDeclared = true;
					break;
				}
			}

			if (!bDeclared)
			{
				co_return DMibErrorDatabaseInstance
					(
						"SQLite constraint '{}' on table '{}' is no longer declared. Rebuild the table in a migration"_f << PreviousConstraint.f_Name() << _Table.f_Name()
					)
				;
			}
		}

		// If the table stays in place, an omitted required column can prevent inserts unless SQLite supplies a value, as it does for an
		// INTEGER PRIMARY KEY that aliases the rowid.
		for (auto const &PreviousColumn : pPreviousTable->m_Columns)
		{
			NException::CExceptionPointer pTypeException;
			bool bRowidAlias = !_bWithoutRowid && PreviousColumn.f_IsPrimaryKey() && fg_SqliteColumnType(PreviousColumn.m_Type, pTypeException) == "INTEGER";
			bool bRequired = !PreviousColumn.f_IsNullable() && fg_SqliteColumnDefaultSql(PreviousColumn).f_IsEmpty() && !bRowidAlias && !fg_SqliteColumnIsGenerated(PreviousColumn);
			if (!bRequired)
				continue;

			bool bDeclared = false;
			for (auto const &Column : _Table.m_Columns)
				bDeclared = bDeclared || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), PreviousColumn.f_Name());

			if (!bDeclared)
			{
				co_return DMibErrorDatabaseInstance
					(
						"SQLite column '{}.{}' requires a value and is no longer declared. Drop the column in a migration"_f << _Table.f_Name() << PreviousColumn.f_Name()
					)
				;
			}
		}

		for (auto const &Column : _Table.m_Columns)
		{
			for (auto const &PreviousColumn : pPreviousTable->m_Columns)
			{
				if (!NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(PreviousColumn.f_Name(), Column.f_Name()))
					continue;

				// SQLite matches names without regard to ASCII case. A rebuild can convert values and lose precision. Integer widths all map to
				// INTEGER, so narrowing a field can leave values that fail on a typed read. Convert incompatible values before rebuilding.
				CSqlColumnDescription NamedPreviousColumn = PreviousColumn;
				NamedPreviousColumn.m_pName = Column.m_pName;
				if (co_await fg_SqliteColumnDefinitionSql(NamedPreviousColumn) != co_await fg_SqliteColumnDefinitionSql(Column))
					co_return true;
			}
		}

		co_return false;
	}

	NContainer::TCVector<NStr::CStr const *> fg_SqliteCommonColumns(CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable)
	{
		NContainer::TCVector<NStr::CStr const *> ExistingColumns;
		if (!_pPreviousTable)
			return ExistingColumns;

		for (auto const &Column : _Table.m_Columns)
		{
			// SQLite recomputes generated columns and rejects them in the copy's INSERT list.
			if (fg_SqliteColumnIsGenerated(Column))
				continue;

			for (auto const &PreviousColumn : _pPreviousTable->m_Columns)
			{
				if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), PreviousColumn.f_Name()))
				{
					ExistingColumns.f_InsertLast(&Column.f_Name());
					break;
				}
			}
		}

		return ExistingColumns;
	}

	bool fg_SqliteColumnNeedsRebuildToAdd(CSqlColumnDescription const &_Column)
	{
		// ADD COLUMN rejects UNIQUE and PRIMARY KEY columns, and rejects STORED generated columns on a populated table.
		if (fg_IsSet(_Column.m_Flags, ESqlColumnFlag::mc_Unique) || _Column.f_IsPrimaryKey() || fg_SqliteColumnIsGenerated(_Column))
			return true;

		// On a populated table, ADD COLUMN rejects nonconstant defaults such as CURRENT_TIMESTAMP. A leading comment can hide the keyword from
		// this check.
		NStr::CStr const &DefaultSql = fg_SqliteColumnDefaultSql(_Column);
		NStr::CStr TrimmedDefaultSql = DefaultSql.f_Trim();
		if (!TrimmedDefaultSql.f_IsEmpty() && (TrimmedDefaultSql[0] == '(' || TrimmedDefaultSql.f_FindNoCase("CURRENT_") == 0))
			return true;

		return false;
	}

	// A single INTEGER PRIMARY KEY column supplies the rowid in a rowid table generated from the declaration.
	NStr::CStr const *fg_SqliteRowidAliasColumn(CSqlTableDescription const &_Table)
	{
		NStr::CStr const *pRowidAliasColumn = nullptr;
		NContainer::TCVector<NStr::CStr const *> PrimaryKeyColumns;
		for (auto const &Column : _Table.m_Columns)
		{
			if (fg_IsSet(Column.m_Flags, ESqlColumnFlag::mc_PrimaryKey))
				PrimaryKeyColumns.f_InsertLast(&Column.f_Name());
		}
		for (auto const &Constraint : _Table.m_Constraints)
		{
			if (Constraint.m_Type == ESqlConstraintType::mc_PrimaryKey)
				PrimaryKeyColumns.f_Insert(Constraint.m_Columns);
		}
		if (PrimaryKeyColumns.f_GetLen() == 1)
		{
			for (auto const &Column : _Table.m_Columns)
			{
				NException::CExceptionPointer pTypeException;
				if (Column.f_Name() == *PrimaryKeyColumns[0] && fg_SqliteColumnType(Column.m_Type, pTypeException) == "INTEGER")
					pRowidAliasColumn = &Column.f_Name();
			}
		}

		return pRowidAliasColumn;
	}

	auto fg_SqliteRebuildCopiedRowid
		(
			CSqlTableDescription const &_Table
			, NContainer::TCVector<NStr::CStr const *> const &_ExistingColumns
			, NContainer::TCVector<NStr::CStr> const &_OldColumns
			, NStr::CStr const *_pDroppedColumn
		)
		-> ch8 const *
	{
		// A copied INTEGER PRIMARY KEY supplies the replacement's rowids even if the old key did not. If the migration drops and recreates that
		// key, copying the old rowids would fill the new column with discarded values.
		NStr::CStr const *pRowidAliasColumn = fg_SqliteRowidAliasColumn(_Table);
		if (pRowidAliasColumn)
		{
			for (auto const *pColumn : _ExistingColumns)
			{
				if (*pColumn == *pRowidAliasColumn)
					return nullptr;
			}

			if (_pDroppedColumn && NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*pRowidAliasColumn, *_pDroppedColumn))
				return nullptr;
		}

		// A column in either table can shadow a rowid alias.
		for (ch8 const *pCandidate : {"rowid", "_rowid_", "oid"})
		{
			bool bShadowed = false;
			for (auto const &Column : _Table.m_Columns)
				bShadowed = bShadowed || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), pCandidate);
			for (auto const &OldColumn : _OldColumns)
				bShadowed = bShadowed || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(OldColumn, pCandidate);

			if (!bShadowed)
				return pCandidate;
		}

		return nullptr;
	}

	auto fg_SqliteRebuildTableStatementsFromPrevious(CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable, NStr::CStr const *_pDroppedColumn)
		-> NConcurrency::TCWrapped<NContainer::TCVector<NStr::CStr>>
	{
		auto ExistingColumns = fg_SqliteCommonColumns(_Table, _pPreviousTable);
		if (_pDroppedColumn)
		{
			for (umint iColumn = ExistingColumns.f_GetLen(); iColumn-- > 0;)
			{
				if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*ExistingColumns[iColumn], *_pDroppedColumn))
					ExistingColumns.f_Remove(iColumn);
			}
		}

		ch8 const *pCopiedRowid = nullptr;
		if (_pPreviousTable)
		{
			NContainer::TCVector<NStr::CStr> OldColumns;
			for (auto const &Column : _pPreviousTable->m_Columns)
				OldColumns.f_InsertLast(Column.f_Name());

			pCopiedRowid = fg_SqliteRebuildCopiedRowid(_Table, ExistingColumns, OldColumns, _pDroppedColumn);
		}

		// The plan has only declarations. A live rebuild can also preserve undeclared columns until a later drop.
		co_return co_await fg_SqliteRebuildTableStatements(_Table, ExistingColumns, {}, pCopiedRowid, ESqliteTableOption::mc_None);
	}

	// Run the rebuild in a transaction so a failure undoes the scratch rename. Disable foreign keys before BEGIN so legacy_alter_table keeps
	// child references pointing to the original name.
	// Pass a rowid alias visible in both tables to copy rowids separately. Pass null to omit that copy.
	auto fg_SqliteRebuildTableStatements
		(
			CSqlTableDescription const &_Table
			, NContainer::TCVector<NStr::CStr const *> const &_ExistingColumns
			, NContainer::TCVector<CSqliteKeptLiveColumn> const &_KeptColumns
			, ch8 const *_pCopiedRowid
			, ESqliteTableOption _Options
		)
		-> NConcurrency::TCWrapped<NContainer::TCVector<NStr::CStr>>
	{
		using namespace NStr;

		NContainer::TCVector<NStr::CStr> Statements;
		NStr::CStr OldTableName = "__mib_rebuild_old_{}"_f << _Table.f_Name();
		// A scratch name collision must abort the rename because the name can belong to a user table.
		Statements.f_InsertLast("PRAGMA legacy_alter_table=ON");
		{
			NStr::CStr Sql;
			{
				NStr::CStr::CAppender Appender(Sql);
				Appender += "ALTER TABLE ";
				fg_SqliteAppendQuotedIdentifier(Appender, _Table.f_Name());
				Appender += " RENAME TO ";
				fg_SqliteAppendQuotedIdentifier(Appender, OldTableName);
			}
			Statements.f_InsertLast(fg_Move(Sql));
		}
		Statements.f_InsertLast("PRAGMA legacy_alter_table=OFF");
		{
			NStr::CStr CreateSql;
			if (_KeptColumns.f_IsEmpty())
				CreateSql = co_await fg_SqliteCreateTable(_Table, false);
			else
			{
				CSqlTableDescription Columns = _Table;
				Columns.m_Constraints.f_Clear();
				CreateSql = co_await fg_SqliteCreateTable(Columns, false);
				CreateSql = CreateSql.f_Left(CreateSql.f_GetLen() - 1);
				for (auto const &KeptColumn : _KeptColumns)
					CreateSql += ", " + KeptColumn.m_DefinitionSql;
				for (auto const &Constraint : _Table.m_Constraints)
					CreateSql += ", " + fg_SqliteConstraintDefinitionSql(Constraint);
				CreateSql += ")";
			}

			if (fg_IsSet(_Options, ESqliteTableOption::mc_Strict))
				CreateSql += " STRICT";
			// SQLite refuses WITHOUT ROWID without a primary key or with AUTOINCREMENT. Rebuilding in that mode would require changing the key semantics.
			if (fg_IsSet(_Options, ESqliteTableOption::mc_WithoutRowid))
				CreateSql += fg_IsSet(_Options, ESqliteTableOption::mc_Strict) ? ", WITHOUT ROWID" : " WITHOUT ROWID";
			Statements.f_InsertLast(fg_Move(CreateSql));
		}

		{
			NStr::CStr Sql;
			{
				NStr::CStr::CAppender Appender(Sql);
				// OR ABORT prevents IGNORE or REPLACE from silently losing rows during the copy. A NULL copied into an INTEGER PRIMARY KEY
				// still generates a new key.
				Appender += "INSERT OR ABORT INTO ";
				fg_SqliteAppendQuotedIdentifier(Appender, _Table.f_Name());
				if (_pCopiedRowid)
				{
					Appender += " (";
					Appender += _pCopiedRowid;
					for (auto const *pExistingColumn : _ExistingColumns)
					{
						Appender += ", ";
						fg_SqliteAppendQuotedIdentifier(Appender, *pExistingColumn);
					}
					Appender += ") SELECT ";
					Appender += _pCopiedRowid;
					for (auto const *pExistingColumn : _ExistingColumns)
					{
						Appender += ", ";
						fg_SqliteAppendQuotedIdentifier(Appender, *pExistingColumn);
					}
				}
				else if (_ExistingColumns.f_IsEmpty() && fg_IsSet(_Options, ESqliteTableOption::mc_WithoutRowid))
				{
					// Select one value per source row and let SQLite fill the other columns from their defaults. The copy fails if a required
					// column has no value.
					CSqlColumnDescription const *pCopiedColumn = nullptr;
					for (auto const &Column : _Table.m_Columns)
					{
						if (fg_SqliteColumnIsGenerated(Column))
							continue;

						if (!pCopiedColumn || (fg_SqliteColumnDefaultSql(*pCopiedColumn).f_IsEmpty() && !fg_SqliteColumnDefaultSql(Column).f_IsEmpty()))
							pCopiedColumn = &Column;
					}

					if (!pCopiedColumn)
						co_return DMibErrorDatabaseInstance("Cannot rebuild SQLite table '{}': it has no column that is not generated"_f << _Table.f_Name());

					NStr::CStr const &DefaultSql = fg_SqliteColumnDefaultSql(*pCopiedColumn);
					Appender += " (";
					fg_SqliteAppendQuotedIdentifier(Appender, pCopiedColumn->f_Name());
					Appender += ") SELECT ";
					if (DefaultSql.f_IsEmpty())
						Appender += "NULL";
					else
					{
						Appender += "(";
						Appender += DefaultSql;
						Appender += ")";
					}
				}
				else if (_ExistingColumns.f_IsEmpty())
				{
					// Without shared columns, assign new rowids and let other columns take their defaults.
					// Use a rowid alias the replacement does not shadow because a declared column can claim any alias.
					ch8 const *pRowidAlias = nullptr;
					for (ch8 const *pCandidate : {"rowid", "_rowid_", "oid"})
					{
						bool bShadowed = false;
						for (auto const &Column : _Table.m_Columns)
						{
							if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), pCandidate))
								bShadowed = true;
						}

						if (!bShadowed)
						{
							pRowidAlias = pCandidate;
							break;
						}
					}

					if (!pRowidAlias)
						co_return DMibErrorDatabaseInstance("Cannot rebuild SQLite table '{}': its columns shadow every rowid alias"_f << _Table.f_Name());

					Appender += " (";
					Appender += pRowidAlias;
					Appender += ") SELECT NULL";
				}
				else
				{
					Appender += " (";
					for (umint iExistingColumn = 0; iExistingColumn < _ExistingColumns.f_GetLen(); ++iExistingColumn)
					{
						if (iExistingColumn != 0)
							Appender += ", ";

						fg_SqliteAppendQuotedIdentifier(Appender, *_ExistingColumns[iExistingColumn]);
					}
					Appender += ") SELECT ";
					for (umint iExistingColumn = 0; iExistingColumn < _ExistingColumns.f_GetLen(); ++iExistingColumn)
					{
						if (iExistingColumn != 0)
							Appender += ", ";

						fg_SqliteAppendQuotedIdentifier(Appender, *_ExistingColumns[iExistingColumn]);
					}
				}
				Appender += " FROM ";
				fg_SqliteAppendQuotedIdentifier(Appender, OldTableName);
			}
			Statements.f_InsertLast(fg_Move(Sql));
		}

		bool bAutoIncrement = false;
		for (auto const &Column : _Table.m_Columns)
		{
			if (fg_IsSet(Column.m_Flags, ESqlColumnFlag::mc_AutoIncrement))
				bAutoIncrement = true;
		}

		if (bAutoIncrement)
		{
			// The highest surviving ID can be below the last allocated ID. Preserve the sequence to avoid reusing deleted IDs. Qualify
			// main.sqlite_sequence because a temporary table can have its own sequence table. The name column is not unique, so an upsert by
			// name would fail.
			auto fAppendSequenceOfTable = [&](NStr::CStr::CAppender &_Appender, NStr::CStr const &_TableName)
				{
					_Appender += "(SELECT seq FROM main.sqlite_sequence WHERE name = ";
					fg_SqliteAppendStringLiteral(_Appender, _TableName);
					_Appender += ")";
				}
			;

			NStr::CStr UpdateSql;
			{
				NStr::CStr::CAppender Appender(UpdateSql);
				Appender += "UPDATE main.sqlite_sequence SET seq = MAX(seq, COALESCE(";
				fAppendSequenceOfTable(Appender, OldTableName);
				Appender += ", 0)) WHERE name = ";
				fg_SqliteAppendStringLiteral(Appender, _Table.f_Name());
			}
			Statements.f_InsertLast(fg_Move(UpdateSql));

			NStr::CStr InsertSql;
			{
				NStr::CStr::CAppender Appender(InsertSql);
				Appender += "INSERT INTO main.sqlite_sequence (name, seq) SELECT ";
				fg_SqliteAppendStringLiteral(Appender, _Table.f_Name());
				Appender += ", seq FROM main.sqlite_sequence WHERE name = ";
				fg_SqliteAppendStringLiteral(Appender, OldTableName);
				Appender += " AND NOT EXISTS (SELECT 1 FROM main.sqlite_sequence WHERE name = ";
				fg_SqliteAppendStringLiteral(Appender, _Table.f_Name());
				Appender += ")";
			}
			Statements.f_InsertLast(fg_Move(InsertSql));
		}

		Statements.f_InsertLast(fg_SqliteDropTableSql(OldTableName));

		co_return fg_Move(Statements);
	}

	// A null _pPreviousTable means the rebuild is adopting an existing table. Omit the dropped column from the copy even if the target reuses
	// its name. Keep columns needed by later migration operations.
	auto fg_SqliteRebuildTable
		(
			CSQLiteDatabaseHandle &_Database
			, CSqlTableDescription const &_Table
			, CSqlTableDescription const *_pPreviousTable
			, NStr::CStr const *_pDroppedColumn
			, CSqlSchemaVersionDescription const &_TargetSchema
			, NContainer::TCVector<CSqliteKeptLiveColumn> const &_KeptColumns
		)
		-> NConcurrency::TCWrapped<void>
	{
		using namespace NStr;

		if (!co_await _Database.f_HasTable(_Table.f_Name()))
			co_return {};

		NContainer::TCVector<NStr::CStr const *> ExistingColumns;
		for (auto const &Column : _Table.m_Columns)
		{
			if (fg_SqliteColumnIsGenerated(Column))
				continue;

			if (_pDroppedColumn && NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), *_pDroppedColumn))
				continue;

			if (co_await _Database.f_HasColumn(_Table.f_Name(), Column.f_Name()))
				ExistingColumns.f_InsertLast(&Column.f_Name());
		}

		for (auto const &KeptColumn : _KeptColumns)
		{
			if (!KeptColumn.m_bGenerated)
				ExistingColumns.f_InsertLast(&KeptColumn.m_Name);
		}

		// Preserve STRICT and WITHOUT ROWID. In a rowid table, copying rowids separately requires an alias visible in both tables.
		ch8 const *pCopiedRowid = nullptr;
		ESqliteTableOption TableOptions = ESqliteTableOption::mc_None;
		{
			NContainer::TCVector<CSqlValue> TableValues;
			TableValues.f_InsertLast(_Table.f_Name());
			auto TableList = co_await _Database.f_SelectRaw
				(
					NStr::CStr("SELECT wr, strict FROM pragma_table_list WHERE schema = 'main' AND type = 'table' AND name = ? COLLATE NOCASE")
					, TableValues
				)
			;
			if (TableList.m_Rows.f_GetLen() == 1)
			{
				if (TableList.m_Rows[0].m_Values[0].f_GetAsType<int64>() == 0)
					pCopiedRowid = fg_SqliteRebuildCopiedRowid(_Table, ExistingColumns, co_await _Database.f_ColumnNames(_Table.f_Name()), _pDroppedColumn);
				else
					TableOptions |= ESqliteTableOption::mc_WithoutRowid;

				if (TableList.m_Rows[0].m_Values[1].f_GetAsType<int64>() != 0)
					TableOptions |= ESqliteTableOption::mc_Strict;
			}
		}

		// A copied key preserves rowids only if it already aliases the rowid. A separate primary key index rules that out, even for an INTEGER
		// column declared PRIMARY KEY DESC.
		bool bRowidsChange = false;
		if (!pCopiedRowid && !fg_IsSet(TableOptions, ESqliteTableOption::mc_WithoutRowid))
		{
			NStr::CStr const *pRowidAliasColumn = fg_SqliteRowidAliasColumn(_Table);
			bool bAliasCopied = false;
			for (auto const *pColumn : ExistingColumns)
				bAliasCopied = bAliasCopied || (pRowidAliasColumn && *pColumn == *pRowidAliasColumn);

			bRowidsChange = true;
			if (bAliasCopied)
			{
				NContainer::TCVector<CSqlValue> TableValues;
				TableValues.f_InsertLast(_Table.f_Name());
				auto LiveKey = co_await _Database.f_SelectRaw
					(
						NStr::CStr("SELECT name, EXISTS (SELECT 1 FROM pragma_index_list(?1, 'main') WHERE origin = 'pk') FROM pragma_table_info(?1, 'main') WHERE pk > 0")
						, TableValues
					)
				;
				bRowidsChange
					= LiveKey.m_Rows.f_GetLen() != 1
					|| !NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(LiveKey.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), *pRowidAliasColumn)
					|| LiveKey.m_Rows[0].m_Values[1].f_GetAsType<int64>() != 0
				;
			}
		}

		auto KeptObjects = co_await fg_SqliteCheckRebuildKeepsUntrackedObjects(_Database, _Table, _pPreviousTable, _pDroppedColumn, _TargetSchema, bRowidsChange);

		auto Statements = co_await fg_SqliteRebuildTableStatements(_Table, ExistingColumns, _KeptColumns, pCopiedRowid, TableOptions);

		for (auto &Sql : Statements)
			co_await _Database.f_Execute(Sql);

		// The backend recreates declared indexes after migration operations. A trigger that uses INDEXED BY can fail if a backfill fires it
		// before then.
		for (auto const &Sql : KeptObjects.m_DependentSql)
			co_await _Database.f_Execute(Sql);

		co_return {};
	}

	// An earlier version may have stopped declaring a column that remains on disk. Keep its live definition until the scheduled drop so
	// intervening operations can read it. _Operation must belong to _Migration.
	auto fg_SqliteLiveColumnsKeptUntilDrop
		(
			CSQLiteDatabaseHandle &_Database
			, CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaMigrationOperationDescription const &_Operation
			, CSqlTableDescription const &_Table
		)
		-> NConcurrency::TCWrapped<NContainer::TCVector<CSqliteKeptLiveColumn>>
	{
		using namespace NStr;

		NContainer::TCVector<CSqliteKeptLiveColumn> KeptColumns;
		auto LaterDroppedColumns = fg_SqliteLaterDroppedColumns(_Migration, _Operation);
		if (LaterDroppedColumns.f_IsEmpty())
			co_return fg_Move(KeptColumns);

		NContainer::TCVector<CSqlValue> TableValues;
		TableValues.f_InsertLast(_Table.f_Name());
		auto LiveColumns = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, hidden FROM pragma_table_xinfo(?1, 'main')"), TableValues);

		NStorage::TCOptional<NContainer::TCVector<CSqliteTableItem>> LiveItems;
		for (NStr::CStr const *pDroppedColumn : LaterDroppedColumns)
		{
			bool bDescribed = false;
			for (auto const &Column : _Table.m_Columns)
				bDescribed = bDescribed || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), *pDroppedColumn);
			for (auto const &KeptColumn : KeptColumns)
				bDescribed = bDescribed || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(KeptColumn.m_Name, *pDroppedColumn);

			if (bDescribed)
				continue;

			NContainer::TCVector<CSqlValue> const *pLiveColumn = nullptr;
			for (auto const &LiveColumn : LiveColumns.m_Rows)
			{
				if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(LiveColumn.m_Values[0].f_GetAsType<NStr::CStr>(), *pDroppedColumn))
					pLiveColumn = &LiveColumn.m_Values;
			}

			if (!pLiveColumn)
				continue;

			if (!LiveItems)
			{
				auto LiveTable = co_await _Database.f_SelectRaw(NStr::CStr("SELECT sql FROM main.sqlite_master WHERE type = 'table' AND name = ? COLLATE NOCASE"), TableValues);
				LiveItems = NContainer::TCVector<CSqliteTableItem>();
				if (LiveTable.m_Rows.f_GetLen() == 1 && LiveTable.m_Rows[0].m_Values[0].f_GetTypeID() == ESqlValueType::mc_Text)
					*LiveItems = fg_SqliteTableItems(LiveTable.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>());
			}

			NStr::CStr const &LiveName = (*pLiveColumn)[0].f_GetAsType<NStr::CStr>();
			NStr::CStr FoldedName = fg_SqliteLowerAscii(LiveName);
			CSqliteTableItem const *pItem = nullptr;
			for (auto const &Item : *LiveItems)
			{
				NStr::CStr ItemColumn = Item.m_Column;
				if (ItemColumn.f_GetLen() >= 2 && ItemColumn[0] == '\'')
					ItemColumn = fg_SqliteLowerAscii(ItemColumn.f_Extract(1, ItemColumn.f_GetLen() - 2).f_Replace("''", "'"));

				if (ItemColumn == FoldedName)
					pItem = &Item;
			}

			if (!pItem)
			{
				co_return DMibErrorDatabaseInstance
					(
						"SQLite table '{}' has column '{}' but the rebuild could not read its definition "
						"from CREATE TABLE to keep the column until its scheduled drop"_f
						<< _Table.f_Name()
						<< LiveName
					)
				;
			}

			int64 Hidden = (*pLiveColumn)[1].f_GetAsType<int64>();
			KeptColumns.f_InsertLast(CSqliteKeptLiveColumn{.m_Name = LiveName, .m_DefinitionSql = pItem->m_Sql, .m_bGenerated = Hidden == 2 || Hidden == 3});
		}

		co_return fg_Move(KeptColumns);
	}
}
