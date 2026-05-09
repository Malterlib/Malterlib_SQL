// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresDatabase_Migration.h"

namespace NMib::NSQL::NPrivate
{
	bool fg_PostgresTableHasConstraint(CSqlTableDescription const *_pTable, NStr::CStr const &_ConstraintName)
	{
		if (!_pTable)
			return false;

		for (auto const &Constraint : _pTable->m_Constraints)
		{
			if (Constraint.f_Name() == _ConstraintName)
				return true;
		}

		return false;
	}

	// A second primary key would fail, and duplicating a UNIQUE constraint would still leave its old index name occupied.
	auto fg_PostgresRenamedConstraint(CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable, CSqlConstraintDescription const &_Constraint)
		-> CSqlConstraintDescription const *
	{
		if (!_pPreviousTable)
			return nullptr;

		for (auto const &PreviousConstraint : _pPreviousTable->m_Constraints)
		{
			if (PreviousConstraint.m_Type != _Constraint.m_Type || fg_PostgresTableHasConstraint(&_Table, PreviousConstraint.f_Name()))
				continue;

			CSqlConstraintDescription NamedPreviousConstraint = PreviousConstraint;
			NamedPreviousConstraint.m_pName = _Constraint.m_pName;
			if (fg_PostgresConstraintDefinitionSql(NamedPreviousConstraint) == fg_PostgresConstraintDefinitionSql(_Constraint))
				return &PreviousConstraint;
		}

		return nullptr;
	}

	NContainer::TCVector<NStr::CStr const *> fg_PostgresCommonColumns(CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable)
	{
		NContainer::TCVector<NStr::CStr const *> ExistingColumns;
		if (!_pPreviousTable)
			return ExistingColumns;

		for (auto const &Column : _Table.m_Columns)
		{
			if (fg_PostgresColumnIsGenerated(Column))
				continue;

			for (auto const &PreviousColumn : _pPreviousTable->m_Columns)
			{
				if (Column.f_Name() == PreviousColumn.f_Name())
				{
					ExistingColumns.f_InsertLast(&Column.f_Name());
					break;
				}
			}
		}

		return ExistingColumns;
	}

	// PostgreSQL truncates identifiers past 63 bytes. Hash a long name so catalog lookups can still find the scratch table.
	NStr::CStr fg_PostgresScratchTableName(NStr::CStr const &_Prefix, NStr::CStr const &_TableName)
	{
		if (_Prefix.f_GetLen() + _TableName.f_GetLen() <= 63)
			return _Prefix + _TableName;

		uint64 Hash = 14695981039346656037ull;
		for (aint iChar = 0; iChar < _TableName.f_GetLen(); ++iChar)
			Hash = (Hash ^ uint64(uint8(_TableName.f_GetAt(iChar)))) * 1099511628211ull;

		return NStr::CStr::CFormat("{}{nfh,sj16,sf0}") << _Prefix << Hash;
	}

	NStr::CStr fg_PostgresRebuildScratchTableName(NStr::CStr const &_TableName)
	{
		return fg_PostgresScratchTableName("__mib_rebuild_old_", _TableName);
	}

	// Renaming a table leaves its indexes under their old names. Rename the constraints to free their backing index names for the replacement.
	// PostgreSQL may have assigned names absent from the declaration.
	NStr::CStr fg_PostgresRenameRebuildConstraintsSql(NStr::CStr const &_OldTableName)
	{
		// The dollar-quote delimiter must be absent from the table name inserted into the body.
		NStr::CStr Tag = "$mib_rebuild$";
		for (umint iTag = 0; _OldTableName.f_Find(Tag) >= 0; ++iTag)
			Tag = NStr::CStr::CFormat("$mib_rebuild_{}$") << iTag;

		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "DO ";
			Appender += Tag;
			Appender += " DECLARE Constraint_ record; iConstraint integer := 0; BEGIN "
				"FOR Constraint_ IN SELECT conname::text AS name FROM pg_constraint WHERE contype IN ('p', 'u', 'x') AND conrelid = quote_ident("
			;
			fg_PostgresAppendStringLiteral(Appender, _OldTableName);
			Appender += ")::regclass ORDER BY oid LOOP EXECUTE format('ALTER TABLE %I RENAME CONSTRAINT %I TO %I', ";
			fg_PostgresAppendStringLiteral(Appender, _OldTableName);
			Appender += ", Constraint_.name, '__mib_rebuild_old_constraint_' || iConstraint); iConstraint := iConstraint + 1; END LOOP; END ";
			Appender += Tag;
		}

		return Sql;
	}

	NStr::CStr fg_PostgresRebuildCopyRowsSql(CSqlTableDescription const &_Table, NStr::CStr const &_OldTableName, NContainer::TCVector<NStr::CStr const *> const &_ExistingColumns)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "INSERT INTO ";
			fg_PostgresAppendQuotedIdentifier(Appender, _Table.f_Name());
			if (_ExistingColumns.f_IsEmpty())
			{
				Appender += " SELECT FROM ";
				fg_PostgresAppendQuotedIdentifier(Appender, _OldTableName);
			}
			else
			{
				Appender += " (";
				for (umint iExistingColumn = 0; iExistingColumn < _ExistingColumns.f_GetLen(); ++iExistingColumn)
				{
					if (iExistingColumn != 0)
						Appender += ", ";

					fg_PostgresAppendQuotedIdentifier(Appender, *_ExistingColumns[iExistingColumn]);
				}
				Appender += ") SELECT ";
				for (umint iExistingColumn = 0; iExistingColumn < _ExistingColumns.f_GetLen(); ++iExistingColumn)
				{
					if (iExistingColumn != 0)
						Appender += ", ";

					fg_PostgresAppendQuotedIdentifier(Appender, *_ExistingColumns[iExistingColumn]);
				}
				Appender += " FROM ";
				fg_PostgresAppendQuotedIdentifier(Appender, _OldTableName);
			}
		}

		return Sql;
	}

	bool fg_PostgresRebuildColumnIsShared(NContainer::TCVector<NStr::CStr const *> const &_ExistingColumns, NStr::CStr const &_ColumnName)
	{
		for (auto const *pColumnName : _ExistingColumns)
		{
			if (*pColumnName == _ColumnName)
				return true;
		}

		return false;
	}

	auto fg_PostgresRebuildTableStatements
		(
			CSqlTableDescription const &_Table
			, NContainer::TCVector<NStr::CStr const *> const &_ExistingColumns
			, CSqlSchemaVersionDescription const *_pPreviousSchema
			, NContainer::TCVector<CPostgresPlannedForeignKey> &o_ForeignKeys
		)
		-> NContainer::TCVector<NStr::CStr>
	{
		using namespace NStr;

		NContainer::TCVector<NStr::CStr> Statements;
		NStr::CStr OldTableName = fg_PostgresRebuildScratchTableName(_Table.f_Name());

		// Child foreign keys follow the renamed table and block its drop. Retarget those keys to the replacement table and leave self-references to the additive pass.
		struct CPlannedChildForeignKey
		{
			CSqlTableDescription const *m_pTable = nullptr;
			CSqlConstraintDescription const *m_pConstraint = nullptr;
		};

		NContainer::TCVector<CPlannedChildForeignKey> ChildForeignKeys;
		if (_pPreviousSchema)
		{
			for (auto const &ChildTable : _pPreviousSchema->m_Database.m_Tables)
			{
				if (ChildTable.f_Name() == _Table.f_Name())
					continue;

				for (auto const &Constraint : ChildTable.m_Constraints)
				{
					if (Constraint.m_Type == ESqlConstraintType::mc_ForeignKey && Constraint.f_ReferencedTable() == _Table.f_Name())
						ChildForeignKeys.f_InsertLast(CPlannedChildForeignKey{&ChildTable, &Constraint});
				}
			}
		}

		for (auto const &ChildForeignKey : ChildForeignKeys)
		{
			NStr::CStr Sql;
			{
				NStr::CStr::CAppender Appender(Sql);
				Appender += "ALTER TABLE ";
				fg_PostgresAppendQuotedIdentifier(Appender, ChildForeignKey.m_pTable->f_Name());
				Appender += " DROP CONSTRAINT ";
				fg_PostgresAppendQuotedIdentifier(Appender, ChildForeignKey.m_pConstraint->f_Name());
			}
			Statements.f_InsertLast(fg_Move(Sql));
		}

		{
			NStr::CStr Sql;
			{
				NStr::CStr::CAppender Appender(Sql);
				Appender += "ALTER TABLE ";
				fg_PostgresAppendQuotedIdentifier(Appender, _Table.f_Name());
				Appender += " RENAME TO ";
				fg_PostgresAppendQuotedIdentifier(Appender, OldTableName);
			}
			Statements.f_InsertLast(fg_Move(Sql));
		}

		Statements.f_InsertLast(fg_PostgresRenameRebuildConstraintsSql(OldTableName));

		// Referenced tables may be missing until the additive pass creates them.
		Statements.f_InsertLast(fg_PostgresCreateTable(_Table, false, false));
		Statements.f_InsertLast(fg_PostgresRebuildCopyRowsSql(_Table, OldTableName, _ExistingColumns));

		// Copying explicit IDs does not advance owned sequences, so a later default insert could reuse an ID.
		for (auto const &Column : _Table.m_Columns)
		{
			if (!fg_IsSet(Column.m_Flags, ESqlColumnFlag::mc_AutoIncrement))
				continue;

			bool bShared = fg_PostgresRebuildColumnIsShared(_ExistingColumns, Column.f_Name());
			Statements.f_InsertLast(fg_PostgresResetSerialSequenceSql(_Table.f_Name(), Column.f_Name(), bShared ? &OldTableName : nullptr));
		}

		Statements.f_InsertLast(fg_PostgresDropTable(OldTableName));

		// A child foreign key can depend on a unique index, so restore indexes before the keys.
		for (auto const &Index : _Table.m_Indexes)
			Statements.f_InsertLast(fg_PostgresCreateIndex(_Table, Index, true));

		for (auto const &ChildForeignKey : ChildForeignKeys)
			o_ForeignKeys.f_InsertLast({.m_Table = *ChildForeignKey.m_pTable, .m_Constraint = *ChildForeignKey.m_pConstraint});

		return Statements;
	}

	auto fg_PostgresMigrationOperationStatements
		(
			CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaMigrationOperationDescription const &_Operation
			, CSqlSchemaVersionDescription const &_TargetSchema
			, CSqlSchemaVersionDescription const *_pPreviousSchema
			, NContainer::TCVector<CPostgresPlannedForeignKey> &o_ForeignKeys
		)
		-> NConcurrency::TCWrapped<NContainer::TCVector<NStr::CStr>>
	{
		using namespace NStr;

		NContainer::TCVector<NStr::CStr> Statements;
		switch (_Operation.m_Type)
		{
		case ESqlSchemaMigrationOperationType::mc_RenameTable: Statements.f_InsertLast(fg_PostgresRenameTable(_Operation)); break;
		case ESqlSchemaMigrationOperationType::mc_RenameColumn: Statements.f_InsertLast(fg_PostgresRenameColumn(_Operation)); break;
		case ESqlSchemaMigrationOperationType::mc_RebuildTable:
			{
				auto pTable = fg_PostgresFindRebuildTarget(_Migration, _Operation, _TargetSchema);
				if (!pTable)
					return DMibErrorDatabaseInstance("Cannot rebuild PostgreSQL table that is not present in target schema: {}"_f << *_Operation.m_pTableName);

				CSqlTableDescription const *pPreviousTable = _pPreviousSchema ? fg_PostgresFindTable(*_pPreviousSchema, *_Operation.m_pTableName) : nullptr;
				CSqlTableDescription Table = fg_PostgresRebuildTableKeepingLaterDrops(_Migration, _Operation, *pTable, pPreviousTable);
				Statements = fg_PostgresRebuildTableStatements(Table, fg_PostgresCommonColumns(Table, pPreviousTable), _pPreviousSchema, o_ForeignKeys);

				break;
			}
		case ESqlSchemaMigrationOperationType::mc_DropTable: Statements.f_InsertLast(fg_PostgresDropTable(*_Operation.m_pTableName)); break;
		case ESqlSchemaMigrationOperationType::mc_DropColumn: Statements.f_InsertLast(fg_PostgresDropColumn(_Operation)); break;
		case ESqlSchemaMigrationOperationType::mc_UpdateColumnSql: Statements.f_InsertLast(fg_PostgresUpdateColumnSql(_Operation)); break;
		}

		return Statements;
	}

	bool fg_PostgresIndexDefinitionChanged(CSqlTableDescription const *_pPreviousTable, CSqlIndexDescription const &_Index)
	{
		if (!_pPreviousTable)
			return false;

		for (auto const &PreviousIndex : _pPreviousTable->m_Indexes)
		{
			if (PreviousIndex.f_Name() != _Index.f_Name())
				continue;

			if (PreviousIndex.f_IsUnique() != _Index.f_IsUnique() || PreviousIndex.m_Columns.f_GetLen() != _Index.m_Columns.f_GetLen())
				return true;

			for (umint iColumn = 0; iColumn < _Index.m_Columns.f_GetLen(); ++iColumn)
			{
				if (*PreviousIndex.m_Columns[iColumn] != *_Index.m_Columns[iColumn])
					return true;
			}

			return false;
		}

		return false;
	}

	NContainer::TCVector<NStr::CStr> fg_PostgresRemovedIndexes(CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable)
	{
		NContainer::TCVector<NStr::CStr> RemovedIndexes;
		if (!_pPreviousTable)
			return RemovedIndexes;

		for (auto const &PreviousIndex : _pPreviousTable->m_Indexes)
		{
			bool bKept = false;
			for (auto const &Index : _Table.m_Indexes)
				bKept = bKept || Index.f_Name() == PreviousIndex.f_Name();

			if (!bKept)
				RemovedIndexes.f_InsertLast(PreviousIndex.f_Name());
		}

		return RemovedIndexes;
	}

	// Returns the names of the indexes of _Table that _pPreviousTable doesn't declare.
	NContainer::TCVector<NStr::CStr> fg_PostgresAddedIndexes(CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable)
	{
		NContainer::TCVector<NStr::CStr> AddedIndexes;
		for (auto const &Index : _Table.m_Indexes)
		{
			bool bDeclared = false;
			if (_pPreviousTable)
			{
				for (auto const &PreviousIndex : _pPreviousTable->m_Indexes)
					bDeclared = bDeclared || PreviousIndex.f_Name() == Index.f_Name();
			}

			if (!bDeclared)
				AddedIndexes.f_InsertLast(Index.f_Name());
		}

		return AddedIndexes;
	}

	// Adding missing columns and constraints leaves existing definitions in place. Use a migration to change those definitions.
	NException::CExceptionPointer fg_PostgresCheckExistingDefinitionsUnchanged(CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable)
	{
		using namespace NStr;

		if (!_pPreviousTable)
			return {};

		for (auto const &Column : _Table.m_Columns)
		{
			for (auto const &PreviousColumn : _pPreviousTable->m_Columns)
			{
				if (PreviousColumn.f_Name() == Column.f_Name() && fg_PostgresColumnDefinitionSql(PreviousColumn) != fg_PostgresColumnDefinitionSql(Column))
				{
					return DMibErrorDatabaseInstance
						(
							"PostgreSQL column '{}.{}' has a new definition. Rebuild the table in a migration to apply the change"_f << _Table.f_Name() << Column.f_Name()
						)
					;
				}
			}
		}

		for (auto const &Constraint : _Table.m_Constraints)
		{
			for (auto const &PreviousConstraint : _pPreviousTable->m_Constraints)
			{
				if (PreviousConstraint.f_Name() == Constraint.f_Name() && fg_PostgresConstraintDefinitionSql(PreviousConstraint) != fg_PostgresConstraintDefinitionSql(Constraint))
				{
					return DMibErrorDatabaseInstance
						(
							"Changing PostgreSQL constraint '{}' on table '{}' requires a migration that rebuilds the table"_f << Constraint.f_Name() << _Table.f_Name()
						)
					;
				}
			}
		}

		// The server keeps enforcing a constraint that the table no longer declares.
		// A constraint declared under another name with the same definition enforces the same rule.
		for (auto const &PreviousConstraint : _pPreviousTable->m_Constraints)
		{
			bool bDeclared = false;
			for (auto const &Constraint : _Table.m_Constraints)
			{
				CSqlConstraintDescription NamedPreviousConstraint = PreviousConstraint;
				NamedPreviousConstraint.m_pName = Constraint.m_pName;
				if (Constraint.f_Name() == PreviousConstraint.f_Name() || fg_PostgresConstraintDefinitionSql(NamedPreviousConstraint) == fg_PostgresConstraintDefinitionSql(Constraint))
				{
					bDeclared = true;
					break;
				}
			}

			if (!bDeclared)
			{
				return DMibErrorDatabaseInstance
					(
						"PostgreSQL constraint '{}' on table '{}' is no longer declared. Rebuild the table in a migration"_f << PreviousConstraint.f_Name() << _Table.f_Name()
					)
				;
			}
		}

		// Omitting a required column from the declaration leaves it in the database. Inserts that omit the column will fail unless the database
		// supplies a value.
		for (auto const &PreviousColumn : _pPreviousTable->m_Columns)
		{
			bool bRequired
				= !PreviousColumn.f_IsNullable()
				&& fg_PostgresColumnDefaultSql(PreviousColumn).f_IsEmpty()
				&& !fg_IsSet(PreviousColumn.m_Flags, ESqlColumnFlag::mc_AutoIncrement)
				&& !fg_PostgresColumnIsGenerated(PreviousColumn)
			;
			if (!bRequired)
				continue;

			bool bDeclared = false;
			for (auto const &Column : _Table.m_Columns)
				bDeclared = bDeclared || Column.f_Name() == PreviousColumn.f_Name();

			if (!bDeclared)
			{
				return DMibErrorDatabaseInstance
					(
						"PostgreSQL column '{}.{}' requires a value and is no longer declared. Drop the column in a migration"_f << _Table.f_Name() << PreviousColumn.f_Name()
					)
				;
			}
		}

		return {};
	}

	auto fg_PostgresSyncAdditiveSchemaStatements(CSqlSchemaVersionDescription const &_Schema, CSqlSchemaVersionDescription const *_pPreviousSchema)
		-> NConcurrency::TCWrapped<NContainer::TCVector<NStr::CStr>>
	{
		using namespace NStr;

		NContainer::TCVector<NStr::CStr> Statements;

		// Drop removed indexes first so another table can reuse their names. A rebuild or column drop may already have removed them.
		if (_pPreviousSchema)
		{
			for (auto const &Table : _Schema.m_Database.m_Tables)
			{
				for (auto const &IndexName : fg_PostgresRemovedIndexes(Table, fg_PostgresFindTable(*_pPreviousSchema, Table.f_Name())))
				{
					NStr::CStr DropSql;
					{
						NStr::CStr::CAppender Appender(DropSql);
						Appender += "DROP INDEX IF EXISTS ";
						fg_PostgresAppendQuotedIdentifier(Appender, IndexName);
					}
					Statements.f_InsertLast(fg_Move(DropSql));
				}
			}
		}

		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			CSqlTableDescription const *pPreviousTable = _pPreviousSchema ? fg_PostgresFindTable(*_pPreviousSchema, Table.f_Name()) : nullptr;
			if (!pPreviousTable)
			{
				Statements.f_InsertLast(fg_PostgresCreateTable(Table, true, false));
				for (auto const &Index : Table.m_Indexes)
					Statements.f_InsertLast(fg_PostgresCreateIndex(Table, Index, true));

				continue;
			}

			if (auto pException = fg_PostgresCheckExistingDefinitionsUnchanged(Table, pPreviousTable))
				return fg_Move(pException);

			for (auto const &Column : Table.m_Columns)
			{
				bool bColumnExists = false;
				for (auto const &PreviousColumn : pPreviousTable->m_Columns)
				{
					if (PreviousColumn.f_Name() == Column.f_Name())
					{
						bColumnExists = true;
						break;
					}
				}

				if (!bColumnExists)
				{
					if (!Column.f_IsNullable() && fg_PostgresColumnDefaultSql(Column).f_IsEmpty() && !Column.f_IsPrimaryKey() && !fg_PostgresColumnIsGenerated(Column))
						return DMibErrorDatabaseInstance("Cannot add required PostgreSQL column '{}.{}' without a default value"_f << Table.f_Name() << Column.f_Name());

					Statements.f_InsertLast(fg_PostgresAlterTableAddColumn(Table, Column));
				}
			}

			for (auto const &Index : Table.m_Indexes)
			{
				if (fg_PostgresIndexDefinitionChanged(pPreviousTable, Index))
				{
					NStr::CStr DropSql;
					{
						NStr::CStr::CAppender Appender(DropSql);
						Appender += "DROP INDEX IF EXISTS ";
						fg_PostgresAppendQuotedIdentifier(Appender, Index.f_Name());
					}
					Statements.f_InsertLast(fg_Move(DropSql));
					Statements.f_InsertLast(fg_PostgresCreateIndex(Table, Index, false));
				}
				else
					Statements.f_InsertLast(fg_PostgresCreateIndex(Table, Index, true));
			}

			for (auto const &Constraint : Table.m_Constraints)
			{
				if (Constraint.m_Type == ESqlConstraintType::mc_ForeignKey || fg_PostgresTableHasConstraint(pPreviousTable, Constraint.f_Name()))
					continue;

				// An offline scan can classify a CHECK as dropped even if PostgreSQL leaves it in place.
				if (Constraint.m_Type == ESqlConstraintType::mc_Check)
					Statements.f_InsertLast(fg_PostgresDropConstraintIfExistsSql(Table, Constraint));

				if (auto pRenamedConstraint = fg_PostgresRenamedConstraint(Table, pPreviousTable, Constraint))
				{
					Statements.f_InsertLast(fg_PostgresRenameConstraintSql(Table, pRenamedConstraint->f_Name(), Constraint.f_Name()));
					continue;
				}

				Statements.f_InsertLast(fg_PostgresAlterTableAddConstraint(Table, Constraint));
			}
		}

		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			CSqlTableDescription const *pPreviousTable = _pPreviousSchema ? fg_PostgresFindTable(*_pPreviousSchema, Table.f_Name()) : nullptr;
			for (auto const &Constraint : Table.m_Constraints)
			{
				if (Constraint.m_Type != ESqlConstraintType::mc_ForeignKey)
					continue;

				if (fg_PostgresTableHasConstraint(pPreviousTable, Constraint.f_Name()))
					continue;

				if (auto pRenamedConstraint = fg_PostgresRenamedConstraint(Table, pPreviousTable, Constraint))
					Statements.f_InsertLast(fg_PostgresRenameConstraintSql(Table, pRenamedConstraint->f_Name(), Constraint.f_Name()));
				else
					Statements.f_InsertLast(fg_PostgresAlterTableAddConstraint(Table, Constraint));
			}
		}

		return Statements;
	}

	void fg_PostgresAppendStringLiteral(NStr::CStr::CAppender &_Appender, NStr::CStr const &_Value)
	{
		_Appender += "'";
		for (aint iChar = 0; iChar < _Value.f_GetLen(); ++iChar)
		{
			auto Character = _Value.f_GetAt(iChar);
			_Appender += Character;
			if (Character == '\'')
				_Appender += "'";
		}
		_Appender += "'";
	}

	NStr::CStr fg_PostgresResetSerialSequenceSql(NStr::CStr const &_TableName, NStr::CStr const &_ColumnName, NStr::CStr const *_pPreviousTableName)
	{
		// Deleted rows can leave the sequence ahead of the largest copied ID. Preserve that high-water mark. If no positive value exists, leave
		// the sequence uncalled so nextval() returns 1.
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "SELECT setval(pg_get_serial_sequence(quote_ident(";
			fg_PostgresAppendStringLiteral(Appender, _TableName);
			Appender += "), ";
			fg_PostgresAppendStringLiteral(Appender, _ColumnName);
			Appender += "), GREATEST(1, \"malterlib_last_id\"), \"malterlib_last_id\" > 0) FROM (SELECT GREATEST((SELECT COALESCE(MAX(";
			fg_PostgresAppendQuotedIdentifier(Appender, _ColumnName);
			Appender += "), 0) FROM ";
			fg_PostgresAppendQuotedIdentifier(Appender, _TableName);
			Appender += ")";
			if (_pPreviousTableName)
			{
				Appender += ", COALESCE(pg_sequence_last_value(pg_get_serial_sequence(quote_ident(";
				fg_PostgresAppendStringLiteral(Appender, *_pPreviousTableName);
				Appender += "), ";
				fg_PostgresAppendStringLiteral(Appender, _ColumnName);
				Appender += ")::regclass), 0)";
			}
			Appender += ") AS \"malterlib_last_id\") AS \"malterlib_sequence\"";
		}

		return Sql;
	}
}
