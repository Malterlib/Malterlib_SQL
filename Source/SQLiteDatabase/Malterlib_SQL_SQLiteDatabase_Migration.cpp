// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_SQLiteDatabase_Internal.h"

namespace NMib::NSQL::NPrivate
{
	CSqlTableDescription const *fg_SqliteFindTable(CSqlSchemaVersionDescription const &_Schema, NStr::CStr const &_TableName)
	{
		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			if (Table.f_Name() == _TableName)
				return &Table;
		}

		return nullptr;
	}

	CSqlTableDescription *fg_SqliteFindTable(CSqlSchemaVersionDescription &_Schema, NStr::CStr const &_TableName)
	{
		for (auto &Table : _Schema.m_Database.m_Tables)
		{
			if (Table.f_Name() == _TableName)
				return &Table;
		}

		return nullptr;
	}

	// A rebuild before a column rename can remove the old name before its data is copied. The rebuild takes the definition of the name that later table
	// renames give it, so the rename of a column is checked under the name the rebuilt table has when the rename runs.
	NException::CExceptionPointer fg_SqliteValidateRenameAfterRebuild(CSqlSchemaMigrationDescription const &_Migration)
	{
		using namespace NStr;

		for (umint iRebuild = 0; iRebuild < _Migration.m_Operations.f_GetLen(); ++iRebuild)
		{
			auto const &Rebuild = _Migration.m_Operations[iRebuild];
			if (Rebuild.m_Type != ESqlSchemaMigrationOperationType::mc_RebuildTable && Rebuild.m_Type != ESqlSchemaMigrationOperationType::mc_DropColumn)
				continue;

			NStr::CStr const *pTableName = Rebuild.m_pTableName;
			for (umint iRename = iRebuild + 1; iRename < _Migration.m_Operations.f_GetLen(); ++iRename)
			{
				auto const &Rename = _Migration.m_Operations[iRename];
				if (Rename.m_Type == ESqlSchemaMigrationOperationType::mc_RenameTable && NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*Rename.m_pOldName, *pTableName))
					pTableName = Rename.m_pNewName;
				else if (Rename.m_Type == ESqlSchemaMigrationOperationType::mc_DropTable && NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*Rename.m_pTableName, *pTableName))
					break;
				else if (Rename.m_Type == ESqlSchemaMigrationOperationType::mc_RenameColumn && NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*Rename.m_pTableName, *pTableName))
				{
					return DMibErrorDatabaseInstance
						(
							"Migration renames column '{}.{}' after rebuilding (or dropping a column from) its table; order the rename first"_f << *Rename.m_pTableName << *Rename.m_pOldName
						)
					;
				}
			}
		}

		return {};
	}

	// A rebuilt table takes the target definition of the name that later renames give it, since the target can declare another table under its current name.
	// A table that a later operation drops keeps its current name. _Operation belongs to _Migration.
	auto fg_SqliteFindRebuildTarget
		(
			CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaMigrationOperationDescription const &_Operation
			, CSqlSchemaVersionDescription const &_TargetSchema
		)
		-> CSqlTableDescription const *
	{
		NStr::CStr TableName = *_Operation.m_pTableName;
		umint iOperation = umint(&_Operation - _Migration.m_Operations.f_GetArray());
		for (umint iLater = iOperation + 1; iLater < _Migration.m_Operations.f_GetLen(); ++iLater)
		{
			auto const &Later = _Migration.m_Operations[iLater];
			if (Later.m_Type == ESqlSchemaMigrationOperationType::mc_RenameTable && *Later.m_pOldName == TableName)
				TableName = *Later.m_pNewName;
			else if (Later.m_Type == ESqlSchemaMigrationOperationType::mc_DropTable && *Later.m_pTableName == TableName)
				return fg_SqliteFindTable(_TargetSchema, *_Operation.m_pTableName);
		}

		return fg_SqliteFindTable(_TargetSchema, TableName);
	}

	// Returns the columns that the operations after _Operation drop from its table, leaving out the column that _Operation drops itself. Later drops
	// name the table by the name that the table renames between them and _Operation give it. _Operation belongs to _Migration.
	auto fg_SqliteLaterDroppedColumns(CSqlSchemaMigrationDescription const &_Migration, CSqlSchemaMigrationOperationDescription const &_Operation) -> NContainer::TCVector<NStr::CStr const *>
	{
		NContainer::TCVector<NStr::CStr const *> DroppedColumns;
		NStr::CStr const *pTableName = _Operation.m_pTableName;
		umint iOperation = umint(&_Operation - _Migration.m_Operations.f_GetArray());
		for (umint iLater = iOperation + 1; iLater < _Migration.m_Operations.f_GetLen(); ++iLater)
		{
			auto const &Later = _Migration.m_Operations[iLater];
			if (Later.m_Type == ESqlSchemaMigrationOperationType::mc_RenameTable && NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*Later.m_pOldName, *pTableName))
				pTableName = Later.m_pNewName;
			else if (Later.m_Type == ESqlSchemaMigrationOperationType::mc_DropTable && NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*Later.m_pTableName, *pTableName))
				break;

			if (Later.m_Type != ESqlSchemaMigrationOperationType::mc_DropColumn || !NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*Later.m_pTableName, *pTableName))
				continue;

			if (_Operation.m_Type == ESqlSchemaMigrationOperationType::mc_DropColumn && NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*Later.m_pOldName, *_Operation.m_pOldName))
				continue;

			DroppedColumns.f_InsertLast(Later.m_pOldName);
		}

		return DroppedColumns;
	}

	// Keep columns that a later operation drops so intervening operations can still read them.
	// _Operation belongs to _Migration, and _pPlannedTable describes the table immediately before that operation.
	auto fg_SqliteRebuildTableKeepingLaterDrops
		(
			CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaMigrationOperationDescription const &_Operation
			, CSqlTableDescription const &_TargetTable
			, CSqlTableDescription const *_pPlannedTable
		)
		-> CSqlTableDescription
	{
		CSqlTableDescription Table = _TargetTable;
		Table.m_pName = _Operation.m_pTableName;
		if (!_pPlannedTable)
			return Table;

		for (NStr::CStr const *pDroppedColumn : fg_SqliteLaterDroppedColumns(_Migration, _Operation))
		{
			CSqlColumnDescription const *pPlannedColumn = nullptr;
			for (auto const &Column : _pPlannedTable->m_Columns)
			{
				if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), *pDroppedColumn))
				{
					pPlannedColumn = &Column;
					break;
				}
			}

			if (!pPlannedColumn)
				continue;

			bool bDeclaredAgain = false;
			for (auto &Column : Table.m_Columns)
			{
				if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), *pDroppedColumn))
				{
					Column = *pPlannedColumn;
					bDeclaredAgain = true;
					break;
				}
			}

			if (!bDeclaredAgain)
			{
				Table.m_Columns.f_InsertLast(*pPlannedColumn);
				continue;
			}

			// The target's definition of the name and its constraints and indexes belong to the column that replaces the dropped one, so they apply from
			// the drop on. Before it, the stored values can violate them.
			for (umint iConstraint = Table.m_Constraints.f_GetLen(); iConstraint-- > 0;)
			{
				auto const &Constraint = Table.m_Constraints[iConstraint];
				bool bUsesColumn = Constraint.m_Type == ESqlConstraintType::mc_Check && NPrivate::fg_SqlTextMayMentionSqliteColumn(Constraint.f_CheckSql(), *pDroppedColumn);
				for (NStr::CStr const *pColumn : Constraint.m_Columns)
					bUsesColumn = bUsesColumn || (pColumn && NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*pColumn, *pDroppedColumn));

				if (bUsesColumn)
					Table.m_Constraints.f_Remove(iConstraint);
			}

			for (umint iIndex = Table.m_Indexes.f_GetLen(); iIndex-- > 0;)
			{
				bool bUsesColumn = false;
				for (NStr::CStr const *pColumn : Table.m_Indexes[iIndex].m_Columns)
					bUsesColumn = bUsesColumn || (pColumn && NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*pColumn, *pDroppedColumn));

				if (bUsesColumn)
					Table.m_Indexes.f_Remove(iIndex);
			}
		}

		return Table;
	}

	void fg_SqliteRenameColumnReference(NContainer::TCVector<NStr::CStr const *> &_Columns, NStr::CStr const *_pOldName, NStr::CStr const *_pNewName)
	{
		for (auto &pColumn : _Columns)
		{
			if (*pColumn == *_pOldName)
				pColumn = _pNewName;
		}
	}

	// Operations name tables and columns with the spelling of the schema they upgrade, so the planned schema matches them exactly. Another ASCII case,
	// which SQLite accepts, leaves the old name in the planned schema, and the additive pass then refuses a required column it no longer finds.
	// _bDroppedColumnLive tells that the column that a column drop names was live before the drop, also when the planned table leaves it out, so the
	// drop rebuilt the table.
	void fg_SqliteApplyMigrationOperationToPlannedSchema
		(
			CSqlSchemaVersionDescription &_Schema
			, CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaMigrationOperationDescription const &_Operation
			, CSqlSchemaVersionDescription const &_TargetSchema
			, CSqlitePlannedSchemaStorage &o_Storage
			, bool _bDroppedColumnLive
		)
	{
		switch (_Operation.m_Type)
		{
		case ESqlSchemaMigrationOperationType::mc_RenameTable:
			if (CSqlTableDescription *pTable = fg_SqliteFindTable(_Schema, *_Operation.m_pOldName))
				pTable->m_pName = _Operation.m_pNewName;

			// SQLite retargets child foreign keys on rename. The additive pass needs to compare against the resulting references.
			for (auto &Table : _Schema.m_Database.m_Tables)
			{
				for (auto &Constraint : Table.m_Constraints)
				{
					if (Constraint.m_Type == ESqlConstraintType::mc_ForeignKey && Constraint.f_ReferencedTable() == *_Operation.m_pOldName)
						Constraint.m_pReferencedTable = _Operation.m_pNewName;
				}
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_RenameColumn:
			if (CSqlTableDescription *pTable = fg_SqliteFindTable(_Schema, *_Operation.m_pTableName))
			{
				for (auto &Column : pTable->m_Columns)
				{
					if (Column.f_Name() == *_Operation.m_pOldName)
					{
						Column.m_pName = _Operation.m_pNewName;
						break;
					}
				}

				for (auto &Index : pTable->m_Indexes)
					fg_SqliteRenameColumnReference(Index.m_Columns, _Operation.m_pOldName, _Operation.m_pNewName);

				for (auto &Constraint : pTable->m_Constraints)
					fg_SqliteRenameColumnReference(Constraint.m_Columns, _Operation.m_pOldName, _Operation.m_pNewName);

				// SQLite rewrites CHECK and generated expressions when it renames a referenced column.
				for (auto &Constraint : pTable->m_Constraints)
				{
					if (Constraint.m_Type != ESqlConstraintType::mc_Check || !Constraint.m_pCheckSql)
						continue;

					NStr::CStr Renamed = NPrivate::fg_SqlTextRenameSqliteIdentifier(*Constraint.m_pCheckSql, *_Operation.m_pOldName, *_Operation.m_pNewName);
					if (Renamed == *Constraint.m_pCheckSql)
						continue;

					Constraint.m_pCheckSql = o_Storage.m_Strings.f_InsertLast(NStorage::TCUniquePointer<NStr::CStr>(fg_Construct(fg_Move(Renamed)))).f_Get();
				}

				for (auto &Column : pTable->m_Columns)
				{
					CNonPortableColumnOptions const *pOptions = Column.f_NonPortableOptions(NStr::gc_Str<"sqlite">.m_Str);
					if (!pOptions || pOptions->m_pGeneratedSql->f_IsEmpty())
						continue;

					NStr::CStr Renamed = NPrivate::fg_SqlTextRenameSqliteIdentifier(*pOptions->m_pGeneratedSql, *_Operation.m_pOldName, *_Operation.m_pNewName);
					if (Renamed == *pOptions->m_pGeneratedSql)
						continue;

					auto &pGeneratedSql = o_Storage.m_Strings.f_InsertLast(NStorage::TCUniquePointer<NStr::CStr>(fg_Construct(fg_Move(Renamed))));
					auto &pOptionsCopy = o_Storage.m_Options.f_InsertLast(NStorage::TCUniquePointer<NContainer::TCVector<CNonPortableColumnOptions>>(fg_Construct()));
					for (umint iOption = 0; iOption < Column.m_nNonPortableOptions; ++iOption)
					{
						CNonPortableColumnOptions Option = Column.m_pNonPortableOptions[iOption];
						if (&Column.m_pNonPortableOptions[iOption] == pOptions)
							Option.m_pGeneratedSql = pGeneratedSql.f_Get();
						pOptionsCopy->f_InsertLast(Option);
					}

					Column.m_pNonPortableOptions = pOptionsCopy->f_GetArray();
				}
			}

			// SQLite rewrites foreign keys that reference a renamed column.
			for (auto &Table : _Schema.m_Database.m_Tables)
			{
				for (auto &Constraint : Table.m_Constraints)
				{
					if (Constraint.m_Type == ESqlConstraintType::mc_ForeignKey && Constraint.f_ReferencedTable() == *_Operation.m_pTableName)
						fg_SqliteRenameColumnReference(Constraint.m_ReferencedColumns, _Operation.m_pOldName, _Operation.m_pNewName);
				}
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_DropTable:
			for (umint iTable = 0; iTable < _Schema.m_Database.m_Tables.f_GetLen(); ++iTable)
			{
				if (_Schema.m_Database.m_Tables[iTable].f_Name() == *_Operation.m_pTableName)
				{
					_Schema.m_Database.m_Tables.f_Remove(iTable);
					break;
				}
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_DropColumn:
			if (CSqlTableDescription *pPlanned = fg_SqliteFindTable(_Schema, *_Operation.m_pTableName))
			{
				bool bHasColumn = false;
				for (auto const &Column : pPlanned->m_Columns)
				{
					if (Column.f_Name() == *_Operation.m_pOldName)
					{
						bHasColumn = true;
						break;
					}
				}

				// The column drop rebuilds to the target schema. The additive pass must recognize the columns already created.
				if (bHasColumn || _bDroppedColumnLive)
				{
					if (CSqlTableDescription const *pTarget = fg_SqliteFindRebuildTarget(_Migration, _Operation, _TargetSchema))
						*pPlanned = fg_SqliteRebuildTableKeepingLaterDrops(_Migration, _Operation, *pTarget, pPlanned);
					else
					{
						for (umint iColumn = 0; iColumn < pPlanned->m_Columns.f_GetLen(); ++iColumn)
						{
							if (pPlanned->m_Columns[iColumn].f_Name() == *_Operation.m_pOldName)
							{
								pPlanned->m_Columns.f_Remove(iColumn);
								break;
							}
						}
					}
				}
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_RebuildTable:
			// The additive pass must see the rebuild's columns and constraints or it will add them twice.
			if (CSqlTableDescription const *pTarget = fg_SqliteFindRebuildTarget(_Migration, _Operation, _TargetSchema))
			{
				if (CSqlTableDescription *pPlanned = fg_SqliteFindTable(_Schema, *_Operation.m_pTableName))
					*pPlanned = fg_SqliteRebuildTableKeepingLaterDrops(_Migration, _Operation, *pTarget, pPlanned);
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_UpdateColumnSql: break;
		}
	}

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

	// SQLite cannot alter most column and constraint definitions in place, so those changes require a rebuild. _bWithoutRowid tells that the live
	// table is a WITHOUT ROWID table, which adoption keeps, so its INTEGER PRIMARY KEY doesn't fill itself.
	auto fg_SqliteTableNeedsRebuild(CSqlTableDescription const &_Table, CSqlSchemaVersionDescription const *_pPreviousSchema, bool _bWithoutRowid) -> NConcurrency::TCWrapped<bool>
	{
		using namespace NStr;

		if (!_pPreviousSchema)
			co_return false;

		// A table first declared in a later version has no recorded definition and needs the same adoption checks.
		CSqlTableDescription const *pPreviousTable = fg_SqliteFindTable(*_pPreviousSchema, _Table.f_Name());
		if (!pPreviousTable)
			co_return true;

		// The checks below the early returns are for a table that keeps its definition. A rebuild recreates the table from its declaration, as a
		// fresh database at this version has it, and checks the columns it would drop before copying.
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

		// SQLite keeps enforcing a constraint that the table no longer declares, so leaving one out needs a migration that rebuilds the table.
		// A constraint declared under another name with the same definition enforces the same rule.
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
						"SQLite constraint '{}' of table '{}' is no longer declared, which needs a migration that rebuilds the table"_f << PreviousConstraint.f_Name() << _Table.f_Name()
					)
				;
			}
		}

		// SQLite keeps a column that the table no longer declares, and a required one would make every insert of the declared columns fail.
		// Only an INTEGER PRIMARY KEY of a rowid table fills itself, since it aliases the rowid. A unique column with a constant default takes only one
		// row that leaves it out, so a schema that leaves out such a column drops it with a migration.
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
						"SQLite column '{}.{}' requires a value and is no longer declared, which needs a migration that drops it"_f << _Table.f_Name() << PreviousColumn.f_Name()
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

				// SQLite uses ASCII-only case folding, so a change of case keeps the column's identity. The rebuild converts stored values to a
				// changed type, as an explicit rebuild does, so a schema version that changes a type accepts the conversion, such as large int64 values rounded in fp64.
				// Every integer type is INTEGER in SQLite, so a version that narrows an integer field relies on the stored values fitting the new range; a value
				// outside it fails when a typed read decodes it. A REAL value with a fraction stays REAL in an INTEGER column and fails the typed read the same way,
				// so a version that changes such a column to an integer type converts the values with an update before the rebuild.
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

			// Match names with SQLite's ASCII-only case folding so the copy recognizes the same columns as INSERT ... SELECT.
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

		// On a populated table, ADD COLUMN also rejects nonconstant defaults such as CURRENT_TIMESTAMP. Declared defaults don't start with a comment, which would hide
		// CURRENT_ here and fail the upgrade with a rollback.
		NStr::CStr const &DefaultSql = fg_SqliteColumnDefaultSql(_Column);
		NStr::CStr TrimmedDefaultSql = DefaultSql.f_Trim();
		if (!TrimmedDefaultSql.f_IsEmpty() && (TrimmedDefaultSql[0] == '(' || TrimmedDefaultSql.f_FindNoCase("CURRENT_") == 0))
			return true;

		return false;
	}

	// Returns the column that the declaration of _Table makes its INTEGER PRIMARY KEY, which aliases the rowid of a rowid table, or null.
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
		// A copied INTEGER PRIMARY KEY already supplies the new table's rowid, so the insert does not need a separate rowid value. When the old key did
		// not alias the rowid, as in an adopted INT PRIMARY KEY table, the rowids become the keys. fg_SqliteRebuildTable then refuses the rebuild while
		// views or triggers use the table, and other data must not store the rowids of a table with a key.
		// A dropped column that the replacement declares again starts over like any dropped column, so copied rowids must not refill it as the key.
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

	// _pDroppedColumn names the column that a migration drops, which the copy leaves out as fg_SqliteRebuildTable does.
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

		// Tables created from the schema have rowids.
		ch8 const *pCopiedRowid = nullptr;
		if (_pPreviousTable)
		{
			NContainer::TCVector<NStr::CStr> OldColumns;
			for (auto const &Column : _pPreviousTable->m_Columns)
				OldColumns.f_InsertLast(Column.f_Name());

			pCopiedRowid = fg_SqliteRebuildCopiedRowid(_Table, ExistingColumns, OldColumns, _pDroppedColumn);
		}

		// The plan works from declarations, so it leaves out the live columns that fg_SqliteLiveColumnsKeptUntilDrop keeps until their drop.
		co_return co_await fg_SqliteRebuildTableStatements(_Table, ExistingColumns, {}, pCopiedRowid, ESqliteTableOption::mc_None);
	}

	auto fg_SqliteMigrationOperationStatements
		(
			CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaMigrationOperationDescription const &_Operation
			, CSqlSchemaVersionDescription const &_TargetSchema
			, CSqlSchemaVersionDescription const *_pPreviousSchema
		)
		-> NConcurrency::TCWrapped<NContainer::TCVector<NStr::CStr>>
	{
		using namespace NStr;

		NContainer::TCVector<NStr::CStr> Statements;
		switch (_Operation.m_Type)
		{
		case ESqlSchemaMigrationOperationType::mc_RenameTable: Statements.f_InsertLast(fg_SqliteRenameTable(_Operation)); break;
		case ESqlSchemaMigrationOperationType::mc_RenameColumn: Statements.f_InsertLast(fg_SqliteRenameColumn(_Operation)); break;
		case ESqlSchemaMigrationOperationType::mc_RebuildTable:
			{
				auto pTable = fg_SqliteFindRebuildTarget(_Migration, _Operation, _TargetSchema);
				if (!pTable)
					co_return DMibErrorDatabaseInstance("Cannot rebuild SQLite table that is not present in target schema: {}"_f << *_Operation.m_pTableName);

				CSqlTableDescription const *pPreviousTable = _pPreviousSchema ? fg_SqliteFindTable(*_pPreviousSchema, *_Operation.m_pTableName) : nullptr;
				Statements = co_await fg_SqliteRebuildTableStatementsFromPrevious
					(
						fg_SqliteRebuildTableKeepingLaterDrops(_Migration, _Operation, *pTable, pPreviousTable)
						, pPreviousTable
						, nullptr
					)
				;

				break;
			}
		case ESqlSchemaMigrationOperationType::mc_DropTable: Statements.f_InsertLast(fg_SqliteDropTableSql(*_Operation.m_pTableName)); break;
		case ESqlSchemaMigrationOperationType::mc_DropColumn:
			{
				auto pTable = fg_SqliteFindRebuildTarget(_Migration, _Operation, _TargetSchema);
				if (!pTable)
					co_return DMibErrorDatabaseInstance("Cannot drop SQLite column from table that is not present in target schema: {}"_f << *_Operation.m_pTableName);

				CSqlTableDescription const *pPreviousTable = _pPreviousSchema ? fg_SqliteFindTable(*_pPreviousSchema, *_Operation.m_pTableName) : nullptr;
				if (pPreviousTable)
				{
					// The rebuild can drop every column absent from the target.
					auto DroppedColumns = fg_SqliteLaterDroppedColumns(_Migration, _Operation);
					DroppedColumns.f_InsertLast(_Operation.m_pOldName);
					for (auto const &PreviousColumn : pPreviousTable->m_Columns)
					{
						bool bKept = false;
						for (NStr::CStr const *pDroppedColumn : DroppedColumns)
							bKept = bKept || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*pDroppedColumn, PreviousColumn.f_Name());
						for (auto const &Column : pTable->m_Columns)
						{
							if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), PreviousColumn.f_Name()))
								bKept = true;
						}

						if (!bKept)
						{
							co_return DMibErrorDatabaseInstance
								(
									"SQLite table '{}' has column '{}' that the schema does not declare; rebuilding the table would drop it, so drop it with a migration"_f
									<< *_Operation.m_pTableName
									<< PreviousColumn.f_Name()
								)
							;
						}
					}
				}

				Statements = co_await fg_SqliteRebuildTableStatementsFromPrevious
					(
						fg_SqliteRebuildTableKeepingLaterDrops(_Migration, _Operation, *pTable, pPreviousTable)
						, pPreviousTable
						, _Operation.m_pOldName
					)
				;

				break;
			}
		case ESqlSchemaMigrationOperationType::mc_UpdateColumnSql: Statements.f_InsertLast(fg_SqliteUpdateColumnSql(_Operation)); break;
		}

		co_return fg_Move(Statements);
	}

	bool fg_SqliteIndexDefinitionChanged(CSqlTableDescription const *_pPreviousTable, CSqlIndexDescription const &_Index)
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

	NContainer::TCVector<NStr::CStr> fg_SqliteRemovedIndexes(CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable)
	{
		NContainer::TCVector<NStr::CStr> RemovedIndexes;
		if (!_pPreviousTable)
			return RemovedIndexes;

		for (auto const &PreviousIndex : _pPreviousTable->m_Indexes)
		{
			bool bKept = false;
			for (auto const &Index : _Table.m_Indexes)
				bKept = bKept || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Index.f_Name(), PreviousIndex.f_Name());

			if (!bKept)
				RemovedIndexes.f_InsertLast(PreviousIndex.f_Name());
		}

		return RemovedIndexes;
	}

	auto fg_SqliteSyncAdditiveSchemaStatements(CSqlSchemaVersionDescription const &_Schema, CSqlSchemaVersionDescription const *_pPreviousSchema)
		-> NConcurrency::TCWrapped<NContainer::TCVector<NStr::CStr>>
	{
		using namespace NStr;

		NContainer::TCVector<NStr::CStr> Statements;

		// Drop removed indexes first so another table can reuse their names. A rebuild may already have removed them.
		if (_pPreviousSchema)
		{
			for (auto const &Table : _Schema.m_Database.m_Tables)
			{
				for (auto const &IndexName : fg_SqliteRemovedIndexes(Table, fg_SqliteFindTable(*_pPreviousSchema, Table.f_Name())))
				{
					NStr::CStr DropSql;
					{
						NStr::CStr::CAppender Appender(DropSql);
						Appender += "DROP INDEX IF EXISTS ";
						fg_SqliteAppendQuotedIdentifier(Appender, IndexName);
					}
					Statements.f_InsertLast(fg_Move(DropSql));
				}
			}
		}

		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			CSqlTableDescription const *pPreviousTable = _pPreviousSchema ? fg_SqliteFindTable(*_pPreviousSchema, Table.f_Name()) : nullptr;
			if (!pPreviousTable)
			{
				Statements.f_InsertLast(co_await fg_SqliteCreateTable(Table, true));
				for (auto const &Index : Table.m_Indexes)
					Statements.f_InsertLast(fg_SqliteCreateIndex(Table, Index, true));

				continue;
			}

			// The plan describes the tables that the schema creates, which have rowids.
			bool bRebuild = co_await fg_SqliteTableNeedsRebuild(Table, _pPreviousSchema, false);
			NContainer::TCVector<CSqlColumnDescription const *> NewColumns;
			for (auto const &Column : Table.m_Columns)
			{
				bool bColumnExists = false;
				for (auto const &PreviousColumn : pPreviousTable->m_Columns)
				{
					if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(PreviousColumn.f_Name(), Column.f_Name()))
					{
						bColumnExists = true;
						break;
					}
				}

				if (bColumnExists)
					continue;

				if (!Column.f_IsNullable() && fg_SqliteColumnDefaultSql(Column).f_IsEmpty() && !Column.f_IsPrimaryKey() && !fg_SqliteColumnIsGenerated(Column))
					co_return DMibErrorDatabaseInstance("Cannot add required SQLite column '{}.{}' without a default value"_f << Table.f_Name() << Column.f_Name());

				if (fg_SqliteColumnNeedsRebuildToAdd(Column))
					bRebuild = true;

				NewColumns.f_InsertLast(&Column);
			}

			if (bRebuild)
			{
				// An implicit rebuild must keep columns owned by the previous schema.
				for (auto const &PreviousColumn : pPreviousTable->m_Columns)
				{
					bool bKept = false;
					for (auto const &Column : Table.m_Columns)
					{
						if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), PreviousColumn.f_Name()))
							bKept = true;
					}

					if (!bKept)
					{
						co_return DMibErrorDatabaseInstance
							(
								"SQLite table '{}' has column '{}' that the schema does not declare; rebuilding the table would drop it, so drop it with a migration"_f
								<< Table.f_Name()
								<< PreviousColumn.f_Name()
							)
						;
					}
				}

				for (auto &Statement : co_await fg_SqliteRebuildTableStatementsFromPrevious(Table, pPreviousTable, nullptr))
					Statements.f_InsertLast(fg_Move(Statement));
			}
			else
			{
				for (auto const *pColumn : NewColumns)
					Statements.f_InsertLast(co_await fg_SqliteAlterTableAddColumn(Table, *pColumn));
			}

			for (auto const &Index : Table.m_Indexes)
			{
				if (!bRebuild && fg_SqliteIndexDefinitionChanged(pPreviousTable, Index))
				{
					NStr::CStr DropSql;
					{
						NStr::CStr::CAppender Appender(DropSql);
						// Use IF EXISTS because an earlier column drop can rebuild the table without its indexes.
						Appender += "DROP INDEX IF EXISTS ";
						fg_SqliteAppendQuotedIdentifier(Appender, Index.f_Name());
					}
					Statements.f_InsertLast(fg_Move(DropSql));
					Statements.f_InsertLast(fg_SqliteCreateIndex(Table, Index, false));
				}
				else
					Statements.f_InsertLast(fg_SqliteCreateIndex(Table, Index, true));
			}
		}

		co_return fg_Move(Statements);
	}

	// Execute the statements in one transaction so rollback undoes the scratch rename.
	// Disable foreign_keys before BEGIN so legacy_alter_table can keep child references pointing to the original name during the rename.
	// _pCopiedRowid names a rowid alias that neither table shadows. A null pointer omits a separate rowid copy.
	// The replacement keeps the old table's _Options, and has the columns of _KeptColumns after those of _Table. _ExistingColumns lists the copied columns.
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
				// Column definitions come before the table constraints.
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
				// OR ABORT overrides the table's conflict clauses so IGNORE or REPLACE cannot silently discard a source row during the copy.
				// A declared INTEGER PRIMARY KEY assigns a key to a copied NULL, so an adopted or migrated table must not store NULL in that column.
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
					// WITHOUT ROWID leaves no rowid to insert. Use a column default to preserve each source row, with the expression evaluated per row.
					// Without a default, the copy uses NULL, which the required primary key rejects for a nonempty table.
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
			// The copied rows only advance the sequence to the highest surviving ID. Keep the old high-water mark to avoid reusing deleted IDs.
			// sqlite_sequence has no unique key on name, so it cannot be upserted by name. An AUTOINCREMENT table in temp, such as the adoption check's,
			// leaves a temp.sqlite_sequence that an unqualified name would resolve to.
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

	// _Columns uses a byte-length prefix for each comma-separated name, preserving names that contain commas. Returns false when _Columns is malformed.
	bool fg_SqliteDecodeColumnList(NStr::CStr const &_Columns, NContainer::TCVector<NStr::CStr> &o_Names)
	{
		ch8 const *pChar = _Columns.f_GetStr();
		while (*pChar)
		{
			umint Length = 0;
			while (*pChar >= '0' && *pChar <= '9')
				Length = Length * 10 + umint(*pChar++ - '0');
			if (*pChar != ':')
				return false;
			++pChar;

			o_Names.f_InsertLast(NStr::CStr(pChar, aint(Length)));
			pChar += Length;
			if (*pChar == ',')
				++pChar;
		}

		return true;
	}

	// _Columns is a list that fg_SqliteDecodeColumnList decodes. _pDroppedColumn names a column that the rebuild removes even when _Table declares a new
	// column of that name.
	bool fg_SqliteTableHasAllColumns(CSqlTableDescription const &_Table, NStr::CStr const &_Columns, NStr::CStr const *_pDroppedColumn)
	{
		NContainer::TCVector<NStr::CStr> Names;
		if (!fg_SqliteDecodeColumnList(_Columns, Names))
			return false;

		for (auto const &Name : Names)
		{
			if (_pDroppedColumn && NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*_pDroppedColumn, Name))
				return false;

			bool bFound = false;
			for (auto const &Column : _Table.m_Columns)
			{
				if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), Name))
					bFound = true;
			}

			if (!bFound)
				return false;
		}

		return true;
	}

	// _Views holds the name and SQL of each view. A view can read a table through SELECT * on an intermediate view, so a view that names a dependent view
	// depends on the table too. o_DependencyNames receives the table name followed by the names of the dependent views.
	auto fg_SqliteViewsReadingTable(CSqlRawResult const &_Views, NStr::CStr const &_TableName, NContainer::TCVector<NStr::CStr> &o_DependencyNames) -> NContainer::TCVector<bool>
	{
		o_DependencyNames.f_InsertLast(_TableName);
		NContainer::TCVector<bool> ViewDepends;
		ViewDepends.f_SetLen(_Views.m_Rows.f_GetLen());
		for (auto &bDepends : ViewDepends)
			bDepends = false;

		for (bool bAdded = true; bAdded;)
		{
			bAdded = false;
			for (umint iView = 0; iView < _Views.m_Rows.f_GetLen(); ++iView)
			{
				if (ViewDepends[iView])
					continue;

				NStr::CStr const &ViewSql = _Views.m_Rows[iView].m_Values[1].f_GetAsType<NStr::CStr>();
				for (auto const &DependencyName : o_DependencyNames)
				{
					if (NPrivate::fg_SqlTextHasIdentifierToken(ViewSql, DependencyName))
					{
						ViewDepends[iView] = true;
						break;
					}
				}

				if (ViewDepends[iView])
				{
					o_DependencyNames.f_InsertLast(_Views.m_Rows[iView].m_Values[0].f_GetAsType<NStr::CStr>());
					bAdded = true;
				}
			}
		}

		return ViewDepends;
	}

	// _pPreviousTable is null if no previous version declares the table. _pDroppedColumn names the column that a migration drops, which the copy
	// leaves out, so a column of the same name that _Table declares takes its default as the column PostgreSQL adds after the drop does. _TargetSchema
	// is the schema version being applied. The replacement also has the columns of _KeptColumns, which _Table doesn't describe.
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
			// SQLite computes generated columns and rejects explicit values for them in the copy.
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

		// For rowid tables, a copied column that serves as the replacement's INTEGER PRIMARY KEY supplies its rowids.
		// Without a copied key, preserving the old rowids requires an alias neither table shadows. If all aliases are shadowed, the rebuild can assign new rowids.
		// Keep WITHOUT ROWID and STRICT so the rebuild preserves key generation and type enforcement.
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

		// Without copied rowids, the rowids of a rowid table stay the same only when the replacement's INTEGER PRIMARY KEY is copied from the live one.
		// The live key aliases the rowid only when SQLite gives it no index of its own: a type other than exactly INTEGER, or a column constraint
		// PRIMARY KEY DESC, makes it an ordinary key with an index of origin 'pk'.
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

		// The declared indexes come back in the additive pass, after the remaining operations. A kept trigger that names one of them with INDEXED BY and
		// that a later operation fires fails with no such index, which rolls the migration back; untracked objects get no further support.
		for (auto const &Sql : KeptObjects.m_DependentSql)
			co_await _Database.f_Execute(Sql);

		co_return {};
	}

	NConcurrency::TCWrapped<void> fg_SqliteDropTable(CSQLiteDatabaseHandle &_Database, NStr::CStr const &_TableName)
	{
		if (co_await _Database.f_HasTable(_TableName))
			co_return _Database.f_Execute(fg_SqliteDropTableSql(_TableName));

		co_return {};
	}

	NConcurrency::TCWrapped<void> fg_SqliteUpdateColumnSql(CSQLiteDatabaseHandle &_Database, CSqlSchemaMigrationOperationDescription const &_Operation)
	{
		using namespace NStr;

		if (!co_await _Database.f_HasTable(*_Operation.m_pTableName))
			co_return {};

		// The additive pass runs after migration operations, so a backfill can use only a column that already exists.
		if (!co_await _Database.f_HasColumn(*_Operation.m_pTableName, *_Operation.m_pNewName))
		{
			co_return DMibErrorDatabaseInstance
				(
					"Cannot update column '{}.{}' before it exists; add the column in an earlier schema version"_f << *_Operation.m_pTableName << *_Operation.m_pNewName
				)
			;
		}

		co_return _Database.f_Execute(fg_SqliteUpdateColumnSql(_Operation));
	}

	// A rebuild would discard data in live columns absent from the replacement, including columns added outside version tracking.
	// _DroppedColumns lists the columns that the migration drops in the operation that rebuilds or after it, which fg_SqliteLiveColumnsKeptUntilDrop
	// keeps until their drop, and _pRemovableTable authorizes dropping columns tracked just before an explicit rebuild.
	auto fg_SqliteCheckNoUndeclaredColumns
		(
			CSQLiteDatabaseHandle &_Database
			, CSqlTableDescription const &_Table
			, NContainer::TCVector<NStr::CStr const *> const &_DroppedColumns
			, CSqlTableDescription const *_pRemovableTable
		)
		-> NConcurrency::TCWrapped<NException::CExceptionPointer>
	{
		using namespace NStr;

		auto fDeclares = [&](NStr::CStr const &_ColumnName)
			{
				for (auto const &Column : _Table.m_Columns)
				{
					if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), _ColumnName))
						return true;
				}

				if (_pRemovableTable)
				{
					for (auto const &Column : _pRemovableTable->m_Columns)
					{
						if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), _ColumnName))
							return true;
					}
				}

				for (NStr::CStr const *pDroppedColumn : _DroppedColumns)
				{
					if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*pDroppedColumn, _ColumnName))
						return true;
				}

				return false;
			}
		;

		auto LiveColumns = co_await _Database.f_ColumnNames(_Table.f_Name());
		for (auto const &LiveColumn : LiveColumns)
		{
			if (!fDeclares(LiveColumn))
			{
				co_return DMibErrorDatabaseInstance
					(
						"SQLite table '{}' has column '{}' that the schema does not declare; rebuilding the table would drop it, so drop it with a migration"_f
						<< _Table.f_Name()
						<< LiveColumn
					)
				;
			}
		}

		co_return {};
	}

	// _PlannedSchema describes the tables immediately before _Operation.
	auto fg_SqliteApplyMigrationOperation
		(
			CSQLiteDatabaseHandle &_Database
			, CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaMigrationOperationDescription const &_Operation
			, CSqlSchemaVersionDescription const &_TargetSchema
			, CSqlSchemaVersionDescription const &_PlannedSchema
		)
		-> NConcurrency::TCWrapped<void>
	{
		using namespace NStr;

		switch (_Operation.m_Type)
		{
		case ESqlSchemaMigrationOperationType::mc_RenameTable:
			if (co_await _Database.f_HasTable(*_Operation.m_pOldName))
			{
				// When only ASCII case changes, SQLite resolves the target name to the source table.
				if (!NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*_Operation.m_pOldName, *_Operation.m_pNewName) && co_await _Database.f_HasTable(*_Operation.m_pNewName))
					co_return DMibErrorDatabaseInstance("Cannot rename SQLite table '{}' to '{}': both tables exist"_f << *_Operation.m_pOldName << *_Operation.m_pNewName);

				// The rename checks every view and fails while one reads a table that the migration dropped, which rolls back the migration. PostgreSQL
				// refuses to drop a table that a view reads at all, so a migration that replaces such a table needs the view dropped before f_ApplySchema.
				for (auto const &Sql : fg_SqliteRenameTable(_Operation))
					co_await _Database.f_Execute(Sql);

				co_return {};
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_RenameColumn:
			if (co_await _Database.f_HasColumn(*_Operation.m_pTableName, *_Operation.m_pOldName))
			{
				if
				(
					!NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*_Operation.m_pOldName, *_Operation.m_pNewName)
					&& co_await _Database.f_HasColumn(*_Operation.m_pTableName, *_Operation.m_pNewName)
				)
				{
					co_return DMibErrorDatabaseInstance
						(
							"Cannot rename SQLite column '{}.{}' to '{}': both columns exist"_f << *_Operation.m_pTableName << *_Operation.m_pOldName << *_Operation.m_pNewName
						)
					;
				}

				co_return _Database.f_Execute(fg_SqliteRenameColumn(_Operation));
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_RebuildTable:
			{
				auto pTable = fg_SqliteFindRebuildTarget(_Migration, _Operation, _TargetSchema);
				if (!pTable)
					co_return DMibErrorDatabaseInstance("Cannot rebuild SQLite table that is not present in target schema: {}"_f << *_Operation.m_pTableName);

				if (!co_await _Database.f_HasTable(*_Operation.m_pTableName))
					co_return {};

				CSqlTableDescription const *pPlannedTable = fg_SqliteFindTable(_PlannedSchema, *_Operation.m_pTableName);
				CSqlTableDescription Table = fg_SqliteRebuildTableKeepingLaterDrops(_Migration, _Operation, *pTable, pPlannedTable);

				if (auto pException = co_await fg_SqliteCheckNoUndeclaredColumns(_Database, Table, fg_SqliteLaterDroppedColumns(_Migration, _Operation), pPlannedTable))
					co_return fg_Move(pException);

				// A live table that the previous version doesn't declare is adopted by the rebuild.
				if (!pPlannedTable)
				{
					if (auto pException = co_await fg_SqliteCheckNoUndeclaredConstraints(_Database, Table))
						co_return fg_Move(pException);
				}

				auto KeptColumns = co_await fg_SqliteLiveColumnsKeptUntilDrop(_Database, _Migration, _Operation, Table);
				co_return fg_SqliteRebuildTable(_Database, Table, pPlannedTable, nullptr, _TargetSchema, KeptColumns);
			}
		case ESqlSchemaMigrationOperationType::mc_DropTable: co_return fg_SqliteDropTable(_Database, *_Operation.m_pTableName);
		case ESqlSchemaMigrationOperationType::mc_DropColumn:
			{
				auto pTable = fg_SqliteFindRebuildTarget(_Migration, _Operation, _TargetSchema);
				if (!pTable)
					co_return DMibErrorDatabaseInstance("Cannot drop SQLite column from table that is not present in target schema: {}"_f << *_Operation.m_pTableName);

				if (co_await _Database.f_HasColumn(*_Operation.m_pTableName, *_Operation.m_pOldName))
				{
					// The drop rebuilds the table to the target schema, so a backfill that the target's constraints need must come before the drop in the migration.
					CSqlTableDescription const *pPlannedTable = fg_SqliteFindTable(_PlannedSchema, *_Operation.m_pTableName);
					CSqlTableDescription Table = fg_SqliteRebuildTableKeepingLaterDrops(_Migration, _Operation, *pTable, pPlannedTable);

					// The rebuild can discard every live column absent from the target.
					auto DroppedColumns = fg_SqliteLaterDroppedColumns(_Migration, _Operation);
					DroppedColumns.f_InsertLast(_Operation.m_pOldName);
					if (auto pException = co_await fg_SqliteCheckNoUndeclaredColumns(_Database, Table, DroppedColumns, nullptr))
						co_return fg_Move(pException);

					// A live table that the previous version doesn't declare is adopted by the rebuild.
					if (!pPlannedTable)
					{
						if (auto pException = co_await fg_SqliteCheckNoUndeclaredConstraints(_Database, Table))
							co_return fg_Move(pException);
					}

					auto KeptColumns = co_await fg_SqliteLiveColumnsKeptUntilDrop(_Database, _Migration, _Operation, Table);
					co_return fg_SqliteRebuildTable(_Database, Table, pPlannedTable, _Operation.m_pOldName, _TargetSchema, KeptColumns);
				}

				break;
			}
		case ESqlSchemaMigrationOperationType::mc_UpdateColumnSql: co_return fg_SqliteUpdateColumnSql(_Database, _Operation);
		}

		co_return {};
	}

	// Update o_PlannedSchema after each operation so the additive pass compares against the resulting schema. o_DroppedTables receives the tables that the
	// operations drop.
	auto fg_SqliteApplyMigrationOperations
		(
			CSQLiteDatabaseHandle &_Database
			, CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaVersionDescription const &_TargetSchema
			, CSqlSchemaVersionDescription &o_PlannedSchema
			, CSqlitePlannedSchemaStorage &o_PlannedSchemaStorage
			, NContainer::TCVector<CSqliteDroppedTable> &o_DroppedTables
		)
		-> NConcurrency::TCWrapped<void>
	{
		if (auto pException = fg_SqliteValidateRenameAfterRebuild(_Migration))
			co_return fg_Move(pException);

		for (auto const &Operation : _Migration.m_Operations)
		{
			if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_DropTable)
			{
				CSqliteDroppedTable DroppedTable{.m_Name = *Operation.m_pTableName, .m_ReferencedName = *Operation.m_pTableName};
				if (co_await _Database.f_HasTable(*Operation.m_pTableName))
					DroppedTable.m_ColumnList = co_await fg_SqliteColumnList(_Database, *Operation.m_pTableName);

				o_DroppedTables.f_InsertLast(fg_Move(DroppedTable));
			}
			else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_RenameTable)
			{
				// A table renamed to the dropped name takes over its references, and renaming that table again moves them along, since SQLite rewrites
				// the references to the old name in foreign keys, views and triggers.
				for (auto &DroppedTable : o_DroppedTables)
				{
					if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(DroppedTable.m_ReferencedName, *Operation.m_pOldName))
						DroppedTable.m_ReferencedName = *Operation.m_pNewName;
				}
			}

			bool bDroppedColumnLive = Operation.m_Type == ESqlSchemaMigrationOperationType::mc_DropColumn && co_await _Database.f_HasColumn(*Operation.m_pTableName, *Operation.m_pOldName);

			co_await fg_SqliteApplyMigrationOperation(_Database, _Migration, Operation, _TargetSchema, o_PlannedSchema);
			fg_SqliteApplyMigrationOperationToPlannedSchema(o_PlannedSchema, _Migration, Operation, _TargetSchema, o_PlannedSchemaStorage, bDroppedColumnLive);
		}

		co_return {};
	}

	// Foreign key enforcement is off during schema application. An empty child can pass foreign_key_check even though future writes will fail without the parent.
	// SQLite also retains views and triggers on other objects that refer to the dropped table.
	// Triggers cannot be prepared on their own, so reject likely references without resolving names.
	// The keys that named the dropped table name the table that took its name, under the name that later renames give it.
	auto fg_SqliteCheckForeignKeysToReplacedTable(CSQLiteDatabaseHandle &_Database, CSqliteDroppedTable const &_DroppedTable, CSqlSchemaVersionDescription const &_TargetSchema)
		-> NConcurrency::TCWrapped<NException::CExceptionPointer>
	{
		using namespace NStr;

		NStr::CStr const &TableName = _DroppedTable.m_ReferencedName;

		NContainer::TCVector<CSqlValue> Values;
		Values.f_InsertLast(TableName);
		auto ForeignKeys = co_await _Database.f_SelectRaw
			(
				NStr::CStr
				(
					"SELECT m.name, fk.id, fk.\"from\", COALESCE(fk.\"to\", '') FROM sqlite_master AS m JOIN pragma_foreign_key_list(m.name) AS fk "
					"WHERE m.type = 'table' AND fk.\"table\" = ? COLLATE NOCASE ORDER BY m.name, fk.id, fk.seq"
				)
				, Values
			)
		;

		umint iRow = 0;
		while (iRow < ForeignKeys.m_Rows.f_GetLen())
		{
			NStr::CStr const &ChildName = ForeignKeys.m_Rows[iRow].m_Values[0].f_GetAsType<NStr::CStr>();
			int64 ForeignKeyID = ForeignKeys.m_Rows[iRow].m_Values[1].f_GetAsType<int64>();

			NContainer::TCVector<NStr::CStr> Columns;
			NContainer::TCVector<NStr::CStr> ReferencedColumns;
			for (; iRow < ForeignKeys.m_Rows.f_GetLen(); ++iRow)
			{
				auto const &Row = ForeignKeys.m_Rows[iRow];
				if (Row.m_Values[0].f_GetAsType<NStr::CStr>() != ChildName || Row.m_Values[1].f_GetAsType<int64>() != ForeignKeyID)
					break;

				Columns.f_InsertLast(Row.m_Values[2].f_GetAsType<NStr::CStr>());
				ReferencedColumns.f_InsertLast(Row.m_Values[3].f_GetAsType<NStr::CStr>());
			}

			auto fColumnsEqual = [](NContainer::TCVector<NStr::CStr const *> const &_Declared, NContainer::TCVector<NStr::CStr> const &_Live)
				{
					if (_Declared.f_GetLen() != _Live.f_GetLen())
						return false;

					for (umint iColumn = 0; iColumn < _Live.f_GetLen(); ++iColumn)
					{
						if (!_Declared[iColumn] || !NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*_Declared[iColumn], _Live[iColumn]))
							return false;
					}

					return true;
				}
			;

			bool bDeclared = false;
			for (auto const &Table : _TargetSchema.m_Database.m_Tables)
			{
				if (!NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Table.f_Name(), ChildName))
					continue;

				for (auto const &Constraint : Table.m_Constraints)
				{
					bDeclared
						= bDeclared
						||
						(
							Constraint.m_Type == ESqlConstraintType::mc_ForeignKey
							&& NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Constraint.f_ReferencedTable(), TableName)
							&& fColumnsEqual(Constraint.m_Columns, Columns)
							&& fColumnsEqual(Constraint.m_ReferencedColumns, ReferencedColumns)
						)
					;
				}
			}

			if (!bDeclared)
			{
				co_return DMibErrorDatabaseInstance
					(
						"SQLite table '{}' has a foreign key that references table '{}', which took the place of table '{}' that the migration drops, and the schema "
						"does not declare that key; drop or change the key before applying the schema"_f
						<< ChildName
						<< TableName
						<< _DroppedTable.m_Name
					)
				;
			}
		}

		co_return {};
	}

	auto fg_SqliteCheckNoReferencesToDroppedTables
		(
			CSQLiteDatabaseHandle &_Database
			, NContainer::TCVector<CSqliteDroppedTable> const &_DroppedTables
			, CSqlSchemaVersionDescription const &_TargetSchema
		)
		-> NConcurrency::TCWrapped<void>
	{
		using namespace NStr;

		for (auto const &DroppedTable : _DroppedTables)
		{
			NStr::CStr const &TableName = DroppedTable.m_ReferencedName;

			// A table that a later version recreates can lack columns that a view reads, so views are prepared against the final schema either way.
			auto Views = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, sql FROM sqlite_master WHERE type = 'view' AND sql IS NOT NULL"), {});
			NContainer::TCVector<NStr::CStr> DependencyNames;
			NContainer::TCVector<bool> ViewDepends = fg_SqliteViewsReadingTable(Views, TableName, DependencyNames);
			for (umint iView = 0; iView < Views.m_Rows.f_GetLen(); ++iView)
			{
				if (!ViewDepends[iView])
					continue;

				NStr::CStr const &ViewName = Views.m_Rows[iView].m_Values[0].f_GetAsType<NStr::CStr>();

				NStr::CStr CheckSql;
				{
					NStr::CStr::CAppender Appender(CheckSql);
					Appender += "SELECT * FROM ";
					fg_SqliteAppendQuotedIdentifier(Appender, ViewName);
					Appender += " LIMIT 0";
				}

				auto CheckResult = _Database.f_SelectRaw(CheckSql, {});
				if (!CheckResult)
					co_return DMibErrorDatabaseInstance("SQLite view '{}' fails after the migration drops table '{}': {}"_f << ViewName << TableName << CheckResult.f_GetExceptionStr());
			}

			// Check the current schema because a later version can recreate the table. Views and triggers that use the dropped table, also through other
			// views, use the table that takes its name and take its columns by name or by position, so they keep their meaning only when it has the same
			// column list. Triggers of the table that takes the name came with it.
			if (co_await _Database.f_HasTable(TableName))
			{
				// A foreign key that named the dropped table now references the table that takes its name, and one that leaves out the parent columns
				// takes that table's primary key. Only a key that the target declares on a declared table, with its columns, means the new table.
				if (auto pException = co_await fg_SqliteCheckForeignKeysToReplacedTable(_Database, DroppedTable, _TargetSchema))
					co_return fg_Move(pException);

				if (!DroppedTable.m_ColumnList || *DroppedTable.m_ColumnList == co_await fg_SqliteColumnList(_Database, TableName))
					continue;

				auto Views = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, sql FROM sqlite_master WHERE type = 'view' AND sql IS NOT NULL"), {});
				NContainer::TCVector<NStr::CStr> DependencyNames;
				fg_SqliteViewsReadingTable(Views, TableName, DependencyNames);

				auto Users = co_await _Database.f_SelectRaw
					(
						NStr::CStr("SELECT type, name, tbl_name, sql FROM sqlite_master WHERE type IN ('trigger', 'view') AND sql IS NOT NULL ORDER BY type, rowid")
						, {}
					)
				;
				for (auto const &User : Users.m_Rows)
				{
					if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(User.m_Values[2].f_GetAsType<NStr::CStr>(), TableName))
						continue;

					bool bUsesTable = false;
					for (auto const &DependencyName : DependencyNames)
						bUsesTable = bUsesTable || NPrivate::fg_SqlTextHasIdentifierToken(User.m_Values[3].f_GetAsType<NStr::CStr>(), DependencyName);

					if (!bUsesTable)
						continue;

					co_return DMibErrorDatabaseInstance
						(
							"SQLite {} '{}' uses table '{}', which takes the place of table '{}' that the migration drops with another column list, the names in order with "
							"their types, collations or generated expressions; drop it before applying the schema and create it again after"_f
							<< User.m_Values[0].f_GetAsType<NStr::CStr>()
							<< User.m_Values[1].f_GetAsType<NStr::CStr>()
							<< TableName
							<< DroppedTable.m_Name
						)
					;
				}

				continue;
			}

			auto Triggers = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND sql IS NOT NULL"), {});
			for (auto const &Trigger : Triggers.m_Rows)
			{
				if (NPrivate::fg_SqlTextHasIdentifierToken(Trigger.m_Values[1].f_GetAsType<NStr::CStr>(), TableName))
					co_return DMibErrorDatabaseInstance("SQLite trigger '{}' may use table '{}' that the migration drops"_f << Trigger.m_Values[0].f_GetAsType<NStr::CStr>() << TableName);
			}

			NContainer::TCVector<CSqlValue> Values;
			Values.f_InsertLast(TableName);
			auto Referencing = co_await _Database.f_SelectRaw
				(
					NStr::CStr
					(
						"SELECT m.name FROM sqlite_master AS m JOIN pragma_foreign_key_list(m.name) AS fk "
						"WHERE m.type = 'table' AND fk.\"table\" = ? COLLATE NOCASE LIMIT 1"
					)
					, Values
				)
			;
			if (!Referencing.m_Rows.f_IsEmpty())
			{
				co_return DMibErrorDatabaseInstance
					(
						"SQLite table '{}' references table '{}' that the migration drops"_f << Referencing.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() << TableName
					)
				;
			}
		}

		co_return {};
	}

	// Use uppercase to match the catalog comparison. Strip quotes from a quoted collation name.
	NStr::CStr fg_SqliteCollationName(NStr::CStr const &_CollationSql)
	{
		ch8 const *pSql = _CollationSql.f_GetStr();
		aint Length = _CollationSql.f_GetLen();
		if (Length < 2)
			return _CollationSql.f_UpperCase();

		ch8 Open = pSql[0];
		ch8 Close = Open == '[' ? ']' : Open;
		if ((Open != '"' && Open != '\'' && Open != '`' && Open != '[') || pSql[Length - 1] != Close)
			return _CollationSql.f_UpperCase();

		NStr::CStr Name(pSql + 1, Length - 2);
		if (Open != '[')
			Name = Name.f_Replace(NStr::CStr(pSql, 1) + NStr::CStr(pSql, 1), NStr::CStr(pSql, 1));

		return Name.f_UpperCase();
	}

	struct CSqliteSqlToken
	{
		enum class EKind : uint8
		{
			mc_Word
			, mc_QuotedIdentifier
			, mc_String
			, mc_Symbol
		};

		NStr::CStr m_Text;
		aint m_iStart = 0;
		aint m_iEnd = 0;
		EKind m_Kind = EKind::mc_Symbol;
	};

	// SQLite compares quoted and unquoted identifiers and keywords with ASCII-only case folding.
	NContainer::TCVector<CSqliteSqlToken> fg_SqliteNormalizedTokens(NStr::CStr const &_Sql)
	{
		NContainer::TCVector<CSqliteSqlToken> Tokens;
		ch8 const *pSql = _Sql.f_GetStr();
		aint Length = _Sql.f_GetLen();
		aint iChar = 0;

		auto fLowerAscii = [](NStr::CStr &&_Text)
			{
				ch8 *pText = _Text.f_GetStrUniqueWritable();
				for (aint iText = 0; iText < _Text.f_GetLen(); ++iText)
				{
					if (pText[iText] >= 'A' && pText[iText] <= 'Z')
						pText[iText] = ch8(pText[iText] - 'A' + 'a');
				}

				return fg_Move(_Text);
			}
		;

		while (iChar < Length)
		{
			ch8 Char = pSql[iChar];
			if (Char == ' ' || Char == '\t' || Char == '\n' || Char == '\r' || Char == '\f' || Char == '\v')
			{
				++iChar;
				continue;
			}

			if (Char == '-' && iChar + 1 < Length && pSql[iChar + 1] == '-')
			{
				while (iChar < Length && pSql[iChar] != '\n')
					++iChar;

				continue;
			}

			if (Char == '/' && iChar + 1 < Length && pSql[iChar + 1] == '*')
			{
				iChar += 2;
				while (iChar < Length && !(pSql[iChar] == '*' && iChar + 1 < Length && pSql[iChar + 1] == '/'))
					++iChar;

				iChar = fg_Min(iChar + 2, Length);
				continue;
			}

			if (Char == '\'' || Char == '"' || Char == '`' || Char == '[')
			{
				ch8 Close = Char == '[' ? ']' : Char;
				aint iStart = iChar++;
				NStr::CStr Text;
				while (iChar < Length)
				{
					if (pSql[iChar] == Close)
					{
						if (Close != ']' && iChar + 1 < Length && pSql[iChar + 1] == Close)
						{
							Text += NStr::CStr(pSql + iChar, 1);
							iChar += 2;
							continue;
						}

						++iChar;
						break;
					}

					Text += NStr::CStr(pSql + iChar, 1);
					++iChar;
				}

				if (Char == '\'')
				{
					Tokens.f_InsertLast
						(
							CSqliteSqlToken{.m_Text = NStr::CStr(pSql + iStart, iChar - iStart), .m_iStart = iStart, .m_iEnd = iChar, .m_Kind = CSqliteSqlToken::EKind::mc_String}
						)
					;
				}
				else
					Tokens.f_InsertLast(CSqliteSqlToken{.m_Text = fLowerAscii(fg_Move(Text)), .m_iStart = iStart, .m_iEnd = iChar, .m_Kind = CSqliteSqlToken::EKind::mc_QuotedIdentifier});

				continue;
			}

			auto fIsWordChar = [](ch8 _Char)
				{
					return (_Char >= 'a' && _Char <= 'z') || (_Char >= 'A' && _Char <= 'Z') || (_Char >= '0' && _Char <= '9') || _Char == '_' || _Char == '$' || uint8(_Char) >= 0x80;
				}
			;

			if (fIsWordChar(Char))
			{
				aint iStart = iChar;
				while (iChar < Length && fIsWordChar(pSql[iChar]))
					++iChar;

				Tokens.f_InsertLast
					(
						CSqliteSqlToken{.m_Text = fLowerAscii(NStr::CStr(pSql + iStart, iChar - iStart)), .m_iStart = iStart, .m_iEnd = iChar, .m_Kind = CSqliteSqlToken::EKind::mc_Word}
					)
				;
				continue;
			}

			Tokens.f_InsertLast(CSqliteSqlToken{.m_Text = NStr::CStr(pSql + iChar, 1), .m_iStart = iChar, .m_iEnd = iChar + 1, .m_Kind = CSqliteSqlToken::EKind::mc_Symbol});
			++iChar;
		}

		return Tokens;
	}

	NStr::CStr fg_SqliteLowerAscii(NStr::CStr const &_Name)
	{
		NStr::CStr Name = _Name;
		ch8 *pName = Name.f_GetStrUniqueWritable();
		for (aint iChar = 0; iChar < Name.f_GetLen(); ++iChar)
		{
			if (pName[iChar] >= 'A' && pName[iChar] <= 'Z')
				pName[iChar] = ch8(pName[iChar] - 'A' + 'a');
		}

		return Name;
	}

	// SQLite reads a single-quoted string where only a name can stand, such as at the start of a column definition, as that name.
	NStr::CStr fg_SqliteDefinitionName(CSqliteSqlToken const &_Token)
	{
		if (_Token.m_Kind != CSqliteSqlToken::EKind::mc_String || _Token.m_Text.f_GetLen() < 2)
			return _Token.m_Text;

		return fg_SqliteLowerAscii(_Token.m_Text.f_Extract(1, _Token.m_Text.f_GetLen() - 2).f_Replace("''", "'"));
	}

	struct CSqliteEncodedExpression
	{
		NStr::CStr m_Expression; // Stores encoded tokens for comparison.
		NStr::CStr m_Sql;        // Preserves the original spelling for diagnostics.
		umint m_iEnd = 0;        // Indexes the closing parenthesis, or the end of the tokens when it is missing.
	};

	// Encodes a token's kind and length so a quoted name containing spaces or operators cannot match multiple tokens. A plain quoted name can match its
	// unquoted form unless the unquoted token is a keyword or Boolean literal.
	NStr::CStr fg_SqliteEncodeToken(CSqliteSqlToken const &_Token)
	{
		using namespace NStr;

		ch8 Kind = 'p';
		if (_Token.m_Kind == CSqliteSqlToken::EKind::mc_Word)
			Kind = 'w';
		else if (_Token.m_Kind == CSqliteSqlToken::EKind::mc_String)
			Kind = 's';
		else if (_Token.m_Kind == CSqliteSqlToken::EKind::mc_QuotedIdentifier)
		{
			bool bPlainName = !_Token.m_Text.f_IsEmpty() && !(_Token.m_Text[0] >= '0' && _Token.m_Text[0] <= '9');
			for (aint iChar = 0; iChar < _Token.m_Text.f_GetLen() && bPlainName; ++iChar)
			{
				ch8 Char = _Token.m_Text[iChar];
				bPlainName = (Char >= 'a' && Char <= 'z') || (Char >= '0' && Char <= '9') || Char == '_' || Char == '$' || uint8(Char) >= 0x80;
			}

			if (bPlainName && (sqlite3_keyword_check(_Token.m_Text.f_GetStr(), int(_Token.m_Text.f_GetLen())) != 0 || _Token.m_Text == "true" || _Token.m_Text == "false"))
				bPlainName = false;

			Kind = bPlainName ? 'w' : 'q';
		}

		return "{}{}:{};"_f << Kind << _Token.m_Text.f_GetLen() << _Token.m_Text;
	}

	// Encodes the expression inside the parentheses that open at token _iOpen.
	CSqliteEncodedExpression fg_SqliteEncodeParenthesizedExpression(NStr::CStr const &_Sql, NContainer::TCVector<CSqliteSqlToken> const &_Tokens, umint _iOpen)
	{
		CSqliteEncodedExpression Encoded;
		umint Depth = 0;
		umint iExpression = _iOpen;
		aint iSqlStart = -1;
		aint iSqlEnd = -1;
		for (; iExpression < _Tokens.f_GetLen(); ++iExpression)
		{
			auto const &Token = _Tokens[iExpression];
			if (Token.m_Kind == CSqliteSqlToken::EKind::mc_Symbol && Token.m_Text == "(")
			{
				if (Depth++ == 0)
					continue;
			}
			else if (Token.m_Kind == CSqliteSqlToken::EKind::mc_Symbol && Token.m_Text == ")")
			{
				if (--Depth == 0)
					break;
			}

			Encoded.m_Expression += fg_SqliteEncodeToken(Token);

			if (iSqlStart < 0)
				iSqlStart = Token.m_iStart;
			iSqlEnd = Token.m_iEnd;
		}

		if (iSqlStart >= 0)
			Encoded.m_Sql = NStr::CStr(_Sql.f_GetStr() + iSqlStart, iSqlEnd - iSqlStart);

		Encoded.m_iEnd = iExpression;
		return Encoded;
	}

	// Encodes the default expression of tokens _iStart to _iEnd of _Sql, without the parentheses around the whole expression. A default can't name a
	// column, so SQLite reads a quoted name in it, and a lone name after DEFAULT, as a string that keeps the name's case. Those encode as the string,
	// and only keywords, function names and numbers fold their case.
	NStr::CStr fg_SqliteEncodeDefault(NStr::CStr const &_Sql, NContainer::TCVector<CSqliteSqlToken> const &_Tokens, umint _iStart, umint _iEnd)
	{
		umint iStart = _iStart;
		umint iEnd = _iEnd;
		while
		(
			iEnd - iStart >= 2
			&& _Tokens[iStart].m_Kind == CSqliteSqlToken::EKind::mc_Symbol
			&& _Tokens[iStart].m_Text == "("
			&& fg_SqliteEncodeParenthesizedExpression(_Sql, _Tokens, iStart).m_iEnd == iEnd - 1
		)
		{
			++iStart;
			--iEnd;
		}

		auto fStringToken = [](CSqliteSqlToken const &_Token, NStr::CStr const &_Value)
			{
				return CSqliteSqlToken
					{
						.m_Text = "'" + _Value.f_Replace("'", "''") + "'"
						, .m_iStart = _Token.m_iStart
						, .m_iEnd = _Token.m_iEnd
						, .m_Kind = CSqliteSqlToken::EKind::mc_String
					}
				;
			}
		;

		NStr::CStr Encoded;
		for (umint iToken = iStart; iToken < iEnd; ++iToken)
		{
			auto const &Token = _Tokens[iToken];
			NStr::CStr Spelling(_Sql.f_GetStr() + Token.m_iStart, Token.m_iEnd - Token.m_iStart);
			if (Token.m_Kind == CSqliteSqlToken::EKind::mc_QuotedIdentifier && Spelling.f_GetLen() >= 2)
			{
				ch8 Close = Spelling[0] == '[' ? ']' : Spelling[0];
				NStr::CStr Value = Spelling.f_Extract(1, Spelling.f_GetLen() - 2);
				if (Close != ']')
					Value = Value.f_Replace(NStr::CStr(&Close, 1) + NStr::CStr(&Close, 1), NStr::CStr(&Close, 1));

				Encoded += fg_SqliteEncodeToken(fStringToken(Token, Value));
				continue;
			}

			bool bLoneName
				= iEnd - iStart == 1
				&& Token.m_Kind == CSqliteSqlToken::EKind::mc_Word
				&& !(Token.m_Text[0] >= '0' && Token.m_Text[0] <= '9')
				&& Token.m_Text != "null"
				&& Token.m_Text != "true"
				&& Token.m_Text != "false"
				&& Token.m_Text != "current_time"
				&& Token.m_Text != "current_date"
				&& Token.m_Text != "current_timestamp"
			;
			if (bLoneName)
			{
				Encoded += fg_SqliteEncodeToken(fStringToken(Token, Spelling));
				continue;
			}

			Encoded += fg_SqliteEncodeToken(Token);
		}

		return Encoded;
	}

	struct CSqliteTableItem
	{
		NStr::CStr m_Encoded; // Stores encoded tokens for comparison.
		NStr::CStr m_Sql;     // Preserves the original spelling for diagnostics.
		NStr::CStr m_Column;  // The case-folded name of a column definition, or empty for a table constraint.
	};

	// Returns the column definitions and table constraints between the first parentheses of _Sql, a CREATE TABLE statement or a parenthesized list.
	NContainer::TCVector<CSqliteTableItem> fg_SqliteTableItems(NStr::CStr const &_Sql)
	{
		auto Tokens = fg_SqliteNormalizedTokens(_Sql);
		NContainer::TCVector<CSqliteTableItem> Items;
		CSqliteTableItem Item;
		aint iItemStart = -1;
		aint iItemEnd = -1;

		auto fFinishItem = [&]
			{
				if (iItemStart >= 0)
				{
					Item.m_Sql = NStr::CStr(_Sql.f_GetStr() + iItemStart, iItemEnd - iItemStart);
					Items.f_InsertLast(fg_Move(Item));
				}

				Item = {};
				iItemStart = -1;
			}
		;

		umint Depth = 0;
		for (umint iToken = 0; iToken < Tokens.f_GetLen(); ++iToken)
		{
			auto const &Token = Tokens[iToken];
			bool bSymbol = Token.m_Kind == CSqliteSqlToken::EKind::mc_Symbol;
			if (bSymbol && Token.m_Text == "(")
			{
				if (Depth++ == 0)
					continue;
			}
			else if (bSymbol && Token.m_Text == ")" && Depth > 0)
			{
				if (--Depth == 0)
				{
					fFinishItem();
					break;
				}
			}
			else if (bSymbol && Token.m_Text == "," && Depth == 1)
			{
				fFinishItem();
				continue;
			}

			if (Depth == 0)
				continue;

			if (iItemStart < 0)
			{
				iItemStart = Token.m_iStart;

				// A column named like the keyword that starts a table constraint must be quoted.
				bool bTableConstraint
					= Token.m_Kind == CSqliteSqlToken::EKind::mc_Word
					&& (Token.m_Text == "constraint" || Token.m_Text == "primary" || Token.m_Text == "unique" || Token.m_Text == "check" || Token.m_Text == "foreign")
				;
				if (!bTableConstraint)
					Item.m_Column = Token.m_Text;
			}
			else if (Depth == 1 && !Item.m_Column.f_IsEmpty() && Token.m_Kind == CSqliteSqlToken::EKind::mc_Word && Token.m_Text == "default" && iToken + 1 < Tokens.f_GetLen())
			{
				// The default is a parenthesized expression, or a literal that can span tokens without spaces between them, as -1.5 and x'00' do.
				umint iDefaultStart = iToken + 1;
				umint iDefaultEnd = iDefaultStart + 1;
				if (Tokens[iDefaultStart].m_Kind == CSqliteSqlToken::EKind::mc_Symbol && Tokens[iDefaultStart].m_Text == "(")
					iDefaultEnd = fg_SqliteEncodeParenthesizedExpression(_Sql, Tokens, iDefaultStart).m_iEnd + 1;
				else
				{
					while
					(
						iDefaultEnd < Tokens.f_GetLen()
						&& Tokens[iDefaultEnd].m_iStart == Tokens[iDefaultEnd - 1].m_iEnd
						&& !
						(
							Tokens[iDefaultEnd].m_Kind == CSqliteSqlToken::EKind::mc_Symbol
							&& (Tokens[iDefaultEnd].m_Text == "(" || Tokens[iDefaultEnd].m_Text == ")" || Tokens[iDefaultEnd].m_Text == ",")
						)
					)
					{
						++iDefaultEnd;
					}
				}

				if (iDefaultEnd <= Tokens.f_GetLen())
				{
					Item.m_Encoded += fg_SqliteEncodeToken(Token);
					Item.m_Encoded += fg_SqliteEncodeDefault(_Sql, Tokens, iDefaultStart, iDefaultEnd);
					iItemEnd = Tokens[iDefaultEnd - 1].m_iEnd;
					iToken = iDefaultEnd - 1;
					continue;
				}
			}

			Item.m_Encoded += fg_SqliteEncodeToken(Token);
			iItemEnd = Token.m_iEnd;
		}

		return Items;
	}

	// A column that the previous version leaves out stays on disk, so an operation between a rebuild and a later drop of the column in the same migration
	// can still read it. _Table, the replacement, doesn't describe such a column, so the rebuild keeps it with its live definition until the drop.
	// _Operation belongs to _Migration.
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
						"SQLite table '{}' has column '{}', which the migration drops after rebuilding the table, but its CREATE TABLE statement has no definition of it to "
						"keep it until the drop; drop the column before the rebuild"_f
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

	// Returns both column and table CHECK constraints, with expressions encoded for comparison.
	NContainer::TCVector<CSqliteCheckConstraint> fg_SqliteTableChecks(NStr::CStr const &_CreateTableSql)
	{
		auto Tokens = fg_SqliteNormalizedTokens(_CreateTableSql);
		NContainer::TCVector<CSqliteCheckConstraint> Checks;
		for (umint iToken = 0; iToken + 1 < Tokens.f_GetLen(); ++iToken)
		{
			if (Tokens[iToken].m_Kind != CSqliteSqlToken::EKind::mc_Word || Tokens[iToken].m_Text != "check")
				continue;

			if (Tokens[iToken + 1].m_Kind != CSqliteSqlToken::EKind::mc_Symbol || Tokens[iToken + 1].m_Text != "(")
				continue;

			CSqliteCheckConstraint Check;
			if (iToken >= 2 && Tokens[iToken - 2].m_Kind == CSqliteSqlToken::EKind::mc_Word && Tokens[iToken - 2].m_Text == "constraint")
				Check.m_Name = Tokens[iToken - 1].m_Text;

			auto Encoded = fg_SqliteEncodeParenthesizedExpression(_CreateTableSql, Tokens, iToken + 1);
			Check.m_Expression = fg_Move(Encoded.m_Expression);
			Check.m_Sql = fg_Move(Encoded.m_Sql);

			Checks.f_InsertLast(fg_Move(Check));
			iToken = Encoded.m_iEnd;
		}

		return Checks;
	}

	struct CSqliteGeneratedExpression
	{
		NStr::CStr m_Column; // Stores the case-folded column name.
		CSqliteEncodedExpression m_Expression;
	};

	// Returns the expressions of generated columns, encoded for comparison. AS followed by a parenthesis directly in a column definition only introduces a generated
	// column; CAST uses AS inside its own parentheses.
	NContainer::TCVector<CSqliteGeneratedExpression> fg_SqliteGeneratedExpressions(NStr::CStr const &_CreateTableSql)
	{
		auto Tokens = fg_SqliteNormalizedTokens(_CreateTableSql);
		NContainer::TCVector<CSqliteGeneratedExpression> Expressions;
		umint Depth = 0;
		umint iDefinitionStart = 0;
		for (umint iToken = 0; iToken < Tokens.f_GetLen(); ++iToken)
		{
			auto const &Token = Tokens[iToken];
			bool bSymbol = Token.m_Kind == CSqliteSqlToken::EKind::mc_Symbol;
			if (bSymbol && Token.m_Text == "(")
			{
				if (++Depth == 1)
					iDefinitionStart = iToken + 1;

				continue;
			}

			if (bSymbol && Token.m_Text == ")")
			{
				if (Depth > 0)
					--Depth;

				continue;
			}

			if (Depth != 1)
				continue;

			if (bSymbol && Token.m_Text == ",")
			{
				iDefinitionStart = iToken + 1;
				continue;
			}

			bool bGenerated
				= Token.m_Kind == CSqliteSqlToken::EKind::mc_Word
				&& Token.m_Text == "as"
				&& iDefinitionStart < iToken
				&& iToken + 1 < Tokens.f_GetLen()
				&& Tokens[iToken + 1].m_Kind == CSqliteSqlToken::EKind::mc_Symbol
				&& Tokens[iToken + 1].m_Text == "("
			;
			if (!bGenerated)
				continue;

			auto Encoded = fg_SqliteEncodeParenthesizedExpression(_CreateTableSql, Tokens, iToken + 1);
			umint iEnd = Encoded.m_iEnd;
			Expressions.f_InsertLast(CSqliteGeneratedExpression{.m_Column = fg_SqliteDefinitionName(Tokens[iDefinitionStart]), .m_Expression = fg_Move(Encoded)});
			iToken = iEnd;
		}

		return Expressions;
	}

	// Returns DEFERRABLE INITIALLY DEFERRED foreign key clauses from REFERENCES through the deferral.
	// pragma_foreign_key_list omits deferral.
	NContainer::TCVector<NStr::CStr> fg_SqliteDeferredForeignKeys(NStr::CStr const &_CreateTableSql)
	{
		auto Tokens = fg_SqliteNormalizedTokens(_CreateTableSql);
		auto fIsWord = [&](umint _iToken, ch8 const *_pWord)
			{
				return _iToken < Tokens.f_GetLen() && Tokens[_iToken].m_Kind == CSqliteSqlToken::EKind::mc_Word && Tokens[_iToken].m_Text == _pWord;
			}
		;

		NContainer::TCVector<NStr::CStr> DeferredForeignKeys;
		aint iReferencesStart = -1;
		umint Depth = 0;
		for (umint iToken = 0; iToken < Tokens.f_GetLen(); ++iToken)
		{
			auto const &Token = Tokens[iToken];
			if (Token.m_Kind == CSqliteSqlToken::EKind::mc_Symbol && Token.m_Text == "(")
				++Depth;
			else if (Token.m_Kind == CSqliteSqlToken::EKind::mc_Symbol && Token.m_Text == ")" && Depth > 0)
				--Depth;

			// Ignore keywords inside column lists and expressions.
			if (Depth != 1)
				continue;

			if (fIsWord(iToken, "references"))
				iReferencesStart = Token.m_iStart;
			else if (iReferencesStart >= 0 && fIsWord(iToken, "deferrable") && fIsWord(iToken + 1, "initially") && fIsWord(iToken + 2, "deferred") && !fIsWord(iToken - 1, "not"))
			{
				DeferredForeignKeys.f_InsertLast(NStr::CStr(_CreateTableSql.f_GetStr() + iReferencesStart, Tokens[iToken + 2].m_iEnd - iReferencesStart));
				iToken += 2;
			}
		}

		return DeferredForeignKeys;
	}

	// Detects AUTOINCREMENT because no pragma reports it. The keyword is valid only on the primary key, after the column or inside a table-level PRIMARY KEY
	// column list, and a column named like it must be quoted, so any unquoted occurrence counts.
	bool fg_SqliteHasAutoIncrement(NStr::CStr const &_CreateTableSql)
	{
		for (auto const &Token : fg_SqliteNormalizedTokens(_CreateTableSql))
		{
			if (Token.m_Kind == CSqliteSqlToken::EKind::mc_Word && Token.m_Text == "autoincrement")
				return true;
		}

		return false;
	}

	// Returns column or table clauses that resolve conflicts differently from ABORT. No pragma reports their conflict rules.
	NContainer::TCVector<NStr::CStr> fg_SqliteConflictClauses(NStr::CStr const &_CreateTableSql)
	{
		auto Tokens = fg_SqliteNormalizedTokens(_CreateTableSql);
		auto fIsWord = [&](umint _iToken, ch8 const *_pWord)
			{
				return _iToken < Tokens.f_GetLen() && Tokens[_iToken].m_Kind == CSqliteSqlToken::EKind::mc_Word && Tokens[_iToken].m_Text == _pWord;
			}
		;

		NContainer::TCVector<NStr::CStr> ConflictClauses;
		umint Depth = 0;
		aint iDefinitionStart = -1;
		for (umint iToken = 0; iToken < Tokens.f_GetLen(); ++iToken)
		{
			auto const &Token = Tokens[iToken];
			bool bSymbol = Token.m_Kind == CSqliteSqlToken::EKind::mc_Symbol;
			if (bSymbol && Token.m_Text == "(")
			{
				if (++Depth == 1)
					iDefinitionStart = -1;

				continue;
			}

			if (bSymbol && Token.m_Text == ")")
			{
				if (Depth > 0)
					--Depth;

				continue;
			}

			// Ignore keywords inside column lists and expressions.
			if (Depth != 1)
				continue;

			if (bSymbol && Token.m_Text == ",")
			{
				iDefinitionStart = -1;
				continue;
			}

			if (iDefinitionStart < 0)
				iDefinitionStart = Token.m_iStart;

			if (fIsWord(iToken, "on") && fIsWord(iToken + 1, "conflict") && iToken + 2 < Tokens.f_GetLen())
			{
				if (!fIsWord(iToken + 2, "abort"))
					ConflictClauses.f_InsertLast(NStr::CStr(_CreateTableSql.f_GetStr() + iDefinitionStart, Tokens[iToken + 2].m_iEnd - iDefinitionStart));

				iToken += 2;
			}
		}

		return ConflictClauses;
	}

	struct CSqliteForeignKeyShape
	{
		NStr::CStr m_Table;
		NStr::CStr m_From;
		NStr::CStr m_To;
		NStr::CStr m_OnUpdate; // Stores the string reported by pragma_foreign_key_list.
		NStr::CStr m_OnDelete;
		NStr::CStr m_Display;
	};

	struct CSqliteKeyColumn
	{
		NStr::CStr m_Name;      // Stores the case-folded column name. An empty name denotes an expression.
		NStr::CStr m_Collation; // Stores the collation name in uppercase for comparison.
	};

	using CSqliteKey = NContainer::TCVector<CSqliteKeyColumn>;

	// Returns the columns whose definitions declare a collation. No pragma reports the collation of a column.
	NContainer::TCVector<CSqliteKeyColumn> fg_SqliteColumnCollations(NStr::CStr const &_CreateTableSql)
	{
		auto Tokens = fg_SqliteNormalizedTokens(_CreateTableSql);

		NContainer::TCVector<CSqliteKeyColumn> Collations;
		umint Depth = 0;
		bool bDefinitionStart = false;
		bool bColumn = false;
		NStr::CStr Column;
		for (umint iToken = 0; iToken < Tokens.f_GetLen(); ++iToken)
		{
			auto const &Token = Tokens[iToken];
			bool bSymbol = Token.m_Kind == CSqliteSqlToken::EKind::mc_Symbol;
			if (bSymbol && Token.m_Text == "(")
			{
				if (++Depth == 1)
					bDefinitionStart = true;

				continue;
			}

			if (bSymbol && Token.m_Text == ")")
			{
				if (Depth > 0)
					--Depth;

				continue;
			}

			// Ignore collations inside expressions and column lists.
			if (Depth != 1)
				continue;

			if (bSymbol && Token.m_Text == ",")
			{
				bDefinitionStart = true;
				continue;
			}

			if (bDefinitionStart)
			{
				bDefinitionStart = false;
				// A column named like the keyword that starts a table constraint must be quoted.
				bool bTableConstraint
					= Token.m_Kind == CSqliteSqlToken::EKind::mc_Word
					&& (Token.m_Text == "constraint" || Token.m_Text == "primary" || Token.m_Text == "unique" || Token.m_Text == "check" || Token.m_Text == "foreign")
				;
				bColumn = !bTableConstraint;
				Column = fg_SqliteDefinitionName(Token);
				continue;
			}

			if (bColumn && Token.m_Kind == CSqliteSqlToken::EKind::mc_Word && Token.m_Text == "collate" && iToken + 1 < Tokens.f_GetLen())
			{
				auto const &NameToken = Tokens[++iToken];
				NStr::CStr CollationSql(_CreateTableSql.f_GetStr() + NameToken.m_iStart, NameToken.m_iEnd - NameToken.m_iStart);
				Collations.f_InsertLast(CSqliteKeyColumn{.m_Name = Column, .m_Collation = fg_SqliteCollationName(CollationSql)});
			}
		}

		return Collations;
	}

	NStr::CStr fg_SqliteColumnCollation(NContainer::TCVector<CSqliteKeyColumn> const &_Collations, NStr::CStr const &_Column)
	{
		NStr::CStr Collation = "BINARY";
		for (auto const &ColumnCollation : _Collations)
		{
			if (ColumnCollation.m_Name == _Column)
				Collation = ColumnCollation.m_Collation;
		}

		return Collation;
	}

	struct CSqliteConstraintShape
	{
		CSqliteKey m_PrimaryKey;
		NStr::CStr m_PrimaryKeyDisplay;
		NContainer::TCVector<CSqliteKey> m_UniqueKeys;
		NContainer::TCVector<NStr::CStr> m_UniqueKeyDisplays;
		NContainer::TCVector<CSqliteForeignKeyShape> m_ForeignKeys;
		NContainer::TCVector<NStr::CStr> m_DeferredForeignKeys;
		NContainer::TCVector<CSqliteCheckConstraint> m_Checks;
		NContainer::TCVector<CSqliteGeneratedExpression> m_GeneratedExpressions;
		NContainer::TCVector<NStr::CStr> m_ConflictClauses;
		NContainer::TCVector<CSqliteKeyColumn> m_ColumnCollations;
		bool m_bAutoIncrement = false;
	};

	// Returns the columns of the main schema's table _TableName in order, each with its type, whether it is generated, its collation and its generated
	// expression, which views and triggers depend on.
	auto fg_SqliteColumnList(CSQLiteDatabaseHandle &_Database, NStr::CStr const &_TableName) -> NConcurrency::TCWrapped<NStr::CStr>
	{
		using namespace NStr;

		NContainer::TCVector<CSqlValue> TableValues;
		TableValues.f_InsertLast(_TableName);
		auto Columns = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, type, hidden FROM pragma_table_xinfo(?1, 'main')"), TableValues);
		auto Table = co_await _Database.f_SelectRaw(NStr::CStr("SELECT sql FROM main.sqlite_master WHERE type = 'table' AND name = ?1 COLLATE NOCASE"), TableValues);

		NStr::CStr CreateTableSql;
		if (Table.m_Rows.f_GetLen() == 1 && Table.m_Rows[0].m_Values[0].f_GetTypeID() == ESqlValueType::mc_Text)
			CreateTableSql = Table.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>();

		auto Collations = fg_SqliteColumnCollations(CreateTableSql);
		auto GeneratedExpressions = fg_SqliteGeneratedExpressions(CreateTableSql);

		NStr::CStr ColumnList;
		for (auto const &Column : Columns.m_Rows)
		{
			// Views name their result columns as the table spells them, so the list keeps the spelling and only the lookups fold case.
			NStr::CStr const &Name = Column.m_Values[0].f_GetAsType<NStr::CStr>();
			NStr::CStr FoldedName = fg_SqliteLowerAscii(Name);
			NStr::CStr GeneratedExpression;
			for (auto const &Generated : GeneratedExpressions)
			{
				if (Generated.m_Column == FoldedName)
					GeneratedExpression = Generated.m_Expression.m_Expression;
			}

			NStr::CStr Type = fg_SqliteLowerAscii(Column.m_Values[1].f_GetAsType<NStr::CStr>());
			NStr::CStr Collation = fg_SqliteColumnCollation(Collations, FoldedName);
			ColumnList
				+= "{}:{};{}:{};{};{}:{};{}:{}\n"_f
				<< Name.f_GetLen()
				<< Name
				<< Type.f_GetLen()
				<< Type
				<< Column.m_Values[2].f_GetAsType<int64>()
				<< Collation.f_GetLen()
				<< Collation
				<< GeneratedExpression.f_GetLen()
				<< GeneratedExpression
			;
		}

		co_return fg_Move(ColumnList);
	}

	NStr::CStr fg_SqliteKeyDisplay(NContainer::TCVector<NStr::CStr> const &_Names, CSqliteKey const &_Key)
	{
		NStr::CStr Display;
		for (umint iColumn = 0; iColumn < _Key.f_GetLen(); ++iColumn)
		{
			if (!Display.f_IsEmpty())
				Display += ", ";
			Display += _Names[iColumn];
			if (_Key[iColumn].m_Collation != "BINARY")
			{
				Display += " COLLATE ";
				Display += _Key[iColumn].m_Collation;
			}
		}

		return Display;
	}

	// Returns the key columns and collations, retaining original spellings for diagnostics.
	auto fg_SqliteIndexKey(CSQLiteDatabaseHandle &_Database, NStr::CStr const &_IndexName, NStr::CStr const &_Schema, NContainer::TCVector<NStr::CStr> *o_pNames = nullptr)
		-> NConcurrency::TCWrapped<CSqliteKey>
	{
		NContainer::TCVector<CSqlValue> Values;
		Values.f_InsertLast(_IndexName);
		Values.f_InsertLast(_Schema);

		auto Rows = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, upper(coll) FROM pragma_index_xinfo(?1, ?2) WHERE key ORDER BY seqno"), Values);

		CSqliteKey Key;
		for (auto const &Row : Rows.m_Rows)
		{
			NStr::CStr Name = Row.m_Values[0].f_GetTypeID() == ESqlValueType::mc_Text ? Row.m_Values[0].f_GetAsType<NStr::CStr>() : NStr::CStr();
			NStr::CStr Collation = Row.m_Values[1].f_GetTypeID() == ESqlValueType::mc_Text ? Row.m_Values[1].f_GetAsType<NStr::CStr>() : NStr::CStr("BINARY");
			Key.f_InsertLast(CSqliteKeyColumn{.m_Name = fg_SqliteLowerAscii(Name), .m_Collation = fg_Move(Collation)});
			if (o_pNames)
				o_pNames->f_InsertLast(fg_Move(Name));
		}

		co_return fg_Move(Key);
	}

	// A declared key preserves a live key's uniqueness if it covers the same columns and equates every value the live collations equate.
	// Any collation satisfies that condition for a live BINARY collation.
	bool fg_SqliteKeyEnforces(CSqliteKey const &_Declared, CSqliteKey const &_Live)
	{
		if (_Declared.f_GetLen() != _Live.f_GetLen())
			return false;

		for (umint iColumn = 0; iColumn < _Live.f_GetLen(); ++iColumn)
		{
			if (_Live[iColumn].m_Name.f_IsEmpty() || _Declared[iColumn].m_Name != _Live[iColumn].m_Name)
				return false;

			if (_Declared[iColumn].m_Collation != _Live[iColumn].m_Collation && _Live[iColumn].m_Collation != "BINARY")
				return false;
		}

		return true;
	}

	auto fg_SqliteConstraintShape(CSQLiteDatabaseHandle &_Database, NStr::CStr const &_TableName, NStr::CStr const &_Schema) -> NConcurrency::TCWrapped<CSqliteConstraintShape>
	{
		CSqliteConstraintShape Shape;
		NContainer::TCVector<CSqlValue> Values;
		Values.f_InsertLast(_TableName);
		Values.f_InsertLast(_Schema);

		auto fText = [](CSqlValue const &_Value)
			{
				return _Value.f_GetTypeID() == ESqlValueType::mc_Text ? _Value.f_GetAsType<NStr::CStr>() : NStr::CStr();
			}
		;

		auto Indexes = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, origin FROM pragma_index_list(?1, ?2) WHERE origin IN ('pk', 'u') ORDER BY seq"), Values);

		// A rowid alias has no separate index and compares integers.
		bool bPrimaryKeyIndex = false;
		for (auto const &Row : Indexes.m_Rows)
		{
			NContainer::TCVector<NStr::CStr> Names;
			CSqliteKey Key = co_await fg_SqliteIndexKey(_Database, fText(Row.m_Values[0]), _Schema, &Names);
			NStr::CStr Display = fg_SqliteKeyDisplay(Names, Key);
			if (fText(Row.m_Values[1]) == "pk")
			{
				bPrimaryKeyIndex = true;
				Shape.m_PrimaryKey = fg_Move(Key);
				Shape.m_PrimaryKeyDisplay = fg_Move(Display);
			}
			else
			{
				Shape.m_UniqueKeys.f_InsertLast(fg_Move(Key));
				Shape.m_UniqueKeyDisplays.f_InsertLast(fg_Move(Display));
			}
		}

		if (!bPrimaryKeyIndex)
		{
			auto PrimaryKey = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name FROM pragma_table_info(?1, ?2) WHERE pk > 0 ORDER BY pk"), Values);
			NContainer::TCVector<NStr::CStr> Names;
			for (auto const &Row : PrimaryKey.m_Rows)
			{
				NStr::CStr Name = fText(Row.m_Values[0]);
				Shape.m_PrimaryKey.f_InsertLast(CSqliteKeyColumn{.m_Name = fg_SqliteLowerAscii(Name), .m_Collation = NStr::CStr("BINARY")});
				Names.f_InsertLast(fg_Move(Name));
			}
			Shape.m_PrimaryKeyDisplay = fg_SqliteKeyDisplay(Names, Shape.m_PrimaryKey);
		}

		auto ForeignKeys = co_await _Database.f_SelectRaw
			(
				NStr::CStr
				(
					"SELECT lower(\"table\"), group_concat(From_, ','), group_concat(To_, ','), sum(\"to\" IS NULL), group_concat(\"from\", ', '), \"table\", "
					"max(on_update), max(on_delete) FROM "
					"(SELECT id, \"table\", \"from\", \"to\", on_update, on_delete, length(CAST(lower(\"from\") AS BLOB)) || ':' || lower(\"from\") AS From_, "
					"CASE WHEN \"to\" IS NULL THEN '' ELSE length(CAST(lower(\"to\") AS BLOB)) || ':' || lower(\"to\") END AS To_ "
					"FROM pragma_foreign_key_list(?1, ?2) ORDER BY id, seq) GROUP BY id"
				)
				, Values
			)
		;
		for (auto const &Row : ForeignKeys.m_Rows)
		{
			NStr::CStr OnUpdate = fText(Row.m_Values[6]);
			NStr::CStr OnDelete = fText(Row.m_Values[7]);

			NStr::CStr Display = "FOREIGN KEY (";
			Display += fText(Row.m_Values[4]);
			Display += ") REFERENCES ";
			Display += fText(Row.m_Values[5]);
			Display += " ON UPDATE ";
			Display += OnUpdate;
			Display += " ON DELETE ";
			Display += OnDelete;

			// If REFERENCES omits the parent columns, use the parent's primary key columns in key order.
			NStr::CStr To = fText(Row.m_Values[2]);
			if (Row.m_Values[3].f_GetTypeID() == ESqlValueType::mc_Integer64 && Row.m_Values[3].f_GetAsType<int64>() != 0)
			{
				NContainer::TCVector<CSqlValue> ParentValues;
				ParentValues.f_InsertLast(fText(Row.m_Values[5]));
				ParentValues.f_InsertLast(_Schema);
				auto ParentKey = co_await _Database.f_SelectRaw
					(
						NStr::CStr
						(
							"SELECT group_concat(Name_, ',') FROM (SELECT length(CAST(lower(name) AS BLOB)) || ':' || lower(name) AS Name_ "
							"FROM pragma_table_info(?1, ?2) WHERE pk > 0 ORDER BY pk)"
						)
						, ParentValues
					)
				;
				To = ParentKey.m_Rows.f_GetLen() == 1 ? fText(ParentKey.m_Rows[0].m_Values[0]) : NStr::CStr();
			}

			Shape.m_ForeignKeys.f_InsertLast
				(
					CSqliteForeignKeyShape
					{
						.m_Table = fText(Row.m_Values[0])
						, .m_From = fText(Row.m_Values[1])
						, .m_To = fg_Move(To)
						, .m_OnUpdate = fg_Move(OnUpdate)
						, .m_OnDelete = fg_Move(OnDelete)
						, .m_Display = fg_Move(Display)
					}
				)
			;
		}

		NContainer::TCVector<CSqlValue> TableValues;
		TableValues.f_InsertLast(_TableName);
		auto CreateSql = co_await _Database.f_SelectRaw
			(
				_Schema == "temp"
				? NStr::CStr("SELECT sql FROM temp.sqlite_master WHERE type = 'table' AND name = ? COLLATE NOCASE")
				: NStr::CStr("SELECT sql FROM main.sqlite_master WHERE type = 'table' AND name = ? COLLATE NOCASE")
				, TableValues
			)
		;
		if (CreateSql.m_Rows.f_GetLen() == 1)
		{
			Shape.m_Checks = fg_SqliteTableChecks(fText(CreateSql.m_Rows[0].m_Values[0]));
			Shape.m_GeneratedExpressions = fg_SqliteGeneratedExpressions(fText(CreateSql.m_Rows[0].m_Values[0]));
			Shape.m_DeferredForeignKeys = fg_SqliteDeferredForeignKeys(fText(CreateSql.m_Rows[0].m_Values[0]));
			Shape.m_bAutoIncrement = fg_SqliteHasAutoIncrement(fText(CreateSql.m_Rows[0].m_Values[0]));
			Shape.m_ConflictClauses = fg_SqliteConflictClauses(fText(CreateSql.m_Rows[0].m_Values[0]));
			Shape.m_ColumnCollations = fg_SqliteColumnCollations(fText(CreateSql.m_Rows[0].m_Values[0]));
		}

		co_return fg_Move(Shape);
	}

	// The declaration's index inherits its collations from the columns. A column's custom SQL follows its collation in the definition, so a COLLATE clause
	// there takes precedence, as the last one does in SQLite.
	CSqliteKey fg_SqliteDeclaredIndexKey(CSqlTableDescription const &_Table, NContainer::TCVector<NStr::CStr const *> const &_Columns)
	{
		CSqliteKey Key;
		for (auto const *pColumn : _Columns)
		{
			NStr::CStr Collation = "BINARY";
			for (auto const &Column : _Table.m_Columns)
			{
				if (Column.f_Name() != *pColumn)
					continue;

				CNonPortableColumnOptions const *pNonPortableOptions = Column.f_NonPortableOptions(NStr::gc_Str<"sqlite">.m_Str);
				if (pNonPortableOptions && !pNonPortableOptions->m_pCollationSql->f_IsEmpty())
					Collation = fg_SqliteCollationName(*pNonPortableOptions->m_pCollationSql);

				if (pNonPortableOptions && !pNonPortableOptions->m_pCustomSql->f_IsEmpty())
				{
					for (auto const &CustomCollation : fg_SqliteColumnCollations(NStr::CStr("CREATE TABLE t (c ") + *pNonPortableOptions->m_pCustomSql + ")"))
					{
						if (CustomCollation.m_Name == "c")
							Collation = CustomCollation.m_Collation;
					}
				}
			}

			Key.f_InsertLast(CSqliteKeyColumn{.m_Name = fg_SqliteLowerAscii(*pColumn), .m_Collation = fg_Move(Collation)});
		}

		return Key;
	}

	// IF NOT EXISTS can silently keep an index with the same ASCII-folded name even if it is on another table or has a different definition.
	NConcurrency::TCWrapped<void> fg_SqliteEnsureIndex(CSQLiteDatabaseHandle &_Database, CSqlTableDescription const &_Table, CSqlIndexDescription const &_Index)
	{
		using namespace NStr;

		co_await _Database.f_Execute(fg_SqliteCreateIndex(_Table, _Index, true));

		NContainer::TCVector<CSqlValue> Values;
		Values.f_InsertLast(_Index.f_Name());
		auto Existing = co_await _Database.f_SelectRaw
			(
				NStr::CStr
				(
					"SELECT m.name, m.tbl_name, il.\"unique\", il.origin, "
					"(SELECT group_concat(length(CAST(name AS BLOB)) || ':' || name || ':' || upper(coll) || ':' || \"desc\", ',') FROM "
					"(SELECT name, coll, \"desc\" FROM pragma_index_xinfo(m.name) WHERE key ORDER BY seqno)), "
					"il.partial = 0 AND NOT EXISTS (SELECT 1 FROM pragma_index_info(m.name) WHERE name IS NULL) "
					"FROM sqlite_master m JOIN pragma_index_list(m.tbl_name) il ON il.name = m.name "
					"WHERE m.type = 'index' AND m.name = ? COLLATE NOCASE"
				)
				, Values
			)
		;
		if (Existing.m_Rows.f_GetLen() != 1)
			co_return DMibErrorDatabaseInstance("SQLite index '{}' of table '{}' could not be found after creating it"_f << _Index.f_Name() << _Table.f_Name());

		// Length prefixes distinguish lists when a column name contains a separator. An existing index must also match the collations inherited from the column declarations,
		// including a COLLATE clause in their custom SQL, and the ascending order that declarations create.
		auto DeclaredKey = fg_SqliteDeclaredIndexKey(_Table, _Index.m_Columns);
		NStr::CStr Columns;
		for (umint iColumn = 0; iColumn < _Index.m_Columns.f_GetLen(); ++iColumn)
		{
			NStr::CStr const &Column = *_Index.m_Columns[iColumn];
			if (!Columns.f_IsEmpty())
				Columns += ",";
			Columns += "{}:{}:{}:0"_f << Column.f_GetLen() << Column << DeclaredKey[iColumn].m_Collation;
		}

		// SQLite resolves index names with ASCII-only case folding. A matching index keeps its original spelling.
		auto const &Row = Existing.m_Rows[0].m_Values;
		bool bSameTable = NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Row[1].f_GetAsType<NStr::CStr>(), _Table.f_Name());
		bool bStandalone = Row[3].f_GetAsType<NStr::CStr>() == "c";
		bool bMatches
			= (Row[2].f_GetAsType<int64>() != 0) == _Index.f_IsUnique()
			&& Row[4].f_GetTypeID() == ESqlValueType::mc_Text
			&& Row[4].f_GetAsType<NStr::CStr>() == Columns
			&& Row[5].f_GetAsType<int64>() != 0
		;

		if (bMatches && bSameTable && bStandalone)
			co_return {};

		if (!bSameTable || !bStandalone)
			co_return DMibErrorDatabaseInstance("SQLite index name '{}' of table '{}' is already used by another index"_f << _Index.f_Name() << _Table.f_Name());

		NStr::CStr DropSql;
		{
			NStr::CStr::CAppender Appender(DropSql);
			Appender += "DROP INDEX ";
			fg_SqliteAppendQuotedIdentifier(Appender, _Index.f_Name());
		}
		co_await _Database.f_Execute(DropSql);
		co_await _Database.f_Execute(fg_SqliteCreateIndex(_Table, _Index, false));

		co_return {};
	}

	enum class ESqliteAffinity : uint8
	{
		mc_Blob
		, mc_Text
		, mc_Numeric
		, mc_Integer
		, mc_Real
	};

	// Follows SQLite's rules for the affinity of a declared column type. An ANY column of a STRICT table keeps values as given, so ANY counts as no affinity.
	// Schemas never declare ANY, and tables made outside a schema declare it only in STRICT tables; an ordinary table would give ANY NUMERIC affinity.
	ESqliteAffinity fg_SqliteTypeAffinity(NStr::CStr const &_Type)
	{
		NStr::CStr Type = fg_SqliteLowerAscii(_Type);
		if (Type.f_Find("int") >= 0)
			return ESqliteAffinity::mc_Integer;

		if (Type.f_Find("char") >= 0 || Type.f_Find("clob") >= 0 || Type.f_Find("text") >= 0)
			return ESqliteAffinity::mc_Text;

		if (Type.f_IsEmpty() || Type.f_Find("blob") >= 0 || Type == "any")
			return ESqliteAffinity::mc_Blob;

		if (Type.f_Find("real") >= 0 || Type.f_Find("floa") >= 0 || Type.f_Find("doub") >= 0)
			return ESqliteAffinity::mc_Real;

		return ESqliteAffinity::mc_Numeric;
	}

	// Copying a value into a column converts it to the column's affinity. Values stored under the same affinity, or under NUMERIC for an INTEGER column, which converts
	// alike, keep their values. A BLOB column keeps values of other affinities unconverted, so text stays text, which a bound blob neither finds nor collides with.
	bool fg_SqliteAffinityKeepsValues(ESqliteAffinity _Live, ESqliteAffinity _Declared)
	{
		return _Declared == _Live || (_Live == ESqliteAffinity::mc_Numeric && _Declared == ESqliteAffinity::mc_Integer);
	}

	// Returns the columns of _Table whose declared collation differs from the one the live CREATE TABLE statement gives them, whose declared type converts
	// values the live type stores, which changes how they compare, that the declaration generates with another expression than the live table or
	// doesn't generate while the live table does, the column that the migration drops when _Table declares it again, since the rebuild fills it with its
	// default, and the generated columns whose expressions use such columns or name a column that the rebuild adds or removes, since the rebuild recomputes
	// them and SQLite reads a name as a column before it reads it as TRUE, FALSE or a double-quoted string. _LiveColumns holds the name and type of each
	// live column.
	auto fg_SqliteColumnsChangingComparisons(NStr::CStr const &_LiveCreateTableSql, CSqlRawResult const &_LiveColumns, CSqlTableDescription const &_Table, NStr::CStr const *_pDroppedColumn)
		-> NContainer::TCVector<NStr::CStr>
	{
		auto LiveCollations = fg_SqliteColumnCollations(_LiveCreateTableSql);
		auto LiveGeneratedExpressions = fg_SqliteGeneratedExpressions(_LiveCreateTableSql);

		NContainer::TCVector<NStr::CStr> Columns;
		for (auto const &Column : _Table.m_Columns)
		{
			NContainer::TCVector<NStr::CStr const *> KeyColumns;
			KeyColumns.f_InsertLast(&Column.f_Name());
			bool bChanges = fg_SqliteDeclaredIndexKey(_Table, KeyColumns)[0].m_Collation != fg_SqliteColumnCollation(LiveCollations, fg_SqliteLowerAscii(Column.f_Name()));

			NException::CExceptionPointer pTypeException;
			NStr::CStr DeclaredType = fg_SqliteColumnType(Column.m_Type, pTypeException);
			bool bLive = false;
			for (auto const &LiveColumn : _LiveColumns.m_Rows)
			{
				if (!NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(LiveColumn.m_Values[0].f_GetAsType<NStr::CStr>(), Column.f_Name()))
					continue;

				bLive = true;
				if (!pTypeException)
					bChanges = bChanges || !fg_SqliteAffinityKeepsValues(fg_SqliteTypeAffinity(LiveColumn.m_Values[1].f_GetAsType<NStr::CStr>()), fg_SqliteTypeAffinity(DeclaredType));
			}

			// A column that stops being generated keeps its values but no longer follows the expression, so later writes can store values that it never
			// computed.
			bool bLiveGenerated = false;
			for (auto const &LiveGenerated : LiveGeneratedExpressions)
				bLiveGenerated = bLiveGenerated || LiveGenerated.m_Column == fg_SqliteLowerAscii(Column.f_Name());

			if (bLive && fg_SqliteColumnIsGenerated(Column))
			{
				NStr::CStr DeclaredSql = "(" + *Column.f_NonPortableOptions(NStr::gc_Str<"sqlite">.m_Str)->m_pGeneratedSql + ")";
				NStr::CStr DeclaredExpression = fg_SqliteEncodeParenthesizedExpression(DeclaredSql, fg_SqliteNormalizedTokens(DeclaredSql), 0).m_Expression;
				bool bSameExpression = false;
				for (auto const &LiveGenerated : LiveGeneratedExpressions)
					bSameExpression = bSameExpression || (LiveGenerated.m_Column == fg_SqliteLowerAscii(Column.f_Name()) && LiveGenerated.m_Expression.m_Expression == DeclaredExpression);

				bChanges = bChanges || !bSameExpression;
			}
			else if (bLive && bLiveGenerated)
				bChanges = true;

			if (_pDroppedColumn && NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), *_pDroppedColumn))
				bChanges = true;

			if (bChanges)
				Columns.f_InsertLast(Column.f_Name());
		}

		// The text scan doesn't resolve names, so a generated column that mentions an added or removed column counts as changed.
		NContainer::TCVector<NStr::CStr> AddedOrRemovedColumns;
		for (auto const &Column : _Table.m_Columns)
		{
			bool bLive = false;
			for (auto const &LiveColumn : _LiveColumns.m_Rows)
				bLive = bLive || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(LiveColumn.m_Values[0].f_GetAsType<NStr::CStr>(), Column.f_Name());

			if (!bLive)
				AddedOrRemovedColumns.f_InsertLast(Column.f_Name());
		}
		for (auto const &LiveColumn : _LiveColumns.m_Rows)
		{
			NStr::CStr const &LiveName = LiveColumn.m_Values[0].f_GetAsType<NStr::CStr>();
			bool bDeclared = false;
			for (auto const &Column : _Table.m_Columns)
				bDeclared = bDeclared || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(LiveName, Column.f_Name());

			if (!bDeclared)
				AddedOrRemovedColumns.f_InsertLast(LiveName);
		}

		for (bool bAdded = true; bAdded;)
		{
			bAdded = false;
			for (auto const &Column : _Table.m_Columns)
			{
				if (!fg_SqliteColumnIsGenerated(Column))
					continue;

				NStr::CStr const &GeneratedSql = *Column.f_NonPortableOptions(NStr::gc_Str<"sqlite">.m_Str)->m_pGeneratedSql;
				bool bListed = false;
				bool bUsesChanged = false;
				for (auto const &ChangedColumn : Columns)
				{
					bListed = bListed || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(ChangedColumn, Column.f_Name());
					bUsesChanged = bUsesChanged || NPrivate::fg_SqlTextMayMentionSqliteColumn(GeneratedSql, ChangedColumn);
				}
				for (auto const &AddedOrRemovedColumn : AddedOrRemovedColumns)
					bUsesChanged = bUsesChanged || NPrivate::fg_SqlTextMayMentionSqliteColumn(GeneratedSql, AddedOrRemovedColumn);

				if (bListed || !bUsesChanged)
					continue;

				Columns.f_InsertLast(Column.f_Name());
				bAdded = true;
			}
		}

		return Columns;
	}

	// The live table must have the definition that the previous version's declaration created, since a rebuild recreates the table from declarations and
	// would drop or change what SQL outside the schema added or altered. A live column that _PreviousTable doesn't declare, which an earlier version
	// declared and a later one left out, must have the definition that _Table declares, unless the rebuild drops it. _pDroppedColumn names the column
	// that a migration drops.
	auto fg_SqliteCheckLiveTableMatchesDeclaration
		(
			CSQLiteDatabaseHandle &_Database
			, CSqlTableDescription const &_Table
			, CSqlTableDescription const &_PreviousTable
			, NStr::CStr const *_pDroppedColumn
		)
		-> NConcurrency::TCWrapped<void>
	{
		using namespace NStr;

		NContainer::TCVector<CSqlValue> TableValues;
		TableValues.f_InsertLast(_Table.f_Name());
		auto LiveTable = co_await _Database.f_SelectRaw(NStr::CStr("SELECT sql FROM main.sqlite_master WHERE type = 'table' AND name = ? COLLATE NOCASE"), TableValues);
		if (LiveTable.m_Rows.f_GetLen() != 1 || LiveTable.m_Rows[0].m_Values[0].f_GetTypeID() != ESqlValueType::mc_Text)
			co_return DMibErrorDatabaseInstance("SQLite table '{}' has no CREATE TABLE statement to compare with its declaration"_f << _Table.f_Name());

		auto LiveItems = fg_SqliteTableItems(LiveTable.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>());
		auto ExpectedItems = fg_SqliteTableItems(co_await fg_SqliteCreateTable(_PreviousTable, false));

		auto fFindColumn = [](CSqlTableDescription const &_Declaration, NStr::CStr const &_FoldedName) -> CSqlColumnDescription const *
			{
				for (auto const &Column : _Declaration.m_Columns)
				{
					if (fg_SqliteLowerAscii(Column.f_Name()) == _FoldedName)
						return &Column;
				}

				return nullptr;
			}
		;

		for (umint iItem = LiveItems.f_GetLen(); iItem-- > 0;)
		{
			NStr::CStr const &Column = LiveItems[iItem].m_Column;
			if (Column.f_IsEmpty() || fFindColumn(_PreviousTable, Column))
				continue;

			CSqlColumnDescription const *pDeclared = fFindColumn(_Table, Column);
			if (!pDeclared || (_pDroppedColumn && fg_SqliteLowerAscii(*_pDroppedColumn) == Column))
			{
				LiveItems.f_Remove(iItem);
				continue;
			}

			ExpectedItems.f_Insert(fg_SqliteTableItems("(" + co_await fg_SqliteColumnDefinitionSql(*pDeclared) + ")"));
		}

		NContainer::TCVector<bool> ExpectedUsed;
		ExpectedUsed.f_SetLen(ExpectedItems.f_GetLen());
		for (auto &bUsed : ExpectedUsed)
			bUsed = false;

		for (auto const &LiveItem : LiveItems)
		{
			bool bExpected = false;
			for (umint iExpected = 0; iExpected < ExpectedItems.f_GetLen() && !bExpected; ++iExpected)
			{
				if (!ExpectedUsed[iExpected] && ExpectedItems[iExpected].m_Encoded == LiveItem.m_Encoded)
				{
					ExpectedUsed[iExpected] = true;
					bExpected = true;
				}
			}

			if (!bExpected)
			{
				co_return DMibErrorDatabaseInstance
					(
						"SQLite table '{}' has '{}', which its declaration in the previous schema version does not create; rebuilding a table that SQL outside the "
						"schema changed is not supported, so undo the change before applying the schema"_f
						<< _Table.f_Name()
						<< LiveItem.m_Sql
					)
				;
			}
		}

		for (umint iExpected = 0; iExpected < ExpectedItems.f_GetLen(); ++iExpected)
		{
			if (ExpectedUsed[iExpected])
				continue;

			co_return DMibErrorDatabaseInstance
				(
					"SQLite table '{}' lacks '{}', which its declaration in the previous schema version creates; rebuilding a table that SQL outside the schema "
					"changed is not supported, so undo the change before applying the schema"_f
					<< _Table.f_Name()
					<< ExpectedItems[iExpected].m_Sql
				)
			;
		}

		co_return {};
	}

	// SQLite looks up the index that INDEXED BY names among the indexes of the table before it only when a statement uses the view or fires the trigger, so a
	// migration that drops or renames the index, moves its name to another table or rebuilds the table without it, which adoption does too, would commit a
	// view or trigger that fails.
	// The hint follows the table and its alias, [schema.]table [[AS] alias] INDEXED BY index, in a FROM clause; triggers can't use it in UPDATE or DELETE.
	// Names are found by scanning text, and a hint whose table the scan can't find refuses. pragma_index_list also lists the index of the primary key of a
	// WITHOUT ROWID table, which sqlite_master leaves out. Objects of the main schema resolve the names they use in the main schema.
	auto fg_SqliteCheckIndexedByReferencesExist(CSQLiteDatabaseHandle &_Database) -> NConcurrency::TCWrapped<void>
	{
		using namespace NStr;

		auto Users = co_await _Database.f_SelectRaw
			(
				NStr::CStr("SELECT type, name, sql FROM main.sqlite_master WHERE type IN ('trigger', 'view') AND sql IS NOT NULL ORDER BY type, rowid")
				, {}
			)
		;
		for (auto const &User : Users.m_Rows)
		{
			auto Tokens = fg_SqliteNormalizedTokens(User.m_Values[2].f_GetAsType<NStr::CStr>());
			for (umint iToken = 0; iToken + 2 < Tokens.f_GetLen(); ++iToken)
			{
				if
				(
					Tokens[iToken].m_Kind != CSqliteSqlToken::EKind::mc_Word
					|| Tokens[iToken].m_Text != "indexed"
					|| Tokens[iToken + 1].m_Kind != CSqliteSqlToken::EKind::mc_Word
					|| Tokens[iToken + 1].m_Text != "by"
				)
				{
					continue;
				}

				auto fIsName = [&](aint _iName)
					{
						return _iName >= 0 && Tokens[umint(_iName)].m_Kind != CSqliteSqlToken::EKind::mc_Symbol;
					}
				;

				auto fIsWord = [&](aint _iName, ch8 const *_pWord)
					{
						return _iName >= 0 && Tokens[umint(_iName)].m_Kind == CSqliteSqlToken::EKind::mc_Word && Tokens[umint(_iName)].m_Text == _pWord;
					}
				;

				// The token before INDEXED is an alias, with the table before it, when AS or a name other than FROM or JOIN comes before it; otherwise it is the table.
				aint iTable = aint(iToken) - 1;
				if (fIsWord(iTable - 1, "as"))
					iTable -= 2;
				else if (fIsName(iTable - 1) && !fIsWord(iTable - 1, "from") && !fIsWord(iTable - 1, "join"))
					iTable -= 1;

				NStr::CStr IndexName = fg_SqliteDefinitionName(Tokens[iToken + 2]);
				NStr::CStr TableName = fIsName(iTable) ? fg_SqliteDefinitionName(Tokens[umint(iTable)]) : NStr::CStr();

				bool bExists = false;
				if (!TableName.f_IsEmpty())
				{
					NContainer::TCVector<CSqlValue> Values;
					Values.f_InsertLast(TableName);
					Values.f_InsertLast(IndexName);
					bExists = co_await _Database.f_HasRows(NStr::CStr("SELECT 1 FROM pragma_index_list(?1, 'main') WHERE name = ?2 COLLATE NOCASE"), Values);
				}

				if (bExists)
					continue;

				co_return DMibErrorDatabaseInstance
					(
						"SQLite {} '{}' uses index '{}' with INDEXED BY on table '{}', which has no index of that name after the schema change; drop the {} before applying the "
						"schema and create it again after"_f
						<< User.m_Values[0].f_GetAsType<NStr::CStr>()
						<< User.m_Values[1].f_GetAsType<NStr::CStr>()
						<< IndexName
						<< TableName
						<< User.m_Values[0].f_GetAsType<NStr::CStr>()
					)
				;
			}
		}

		co_return {};
	}

	// Classifies every entry of the main and temp schemas that belongs to table _TableName or uses it, and refuses a rebuild or adoption of the table at the
	// first one that the rebuild neither creates again from the declarations nor keeps:
	// * Created again from the declarations: the table, which fg_SqliteCheckLiveTableMatchesDeclaration compares with the previous declaration of a table
	//   that a previous version declares and fg_SqliteCheckNoUndeclaredConstraints with the declaration of an adopted table, the indexes that SQLite
	//   creates for its constraints and the indexes that the schema declares.
	// * Kept under the conditions that fg_SqliteCheckRebuildKeepsUntrackedObjects checks: other indexes and the triggers of the table, views and triggers
	//   that use it, also through other views, and the foreign keys of other tables. Its sqlite_sequence entry is kept by the rebuild, and its planner
	//   statistics are collected again.
	// Every other entry refuses: a virtual table that names the table, and an entry of the temp schema that names it, which a checkout drops after raw SQL
	// on the connection. Names are found by scanning text without resolving them, so a false match refuses too.
	auto fg_SqliteCheckRebuildSchemaEntries(CSQLiteDatabaseHandle &_Database, NStr::CStr const &_TableName) -> NConcurrency::TCWrapped<void>
	{
		using namespace NStr;

		auto fRefuse = [&](NStr::CStr const &_Schema, NStr::CStr const &_Type, NStr::CStr const &_Name) -> NException::CExceptionPointer
			{
				return DMibErrorDatabaseInstance
					(
						"Cannot rebuild SQLite table '{}' that {} {} '{}' uses, which the rebuild does not keep; drop it before applying the schema and create it again after"_f
						<< _TableName
						<< _Schema
						<< _Type
						<< _Name
					)
				;
			}
		;

		auto fMentions = [&](NStr::CStr const &_Sql)
			{
				if (NPrivate::fg_SqlTextHasIdentifierToken(_Sql, _TableName))
					return true;

				for (auto const &Token : fg_SqliteNormalizedTokens(_Sql))
				{
					if
					(
						Token.m_Kind == CSqliteSqlToken::EKind::mc_String
						&& Token.m_Text.f_GetLen() >= 2
						&& NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Token.m_Text.f_Extract(1, Token.m_Text.f_GetLen() - 2).f_Replace("''", "'"), _TableName)
					)
					{
						return true;
					}
				}

				return false;
			}
		;

		auto Temporary = co_await _Database.f_SelectRaw(NStr::CStr("SELECT type, name, tbl_name, COALESCE(sql, '') FROM temp.sqlite_master"), {});
		for (auto const &Entry : Temporary.m_Rows)
		{
			if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Entry.m_Values[2].f_GetAsType<NStr::CStr>(), _TableName) || fMentions(Entry.m_Values[3].f_GetAsType<NStr::CStr>()))
				co_return fRefuse(NStr::CStr("temporary"), Entry.m_Values[0].f_GetAsType<NStr::CStr>(), Entry.m_Values[1].f_GetAsType<NStr::CStr>());
		}

		auto Main = co_await _Database.f_SelectRaw(NStr::CStr("SELECT type, name, tbl_name, COALESCE(sql, '') FROM main.sqlite_master"), {});
		for (auto const &Entry : Main.m_Rows)
		{
			NStr::CStr const &Type = Entry.m_Values[0].f_GetAsType<NStr::CStr>();
			NStr::CStr const &Sql = Entry.m_Values[3].f_GetAsType<NStr::CStr>();
			if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Entry.m_Values[2].f_GetAsType<NStr::CStr>(), _TableName))
			{
				// The table, its indexes and its triggers.
				if (Type == "table" || Type == "index" || Type == "trigger")
					continue;
			}
			else if (Type == "view" || Type == "trigger" || Type == "index")
			{
				// Views and triggers that use the table, and indexes of other tables, which can't use it.
				continue;
			}
			else if (Type == "table")
			{
				// Ordinary tables use the table only through foreign keys. A virtual table can read a table that its arguments name.
				auto Tokens = fg_SqliteNormalizedTokens(Sql);
				bool bVirtual = Tokens.f_GetLen() >= 2 && Tokens[0].m_Text == "create" && Tokens[1].m_Text == "virtual";
				if (!bVirtual || !fMentions(Sql))
					continue;

				co_return fRefuse(NStr::CStr("virtual"), Type, Entry.m_Values[1].f_GetAsType<NStr::CStr>());
			}

			co_return fRefuse(NStr::CStr("the"), Type, Entry.m_Values[1].f_GetAsType<NStr::CStr>());
		}

		co_return {};
	}

	// Checks the conditions under which the entries that fg_SqliteCheckRebuildSchemaEntries classifies keep their meaning, and refuses the rebuild otherwise.
	// The rebuild creates the table from its declaration, so a table that _pPreviousTable declares must have the definition that declaration created, and
	// adoption checks another table against _Table. Supported:
	// * An index that _Table declares is created by the caller, and must have the SQL that the declaration of _pPreviousTable creates when that declares
	//   it too. One that only _pPreviousTable declares goes with the old table. Another index is created again from its SQL, or goes with a dropped
	//   column that is one of its keys, and one that the text scan finds a dropped column in otherwise refuses. A unique index that _pPreviousTable
	//   doesn't declare keeps every column it uses with the same collation, affinity and generation, also when a declared index of its name replaces it,
	//   which must keep its rule.
	// * Triggers of the table, and views and triggers that use the table, also through other views, are kept only while the rebuild keeps the column
	//   list: the names in order with their types, collations and generated expressions, and the rowids, which _bRowidsChange tells that it doesn't keep.
	//   Otherwise any of them refuses the rebuild, whatever it uses.
	// * A foreign key of another table that leaves out the parent columns keeps the primary key it references. One of a table that _TargetSchema doesn't
	//   declare references only columns that the rebuild keeps with the same collation and affinity; declared tables follow their declarations.
	auto fg_SqliteCheckRebuildKeepsUntrackedObjects
		(
			CSQLiteDatabaseHandle &_Database
			, CSqlTableDescription const &_Table
			, CSqlTableDescription const *_pPreviousTable
			, NStr::CStr const *_pDroppedColumn
			, CSqlSchemaVersionDescription const &_TargetSchema
			, bool _bRowidsChange
		)
		-> NConcurrency::TCWrapped<CSqliteRebuildKeptObjects>
	{
		using namespace NStr;

		CSqliteRebuildKeptObjects KeptObjects;

		co_await fg_SqliteCheckRebuildSchemaEntries(_Database, _Table.f_Name());

		if (_pPreviousTable)
			co_await fg_SqliteCheckLiveTableMatchesDeclaration(_Database, _Table, *_pPreviousTable, _pDroppedColumn);

		// The rebuild leaves out a live index that a declared index replaces by name, so the replacement must keep enforcing an untracked unique index.
		co_await fg_SqliteCheckUntrackedUniqueIndexesKept(_Database, _Table, _pPreviousTable);

		NContainer::TCVector<CSqlValue> TableValues;
		TableValues.f_InsertLast(_Table.f_Name());

		auto LiveColumns = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, type, hidden FROM pragma_table_xinfo(?1, 'main')"), TableValues);
		NContainer::TCVector<NStr::CStr> DroppedColumns;
		for (auto const &LiveColumn : LiveColumns.m_Rows)
		{
			NStr::CStr const &LiveName = LiveColumn.m_Values[0].f_GetAsType<NStr::CStr>();
			bool bKept = false;
			for (auto const &Column : _Table.m_Columns)
				bKept = bKept || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), LiveName);

			if (!bKept)
				DroppedColumns.f_InsertLast(LiveName);
		}

		NContainer::TCVector<NStr::CStr const *> AddedColumns;
		for (auto const &Column : _Table.m_Columns)
		{
			bool bLive = false;
			for (auto const &LiveColumn : LiveColumns.m_Rows)
				bLive = bLive || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), LiveColumn.m_Values[0].f_GetAsType<NStr::CStr>());

			if (!bLive)
				AddedColumns.f_InsertLast(&Column.f_Name());
		}

		NContainer::TCVector<NStr::CStr> ChangedComparisonColumns;
		{
			auto LiveTable = co_await _Database.f_SelectRaw(NStr::CStr("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ? COLLATE NOCASE"), TableValues);
			if (LiveTable.m_Rows.f_GetLen() == 1 && LiveTable.m_Rows[0].m_Values[0].f_GetTypeID() == ESqlValueType::mc_Text)
				ChangedComparisonColumns = fg_SqliteColumnsChangingComparisons(LiveTable.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), LiveColumns, _Table, _pDroppedColumn);
		}

		// Triggers and views take the table's columns by name or by position and compare and compute with their types and collations. A column that
		// _Table declares under the name of a dropped column is another column.
		bool bColumnListChanged = _pDroppedColumn || !ChangedComparisonColumns.f_IsEmpty() || LiveColumns.m_Rows.f_GetLen() != _Table.m_Columns.f_GetLen();
		for (umint iColumn = 0; !bColumnListChanged && iColumn < _Table.m_Columns.f_GetLen(); ++iColumn)
		{
			auto const &Live = LiveColumns.m_Rows[iColumn].m_Values;
			auto const &Column = _Table.m_Columns[iColumn];
			NException::CExceptionPointer pTypeException;
			NStr::CStr DeclaredType = fg_SqliteColumnType(Column.m_Type, pTypeException);
			bColumnListChanged
				= Live[0].f_GetAsType<NStr::CStr>() != Column.f_Name()
				|| fg_SqliteLowerAscii(Live[1].f_GetAsType<NStr::CStr>()) != fg_SqliteLowerAscii(DeclaredType)
				|| (Live[2].f_GetAsType<int64>() != 0) != fg_SqliteColumnIsGenerated(Column)
			;
		}

		// Triggers on other tables and views keep their SQL text and can use the table through an intermediate view. Names are not resolved, so a
		// same-named object of another schema or a string that names the table also refuses the rebuild.
		if (bColumnListChanged || _bRowidsChange)
		{
			auto Views = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, sql FROM sqlite_master WHERE type = 'view' AND sql IS NOT NULL"), {});
			NContainer::TCVector<NStr::CStr> DependencyNames;
			fg_SqliteViewsReadingTable(Views, _Table.f_Name(), DependencyNames);

			auto Users = co_await _Database.f_SelectRaw
				(
					NStr::CStr("SELECT type, name, tbl_name, sql FROM sqlite_master WHERE type IN ('trigger', 'view') AND sql IS NOT NULL ORDER BY type, rowid")
					, {}
				)
			;

			NStr::CStr UserList;
			for (auto const &User : Users.m_Rows)
			{
				bool bUsesTable = NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(User.m_Values[2].f_GetAsType<NStr::CStr>(), _Table.f_Name());
				for (auto const &DependencyName : DependencyNames)
					bUsesTable = bUsesTable || NPrivate::fg_SqlTextHasIdentifierToken(User.m_Values[3].f_GetAsType<NStr::CStr>(), DependencyName);

				if (!bUsesTable)
					continue;

				if (!UserList.f_IsEmpty())
					UserList += ", ";

				UserList += "{} '{}'"_f << User.m_Values[0].f_GetAsType<NStr::CStr>() << User.m_Values[1].f_GetAsType<NStr::CStr>();
			}

			if (!UserList.f_IsEmpty())
			{
				co_return DMibErrorDatabaseInstance
					(
						"SQLite table '{}' is used by {}, and the rebuild changes {}; drop them before applying the schema and create them again after"_f
						<< _Table.f_Name()
						<< UserList
						<<
						(bColumnListChanged ? NStr::CStr("its column list, the names in order with their types, collations or generated expressions") : NStr::CStr("the rowids of its rows"))
					)
				;
			}
		}

		// Indexes and triggers move with the renamed table and disappear when it is dropped, so the rebuild creates them again from their SQL.
		auto Dependents = co_await _Database.f_SelectRaw
			(
				NStr::CStr
				(
					"SELECT m.type, m.name, m.sql, "
					"(SELECT group_concat(length(CAST(i.name AS BLOB)) || ':' || i.name, ',') FROM pragma_index_info(m.name) AS i WHERE i.name IS NOT NULL), "
					"COALESCE((SELECT il.\"unique\" FROM pragma_index_list(m.tbl_name) AS il WHERE il.name = m.name), 0) "
					"FROM sqlite_master AS m WHERE m.type IN ('index', 'trigger') AND m.tbl_name = ? COLLATE NOCASE AND m.sql IS NOT NULL "
					"ORDER BY m.type = 'trigger', m.rowid"
				)
				, TableValues
			)
		;

		NContainer::TCVector<NStr::CStr> RemovedIndexes = fg_SqliteRemovedIndexes(_Table, _pPreviousTable);
		for (auto const &Dependent : Dependents.m_Rows)
		{
			NStr::CStr const &DependentName = Dependent.m_Values[1].f_GetAsType<NStr::CStr>();
			NStr::CStr const &DependentSql = Dependent.m_Values[2].f_GetAsType<NStr::CStr>();
			if (Dependent.m_Values[0].f_GetAsType<NStr::CStr>() == "trigger")
			{
				KeptObjects.m_DependentSql.f_InsertLast(DependentSql);
				continue;
			}

			// The caller recreates the target indexes. Indexes declared only in the previous version go with the old table.
			bool bTargetDeclares = false;
			for (auto const &Index : _Table.m_Indexes)
				bTargetDeclares = bTargetDeclares || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Index.f_Name(), DependentName);

			CSqlIndexDescription const *pPreviousIndex = nullptr;
			if (_pPreviousTable)
			{
				for (auto const &Index : _pPreviousTable->m_Indexes)
				{
					if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Index.f_Name(), DependentName))
						pPreviousIndex = &Index;
				}
			}
			bool bPreviouslyDeclared = pPreviousIndex != nullptr;

			// The rebuild creates a declared index from the target's declaration, so the live one must be what the previous declaration created, as the
			// table must; an index that SQL outside the schema created again under its name, such as a unique one, would be replaced.
			if (bTargetDeclares && pPreviousIndex)
			{
				auto fEncode = [](NStr::CStr const &_Sql)
					{
						NStr::CStr Encoded;
						for (auto const &Token : fg_SqliteNormalizedTokens(_Sql))
							Encoded += fg_SqliteEncodeToken(Token);

						return Encoded;
					}
				;

				if (fEncode(DependentSql) != fEncode(fg_SqliteCreateIndex(*_pPreviousTable, *pPreviousIndex, false)))
				{
					co_return DMibErrorDatabaseInstance
						(
							"SQLite table '{}' has index '{}' ({}), which its declaration in the previous schema version does not create; rebuilding a table that SQL "
							"outside the schema changed is not supported, so undo the change before applying the schema"_f
							<< _Table.f_Name()
							<< DependentName
							<< DependentSql
						)
					;
				}
			}

			bool bOwned = bTargetDeclares;
			for (auto const &RemovedIndex : RemovedIndexes)
				bOwned = bOwned || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(RemovedIndex, DependentName);

			// SQLite reports the key columns, and an index whose key column is dropped goes with the column. A column that _Table declares again under a
			// dropped name is a new column, so only the indexes that _Table declares are created on it.
			bool bKeyColumnDropped
				= Dependent.m_Values[3].f_GetTypeID() == ESqlValueType::mc_Text && !fg_SqliteTableHasAllColumns(_Table, Dependent.m_Values[3].f_GetAsType<NStr::CStr>(), _pDroppedColumn)
			;

			// A dropped column can also appear in an index expression or WHERE clause, which only a text scan finds. SQLite reads unquoted keywords such
			// as offset as column names, so a keyword that names a dropped column counts as a use of it.
			NStr::CStr const *pMentionedDroppedColumn = nullptr;
			for (auto const &DroppedColumn : DroppedColumns)
			{
				if (!pMentionedDroppedColumn && NPrivate::fg_SqlTextMayMentionSqliteColumn(DependentSql, DroppedColumn, true))
					pMentionedDroppedColumn = &DroppedColumn;
			}

			if (!pMentionedDroppedColumn && _pDroppedColumn && NPrivate::fg_SqlTextMayMentionSqliteColumn(DependentSql, *_pDroppedColumn, true))
				pMentionedDroppedColumn = _pDroppedColumn;

			// A unique index the schema doesn't own must keep rejecting what it rejects. The text scan can mistake other text for a dropped column, and
			// the rebuild replays the index SQL against the replacement's collations and converted values, so either would silently change what the index
			// enforces. A declared index that replaces such an index by name enforces its rule on the same columns, which must compare as they did.
			// SQLite reads unquoted keywords such as offset as column names, so here a keyword that names a column counts as a use of it.
			if (!bPreviouslyDeclared && !bKeyColumnDropped && Dependent.m_Values[4].f_GetAsType<int64>() != 0)
			{
				if (pMentionedDroppedColumn && !bTargetDeclares)
				{
					co_return DMibErrorDatabaseInstance
						(
							"SQLite unique index '{}' may use column '{}.{}' that the rebuild removes; drop the index before applying the schema"_f
							<< DependentName
							<< _Table.f_Name()
							<< *pMentionedDroppedColumn
						)
					;
				}

				// A name of the rowid that no column of the table hides reads the rowid, so in an expression or WHERE clause it would read other values
				// after a rebuild that changes the rowids.
				if (_bRowidsChange && !bTargetDeclares)
				{
					for (ch8 const *pRowidName : {"rowid", "_rowid_", "oid"})
					{
						bool bShadowed = false;
						for (auto const &LiveColumn : LiveColumns.m_Rows)
							bShadowed = bShadowed || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(LiveColumn.m_Values[0].f_GetAsType<NStr::CStr>(), pRowidName);

						if (bShadowed || !NPrivate::fg_SqlTextMayMentionSqliteColumn(DependentSql, pRowidName, true))
							continue;

						co_return DMibErrorDatabaseInstance
							(
								"SQLite unique index '{}' may read the rowid of table '{}' as '{}', and the rebuild changes the rowids of its rows; drop the index before "
								"applying the schema"_f
								<< DependentName
								<< _Table.f_Name()
								<< pRowidName
							)
						;
					}
				}

				// SQLite reports the key columns, also those that the SQL names with a single-quoted string, which the text scan reads as a literal. The scan
				// finds the columns of expressions and the WHERE clause.
				NContainer::TCVector<NStr::CStr> KeyColumns;
				if (Dependent.m_Values[3].f_GetTypeID() == ESqlValueType::mc_Text)
					fg_SqliteDecodeColumnList(Dependent.m_Values[3].f_GetAsType<NStr::CStr>(), KeyColumns);

				for (auto const &ChangedColumn : ChangedComparisonColumns)
				{
					bool bKeyColumn = false;
					for (auto const &KeyColumn : KeyColumns)
						bKeyColumn = bKeyColumn || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(KeyColumn, ChangedColumn);

					if (bKeyColumn || NPrivate::fg_SqlTextMayMentionSqliteColumn(DependentSql, ChangedColumn, true))
					{
						co_return DMibErrorDatabaseInstance
							(
								"SQLite unique index '{}' uses column '{}.{}' whose collation or affinity the schema changes, that it generates with another expression or stops "
								"generating, or that is generated from such a column; the rebuild would change what the index enforces"_f
								<< DependentName
								<< _Table.f_Name()
								<< ChangedColumn
							)
						;
					}
				}
			}

			if (bOwned || bKeyColumnDropped)
				continue;

			// The text scan doesn't resolve names, so it can't tell for certain that an expression or WHERE clause uses a dropped column. Such an index
			// refuses instead of going with the column, since dropping one that doesn't use it loses it silently.
			if (pMentionedDroppedColumn)
			{
				co_return DMibErrorDatabaseInstance
					(
						"SQLite index '{}' may use column '{}.{}' that the rebuild removes in an expression or WHERE clause; drop the index before applying the schema"_f
						<< DependentName
						<< _Table.f_Name()
						<< *pMentionedDroppedColumn
					)
				;
			}

			// An index expression or WHERE clause reads a name as a column of the table before it reads it as TRUE, FALSE or a double-quoted string, so a
			// column that the rebuild adds can take over a name that the kept SQL reads otherwise.
			for (auto const *pAddedColumn : AddedColumns)
			{
				if (!NPrivate::fg_SqlTextMayMentionSqliteColumn(DependentSql, *pAddedColumn, true))
					continue;

				co_return DMibErrorDatabaseInstance
					(
						"SQLite index '{}' reads '{}' as something other than a column, and the rebuild adds column '{}.{}'; drop the index before applying the schema"_f
						<< DependentName
						<< *pAddedColumn
						<< _Table.f_Name()
						<< *pAddedColumn
					)
				;
			}

			KeptObjects.m_DependentSql.f_InsertLast(DependentSql);
		}

		NContainer::TCVector<NStr::CStr const *> DeclaredPrimaryKey;
		for (auto const &Column : _Table.m_Columns)
		{
			if (fg_IsSet(Column.m_Flags, ESqlColumnFlag::mc_PrimaryKey))
				DeclaredPrimaryKey.f_InsertLast(&Column.f_Name());
		}
		for (auto const &Constraint : _Table.m_Constraints)
		{
			if (Constraint.m_Type == ESqlConstraintType::mc_PrimaryKey)
				DeclaredPrimaryKey.f_Insert(Constraint.m_Columns);
		}

		// A foreign key that leaves out the parent columns references the parent's primary key, so a replacement with another primary key would make such a
		// child refer to other rows. Schema declarations name the parent columns; the rebuilt table's own foreign keys come from its declaration.
		{
			auto LivePrimaryKey = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name FROM pragma_table_info(?1, 'main') WHERE pk > 0 ORDER BY pk"), TableValues);
			bool bSamePrimaryKey = DeclaredPrimaryKey.f_GetLen() == LivePrimaryKey.m_Rows.f_GetLen();
			for (umint iColumn = 0; bSamePrimaryKey && iColumn < DeclaredPrimaryKey.f_GetLen(); ++iColumn)
				bSamePrimaryKey = NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*DeclaredPrimaryKey[iColumn], LivePrimaryKey.m_Rows[iColumn].m_Values[0].f_GetAsType<NStr::CStr>());

			if (!bSamePrimaryKey)
			{
				auto ImplicitReferences = co_await _Database.f_SelectRaw
					(
						NStr::CStr
						(
							"SELECT m.name FROM sqlite_master AS m JOIN pragma_foreign_key_list(m.name) AS fk "
							"WHERE m.type = 'table' AND m.name <> ?1 COLLATE NOCASE AND fk.\"table\" = ?1 COLLATE NOCASE AND fk.\"to\" IS NULL LIMIT 1"
						)
						, TableValues
					)
				;
				if (!ImplicitReferences.m_Rows.f_IsEmpty())
				{
					co_return DMibErrorDatabaseInstance
						(
							"SQLite table '{}' references table '{}' without naming its columns, and the schema changes that table's primary key; the rebuild would make "
							"the references refer to other rows"_f
							<< ImplicitReferences.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>()
							<< _Table.f_Name()
						)
					;
				}
			}
		}

		// A foreign key compares child values under the parent column's collation and affinity. foreign_key_check refuses a reference that no longer
		// matches a key, but not one that matches other rows.
		{
			auto References = co_await _Database.f_SelectRaw
				(
					NStr::CStr
					(
						"SELECT m.name, fk.\"to\" FROM sqlite_master AS m JOIN pragma_foreign_key_list(m.name) AS fk "
						"WHERE m.type = 'table' AND m.name <> ?1 COLLATE NOCASE AND fk.\"table\" = ?1 COLLATE NOCASE"
					)
					, TableValues
				)
			;
			for (auto const &Reference : References.m_Rows)
			{
				NStr::CStr const &ChildName = Reference.m_Values[0].f_GetAsType<NStr::CStr>();
				bool bDeclaredChild = false;
				for (auto const &Table : _TargetSchema.m_Database.m_Tables)
					bDeclaredChild = bDeclaredChild || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Table.f_Name(), ChildName);

				if (bDeclaredChild)
					continue;

				NContainer::TCVector<NStr::CStr> ReferencedColumns;
				if (Reference.m_Values[1].f_GetTypeID() == ESqlValueType::mc_Text)
					ReferencedColumns.f_InsertLast(Reference.m_Values[1].f_GetAsType<NStr::CStr>());
				else
				{
					for (auto const *pColumn : DeclaredPrimaryKey)
						ReferencedColumns.f_InsertLast(*pColumn);
				}

				for (auto const &ReferencedColumn : ReferencedColumns)
				{
					bool bKept = !_pDroppedColumn || !NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(ReferencedColumn, *_pDroppedColumn);
					bool bDeclared = false;
					for (auto const &Column : _Table.m_Columns)
						bDeclared = bDeclared || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), ReferencedColumn);

					bool bChanged = false;
					for (auto const &ChangedColumn : ChangedComparisonColumns)
						bChanged = bChanged || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(ChangedColumn, ReferencedColumn);

					if (bKept && bDeclared && !bChanged)
						continue;

					co_return DMibErrorDatabaseInstance
						(
							"SQLite table '{}', which the schema does not declare, references column '{}.{}' that the rebuild removes, whose collation or affinity it "
							"changes or whose generated values it recomputes from changed columns; drop or change the foreign key before applying the schema"_f
							<< ChildName
							<< _Table.f_Name()
							<< ReferencedColumn
						)
					;
				}
			}
		}

		co_return fg_Move(KeptObjects);
	}

	// A declared index replaces the live index of the same name. Returns the name and SQL of a live unique index that the replacement doesn't keep enforcing, or
	// an empty string. The indexes that _pPreviousTable declares belong to the schema, so only the others are checked.
	auto fg_SqliteUniqueIndexWeakenedByDeclaration(CSQLiteDatabaseHandle &_Database, CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable)
		-> NConcurrency::TCWrapped<NStr::CStr>
	{
		using namespace NStr;

		NContainer::TCVector<CSqlValue> TableValues;
		TableValues.f_InsertLast(_Table.f_Name());
		auto LiveIndexes = co_await _Database.f_SelectRaw
			(
				NStr::CStr
				(
					"SELECT m.name, il.\"unique\", m.sql "
					"FROM sqlite_master AS m JOIN pragma_index_list(m.tbl_name) AS il ON il.name = m.name "
					"WHERE m.type = 'index' AND m.tbl_name = ? COLLATE NOCASE AND m.sql IS NOT NULL"
				)
				, TableValues
			)
		;
		for (auto const &Row : LiveIndexes.m_Rows)
		{
			if (Row.m_Values[1].f_GetAsType<int64>() == 0)
				continue;

			NStr::CStr const &IndexName = Row.m_Values[0].f_GetAsType<NStr::CStr>();
			bool bPreviouslyDeclared = false;
			if (_pPreviousTable)
			{
				for (auto const &PreviousIndex : _pPreviousTable->m_Indexes)
					bPreviouslyDeclared = bPreviouslyDeclared || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(PreviousIndex.f_Name(), IndexName);
			}

			if (bPreviouslyDeclared)
				continue;

			for (auto const &Index : _Table.m_Indexes)
			{
				if (!NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Index.f_Name(), IndexName))
					continue;

				// The replacement must enforce uniqueness for all values the live collations consider equal.
				// A full index can enforce the same key over the rows covered by a partial index.
				if (!Index.f_IsUnique() || !fg_SqliteKeyEnforces(fg_SqliteDeclaredIndexKey(_Table, Index.m_Columns), co_await fg_SqliteIndexKey(_Database, IndexName, NStr::CStr("main"))))
				{
					NStr::CStr Description = "'{}' ({})"_f << IndexName << Row.m_Values[2].f_GetAsType<NStr::CStr>();
					co_return fg_Move(Description);
				}
			}
		}

		co_return {};
	}

	// A unique index that _pPreviousTable doesn't declare, such as one an adopted table kept, is a rule the schema doesn't own, so a declared index of the same
	// name must not replace it with a weaker one.
	auto fg_SqliteCheckUntrackedUniqueIndexesKept(CSQLiteDatabaseHandle &_Database, CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable)
		-> NConcurrency::TCWrapped<void>
	{
		using namespace NStr;

		NStr::CStr ReplacedUniqueIndex = co_await fg_SqliteUniqueIndexWeakenedByDeclaration(_Database, _Table, _pPreviousTable);
		if (!ReplacedUniqueIndex.f_IsEmpty())
		{
			co_return DMibErrorDatabaseInstance
				(
					"SQLite table '{}' has unique index {} that the schema has not declared; replacing it with the declared index would drop its uniqueness"_f
					<< _Table.f_Name()
					<< ReplacedUniqueIndex
				)
			;
		}

		co_return {};
	}

	// Adopting a live table would drop constraints absent from the declaration. Compare them with SQLite's reported definitions from a temporary table.
	// Standalone indexes survive unless a declaration replaces them by name.
	// Only ordinary tables are adopted: a schema does not declare the name of a virtual table or its shadow tables, which a rebuild would make ordinary.
	auto fg_SqliteCheckNoUndeclaredConstraints(CSQLiteDatabaseHandle &_Database, CSqlTableDescription const &_Table) -> NConcurrency::TCWrapped<NException::CExceptionPointer>
	{
		using namespace NStr;

		NContainer::TCVector<NStr::CStr const *> AddedColumns;
		{
			NContainer::TCVector<CSqlValue> TableValues;
			TableValues.f_InsertLast(_Table.f_Name());
			auto LiveColumns = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, type, hidden FROM pragma_table_xinfo(?1, 'main') WHERE hidden <> 1"), TableValues);
			for (auto const &Column : _Table.m_Columns)
			{
				bool bLive = false;
				for (auto const &Row : LiveColumns.m_Rows)
					bLive = bLive || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), Row.m_Values[0].f_GetAsType<NStr::CStr>());

				if (!bLive)
					AddedColumns.f_InsertLast(&Column.f_Name());
			}

			for (auto const &Row : LiveColumns.m_Rows)
			{
				NStr::CStr const &ColumnName = Row.m_Values[0].f_GetAsType<NStr::CStr>();
				NStr::CStr const &LiveType = Row.m_Values[1].f_GetAsType<NStr::CStr>();
				bool bLiveStored = Row.m_Values[2].f_GetAsType<int64>() == 0;
				for (auto const &Column : _Table.m_Columns)
				{
					if (!NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), ColumnName))
						continue;

					// The rebuild computes a generated column instead of copying it, so it would replace the values of a column the live table stores. It copies
					// a column that the schema declares as ordinary, so a live generated column would stop following its expression.
					bool bGenerated = fg_SqliteColumnIsGenerated(Column);
					if (bGenerated && bLiveStored)
					{
						co_return DMibErrorDatabaseInstance
							(
								"SQLite table '{}' stores column '{}' that the schema declares as generated; adopting the table would replace its values"_f << _Table.f_Name() << ColumnName
							)
						;
					}

					if (!bGenerated && !bLiveStored)
					{
						co_return DMibErrorDatabaseInstance
							(
								"SQLite table '{}' generates column '{}' that the schema declares as ordinary; adopting the table would stop computing its values"_f
								<< _Table.f_Name()
								<< ColumnName
							)
						;
					}

					// Declarations create STORED generated columns, so the rebuild would store the values of a VIRTUAL one, which table_xinfo reports as hidden 2,
					// in every row.
					if (bGenerated && Row.m_Values[2].f_GetAsType<int64>() == 2)
					{
						co_return DMibErrorDatabaseInstance
							(
								"SQLite table '{}' computes generated column '{}' when it is read (VIRTUAL), and the schema declares it STORED; adopting the table would store "
								"its values in every row"_f
								<< _Table.f_Name()
								<< ColumnName
							)
						;
					}

					NException::CExceptionPointer pTypeException;
					NStr::CStr DeclaredType = fg_SqliteColumnType(Column.m_Type, pTypeException);
					if (pTypeException)
						co_return fg_Move(pTypeException);

					// A generated column holds its expression's value converted to the column's affinity, so only the same affinity keeps its values.
					ESqliteAffinity LiveAffinity = fg_SqliteTypeAffinity(LiveType);
					ESqliteAffinity DeclaredAffinity = fg_SqliteTypeAffinity(DeclaredType);
					if (bGenerated ? LiveAffinity != DeclaredAffinity : !fg_SqliteAffinityKeepsValues(LiveAffinity, DeclaredAffinity))
					{
						co_return DMibErrorDatabaseInstance
							(
								"SQLite table '{}' has column '{}' of type '{}' that the schema declares as {}; adopting the table would convert its values or keep their storage class"_f
								<< _Table.f_Name()
								<< ColumnName
								<< LiveType
								<< DeclaredType
							)
						;
					}
				}
			}
		}

		auto Live = co_await fg_SqliteConstraintShape(_Database, _Table.f_Name(), NStr::CStr("main"));

		// SQLite reads a name in a CHECK or generated expression as a column of the table before it reads it as TRUE, FALSE or a double-quoted string, so a
		// column that the declaration adds can take over a name that the live expression reads otherwise, and the rebuild would compute or check another
		// expression with the same text. The text scan doesn't resolve names, so it refuses every mention of an added column.
		{
			auto fAddedColumnChangesExpression = [&](NStr::CStr const &_ExpressionSql) -> NException::CExceptionPointer
				{
					for (auto const *pAddedColumn : AddedColumns)
					{
						if (!NPrivate::fg_SqlTextMayMentionSqliteColumn(_ExpressionSql, *pAddedColumn))
							continue;

						return DMibErrorDatabaseInstance
							(
								"SQLite table '{}' reads '{}' in ({}) as something other than a column, and the schema adds a column of that name; adopting the table would "
								"change what the expression computes"_f
								<< _Table.f_Name()
								<< *pAddedColumn
								<< _ExpressionSql
							)
						;
					}

					return {};
				}
			;

			for (auto const &Generated : Live.m_GeneratedExpressions)
			{
				if (auto pException = fAddedColumnChangesExpression(Generated.m_Expression.m_Sql))
					co_return fg_Move(pException);
			}

			for (auto const &Check : Live.m_Checks)
			{
				if (auto pException = fAddedColumnChangesExpression(Check.m_Sql))
					co_return fg_Move(pException);
			}
		}

		// A temporary table with the live name would shadow the live table for unqualified names in this connection. Declared expressions that qualify columns
		// with their table name fail here with an error, so declarations write them unqualified.
		NStr::CStr ScratchName = "__mib_adopt_check_" + _Table.f_Name();
		CSqlTableDescription ScratchTable = _Table;
		ScratchTable.m_pName = &ScratchName;
		NStr::CStr CreateScratchSql = co_await fg_SqliteCreateTable(ScratchTable, false);
		co_await _Database.f_Execute("CREATE TEMP TABLE " + CreateScratchSql.f_Extract(NStr::CStr("CREATE TABLE ").f_GetLen()));

		auto Declared = co_await fg_SqliteConstraintShape(_Database, ScratchName, NStr::CStr("temp"));

		// An INTEGER PRIMARY KEY stores no NULL because inserting NULL assigns a key. table_xinfo includes generated columns.
		NContainer::TCVector<NStr::CStr> DeclaredNotNullColumns;
		{
			NContainer::TCVector<CSqlValue> ScratchValues;
			ScratchValues.f_InsertLast(ScratchName);
			auto ScratchColumns = co_await _Database.f_SelectRaw
				(
					NStr::CStr
					(
						"SELECT name FROM pragma_table_xinfo(?1, 'temp') WHERE \"notnull\" OR (pk = 1 AND upper(type) = 'INTEGER' "
						"AND (SELECT count(*) FROM pragma_table_info(?1, 'temp') WHERE pk > 0) = 1)"
					)
					, ScratchValues
				)
			;
			for (auto const &Row : ScratchColumns.m_Rows)
				DeclaredNotNullColumns.f_InsertLast(Row.m_Values[0].f_GetAsType<NStr::CStr>());
		}

		CSqlRawResult DeclaredDefaults;
		{
			NContainer::TCVector<CSqlValue> ScratchValues;
			ScratchValues.f_InsertLast(ScratchName);
			DeclaredDefaults = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, dflt_value FROM pragma_table_xinfo(?1, 'temp') WHERE hidden = 0"), ScratchValues);
		}

		{
			NStr::CStr DropScratchSql;
			{
				NStr::CStr::CAppender Appender(DropScratchSql);
				Appender += "DROP TABLE temp.";
				fg_SqliteAppendQuotedIdentifier(Appender, ScratchName);
			}
			co_await _Database.f_Execute(DropScratchSql);
		}

		// The rebuild gives a column its declared default, so a live default that the declaration leaves out or changes would stop filling the rows that
		// inserts leave it out of. Defaults compare by their tokens, without the parentheses around a whole expression.
		{
			auto fEncodeDefault = [](NStr::CStr const &_DefaultSql)
				{
					auto Tokens = fg_SqliteNormalizedTokens(_DefaultSql);
					return fg_SqliteEncodeDefault(_DefaultSql, Tokens, 0, Tokens.f_GetLen());
				}
			;

			NContainer::TCVector<CSqlValue> TableValues;
			TableValues.f_InsertLast(_Table.f_Name());
			auto LiveDefaults = co_await _Database.f_SelectRaw
				(
					NStr::CStr("SELECT name, dflt_value FROM pragma_table_xinfo(?1, 'main') WHERE hidden = 0 AND dflt_value IS NOT NULL")
					, TableValues
				)
			;
			for (auto const &LiveDefault : LiveDefaults.m_Rows)
			{
				NStr::CStr const &ColumnName = LiveDefault.m_Values[0].f_GetAsType<NStr::CStr>();
				NStr::CStr const &LiveDefaultSql = LiveDefault.m_Values[1].f_GetAsType<NStr::CStr>();
				NStr::CStr DeclaredDefaultSql;
				bool bDeclared = false;
				for (auto const &Declared : DeclaredDefaults.m_Rows)
				{
					if (!NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Declared.m_Values[0].f_GetAsType<NStr::CStr>(), ColumnName))
						continue;

					bDeclared = true;
					if (Declared.m_Values[1].f_GetTypeID() == ESqlValueType::mc_Text)
						DeclaredDefaultSql = Declared.m_Values[1].f_GetAsType<NStr::CStr>();
				}

				// fg_SqliteCheckNoUndeclaredColumns refuses a column that the schema doesn't declare.
				if (!bDeclared || (!DeclaredDefaultSql.f_IsEmpty() && fEncodeDefault(DeclaredDefaultSql) == fEncodeDefault(LiveDefaultSql)))
					continue;

				co_return DMibErrorDatabaseInstance
					(
						"SQLite table '{}' fills column '{}' with a default that the schema does not declare ({}), and the schema declares '{}'; adopting the table would "
						"change it"_f
						<< _Table.f_Name()
						<< ColumnName
						<< LiveDefaultSql
						<< DeclaredDefaultSql
					)
				;
			}
		}

		// The rebuild computes generated columns with the declared expressions, so a different expression would replace every value of the column.
		for (auto const &LiveGenerated : Live.m_GeneratedExpressions)
		{
			for (auto const &DeclaredGenerated : Declared.m_GeneratedExpressions)
			{
				if (DeclaredGenerated.m_Column != LiveGenerated.m_Column || DeclaredGenerated.m_Expression.m_Expression == LiveGenerated.m_Expression.m_Expression)
					continue;

				co_return DMibErrorDatabaseInstance
					(
						"SQLite table '{}' generates column '{}' as ({}) but the schema declares ({}); adopting the table would replace its values"_f
						<< _Table.f_Name()
						<< LiveGenerated.m_Column
						<< LiveGenerated.m_Expression.m_Sql
						<< DeclaredGenerated.m_Expression.m_Sql
					)
				;
			}
		}

		auto fUndeclared = [&](NStr::CStr const &_Constraint) -> NException::CExceptionPointer
			{
				return DMibErrorDatabaseInstance
					(
						"SQLite table '{}' has constraint {} that the schema does not declare; adopting the table would drop it"_f << _Table.f_Name() << _Constraint
					)
				;
			}
		;

		if (!Live.m_PrimaryKey.f_IsEmpty() && !fg_SqliteKeyEnforces(Declared.m_PrimaryKey, Live.m_PrimaryKey))
			co_return fUndeclared("PRIMARY KEY ({})"_f << Live.m_PrimaryKeyDisplay);

		// Without AUTOINCREMENT, the replacement loses the sequence and can reuse keys of deleted rows.
		if (Live.m_bAutoIncrement && !Declared.m_bAutoIncrement)
			co_return fUndeclared("PRIMARY KEY ({}) AUTOINCREMENT"_f << Live.m_PrimaryKeyDisplay);

		// The comparison assumes declared constraints use ABORT. It cannot infer custom SQL that changes conflict handling.
		// A replacement can fail statements the old rule skipped or resolved.
		if (!Live.m_ConflictClauses.f_IsEmpty())
			co_return fUndeclared(Live.m_ConflictClauses[0]);

		NContainer::TCVector<CSqliteKey> DeclaredUniqueKeys = Declared.m_UniqueKeys;
		if (!Declared.m_PrimaryKey.f_IsEmpty())
			DeclaredUniqueKeys.f_InsertLast(Declared.m_PrimaryKey);

		for (auto const &Index : _Table.m_Indexes)
		{
			if (Index.f_IsUnique())
				DeclaredUniqueKeys.f_InsertLast(fg_SqliteDeclaredIndexKey(_Table, Index.m_Columns));
		}

		for (umint iUnique = 0; iUnique < Live.m_UniqueKeys.f_GetLen(); ++iUnique)
		{
			bool bDeclared = false;
			for (auto const &DeclaredKey : DeclaredUniqueKeys)
				bDeclared = bDeclared || fg_SqliteKeyEnforces(DeclaredKey, Live.m_UniqueKeys[iUnique]);

			if (!bDeclared)
				co_return fUndeclared("UNIQUE ({})"_f << Live.m_UniqueKeyDisplays[iUnique]);
		}

		// The comparison assumes declared foreign keys are immediate. It cannot infer custom deferral SQL.
		// Replacing a deferred key can move the check from commit to each statement.
		if (!Live.m_DeferredForeignKeys.f_IsEmpty())
			co_return fUndeclared(Live.m_DeferredForeignKeys[0]);

		for (auto const &LiveForeignKey : Live.m_ForeignKeys)
		{
			bool bDeclared = false;
			for (auto const &DeclaredForeignKey : Declared.m_ForeignKeys)
			{
				// Changing a foreign key action can change what parent updates or deletes do to child rows.
				if
				(
					DeclaredForeignKey.m_Table == LiveForeignKey.m_Table
					&& DeclaredForeignKey.m_From == LiveForeignKey.m_From
					&& DeclaredForeignKey.m_To == LiveForeignKey.m_To
					&& DeclaredForeignKey.m_OnUpdate == LiveForeignKey.m_OnUpdate
					&& DeclaredForeignKey.m_OnDelete == LiveForeignKey.m_OnDelete
				)
				{
					bDeclared = true;
				}
			}

			if (!bDeclared)
				co_return fUndeclared(LiveForeignKey.m_Display);
		}

		{
			NContainer::TCVector<CSqlValue> TableValues;
			TableValues.f_InsertLast(_Table.f_Name());
			auto LiveNotNullColumns = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name FROM pragma_table_xinfo(?1, 'main') WHERE \"notnull\""), TableValues);
			for (auto const &Row : LiveNotNullColumns.m_Rows)
			{
				NStr::CStr const &ColumnName = Row.m_Values[0].f_GetAsType<NStr::CStr>();
				bool bDeclared = false;
				for (auto const &DeclaredColumn : DeclaredNotNullColumns)
					bDeclared = bDeclared || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(DeclaredColumn, ColumnName);

				if (!bDeclared)
				{
					co_return DMibErrorDatabaseInstance
						(
							"SQLite table '{}' has NOT NULL on column '{}' that the schema does not declare; adopting the table would drop it"_f << _Table.f_Name() << ColumnName
						)
					;
				}
			}
		}

		// The rebuild gives a column its declared collation, which changes its comparisons and the collation of the indexes that keep the live definition.
		// As for keys, the declaration can replace BINARY with any collation, unless a generated column or CHECK uses the column: its comparisons follow the
		// collation, so the rebuild would recompute generated values and the CHECK could accept other values. fg_SqliteRebuildTable refuses the change for a
		// unique index that the table keeps.
		for (auto const &Column : _Table.m_Columns)
		{
			NStr::CStr ColumnName = fg_SqliteLowerAscii(Column.f_Name());
			NStr::CStr LiveCollation = fg_SqliteColumnCollation(Live.m_ColumnCollations, ColumnName);
			NStr::CStr DeclaredCollation = fg_SqliteColumnCollation(Declared.m_ColumnCollations, ColumnName);
			if (LiveCollation == DeclaredCollation)
				continue;

			if (LiveCollation != "BINARY")
				co_return fUndeclared("COLLATE {} on column '{}'"_f << LiveCollation << Column.f_Name());

			auto fCollationChangesExpression = [&](NStr::CStr const &_ExpressionSql) -> NException::CExceptionPointer
				{
					if (!NPrivate::fg_SqlTextMayMentionSqliteColumn(_ExpressionSql, Column.f_Name()))
						return {};

					return DMibErrorDatabaseInstance
						(
							"SQLite table '{}' uses column '{}' in ({}), and the schema changes its collation to {}; adopting the table would change that expression's results"_f
							<< _Table.f_Name()
							<< Column.f_Name()
							<< _ExpressionSql
							<< DeclaredCollation
						)
					;
				}
			;

			for (auto const &Generated : Live.m_GeneratedExpressions)
			{
				if (auto pException = fCollationChangesExpression(Generated.m_Expression.m_Sql))
					co_return fg_Move(pException);
			}

			for (auto const &Check : Live.m_Checks)
			{
				if (auto pException = fCollationChangesExpression(Check.m_Sql))
					co_return fg_Move(pException);
			}
		}

		NContainer::TCVector<bool> DeclaredCheckUsed;
		DeclaredCheckUsed.f_SetLen(Declared.m_Checks.f_GetLen());
		for (auto &bUsed : DeclaredCheckUsed)
			bUsed = false;

		for (auto const &LiveCheck : Live.m_Checks)
		{
			bool bDeclared = false;
			for (umint iDeclared = 0; iDeclared < Declared.m_Checks.f_GetLen() && !bDeclared; ++iDeclared)
			{
				if (!DeclaredCheckUsed[iDeclared] && Declared.m_Checks[iDeclared].m_Expression == LiveCheck.m_Expression)
				{
					DeclaredCheckUsed[iDeclared] = true;
					bDeclared = true;
				}
			}

			if (!bDeclared)
			{
				if (LiveCheck.m_Name.f_IsEmpty())
					co_return fUndeclared("CHECK ({})"_f << LiveCheck.m_Sql);

				co_return fUndeclared("'{}' (CHECK ({}))"_f << LiveCheck.m_Name << LiveCheck.m_Sql);
			}
		}

		NStr::CStr ReplacedUniqueIndex = co_await fg_SqliteUniqueIndexWeakenedByDeclaration(_Database, _Table, nullptr);
		if (!ReplacedUniqueIndex.f_IsEmpty())
			co_return fUndeclared(ReplacedUniqueIndex);

		co_return {};
	}

	// The prior schema owns explicit indexes by name on the declared table, even when live definitions differ. Name matching ignores ASCII case.
	// SQLite records no CREATE INDEX SQL for indexes it creates to enforce constraints.
	auto fg_SqliteDropRemovedIndexes(CSQLiteDatabaseHandle &_Database, CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable) -> NConcurrency::TCWrapped<void>
	{
		for (auto const &IndexName : fg_SqliteRemovedIndexes(_Table, _pPreviousTable))
		{
			NContainer::TCVector<CSqlValue> Values;
			Values.f_InsertLast(IndexName);
			Values.f_InsertLast(_Table.f_Name());
			auto Existing = co_await _Database.f_SelectRaw
				(
					NStr::CStr("SELECT name FROM sqlite_master WHERE type = 'index' AND name = ?1 COLLATE NOCASE AND tbl_name = ?2 COLLATE NOCASE AND sql IS NOT NULL")
					, Values
				)
			;
			if (Existing.m_Rows.f_IsEmpty())
				continue;

			NStr::CStr DropSql;
			{
				NStr::CStr::CAppender Appender(DropSql);
				Appender += "DROP INDEX ";
				fg_SqliteAppendQuotedIdentifier(Appender, Existing.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>());
			}
			co_await _Database.f_Execute(DropSql);
		}

		co_return {};
	}

	auto fg_SqliteSyncAdditiveSchema(CSQLiteDatabaseHandle &_Database, CSqlSchemaVersionDescription const &_Schema, CSqlSchemaVersionDescription const *_pPreviousSchema)
		-> NConcurrency::TCWrapped<void>
	{
		// Drop removed indexes first so another table can reuse their names.
		if (_pPreviousSchema)
		{
			for (auto const &Table : _Schema.m_Database.m_Tables)
				co_await fg_SqliteDropRemovedIndexes(_Database, Table, fg_SqliteFindTable(*_pPreviousSchema, Table.f_Name()));
		}

		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			if (!co_await _Database.f_HasTable(Table.f_Name()))
			{
				// f_HasTable ignores views, so IF NOT EXISTS could silently keep a view where a table is required.
				co_await _Database.f_Execute(co_await fg_SqliteCreateTable(Table, false));

				for (auto const &Index : Table.m_Indexes)
					co_await fg_SqliteEnsureIndex(_Database, Table, Index);

				continue;
			}

			bool bRebuild = co_await fg_SqliteTableNeedsRebuild(Table, _pPreviousSchema, co_await fg_SqliteTableIsWithoutRowid(_Database, Table.f_Name()));

			// An untracked table can lack declared constraints that SQLite cannot add in place.
			if (!_pPreviousSchema)
				bRebuild = true;

			NContainer::TCVector<CSqlColumnDescription const *> NewColumns;
			for (auto const &Column : Table.m_Columns)
			{
				// A column that an earlier version left out keeps its definition and values, so a version that declares it again with another
				// definition needs a migration that drops it. A rebuild refuses such a column.
				if (co_await _Database.f_HasColumn(Table.f_Name(), Column.f_Name()))
					continue;

				// A required column needs a default even on an empty table, so whether a version upgrades a database doesn't depend on the rows it holds.
				if (!Column.f_IsNullable() && fg_SqliteColumnDefaultSql(Column).f_IsEmpty() && !Column.f_IsPrimaryKey() && !fg_SqliteColumnIsGenerated(Column))
				{
					using namespace NStr;

					co_return DMibErrorDatabaseInstance("Cannot add required SQLite column '{}.{}' without a default value"_f << Table.f_Name() << Column.f_Name());
				}

				if (fg_SqliteColumnNeedsRebuildToAdd(Column))
					bRebuild = true;

				NewColumns.f_InsertLast(&Column);
			}

			// Adoption checks the tables without a prior declaration.
			if (CSqlTableDescription const *pPreviousTable = _pPreviousSchema ? fg_SqliteFindTable(*_pPreviousSchema, Table.f_Name()) : nullptr)
				co_await fg_SqliteCheckUntrackedUniqueIndexesKept(_Database, Table, pPreviousTable);

			if (bRebuild)
			{
				if (auto pException = co_await fg_SqliteCheckNoUndeclaredColumns(_Database, Table, {}, nullptr))
					co_return fg_Move(pException);

				// A table with no prior declaration needs adoption checks even when it first appears in a later version.
				if (!_pPreviousSchema || !fg_SqliteFindTable(*_pPreviousSchema, Table.f_Name()))
				{
					if (auto pException = co_await fg_SqliteCheckNoUndeclaredConstraints(_Database, Table))
						co_return fg_Move(pException);
				}

				co_await fg_SqliteRebuildTable(_Database, Table, _pPreviousSchema ? fg_SqliteFindTable(*_pPreviousSchema, Table.f_Name()) : nullptr, nullptr, _Schema, {});
			}
			else
			{
				for (auto const *pColumn : NewColumns)
					co_await _Database.f_Execute(co_await fg_SqliteAlterTableAddColumn(Table, *pColumn));
			}

			for (auto const &Index : Table.m_Indexes)
				co_await fg_SqliteEnsureIndex(_Database, Table, Index);
		}

		co_return {};
	}

	// Returns umint(-1) when no migration goes from _FromVersionID to _ToVersionID.
	umint fg_SqliteFindMigration(NContainer::TCVector<CSqlSchemaMigrationDescription> const &_Migrations, NStr::CStr const &_FromVersionID, NStr::CStr const &_ToVersionID)
	{
		for (auto const &Migration : _Migrations)
		{
			if (*Migration.m_pFromVersionID == _FromVersionID && *Migration.m_pToVersionID == _ToVersionID)
				return umint(&Migration - _Migrations.f_GetArray());
		}

		return umint(-1);
	}
}

namespace NMib::NSQL
{
	// SQLite folds ASCII case and shares one namespace between tables and indexes.
	// IF NOT EXISTS can skip a same-kind collision and still fails when a table collides with an index.
	NException::CExceptionPointer NPrivate::fg_SqliteValidateSchemaVersions(NContainer::TCVector<CSqlSchemaVersionDescription> const &_Versions)
	{
		using namespace NStr;

		auto fInsertUnique = [](NContainer::TCSet<NStr::CStr> &o_Names, NStr::CStr const &_Name)
			{
				NStr::CStr Key = _Name;
				ch8 *pKey = Key.f_GetStrUniqueWritable();
				for (aint iChar = 0; iChar < Key.f_GetLen(); ++iChar)
				{
					if (pKey[iChar] >= 'A' && pKey[iChar] <= 'Z')
						pKey[iChar] = ch8(pKey[iChar] - 'A' + 'a');
				}
				if (o_Names.f_FindEqual(Key))
					return false;

				o_Names[fg_Move(Key)];
				return true;
			}
		;

		for (umint iVersion = 0; iVersion < _Versions.f_GetLen(); ++iVersion)
		{
			auto const &Version = _Versions[iVersion];

			// An empty ID means there is no applied version.
			if (Version.f_ID().f_IsEmpty())
				return DMibErrorDatabaseInstance("SQL schema version ID cannot be empty");

			// A repeated ID would hide the later applied version in lookups.
			for (umint iOther = 0; iOther < iVersion; ++iOther)
			{
				if (_Versions[iOther].f_ID() == Version.f_ID())
					return DMibErrorDatabaseInstance("SQL schema version ID '{}' is used more than once"_f << Version.f_ID());
			}

			NContainer::TCSet<NStr::CStr> RelationNames;
			for (auto const &Table : Version.m_Database.m_Tables)
			{
				if (!fInsertUnique(RelationNames, Table.f_Name()))
					return DMibErrorDatabaseInstance("SQLite table name '{}' collides with another table or index name"_f << Table.f_Name());

				NContainer::TCSet<NStr::CStr> ColumnNames;
				for (auto const &Column : Table.m_Columns)
				{
					if (!fInsertUnique(ColumnNames, Column.f_Name()))
						return DMibErrorDatabaseInstance("SQLite column name '{}.{}' collides with another column name"_f << Table.f_Name() << Column.f_Name());

					if (Column.f_IsGeneratedOnAnyBackend() && !fg_SqliteColumnIsGenerated(Column))
						return DMibErrorDatabaseInstance("SQL column '{}.{}' is generated on another backend but has no SQLite generated expression"_f << Table.f_Name() << Column.f_Name());
				}
			}

			for (auto const &Table : Version.m_Database.m_Tables)
			{
				// Constraints are matched across versions by name, so a duplicate would hide the later constraint.
				NContainer::TCSet<NStr::CStr> ConstraintNames;
				for (auto const &Constraint : Table.m_Constraints)
				{
					if (!fInsertUnique(ConstraintNames, Constraint.f_Name()))
						return DMibErrorDatabaseInstance("SQLite table '{}' declares constraint '{}' more than once"_f << Table.f_Name() << Constraint.f_Name());
				}

				for (auto const &Index : Table.m_Indexes)
				{
					if (!fInsertUnique(RelationNames, Index.f_Name()))
						return DMibErrorDatabaseInstance("SQLite index name '{}' collides with another table or index name"_f << Index.f_Name());
				}
			}
		}

		return {};
	}

	// The plan lists the statements of a migration for review and is not runnable as it is. The statements that record versions have unbound
	// parameters, and the plan has no transaction and leaves foreign key enforcement as it is, which a table rebuild needs turned off so that
	// dropping the scratch table does not delete or retarget child rows. f_ApplySchema applies migrations with those safeguards.
	NConcurrency::TCWrapped<CSqlSchemaMigrationPlan> fg_SqlitePlanSchemaMigration(ICSqlSchemaVersions const &_SchemaVersions, NStr::CStr const *_pCurrentVersionID)
	{
		using namespace NStr;
		using namespace NPrivate;

		CSqlSchemaMigrationPlan Plan;
		NContainer::TCVector<CSqlSchemaVersionDescription> Versions = _SchemaVersions.f_DescribeVersions();
		NContainer::TCVector<CSqlSchemaMigrationDescription> Migrations = _SchemaVersions.f_DescribeMigrations();
		if (Versions.f_IsEmpty())
			co_return fg_Move(Plan);

		if (auto pException = fg_SqliteValidateSchemaVersions(Versions))
			co_return fg_Move(pException);

		NStr::CStr CurrentVersionID = _pCurrentVersionID ? *_pCurrentVersionID : NStr::CStr();
		umint iCurrentVersion = umint(-1);
		if (!CurrentVersionID.f_IsEmpty())
		{
			for (umint iVersion = 0; iVersion < Versions.f_GetLen(); ++iVersion)
			{
				if (Versions[iVersion].f_ID() == CurrentVersionID)
				{
					iCurrentVersion = iVersion;
					break;
				}
			}

			if (iCurrentVersion == umint(-1))
			{
				Plan.m_Warnings.f_InsertLast("Current schema version '{}' is not present in the compiled schema versions"_f << CurrentVersionID);
				co_return fg_Move(Plan);
			}
		}

		Plan.m_Statements.f_InsertLast(fg_SqliteCreateSchemaVersionTableSql());
		if (CurrentVersionID.f_IsEmpty())
		{
			// The initial plan uses conditional creation without reading the catalog, so it can skip existing definitions without checking compatibility.
			Plan.m_Statements.f_InsertLast(co_await fg_SqliteSyncAdditiveSchemaStatements(Versions[Versions.f_GetLen() - 1], nullptr));
			for (umint iVersion = 0; iVersion < Versions.f_GetLen(); ++iVersion)
				Plan.m_Statements.f_InsertLast(fg_SqliteInsertSchemaVersionSql());

			co_return fg_Move(Plan);
		}

		if (iCurrentVersion == Versions.f_GetLen() - 1)
			co_return fg_Move(Plan);

		for (umint iVersion = iCurrentVersion + 1; iVersion < Versions.f_GetLen(); ++iVersion)
		{
			auto const &PreviousVersion = Versions[iVersion - 1];
			auto const &NextVersion = Versions[iVersion];
			CSqlitePlannedSchemaStorage PlannedSchemaStorage;
			CSqlSchemaVersionDescription PlannedPreviousVersion = PreviousVersion;
			if (umint iMigration = fg_SqliteFindMigration(Migrations, PreviousVersion.f_ID(), NextVersion.f_ID()); iMigration != umint(-1))
			{
				auto const &Migration = Migrations[iMigration];
				if (auto pException = fg_SqliteValidateRenameAfterRebuild(Migration))
					co_return fg_Move(pException);

				for (auto const &Operation : Migration.m_Operations)
				{
					Plan.m_Statements.f_InsertLast(co_await fg_SqliteMigrationOperationStatements(Migration, Operation, NextVersion, &PlannedPreviousVersion));
					// The plan's statements for a column drop rebuild the table.
					fg_SqliteApplyMigrationOperationToPlannedSchema(PlannedPreviousVersion, Migration, Operation, NextVersion, PlannedSchemaStorage, true);
				}
			}

			Plan.m_Statements.f_InsertLast(co_await fg_SqliteSyncAdditiveSchemaStatements(NextVersion, &PlannedPreviousVersion));
			Plan.m_Statements.f_InsertLast(fg_SqliteInsertSchemaVersionSql());
		}

		co_return fg_Move(Plan);
	}
}
