// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_SQLiteDatabase_Migration.h"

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

	// A rebuild copies columns by name and can discard the source of a later rename. The backend also rebuilds the table for a column drop.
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
							"Rename '{}.{}' before a rebuild or column drop. If the new name is taken, free it in an earlier schema version"_f << *Rename.m_pTableName << *Rename.m_pOldName
						)
					;
				}
			}
		}

		return {};
	}

	// Use the table's final name to find its target definition. Another table can take the original name. If a later operation drops the table,
	// look up its name at the rebuild. _Operation must belong to _Migration.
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

	// Find later drops on the same table across renames. A column recreated under the name dropped by _Operation is a new column. _Operation
	// must belong to _Migration.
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

	// Keep columns until their scheduled drop because intervening operations may read them. _pPlannedTable describes the table just before
	// _Operation in _Migration.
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

			// The replacement column's constraints and indexes may reject values in the old column. Apply them only after the drop.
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

	// Use the exact spelling from the previous schema for migration operations. SQLite may accept a different spelling that the plan fails to
	// match.
	// A live column can be absent from the plan. The backend still rebuilds the table when the migration drops that column.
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

				// A column drop can add columns when it rebuilds the table from the target definition. Record the rebuilt definition for later
				// operations and rebuild checks. The preview also uses it to avoid generating a duplicate ADD COLUMN.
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
			if (CSqlTableDescription const *pTarget = fg_SqliteFindRebuildTarget(_Migration, _Operation, _TargetSchema))
			{
				if (CSqlTableDescription *pPlanned = fg_SqliteFindTable(_Schema, *_Operation.m_pTableName))
					*pPlanned = fg_SqliteRebuildTableKeepingLaterDrops(_Migration, _Operation, *pTarget, pPlanned);
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_UpdateColumnSql: break;
		}
	}
}
