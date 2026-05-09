// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresDatabase_Migration.h"

namespace NMib::NSQL::NPrivate
{
	CSqlTableDescription const *fg_PostgresFindTable(CSqlSchemaVersionDescription const &_Schema, NStr::CStr const &_TableName)
	{
		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			if (Table.f_Name() == _TableName)
				return &Table;
		}

		return nullptr;
	}

	CSqlTableDescription *fg_PostgresFindTable(CSqlSchemaVersionDescription &_Schema, NStr::CStr const &_TableName)
	{
		for (auto &Table : _Schema.m_Database.m_Tables)
		{
			if (Table.f_Name() == _TableName)
				return &Table;
		}

		return nullptr;
	}

	void fg_PostgresRenameColumnReference(NContainer::TCVector<NStr::CStr const *> &_Columns, NStr::CStr const *_pOldName, NStr::CStr const *_pNewName)
	{
		for (auto &pColumn : _Columns)
		{
			if (*pColumn == *_pOldName)
				pColumn = _pNewName;
		}
	}

	void fg_PostgresRemoveForeignKeyConstraints(CSqlTableDescription &_Table)
	{
		for (umint iConstraint = _Table.m_Constraints.f_GetLen(); iConstraint-- > 0;)
		{
			if (_Table.m_Constraints[iConstraint].m_Type == ESqlConstraintType::mc_ForeignKey)
				_Table.m_Constraints.f_Remove(iConstraint);
		}
	}

	NStr::CStr fg_PostgresDropConstraintIfExistsSql(CSqlTableDescription const &_Table, CSqlConstraintDescription const &_Constraint)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "ALTER TABLE ";
			fg_PostgresAppendQuotedIdentifier(Appender, _Table.f_Name());
			Appender += " DROP CONSTRAINT IF EXISTS ";
			fg_PostgresAppendQuotedIdentifier(Appender, _Constraint.f_Name());
		}

		return Sql;
	}

	NStr::CStr fg_PostgresRenameConstraintSql(CSqlTableDescription const &_Table, NStr::CStr const &_OldName, NStr::CStr const &_NewName)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "ALTER TABLE ";
			fg_PostgresAppendQuotedIdentifier(Appender, _Table.f_Name());
			Appender += " RENAME CONSTRAINT ";
			fg_PostgresAppendQuotedIdentifier(Appender, _OldName);
			Appender += " TO ";
			fg_PostgresAppendQuotedIdentifier(Appender, _NewName);
		}

		return Sql;
	}

	// The catalog distinguishes column references from keywords such as between. Only the offline plan falls back to scanning the expression.
	void fg_PostgresRemoveConstraintsForColumn
		(
			CSqlTableDescription &_Table
			, NStr::CStr const &_ColumnName
			, NContainer::TCVector<NStr::CStr> const *_pLiveDroppedChecks
			, CPostgresPlannedSchemaStorage &o_Storage
		)
	{
		for (umint iConstraint = _Table.m_Constraints.f_GetLen(); iConstraint-- > 0;)
		{
			auto const &Constraint = _Table.m_Constraints[iConstraint];
			bool bReferencesColumn = false;
			if (Constraint.m_Type == ESqlConstraintType::mc_Check && _pLiveDroppedChecks)
			{
				for (auto const &DroppedCheck : *_pLiveDroppedChecks)
					bReferencesColumn = bReferencesColumn || DroppedCheck == Constraint.f_Name();
			}
			else if (Constraint.m_Type == ESqlConstraintType::mc_Check)
				bReferencesColumn = NPrivate::fg_SqlTextMentionsPostgresColumn(Constraint.f_CheckSql(), _ColumnName);

			for (NStr::CStr const *pColumn : Constraint.m_Columns)
			{
				if (pColumn && *pColumn == _ColumnName)
				{
					bReferencesColumn = true;
					break;
				}
			}

			if (!bReferencesColumn)
				continue;

			if (Constraint.m_Type == ESqlConstraintType::mc_Check)
				o_Storage.m_StoppedChecks.f_InsertLast({.m_TableName = _Table.f_Name(), .m_Name = Constraint.f_Name()});

			_Table.m_Constraints.f_Remove(iConstraint);
		}
	}

	// Keep columns until their scheduled drop because intervening operations may read them. _pPlannedTable describes the table just before
	// _Operation in _Migration.
	auto fg_PostgresRebuildTableKeepingLaterDrops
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

		// Follow intervening table renames when looking for later drops.
		NStr::CStr const *pTableName = _Operation.m_pTableName;
		umint iOperation = umint(&_Operation - _Migration.m_Operations.f_GetArray());
		for (umint iLater = iOperation + 1; iLater < _Migration.m_Operations.f_GetLen(); ++iLater)
		{
			auto const &Later = _Migration.m_Operations[iLater];
			if (Later.m_Type == ESqlSchemaMigrationOperationType::mc_RenameTable && *Later.m_pOldName == *pTableName)
				pTableName = Later.m_pNewName;
			else if (Later.m_Type == ESqlSchemaMigrationOperationType::mc_DropTable && *Later.m_pTableName == *pTableName)
				break;

			if (Later.m_Type != ESqlSchemaMigrationOperationType::mc_DropColumn || *Later.m_pTableName != *pTableName)
				continue;

			CSqlColumnDescription const *pPlannedColumn = nullptr;
			for (auto const &Column : _pPlannedTable->m_Columns)
			{
				if (Column.f_Name() == *Later.m_pOldName)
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
				if (Column.f_Name() == *Later.m_pOldName)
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

			// Constraints on a replacement column can reject values in the old column. Apply them only after the drop.
			for (umint iConstraint = Table.m_Constraints.f_GetLen(); iConstraint-- > 0;)
			{
				auto const &Constraint = Table.m_Constraints[iConstraint];
				bool bUsesColumn = Constraint.m_Type == ESqlConstraintType::mc_Check && NPrivate::fg_SqlTextMentionsPostgresColumn(Constraint.f_CheckSql(), *Later.m_pOldName);
				for (NStr::CStr const *pColumn : Constraint.m_Columns)
					bUsesColumn = bUsesColumn || (pColumn && *pColumn == *Later.m_pOldName);

				if (bUsesColumn)
					Table.m_Constraints.f_Remove(iConstraint);
			}

			for (umint iIndex = Table.m_Indexes.f_GetLen(); iIndex-- > 0;)
			{
				bool bUsesColumn = false;
				for (NStr::CStr const *pColumn : Table.m_Indexes[iIndex].m_Columns)
					bUsesColumn = bUsesColumn || (pColumn && *pColumn == *Later.m_pOldName);

				if (bUsesColumn)
					Table.m_Indexes.f_Remove(iIndex);
			}
		}

		return Table;
	}

	// Constraint names are unique within a table. A declaration using the same name can replace a foreign key with a different rule.
	bool fg_PostgresSchemaDeclaresConstraint(CSqlSchemaVersionDescription const &_Schema, NStr::CStr const &_ChildTable, NStr::CStr const &_ConstraintName)
	{
		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			if (Table.f_Name() != _ChildTable)
				continue;

			for (auto const &Constraint : Table.m_Constraints)
			{
				if (Constraint.f_Name() == _ConstraintName)
					return true;
			}
		}

		return false;
	}

	// Follow the table through the remaining operations. An empty name means the migration drops it. _Operation must belong to _Migration.
	NStr::CStr fg_PostgresTableNameAfterMigration(CSqlSchemaMigrationDescription const &_Migration, CSqlSchemaMigrationOperationDescription const &_Operation, NStr::CStr const &_TableName)
	{
		NStr::CStr TableName = _TableName;
		umint iOperation = umint(&_Operation - _Migration.m_Operations.f_GetArray());
		for (umint iLater = iOperation + 1; iLater < _Migration.m_Operations.f_GetLen(); ++iLater)
		{
			auto const &Later = _Migration.m_Operations[iLater];
			if (Later.m_Type == ESqlSchemaMigrationOperationType::mc_RenameTable && *Later.m_pOldName == TableName)
				TableName = *Later.m_pNewName;
			else if (Later.m_Type == ESqlSchemaMigrationOperationType::mc_DropTable && *Later.m_pTableName == TableName)
				return {};
		}

		return TableName;
	}

	// Look up the target definition under the table's final name. Another table can take the old name. _Operation must belong to _Migration.
	auto fg_PostgresFindRebuildTarget
		(
			CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaMigrationOperationDescription const &_Operation
			, CSqlSchemaVersionDescription const &_TargetSchema
		)
		-> CSqlTableDescription const *
	{
		NStr::CStr FinalTableName = fg_PostgresTableNameAfterMigration(_Migration, _Operation, *_Operation.m_pTableName);
		return fg_PostgresFindTable(_TargetSchema, FinalTableName.f_IsEmpty() ? *_Operation.m_pTableName : FinalTableName);
	}

	void fg_PostgresApplyMigrationOperationToPlannedSchema
		(
			CSqlSchemaVersionDescription &_Schema
			, CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaMigrationOperationDescription const &_Operation
			, CSqlSchemaVersionDescription const &_TargetSchema
			, NContainer::TCVector<NStr::CStr> const *_pLiveDroppedChecks
			, CPostgresPlannedSchemaStorage &o_Storage
		)
	{
		switch (_Operation.m_Type)
		{
		case ESqlSchemaMigrationOperationType::mc_RenameTable:
			if (CSqlTableDescription *pTable = fg_PostgresFindTable(_Schema, *_Operation.m_pOldName))
				pTable->m_pName = _Operation.m_pNewName;

			for (auto &StoppedCheck : o_Storage.m_StoppedChecks)
			{
				if (StoppedCheck.m_TableName == *_Operation.m_pOldName)
					StoppedCheck.m_TableName = *_Operation.m_pNewName;
			}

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
			if (CSqlTableDescription *pTable = fg_PostgresFindTable(_Schema, *_Operation.m_pTableName))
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
					fg_PostgresRenameColumnReference(Index.m_Columns, _Operation.m_pOldName, _Operation.m_pNewName);

				for (auto &Constraint : pTable->m_Constraints)
					fg_PostgresRenameColumnReference(Constraint.m_Columns, _Operation.m_pOldName, _Operation.m_pNewName);

				for (auto &Column : pTable->m_Columns)
				{
					CNonPortableColumnOptions const *pOptions = Column.f_NonPortableOptions(NStr::gc_Str<"postgres">.m_Str);
					if (!pOptions || pOptions->m_pGeneratedSql->f_IsEmpty())
						continue;

					NStr::CStr Renamed = NPrivate::fg_SqlTextRenameIdentifier(*pOptions->m_pGeneratedSql, *_Operation.m_pOldName, *_Operation.m_pNewName);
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

				for (auto &Constraint : pTable->m_Constraints)
				{
					if (Constraint.m_Type != ESqlConstraintType::mc_Check)
						continue;

					NStr::CStr Renamed = NPrivate::fg_SqlTextRenameIdentifier(Constraint.f_CheckSql(), *_Operation.m_pOldName, *_Operation.m_pNewName);
					if (Renamed == Constraint.f_CheckSql())
						continue;

					Constraint.m_pCheckSql = o_Storage.m_Strings.f_InsertLast(NStorage::TCUniquePointer<NStr::CStr>(fg_Construct(fg_Move(Renamed)))).f_Get();
				}
			}

			for (auto &Table : _Schema.m_Database.m_Tables)
			{
				for (auto &Constraint : Table.m_Constraints)
				{
					if (Constraint.m_Type == ESqlConstraintType::mc_ForeignKey && Constraint.f_ReferencedTable() == *_Operation.m_pTableName)
						fg_PostgresRenameColumnReference(Constraint.m_ReferencedColumns, _Operation.m_pOldName, _Operation.m_pNewName);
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

			for (umint iCheck = o_Storage.m_StoppedChecks.f_GetLen(); iCheck-- > 0;)
			{
				if (o_Storage.m_StoppedChecks[iCheck].m_TableName == *_Operation.m_pTableName)
					o_Storage.m_StoppedChecks.f_Remove(iCheck);
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_DropColumn:
			if (CSqlTableDescription *pTable = fg_PostgresFindTable(_Schema, *_Operation.m_pTableName))
			{
				for (umint iColumn = 0; iColumn < pTable->m_Columns.f_GetLen(); ++iColumn)
				{
					if (pTable->m_Columns[iColumn].f_Name() == *_Operation.m_pOldName)
					{
						pTable->m_Columns.f_Remove(iColumn);
						break;
					}
				}

				fg_PostgresRemoveConstraintsForColumn(*pTable, *_Operation.m_pOldName, _pLiveDroppedChecks, o_Storage);
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_RebuildTable:
			if (CSqlTableDescription const *pTarget = fg_PostgresFindRebuildTarget(_Migration, _Operation, _TargetSchema))
			{
				if (CSqlTableDescription *pPlanned = fg_PostgresFindTable(_Schema, *_Operation.m_pTableName))
				{
					*pPlanned = fg_PostgresRebuildTableKeepingLaterDrops(_Migration, _Operation, *pTarget, pPlanned);
					fg_PostgresRemoveForeignKeyConstraints(*pPlanned);
				}
			}

			// Retain the declarations for keys that will be restored from their saved definitions so the additive pass can detect removals and renames.
			for (auto &Table : _Schema.m_Database.m_Tables)
			{
				NStr::CStr FinalTableName = fg_PostgresTableNameAfterMigration(_Migration, _Operation, Table.f_Name());
				for (umint iConstraint = Table.m_Constraints.f_GetLen(); iConstraint-- > 0;)
				{
					auto const &Constraint = Table.m_Constraints[iConstraint];
					if (Constraint.m_Type != ESqlConstraintType::mc_ForeignKey || Constraint.f_ReferencedTable() != *_Operation.m_pTableName)
						continue;

					if (!FinalTableName.f_IsEmpty() && fg_PostgresSchemaDeclaresConstraint(_TargetSchema, FinalTableName, Constraint.f_Name()))
						Table.m_Constraints.f_Remove(iConstraint);
				}
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_UpdateColumnSql: break;
		}
	}
}
