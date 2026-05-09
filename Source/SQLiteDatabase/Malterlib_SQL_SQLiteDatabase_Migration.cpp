// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_SQLiteDatabase_Migration.h"

namespace NMib::NSQL::NPrivate
{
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
					"Cannot update column '{}.{}' before it exists. Add the column in an earlier schema version"_f << *_Operation.m_pTableName << *_Operation.m_pNewName
				)
			;
		}

		co_return _Database.f_Execute(fg_SqliteUpdateColumnSql(_Operation));
	}

	// Guard against losing undeclared columns. _pRemovableTable allows a rebuild to discard previously declared columns. _DroppedColumns
	// also allows columns that this operation drops or that the rebuild keeps until a later drop.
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
						"SQLite table '{}' has column '{}' that the schema does not declare. Declare the column to keep its data or explicitly drop it before rebuilding the table"_f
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

				// SQLite checks views during the rename. Drop views that still refer to a removed table before applying the migration.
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
					// When the backend rebuilds the table to drop a column, it applies the target constraints. Run any backfill they require first.
					CSqlTableDescription const *pPlannedTable = fg_SqliteFindTable(_PlannedSchema, *_Operation.m_pTableName);
					CSqlTableDescription Table = fg_SqliteRebuildTableKeepingLaterDrops(_Migration, _Operation, *pTable, pPlannedTable);

					auto DroppedColumns = fg_SqliteLaterDroppedColumns(_Migration, _Operation);
					DroppedColumns.f_InsertLast(_Operation.m_pOldName);
					if (auto pException = co_await fg_SqliteCheckNoUndeclaredColumns(_Database, Table, DroppedColumns, nullptr))
						co_return fg_Move(pException);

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

	// Track each change so later operations see the schema they run against.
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
				// When a replacement takes a dropped table's name, SQLite rewrites references to that name on subsequent renames.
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

	// Match declared indexes by table and name, ignoring ASCII case. Indexes that enforce constraints have no CREATE INDEX text in
	// sqlite_master.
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
				// A column omitted in an earlier version can still hold data. Drop it explicitly before reusing its name with a different
				// definition.
				if (co_await _Database.f_HasColumn(Table.f_Name(), Column.f_Name()))
					continue;

				// Require a default even on an empty table so the same migration works on populated tables.
				if (!Column.f_IsNullable() && fg_SqliteColumnDefaultSql(Column).f_IsEmpty() && !Column.f_IsPrimaryKey() && !fg_SqliteColumnIsGenerated(Column))
				{
					using namespace NStr;

					co_return DMibErrorDatabaseInstance("Cannot add required SQLite column '{}.{}' without a default value"_f << Table.f_Name() << Column.f_Name());
				}

				if (fg_SqliteColumnNeedsRebuildToAdd(Column))
					bRebuild = true;

				NewColumns.f_InsertLast(&Column);
			}

			if (CSqlTableDescription const *pPreviousTable = _pPreviousSchema ? fg_SqliteFindTable(*_pPreviousSchema, Table.f_Name()) : nullptr)
				co_await fg_SqliteCheckUntrackedUniqueIndexesKept(_Database, Table, pPreviousTable);

			if (bRebuild)
			{
				if (auto pException = co_await fg_SqliteCheckNoUndeclaredColumns(_Database, Table, {}, nullptr))
					co_return fg_Move(pException);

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
}
