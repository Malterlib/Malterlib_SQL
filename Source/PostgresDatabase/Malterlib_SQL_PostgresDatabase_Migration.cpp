// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresDatabase_Migration.h"

namespace NMib::NSQL::NPrivate
{
	// A rebuild discards columns missing from the replacement. _RemovableColumns distinguishes intentional drops from possible loss of data
	// added outside the schema.
	auto fg_PostgresCheckNoUndeclaredColumns(NConcurrency::TCActor<CPostgresClientActor> _Client, CSqlTableDescription _Table, NContainer::TCVector<NStr::CStr> _RemovableColumns)
		-> NConcurrency::TCFuture<void>
	{
		using namespace NStr;

		// The lock lasts until the schema transaction ends, so another session cannot add a column between this check and the rebuild that would drop it.
		NStr::CStr LockSql;
		{
			NStr::CStr::CAppender Appender(LockSql);
			Appender += "LOCK TABLE ";
			fg_PostgresAppendQuotedIdentifier(Appender, _Table.f_Name());
			Appender += " IN ACCESS EXCLUSIVE MODE";
		}
		co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(LockSql));

		NContainer::TCVector<CPostgresValue> Values;
		Values.f_InsertLast(_Table.f_Name());
		auto Result = co_await _Client
			(
				&CPostgresClientActor::f_ExecuteWithParameters
				, NStr::CStr("SELECT column_name::text FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1")
				, fg_Move(Values)
			)
		;

		for (auto const &Row : Result.m_Rows)
		{
			NStr::CStr LiveColumn = Row.m_Values[0].f_GetAsType<NStr::CStr>();
			bool bDeclared = false;
			for (auto const &Column : _Table.m_Columns)
			{
				if (Column.f_Name() == LiveColumn)
				{
					bDeclared = true;
					break;
				}
			}

			for (auto const &RemovableColumn : _RemovableColumns)
				bDeclared = bDeclared || RemovableColumn == LiveColumn;

			if (!bDeclared)
			{
				co_return DMibErrorDatabaseInstance
					(
						"PostgreSQL table '{}' has column '{}' that the schema does not declare. Rebuilding would drop the column"_f << _Table.f_Name() << LiveColumn
					)
				;
			}
		}

		co_return {};
	}

	// Use the planned schema as it stands immediately before _Operation. The target schema describes the end of the migration, so resolve any
	// intervening renames before looking up a replacement.
	auto fg_PostgresApplyMigrationOperation
		(
			NConcurrency::TCActor<CPostgresClientActor> _Client
			, CSqlSchemaMigrationOperationDescription _Operation
			, NStorage::TCSharedPointer<NContainer::TCVector<CPostgresChildForeignKey>> _pChildForeignKeys
			, NStorage::TCOptional<CSqlTableDescription> _RebuildTable
			, NContainer::TCVector<NStr::CStr> _RemovableColumns
			, NContainer::TCVector<NStr::CStr> _RemovedIndexes
			, NContainer::TCVector<NStr::CStr> _AddedIndexes
			, NStorage::TCOptional<CSqlTableDescription> _PlannedTable
			, CSqlSchemaVersionDescription _PlannedSchema
			, CSqlSchemaVersionDescription _TargetSchema
			, NContainer::TCVector<CSqlSchemaMigrationOperationDescription> _LaterOperations
		)
		-> NConcurrency::TCFuture<void>
	{
		switch (_Operation.m_Type)
		{
		case ESqlSchemaMigrationOperationType::mc_RenameTable:
			if (co_await fg_PostgresHasTable(_Client, *_Operation.m_pOldName))
			{
				if (co_await fg_PostgresHasTable(_Client, *_Operation.m_pNewName))
				{
					co_return DMibErrorDatabaseInstance
						(
							NStr::CStr::CFormat("Cannot rename PostgreSQL table '{}' to '{}': both tables exist") << *_Operation.m_pOldName << *_Operation.m_pNewName
						)
					;
				}

				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresRenameTable(_Operation));

				// Track both ends of a detached key through renames. Another table can take the old name before the key is restored.
				if (!_pChildForeignKeys->f_IsEmpty())
				{
					auto Result = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT current_schema()::text"));
					NStr::CStr CurrentSchema = Result.m_Rows.f_GetLen() == 1 ? Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() : NStr::CStr();
					for (auto &ChildForeignKey : *_pChildForeignKeys)
					{
						if (ChildForeignKey.m_ChildSchema == CurrentSchema && ChildForeignKey.m_ChildTable == *_Operation.m_pOldName)
							ChildForeignKey.m_ChildTable = *_Operation.m_pNewName;

						if (ChildForeignKey.m_ParentTable == *_Operation.m_pOldName)
						{
							ChildForeignKey.m_ParentTable = *_Operation.m_pNewName;
							ChildForeignKey.m_Definition = NPrivate::fg_PostgresForeignKeyRenameReferencedTable(ChildForeignKey.m_Definition, *_Operation.m_pNewName);
						}
					}
				}
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_RenameColumn:
			if (co_await fg_PostgresHasColumn(_Client, *_Operation.m_pTableName, *_Operation.m_pOldName))
			{
				if (co_await fg_PostgresHasColumn(_Client, *_Operation.m_pTableName, *_Operation.m_pNewName))
				{
					co_return DMibErrorDatabaseInstance
						(
							NStr::CStr::CFormat("Cannot rename PostgreSQL column '{}.{}' to '{}': both columns exist")
							<< *_Operation.m_pTableName
							<< *_Operation.m_pOldName
							<< *_Operation.m_pNewName
						)
					;
				}

				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresRenameColumn(_Operation));
				co_await fg_PostgresUpdateDeferredForeignKeys(_Client, _pChildForeignKeys, *_Operation.m_pTableName, *_Operation.m_pOldName, *_Operation.m_pNewName);
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_RebuildTable:
			{
				if (!_RebuildTable)
					co_return DMibErrorDatabaseInstance(NStr::CStr::CFormat("Cannot rebuild PostgreSQL table that is not present in target schema: {}") << *_Operation.m_pTableName);

				CSqlTableDescription const *pTable = &*_RebuildTable;

				// An earlier parent rebuild can remove a foreign key before the child rebuild reads the catalog.
				NContainer::TCVector<NStr::CStr> DetachedForeignKeys;
				if (!_pChildForeignKeys->f_IsEmpty())
				{
					auto Result = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT current_schema()::text"));
					NStr::CStr CurrentSchema = Result.m_Rows.f_GetLen() == 1 ? Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() : NStr::CStr();
					for (auto const &ChildForeignKey : *_pChildForeignKeys)
					{
						if (ChildForeignKey.m_ChildSchema != CurrentSchema || ChildForeignKey.m_ChildTable != pTable->f_Name() || ChildForeignKey.m_bCreatedByDeclaration)
							continue;

						DetachedForeignKeys.f_InsertLast(ChildForeignKey.m_Name);

						NStr::CStr FinalChildTable = fg_PostgresTableNameAfterOperations(_LaterOperations, ChildForeignKey.m_ChildTable);
						if (!FinalChildTable.f_IsEmpty() && fg_PostgresSchemaDeclaresConstraint(_TargetSchema, FinalChildTable, ChildForeignKey.m_Name))
							continue;

						bool bDeclared = false;
						if (_PlannedTable)
						{
							auto pDeclared = fg_PostgresFindConstraint(&*_PlannedTable, ChildForeignKey.m_Name);
							bDeclared
								= pDeclared
								&& pDeclared->m_Type == ESqlConstraintType::mc_ForeignKey
								&& pDeclared->f_ReferencedTable() == ChildForeignKey.m_ParentTable
								&& co_await fg_PostgresForeignKeyMatchesDeclaration(_Client, *pDeclared, ChildForeignKey.m_Definition)
							;
						}
						else if (!ChildForeignKey.m_Comment)
						{
							for (auto const &Constraint : pTable->m_Constraints)
							{
								if (bDeclared || Constraint.m_Type != ESqlConstraintType::mc_ForeignKey || Constraint.f_ReferencedTable() != ChildForeignKey.m_ParentTable)
									continue;

								bDeclared = co_await fg_PostgresForeignKeyMatchesDeclaration(_Client, Constraint, ChildForeignKey.m_Definition);
							}
						}

						if (bDeclared)
							continue;

						co_return DMibErrorDatabaseInstance
							(
								NStr::CStr::CFormat
								(
									"PostgreSQL table '{}' has foreign key '{}' ({}) with no matching declaration for this rebuild. "
									"Rebuilding the child after its parent would drop the key"
								)
								<< pTable->f_Name()
								<< ChildForeignKey.m_Name
								<< ChildForeignKey.m_Definition
							)
						;
					}

					// A rebuilt child gets its keys from the target schema. Keep the saved key for checking backfills only. Restoring it could
					// reintroduce a removed constraint.
					for (auto &ChildForeignKey : *_pChildForeignKeys)
					{
						if (ChildForeignKey.m_ChildSchema == CurrentSchema && ChildForeignKey.m_ChildTable == pTable->f_Name())
							ChildForeignKey.m_bCreatedByDeclaration = true;
					}
				}

				// The replacement has no foreign keys until the backend adds them from the schema. Track backfills during that gap even for
				// keys the target omits.
				NContainer::TCVector<CPostgresChildForeignKey> OwnForeignKeys;
				if (co_await fg_PostgresHasTable(_Client, pTable->f_Name()))
				{
					co_await fg_PostgresCheckNoUndeclaredColumns(_Client, *pTable, fg_Move(_RemovableColumns));

					{
						NStr::CStr OwnForeignKeysSql;
						{
							NStr::CStr::CAppender Appender(OwnForeignKeysSql);
							Appender +=
								"SELECT nsp.nspname::text, rel.relname::text, con.conname::text, pg_get_constraintdef(con.oid), "
								"ARRAY(SELECT att.attname::text FROM unnest(con.confkey) WITH ORDINALITY AS key(attnum, ord) "
								"JOIN pg_attribute att ON att.attrelid = con.confrelid AND att.attnum = key.attnum ORDER BY key.ord), Parent_.relname::text "
								"FROM pg_constraint con JOIN pg_class rel ON rel.oid = con.conrelid JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace "
								"JOIN pg_class AS Parent_ ON Parent_.oid = con.confrelid "
								"WHERE con.contype = 'f' AND con.conparentid = 0 AND con.confupdtype <> 'a' AND Parent_.relnamespace = rel.relnamespace "
								"AND con.conrelid = quote_ident("
							;
							fg_PostgresAppendStringLiteral(Appender, pTable->f_Name());
							Appender += ")::regclass ORDER BY con.oid";
						}

						auto Result = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(OwnForeignKeysSql));
						for (auto const &Row : Result.m_Rows)
						{
							CPostgresChildForeignKey OwnForeignKey;
							OwnForeignKey.m_ChildSchema = Row.m_Values[0].f_GetAsType<NStr::CStr>();
							OwnForeignKey.m_ChildTable = Row.m_Values[1].f_GetAsType<NStr::CStr>();
							OwnForeignKey.m_Name = Row.m_Values[2].f_GetAsType<NStr::CStr>();
							OwnForeignKey.m_Definition = Row.m_Values[3].f_GetAsType<NStr::CStr>();
							OwnForeignKey.m_ReferencedColumns = fg_PostgresArrayValues(Row.m_Values[4].f_GetAsType<TCPostgresArray<NStr::CStr>>());
							OwnForeignKey.m_ParentTable = Row.m_Values[5].f_GetAsType<NStr::CStr>();
							OwnForeignKey.m_bUpdateActs = true;
							OwnForeignKey.m_bCreatedByDeclaration = true;
							OwnForeignKeys.f_InsertLast(fg_Move(OwnForeignKey));
						}
					}

					if (!_PlannedTable)
						co_await fg_PostgresCheckNoUndeclaredConstraints(_Client, *pTable);

					for (auto const &Index : pTable->m_Indexes)
					{
						bool bAdded = false;
						for (auto const &AddedIndex : _AddedIndexes)
							bAdded = bAdded || AddedIndex == Index.f_Name();

						if (bAdded && co_await fg_PostgresLiveIndexOfDeclaration(_Client, *pTable, Index) == EPostgresLiveIndex::mc_Unique)
							co_return fg_PostgresUntrackedUniqueIndexReplacedError(*pTable, Index);
					}
				}

				// An earlier version may have stopped declaring a column that remains on disk. Keep the column available to intervening
				// operations until its scheduled drop.
				NContainer::TCVector<NStr::CStr> KeptColumns;
				for (auto const &DroppedColumn : fg_PostgresColumnsDroppedByOperations(_LaterOperations, pTable->f_Name()))
				{
					bool bDescribed = false;
					for (auto const &Column : pTable->m_Columns)
						bDescribed = bDescribed || Column.f_Name() == DroppedColumn;
					for (auto const &KeptColumn : KeptColumns)
						bDescribed = bDescribed || KeptColumn == DroppedColumn;

					if (!bDescribed)
						KeptColumns.f_InsertLast(DroppedColumn);
				}

				auto ChildForeignKeys = co_await fg_PostgresRebuildTable
					(
						_Client
						, *pTable
						, fg_Move(_RemovedIndexes)
						, fg_Move(_PlannedTable)
						, fg_Move(_PlannedSchema)
						, fg_Move(_TargetSchema)
						, fg_Move(DetachedForeignKeys)
						, fg_Move(_LaterOperations)
						, fg_Move(KeptColumns)
					)
				;
				for (auto &ChildForeignKey : ChildForeignKeys)
					_pChildForeignKeys->f_InsertLast(fg_Move(ChildForeignKey));
				for (auto &OwnForeignKey : OwnForeignKeys)
					_pChildForeignKeys->f_InsertLast(fg_Move(OwnForeignKey));

				break;
			}
		case ESqlSchemaMigrationOperationType::mc_DropTable:
			if (co_await fg_PostgresHasTable(_Client, *_Operation.m_pTableName))
			{
				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresDropTable(*_Operation.m_pTableName));

				// A captured key of the dropped child would otherwise be replayed on a table that later takes its name.
				co_await fg_PostgresForgetDeferredForeignKeys(_Client, _pChildForeignKeys, *_Operation.m_pTableName);

				// Restoring a reference to a dropped parent by name could bind child rows to an unrelated table. Check whether the schema
				// supplies a replacement key or a later operation removes the child dependency.
				if (!_pChildForeignKeys->f_IsEmpty())
				{
					auto Result = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT current_schema()::text"));
					NStr::CStr CurrentSchema = Result.m_Rows.f_GetLen() == 1 ? Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() : NStr::CStr();
					for (auto const &ChildForeignKey : *_pChildForeignKeys)
					{
						if (ChildForeignKey.m_ParentTable != *_Operation.m_pTableName || ChildForeignKey.m_bCreatedByDeclaration)
							continue;

						if (ChildForeignKey.m_ChildSchema == CurrentSchema)
						{
							NStr::CStr FinalChildTable = fg_PostgresTableNameAfterOperations(_LaterOperations, ChildForeignKey.m_ChildTable);
							if
							(
								FinalChildTable.f_IsEmpty()
								|| fg_PostgresSchemaDeclaresConstraint(_TargetSchema, FinalChildTable, ChildForeignKey.m_Name)
								|| fg_PostgresOperationsRebuildTable(_LaterOperations, ChildForeignKey.m_ChildTable)
							)
							{
								continue;
							}
						}

						co_return DMibErrorDatabaseInstance
							(
								NStr::CStr::CFormat
								(
									"PostgreSQL table '{}.{}' has foreign key '{}' ({}) to table '{}', which the migration rebuilds and "
									"then drops. The schema does not declare the key. Drop or change the key before applying the schema"
								)
								<< ChildForeignKey.m_ChildSchema
								<< ChildForeignKey.m_ChildTable
								<< ChildForeignKey.m_Name
								<< ChildForeignKey.m_Definition
								<< *_Operation.m_pTableName
							)
						;
					}
				}
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_DropColumn:
			if (co_await fg_PostgresHasColumn(_Client, *_Operation.m_pTableName, *_Operation.m_pOldName))
			{
				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresDropColumn(_Operation));
				co_await fg_PostgresUpdateDeferredForeignKeys(_Client, _pChildForeignKeys, *_Operation.m_pTableName, *_Operation.m_pOldName, NStr::CStr());
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_UpdateColumnSql:
			if (co_await fg_PostgresHasTable(_Client, *_Operation.m_pTableName))
			{
				// The additive pass runs after migration operations, so a backfill can use only a column that already exists.
				if (!co_await fg_PostgresHasColumn(_Client, *_Operation.m_pTableName, *_Operation.m_pNewName))
				{
					co_return DMibErrorDatabaseInstance
						(
							NStr::CStr::CFormat("Cannot update column '{}.{}' before it exists. Add the column in an earlier schema version")
							<< *_Operation.m_pTableName
							<< *_Operation.m_pNewName
						)
					;
				}

				// A backfill can also change stored generated columns that use the updated column. Check both kinds of change before restoring
				// detached foreign keys.
				if (!_pChildForeignKeys->f_IsEmpty())
				{
					auto Result = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT current_schema()::text"));
					NStr::CStr CurrentSchema = Result.m_Rows.f_GetLen() == 1 ? Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() : NStr::CStr();

					NContainer::TCVector<NStr::CStr> ChangedColumns;
					ChangedColumns.f_InsertLast(*_Operation.m_pNewName);
					{
						NStr::CStr GeneratedSql;
						{
							NStr::CStr::CAppender Appender(GeneratedSql);
							Appender += "SELECT DISTINCT Column_.attname::text FROM pg_attribute AS Column_ "
								"LEFT JOIN pg_attrdef AS Default_ ON Default_.adrelid = Column_.attrelid AND Default_.adnum = Column_.attnum "
								"JOIN pg_depend AS Depend_ ON Depend_.refclassid = 'pg_class'::regclass AND Depend_.refobjid = Column_.attrelid "
								"AND ((Depend_.classid = 'pg_attrdef'::regclass AND Depend_.objid = Default_.oid) OR (Depend_.classid = 'pg_class'::regclass "
								"AND Depend_.objid = Column_.attrelid AND Depend_.objsubid = Column_.attnum)) "
								"JOIN pg_attribute AS Used_ ON Used_.attrelid = Depend_.refobjid AND Used_.attnum = Depend_.refobjsubid "
								"WHERE Column_.attgenerated <> '' AND Column_.attnum > 0 AND NOT Column_.attisdropped AND Used_.attnum <> Column_.attnum AND Column_.attrelid = "
							;
							Appender += fg_PostgresTableReference(*_Operation.m_pTableName);
							Appender += "::regclass AND Used_.attname = ";
							fg_PostgresAppendStringLiteral(Appender, *_Operation.m_pNewName);
						}

						auto GeneratedResult = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(GeneratedSql));
						for (auto const &Row : GeneratedResult.m_Rows)
							ChangedColumns.f_InsertLast(Row.m_Values[0].f_GetAsType<NStr::CStr>());
					}

					for (auto &ChildForeignKey : *_pChildForeignKeys)
					{
						if (ChildForeignKey.m_bUpdateActs && ChildForeignKey.m_ParentTable == *_Operation.m_pTableName)
						{
							for (auto const &ReferencedColumn : ChildForeignKey.m_ReferencedColumns)
								ChildForeignKey.m_bReferencedValuesChanged = ChildForeignKey.m_bReferencedValuesChanged || ChangedColumns.f_Contains(ReferencedColumn) >= 0;
						}

						if (ChildForeignKey.m_ChildSchema != CurrentSchema || ChildForeignKey.m_ChildTable != *_Operation.m_pTableName)
							continue;

						aint iReferences = NPrivate::fg_PostgresForeignKeyFindReferences(ChildForeignKey.m_Definition);
						if (iReferences < 0)
							continue;

						for (auto const &ChangedColumn : ChangedColumns)
						{
							if (NPrivate::fg_SqlTextMentionsPostgresColumn(ChildForeignKey.m_Definition.f_Left(umint(iReferences)), ChangedColumn))
								ChildForeignKey.m_bChildUpdated = true;
						}
					}
				}

				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresUpdateColumnSql(_Operation));
			}

			break;
		}

		co_return {};
	}

	// A rebuild copies columns by name and can discard the source of a later rename.
	NException::CExceptionPointer fg_PostgresValidateRenameAfterRebuild(CSqlSchemaMigrationDescription const &_Migration)
	{
		using namespace NStr;

		for (umint iRebuild = 0; iRebuild < _Migration.m_Operations.f_GetLen(); ++iRebuild)
		{
			auto const &Rebuild = _Migration.m_Operations[iRebuild];
			if (Rebuild.m_Type != ESqlSchemaMigrationOperationType::mc_RebuildTable)
				continue;

			NStr::CStr const *pTableName = Rebuild.m_pTableName;
			for (umint iRename = iRebuild + 1; iRename < _Migration.m_Operations.f_GetLen(); ++iRename)
			{
				auto const &Rename = _Migration.m_Operations[iRename];
				if (Rename.m_Type == ESqlSchemaMigrationOperationType::mc_RenameTable && *Rename.m_pOldName == *pTableName)
					pTableName = Rename.m_pNewName;
				else if (Rename.m_Type == ESqlSchemaMigrationOperationType::mc_DropTable && *Rename.m_pTableName == *pTableName)
					break;
				else if (Rename.m_Type == ESqlSchemaMigrationOperationType::mc_RenameColumn && *Rename.m_pTableName == *pTableName)
					return DMibErrorDatabaseInstance("Rename '{}.{}' before rebuilding. Free the new name in an earlier version if taken"_f << *Rename.m_pTableName << *Rename.m_pOldName);
			}
		}

		return {};
	}

	// The previous schema identifies standalone indexes by table and name. A constraint owns its backing index.
	auto fg_PostgresDropRemovedIndexes(NConcurrency::TCActor<CPostgresClientActor> _Client, CSqlTableDescription _Table, NContainer::TCVector<NStr::CStr> _IndexNames)
		-> NConcurrency::TCFuture<void>
	{
		for (auto const &IndexName : _IndexNames)
		{
			NContainer::TCVector<CPostgresValue> Values;
			Values.f_InsertLast(IndexName);
			Values.f_InsertLast(_Table.f_Name());
			auto Result = co_await _Client
				(
					&CPostgresClientActor::f_ExecuteWithParameters
					, NStr::CStr
					(
						"SELECT 1 FROM pg_index idx JOIN pg_class ic ON ic.oid = idx.indexrelid JOIN pg_namespace ns ON ns.oid = ic.relnamespace "
						"JOIN pg_class tbl ON tbl.oid = idx.indrelid WHERE ic.relname = $1 AND ns.nspname = current_schema() AND tbl.relname = $2 "
						"AND NOT EXISTS (SELECT 1 FROM pg_constraint con WHERE con.contype IN ('p', 'u', 'x') AND con.conindid = idx.indexrelid)"
					)
					, fg_Move(Values)
				)
			;
			if (Result.m_Rows.f_IsEmpty())
				continue;

			NStr::CStr DropSql;
			{
				NStr::CStr::CAppender Appender(DropSql);
				Appender += "DROP INDEX ";
				fg_PostgresAppendQuotedIdentifier(Appender, IndexName);
			}
			co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(DropSql));
		}

		co_return {};
	}

	// Find the original table by following each candidate through the migration. A dropped table has no successor even when another table takes
	// its name.
	auto fg_PostgresFindPreviousTableOfTarget(CSqlSchemaVersionDescription const &_PreviousSchema, CSqlSchemaMigrationDescription const &_Migration, NStr::CStr const &_TargetTableName)
		-> CSqlTableDescription const *
	{
		for (auto const &PreviousTable : _PreviousSchema.m_Database.m_Tables)
		{
			NStr::CStr TableName = PreviousTable.f_Name();
			bool bDropped = false;
			for (auto const &Operation : _Migration.m_Operations)
			{
				if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_RenameTable && *Operation.m_pOldName == TableName)
					TableName = *Operation.m_pNewName;
				else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_DropTable && *Operation.m_pTableName == TableName)
				{
					bDropped = true;
					break;
				}
			}

			if (!bDropped && TableName == _TargetTableName)
				return &PreviousTable;
		}

		return nullptr;
	}

	bool fg_PostgresSchemaDeclaresIndexName(CSqlSchemaVersionDescription const &_Schema, NStr::CStr const &_Name)
	{
		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			for (auto const &Index : Table.m_Indexes)
			{
				if (Index.f_Name() == _Name)
					return true;
			}

			for (auto const &Constraint : Table.m_Constraints)
			{
				if ((Constraint.m_Type == ESqlConstraintType::mc_PrimaryKey || Constraint.m_Type == ESqlConstraintType::mc_Unique) && Constraint.f_Name() == _Name)
					return true;
			}
		}

		return false;
	}

	auto fg_PostgresChecksUsingColumn(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _TableName, NStr::CStr _ColumnName)
		-> NConcurrency::TCFuture<NContainer::TCVector<NStr::CStr>>
	{
		NContainer::TCVector<CPostgresValue> Values;
		Values.f_InsertLast(fg_Move(_TableName));
		Values.f_InsertLast(fg_Move(_ColumnName));
		auto Result = co_await _Client
			(
				&CPostgresClientActor::f_ExecuteWithParameters
				, NStr::CStr
				(
					"SELECT Constraint_.conname::text FROM pg_constraint Constraint_ JOIN pg_attribute Attribute_ ON Attribute_.attrelid = Constraint_.conrelid "
					"WHERE Constraint_.conrelid = to_regclass(quote_ident($1)) AND Constraint_.contype = 'c' AND Attribute_.attname = $2 "
					"AND Attribute_.attnum = ANY (Constraint_.conkey)"
				)
				, fg_Move(Values)
			)
		;

		NContainer::TCVector<NStr::CStr> Checks;
		for (auto const &Row : Result.m_Rows)
			Checks.f_InsertLast(Row.m_Values[0].f_GetAsType<NStr::CStr>());

		co_return fg_Move(Checks);
	}

	auto fg_PostgresApplyMigrationOperations
		(
			NConcurrency::TCActor<CPostgresClientActor> _Client
			, CSqlSchemaMigrationDescription _Migration
			, CSqlSchemaVersionDescription _PreviousSchema
			, CSqlSchemaVersionDescription _TargetSchema
		)
		-> NConcurrency::TCFuture<NContainer::TCVector<NContainer::TCVector<NStr::CStr>>>
	{
		if (auto pException = fg_PostgresValidateRenameAfterRebuild(_Migration))
			co_return fg_Move(pException);

		// Each rebuild compares the live constraints against the plan, so include earlier operations and constraint renames.
		CSqlSchemaVersionDescription PlannedSchema = _PreviousSchema;
		CPostgresPlannedSchemaStorage PlannedSchemaStorage;

		// Free index names the target schema reuses before any rebuild creates an index. Defer other drops because foreign keys can depend
		// on those indexes until a parent rebuild detaches the keys.
		// If the migration drops the table that owns a needed name, drop it before rebuilding the other table.
		for (auto const &Table : _TargetSchema.m_Database.m_Tables)
		{
			CSqlTableDescription const *pPreviousTable = fg_PostgresFindPreviousTableOfTarget(_PreviousSchema, _Migration, Table.f_Name());
			if (!pPreviousTable)
				continue;

			NContainer::TCVector<NStr::CStr> MovedIndexes;
			for (auto const &IndexName : fg_PostgresRemovedIndexes(Table, pPreviousTable))
			{
				if (fg_PostgresSchemaDeclaresIndexName(_TargetSchema, IndexName))
					MovedIndexes.f_InsertLast(IndexName);
			}

			co_await fg_PostgresDropRemovedIndexes(_Client, *pPreviousTable, fg_Move(MovedIndexes));

			// A primary key or UNIQUE constraint gives its name to its backing index. Rename the live constraint early if the target
			// schema reuses its old index name.
			for (auto const &Constraint : Table.m_Constraints)
			{
				if (Constraint.m_Type != ESqlConstraintType::mc_PrimaryKey && Constraint.m_Type != ESqlConstraintType::mc_Unique)
					continue;

				if (fg_PostgresTableHasConstraint(pPreviousTable, Constraint.f_Name()))
					continue;

				auto pRenamedConstraint = fg_PostgresRenamedConstraint(Table, pPreviousTable, Constraint);
				if (!pRenamedConstraint || !fg_PostgresSchemaDeclaresIndexName(_TargetSchema, pRenamedConstraint->f_Name()))
					continue;

				if (!co_await fg_PostgresHasConstraint(_Client, pPreviousTable->f_Name(), pRenamedConstraint->f_Name()))
					continue;

				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresRenameConstraintSql(*pPreviousTable, pRenamedConstraint->f_Name(), Constraint.f_Name()));

				if (CSqlTableDescription *pPlannedTable = fg_PostgresFindTable(PlannedSchema, pPreviousTable->f_Name()))
				{
					for (auto &PlannedConstraint : pPlannedTable->m_Constraints)
					{
						if (PlannedConstraint.f_Name() == pRenamedConstraint->f_Name())
							PlannedConstraint.m_pName = Constraint.m_pName;
					}
				}
			}
		}

		NStorage::TCSharedPointer<NContainer::TCVector<CPostgresChildForeignKey>> pChildForeignKeys = fg_Construct();
		NContainer::TCVector<NContainer::TCVector<NStr::CStr>> LiveDroppedChecks;
		LiveDroppedChecks.f_SetLen(_Migration.m_Operations.f_GetLen());
		for (umint iOperation = 0; iOperation < _Migration.m_Operations.f_GetLen(); ++iOperation)
		{
			auto const &Operation = _Migration.m_Operations[iOperation];
			if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_DropColumn)
				LiveDroppedChecks[iOperation] = co_await fg_PostgresChecksUsingColumn(_Client, *Operation.m_pTableName, *Operation.m_pOldName);

			NContainer::TCVector<CSqlSchemaMigrationOperationDescription> LaterOperations;
			for (umint iLater = iOperation + 1; iLater < _Migration.m_Operations.f_GetLen(); ++iLater)
				LaterOperations.f_InsertLast(_Migration.m_Operations[iLater]);

			NStorage::TCOptional<CSqlTableDescription> RebuildTable;
			NStorage::TCOptional<CSqlTableDescription> PlannedTable;
			NContainer::TCVector<NStr::CStr> RemovableColumns;
			NContainer::TCVector<NStr::CStr> RemovedIndexes;
			NContainer::TCVector<NStr::CStr> AddedIndexes;
			if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_RebuildTable)
			{
				CSqlTableDescription const *pPlannedTable = fg_PostgresFindTable(PlannedSchema, *Operation.m_pTableName);
				if (pPlannedTable)
					PlannedTable = *pPlannedTable;

				if (CSqlTableDescription const *pTargetTable = fg_PostgresFindRebuildTarget(_Migration, Operation, _TargetSchema))
				{
					RebuildTable = fg_PostgresRebuildTableKeepingLaterDrops(_Migration, Operation, *pTargetTable, pPlannedTable);
					RemovedIndexes = fg_PostgresRemovedIndexes(*RebuildTable, pPlannedTable);
					AddedIndexes = fg_PostgresAddedIndexes(*RebuildTable, pPlannedTable);
				}

				if (pPlannedTable)
				{
					for (auto const &Column : pPlannedTable->m_Columns)
						RemovableColumns.f_InsertLast(Column.f_Name());
				}

				for (auto &DroppedColumn : fg_PostgresColumnsDroppedByOperations(LaterOperations, *Operation.m_pTableName))
					RemovableColumns.f_InsertLast(fg_Move(DroppedColumn));
			}

			co_await fg_PostgresApplyMigrationOperation
				(
					_Client
					, Operation
					, pChildForeignKeys
					, fg_Move(RebuildTable)
					, fg_Move(RemovableColumns)
					, fg_Move(RemovedIndexes)
					, fg_Move(AddedIndexes)
					, fg_Move(PlannedTable)
					, PlannedSchema
					, _TargetSchema
					, fg_Move(LaterOperations)
				)
			;
			fg_PostgresApplyMigrationOperationToPlannedSchema(PlannedSchema, _Migration, Operation, _TargetSchema, &LiveDroppedChecks[iOperation], PlannedSchemaStorage);
		}

		// Later rebuilds can change referenced keys, so restore the captured foreign keys after all migration operations.
		co_await fg_PostgresRestoreChildForeignKeys(_Client, fg_Move(*pChildForeignKeys), _TargetSchema);

		co_return fg_Move(LiveDroppedChecks);
	}

	auto fg_PostgresSyncAdditiveSchema
		(
			NConcurrency::TCActor<CPostgresClientActor> _Client
			, CSqlSchemaVersionDescription _Schema
			, CSqlSchemaVersionDescription const *_pPreviousSchema
			, NContainer::TCVector<CPostgresStoppedCheck> _StoppedChecks
		)
		-> NConcurrency::TCFuture<void>
	{
		using namespace NStr;

		// Free names for other tables first. If a child foreign key depends on a unique index being renamed, rebuild the parent so the backend
		// can detach the key before dropping the index.
		if (_pPreviousSchema)
		{
			for (auto const &Table : _Schema.m_Database.m_Tables)
				co_await fg_PostgresDropRemovedIndexes(_Client, Table, fg_PostgresRemovedIndexes(Table, fg_PostgresFindTable(*_pPreviousSchema, Table.f_Name())));
		}

		// Check all tables to be adopted before rebuilding any of them. A parent rebuild can temporarily remove a foreign key needed to check
		// the child. Keep external DDL away from these tables during schema application.
		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			if (_pPreviousSchema && fg_PostgresFindTable(*_pPreviousSchema, Table.f_Name()))
				continue;

			if (!co_await fg_PostgresHasTable(_Client, Table.f_Name()))
				continue;

			co_await fg_PostgresCheckNoUndeclaredColumns(_Client, Table, {});
			co_await fg_PostgresCheckNoUndeclaredConstraints(_Client, Table);
		}

		// Renaming a primary key or UNIQUE constraint frees its index name for new tables. The backend processes renames in declaration order.
		// Split conflicting renames across migrations if a name would still be in use.
		if (_pPreviousSchema)
		{
			for (auto const &Table : _Schema.m_Database.m_Tables)
			{
				CSqlTableDescription const *pPreviousTable = fg_PostgresFindTable(*_pPreviousSchema, Table.f_Name());
				if (!pPreviousTable || !co_await fg_PostgresHasTable(_Client, Table.f_Name()))
					continue;

				for (auto const &Constraint : Table.m_Constraints)
				{
					if (Constraint.m_Type != ESqlConstraintType::mc_PrimaryKey && Constraint.m_Type != ESqlConstraintType::mc_Unique)
						continue;

					if (fg_PostgresTableHasConstraint(pPreviousTable, Constraint.f_Name()))
						continue;

					auto pRenamedConstraint = fg_PostgresRenamedConstraint(Table, pPreviousTable, Constraint);
					if (!pRenamedConstraint)
						continue;

					if (!co_await fg_PostgresHasConstraint(_Client, Table.f_Name(), Constraint.f_Name()))
					{
						co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresRenameConstraintSql(Table, pRenamedConstraint->f_Name(), Constraint.f_Name()));
						continue;
					}

					// An early rename can leave only the new name. Accept it only if it identifies the expected key type and columns.
					if
					(
						co_await fg_PostgresHasConstraint(_Client, Table.f_Name(), pRenamedConstraint->f_Name())
						|| !co_await fg_PostgresLiveKeyConstraintMatches(_Client, Table.f_Name(), Constraint)
					)
					{
						co_return DMibErrorDatabaseInstance
							(
								"PostgreSQL table '{}' already has constraint '{}'. The schema expects this name for constraint '{}' "
								"after a rename, but the live constraints do not match that change"_f
								<< Table.f_Name()
								<< Constraint.f_Name()
								<< pRenamedConstraint->f_Name()
							)
						;
					}
				}
			}
		}

		// An earlier drop or rebuild may have removed keys that still appear in the recorded schema.
		NContainer::TCSet<NStr::CStr> CreatedTables;

		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			CSqlTableDescription const *pPreviousTable = _pPreviousSchema ? fg_PostgresFindTable(*_pPreviousSchema, Table.f_Name()) : nullptr;
			if (!co_await fg_PostgresHasTable(_Client, Table.f_Name()))
			{
				// A materialized view or sequence can hold the name without appearing in information_schema.tables. Let that collision fail the creation.
				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresCreateTable(Table, false, false));
				CreatedTables[Table.f_Name()];

				for (auto const &Index : Table.m_Indexes)
					co_await fg_PostgresEnsureIndex(_Client, Table, Index, false);

				continue;
			}

			// An untracked table can lack declared constraints. Rebuilding enforces them and aborts if an existing row violates them.
			if (!pPreviousTable)
			{
				auto ChildForeignKeys = co_await fg_PostgresRebuildTable(_Client, Table, {}, {}, _pPreviousSchema ? *_pPreviousSchema : CSqlSchemaVersionDescription(), _Schema, {}, {}, {});
				co_await fg_PostgresRestoreChildForeignKeys(_Client, fg_Move(ChildForeignKeys), _Schema);
				CreatedTables[Table.f_Name()];
				continue;
			}

			if (auto pException = fg_PostgresCheckExistingDefinitionsUnchanged(Table, pPreviousTable))
				co_return fg_Move(pException);

			// An omitted column can still hold data. Drop it explicitly before reusing its name with a different definition.
			for (auto const &Column : Table.m_Columns)
			{
				if (!co_await fg_PostgresHasColumn(_Client, Table.f_Name(), Column.f_Name()))
				{
					// Require a default even on an empty table so the same migration works on populated tables.
					if (!Column.f_IsNullable() && fg_PostgresColumnDefaultSql(Column).f_IsEmpty() && !Column.f_IsPrimaryKey() && !fg_PostgresColumnIsGenerated(Column))
					{
						co_return DMibErrorDatabaseInstance
							(
								NStr::CStr::CFormat("Cannot add required PostgreSQL column '{}.{}' without a default value") << Table.f_Name() << Column.f_Name()
							)
						;
					}

					co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresAlterTableAddColumn(Table, Column));
				}
			}

			for (auto const &Index : Table.m_Indexes)
			{
				bool bUntracked = true;
				for (auto const &PreviousIndex : pPreviousTable->m_Indexes)
					bUntracked = bUntracked && PreviousIndex.f_Name() != Index.f_Name();

				co_await fg_PostgresEnsureIndex(_Client, Table, Index, bUntracked);
			}

			for (auto const &Constraint : Table.m_Constraints)
			{
				if (Constraint.m_Type == ESqlConstraintType::mc_ForeignKey)
					continue;

				if (fg_PostgresTableHasConstraint(pPreviousTable, Constraint.f_Name()))
					continue;

				// A matching name alone cannot authorize dropping a live constraint. _StoppedChecks here comes from the live catalog.
				if (Constraint.m_Type == ESqlConstraintType::mc_Check && co_await fg_PostgresHasConstraint(_Client, Table.f_Name(), Constraint.f_Name()))
				{
					bool bStopped = false;
					for (auto const &StoppedCheck : _StoppedChecks)
						bStopped = bStopped || (StoppedCheck.m_TableName == Table.f_Name() && StoppedCheck.m_Name == Constraint.f_Name());

					if (!bStopped)
					{
						co_return DMibErrorDatabaseInstance
							(
								"PostgreSQL table '{}' already has a constraint named '{}'. The migration cannot add its CHECK under that name"_f << Table.f_Name() << Constraint.f_Name()
							)
						;
					}

					co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresDropConstraintIfExistsSql(Table, Constraint));
				}

				if (auto pRenamedConstraint = fg_PostgresRenamedConstraint(Table, pPreviousTable, Constraint))
				{
					if (Constraint.m_Type == ESqlConstraintType::mc_Check)
						co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresRenameConstraintSql(Table, pRenamedConstraint->f_Name(), Constraint.f_Name()));

					continue;
				}

				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresAlterTableAddConstraint(Table, Constraint));
			}
		}

		// Foreign keys require their target tables to exist. Adding keys after all tables supports forward references and cycles.
		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			CSqlTableDescription const *pPreviousTable = _pPreviousSchema ? fg_PostgresFindTable(*_pPreviousSchema, Table.f_Name()) : nullptr;
			for (auto const &Constraint : Table.m_Constraints)
			{
				if (Constraint.m_Type != ESqlConstraintType::mc_ForeignKey)
					continue;

				// A recorded foreign key can disappear when either table is dropped, so recreating a table makes the live catalog authoritative.
				bool bCheckLive = !_pPreviousSchema || CreatedTables.f_FindEqual(Table.f_Name()) || CreatedTables.f_FindEqual(Constraint.f_ReferencedTable());
				bool bAlreadyPresent = false;
				if (bCheckLive)
				{
					EPostgresLiveForeignKey LiveForeignKey = co_await fg_PostgresLiveForeignKey(_Client, Table.f_Name(), Constraint);
					if (LiveForeignKey == EPostgresLiveForeignKey::mc_Other)
					{
						co_return DMibErrorDatabaseInstance
							(
								"PostgreSQL table '{}' has constraint '{}' that differs from the foreign key declared "
								"under the same name. Drop the existing constraint before applying the schema"_f
								<< Table.f_Name()
								<< Constraint.f_Name()
							)
						;
					}

					bAlreadyPresent = LiveForeignKey == EPostgresLiveForeignKey::mc_Declared;
				}
				else
					bAlreadyPresent = fg_PostgresTableHasConstraint(pPreviousTable, Constraint.f_Name());

				if (bAlreadyPresent)
					continue;

				auto pRenamedConstraint = bCheckLive ? nullptr : fg_PostgresRenamedConstraint(Table, pPreviousTable, Constraint);
				if (pRenamedConstraint)
					co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresRenameConstraintSql(Table, pRenamedConstraint->f_Name(), Constraint.f_Name()));
				else
					co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresAlterTableAddConstraint(Table, Constraint));
			}
		}

		co_return {};
	}
}
