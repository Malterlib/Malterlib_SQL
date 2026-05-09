// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresDatabase_Migration.h"

namespace NMib::NSQL::NPrivate
{
	// Follow renames until the table is dropped. A later table of the same name has its own columns.
	NContainer::TCVector<NStr::CStr> fg_PostgresColumnsDroppedByOperations(NContainer::TCVector<CSqlSchemaMigrationOperationDescription> const &_Operations, NStr::CStr const &_Name)
	{
		NContainer::TCVector<NStr::CStr> DroppedColumns;
		NStr::CStr Name = _Name;
		for (auto const &Operation : _Operations)
		{
			if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_RenameTable && *Operation.m_pOldName == Name)
				Name = *Operation.m_pNewName;
			else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_DropTable && *Operation.m_pTableName == Name)
				break;
			else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_DropColumn && *Operation.m_pTableName == Name)
				DroppedColumns.f_InsertLast(*Operation.m_pOldName);
		}

		return DroppedColumns;
	}

	// Follow renames when looking for a rebuild, stopping if the migration drops the table.
	bool fg_PostgresOperationsRebuildTable(NContainer::TCVector<CSqlSchemaMigrationOperationDescription> const &_Operations, NStr::CStr const &_Name)
	{
		NStr::CStr Name = _Name;
		for (auto const &Operation : _Operations)
		{
			if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_RenameTable && *Operation.m_pOldName == Name)
				Name = *Operation.m_pNewName;
			else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_DropTable && *Operation.m_pTableName == Name)
				return false;
			else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_RebuildTable && *Operation.m_pTableName == Name)
				return true;
		}

		return false;
	}

	// A change in column type, collation or expression can change how a dependency behaves even if its definition stays the same.
	auto fg_PostgresCheckRebuildKeepsUntrackedObjects
		(
			NConcurrency::TCActor<CPostgresClientActor> _Client
			, CSqlTableDescription _Table
			, NStr::CStr _OldTableName
			, NStorage::TCOptional<CSqlTableDescription> _PlannedTable
			, CSqlSchemaVersionDescription _PlannedSchema
			, CSqlSchemaVersionDescription _TargetSchema
			, NContainer::TCVector<CSqlSchemaMigrationOperationDescription> _LaterOperations
			, CPostgresRebuildUntrackedObjects _Objects
		)
		-> NConcurrency::TCFuture<void>
	{
		using namespace NStr;

		NStr::CStr OldTable = fg_PostgresTableReference(_OldTableName);
		NStr::CStr NewTable = fg_PostgresTableReference(_Table.f_Name());

		// Compare the expressions as PostgreSQL prints them. Dependencies can belong to the generated column or to its default.
		auto fColumnsSql = [](NStr::CStr const &_TableReference)
			{
				NStr::CStr Sql;
				{
					NStr::CStr::CAppender Appender(Sql);
					Appender += "SELECT Column_.attname::text, format_type(Column_.atttypid, Column_.atttypmod)::text, Column_.attcollation::oid::text, Column_.attgenerated::text, "
						"COALESCE(CASE WHEN Column_.attgenerated <> '' THEN pg_get_expr(Default_.adbin, Default_.adrelid) END, '')::text, "
						"ARRAY(SELECT Used_.attname::text FROM pg_depend AS Depend_ JOIN pg_attribute AS Used_ ON Used_.attrelid = Depend_.refobjid "
						"AND Used_.attnum = Depend_.refobjsubid WHERE Column_.attgenerated <> '' AND Depend_.refclassid = 'pg_class'::regclass "
						"AND Depend_.refobjid = Column_.attrelid AND Depend_.refobjsubid > 0 AND Depend_.refobjsubid <> Column_.attnum "
						"AND ((Depend_.classid = 'pg_attrdef'::regclass AND Depend_.objid = Default_.oid) OR (Depend_.classid = 'pg_class'::regclass "
						"AND Depend_.objid = Column_.attrelid AND Depend_.objsubid = Column_.attnum))) FROM pg_attribute AS Column_ "
						"LEFT JOIN pg_attrdef AS Default_ ON Default_.adrelid = Column_.attrelid AND Default_.adnum = Column_.attnum "
						"WHERE Column_.attnum > 0 AND NOT Column_.attisdropped AND Column_.attrelid = "
					;
					Appender += _TableReference;
					Appender += "::regclass ORDER BY Column_.attnum";
				}

				return Sql;
			}
		;

		auto OldColumns = co_await _Client(&CPostgresClientActor::f_Execute, fColumnsSql(OldTable));
		auto NewColumns = co_await _Client(&CPostgresClientActor::f_Execute, fColumnsSql(NewTable));

		auto fSameColumn = [](CPostgresDataRow const &_Old, CPostgresDataRow const &_New)
			{
				for (umint iValue = 0; iValue < 5; ++iValue)
				{
					if (_Old.m_Values[iValue].f_GetAsType<NStr::CStr>() != _New.m_Values[iValue].f_GetAsType<NStr::CStr>())
						return false;
				}

				return true;
			}
		;

		bool bColumnsChanged = OldColumns.m_Rows.f_GetLen() != NewColumns.m_Rows.f_GetLen();
		NContainer::TCVector<NStr::CStr> KeptColumns;
		NContainer::TCVector<NStr::CStr> ChangedColumns; // These columns can change the behavior of dependent expressions.
		for (umint iOld = 0; iOld < OldColumns.m_Rows.f_GetLen(); ++iOld)
		{
			auto const &Old = OldColumns.m_Rows[iOld];
			if (iOld < NewColumns.m_Rows.f_GetLen() && !fSameColumn(Old, NewColumns.m_Rows[iOld]))
				bColumnsChanged = true;

			NStr::CStr const &ColumnName = Old.m_Values[0].f_GetAsType<NStr::CStr>();
			for (auto const &New : NewColumns.m_Rows)
			{
				if (New.m_Values[0].f_GetAsType<NStr::CStr>() != ColumnName)
					continue;

				KeptColumns.f_InsertLast(ColumnName);

				// Later writes to an ordinary column can supply values the generated expression never produced.
				bool bChanged = false;
				for (umint iValue = 1; iValue < 5; ++iValue)
					bChanged = bChanged || Old.m_Values[iValue].f_GetAsType<NStr::CStr>() != New.m_Values[iValue].f_GetAsType<NStr::CStr>();

				if (bChanged)
					ChangedColumns.f_InsertLast(ColumnName);
			}
		}

		auto fContains = [](NContainer::TCVector<NStr::CStr> const &_Names, NStr::CStr const &_Name)
			{
				for (auto const &Name : _Names)
				{
					if (Name == _Name)
						return true;
				}

				return false;
			}
		;

		// Changing an input's type or collation can change a generated value even when its expression stays the same. Generated columns cannot
		// depend on other generated columns.
		for (auto const &Old : OldColumns.m_Rows)
		{
			NStr::CStr const &ColumnName = Old.m_Values[0].f_GetAsType<NStr::CStr>();
			if (!fContains(KeptColumns, ColumnName) || fContains(ChangedColumns, ColumnName))
				continue;

			for (auto const &UsedColumn : Old.m_Values[5].f_GetAsType<TCPostgresArray<NStr::CStr>>().m_Values)
			{
				if (UsedColumn && fContains(ChangedColumns, *UsedColumn))
				{
					ChangedColumns.f_InsertLast(ColumnName);
					break;
				}
			}
		}

		// Replaying an index verbatim can still change its uniqueness rule. A different input type can select another operator, and a different
		// collation can change which values compare equal.
		for (auto const &KeptUniqueIndex : _Objects.m_KeptUniqueIndexes)
		{
			for (auto const &IndexColumn : KeptUniqueIndex.m_Columns.m_Values)
			{
				if (!IndexColumn || !fContains(ChangedColumns, *IndexColumn))
					continue;

				co_return DMibErrorDatabaseInstance
					(
						"PostgreSQL unique index '{}' uses column '{}.{}'. The rebuild could change which values "
						"count as duplicates by changing the column's type, collation or source of values"_f
						<< KeptUniqueIndex.m_Name
						<< _Table.f_Name()
						<< *IndexColumn
					)
				;
			}
		}

		// pg_depend alone cannot distinguish a whole-row reference from an index dependency on the table. Look for attribute zero in the stored
		// expression trees.
		for (auto const &KeptUniqueIndex : _Objects.m_KeptUniqueIndexes)
		{
			if (!bColumnsChanged || !KeptUniqueIndex.m_bUsesWholeRow)
				continue;

			co_return DMibErrorDatabaseInstance
				(
					"PostgreSQL unique index '{}' uses the whole row of table '{}'. Changing the columns "
					"could alter the uniqueness rule. Drop the index before applying the schema"_f
					<< KeptUniqueIndex.m_Name
					<< _Table.f_Name()
				)
			;
		}

		if (bColumnsChanged && !_Objects.m_Triggers.f_IsEmpty())
		{
			co_return DMibErrorDatabaseInstance
				(
					"PostgreSQL table '{}' has trigger '{}' that the schema does not declare. The trigger may depend on "
					"columns the rebuild changes. Drop the trigger before applying the schema and recreate it afterward"_f
					<< _Table.f_Name()
					<< _Objects.m_Triggers[0]
				)
			;
		}

		if (!_Objects.m_ChildForeignKeys.f_IsEmpty())
		{
			auto Result = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT current_schema()::text"));
			NStr::CStr CurrentSchema = Result.m_Rows.f_GetLen() == 1 ? Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() : NStr::CStr();

			for (auto const &ChildForeignKey : _Objects.m_ChildForeignKeys)
			{
				bool bCurrentSchema = ChildForeignKey.m_ChildSchema == CurrentSchema;

				NStr::CStr FinalChildTable = bCurrentSchema ? fg_PostgresTableNameAfterOperations(_LaterOperations, ChildForeignKey.m_ChildTable) : ChildForeignKey.m_ChildTable;
				if (FinalChildTable.f_IsEmpty())
					continue;

				// Compare the live key with its planned declaration to allow an intentional change in the target schema.
				// If the key has no planned declaration, compare it with the target declaration that would replace it.
				if (bCurrentSchema && fg_PostgresSchemaDeclaresConstraint(_TargetSchema, FinalChildTable, ChildForeignKey.m_Name))
				{
					bool bKept = false;
					if (!ChildForeignKey.m_Comment)
					{
						CSqlConstraintDescription const *pDeclared = fg_PostgresFindConstraint(fg_PostgresFindTable(_PlannedSchema, ChildForeignKey.m_ChildTable), ChildForeignKey.m_Name);
						NStr::CStr ParentTable = ChildForeignKey.m_ParentTable;
						if (!pDeclared)
						{
							pDeclared = fg_PostgresFindConstraint(fg_PostgresFindTable(_TargetSchema, FinalChildTable), ChildForeignKey.m_Name);
							ParentTable = fg_PostgresTableNameAfterOperations(_LaterOperations, ChildForeignKey.m_ParentTable);
						}

						bKept
							= pDeclared
							&& pDeclared->m_Type == ESqlConstraintType::mc_ForeignKey
							&& pDeclared->f_ReferencedTable() == ParentTable
							&& co_await fg_PostgresForeignKeyMatchesDeclaration(_Client, *pDeclared, ChildForeignKey.m_Definition)
						;
					}

					if (bKept)
						continue;

					co_return DMibErrorDatabaseInstance
						(
							"PostgreSQL table '{}.{}' has foreign key '{}' ({}). Cannot rebuild '{}' because the key "
							"has a comment, differs from the expected definition or references another table"_f
							<< ChildForeignKey.m_ChildSchema
							<< ChildForeignKey.m_ChildTable
							<< ChildForeignKey.m_Name
							<< ChildForeignKey.m_Definition
							<< _Table.f_Name()
						)
					;
				}

				// A later rebuild of the child checks its previous keys and removes those omitted from the target.
				if
				(
					bCurrentSchema
					&& fg_PostgresFindConstraint(fg_PostgresFindTable(_PlannedSchema, ChildForeignKey.m_ChildTable), ChildForeignKey.m_Name)
					&& fg_PostgresOperationsRebuildTable(_LaterOperations, ChildForeignKey.m_ChildTable)
				)
				{
					continue;
				}

				for (auto const &ReferencedColumn : ChildForeignKey.m_ReferencedColumns)
				{
					if (fContains(KeptColumns, ReferencedColumn) && !fContains(ChangedColumns, ReferencedColumn))
						continue;

					co_return DMibErrorDatabaseInstance
						(
							"PostgreSQL table '{}.{}' has foreign key '{}' to column '{}.{}'. The rebuild could remove "
							"or change the referenced key. Drop or change the foreign key before applying the schema"_f
							<< ChildForeignKey.m_ChildSchema
							<< ChildForeignKey.m_ChildTable
							<< ChildForeignKey.m_Name
							<< _Table.f_Name()
							<< ReferencedColumn
						)
					;
				}
			}
		}

		// A rebuild from declarations must not silently erase external changes. Use a scratch table to compare definitions, including
		// constraints with generated names. Compare foreign keys separately because a temporary table cannot reference a permanent one.
		if (_PlannedTable && _Objects.m_LiveConstraints)
		{
			auto fChanged = [&](NStr::CStr const &_Difference) -> NException::CExceptionPointer
				{
					return DMibErrorDatabaseInstance
						(
							"PostgreSQL table '{}' {}. The live table does not match the definition expected by this migration. Resolve the difference before rebuilding the table"_f
							<< _Table.f_Name()
							<< _Difference
						)
					;
				}
			;

			auto fFindColumn = [](CSqlTableDescription const &_Declaration, NStr::CStr const &_Name) -> CSqlColumnDescription const *
				{
					for (auto const &Column : _Declaration.m_Columns)
					{
						if (Column.f_Name() == _Name)
							return &Column;
					}

					return nullptr;
				}
			;

			CSqlTableDescription Expected = *_PlannedTable;
			for (auto const &Old : OldColumns.m_Rows)
			{
				NStr::CStr const &ColumnName = Old.m_Values[0].f_GetAsType<NStr::CStr>();
				if (fFindColumn(*_PlannedTable, ColumnName))
					continue;

				if (auto pColumn = fFindColumn(_Table, ColumnName))
					Expected.m_Columns.f_InsertLast(*pColumn);
			}

			NStr::CStr ScratchName = fg_PostgresScratchTableName("__mib_rebuild_check_", _Table.f_Name());
			CSqlTableDescription ScratchTable = Expected;
			ScratchTable.m_pName = &ScratchName;

			NStr::CStr CreateScratchSql = fg_PostgresCreateTable(ScratchTable, false, false);
			CreateScratchSql = "CREATE TEMPORARY TABLE " + CreateScratchSql.f_Extract(NStr::CStr("CREATE TABLE ").f_GetLen());
			co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(CreateScratchSql));

			NStr::CStr ScratchReference;
			{
				NStr::CStr::CAppender Appender(ScratchReference);
				Appender += "('pg_temp.' || quote_ident(";
				fg_PostgresAppendStringLiteral(Appender, ScratchName);
				Appender += "))";
			}

			auto fDefinitionColumnsSql = [](NStr::CStr const &_TableReference)
				{
					NStr::CStr Sql;
					{
						NStr::CStr::CAppender Appender(Sql);
						Appender += "SELECT Column_.attname::text, format_type(Column_.atttypid, Column_.atttypmod)::text, Column_.attcollation::oid::text, "
							"Column_.attnotnull::text, Column_.attidentity::text, Column_.attgenerated::text, COALESCE("
						;
						Appender += fg_PostgresLiveDefaultSql(_TableReference);
						Appender += ", '')::text FROM pg_attribute AS Column_ LEFT JOIN pg_attrdef AS Default_ ON Default_.adrelid = Column_.attrelid "
							"AND Default_.adnum = Column_.attnum WHERE Column_.attnum > 0 AND NOT Column_.attisdropped AND Column_.attrelid = "
						;
						Appender += _TableReference;
						Appender += "::regclass ORDER BY Column_.attnum";
					}

					return Sql;
				}
			;

			// Check indexes declared in both versions before replacing them. An earlier operation may already have freed an index name for
			// another table.
			NContainer::TCVector<NStr::CStr> ComparedIndexes;
			for (auto const &Index : _PlannedTable->m_Indexes)
			{
				bool bTargetDeclares = false;
				for (auto const &TargetIndex : _Table.m_Indexes)
					bTargetDeclares = bTargetDeclares || TargetIndex.f_Name() == Index.f_Name();

				if (!bTargetDeclares)
					continue;

				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresCreateIndex(ScratchTable, Index, false));
				ComparedIndexes.f_InsertLast(Index.f_Name());
			}

			auto LiveDefinitionColumns = co_await _Client(&CPostgresClientActor::f_Execute, fDefinitionColumnsSql(OldTable));
			auto ScratchDefinitionColumns = co_await _Client(&CPostgresClientActor::f_Execute, fDefinitionColumnsSql(ScratchReference));
			auto ScratchConstraints = co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresConstraintsOfTableSql(ScratchReference));
			auto LiveIndexes = co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresIndexDefinitionsSql(OldTable));
			auto ScratchIndexes = co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresIndexDefinitionsSql(ScratchReference));

			{
				NStr::CStr DropScratchSql;
				{
					NStr::CStr::CAppender Appender(DropScratchSql);
					Appender += "DROP TABLE pg_temp.";
					fg_PostgresAppendQuotedIdentifier(Appender, ScratchName);
				}
				co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(DropScratchSql));
			}

			auto fDescribeColumn = [](CPostgresDataRow const &_Row) -> NStr::CStr
				{
					return "{} (type {}, collation {}, NOT NULL {}, identity '{}', generated '{}', default '{}')"_f
						<< _Row.m_Values[0].f_GetAsType<NStr::CStr>()
						<< _Row.m_Values[1].f_GetAsType<NStr::CStr>()
						<< _Row.m_Values[2].f_GetAsType<NStr::CStr>()
						<< _Row.m_Values[3].f_GetAsType<NStr::CStr>()
						<< _Row.m_Values[4].f_GetAsType<NStr::CStr>()
						<< _Row.m_Values[5].f_GetAsType<NStr::CStr>()
						<< _Row.m_Values[6].f_GetAsType<NStr::CStr>()
					;
				}
			;

			for (auto const &Live : LiveDefinitionColumns.m_Rows)
			{
				NStr::CStr const &ColumnName = Live.m_Values[0].f_GetAsType<NStr::CStr>();
				if (!fFindColumn(Expected, ColumnName))
					continue;

				bool bSame = false;
				for (auto const &Scratch : ScratchDefinitionColumns.m_Rows)
				{
					if (Scratch.m_Values[0].f_GetAsType<NStr::CStr>() != ColumnName)
						continue;

					bSame = true;
					for (umint iValue = 1; iValue < 7; ++iValue)
						bSame = bSame && Live.m_Values[iValue].f_GetAsType<NStr::CStr>() == Scratch.m_Values[iValue].f_GetAsType<NStr::CStr>();
				}

				if (!bSame)
					co_return fChanged("has column {} with a different definition"_f << fDescribeColumn(Live));
			}

			for (auto const &Scratch : ScratchDefinitionColumns.m_Rows)
			{
				bool bLive = false;
				for (auto const &Live : LiveDefinitionColumns.m_Rows)
					bLive = bLive || Live.m_Values[0].f_GetAsType<NStr::CStr>() == Scratch.m_Values[0].f_GetAsType<NStr::CStr>();

				if (!bLive)
					co_return fChanged("lacks column {} required by the rebuild"_f << fDescribeColumn(Scratch));
			}

			for (auto const &IndexName : ComparedIndexes)
			{
				CPostgresDataRow const *pLive = nullptr;
				for (auto const &Live : LiveIndexes.m_Rows)
				{
					if (Live.m_Values[0].f_GetAsType<NStr::CStr>() == IndexName)
						pLive = &Live;
				}

				if (!pLive)
					continue;

				bool bSame = false;
				for (auto const &Scratch : ScratchIndexes.m_Rows)
				{
					bSame
						= bSame
						|| (Scratch.m_Values[0].f_GetAsType<NStr::CStr>() == IndexName && Scratch.m_Values[1].f_GetAsType<NStr::CStr>() == pLive->m_Values[1].f_GetAsType<NStr::CStr>())
					;
				}

				if (!bSame)
				{
					co_return fChanged
						(
							"has index '{}' ({}) with a live definition that differs from the one the migration expects before rebuilding this table"_f
							<< IndexName
							<< pLive->m_Values[1].f_GetAsType<NStr::CStr>()
						)
					;
				}
			}

			NContainer::TCVector<bool> ScratchUsed;
			ScratchUsed.f_SetLen(ScratchConstraints.m_Rows.f_GetLen());
			for (auto &bUsed : ScratchUsed)
				bUsed = false;

			// A constraint that the declaration names keeps its name. Constraints that column definitions create take names from the table.
			auto fDeclaresConstraintName = [&](NStr::CStr const &_Name)
				{
					return fg_PostgresFindConstraint(&Expected, _Name) != nullptr;
				}
			;

			NContainer::TCVector<bool> ForeignKeyUsed;
			ForeignKeyUsed.f_SetLen(_PlannedTable->m_Constraints.f_GetLen());
			for (auto &bUsed : ForeignKeyUsed)
				bUsed = false;

			for (auto const &Live : _Objects.m_LiveConstraints->m_Rows)
			{
				NStr::CStr const &Name = Live.m_Values[0].f_GetAsType<NStr::CStr>();
				NStr::CStr const &Type = Live.m_Values[1].f_GetAsType<NStr::CStr>();
				NStr::CStr const &Definition = Live.m_Values[2].f_GetAsType<NStr::CStr>();

				bool bDeclared = false;
				if (Type == "f")
				{
					for (umint iConstraint = 0; iConstraint < _PlannedTable->m_Constraints.f_GetLen() && !bDeclared; ++iConstraint)
					{
						auto const &Constraint = _PlannedTable->m_Constraints[iConstraint];
						if (ForeignKeyUsed[iConstraint] || Constraint.f_Name() != Name || !co_await fg_PostgresForeignKeyMatchesDeclaration(_Client, Constraint, Definition))
							continue;

						// The replacement is already created, so a key that references the rebuilt table referenced the old one.
						NStr::CStr ReferencedTable = Constraint.f_ReferencedTable() == _Table.f_Name() ? OldTable : fg_PostgresTableReference(Constraint.f_ReferencedTable());
						auto Referenced = co_await _Client(&CPostgresClientActor::f_Execute, "SELECT COALESCE(to_regclass(" + ReferencedTable + ")::oid::text, '')");
						if (Referenced.m_Rows.f_GetLen() != 1 || Referenced.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() != Live.m_Values[4].f_GetAsType<NStr::CStr>())
							continue;

						ForeignKeyUsed[iConstraint] = true;
						bDeclared = true;
					}
				}
				else
				{
					for (umint iScratch = 0; iScratch < ScratchConstraints.m_Rows.f_GetLen() && !bDeclared; ++iScratch)
					{
						auto const &Scratch = ScratchConstraints.m_Rows[iScratch];
						NStr::CStr const &ScratchConstraintName = Scratch.m_Values[0].f_GetAsType<NStr::CStr>();
						if
						(
							ScratchUsed[iScratch]
							|| Scratch.m_Values[1].f_GetAsType<NStr::CStr>() != Type
							|| Scratch.m_Values[2].f_GetAsType<NStr::CStr>() != Definition
							|| (fDeclaresConstraintName(ScratchConstraintName) && ScratchConstraintName != Name)
						)
						{
							continue;
						}

						ScratchUsed[iScratch] = true;
						bDeclared = true;
					}
				}

				if (!bDeclared)
					co_return fChanged("has constraint '{}' ({}) with no matching definition for this rebuild"_f << Name << Definition);
			}

			for (umint iScratch = 0; iScratch < ScratchConstraints.m_Rows.f_GetLen(); ++iScratch)
			{
				if (!ScratchUsed[iScratch])
				{
					co_return fChanged
						(
							"lacks a matching constraint for the rule ({}) required by the schema declarations used to check the rebuild"_f
							<< ScratchConstraints.m_Rows[iScratch].m_Values[2].f_GetAsType<NStr::CStr>()
						)
					;
				}
			}

			for (umint iConstraint = 0; iConstraint < _PlannedTable->m_Constraints.f_GetLen(); ++iConstraint)
			{
				auto const &Constraint = _PlannedTable->m_Constraints[iConstraint];
				if (Constraint.m_Type != ESqlConstraintType::mc_ForeignKey || ForeignKeyUsed[iConstraint])
					continue;

				bool bDetached = false;
				for (auto const &DetachedForeignKey : _Objects.m_DetachedForeignKeys)
					bDetached = bDetached || DetachedForeignKey == Constraint.f_Name();

				if (!bDetached)
					co_return fChanged("lacks foreign key '{}' expected before the rebuild"_f << Constraint.f_Name());
			}
		}

		// Dropping the old table also drops its owned sequences. Check that the replacement can preserve each sequence's behavior before
		// transferring its last value.
		NStr::CStr SequenceColumnsSql;
		{
			NStr::CStr::CAppender Appender(SequenceColumnsSql);
			Appender += "SELECT Column_.attname::text, Column_.attidentity::text, (pg_get_serial_sequence(";
			Appender += OldTable;
			Appender += ", Column_.attname::text) IS NOT NULL)::text, "
				"EXISTS (SELECT 1 FROM pg_attrdef AS Default_ WHERE Default_.adrelid = Column_.attrelid AND Default_.adnum = Column_.attnum)::text "
				"FROM pg_attribute AS Column_ WHERE Column_.attnum > 0 AND NOT Column_.attisdropped AND Column_.attrelid = "
			;
			Appender += OldTable;
			Appender += "::regclass";
		}

		auto SequenceColumns = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(SequenceColumnsSql));
		for (auto const &SequenceColumn : SequenceColumns.m_Rows)
		{
			NStr::CStr const &ColumnName = SequenceColumn.m_Values[0].f_GetAsType<NStr::CStr>();
			CSqlColumnDescription const *pColumn = nullptr;
			for (auto const &Column : _Table.m_Columns)
			{
				if (Column.f_Name() == ColumnName)
					pColumn = &Column;
			}

			if (!pColumn)
				continue;

			bool bIdentity = !SequenceColumn.m_Values[1].f_GetAsType<NStr::CStr>().f_IsEmpty();
			bool bOwnedSequence = SequenceColumn.m_Values[2].f_GetAsType<NStr::CStr>() == "true";
			bool bDefault = SequenceColumn.m_Values[3].f_GetAsType<NStr::CStr>() == "true";

			if (!fg_IsSet(pColumn->m_Flags, ESqlColumnFlag::mc_AutoIncrement))
			{
				if (!bOwnedSequence)
					continue;

				co_return DMibErrorDatabaseInstance
					(
						"PostgreSQL table '{}' fills column '{}' from a sequence that the schema does not declare. The rebuild would drop the sequence"_f << _Table.f_Name() << ColumnName
					)
				;
			}

			// A serial column requires sequence privileges and accepts explicit values. Replacing an identity column could change which inserts
			// succeed.
			if (bIdentity)
			{
				co_return DMibErrorDatabaseInstance
					(
						"PostgreSQL table '{}' has identity column '{}'. Replacing it with a serial "
						"column could change insert privileges or allow explicit values"_f
						<< _Table.f_Name()
						<< ColumnName
					)
				;
			}

			if (!bOwnedSequence)
			{
				if (!bDefault)
					continue;

				co_return DMibErrorDatabaseInstance
					(
						"PostgreSQL table '{}' fills column '{}' with a default that the schema "
						"does not declare. A new sequence could reissue values that the old default assigned to rows that have since been deleted"_f
						<< _Table.f_Name()
						<< ColumnName
					)
				;
			}

			// The maximum of a new sequence follows its type, so a changed column type changes it too.
			NStr::CStr SequenceSql;
			{
				auto fAppendTypeMaximum = [](NStr::CStr::CAppender &_Appender, ch8 const *_pSequence)
					{
						_Appender += "CASE ";
						_Appender += _pSequence;
						_Appender += ".seqtypid WHEN 'smallint'::regtype::oid THEN 32767 WHEN 'integer'::regtype::oid THEN 2147483647 ELSE 9223372036854775807 END";
					}
				;

				NStr::CStr::CAppender Appender(SequenceSql);
				Appender += "SELECT (Old_.seqincrement = New_.seqincrement AND Old_.seqstart = New_.seqstart AND Old_.seqmin = New_.seqmin AND Old_.seqcache = New_.seqcache "
					"AND Old_.seqcycle = New_.seqcycle AND (Old_.seqmax = New_.seqmax OR (Old_.seqmax = "
				;
				fAppendTypeMaximum(Appender, "Old_");
				Appender += " AND New_.seqmax = ";
				fAppendTypeMaximum(Appender, "New_");
				Appender += ")))::text, format('SELECT (NOT is_called AND last_value <> %s)::text FROM %s', Old_.seqstart, Old_.seqrelid::regclass) "
					"FROM pg_sequence AS Old_, pg_sequence AS New_ WHERE Old_.seqrelid = pg_get_serial_sequence("
				;
				Appender += OldTable;
				Appender += ", ";
				fg_PostgresAppendStringLiteral(Appender, ColumnName);
				Appender += ")::regclass AND New_.seqrelid = pg_get_serial_sequence(";
				Appender += NewTable;
				Appender += ", ";
				fg_PostgresAppendStringLiteral(Appender, ColumnName);
				Appender += ")::regclass";
			}

			auto Sequence = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(SequenceSql));
			if (Sequence.m_Rows.f_GetLen() != 1)
				continue;

			if (Sequence.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() != "true")
			{
				co_return DMibErrorDatabaseInstance
					(
						"PostgreSQL table '{}' fills column '{}' from a sequence with custom options. Rebuilding the table would reset those options to their defaults"_f
						<< _Table.f_Name()
						<< ColumnName
					)
				;
			}

			auto Restart = co_await _Client(&CPostgresClientActor::f_Execute, Sequence.m_Rows[0].m_Values[1].f_GetAsType<NStr::CStr>());
			if (Restart.m_Rows.f_GetLen() == 1 && Restart.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() == "true")
			{
				co_return DMibErrorDatabaseInstance
					(
						"PostgreSQL table '{}' fills column '{}' from a sequence with "
						"a pending restart. The rebuild would lose the restart value"_f
						<< _Table.f_Name()
						<< ColumnName
					)
				;
			}
		}

		co_return {};
	}

	// Collect dependencies and properties that a rebuild could lose. Some properties, including grants and comments, are recorded outside
	// pg_depend. A null kind marks an entry the rebuild cannot preserve.
	NStr::CStr fg_PostgresRebuildCatalogEntriesSql(NStr::CStr const &_TableName)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "WITH RECURSIVE Table_ AS (SELECT Class_.oid, Class_.reltype, Class_.relowner, Class_.reltoastrelid FROM pg_class AS Class_ WHERE Class_.oid = ";
			Appender += fg_PostgresTableReference(_TableName);
			Appender +=
				"::regclass), "
				"Depend_(classid, objid, objsubid, depth) AS (SELECT Row_.classid, Row_.objid, Row_.objsubid, 1 FROM pg_depend AS Row_, Table_ "
				"WHERE Row_.refclassid = 'pg_class'::regclass AND Row_.refobjid = Table_.oid UNION SELECT Row_.classid, Row_.objid, Row_.objsubid, Depend_.depth + 1 "
				"FROM pg_depend AS Row_ JOIN Depend_ ON Row_.refclassid = Depend_.classid AND Row_.refobjid = Depend_.objid WHERE Depend_.depth < 8), "
				"Object_ AS (SELECT classid, objid, objsubid, min(depth) AS depth FROM Depend_ GROUP BY classid, objid, objsubid), "
				"Owned_ AS (SELECT 'pg_class'::regclass::oid AS classid, Table_.oid AS objid FROM Table_ UNION SELECT classid, objid FROM Object_), "
				"Sequence_ AS (SELECT Row_.objid AS oid FROM pg_depend AS Row_ JOIN pg_class AS Class_ ON Class_.oid = Row_.objid "
				"JOIN pg_attribute AS Column_ ON Column_.attrelid = Row_.refobjid AND Column_.attnum = Row_.refobjsubid, Table_ WHERE Row_.classid = 'pg_class'::regclass "
				"AND Row_.refclassid = 'pg_class'::regclass AND Row_.refobjid = Table_.oid AND Row_.refobjsubid > 0 AND Row_.deptype IN ('a', 'i') AND Class_.relkind = 'S' "
				"AND Row_.objid = pg_get_serial_sequence(Table_.oid::regclass::text, Column_.attname::text)::regclass), "
				"Entry_(kind, category, description, depth) AS ("
				"SELECT CASE Object_.classid "
				"WHEN 'pg_type'::regclass THEN (SELECT 'row type' FROM pg_type AS Type_ WHERE Type_.oid = Object_.objid AND (Type_.typrelid = Table_.oid OR Type_.typelem = Table_.reltype)) "
				"WHEN 'pg_attrdef'::regclass THEN (SELECT 'default' FROM pg_attrdef AS Default_ WHERE Default_.oid = Object_.objid AND Default_.adrelid = Table_.oid) "
				"WHEN 'pg_constraint'::regclass THEN (SELECT CASE WHEN Constraint_.conrelid = Table_.oid AND Constraint_.contype IN ('p', 'u', 'c', 'x', 'f') THEN 'constraint' "
				"WHEN Constraint_.conrelid = Table_.oid AND Constraint_.contype = 'n' AND pg_get_constraintdef(Constraint_.oid) = 'NOT NULL ' || (SELECT quote_ident(attname) "
				"FROM pg_attribute WHERE attrelid = Table_.oid AND attnum = Constraint_.conkey[1]) THEN 'constraint' "
				"WHEN Constraint_.contype = 'f' AND Constraint_.confrelid = Table_.oid AND Constraint_.conparentid = 0 THEN 'foreign key of another table' "
				"WHEN Constraint_.contype = 'f' AND Constraint_.confrelid = Table_.oid THEN 'foreign key of a partition' END FROM pg_constraint AS Constraint_ WHERE Constraint_.oid = "
				"Object_.objid) "
				// Before PostgreSQL 15, a generated column itself depends on the columns it uses instead of its expression in pg_attrdef.
				"WHEN 'pg_class'::regclass THEN (SELECT CASE WHEN Class_.oid = Table_.oid AND EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = Table_.oid "
				"AND attnum = Object_.objsubid AND attgenerated <> '') THEN 'generated column' "
				"WHEN Class_.oid = Table_.reltoastrelid OR Index_.indrelid = Table_.reltoastrelid THEN 'TOAST storage' "
				"WHEN Index_.indrelid = Table_.oid AND EXISTS (SELECT 1 FROM pg_constraint WHERE conindid = Class_.oid AND conrelid = Table_.oid AND contype IN ('p', 'u', 'x')) "
				"THEN 'constraint index' WHEN Index_.indrelid = Table_.oid THEN 'index' WHEN Class_.oid IN (SELECT oid FROM Sequence_) THEN 'owned sequence' END "
				"FROM pg_class AS Class_ LEFT JOIN pg_index AS Index_ ON Index_.indexrelid = Class_.oid WHERE Class_.oid = Object_.objid) "
				"WHEN 'pg_trigger'::regclass THEN (SELECT CASE WHEN Trigger_.tgisinternal AND Trigger_.tgenabled = 'O' AND EXISTS (SELECT 1 FROM pg_constraint "
				"WHERE oid = Trigger_.tgconstraint AND contype = 'f' AND (conrelid = Table_.oid OR confrelid = Table_.oid)) THEN 'foreign key trigger' "
				"WHEN Trigger_.tgrelid = Table_.oid AND NOT Trigger_.tgisinternal AND Trigger_.tgconstraint = 0 THEN 'trigger' END FROM pg_trigger AS Trigger_ WHERE Trigger_.oid = "
				"Object_.objid) END, "
				"CASE Object_.classid WHEN 'pg_rewrite'::regclass THEN CASE WHEN (SELECT ev_class FROM pg_rewrite WHERE oid = Object_.objid) = Table_.oid THEN 'rewrite rules' ELSE "
				"'views' END "
				"WHEN 'pg_trigger'::regclass THEN CASE WHEN (SELECT tgisinternal AND tgenabled <> 'O' FROM pg_trigger WHERE oid = Object_.objid) "
				"THEN 'internal triggers that fire in another mode than the default' ELSE 'objects that depend on it' END "
				"WHEN 'pg_policy'::regclass THEN 'row-level security' WHEN 'pg_statistic_ext'::regclass THEN 'extended statistics' WHEN 'pg_publication_rel'::regclass THEN 'publications' "
				"WHEN 'pg_class'::regclass THEN CASE WHEN EXISTS (SELECT 1 FROM pg_inherits WHERE inhrelid = Object_.objid) THEN 'partitions, a partition parent or inheritance' "
				"ELSE 'objects that depend on it' END ELSE 'objects that depend on it' END, pg_describe_object(Object_.classid, Object_.objid, Object_.objsubid), Object_.depth FROM "
				"Object_, Table_ "
				"UNION ALL SELECT CASE WHEN Description_.classoid = 'pg_constraint'::regclass AND EXISTS (SELECT 1 FROM pg_constraint WHERE oid = Description_.objoid AND contype = 'f' "
				"AND conrelid <> Table_.oid AND confrelid = Table_.oid AND conparentid = 0) THEN 'comment of a foreign key of another table' END, 'comments', "
				"'comment on ' || pg_describe_object(Description_.classoid, Description_.objoid, Description_.objsubid), 0 FROM pg_description AS Description_, Table_ "
				"WHERE (Description_.classoid, Description_.objoid) IN (SELECT classid, objid FROM Owned_) "
				"UNION ALL SELECT NULL, 'security labels', 'security label of ' || Label_.provider || ' on ' || pg_describe_object(Label_.classoid, Label_.objoid, Label_.objsubid), 0 "
				"FROM pg_seclabel AS Label_ WHERE (Label_.classoid, Label_.objoid) IN (SELECT classid, objid FROM Owned_) "
				"UNION ALL SELECT NULL, 'dependencies on extensions', pg_describe_object(Extension_.classid, Extension_.objid, Extension_.objsubid) || ' depends on ' "
				"|| pg_describe_object(Extension_.refclassid, Extension_.refobjid, 0) || ' (' || Extension_.deptype::text || ')', Object_.depth FROM pg_depend AS Extension_ "
				"JOIN Object_ ON Object_.classid = Extension_.classid AND Object_.objid = Extension_.objid WHERE Extension_.deptype IN ('e', 'x') "
				"UNION ALL SELECT NULL, 'dependencies on shared objects', pg_describe_object(Shared_.classid, Shared_.objid, Shared_.objsubid) || ' depends on ' "
				"|| pg_describe_object(Shared_.refclassid, Shared_.refobjid, 0) || ' (' || Shared_.deptype::text || ')', 0 FROM pg_shdepend AS Shared_ "
				"WHERE Shared_.dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) AND Shared_.deptype NOT IN ('o', 'a') "
				"AND (Shared_.classid, Shared_.objid) IN (SELECT classid, objid FROM Owned_) "
				"UNION ALL SELECT NULL, 'privileges that another role than the owner granted', Grant_.privilege_type || ' on ' || pg_describe_object('pg_class'::regclass, Acl_.oid, "
				"Acl_.attnum) "
				"|| ' granted to ' || CASE WHEN Grant_.grantee = 0 THEN 'PUBLIC' ELSE pg_get_userbyid(Grant_.grantee)::text END || ' by ' || pg_get_userbyid(Grant_.grantor)::text, 0 "
				"FROM (SELECT Class_.oid, 0 AS attnum, Class_.relowner AS owner, Class_.relacl AS acl FROM pg_class AS Class_ WHERE Class_.oid IN (SELECT oid FROM Table_ UNION SELECT "
				"oid FROM Sequence_) "
				"UNION ALL SELECT Column_.attrelid, Column_.attnum::integer, Table_.relowner, Column_.attacl FROM pg_attribute AS Column_, Table_ WHERE Column_.attrelid = Table_.oid "
				"AND NOT Column_.attisdropped) AS Acl_ CROSS JOIN LATERAL aclexplode(Acl_.acl) AS Grant_ WHERE Grant_.grantor <> Acl_.owner "
				"UNION ALL SELECT NULL, Setting_.category, Setting_.description, 0 FROM Table_ JOIN pg_class AS Class_ ON Class_.oid = Table_.oid "
				"JOIN pg_namespace AS Namespace_ ON Namespace_.oid = Class_.relnamespace CROSS JOIN LATERAL (VALUES "
				"(Class_.reloptions IS NOT NULL, 'storage parameters', 'storage parameters (' || array_to_string(Class_.reloptions, ', ') || ')'), "
				"(EXISTS (SELECT 1 FROM pg_class WHERE oid = Class_.reltoastrelid AND reloptions IS NOT NULL), 'storage parameters', 'storage parameters of its TOAST table'), "
				"(Class_.reltablespace <> 0, 'a tablespace', 'tablespace ' || COALESCE((SELECT quote_ident(spcname) FROM pg_tablespace WHERE oid = Class_.reltablespace), '')), "
				"(Class_.relpersistence <> 'p', 'UNLOGGED', 'persistence ' || Class_.relpersistence::text), "
				"(Class_.relreplident <> 'd', 'a replica identity', 'replica identity ' || Class_.relreplident::text), "
				"(Class_.relrowsecurity OR Class_.relforcerowsecurity, 'row-level security', 'row-level security of the table'), "
				"(Class_.relkind <> 'r' OR Class_.relispartition OR EXISTS (SELECT 1 FROM pg_inherits WHERE inhrelid = Class_.oid OR inhparent = Class_.oid), "
				"'partitions, a partition parent or inheritance', 'a partition, partitioned or inheritance relationship'), "
				// The replacement is an ordinary table, so ALTER TYPE ... CASCADE on the composite type of a typed table would stop changing it.
				"(Class_.reloftype <> 0, 'the composite type of a typed table', 'typed table of type ' || format_type(Class_.reloftype, NULL)), "
				"(Class_.relam IS DISTINCT FROM (SELECT oid FROM pg_am WHERE amname = current_setting('default_table_access_method')), 'a table access method', "
				"'access method ' || COALESCE((SELECT amname::text FROM pg_am WHERE oid = Class_.relam), '')), "
				"(EXISTS (SELECT 1 FROM pg_depend WHERE classid = 'pg_class'::regclass AND objid = Class_.oid AND deptype IN ('e', 'x')), 'extension membership', 'membership of an "
				"extension'), "
				"(EXISTS (SELECT 1 FROM pg_publication_tables WHERE schemaname = Namespace_.nspname AND tablename = Class_.relname), 'publications', 'membership of a publication')"
				") AS Setting_(bSet, category, description) WHERE Setting_.bSet "
				"UNION ALL SELECT NULL, 'column storage or statistics settings', 'settings of column ' || quote_ident(Column_.attname), 0 FROM pg_attribute AS Column_ "
				"JOIN pg_type AS Type_ ON Type_.oid = Column_.atttypid, Table_ WHERE Column_.attrelid = Table_.oid AND Column_.attnum > 0 AND NOT Column_.attisdropped "
				// Exclude PostgreSQL's internal pg_ options because DDL cannot set them.
				"AND (COALESCE(Column_.attstattarget, -1) >= 0 OR EXISTS (SELECT 1 FROM unnest(Column_.attoptions) AS Option_(value) WHERE NOT starts_with(Option_.value, 'pg_')) "
				"OR Column_.attfdwoptions IS NOT NULL OR Column_.attstorage <> Type_.typstorage OR COALESCE(to_jsonb(Column_)->>'attcompression', '') <> '') "
				"UNION ALL SELECT NULL, 'index settings', 'settings of index ' || quote_ident(IndexClass_.relname), 0 FROM pg_index AS Index_ "
				"JOIN pg_class AS IndexClass_ ON IndexClass_.oid = Index_.indexrelid, Table_ WHERE Index_.indrelid = Table_.oid AND (IndexClass_.reltablespace <> 0 OR Index_.indisclustered "
				"OR NOT Index_.indisvalid OR NOT Index_.indisready OR (IndexClass_.reloptions IS NOT NULL AND EXISTS (SELECT 1 FROM pg_constraint WHERE conindid = IndexClass_.oid "
				"AND conrelid = Table_.oid)) OR EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = IndexClass_.oid AND COALESCE(attstattarget, -1) >= 0)) "
				"UNION ALL SELECT NULL, 'UNLOGGED', 'persistence of ' || pg_describe_object('pg_class'::regclass, Class_.oid, 0), 0 FROM pg_class AS Class_ "
				"WHERE Class_.oid IN (SELECT oid FROM Sequence_) AND Class_.relpersistence <> 'p') "
				"SELECT kind::text, COALESCE(category, '')::text, COALESCE(description, '')::text FROM Entry_ ORDER BY depth"
			;
		}

		return Sql;
	}

	// Reject catalog entries the rebuild cannot reproduce. Only accept objects whose definitions the schema supplies or the backend can
	// restore. For example, recreating a foreign key would reset the firing mode of its internal triggers.
	auto fg_PostgresCheckRebuildCatalogEntries(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _TableName) -> NConcurrency::TCFuture<void>
	{
		using namespace NStr;

		static constexpr ch8 const *c_SupportedKinds[] =
			{
				"row type"
				, "TOAST storage"
				, "default"
				, "generated column"
				, "constraint"
				, "constraint index"
				, "foreign key trigger"
				, "index"
				, "trigger"
				, "foreign key of another table"
				, "comment of a foreign key of another table"
				, "foreign key of a partition"
				, "owned sequence"
			}
		;

		// The replacement uses the session's default_tablespace. A nondefault setting could move the table and its indexes.
		{
			auto Tablespace = co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, NStr::CStr
					(
						"SELECT quote_ident(spcname)::text FROM pg_tablespace WHERE spcname = current_setting('default_tablespace') "
						"AND oid <> (SELECT dattablespace FROM pg_database WHERE datname = current_database())"
					)
				)
			;
			if (!Tablespace.m_Rows.f_IsEmpty())
			{
				co_return DMibErrorDatabaseInstance
					(
						"Cannot rebuild PostgreSQL table '{}' while default_tablespace is {}. Reset "
						"default_tablespace in the migration session to avoid moving the table"_f
						<< _TableName
						<< Tablespace.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>()
					)
				;
			}
		}

		auto Result = co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresRebuildCatalogEntriesSql(_TableName));
		for (auto const &Row : Result.m_Rows)
		{
			bool bSupported = false;
			if (Row.m_Values[0].f_GetTypeID() != EPostgresValueType::mc_Null)
			{
				NStr::CStr const &Kind = Row.m_Values[0].f_GetAsType<NStr::CStr>();
				for (ch8 const *pKind : c_SupportedKinds)
					bSupported = bSupported || Kind == pKind;
			}

			if (bSupported)
				continue;

			co_return DMibErrorDatabaseInstance
				(
					"Cannot rebuild PostgreSQL table '{}' because the rebuild cannot preserve "
					"{} ({}). Remove the dependency or setting before applying the schema"_f
					<< _TableName
					<< Row.m_Values[1].f_GetAsType<NStr::CStr>()
					<< Row.m_Values[2].f_GetAsType<NStr::CStr>()
				)
			;
		}

		co_return {};
	}
}
