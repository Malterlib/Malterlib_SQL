// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_SQLiteDatabase_Migration.h"

namespace NMib::NSQL::NPrivate
{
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
									"SQLite table '{}' has column '{}' that the schema does not declare. Drop the column explicitly in a migration before rebuilding the table"_f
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
								"SQLite table '{}' has column '{}' that the schema does not declare. Drop the column explicitly in a migration before rebuilding the table"_f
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

	// Use the plan for review. It leaves version parameters unbound and omits the transaction and foreign key handling required for a safe
	// rebuild. Use f_ApplySchema to run the migration.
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
					fg_SqliteApplyMigrationOperationToPlannedSchema(PlannedPreviousVersion, Migration, Operation, NextVersion, PlannedSchemaStorage, true);
				}
			}

			Plan.m_Statements.f_InsertLast(co_await fg_SqliteSyncAdditiveSchemaStatements(NextVersion, &PlannedPreviousVersion));
			Plan.m_Statements.f_InsertLast(fg_SqliteInsertSchemaVersionSql());
		}

		co_return fg_Move(Plan);
	}
}
