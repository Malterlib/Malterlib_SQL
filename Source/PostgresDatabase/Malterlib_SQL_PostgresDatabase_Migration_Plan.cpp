// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresDatabase_Migration.h"

namespace NMib::NSQL::NPrivate
{
	NConcurrency::TCFuture<NContainer::TCVector<CPostgresAppliedSchemaVersion>> fg_PostgresReadAppliedSchemaVersions(NConcurrency::TCActor<CPostgresClientActor> _Client)
	{
		NContainer::TCVector<CPostgresAppliedSchemaVersion> Versions;
		auto Result = co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresReadSchemaVersionsSql());

		for (auto const &Row : Result.m_Rows)
		{
			// CREATE TABLE IF NOT EXISTS leaves the existing column types in place.
			if (Row.m_Values[0].f_GetTypeID() != EPostgresValueType::mc_Text || Row.m_Values[1].f_GetTypeID() != EPostgresValueType::mc_Text)
				co_return DMibErrorDatabaseInstance("PostgreSQL table schema_migrations has an id or checksum that is not text");

			CPostgresAppliedSchemaVersion Version;
			Version.m_ID = Row.m_Values[0].f_GetAsType<NStr::CStr>();
			Version.m_Checksum = Row.m_Values[1].f_GetAsType<NStr::CStr>();

			Versions.f_InsertLast(fg_Move(Version));
		}

		co_return Versions;
	}

	auto fg_PostgresValidateAppliedSchemaVersions
		(
			NContainer::TCVector<CPostgresAppliedSchemaVersion> const &_AppliedVersions
			, NContainer::TCVector<CSqlSchemaVersionDescription> const &_ExpectedVersions
		)
		-> NException::CExceptionPointer
	{
		for (auto const &AppliedVersion : _AppliedVersions)
		{
			CSqlSchemaVersionDescription const *pExpectedVersion = nullptr;
			for (auto const &ExpectedVersion : _ExpectedVersions)
			{
				if (ExpectedVersion.f_ID() == AppliedVersion.m_ID)
				{
					pExpectedVersion = &ExpectedVersion;

					break;
				}
			}

			if (!pExpectedVersion)
				return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL database has unknown applied schema version '{}'") << AppliedVersion.m_ID);

			if (pExpectedVersion->m_Checksum != AppliedVersion.m_Checksum)
				return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL schema version '{}' checksum mismatch") << AppliedVersion.m_ID);
		}

		return {};
	}

	// PostgreSQL truncates identifiers past 63 bytes, so later catalog lookups by the full name would miss them.
	NException::CExceptionPointer fg_PostgresValidateSchemaVersions(NContainer::TCVector<CSqlSchemaVersionDescription> const &_Versions)
	{
		using namespace NStr;

		constexpr umint c_MaxIdentifierBytes = 63;
		NStr::CStr const *pTooLong = nullptr;
		auto fCheck = [&](NStr::CStr const &_Identifier)
			{
				if (!pTooLong && umint(_Identifier.f_GetLen()) > c_MaxIdentifierBytes)
					pTooLong = &_Identifier;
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

			for (auto const &Table : Version.m_Database.m_Tables)
			{
				fCheck(Table.f_Name());
				for (auto const &Column : Table.m_Columns)
				{
					fCheck(Column.f_Name());
					if (Column.f_IsGeneratedOnAnyBackend() && !fg_PostgresColumnIsGenerated(Column))
					{
						return DMibErrorDatabaseInstance
							(
								"SQL column '{}.{}' is generated on another backend but has no PostgreSQL generated expression"_f << Table.f_Name() << Column.f_Name()
							)
						;
					}
				}
				for (auto const &Index : Table.m_Indexes)
					fCheck(Index.f_Name());
				for (umint iConstraint = 0; iConstraint < Table.m_Constraints.f_GetLen(); ++iConstraint)
				{
					auto const &Constraint = Table.m_Constraints[iConstraint];
					fCheck(Constraint.f_Name());
					for (umint iOther = 0; iOther < iConstraint; ++iOther)
					{
						if (Table.m_Constraints[iOther].f_Name() == Constraint.f_Name())
							return DMibErrorDatabaseInstance("SQL table '{}' declares constraint '{}' more than once"_f << Table.f_Name() << Constraint.f_Name());
					}
				}
			}
		}

		if (pTooLong)
			return DMibErrorDatabaseInstance("PostgreSQL identifier '{}' is longer than {} bytes"_f << *pTooLong << c_MaxIdentifierBytes);

		return {};
	}

	// Returns umint(-1) when no migration goes from _FromVersionID to _ToVersionID.
	umint fg_PostgresFindMigration(NContainer::TCVector<CSqlSchemaMigrationDescription> const &_Migrations, NStr::CStr const &_FromVersionID, NStr::CStr const &_ToVersionID)
	{
		for (auto const &Migration : _Migrations)
		{
			if (*Migration.m_pFromVersionID == _FromVersionID && *Migration.m_pToVersionID == _ToVersionID)
				return umint(&Migration - _Migrations.f_GetArray());
		}

		return umint(-1);
	}

	NConcurrency::TCFuture<void> fg_PostgresMarkSchemaVersionApplied(NConcurrency::TCActor<CPostgresClientActor> _Client, CSqlSchemaVersionDescription _SchemaVersion)
	{
		NContainer::TCVector<CPostgresValue> Values;
		Values.f_InsertLast(_SchemaVersion.f_ID());
		Values.f_InsertLast(_SchemaVersion.f_DatabaseName());
		Values.f_InsertLast(_SchemaVersion.m_Checksum);
		Values.f_InsertLast(NStr::CStr("Malterlib"));

		co_await _Client(&CPostgresClientActor::f_ExecuteWithParameters, fg_PostgresInsertSchemaVersionSql(), fg_Move(Values));

		co_return {};
	}
}

namespace NMib::NSQL
{
	// Use the plan for review. It leaves version parameters unbound and omits the transaction. Use f_ApplySchema to run the migration.
	NConcurrency::TCWrapped<CSqlSchemaMigrationPlan> fg_PostgresPlanSchemaMigration(ICSqlSchemaVersions const &_SchemaVersions, NStr::CStr const *_pCurrentVersionID)
	{
		using namespace NStr;
		using namespace NPrivate;

		CSqlSchemaMigrationPlan Plan;
		NContainer::TCVector<CSqlSchemaVersionDescription> Versions = _SchemaVersions.f_DescribeVersions();
		NContainer::TCVector<CSqlSchemaMigrationDescription> Migrations = _SchemaVersions.f_DescribeMigrations();
		if (Versions.f_IsEmpty())
			co_return fg_Move(Plan);

		if (auto pException = fg_PostgresValidateSchemaVersions(Versions))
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

		Plan.m_Statements.f_InsertLast(fg_PostgresCreateSchemaVersionTableSql());
		if (CurrentVersionID.f_IsEmpty())
		{
			Plan.m_Statements.f_InsertLast(co_await fg_PostgresSyncAdditiveSchemaStatements(Versions[Versions.f_GetLen() - 1], nullptr));
			for (umint iVersion = 0; iVersion < Versions.f_GetLen(); ++iVersion)
				Plan.m_Statements.f_InsertLast(fg_PostgresInsertSchemaVersionSql());

			co_return fg_Move(Plan);
		}

		if (iCurrentVersion == Versions.f_GetLen() - 1)
			co_return fg_Move(Plan);

		for (umint iVersion = iCurrentVersion + 1; iVersion < Versions.f_GetLen(); ++iVersion)
		{
			auto const &PreviousVersion = Versions[iVersion - 1];
			auto const &NextVersion = Versions[iVersion];
			CSqlSchemaVersionDescription PlannedPreviousVersion = PreviousVersion;
			CPostgresPlannedSchemaStorage PlannedSchemaStorage;
			if (umint iMigration = fg_PostgresFindMigration(Migrations, PreviousVersion.f_ID(), NextVersion.f_ID()); iMigration != umint(-1))
			{
				auto const &Migration = Migrations[iMigration];
				if (auto pException = fg_PostgresValidateRenameAfterRebuild(Migration))
					co_return fg_Move(pException);

				NContainer::TCVector<CPostgresPlannedForeignKey> ForeignKeys;
				for (auto const &Operation : Migration.m_Operations)
				{
					Plan.m_Statements.f_InsertLast(co_await fg_PostgresMigrationOperationStatements(Migration, Operation, NextVersion, &PlannedPreviousVersion, ForeignKeys));
					fg_PostgresApplyMigrationOperationToPlannedSchema(PlannedPreviousVersion, Migration, Operation, NextVersion, nullptr, PlannedSchemaStorage);

					if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_RenameTable)
					{
						for (auto &ForeignKey : ForeignKeys)
						{
							if (ForeignKey.m_Table.f_Name() == *Operation.m_pOldName)
								ForeignKey.m_Table.m_pName = Operation.m_pNewName;
						}
					}
					else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_RenameColumn)
					{
						for (auto &ForeignKey : ForeignKeys)
						{
							if (ForeignKey.m_Table.f_Name() == *Operation.m_pTableName)
								fg_PostgresRenameColumnReference(ForeignKey.m_Constraint.m_Columns, Operation.m_pOldName, Operation.m_pNewName);
						}
					}
					else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_DropColumn)
					{
						for (umint iForeignKey = ForeignKeys.f_GetLen(); iForeignKey-- > 0;)
						{
							auto const &ForeignKey = ForeignKeys[iForeignKey];
							if (ForeignKey.m_Table.f_Name() != *Operation.m_pTableName)
								continue;

							bool bUsesColumn = false;
							for (NStr::CStr const *pColumn : ForeignKey.m_Constraint.m_Columns)
							{
								if (*pColumn == *Operation.m_pOldName)
									bUsesColumn = true;
							}

							if (bUsesColumn)
								ForeignKeys.f_Remove(iForeignKey);
						}
					}
					else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_DropTable)
					{
						for (umint iForeignKey = ForeignKeys.f_GetLen(); iForeignKey-- > 0;)
						{
							if (ForeignKeys[iForeignKey].m_Table.f_Name() == *Operation.m_pTableName)
								ForeignKeys.f_Remove(iForeignKey);
						}
					}
					else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_RebuildTable)
					{
						for (umint iForeignKey = ForeignKeys.f_GetLen(); iForeignKey-- > 0;)
						{
							if (ForeignKeys[iForeignKey].m_Table.f_Name() == *Operation.m_pTableName)
								ForeignKeys.f_Remove(iForeignKey);
						}
					}
				}

				for (auto const &ForeignKey : ForeignKeys)
				{
					if (!fg_PostgresSchemaDeclaresConstraint(NextVersion, ForeignKey.m_Table.f_Name(), ForeignKey.m_Constraint.f_Name()))
						Plan.m_Statements.f_InsertLast(fg_PostgresAlterTableAddConstraint(ForeignKey.m_Table, ForeignKey.m_Constraint));
				}
			}

			Plan.m_Statements.f_InsertLast(co_await fg_PostgresSyncAdditiveSchemaStatements(NextVersion, &PlannedPreviousVersion));
			Plan.m_Statements.f_InsertLast(fg_PostgresInsertSchemaVersionSql());
		}

		co_return fg_Move(Plan);
	}
}
