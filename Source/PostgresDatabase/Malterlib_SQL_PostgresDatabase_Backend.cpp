// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresDatabase_Migration.h"

namespace NMib::NSQL::NPrivate
{
	CPostgresDatabaseBackendActor::CPostgresDatabaseBackendActor(ICSqlSchemaVersions const *_pSchemaVersions, CPostgresDatabaseBackendSettings _Settings)
		: mp_pSchemaVersions(_pSchemaVersions)
		, mp_Schema(_pSchemaVersions->f_Describe())
		, mp_SchemaVersions(_pSchemaVersions->f_DescribeVersions())
		, mp_SchemaMigrations(_pSchemaVersions->f_DescribeMigrations())
		, mp_Settings(fg_Move(_Settings))
		, mp_pPreparedSelectCache(fg_Construct<CPostgresPreparedSelectCache>())
		, mp_pPreparedInsertCache(fg_Construct<CPostgresPreparedInsertCache>())
		, mp_pPreparedUpdateCache(fg_Construct<CPostgresPreparedUpdateCache>())
		, mp_pPreparedDeleteCache(fg_Construct<CPostgresPreparedDeleteCache>())
		, mp_pPreparedUpsertCache(fg_Construct<CPostgresPreparedUpsertCache>())
	{
	}

	CSqlDatabaseBackendCapabilities CPostgresDatabaseBackendActor::f_Capabilities() const
	{
		return
			{
				.m_Dialect = ESqlDialect::mc_SQL1999 | ESqlDialect::mc_SQL2011 | ESqlDialect::mc_SQL2016 | ESqlDialect::mc_SQL2023 | ESqlDialect::mc_Postgres
				, .m_bReadTransactions = true
				, .m_bTransactionalDDL = true
				, .m_bTableRename = true
				, .m_bColumnRename = true
				, .m_bTableRebuild = true
				, .m_bDropColumn = true
				, .m_bForeignKeyEnforcement = true
				, .m_bNumberedPlaceholders = true
				, .m_bMutationReturning = true
				, .m_bUUID = true
				, .m_bDate = true
				, .m_bTimeOfDay = true
				, .m_bTimestamp = true
				, .m_bTimestampTz = true
				, .m_bInterval = true
				, .m_bJSON = true
				, .m_bJSONB = true
				, .m_bArrays = true
				, .m_bUnrecognizedBackend = true
				, .m_bIsolationReadCommitted = true
				, .m_bIsolationRepeatableRead = true
				, .m_bIsolationSerializable = true
			}
		;
	}

	bool fg_PostgresSelectHasModifiers(CSqlPreparedSelectStatementDescription const &_Statement)
	{
		return !_Statement.m_OrderBy.f_IsEmpty() || _Statement.m_LimitOffset.m_bHasLimit || _Statement.m_LimitOffset.m_bHasOffset;
	}

	bool fg_PostgresSelectHasSetOperandModifiers(CSqlPreparedSelectStatementDescription const &_Statement)
	{
		if (_Statement.m_SetOperations.f_IsEmpty())
			return false;

		// The top-level modifiers belong to the left operand, and m_SetOperations describes only the right operands.
		if (fg_PostgresSelectHasModifiers(_Statement))
			return true;

		for (auto const &SetOperation : _Statement.m_SetOperations)
		{
			CSqlPreparedSelectStatementDescription OperandDescription = SetOperation.m_pStatement->f_Describe();
			if (fg_PostgresSelectHasModifiers(OperandDescription))
				return true;
			if (fg_PostgresSelectHasSetOperandModifiers(OperandDescription))
				return true;
		}

		return false;
	}

	NException::CExceptionPointer fg_PostgresValidateSelectStatement(CSqlPreparedSelectStatementDescription const &_Statement)
	{
		if (fg_PostgresSelectHasSetOperandModifiers(_Statement))
			return DMibErrorDatabaseInstance("PostgreSQL set operation operands cannot have ORDER BY, LIMIT, or OFFSET modifiers");

		return {};
	}

	NConcurrency::TCFuture<void> CPostgresDatabaseBackendActor::f_Open()
	{
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();
		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		ConnectionCheckout.f_MarkReusable();

		co_return {};
	}

	NConcurrency::TCFuture<void> CPostgresDatabaseBackendActor::f_ApplySchema()
	{
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		if (auto pException = fg_PostgresValidateSchemaVersions(mp_SchemaVersions))
			co_return fg_Move(pException);
		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		auto Client = ConnectionCheckout.m_Client;

		// Use read committed so a session that waits for the migration lock sees the previous holder's commit.
		co_await Client(&CPostgresClientActor::f_BeginTransaction, false, CSqlTransactionSettings{.m_Isolation = ESqlTransactionIsolation::mc_ReadCommitted});

		bool bCommitted = false;
		auto RollbackOnExit = co_await NConcurrency::fg_AsyncDestroy
			(
				[&ConnectionCheckout, &bCommitted]() -> NConcurrency::TCFuture<void>
				{
					// The checkout returns the connection to the pool when it is destroyed, so it has to stay alive until the rollback finishes.
					auto LocalCheckout = fg_Move(ConnectionCheckout);
					bool bCommittedLocal = bCommitted;

					if (!bCommittedLocal && LocalCheckout.m_Client)
					{
						auto RollbackResult = co_await LocalCheckout.m_Client(&CPostgresClientActor::f_RollbackTransaction).f_Wrap();
						if (RollbackResult)
							LocalCheckout.f_MarkReusable();
						else
							NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to roll back schema transaction")(fg_Move(RollbackResult));
					}
					else
						LocalCheckout.f_MarkReusable();

					co_return {};
				}
			)
		;

		// Serialize migrations in this database so two sessions cannot both start from the same version.
		co_await Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT pg_advisory_xact_lock(hashtext('malterlib_schema_migrations'))"));
		co_await Client(&CPostgresClientActor::f_Execute, fg_PostgresCreateSchemaVersionTableSql());

		auto AppliedVersions = co_await fg_PostgresReadAppliedSchemaVersions(Client);

		if (NException::CExceptionPointer pValidationException = fg_PostgresValidateAppliedSchemaVersions(AppliedVersions, mp_SchemaVersions))
			co_return pValidationException;

		NStr::CStr CurrentSchemaVersionID;
		umint iCurrentSchemaVersion = umint(-1);
		NStr::CStr const *pFirstMissingVersionID = nullptr;
		for (umint iSchemaVersion = 0; iSchemaVersion < mp_SchemaVersions.f_GetLen(); ++iSchemaVersion)
		{
			auto const &SchemaVersion = mp_SchemaVersions[iSchemaVersion];

			bool bApplied = false;
			for (auto const &AppliedVersion : AppliedVersions)
			{
				if (AppliedVersion.m_ID == SchemaVersion.f_ID())
				{
					bApplied = true;
					break;
				}
			}

			if (!bApplied)
			{
				if (!pFirstMissingVersionID)
					pFirstMissingVersionID = &SchemaVersion.f_ID();

				continue;
			}

			// An upgrade resumes from the latest applied version, so an inserted earlier version would never run.
			if (pFirstMissingVersionID)
			{
				co_return DMibErrorDatabaseInstance
					(
						NStr::CStr::CFormat("PostgreSQL schema version '{}' is not applied, but the later version '{}' is") << *pFirstMissingVersionID << SchemaVersion.f_ID()
					)
				;
			}

			CurrentSchemaVersionID = SchemaVersion.f_ID();
			iCurrentSchemaVersion = iSchemaVersion;
		}

		bool bSchemaChanged = CurrentSchemaVersionID != mp_Schema.f_ID();
		if (bSchemaChanged)
		{
			if (CurrentSchemaVersionID.f_IsEmpty())
			{
				co_await fg_PostgresSyncAdditiveSchema(Client, mp_Schema);

				for (umint iSchemaVersion = 0; iSchemaVersion < mp_SchemaVersions.f_GetLen(); ++iSchemaVersion)
					co_await fg_PostgresMarkSchemaVersionApplied(Client, mp_SchemaVersions[iSchemaVersion]);
			}
			else
			{
				for (umint iSchemaVersion = iCurrentSchemaVersion + 1; iSchemaVersion < mp_SchemaVersions.f_GetLen(); ++iSchemaVersion)
				{
					auto const &PreviousSchema = mp_SchemaVersions[iSchemaVersion - 1];
					auto const &NextSchema = mp_SchemaVersions[iSchemaVersion];
					CSqlSchemaVersionDescription PlannedPreviousSchema = PreviousSchema;
					CPostgresPlannedSchemaStorage PlannedSchemaStorage;

					umint iMigration = fg_PostgresFindMigration(mp_SchemaMigrations, PreviousSchema.f_ID(), NextSchema.f_ID());
					if (iMigration != umint(-1))
					{
						auto LiveDroppedChecks = co_await fg_PostgresApplyMigrationOperations(Client, mp_SchemaMigrations[iMigration], PreviousSchema, NextSchema);

						auto const &TargetSchema = mp_SchemaVersions[iSchemaVersion];
						auto const &Operations = mp_SchemaMigrations[iMigration].m_Operations;
						for (umint iOperation = 0; iOperation < Operations.f_GetLen(); ++iOperation)
						{
							fg_PostgresApplyMigrationOperationToPlannedSchema
								(
									PlannedPreviousSchema
									, mp_SchemaMigrations[iMigration]
									, Operations[iOperation]
									, TargetSchema
									, &LiveDroppedChecks[iOperation]
									, PlannedSchemaStorage
								)
							;
						}
					}

					co_await fg_PostgresSyncAdditiveSchema(Client, mp_SchemaVersions[iSchemaVersion], &PlannedPreviousSchema, fg_Move(PlannedSchemaStorage.m_StoppedChecks));
					co_await fg_PostgresMarkSchemaVersionApplied(Client, mp_SchemaVersions[iSchemaVersion]);
				}
			}
		}

		co_await Client(&CPostgresClientActor::f_CommitTransaction);

		bCommitted = true;
		ConnectionCheckout.f_MarkReusable();

		// Apply schema changes before opening transactions on the affected tables. A new checkout sees the new generation, but a transaction
		// already in progress can retain a prepared statement with an obsolete result type.
		if (bSchemaChanged)
			++mp_SchemaGeneration;

		co_return {};
	}

	NConcurrency::TCFuture<void> CPostgresDatabaseBackendActor::f_Insert(CSqlInsertOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		if (_Operation.m_pDescription)
		{
			auto const &Description = *_Operation.m_pDescription;
			auto StatementEntry = fp_EnsurePreparedInsert(&Description);
			auto PostgresValues = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
			if (ConnectionCheckout.m_pPreparedInsertCache->f_Find(&Description))
				co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_ExecutePrepared, StatementEntry.m_Name, fg_Move(PostgresValues));
			else
			{
				co_await ConnectionCheckout.m_Client
					(
						&CPostgresClientActor::f_PrepareStatement
						, StatementEntry.m_Name
						, StatementEntry.m_Sql
						, fg_PostgresValueTypes(StatementEntry.m_Description.m_InsertColumnTypes)
					)
				;
				ConnectionCheckout.m_pPreparedInsertCache->f_Insert(&Description, StatementEntry);
				co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_ExecutePrepared, StatementEntry.m_Name, fg_Move(PostgresValues));
			}
		}
		else
		{
			auto Sql = fg_PostgresInsertSql(_Operation);
			auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
			co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_ExecuteWithParameters, fg_Move(Sql), fg_Move(Values));
		}

		ConnectionCheckout.f_MarkReusable();

		co_return {};
	}

	NConcurrency::TCFuture<umint> CPostgresDatabaseBackendActor::f_InsertMany(CSqlBulkInsertOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		if (!_Operation.m_pDescription)
			co_return DMibErrorDatabaseInstance("PostgreSQL bulk insert requires a prepared insert description");

		auto const &Description = *_Operation.m_pDescription;
		auto StatementEntry = fp_EnsurePreparedInsert(&Description);

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		if (!ConnectionCheckout.m_pPreparedInsertCache->f_Find(&Description))
		{
			co_await ConnectionCheckout.m_Client
				(
					&CPostgresClientActor::f_PrepareStatement
					, StatementEntry.m_Name
					, StatementEntry.m_Sql
					, fg_PostgresValueTypes(StatementEntry.m_Description.m_InsertColumnTypes)
				)
			;
			ConnectionCheckout.m_pPreparedInsertCache->f_Insert(&Description, StatementEntry);
		}

		umint nTotalAffected = co_await ConnectionCheckout.m_Client
			(
				&CPostgresClientActor::f_ExecutePreparedBulk
				, StatementEntry.m_Name
				, fg_PostgresParameterBatchGenerator(fg_Move(_Operation.m_RowBatches), mp_Settings.m_nPipelineLength)
			)
		;

		ConnectionCheckout.f_MarkReusable();

		co_return nTotalAffected;
	}

	NConcurrency::TCFuture<CSqlValue> CPostgresDatabaseBackendActor::f_InsertReturning(CSqlInsertOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		auto Sql = fg_PostgresInsertSql(_Operation);
		auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
		CSqlRowFieldMapping Field;
		Field.m_ColumnName = fg_Move(_Operation.m_ReturningColumnName);
		Field.m_ValueType = _Operation.m_ReturningValueType;

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		CSqlValue Value = co_await fg_PostgresExecuteReturningValue(ConnectionCheckout.m_Client, fg_Move(Sql), fg_Move(Values), fg_Move(Field));

		ConnectionCheckout.f_MarkReusable();

		co_return Value;
	}

	NConcurrency::TCFuture<CSqlValue> CPostgresDatabaseBackendActor::f_UpsertReturning(CSqlUpsertOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		auto Sql = fg_PostgresUpsertSql(_Operation);
		auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
		CSqlRowFieldMapping Field;
		Field.m_ColumnName = fg_Move(_Operation.m_ReturningColumnName);
		Field.m_ValueType = _Operation.m_ReturningValueType;

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		CSqlValue Value = co_await fg_PostgresExecuteReturningValue(ConnectionCheckout.m_Client, fg_Move(Sql), fg_Move(Values), fg_Move(Field));

		ConnectionCheckout.f_MarkReusable();

		co_return Value;
	}

	NConcurrency::TCFuture<umint> CPostgresDatabaseBackendActor::f_Upsert(CSqlUpsertOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		umint nAffected = 0;
		if (_Operation.m_pDescription)
		{
			auto const &Description = *_Operation.m_pDescription;
			auto StatementEntry = fp_EnsurePreparedUpsert(&Description);
			auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
			if (!ConnectionCheckout.m_pPreparedUpsertCache->f_Find(&Description))
			{
				co_await ConnectionCheckout.m_Client
					(
						&CPostgresClientActor::f_PrepareStatement
						, StatementEntry.m_Name
						, StatementEntry.m_Sql
						, fg_PostgresValueTypes(StatementEntry.m_Description.m_InsertColumnTypes)
					)
				;
				ConnectionCheckout.m_pPreparedUpsertCache->f_Insert(&Description, StatementEntry);
			}

			nAffected = co_await fg_PostgresExecutePreparedAffected(ConnectionCheckout.m_Client, StatementEntry.m_Name, fg_Move(Values));
		}
		else
		{
			auto Sql = fg_PostgresUpsertSql(_Operation);
			auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
			nAffected = co_await fg_PostgresExecuteAffected(ConnectionCheckout.m_Client, fg_Move(Sql), fg_Move(Values));
		}

		ConnectionCheckout.f_MarkReusable();

		co_return nAffected;
	}

	NConcurrency::TCFuture<umint> CPostgresDatabaseBackendActor::f_Update(CSqlUpdateOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		umint nAffected = 0;
		if (_Operation.m_pDescription)
		{
			auto const &Description = *_Operation.m_pDescription;
			auto StatementEntry = fp_EnsurePreparedUpdate(&Description);
			auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
			bool bPrepared = ConnectionCheckout.m_pPreparedUpdateCache->f_Find(&Description) != nullptr;
			if (!bPrepared && !fg_PostgresValuesHaveNull(Values))
			{
				co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_PrepareStatement, StatementEntry.m_Name, StatementEntry.m_Sql, fg_PostgresParameterValueTypes(Values));
				ConnectionCheckout.m_pPreparedUpdateCache->f_Insert(&Description, StatementEntry);
				bPrepared = true;
			}

			if (bPrepared)
				nAffected = co_await fg_PostgresExecutePreparedAffected(ConnectionCheckout.m_Client, StatementEntry.m_Name, fg_Move(Values));
			else
				nAffected = co_await fg_PostgresExecuteAffected(ConnectionCheckout.m_Client, StatementEntry.m_Sql, fg_Move(Values));
		}
		else
		{
			auto Sql = fg_PostgresUpdateSql(_Operation);
			auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
			nAffected = co_await fg_PostgresExecuteAffected(ConnectionCheckout.m_Client, fg_Move(Sql), fg_Move(Values));
		}

		ConnectionCheckout.f_MarkReusable();

		co_return nAffected;
	}

	NConcurrency::TCFuture<CSqlValue> CPostgresDatabaseBackendActor::f_UpdateReturning(CSqlUpdateOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		auto Sql = fg_PostgresUpdateSql(_Operation);
		auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
		CSqlRowFieldMapping Field;
		Field.m_ColumnName = fg_Move(_Operation.m_ReturningColumnName);
		Field.m_ValueType = _Operation.m_ReturningValueType;

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		CSqlValue Value = co_await fg_PostgresExecuteReturningValue(ConnectionCheckout.m_Client, fg_Move(Sql), fg_Move(Values), fg_Move(Field));

		ConnectionCheckout.f_MarkReusable();

		co_return Value;
	}

	NConcurrency::TCFuture<umint> CPostgresDatabaseBackendActor::f_Delete(CSqlDeleteOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		umint nAffected = 0;
		if (_Operation.m_pDescription)
		{
			auto const &Description = *_Operation.m_pDescription;
			auto StatementEntry = fp_EnsurePreparedDelete(&Description);
			auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
			bool bPrepared = ConnectionCheckout.m_pPreparedDeleteCache->f_Find(&Description) != nullptr;
			if (!bPrepared && !fg_PostgresValuesHaveNull(Values))
			{
				co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_PrepareStatement, StatementEntry.m_Name, StatementEntry.m_Sql, fg_PostgresParameterValueTypes(Values));
				ConnectionCheckout.m_pPreparedDeleteCache->f_Insert(&Description, StatementEntry);
				bPrepared = true;
			}

			if (bPrepared)
				nAffected = co_await fg_PostgresExecutePreparedAffected(ConnectionCheckout.m_Client, StatementEntry.m_Name, fg_Move(Values));
			else
				nAffected = co_await fg_PostgresExecuteAffected(ConnectionCheckout.m_Client, StatementEntry.m_Sql, fg_Move(Values));
		}
		else
		{
			auto Sql = fg_PostgresDeleteSql(_Operation);
			auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
			nAffected = co_await fg_PostgresExecuteAffected(ConnectionCheckout.m_Client, fg_Move(Sql), fg_Move(Values));
		}

		ConnectionCheckout.f_MarkReusable();

		co_return nAffected;
	}

	NConcurrency::TCFuture<CSqlValue> CPostgresDatabaseBackendActor::f_DeleteReturning(CSqlDeleteOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		auto Sql = fg_PostgresDeleteSql(_Operation);
		auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
		CSqlRowFieldMapping Field;
		Field.m_ColumnName = fg_Move(_Operation.m_ReturningColumnName);
		Field.m_ValueType = _Operation.m_ReturningValueType;

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		CSqlValue Value = co_await fg_PostgresExecuteReturningValue(ConnectionCheckout.m_Client, fg_Move(Sql), fg_Move(Values), fg_Move(Field));

		ConnectionCheckout.f_MarkReusable();

		co_return Value;
	}

	NConcurrency::TCAsyncGenerator<CSqlRowDataBatch> CPostgresDatabaseBackendActor::fs_Select(CPostgresDatabaseBackendActor *_pBackend, CSqlSelectOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await _pBackend->f_CheckDestroyedOnResume();

		auto const &Description = *_Operation.m_pDescription;
		auto StatementEntry = _pBackend->fp_EnsurePreparedSelect(&Description);
		CSqlPreparedSelectStatementDescription const *pStatementDescription = &StatementEntry.m_Description;
		if (auto pException = fg_PostgresValidateSelectStatement(*pStatementDescription))
			co_return pException;

		if (_Operation.m_nResultRowLimit != 0 && !pStatementDescription->m_LimitOffset.m_bHasLimit)
			co_return DMibErrorDatabaseInstance("SELECT specifies a result-row limit but the prepared statement does not declare f_WithLimit()");
		if (_Operation.m_nResultRowOffset != 0 && !pStatementDescription->m_LimitOffset.m_bHasOffset)
			co_return DMibErrorDatabaseInstance("SELECT specifies a result-row offset but the prepared statement does not declare f_WithOffset()");
		auto Sql = StatementEntry.m_Sql;
		auto Mapping = pStatementDescription->m_RowMapping;
		auto Parameters = fg_Move(_Operation.m_Parameters);
		if (pStatementDescription->m_LimitOffset.m_bHasLimit)
			Parameters.f_InsertLast(_Operation.m_nResultRowLimit != 0 ? NPrivate::fg_SqlRowCountParameter(_Operation.m_nResultRowLimit) : TCLimitsInt<int64>::mc_Max);
		if (pStatementDescription->m_LimitOffset.m_bHasOffset)
			Parameters.f_InsertLast(NPrivate::fg_SqlRowCountParameter(_Operation.m_nResultRowOffset));
		auto nRowsPerBatch = _Operation.m_nRowsPerBatch ? _Operation.m_nRowsPerBatch : _pBackend->mp_Settings.m_nSelectRowsPerBatch;
		auto nPipelineLength = _pBackend->mp_Settings.m_nPipelineLength;
		auto ConnectionCheckout = co_await _pBackend->fp_CheckoutConnection();

		auto Values = co_await fg_PostgresValues(fg_Move(Parameters));
		auto Rows = co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_ExecuteRows, fg_Move(Sql), fg_Move(Values), nRowsPerBatch);

		for (auto iBatch = co_await fg_Move(Rows).f_GetPipelinedIterator(nPipelineLength); iBatch; co_await ++iBatch)
		{
			CSqlRowDataBatch Batch;
			for (auto &Row : *iBatch)
				Batch.f_InsertLast(co_await fg_PostgresMapRow(fg_Move(Row), Mapping));

			co_yield fg_Move(Batch);
		}

		ConnectionCheckout.f_MarkReusable();

		co_return {};
	}

	NConcurrency::TCFuture<umint> CPostgresDatabaseBackendActor::fs_Count(CPostgresDatabaseBackendActor *_pBackend, CSqlSelectOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await _pBackend->f_CheckDestroyedOnResume();

		auto const &Description = *_Operation.m_pDescription;
		auto StatementEntry = _pBackend->fp_EnsurePreparedSelect(&Description);
		if (auto pException = fg_PostgresValidateSelectStatement(StatementEntry.m_Description))
			co_return pException;

		auto Sql = StatementEntry.m_CountSql;
		auto Parameters = fg_Move(_Operation.m_Parameters);
		auto ConnectionCheckout = co_await _pBackend->fp_CheckoutConnection();

		auto Values = co_await fg_PostgresValues(fg_Move(Parameters));
		umint Count = co_await fg_PostgresExecuteCount(ConnectionCheckout.m_Client, fg_Move(Sql), fg_Move(Values));
		ConnectionCheckout.f_MarkReusable();

		co_return Count;
	}

	NConcurrency::TCFuture<bool> CPostgresDatabaseBackendActor::fs_Exists(CPostgresDatabaseBackendActor *_pBackend, CSqlSelectOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await _pBackend->f_CheckDestroyedOnResume();

		auto const &Description = *_Operation.m_pDescription;
		auto StatementEntry = _pBackend->fp_EnsurePreparedSelect(&Description);
		if (auto pException = fg_PostgresValidateSelectStatement(StatementEntry.m_Description))
			co_return pException;

		auto Sql = StatementEntry.m_ExistsSql;
		auto Parameters = fg_Move(_Operation.m_Parameters);
		auto ConnectionCheckout = co_await _pBackend->fp_CheckoutConnection();

		auto Values = co_await fg_PostgresValues(fg_Move(Parameters));
		bool bExists = co_await fg_PostgresExecuteExists(ConnectionCheckout.m_Client, fg_Move(Sql), fg_Move(Values));
		ConnectionCheckout.f_MarkReusable();

		co_return bExists;
	}

	NConcurrency::TCAsyncGenerator<CSqlRowDataBatch> CPostgresDatabaseBackendActor::f_Select(CSqlSelectOperation _Operation)
	{
		return fs_Select(this, fg_Move(_Operation));
	}

	NConcurrency::TCFuture<umint> CPostgresDatabaseBackendActor::f_Count(CSqlSelectOperation _Operation)
	{
		return fs_Count(this, fg_Move(_Operation));
	}

	NConcurrency::TCFuture<bool> CPostgresDatabaseBackendActor::f_Exists(CSqlSelectOperation _Operation)
	{
		return fs_Exists(this, fg_Move(_Operation));
	}

	NConcurrency::TCFuture<bool> fg_PostgresRawConnectionReusable(NConcurrency::TCActor<CPostgresClientActor> _Client, uint64 _nStatementDropsBefore)
	{
		if (co_await _Client(&CPostgresClientActor::f_IsInTransaction))
			co_return false;

		if (co_await _Client(&CPostgresClientActor::f_GetStatementDropCount) != _nStatementDropsBefore)
			co_return false;

		co_return co_await fg_PostgresResetSession(_Client);
	}

	NConcurrency::TCFuture<umint> CPostgresDatabaseBackendActor::f_ExecuteRaw(CSqlRawOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		if (_Operation.m_BackendRequirement == ESqlRawBackend::mc_SQLite)
			co_return DMibErrorDatabaseInstance("SQLite-specific raw SQL operation cannot run on the PostgreSQL backend");

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		auto Sql = fg_Move(_Operation.m_Sql);
		auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Parameters));
		uint64 nStatementDropsBefore = co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_GetStatementDropCount);
		ConnectionCheckout.f_MarkSessionStateChanged();
		// Discard the rows without decoding so an unsupported value cannot fail a statement that has already committed.
		auto Result = co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_ExecuteWithParametersSkipRows, fg_Move(Sql), fg_Move(Values));
		umint nAffected = 0;
		if (NException::CExceptionPointer pException = fg_PostgresParseAffectedRows(Result, nAffected))
			co_return pException;

		if (co_await fg_PostgresRawConnectionReusable(ConnectionCheckout.m_Client, nStatementDropsBefore))
			ConnectionCheckout.f_MarkReusable();

		co_return nAffected;
	}

	NConcurrency::TCFuture<CSqlRawResult> CPostgresDatabaseBackendActor::f_QueryRaw(CSqlRawOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		if (_Operation.m_BackendRequirement == ESqlRawBackend::mc_SQLite)
			co_return DMibErrorDatabaseInstance("SQLite-specific raw SQL operation cannot run on the PostgreSQL backend");

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		auto Sql = fg_Move(_Operation.m_Sql);
		auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Parameters));
		uint64 nStatementDropsBefore = co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_GetStatementDropCount);
		ConnectionCheckout.f_MarkSessionStateChanged();
		auto QueryResult = co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_ExecuteWithParameters, fg_Move(Sql), fg_Move(Values));

		if (co_await fg_PostgresRawConnectionReusable(ConnectionCheckout.m_Client, nStatementDropsBefore))
			ConnectionCheckout.f_MarkReusable();

		co_return fg_PostgresRawResult(fg_Move(QueryResult));
	}

	auto fg_PostgresEmptyRawRowStream() -> NConcurrency::TCAsyncGenerator<CSqlRawRowBatch>
	{
		co_return {};
	}

	static auto fg_PostgresRawRowStreamFromIterator
		(
			NConcurrency::TCAsyncGenerator<CPostgresRowStreamItem>::CPipelinedIterator _iItems
			, CPostgresConnectionCheckout _ConnectionCheckout
			, uint64 _nStatementDropsBefore
		)
		-> NConcurrency::TCAsyncGenerator<CSqlRawRowBatch>
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		for (; _iItems; co_await ++_iItems)
		{
			CPostgresRowStreamItem Item = fg_Move(*_iItems);
			if (Item.m_Description)
				continue;

			if (Item.m_Rows.f_IsEmpty())
				continue;

			CSqlRawRowBatch Batch;
			Batch.f_Reserve(Item.m_Rows.f_GetLen());
			for (auto &Row : Item.m_Rows)
				Batch.f_InsertLast(fg_PostgresRawRow(fg_Move(Row)));

			co_yield fg_Move(Batch);
		}

		if (co_await fg_PostgresRawConnectionReusable(_ConnectionCheckout.m_Client, _nStatementDropsBefore))
			_ConnectionCheckout.f_MarkReusable();

		co_return {};
	}

	NConcurrency::TCFuture<CSqlRawStream> CPostgresDatabaseBackendActor::f_QueryRawStream(CSqlRawOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		if (_Operation.m_BackendRequirement == ESqlRawBackend::mc_SQLite)
			co_return DMibErrorDatabaseInstance("SQLite-specific raw SQL operation cannot run on the PostgreSQL backend");

		auto nRowsPerBatch = _Operation.m_nRowsPerBatch ? _Operation.m_nRowsPerBatch : mp_Settings.m_nSelectRowsPerBatch;
		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		auto Sql = fg_Move(_Operation.m_Sql);
		auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Parameters));

		uint64 nStatementDropsBefore = co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_GetStatementDropCount);
		ConnectionCheckout.f_MarkSessionStateChanged();
		auto Items = co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_ExecuteRowsStream, fg_Move(Sql), fg_Move(Values), nRowsPerBatch);
		auto iItems = co_await fg_Move(Items).f_GetPipelinedIterator(mp_Settings.m_nPipelineLength);
		if (!iItems)
		{
			// A command without a row description, such as BEGIN, can still leave a transaction open after ReadyForQuery.
			if (co_await fg_PostgresRawConnectionReusable(ConnectionCheckout.m_Client, nStatementDropsBefore))
				ConnectionCheckout.f_MarkReusable();

			co_return CSqlRawStream{.m_Rows = fg_PostgresEmptyRawRowStream()};
		}

		CPostgresRowStreamItem FirstItem = fg_Move(*iItems);
		if (!FirstItem.m_Description)
			co_return DMibErrorDatabaseInstance("PostgreSQL raw stream did not produce a row description before rows");

		co_await ++iItems;

		CSqlRawStream Stream;
		Stream.m_Columns = fg_PostgresRawColumns(*FirstItem.m_Description);
		Stream.m_Rows = fg_PostgresRawRowStreamFromIterator(fg_Move(iItems), fg_Move(ConnectionCheckout), nStatementDropsBefore);

		co_return Stream;
	}

	NConcurrency::TCFuture<CSqlTransactionInterface> CPostgresDatabaseBackendActor::f_BeginTransaction(CSqlTransactionSettings _Settings)
	{
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();
		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		auto Transaction = NConcurrency::fg_ConstructActor<CPostgresTransactionActor>
			(
				false
				, _Settings
				, fg_Move(ConnectionCheckout)
				, mp_Settings.m_nSelectRowsPerBatch
				, mp_Settings.m_nPipelineLength
				, NConcurrency::fg_ThisActor(this)
				, mp_pPreparedSelectCache
				, mp_pPreparedInsertCache
				, mp_pPreparedUpdateCache
				, mp_pPreparedDeleteCache
				, mp_pPreparedUpsertCache
			)
		;
		co_await Transaction(&CPostgresTransactionActor::f_OpenBegin);

		co_return Transaction;
	}

	NConcurrency::TCFuture<CSqlTransactionInterface> CPostgresDatabaseBackendActor::f_BeginReadTransaction(CSqlTransactionSettings _Settings)
	{
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();
		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		auto Transaction = NConcurrency::fg_ConstructActor<CPostgresTransactionActor>
			(
				true
				, _Settings
				, fg_Move(ConnectionCheckout)
				, mp_Settings.m_nSelectRowsPerBatch
				, mp_Settings.m_nPipelineLength
				, NConcurrency::fg_ThisActor(this)
				, mp_pPreparedSelectCache
				, mp_pPreparedInsertCache
				, mp_pPreparedUpdateCache
				, mp_pPreparedDeleteCache
				, mp_pPreparedUpsertCache
			)
		;
		co_await Transaction(&CPostgresTransactionActor::f_OpenBegin);

		co_return Transaction;
	}
}
