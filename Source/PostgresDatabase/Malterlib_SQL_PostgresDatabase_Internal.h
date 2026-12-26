// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

#include <Mib/SQL/PostgresDatabase>
#include <Mib/Container/LinkedList>
#include <Mib/Container/Map>
#include <Mib/Concurrency/AsyncDestroy>
#include <Mib/Concurrency/ActorSequencerActor>
#include <Mib/Concurrency/LogError>
#include <Mib/Intrusive/AVLTree>
#include <Mib/Intrusive/DoublyLinkedList>
#include <Mib/Storage/Pointer>

namespace NMib::NSQL::NPrivate
{
	struct CPostgresPreparedCacheEntryBase
	{
		CPostgresPreparedCacheEntryBase() = default;
		CPostgresPreparedCacheEntryBase(CPostgresPreparedCacheEntryBase const &_Other);

		CPostgresPreparedCacheEntryBase &operator = (CPostgresPreparedCacheEntryBase const &_Other);

		CSqlQueryID m_QueryID;
		NStr::CStr m_Sql;
		NStr::CStr m_Name;
		NIntrusive::TCAVLLink<> m_QueryIDLink;
	};

	struct CPostgresPreparedCacheQueryIDCompare
	{
		CSqlQueryID operator () (CPostgresPreparedCacheEntryBase const &_Node) const;
	};

	using CPostgresPreparedCacheByQueryID = NIntrusive::TCAVLTree<&CPostgresPreparedCacheEntryBase::m_QueryIDLink, CPostgresPreparedCacheQueryIDCompare>;

	struct CPostgresPreparedSelectCacheEntry : public CPostgresPreparedCacheEntryBase
	{
		CSqlPreparedSelectStatementDescription m_Description;
		NStr::CStr m_CountSql;
		NStr::CStr m_ExistsSql;
	};

	struct CPostgresPreparedInsertCacheEntry : public CPostgresPreparedCacheEntryBase
	{
		CSqlPreparedInsertStatementDescription m_Description;
	};

	struct CPostgresPreparedUpdateCacheEntry : public CPostgresPreparedCacheEntryBase
	{
		CSqlPreparedUpdateStatementDescription m_Description;
	};

	struct CPostgresPreparedDeleteCacheEntry : public CPostgresPreparedCacheEntryBase
	{
		CSqlPreparedDeleteStatementDescription m_Description;
	};

	struct CPostgresPreparedUpsertCacheEntry : public CPostgresPreparedCacheEntryBase
	{
		CSqlPreparedUpsertStatementDescription m_Description;
	};

	template <typename t_CEntry, typename t_CDescription>
	struct TCPostgresPreparedCache
	{
		using CEntry = t_CEntry;
		using CDescription = t_CDescription;

		TCPostgresPreparedCache() = default;
		TCPostgresPreparedCache(TCPostgresPreparedCache const &_Other);
		~TCPostgresPreparedCache();

		TCPostgresPreparedCache &operator = (TCPostgresPreparedCache const &_Other);

		DMibReturnsPart() CEntry const *f_Find(CDescription const *_pDescription) const;
		DMibReturnsPart() CEntry const *f_FindByPointer(CDescription const *_pDescription) const;
		CEntry &f_Insert(CDescription const *_pDescription, CEntry const &_Entry);
		void f_Clear();
		bool f_IsEmpty() const;

		NContainer::TCMap<CDescription const *, CEntry> m_ByPointer;
		DMibOwnsLinked CPostgresPreparedCacheByQueryID m_ByQueryID;

	private:
		void fp_CheckCollision(CDescription const *_pDescription, CEntry const &_Entry) const;
	};

	using CPostgresPreparedSelectCache = TCPostgresPreparedCache<CPostgresPreparedSelectCacheEntry, CSqlSelectOperationDescription>;
	using CPostgresPreparedInsertCache = TCPostgresPreparedCache<CPostgresPreparedInsertCacheEntry, CSqlInsertOperationDescription>;
	using CPostgresPreparedUpdateCache = TCPostgresPreparedCache<CPostgresPreparedUpdateCacheEntry, CSqlUpdateOperationDescription>;
	using CPostgresPreparedDeleteCache = TCPostgresPreparedCache<CPostgresPreparedDeleteCacheEntry, CSqlDeleteOperationDescription>;
	using CPostgresPreparedUpsertCache = TCPostgresPreparedCache<CPostgresPreparedUpsertCacheEntry, CSqlUpsertOperationDescription>;

	struct CPostgresAppliedSchemaVersion
	{
		NStr::CStr m_ID;
		NStr::CStr m_Checksum;
	};

	struct CPostgresTransactionActor;
	struct CPostgresConnectionPoolEntry;

	struct CPostgresConnectionCheckoutState
	{
		bool m_bReusable = false;
	};

	struct CPostgresConnectionCheckout
	{
		void f_MarkReusable(bool _bReusable = true);

		NConcurrency::TCActor<CPostgresClientActor> m_Client;
		CPostgresPreparedSelectCache *m_pPreparedSelectCache = nullptr;
		CPostgresPreparedInsertCache *m_pPreparedInsertCache = nullptr;
		CPostgresPreparedUpdateCache *m_pPreparedUpdateCache = nullptr;
		CPostgresPreparedDeleteCache *m_pPreparedDeleteCache = nullptr;
		CPostgresPreparedUpsertCache *m_pPreparedUpsertCache = nullptr;
		NStorage::TCSharedPointer<CPostgresConnectionCheckoutState> m_pState;
		NConcurrency::CActorSubscription m_ReleaseSubscription;
	};

	struct CPostgresConnectionPoolEntry
	{
		DMibListLinkDS_Link(CPostgresConnectionPoolEntry, m_FreeLink);

		NConcurrency::TCActor<CPostgresClientActor> m_Client;
		CPostgresPreparedSelectCache m_PreparedSelectCache;
		CPostgresPreparedInsertCache m_PreparedInsertCache;
		CPostgresPreparedUpdateCache m_PreparedUpdateCache;
		CPostgresPreparedDeleteCache m_PreparedDeleteCache;
		CPostgresPreparedUpsertCache m_PreparedUpsertCache;
		uint64 m_ConnectionGeneration = 0; // Distinguishes a current connection loss from a late notification for an earlier connection.
		uint64 m_SchemaGeneration = 0;     // Identifies the schema generation used to prepare the session's statements.
		bool m_bConnected = false;
	};

	struct CPostgresDatabaseBackendActor : public ICSqlDatabaseBackendActor
	{
		CPostgresDatabaseBackendActor(DMibKeepsArgument ICSqlSchemaVersions const *_pSchemaVersions, CPostgresDatabaseBackendSettings _Settings);

		static NConcurrency::TCAsyncGenerator<CSqlRowDataBatch> fs_Select(CPostgresDatabaseBackendActor *_pBackend, CSqlSelectOperation _Operation);
		static NConcurrency::TCFuture<umint> fs_Count(CPostgresDatabaseBackendActor *_pBackend, CSqlSelectOperation _Operation);
		static NConcurrency::TCFuture<bool> fs_Exists(CPostgresDatabaseBackendActor *_pBackend, CSqlSelectOperation _Operation);

		CSqlDatabaseBackendCapabilities f_Capabilities() const override;
		NConcurrency::TCFuture<void> f_Open() override;
		NConcurrency::TCFuture<void> f_ApplySchema() override;
		NConcurrency::TCFuture<void> f_Insert(CSqlInsertOperation _Operation) override;
		NConcurrency::TCFuture<umint> f_InsertMany(CSqlBulkInsertOperation _Operation) override;
		NConcurrency::TCFuture<CSqlValue> f_InsertReturning(CSqlInsertOperation _Operation) override;
		NConcurrency::TCFuture<umint> f_Upsert(CSqlUpsertOperation _Operation) override;
		NConcurrency::TCFuture<CSqlValue> f_UpsertReturning(CSqlUpsertOperation _Operation) override;
		NConcurrency::TCFuture<umint> f_Update(CSqlUpdateOperation _Operation) override;
		NConcurrency::TCFuture<CSqlValue> f_UpdateReturning(CSqlUpdateOperation _Operation) override;
		NConcurrency::TCFuture<umint> f_Delete(CSqlDeleteOperation _Operation) override;
		NConcurrency::TCFuture<CSqlValue> f_DeleteReturning(CSqlDeleteOperation _Operation) override;
		NConcurrency::TCAsyncGenerator<CSqlRowDataBatch> f_Select(CSqlSelectOperation _Operation) override;
		NConcurrency::TCFuture<umint> f_Count(CSqlSelectOperation _Operation) override;
		NConcurrency::TCFuture<bool> f_Exists(CSqlSelectOperation _Operation) override;
		NConcurrency::TCFuture<umint> f_ExecuteRaw(CSqlRawOperation _Operation) override;
		NConcurrency::TCFuture<CSqlRawResult> f_QueryRaw(CSqlRawOperation _Operation) override;
		NConcurrency::TCFuture<CSqlRawStream> f_QueryRawStream(CSqlRawOperation _Operation) override;
		NConcurrency::TCFuture<CSqlTransactionInterface> f_BeginTransaction(CSqlTransactionSettings _Settings = {}) override;
		NConcurrency::TCFuture<CSqlTransactionInterface> f_BeginReadTransaction(CSqlTransactionSettings _Settings = {}) override;

	private:
		friend struct CPostgresTransactionActor;

		NConcurrency::TCFuture<void> fp_Destroy() override;
		NConcurrency::TCFuture<CPostgresConnectionCheckout> fp_CheckoutConnection();
		NConcurrency::TCFuture<void> fp_WatchConnection(CPostgresConnectionPoolEntry *_pEntry);
		auto fp_MakeReleaseSubscription
			(
				DMibActorEntriesOf(mp_ConnectionPool) CPostgresConnectionPoolEntry *_pEntry
				, NStorage::TCSharedPointer<CPostgresConnectionCheckoutState> const &_pState
			)
			-> NConcurrency::CActorSubscription
		;
		void fp_NotifyConnectionAvailable();
		CPostgresPreparedSelectCacheEntry fp_EnsurePreparedSelect(DMibStaticStorage CSqlSelectOperationDescription const *_pDescription);
		CPostgresPreparedSelectCacheEntry fp_GetPreparedSelect(CSqlSelectOperationDescription const *_pDescription);
		CPostgresPreparedInsertCacheEntry fp_EnsurePreparedInsert(DMibStaticStorage CSqlInsertOperationDescription const *_pDescription);
		CPostgresPreparedInsertCacheEntry fp_GetPreparedInsert(DMibStaticStorage CSqlInsertOperationDescription const *_pDescription);
		CPostgresPreparedUpdateCacheEntry fp_EnsurePreparedUpdate(DMibStaticStorage CSqlUpdateOperationDescription const *_pDescription);
		CPostgresPreparedUpdateCacheEntry fp_GetPreparedUpdate(CSqlUpdateOperationDescription const *_pDescription);
		CPostgresPreparedDeleteCacheEntry fp_EnsurePreparedDelete(DMibStaticStorage CSqlDeleteOperationDescription const *_pDescription);
		CPostgresPreparedDeleteCacheEntry fp_GetPreparedDelete(CSqlDeleteOperationDescription const *_pDescription);
		CPostgresPreparedUpsertCacheEntry fp_EnsurePreparedUpsert(DMibStaticStorage CSqlUpsertOperationDescription const *_pDescription);
		CPostgresPreparedUpsertCacheEntry fp_GetPreparedUpsert(CSqlUpsertOperationDescription const *_pDescription);

		ICSqlSchemaVersions const *mp_pSchemaVersions = nullptr;
		CSqlSchemaVersionDescription mp_Schema;
		NContainer::TCVector<CSqlSchemaVersionDescription> mp_SchemaVersions;
		NContainer::TCVector<CSqlSchemaMigrationDescription> mp_SchemaMigrations;
		CPostgresDatabaseBackendSettings mp_Settings;
		DMibActorEntries() NContainer::TCLinkedList<CPostgresConnectionPoolEntry> mp_ConnectionPool; // Checkouts borrow pointers to entries, which remain until actor destruction.
		DMibActorEntriesOf(mp_ConnectionPool) DMibListLinkDS_List(CPostgresConnectionPoolEntry, m_FreeLink) mp_FreeConnectionPoolEntries;
		NContainer::TCLinkedList<NConcurrency::TCPromise<void>> mp_ConnectionPoolWaiters;
		NStorage::TCSharedPointer<CPostgresPreparedSelectCache> mp_pPreparedSelectCache;
		NStorage::TCSharedPointer<CPostgresPreparedInsertCache> mp_pPreparedInsertCache;
		NStorage::TCSharedPointer<CPostgresPreparedUpdateCache> mp_pPreparedUpdateCache;
		NStorage::TCSharedPointer<CPostgresPreparedDeleteCache> mp_pPreparedDeleteCache;
		NStorage::TCSharedPointer<CPostgresPreparedUpsertCache> mp_pPreparedUpsertCache;
		uint64 mp_SchemaGeneration = 0; // Advances when f_ApplySchema commits a change to the recorded version so checkout can identify sessions whose cached statements need clearing.
	};

	struct CPostgresTransactionServerState
	{
		bool m_bEnded = false;                // This handle's transaction ended even if the session started another with AND CHAIN.
		bool m_bStatementsDropped = false;    // Dropped or stale statements prevent the connection from returning to the pool.
		bool m_bDisconnected = false;         // A closed connection ends the transaction and cannot return to the pool.
		bool m_bPreparedCachesStale = false;  // Remains set until the transaction clears its caches after statements are dropped.
		bool m_bRawSqlAttempted = false;      // Even failed raw SQL can leave session state that needs resetting while preserving prepared statements.
		bool m_bReadOnly = false;             // Records the initial mode because raw SQL can change the server's mode.
		bool m_bTransactionMarkerSet = false; // A chained transaction lacks the marker unless it was set for the whole session.
	};

	struct CPostgresTransactionActor : public ICSqlTransactionActor
	{
		CPostgresTransactionActor
			(
				bool _bReadOnly
				, CSqlTransactionSettings _TransactionSettings
				, CPostgresConnectionCheckout _ConnectionCheckout
				, umint _nSelectRowsPerBatch
				, uint32 _nPipelineLength
				, NConcurrency::TCActor<CPostgresDatabaseBackendActor> _Backend
				, NStorage::TCSharedPointer<CPostgresPreparedSelectCache> _pPreparedSelectCache
				, NStorage::TCSharedPointer<CPostgresPreparedInsertCache> _pPreparedInsertCache
				, NStorage::TCSharedPointer<CPostgresPreparedUpdateCache> _pPreparedUpdateCache
				, NStorage::TCSharedPointer<CPostgresPreparedDeleteCache> _pPreparedDeleteCache
				, NStorage::TCSharedPointer<CPostgresPreparedUpsertCache> _pPreparedUpsertCache
			)
		;

		static NConcurrency::TCAsyncGenerator<CSqlRowDataBatch> fs_Select(CPostgresTransactionActor *_pTransaction, CSqlSelectOperation _Operation);
		static NConcurrency::TCFuture<umint> fs_Count(CPostgresTransactionActor *_pTransaction, CSqlSelectOperation _Operation);
		static NConcurrency::TCFuture<bool> fs_Exists(CPostgresTransactionActor *_pTransaction, CSqlSelectOperation _Operation);

		NConcurrency::TCFuture<void> f_OpenBegin();
		NConcurrency::TCFuture<void> f_Insert(CSqlInsertOperation _Operation) override;
		NConcurrency::TCFuture<umint> f_InsertMany(CSqlBulkInsertOperation _Operation) override;
		NConcurrency::TCFuture<CSqlValue> f_InsertReturning(CSqlInsertOperation _Operation) override;
		NConcurrency::TCFuture<umint> f_Upsert(CSqlUpsertOperation _Operation) override;
		NConcurrency::TCFuture<CSqlValue> f_UpsertReturning(CSqlUpsertOperation _Operation) override;
		NConcurrency::TCFuture<umint> f_Update(CSqlUpdateOperation _Operation) override;
		NConcurrency::TCFuture<CSqlValue> f_UpdateReturning(CSqlUpdateOperation _Operation) override;
		NConcurrency::TCFuture<umint> f_Delete(CSqlDeleteOperation _Operation) override;
		NConcurrency::TCFuture<CSqlValue> f_DeleteReturning(CSqlDeleteOperation _Operation) override;
		NConcurrency::TCAsyncGenerator<CSqlRowDataBatch> f_Select(CSqlSelectOperation _Operation) override;
		NConcurrency::TCFuture<umint> f_Count(CSqlSelectOperation _Operation) override;
		NConcurrency::TCFuture<bool> f_Exists(CSqlSelectOperation _Operation) override;
		NConcurrency::TCFuture<umint> f_ExecuteRaw(CSqlRawOperation _Operation) override;
		NConcurrency::TCFuture<CSqlRawResult> f_QueryRaw(CSqlRawOperation _Operation) override;
		NConcurrency::TCFuture<CSqlRawStream> f_QueryRawStream(CSqlRawOperation _Operation) override;
		NConcurrency::TCFuture<NStr::CStr> f_CreateSavepoint() override;
		NConcurrency::TCFuture<void> f_ReleaseSavepoint(NStr::CStr _Name) override;
		NConcurrency::TCFuture<void> f_RollbackToSavepoint(NStr::CStr _Name) override;
		NConcurrency::TCFuture<NStr::CStr> f_CreateScopeSavepoint() override;
		NConcurrency::TCFuture<void> f_EndScopeSavepoint(NStr::CStr _Name, ESqlTransactionScopeEnd _End) override;
		NConcurrency::TCFuture<void> f_CommitTransaction() override;
		NConcurrency::TCFuture<void> f_RollbackTransaction() override;

	private:
		NConcurrency::TCFuture<void> fp_Destroy() override;
		bool fp_EndedByServer();
		NException::CExceptionPointer fp_CheckNotFinished();
		NException::CExceptionPointer fp_CheckUsableInSequence();
		NConcurrency::TCFuture<NStr::CStr> fp_CreateSavepoint(NPrivate::CSqlSavepointStack::EKind _Kind);
		CPostgresPreparedSelectCacheEntry fp_GetPreparedSelect(CSqlSelectOperationDescription const *_pDescription);
		NConcurrency::TCFuture<void> fp_WarmPreparedSelect(DMibStaticStorage CSqlSelectOperationDescription const *_pDescription);
		CPostgresPreparedInsertCacheEntry fp_GetPreparedInsert(DMibStaticStorage CSqlInsertOperationDescription const *_pDescription);
		NConcurrency::TCFuture<void> fp_WarmPreparedInsert(DMibStaticStorage CSqlInsertOperationDescription const *_pDescription);
		CPostgresPreparedUpdateCacheEntry fp_GetPreparedUpdate(CSqlUpdateOperationDescription const *_pDescription);
		auto fp_WarmPreparedUpdate(DMibStaticStorage CSqlUpdateOperationDescription const *_pDescription, NContainer::TCVector<EPostgresValueType> _ParameterTypes)
			-> NConcurrency::TCFuture<void>
		;
		CPostgresPreparedDeleteCacheEntry fp_GetPreparedDelete(CSqlDeleteOperationDescription const *_pDescription);
		auto fp_WarmPreparedDelete(DMibStaticStorage CSqlDeleteOperationDescription const *_pDescription, NContainer::TCVector<EPostgresValueType> _ParameterTypes)
			-> NConcurrency::TCFuture<void>
		;
		CPostgresPreparedUpsertCacheEntry fp_GetPreparedUpsert(CSqlUpsertOperationDescription const *_pDescription);
		NConcurrency::TCFuture<void> fp_WarmPreparedUpsert(DMibStaticStorage CSqlUpsertOperationDescription const *_pDescription);

		bool mp_bReadOnly = false;
		CSqlTransactionSettings mp_TransactionSettings;
		CPostgresConnectionCheckout mp_ConnectionCheckout;
		umint mp_nSelectRowsPerBatch = 0;
		uint32 mp_nPipelineLength = 5;
		NConcurrency::TCActor<CPostgresDatabaseBackendActor> mp_Backend;
		NConcurrency::CSequencer mp_Sequencer;
		NStorage::TCSharedPointer<CPostgresPreparedSelectCache> mp_pPreparedSelectCache;
		NStorage::TCSharedPointer<CPostgresPreparedInsertCache> mp_pPreparedInsertCache;
		NStorage::TCSharedPointer<CPostgresPreparedUpdateCache> mp_pPreparedUpdateCache;
		NStorage::TCSharedPointer<CPostgresPreparedDeleteCache> mp_pPreparedDeleteCache;
		NStorage::TCSharedPointer<CPostgresPreparedUpsertCache> mp_pPreparedUpsertCache;
		umint mp_iNextSavepoint = 0;
		NPrivate::CSqlSavepointStack mp_Savepoints;
		bool mp_bFinished = false;
		bool mp_bCommitted = false;
		bool mp_bEndedByServer = false;
		NException::CExceptionPointer mp_pCommitException;
		NStorage::TCSharedPointer<CPostgresTransactionServerState> mp_pServerState = fg_Construct();
	};

	void fg_PostgresAppendQuotedIdentifier(NStr::CStr::CAppender &_Appender, NStr::CStr const &_Identifier);
	void fg_PostgresAppendStringLiteral(NStr::CStr::CAppender &_Appender, NStr::CStr const &_Value);
	NStr::CStr const &fg_PostgresColumnDefaultSql(CSqlColumnDescription const &_Column);
	bool fg_PostgresColumnIsGenerated(CSqlColumnDescription const &_Column);
	NStr::CStr fg_PostgresCreateTable(CSqlTableDescription const &_Table, bool _bIfNotExists = false, bool _bIncludeForeignKeys = true);
	NStr::CStr fg_PostgresColumnType(CSqlColumnDescription const &_Column);
	void fg_PostgresAppendColumnDefinition(NStr::CStr::CAppender &_Appender, CSqlColumnDescription const &_Column);
	void fg_PostgresAppendConstraintDefinition(NStr::CStr::CAppender &_Appender, CSqlConstraintDescription const &_Constraint);
	NStr::CStr fg_PostgresConstraintDefinitionSql(CSqlConstraintDescription const &_Constraint);
	NStr::CStr fg_PostgresColumnDefinitionSql(CSqlColumnDescription const &_Column);
	NStr::CStr fg_PostgresCreateIndex(CSqlTableDescription const &_Table, CSqlIndexDescription const &_Index, bool _bIfNotExists = false);
	NStr::CStr fg_PostgresAlterTableAddColumn(CSqlTableDescription const &_Table, CSqlColumnDescription const &_Column);
	NStr::CStr fg_PostgresAlterTableAddConstraint(CSqlTableDescription const &_Table, CSqlConstraintDescription const &_Constraint);
	NStr::CStr fg_PostgresRenameTable(CSqlSchemaMigrationOperationDescription const &_Operation);
	NStr::CStr fg_PostgresRenameColumn(CSqlSchemaMigrationOperationDescription const &_Operation);
	NStr::CStr fg_PostgresDropTable(NStr::CStr const &_TableName);
	NStr::CStr fg_PostgresDropColumn(CSqlSchemaMigrationOperationDescription const &_Operation);
	NStr::CStr fg_PostgresUpdateColumnSql(CSqlSchemaMigrationOperationDescription const &_Operation);
	// Captures the definition of a child foreign key dropped by a planned rebuild.
	struct CPostgresPlannedForeignKey
	{
		CSqlTableDescription m_Table; // Later operations rename this table description along with the table.
		CSqlConstraintDescription m_Constraint;
	};

	auto fg_PostgresMigrationOperationStatements
		(
			CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaMigrationOperationDescription const &_Operation
			, CSqlSchemaVersionDescription const &_TargetSchema
			, CSqlSchemaVersionDescription const *_pPreviousSchema
			, NContainer::TCVector<CPostgresPlannedForeignKey> &o_ForeignKeys
		)
		-> NConcurrency::TCWrapped<NContainer::TCVector<NStr::CStr>>
	;
	auto fg_PostgresSyncAdditiveSchemaStatements(CSqlSchemaVersionDescription const &_Schema, CSqlSchemaVersionDescription const *_pPreviousSchema)
		-> NConcurrency::TCWrapped<NContainer::TCVector<NStr::CStr>>
	;
	NContainer::TCVector<NStr::CStr> fg_PostgresCreateSchemaStatements(CSqlSchemaVersionDescription const &_Schema);
	NStr::CStr fg_PostgresCreateSchemaVersionTableSql();
	NStr::CStr fg_PostgresReadSchemaVersionsSql();
	NStr::CStr fg_PostgresHasTableSql();
	NStr::CStr fg_PostgresHasColumnSql();
	NStr::CStr fg_PostgresHasConstraintSql();
	NStr::CStr fg_PostgresInsertSchemaVersionSql();
	NStr::CStr fg_PostgresInsertSql(CSqlInsertOperation const &_Operation);
	NStr::CStr fg_PostgresUpsertSql(CSqlUpsertOperation const &_Operation);
	NStr::CStr fg_PostgresUpsertSql(CSqlPreparedUpsertStatementDescription const &_Description);
	NStr::CStr fg_PostgresUpdateSql(CSqlUpdateOperation const &_Operation);
	NStr::CStr fg_PostgresUpdateSql(CSqlPreparedUpdateStatementDescription const &_Description);
	NStr::CStr fg_PostgresDeleteSql(CSqlDeleteOperation const &_Operation);
	NStr::CStr fg_PostgresDeleteSql(CSqlPreparedDeleteStatementDescription const &_Description);
	NStr::CStr fg_PostgresSelectSql(CSqlPreparedSelectStatementDescription const &_Statement, umint _nWhereParameterCount);
	NStr::CStr fg_PostgresSelectCountSql(CSqlPreparedSelectStatementDescription const &_Statement);
	NStr::CStr fg_PostgresSelectExistsSql(CSqlPreparedSelectStatementDescription const &_Statement);
	NException::CExceptionPointer fg_PostgresValidateSelectStatement(CSqlPreparedSelectStatementDescription const &_Statement);
	bool fg_PostgresSelectHasSetOperandModifiers(CSqlPreparedSelectStatementDescription const &_Statement);
	NStr::CStr fg_PostgresPreparedInsertName(CSqlQueryID _QueryID);
	NStr::CStr fg_PostgresPreparedSelectName(CSqlQueryID _QueryID);
	NStr::CStr fg_PostgresPreparedUpdateName(CSqlQueryID _QueryID);
	NStr::CStr fg_PostgresPreparedDeleteName(CSqlQueryID _QueryID);
	NStr::CStr fg_PostgresPreparedUpsertName(CSqlQueryID _QueryID);
	NConcurrency::TCFuture<umint> fg_PostgresExecuteCount(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _Sql, NContainer::TCVector<CPostgresValue> _Values);
	NConcurrency::TCFuture<bool> fg_PostgresExecuteExists(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _Sql, NContainer::TCVector<CPostgresValue> _Values);
	NConcurrency::TCFuture<umint> fg_PostgresExecuteAffected(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _Sql, NContainer::TCVector<CPostgresValue> _Values);
	NConcurrency::TCFuture<umint> fg_PostgresExecutePreparedAffected(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _Name, NContainer::TCVector<CPostgresValue> _Values);
	NException::CExceptionPointer fg_PostgresParseAffectedRows(CPostgresQueryResult const &_Result, umint &o_nRows);
	auto fg_PostgresParameterBatchGenerator(NConcurrency::TCAsyncGenerator<CSqlBulkInsertRowBatch> _RowBatches, uint32 _nPipelineLength)
		-> NConcurrency::TCAsyncGenerator<NContainer::TCVector<NContainer::TCVector<CPostgresValue>>>
	;
	auto fg_PostgresExecuteReturningValue(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _Sql, NContainer::TCVector<CPostgresValue> _Values, CSqlRowFieldMapping _Field)
		-> NConcurrency::TCFuture<CSqlValue>
	;
	NConcurrency::TCWrapped<CPostgresValue> fg_PostgresValue(CSqlValue &&_Value);
	NConcurrency::TCWrapped<NContainer::TCVector<CPostgresValue>> fg_PostgresValues(NContainer::TCVector<CSqlValue> &&_Values);
	NConcurrency::TCWrapped<NContainer::TCVector<CPostgresValue>> fg_PostgresValues(NContainer::TCVector<CSqlColumnValue> &&_Values);
	EPostgresValueType fg_PostgresValueType(ESqlValueType _ValueType);
	NContainer::TCVector<EPostgresValueType> fg_PostgresValueTypes(NContainer::TCVector<ESqlValueType> const &_ValueTypes);
	NConcurrency::TCFuture<bool> fg_PostgresResetSession(NConcurrency::TCActor<CPostgresClientActor> _Client);
	bool fg_PostgresValuesHaveNull(NContainer::TCVector<CPostgresValue> const &_Values);
	NContainer::TCVector<EPostgresValueType> fg_PostgresParameterValueTypes(NContainer::TCVector<CPostgresValue> const &_Values);
	NContainer::TCVector<EPostgresValueType> fg_PostgresParameterTypes(CSqlParameterTypesDescription _ParameterTypes);
	NConcurrency::TCWrapped<CSqlValue> fg_PostgresSqlValue(CPostgresValue &&_Value, CSqlRowFieldMapping const &_Field);
	CSqlValue fg_PostgresSqlValueRaw(CPostgresValue &&_Value);
	ESqlValueType fg_PostgresSqlValueTypeForBackendType(EPostgresValueType _Type);
	NConcurrency::TCWrapped<CSqlRowDataPointer> fg_PostgresMapRow(CPostgresDataRow &&_Row, CSqlRowMapping const &_Mapping);
	CSqlRawResult fg_PostgresRawResult(CPostgresQueryResult &&_QueryResult);
	NContainer::TCVector<CSqlRawColumnDescription> fg_PostgresRawColumns(CPostgresRowDescription const &_Description);
	auto fg_PostgresEmptyRawRowStream() -> NConcurrency::TCAsyncGenerator<CSqlRawRowBatch>;
	CSqlRawRow fg_PostgresRawRow(CPostgresDataRow &&_Row);
}

#include "Malterlib_SQL_PostgresDatabase_Internal.hpp"
