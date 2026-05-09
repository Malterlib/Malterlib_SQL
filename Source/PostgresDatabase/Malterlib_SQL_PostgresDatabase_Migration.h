// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

#include "Malterlib_SQL_PostgresDatabase_Internal.h"

namespace NMib::NSQL::NPrivate
{
	enum class EPostgresLiveIndex : uint8
	{
		mc_NotOwned        // No index of the table holds the name, or a constraint owns the index.
		, mc_Declared
		, mc_UniqueKeyKept // Another unique index of the table holds the name, and the declared unique index enforces its key over every row.
		, mc_Unique        // Another unique index of the table holds the name.
		, mc_Other
	};

	struct CPostgresStoppedCheck
	{
		NStr::CStr m_TableName;
		NStr::CStr m_Name;
	};

	// The planned schema borrows these strings and column options.
	struct CPostgresPlannedSchemaStorage
	{
		NContainer::TCVector<NStorage::TCUniquePointer<NStr::CStr>> m_Strings;
		NContainer::TCVector<NStorage::TCUniquePointer<NContainer::TCVector<CNonPortableColumnOptions>>> m_Options;
		NContainer::TCVector<CPostgresStoppedCheck> m_StoppedChecks;
	};

	struct CPostgresChildForeignKey
	{
		NStr::CStr m_ChildSchema;                // The child can reside outside the schema resolved by the search path.
		NStr::CStr m_ChildTable;
		NStr::CStr m_ParentTable;
		NStr::CStr m_Name;
		NStr::CStr m_Definition;
		NContainer::TCVector<NStr::CStr> m_ReferencedColumns;
		NStorage::TCOptional<NStr::CStr> m_Comment;
		bool m_bUpdateActs = false;              // The key has an ON UPDATE action other than NO ACTION.
		bool m_bCreatedByDeclaration = false;
		bool m_bReferencedValuesChanged = false; // A backfill changed a referenced column while the key was detached.
		bool m_bChildUpdated = false;            // A backfill changed a column of the key in the child while the key was detached.
	};

	enum class EPostgresLiveForeignKey : uint8
	{
		mc_Missing // The table has no constraint of the name.
		, mc_Declared
		, mc_Other
	};

	struct CPostgresSequenceGrant
	{
		NStr::CStr m_Privilege;
		NStr::CStr m_GranteeSql; // Keep the grant option with the quoted role name or PUBLIC.
	};

	struct CPostgresKeptUniqueIndex
	{
		NStr::CStr m_Name;
		TCPostgresArray<NStr::CStr> m_Columns; // Include columns used only in expressions or the WHERE clause.
		bool m_bUsesWholeRow = false;          // A whole-row reference makes every column relevant to the index.
	};

	inline constexpr ch8 const *gc_pPostgresGranteeSql = "CASE WHEN Grant_.grantee = 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(Grant_.grantee)) END";
	inline constexpr ch8 const *gc_pPostgresGrantOptionSql = "CASE WHEN Grant_.is_grantable THEN ' WITH GRANT OPTION' ELSE '' END";

	struct CPostgresRebuildUntrackedObjects
	{
		NContainer::TCVector<CPostgresKeptUniqueIndex> m_KeptUniqueIndexes;
		NContainer::TCVector<NStr::CStr> m_Triggers;
		NContainer::TCVector<CPostgresChildForeignKey> m_ChildForeignKeys;
		NStorage::TCOptional<CPostgresQueryResult> m_LiveConstraints;
		NContainer::TCVector<NStr::CStr> m_DetachedForeignKeys;
	};

	NConcurrency::TCFuture<NContainer::TCVector<CPostgresAppliedSchemaVersion>> fg_PostgresReadAppliedSchemaVersions(NConcurrency::TCActor<CPostgresClientActor> _Client);
	auto fg_PostgresValidateAppliedSchemaVersions
		(
			NContainer::TCVector<CPostgresAppliedSchemaVersion> const &_AppliedVersions
			, NContainer::TCVector<CSqlSchemaVersionDescription> const &_ExpectedVersions
		)
		-> NException::CExceptionPointer
	;
	NConcurrency::TCFuture<bool> fg_PostgresHasRows(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _Sql, NContainer::TCVector<CPostgresValue> _Values);
	NConcurrency::TCFuture<bool> fg_PostgresHasTable(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _TableName);
	NConcurrency::TCFuture<bool> fg_PostgresHasColumn(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _TableName, NStr::CStr _ColumnName);
	NConcurrency::TCFuture<bool> fg_PostgresHasConstraint(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _TableName, NStr::CStr _ConstraintName);
	auto fg_PostgresLiveIndexOfDeclaration(NConcurrency::TCActor<CPostgresClientActor> _Client, CSqlTableDescription _Table, CSqlIndexDescription _Index)
		-> NConcurrency::TCFuture<EPostgresLiveIndex>
	;
	NException::CExceptionPointer fg_PostgresUntrackedUniqueIndexReplacedError(CSqlTableDescription const &_Table, CSqlIndexDescription const &_Index);
	NConcurrency::TCFuture<void> fg_PostgresEnsureIndex(NConcurrency::TCActor<CPostgresClientActor> _Client, CSqlTableDescription _Table, CSqlIndexDescription _Index, bool _bUntracked);
	NException::CExceptionPointer fg_PostgresValidateSchemaVersions(NContainer::TCVector<CSqlSchemaVersionDescription> const &_Versions);
	CSqlTableDescription const *fg_PostgresFindTable(CSqlSchemaVersionDescription const &_Schema, NStr::CStr const &_TableName);
	CSqlTableDescription *fg_PostgresFindTable(CSqlSchemaVersionDescription &_Schema, NStr::CStr const &_TableName);
	void fg_PostgresRenameColumnReference(NContainer::TCVector<NStr::CStr const *> &_Columns, NStr::CStr const *_pOldName, NStr::CStr const *_pNewName);
	NStr::CStr fg_PostgresDropConstraintIfExistsSql(CSqlTableDescription const &_Table, CSqlConstraintDescription const &_Constraint);
	NStr::CStr fg_PostgresRenameConstraintSql(CSqlTableDescription const &_Table, NStr::CStr const &_OldName, NStr::CStr const &_NewName);
	auto fg_PostgresRebuildTableKeepingLaterDrops
		(
			CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaMigrationOperationDescription const &_Operation
			, CSqlTableDescription const &_TargetTable
			, CSqlTableDescription const *_pPlannedTable
		)
		-> CSqlTableDescription
	;
	bool fg_PostgresSchemaDeclaresConstraint(CSqlSchemaVersionDescription const &_Schema, NStr::CStr const &_ChildTable, NStr::CStr const &_ConstraintName);
	auto fg_PostgresFindRebuildTarget
		(
			CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaMigrationOperationDescription const &_Operation
			, CSqlSchemaVersionDescription const &_TargetSchema
		)
		-> CSqlTableDescription const *
	;
	void fg_PostgresApplyMigrationOperationToPlannedSchema
		(
			CSqlSchemaVersionDescription &_Schema
			, CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaMigrationOperationDescription const &_Operation
			, CSqlSchemaVersionDescription const &_TargetSchema
			, NContainer::TCVector<NStr::CStr> const *_pLiveDroppedChecks
			, CPostgresPlannedSchemaStorage &o_Storage
		)
	;
	umint fg_PostgresFindMigration(NContainer::TCVector<CSqlSchemaMigrationDescription> const &_Migrations, NStr::CStr const &_FromVersionID, NStr::CStr const &_ToVersionID);
	bool fg_PostgresTableHasConstraint(CSqlTableDescription const *_pTable, NStr::CStr const &_ConstraintName);
	auto fg_PostgresRenamedConstraint(CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable, CSqlConstraintDescription const &_Constraint)
		-> CSqlConstraintDescription const *
	;
	NStr::CStr fg_PostgresScratchTableName(NStr::CStr const &_Prefix, NStr::CStr const &_TableName);
	NStr::CStr fg_PostgresRebuildScratchTableName(NStr::CStr const &_TableName);
	NStr::CStr fg_PostgresRenameRebuildConstraintsSql(NStr::CStr const &_OldTableName);
	NStr::CStr fg_PostgresRebuildCopyRowsSql(CSqlTableDescription const &_Table, NStr::CStr const &_OldTableName, NContainer::TCVector<NStr::CStr const *> const &_ExistingColumns);
	bool fg_PostgresRebuildColumnIsShared(NContainer::TCVector<NStr::CStr const *> const &_ExistingColumns, NStr::CStr const &_ColumnName);
	NContainer::TCVector<NStr::CStr> fg_PostgresRemovedIndexes(CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable);
	NContainer::TCVector<NStr::CStr> fg_PostgresAddedIndexes(CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable);
	NException::CExceptionPointer fg_PostgresCheckExistingDefinitionsUnchanged(CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable);
	NStr::CStr fg_PostgresResetSerialSequenceSql(NStr::CStr const &_TableName, NStr::CStr const &_ColumnName, NStr::CStr const *_pPreviousTableName = nullptr);
	NStr::CStr fg_PostgresForeignKeyBehaviorSql(NStr::CStr const &_Constraint);
	NStr::CStr fg_PostgresDeclaredForeignKeyBehavior(CSqlConstraintDescription const &_Constraint);
	NContainer::TCVector<NStr::CStr> fg_PostgresArrayValues(TCPostgresArray<NStr::CStr> const &_Array);
	auto fg_PostgresForeignKeyMatchesDeclaration(NConcurrency::TCActor<CPostgresClientActor> _Client, CSqlConstraintDescription _Declared, NStr::CStr _Definition)
		-> NConcurrency::TCFuture<bool>
	;
	auto fg_PostgresLiveForeignKey(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _TableName, CSqlConstraintDescription _Declared)
		-> NConcurrency::TCFuture<EPostgresLiveForeignKey>
	;
	auto fg_PostgresLiveKeyConstraintMatches(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _TableName, CSqlConstraintDescription _Declared) -> NConcurrency::TCFuture<bool>;
	CSqlConstraintDescription const *fg_PostgresFindConstraint(CSqlTableDescription const *_pTable, NStr::CStr const &_ConstraintName);
	NStr::CStr fg_PostgresReferencingForeignKeysSql(NStr::CStr const &_TableName);
	NConcurrency::TCFuture<void> fg_PostgresExecuteGeneratedStatements(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _Sql);
	NStr::CStr fg_PostgresTableReference(NStr::CStr const &_TableName);
	NStr::CStr fg_PostgresNotNullConstraintNamesSql(NStr::CStr const &_TableReference);
	NStr::CStr fg_PostgresLiveDefaultSql(NStr::CStr const &_TableReference);
	NStr::CStr fg_PostgresIndexDefinitionsSql(NStr::CStr const &_TableReference);
	NStr::CStr fg_PostgresTableNameAfterOperations(NContainer::TCVector<CSqlSchemaMigrationOperationDescription> const &_Operations, NStr::CStr const &_Name);
	NContainer::TCVector<NStr::CStr> fg_PostgresColumnsDroppedByOperations(NContainer::TCVector<CSqlSchemaMigrationOperationDescription> const &_Operations, NStr::CStr const &_Name);
	bool fg_PostgresOperationsRebuildTable(NContainer::TCVector<CSqlSchemaMigrationOperationDescription> const &_Operations, NStr::CStr const &_Name);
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
	;
	auto fg_PostgresCheckRebuildCatalogEntries(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _TableName) -> NConcurrency::TCFuture<void>;
	auto fg_PostgresRebuildTable
		(
			NConcurrency::TCActor<CPostgresClientActor> _Client
			, CSqlTableDescription _Table
			, NContainer::TCVector<NStr::CStr> _RemovedIndexes
			, NStorage::TCOptional<CSqlTableDescription> _PlannedTable
			, CSqlSchemaVersionDescription _PlannedSchema
			, CSqlSchemaVersionDescription _TargetSchema
			, NContainer::TCVector<NStr::CStr> _DetachedForeignKeys
			, NContainer::TCVector<CSqlSchemaMigrationOperationDescription> _LaterOperations
			, NContainer::TCVector<NStr::CStr> _KeptColumns
		)
		-> NConcurrency::TCFuture<NContainer::TCVector<CPostgresChildForeignKey>>
	;
	auto fg_PostgresRestoreChildForeignKeys
		(
			NConcurrency::TCActor<CPostgresClientActor> _Client
			, NContainer::TCVector<CPostgresChildForeignKey> _ChildForeignKeys
			, NStorage::TCOptional<CSqlSchemaVersionDescription> _TargetSchema
		)
		-> NConcurrency::TCFuture<void>
	;
	auto fg_PostgresUpdateDeferredForeignKeys
		(
			NConcurrency::TCActor<CPostgresClientActor> _Client
			, NStorage::TCSharedPointer<NContainer::TCVector<CPostgresChildForeignKey>> _pChildForeignKeys
			, NStr::CStr _TableName
			, NStr::CStr _OldName
			, NStr::CStr _NewName
		)
		-> NConcurrency::TCFuture<void>
	;
	auto fg_PostgresForgetDeferredForeignKeys
		(
			NConcurrency::TCActor<CPostgresClientActor> _Client
			, NStorage::TCSharedPointer<NContainer::TCVector<CPostgresChildForeignKey>> _pChildForeignKeys
			, NStr::CStr _ChildTable
		)
		-> NConcurrency::TCFuture<void>
	;
	NException::CExceptionPointer fg_PostgresValidateRenameAfterRebuild(CSqlSchemaMigrationDescription const &_Migration);
	auto fg_PostgresApplyMigrationOperations
		(
			NConcurrency::TCActor<CPostgresClientActor> _Client
			, CSqlSchemaMigrationDescription _Migration
			, CSqlSchemaVersionDescription _PreviousSchema
			, CSqlSchemaVersionDescription _TargetSchema
		)
		-> NConcurrency::TCFuture<NContainer::TCVector<NContainer::TCVector<NStr::CStr>>>
	;
	NConcurrency::TCFuture<void> fg_PostgresMarkSchemaVersionApplied(NConcurrency::TCActor<CPostgresClientActor> _Client, CSqlSchemaVersionDescription _SchemaVersion);
	NStr::CStr fg_PostgresNondeterministicCollationSql(ch8 const *_pCollationOid);
	NStr::CStr fg_PostgresConstraintsOfTableSql(NStr::CStr const &_TableReference);
	bool fg_PostgresTypeChangeKeepsValues(NStr::CStr const &_Live, NStr::CStr const &_Declared);
	NConcurrency::TCFuture<void> fg_PostgresCheckNoUndeclaredConstraints(NConcurrency::TCActor<CPostgresClientActor> _Client, CSqlTableDescription _Table);
	auto fg_PostgresSyncAdditiveSchema
		(
			NConcurrency::TCActor<CPostgresClientActor> _Client
			, CSqlSchemaVersionDescription _Schema
			, CSqlSchemaVersionDescription const *_pPreviousSchema = nullptr
			, NContainer::TCVector<CPostgresStoppedCheck> _StoppedChecks = {}
		)
		-> NConcurrency::TCFuture<void>
	;
}
