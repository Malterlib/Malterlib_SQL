// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

#include "Malterlib_SQL_SQLiteDatabase_Internal.h"

namespace NMib::NSQL::NPrivate
{
	struct CSqliteSqlToken
	{
		enum class EKind : uint8
		{
			mc_Word
			, mc_QuotedIdentifier
			, mc_String
			, mc_Symbol
		};

		NStr::CStr m_Text;
		aint m_iStart = 0;
		aint m_iEnd = 0;
		EKind m_Kind = EKind::mc_Symbol;
	};

	struct CSqliteEncodedExpression
	{
		NStr::CStr m_Expression; // Compare expressions by their encoded tokens.
		NStr::CStr m_Sql;        // Original SQL for column reference scans and diagnostics.
		umint m_iEnd = 0;        // Token index of the closing parenthesis, or the token count if it is missing.
	};

	struct CSqliteTableItem
	{
		NStr::CStr m_Encoded; // Stores encoded tokens for comparison.
		NStr::CStr m_Sql;     // Original SQL for diagnostics and for copying live column definitions into rebuilt tables.
		NStr::CStr m_Column;  // The case-folded name of a column definition, or empty for a table constraint.
	};

	struct CSqliteGeneratedExpression
	{
		NStr::CStr m_Column;
		CSqliteEncodedExpression m_Expression;
	};

	struct CSqliteForeignKeyShape
	{
		NStr::CStr m_Table;
		NStr::CStr m_From;
		NStr::CStr m_To;
		NStr::CStr m_OnUpdate;
		NStr::CStr m_OnDelete;
		NStr::CStr m_Display;
	};

	struct CSqliteKeyColumn
	{
		NStr::CStr m_Name;      // An empty name denotes an expression.
		NStr::CStr m_Collation; // Stores the collation name in uppercase for comparison.
	};

	using CSqliteKey = NContainer::TCVector<CSqliteKeyColumn>;

	struct CSqliteConstraintShape
	{
		CSqliteKey m_PrimaryKey;
		NStr::CStr m_PrimaryKeyDisplay;
		NContainer::TCVector<CSqliteKey> m_UniqueKeys;
		NContainer::TCVector<NStr::CStr> m_UniqueKeyDisplays;
		NContainer::TCVector<CSqliteForeignKeyShape> m_ForeignKeys;
		NContainer::TCVector<NStr::CStr> m_DeferredForeignKeys;
		NContainer::TCVector<CSqliteCheckConstraint> m_Checks;
		NContainer::TCVector<CSqliteGeneratedExpression> m_GeneratedExpressions;
		NContainer::TCVector<NStr::CStr> m_ConflictClauses;
		NContainer::TCVector<CSqliteKeyColumn> m_ColumnCollations;
		bool m_bAutoIncrement = false;
	};

	CSqlTableDescription const *fg_SqliteFindTable(CSqlSchemaVersionDescription const &_Schema, NStr::CStr const &_TableName);
	CSqlTableDescription *fg_SqliteFindTable(CSqlSchemaVersionDescription &_Schema, NStr::CStr const &_TableName);
	NException::CExceptionPointer fg_SqliteValidateRenameAfterRebuild(CSqlSchemaMigrationDescription const &_Migration);
	auto fg_SqliteFindRebuildTarget
		(
			CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaMigrationOperationDescription const &_Operation
			, CSqlSchemaVersionDescription const &_TargetSchema
		)
		-> CSqlTableDescription const *
	;
	auto fg_SqliteLaterDroppedColumns(CSqlSchemaMigrationDescription const &_Migration, CSqlSchemaMigrationOperationDescription const &_Operation)
		-> NContainer::TCVector<NStr::CStr const *>
	;
	auto fg_SqliteRebuildTableKeepingLaterDrops
		(
			CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaMigrationOperationDescription const &_Operation
			, CSqlTableDescription const &_TargetTable
			, CSqlTableDescription const *_pPlannedTable
		)
		-> CSqlTableDescription
	;
	bool fg_SqliteColumnIsGenerated(CSqlColumnDescription const &_Column);
	NStr::CStr const &fg_SqliteColumnDefaultSql(CSqlColumnDescription const &_Column);
	NConcurrency::TCWrapped<bool> fg_SqliteTableIsWithoutRowid(CSQLiteDatabaseHandle &_Database, NStr::CStr const &_TableName);
	auto fg_SqliteTableNeedsRebuild(CSqlTableDescription const &_Table, CSqlSchemaVersionDescription const *_pPreviousSchema, bool _bWithoutRowid) -> NConcurrency::TCWrapped<bool>;
	bool fg_SqliteColumnNeedsRebuildToAdd(CSqlColumnDescription const &_Column);
	auto fg_SqliteRebuildTableStatementsFromPrevious(CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable, NStr::CStr const *_pDroppedColumn)
		-> NConcurrency::TCWrapped<NContainer::TCVector<NStr::CStr>>
	;
	NContainer::TCVector<NStr::CStr> fg_SqliteRemovedIndexes(CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable);
	bool fg_SqliteDecodeColumnList(NStr::CStr const &_Columns, NContainer::TCVector<NStr::CStr> &o_Names);
	bool fg_SqliteTableHasAllColumns(CSqlTableDescription const &_Table, NStr::CStr const &_Columns, NStr::CStr const *_pDroppedColumn);
	auto fg_SqliteViewsReadingTable(CSqlRawResult const &_Views, NStr::CStr const &_TableName, NContainer::TCVector<NStr::CStr> &o_DependencyNames) -> NContainer::TCVector<bool>;
	auto fg_SqliteRebuildTable
		(
			CSQLiteDatabaseHandle &_Database
			, CSqlTableDescription const &_Table
			, CSqlTableDescription const *_pPreviousTable
			, NStr::CStr const *_pDroppedColumn
			, CSqlSchemaVersionDescription const &_TargetSchema
			, NContainer::TCVector<CSqliteKeptLiveColumn> const &_KeptColumns
		)
		-> NConcurrency::TCWrapped<void>
	;
	NContainer::TCVector<CSqliteSqlToken> fg_SqliteNormalizedTokens(NStr::CStr const &_Sql);
	NStr::CStr fg_SqliteLowerAscii(NStr::CStr const &_Name);
	NStr::CStr fg_SqliteDefinitionName(CSqliteSqlToken const &_Token);
	NStr::CStr fg_SqliteEncodeToken(CSqliteSqlToken const &_Token);
	CSqliteEncodedExpression fg_SqliteEncodeParenthesizedExpression(NStr::CStr const &_Sql, NContainer::TCVector<CSqliteSqlToken> const &_Tokens, umint _iOpen);
	NStr::CStr fg_SqliteEncodeDefault(NStr::CStr const &_Sql, NContainer::TCVector<CSqliteSqlToken> const &_Tokens, umint _iStart, umint _iEnd);
	NContainer::TCVector<CSqliteTableItem> fg_SqliteTableItems(NStr::CStr const &_Sql);
	NContainer::TCVector<CSqliteGeneratedExpression> fg_SqliteGeneratedExpressions(NStr::CStr const &_CreateTableSql);
	NContainer::TCVector<NStr::CStr> fg_SqliteDeferredForeignKeys(NStr::CStr const &_CreateTableSql);
	bool fg_SqliteHasAutoIncrement(NStr::CStr const &_CreateTableSql);
	NContainer::TCVector<NStr::CStr> fg_SqliteConflictClauses(NStr::CStr const &_CreateTableSql);
	NContainer::TCVector<CSqliteKeyColumn> fg_SqliteColumnCollations(NStr::CStr const &_CreateTableSql);
	NStr::CStr fg_SqliteColumnCollation(NContainer::TCVector<CSqliteKeyColumn> const &_Collations, NStr::CStr const &_Column);
	auto fg_SqliteIndexKey(CSQLiteDatabaseHandle &_Database, NStr::CStr const &_IndexName, NStr::CStr const &_Schema, NContainer::TCVector<NStr::CStr> *o_pNames = nullptr)
		-> NConcurrency::TCWrapped<CSqliteKey>
	;
	bool fg_SqliteKeyEnforces(CSqliteKey const &_Declared, CSqliteKey const &_Live);
	auto fg_SqliteConstraintShape(CSQLiteDatabaseHandle &_Database, NStr::CStr const &_TableName, NStr::CStr const &_Schema) -> NConcurrency::TCWrapped<CSqliteConstraintShape>;
	CSqliteKey fg_SqliteDeclaredIndexKey(CSqlTableDescription const &_Table, NContainer::TCVector<NStr::CStr const *> const &_Columns);
	NConcurrency::TCWrapped<void> fg_SqliteEnsureIndex(CSQLiteDatabaseHandle &_Database, CSqlTableDescription const &_Table, CSqlIndexDescription const &_Index);
	auto fg_SqliteCheckLiveTableMatchesDeclaration
		(
			CSQLiteDatabaseHandle &_Database
			, CSqlTableDescription const &_Table
			, CSqlTableDescription const &_PreviousTable
			, NStr::CStr const *_pDroppedColumn
		)
		-> NConcurrency::TCWrapped<void>
	;
	auto fg_SqliteUniqueIndexWeakenedByDeclaration(CSQLiteDatabaseHandle &_Database, CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable)
		-> NConcurrency::TCWrapped<NStr::CStr>
	;
}
