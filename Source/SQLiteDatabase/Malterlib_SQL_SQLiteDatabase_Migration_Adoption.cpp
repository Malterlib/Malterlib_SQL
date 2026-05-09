// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_SQLiteDatabase_Migration.h"

namespace NMib::NSQL::NPrivate
{
	enum class ESqliteAffinity : uint8
	{
		mc_Blob
		, mc_Text
		, mc_Numeric
		, mc_Integer
		, mc_Real
	};

	// Treat ANY as having no affinity, as in a STRICT table. This assumes an external table that declares ANY is STRICT. An ordinary table
	// gives ANY numeric affinity.
	ESqliteAffinity fg_SqliteTypeAffinity(NStr::CStr const &_Type)
	{
		NStr::CStr Type = fg_SqliteLowerAscii(_Type);
		if (Type.f_Find("int") >= 0)
			return ESqliteAffinity::mc_Integer;

		if (Type.f_Find("char") >= 0 || Type.f_Find("clob") >= 0 || Type.f_Find("text") >= 0)
			return ESqliteAffinity::mc_Text;

		if (Type.f_IsEmpty() || Type.f_Find("blob") >= 0 || Type == "any")
			return ESqliteAffinity::mc_Blob;

		if (Type.f_Find("real") >= 0 || Type.f_Find("floa") >= 0 || Type.f_Find("doub") >= 0)
			return ESqliteAffinity::mc_Real;

		return ESqliteAffinity::mc_Numeric;
	}

	// INTEGER and NUMERIC apply the same conversions on insert. A BLOB column can retain text that a bound blob with identical bytes will never
	// match.
	bool fg_SqliteAffinityKeepsValues(ESqliteAffinity _Live, ESqliteAffinity _Declared)
	{
		return _Declared == _Live || (_Live == ESqliteAffinity::mc_Numeric && _Declared == ESqliteAffinity::mc_Integer);
	}

	// Identify columns whose values or comparisons may change during the rebuild. Include generated columns that depend on them. Adding or
	// removing a name can also change how SQLite reads an unchanged expression, for example when a column is named TRUE.
	auto fg_SqliteColumnsChangingComparisons(NStr::CStr const &_LiveCreateTableSql, CSqlRawResult const &_LiveColumns, CSqlTableDescription const &_Table, NStr::CStr const *_pDroppedColumn)
		-> NContainer::TCVector<NStr::CStr>
	{
		auto LiveCollations = fg_SqliteColumnCollations(_LiveCreateTableSql);
		auto LiveGeneratedExpressions = fg_SqliteGeneratedExpressions(_LiveCreateTableSql);

		NContainer::TCVector<NStr::CStr> Columns;
		for (auto const &Column : _Table.m_Columns)
		{
			NContainer::TCVector<NStr::CStr const *> KeyColumns;
			KeyColumns.f_InsertLast(&Column.f_Name());
			bool bChanges = fg_SqliteDeclaredIndexKey(_Table, KeyColumns)[0].m_Collation != fg_SqliteColumnCollation(LiveCollations, fg_SqliteLowerAscii(Column.f_Name()));

			NException::CExceptionPointer pTypeException;
			NStr::CStr DeclaredType = fg_SqliteColumnType(Column.m_Type, pTypeException);
			bool bLive = false;
			for (auto const &LiveColumn : _LiveColumns.m_Rows)
			{
				if (!NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(LiveColumn.m_Values[0].f_GetAsType<NStr::CStr>(), Column.f_Name()))
					continue;

				bLive = true;
				if (!pTypeException)
					bChanges = bChanges || !fg_SqliteAffinityKeepsValues(fg_SqliteTypeAffinity(LiveColumn.m_Values[1].f_GetAsType<NStr::CStr>()), fg_SqliteTypeAffinity(DeclaredType));
			}

			// Once a column stops being generated, later writes can supply values the expression never produced.
			bool bLiveGenerated = false;
			for (auto const &LiveGenerated : LiveGeneratedExpressions)
				bLiveGenerated = bLiveGenerated || LiveGenerated.m_Column == fg_SqliteLowerAscii(Column.f_Name());

			if (bLive && fg_SqliteColumnIsGenerated(Column))
			{
				NStr::CStr DeclaredSql = "(" + *Column.f_NonPortableOptions(NStr::gc_Str<"sqlite">.m_Str)->m_pGeneratedSql + ")";
				NStr::CStr DeclaredExpression = fg_SqliteEncodeParenthesizedExpression(DeclaredSql, fg_SqliteNormalizedTokens(DeclaredSql), 0).m_Expression;
				bool bSameExpression = false;
				for (auto const &LiveGenerated : LiveGeneratedExpressions)
					bSameExpression = bSameExpression || (LiveGenerated.m_Column == fg_SqliteLowerAscii(Column.f_Name()) && LiveGenerated.m_Expression.m_Expression == DeclaredExpression);

				bChanges = bChanges || !bSameExpression;
			}
			else if (bLive && bLiveGenerated)
				bChanges = true;

			if (_pDroppedColumn && NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), *_pDroppedColumn))
				bChanges = true;

			if (bChanges)
				Columns.f_InsertLast(Column.f_Name());
		}

		// The text scan doesn't resolve names, so a generated column that mentions an added or removed column counts as changed.
		NContainer::TCVector<NStr::CStr> AddedOrRemovedColumns;
		for (auto const &Column : _Table.m_Columns)
		{
			bool bLive = false;
			for (auto const &LiveColumn : _LiveColumns.m_Rows)
				bLive = bLive || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(LiveColumn.m_Values[0].f_GetAsType<NStr::CStr>(), Column.f_Name());

			if (!bLive)
				AddedOrRemovedColumns.f_InsertLast(Column.f_Name());
		}
		for (auto const &LiveColumn : _LiveColumns.m_Rows)
		{
			NStr::CStr const &LiveName = LiveColumn.m_Values[0].f_GetAsType<NStr::CStr>();
			bool bDeclared = false;
			for (auto const &Column : _Table.m_Columns)
				bDeclared = bDeclared || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(LiveName, Column.f_Name());

			if (!bDeclared)
				AddedOrRemovedColumns.f_InsertLast(LiveName);
		}

		for (bool bAdded = true; bAdded;)
		{
			bAdded = false;
			for (auto const &Column : _Table.m_Columns)
			{
				if (!fg_SqliteColumnIsGenerated(Column))
					continue;

				NStr::CStr const &GeneratedSql = *Column.f_NonPortableOptions(NStr::gc_Str<"sqlite">.m_Str)->m_pGeneratedSql;
				bool bListed = false;
				bool bUsesChanged = false;
				for (auto const &ChangedColumn : Columns)
				{
					bListed = bListed || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(ChangedColumn, Column.f_Name());
					bUsesChanged = bUsesChanged || NPrivate::fg_SqlTextMayMentionSqliteColumn(GeneratedSql, ChangedColumn);
				}
				for (auto const &AddedOrRemovedColumn : AddedOrRemovedColumns)
					bUsesChanged = bUsesChanged || NPrivate::fg_SqlTextMayMentionSqliteColumn(GeneratedSql, AddedOrRemovedColumn);

				if (bListed || !bUsesChanged)
					continue;

				Columns.f_InsertLast(Column.f_Name());
				bAdded = true;
			}
		}

		return Columns;
	}

	// Rebuilding from declarations could erase external changes. Compare the live table with its previous declaration. For a live column
	// absent from that declaration, use the replacement's definition if it declares the column and this operation keeps it.
	auto fg_SqliteCheckLiveTableMatchesDeclaration
		(
			CSQLiteDatabaseHandle &_Database
			, CSqlTableDescription const &_Table
			, CSqlTableDescription const &_PreviousTable
			, NStr::CStr const *_pDroppedColumn
		)
		-> NConcurrency::TCWrapped<void>
	{
		using namespace NStr;

		NContainer::TCVector<CSqlValue> TableValues;
		TableValues.f_InsertLast(_Table.f_Name());
		auto LiveTable = co_await _Database.f_SelectRaw(NStr::CStr("SELECT sql FROM main.sqlite_master WHERE type = 'table' AND name = ? COLLATE NOCASE"), TableValues);
		if (LiveTable.m_Rows.f_GetLen() != 1 || LiveTable.m_Rows[0].m_Values[0].f_GetTypeID() != ESqlValueType::mc_Text)
			co_return DMibErrorDatabaseInstance("SQLite table '{}' has no CREATE TABLE statement to compare with its declaration"_f << _Table.f_Name());

		auto LiveItems = fg_SqliteTableItems(LiveTable.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>());
		auto ExpectedItems = fg_SqliteTableItems(co_await fg_SqliteCreateTable(_PreviousTable, false));

		auto fFindColumn = [](CSqlTableDescription const &_Declaration, NStr::CStr const &_FoldedName) -> CSqlColumnDescription const *
			{
				for (auto const &Column : _Declaration.m_Columns)
				{
					if (fg_SqliteLowerAscii(Column.f_Name()) == _FoldedName)
						return &Column;
				}

				return nullptr;
			}
		;

		for (umint iItem = LiveItems.f_GetLen(); iItem-- > 0;)
		{
			NStr::CStr const &Column = LiveItems[iItem].m_Column;
			if (Column.f_IsEmpty() || fFindColumn(_PreviousTable, Column))
				continue;

			CSqlColumnDescription const *pDeclared = fFindColumn(_Table, Column);
			if (!pDeclared || (_pDroppedColumn && fg_SqliteLowerAscii(*_pDroppedColumn) == Column))
			{
				LiveItems.f_Remove(iItem);
				continue;
			}

			ExpectedItems.f_Insert(fg_SqliteTableItems("(" + co_await fg_SqliteColumnDefinitionSql(*pDeclared) + ")"));
		}

		NContainer::TCVector<bool> ExpectedUsed;
		ExpectedUsed.f_SetLen(ExpectedItems.f_GetLen());
		for (auto &bUsed : ExpectedUsed)
			bUsed = false;

		for (auto const &LiveItem : LiveItems)
		{
			bool bExpected = false;
			for (umint iExpected = 0; iExpected < ExpectedItems.f_GetLen() && !bExpected; ++iExpected)
			{
				if (!ExpectedUsed[iExpected] && ExpectedItems[iExpected].m_Encoded == LiveItem.m_Encoded)
				{
					ExpectedUsed[iExpected] = true;
					bExpected = true;
				}
			}

			if (!bExpected)
			{
				co_return DMibErrorDatabaseInstance
					(
						"SQLite table '{}' has '{}' with no matching definition for this rebuild. "
						"Check the table against the schema declarations and migration operations"_f
						<< _Table.f_Name()
						<< LiveItem.m_Sql
					)
				;
			}
		}

		for (umint iExpected = 0; iExpected < ExpectedItems.f_GetLen(); ++iExpected)
		{
			if (ExpectedUsed[iExpected])
				continue;

			co_return DMibErrorDatabaseInstance
				(
					"SQLite table '{}' lacks '{}' required by the rebuild. "
					"Check the table against the schema declarations and migration operations"_f
					<< _Table.f_Name()
					<< ExpectedItems[iExpected].m_Sql
				)
			;
		}

		co_return {};
	}

	// Adoption rebuilds the live table. Compare its constraints with a temporary table created from the declaration so the copy cannot silently
	// remove a rule.
	auto fg_SqliteCheckNoUndeclaredConstraints(CSQLiteDatabaseHandle &_Database, CSqlTableDescription const &_Table) -> NConcurrency::TCWrapped<NException::CExceptionPointer>
	{
		using namespace NStr;

		NContainer::TCVector<NStr::CStr const *> AddedColumns;
		{
			NContainer::TCVector<CSqlValue> TableValues;
			TableValues.f_InsertLast(_Table.f_Name());
			auto LiveColumns = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, type, hidden FROM pragma_table_xinfo(?1, 'main') WHERE hidden <> 1"), TableValues);
			for (auto const &Column : _Table.m_Columns)
			{
				bool bLive = false;
				for (auto const &Row : LiveColumns.m_Rows)
					bLive = bLive || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), Row.m_Values[0].f_GetAsType<NStr::CStr>());

				if (!bLive)
					AddedColumns.f_InsertLast(&Column.f_Name());
			}

			for (auto const &Row : LiveColumns.m_Rows)
			{
				NStr::CStr const &ColumnName = Row.m_Values[0].f_GetAsType<NStr::CStr>();
				NStr::CStr const &LiveType = Row.m_Values[1].f_GetAsType<NStr::CStr>();
				bool bLiveStored = Row.m_Values[2].f_GetAsType<int64>() == 0;
				for (auto const &Column : _Table.m_Columns)
				{
					if (!NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), ColumnName))
						continue;

					// Turning an ordinary column into a generated one would replace stored values. The reverse change would stop evaluating the
					// generation expression.
					bool bGenerated = fg_SqliteColumnIsGenerated(Column);
					if (bGenerated && bLiveStored)
					{
						co_return DMibErrorDatabaseInstance
							(
								"SQLite table '{}' stores column '{}' that the schema declares as generated. Adoption would overwrite its stored values"_f << _Table.f_Name() << ColumnName
							)
						;
					}

					if (!bGenerated && !bLiveStored)
					{
						co_return DMibErrorDatabaseInstance
							(
								"SQLite table '{}' generates column '{}' that the schema declares as ordinary. Adoption would stop evaluating the generation expression for that column"_f
								<< _Table.f_Name()
								<< ColumnName
							)
						;
					}

					// table_xinfo reports a VIRTUAL column as hidden 2. A rebuild from the declaration would store its values.
					if (bGenerated && Row.m_Values[2].f_GetAsType<int64>() == 2)
					{
						co_return DMibErrorDatabaseInstance
							(
								"SQLite table '{}' computes generated column '{}' when it "
								"is read (VIRTUAL). The schema requires a STORED column"_f
								<< _Table.f_Name()
								<< ColumnName
							)
						;
					}

					NException::CExceptionPointer pTypeException;
					NStr::CStr DeclaredType = fg_SqliteColumnType(Column.m_Type, pTypeException);
					if (pTypeException)
						co_return fg_Move(pTypeException);

					// A different affinity can change a generated value even when its expression is unchanged. Require matching affinities here.
					ESqliteAffinity LiveAffinity = fg_SqliteTypeAffinity(LiveType);
					ESqliteAffinity DeclaredAffinity = fg_SqliteTypeAffinity(DeclaredType);
					if (bGenerated ? LiveAffinity != DeclaredAffinity : !fg_SqliteAffinityKeepsValues(LiveAffinity, DeclaredAffinity))
					{
						co_return DMibErrorDatabaseInstance
							(
								"SQLite table '{}' has column '{}' of type '{}'. The schema declares {}. Adoption refuses this type change"_f
								<< _Table.f_Name()
								<< ColumnName
								<< LiveType
								<< DeclaredType
							)
						;
					}
				}
			}
		}

		auto Live = co_await fg_SqliteConstraintShape(_Database, _Table.f_Name(), NStr::CStr("main"));

		// An added column can change how SQLite reads an unchanged CHECK or generated expression. A name such as TRUE can become a column
		// reference. The scan treats a possible column reference as a dependency.
		{
			auto fAddedColumnChangesExpression = [&](NStr::CStr const &_ExpressionSql) -> NException::CExceptionPointer
				{
					for (auto const *pAddedColumn : AddedColumns)
					{
						if (!NPrivate::fg_SqlTextMayMentionSqliteColumn(_ExpressionSql, *pAddedColumn))
							continue;

						return DMibErrorDatabaseInstance
							(
								"SQLite table '{}' may interpret '{}' in ({}) differently. "
								"Adoption adds a column with that name"_f
								<< _Table.f_Name()
								<< *pAddedColumn
								<< _ExpressionSql
							)
						;
					}

					return {};
				}
			;

			for (auto const &Generated : Live.m_GeneratedExpressions)
			{
				if (auto pException = fAddedColumnChangesExpression(Generated.m_Expression.m_Sql))
					co_return fg_Move(pException);
			}

			for (auto const &Check : Live.m_Checks)
			{
				if (auto pException = fAddedColumnChangesExpression(Check.m_Sql))
					co_return fg_Move(pException);
			}
		}

		// Use a distinct temporary name to avoid hiding the live table. Expressions in declarations must use unqualified column names so they
		// work on the temporary table too.
		NStr::CStr ScratchName = "__mib_adopt_check_" + _Table.f_Name();
		CSqlTableDescription ScratchTable = _Table;
		ScratchTable.m_pName = &ScratchName;
		NStr::CStr CreateScratchSql = co_await fg_SqliteCreateTable(ScratchTable, false);
		co_await _Database.f_Execute("CREATE TEMP TABLE " + CreateScratchSql.f_Extract(NStr::CStr("CREATE TABLE ").f_GetLen()));

		auto Declared = co_await fg_SqliteConstraintShape(_Database, ScratchName, NStr::CStr("temp"));

		NContainer::TCVector<NStr::CStr> DeclaredNotNullColumns;
		{
			NContainer::TCVector<CSqlValue> ScratchValues;
			ScratchValues.f_InsertLast(ScratchName);
			auto ScratchColumns = co_await _Database.f_SelectRaw
				(
					NStr::CStr
					(
						"SELECT name FROM pragma_table_xinfo(?1, 'temp') WHERE \"notnull\" OR (pk = 1 AND upper(type) = 'INTEGER' "
						"AND (SELECT count(*) FROM pragma_table_info(?1, 'temp') WHERE pk > 0) = 1)"
					)
					, ScratchValues
				)
			;
			for (auto const &Row : ScratchColumns.m_Rows)
				DeclaredNotNullColumns.f_InsertLast(Row.m_Values[0].f_GetAsType<NStr::CStr>());
		}

		CSqlRawResult DeclaredDefaults;
		{
			NContainer::TCVector<CSqlValue> ScratchValues;
			ScratchValues.f_InsertLast(ScratchName);
			DeclaredDefaults = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, dflt_value FROM pragma_table_xinfo(?1, 'temp') WHERE hidden = 0"), ScratchValues);
		}

		{
			NStr::CStr DropScratchSql;
			{
				NStr::CStr::CAppender Appender(DropScratchSql);
				Appender += "DROP TABLE temp.";
				fg_SqliteAppendQuotedIdentifier(Appender, ScratchName);
			}
			co_await _Database.f_Execute(DropScratchSql);
		}

		// Changing or removing a default affects future inserts that omit the column. Ignore parentheses around the entire expression when
		// comparing defaults.
		{
			auto fEncodeDefault = [](NStr::CStr const &_DefaultSql)
				{
					auto Tokens = fg_SqliteNormalizedTokens(_DefaultSql);
					return fg_SqliteEncodeDefault(_DefaultSql, Tokens, 0, Tokens.f_GetLen());
				}
			;

			NContainer::TCVector<CSqlValue> TableValues;
			TableValues.f_InsertLast(_Table.f_Name());
			auto LiveDefaults = co_await _Database.f_SelectRaw
				(
					NStr::CStr("SELECT name, dflt_value FROM pragma_table_xinfo(?1, 'main') WHERE hidden = 0 AND dflt_value IS NOT NULL")
					, TableValues
				)
			;
			for (auto const &LiveDefault : LiveDefaults.m_Rows)
			{
				NStr::CStr const &ColumnName = LiveDefault.m_Values[0].f_GetAsType<NStr::CStr>();
				NStr::CStr const &LiveDefaultSql = LiveDefault.m_Values[1].f_GetAsType<NStr::CStr>();
				NStr::CStr DeclaredDefaultSql;
				bool bDeclared = false;
				for (auto const &Declared : DeclaredDefaults.m_Rows)
				{
					if (!NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Declared.m_Values[0].f_GetAsType<NStr::CStr>(), ColumnName))
						continue;

					bDeclared = true;
					if (Declared.m_Values[1].f_GetTypeID() == ESqlValueType::mc_Text)
						DeclaredDefaultSql = Declared.m_Values[1].f_GetAsType<NStr::CStr>();
				}

				if (!bDeclared || (!DeclaredDefaultSql.f_IsEmpty() && fEncodeDefault(DeclaredDefaultSql) == fEncodeDefault(LiveDefaultSql)))
					continue;

				co_return DMibErrorDatabaseInstance
					(
						"SQLite table '{}' fills column '{}' with a default that the "
						"schema does not declare ({}). The declared default expression is [{}] (empty brackets mean no default)"_f
						<< _Table.f_Name()
						<< ColumnName
						<< LiveDefaultSql
						<< DeclaredDefaultSql
					)
				;
			}
		}

		for (auto const &LiveGenerated : Live.m_GeneratedExpressions)
		{
			for (auto const &DeclaredGenerated : Declared.m_GeneratedExpressions)
			{
				if (DeclaredGenerated.m_Column != LiveGenerated.m_Column || DeclaredGenerated.m_Expression.m_Expression == LiveGenerated.m_Expression.m_Expression)
					continue;

				co_return DMibErrorDatabaseInstance
					(
						"SQLite table '{}' generates column '{}' as ({}). The schema specifies a different expression ({})"_f
						<< _Table.f_Name()
						<< LiveGenerated.m_Column
						<< LiveGenerated.m_Expression.m_Sql
						<< DeclaredGenerated.m_Expression.m_Sql
					)
				;
			}
		}

		auto fUndeclared = [&](NStr::CStr const &_Constraint) -> NException::CExceptionPointer
			{
				return DMibErrorDatabaseInstance
					(
						"SQLite table '{}' has constraint {} that the schema does not declare. Adoption would drop the constraint"_f << _Table.f_Name() << _Constraint
					)
				;
			}
		;

		if (!Live.m_PrimaryKey.f_IsEmpty() && !fg_SqliteKeyEnforces(Declared.m_PrimaryKey, Live.m_PrimaryKey))
			co_return fUndeclared("PRIMARY KEY ({})"_f << Live.m_PrimaryKeyDisplay);

		// Without AUTOINCREMENT, the replacement loses the sequence and can reuse keys of deleted rows.
		if (Live.m_bAutoIncrement && !Declared.m_bAutoIncrement)
			co_return fUndeclared("PRIMARY KEY ({}) AUTOINCREMENT"_f << Live.m_PrimaryKeyDisplay);

		// The comparison assumes declared constraints use ABORT. Custom conflict clauses can change which statements fail.
		if (!Live.m_ConflictClauses.f_IsEmpty())
			co_return fUndeclared(Live.m_ConflictClauses[0]);

		NContainer::TCVector<CSqliteKey> DeclaredUniqueKeys = Declared.m_UniqueKeys;
		if (!Declared.m_PrimaryKey.f_IsEmpty())
			DeclaredUniqueKeys.f_InsertLast(Declared.m_PrimaryKey);

		for (auto const &Index : _Table.m_Indexes)
		{
			if (Index.f_IsUnique())
				DeclaredUniqueKeys.f_InsertLast(fg_SqliteDeclaredIndexKey(_Table, Index.m_Columns));
		}

		for (umint iUnique = 0; iUnique < Live.m_UniqueKeys.f_GetLen(); ++iUnique)
		{
			bool bDeclared = false;
			for (auto const &DeclaredKey : DeclaredUniqueKeys)
				bDeclared = bDeclared || fg_SqliteKeyEnforces(DeclaredKey, Live.m_UniqueKeys[iUnique]);

			if (!bDeclared)
				co_return fUndeclared("UNIQUE ({})"_f << Live.m_UniqueKeyDisplays[iUnique]);
		}

		// The comparison assumes immediate foreign keys. Replacing a deferred key can move the check from commit to each statement.
		if (!Live.m_DeferredForeignKeys.f_IsEmpty())
			co_return fUndeclared(Live.m_DeferredForeignKeys[0]);

		for (auto const &LiveForeignKey : Live.m_ForeignKeys)
		{
			bool bDeclared = false;
			for (auto const &DeclaredForeignKey : Declared.m_ForeignKeys)
			{
				if
				(
					DeclaredForeignKey.m_Table == LiveForeignKey.m_Table
					&& DeclaredForeignKey.m_From == LiveForeignKey.m_From
					&& DeclaredForeignKey.m_To == LiveForeignKey.m_To
					&& DeclaredForeignKey.m_OnUpdate == LiveForeignKey.m_OnUpdate
					&& DeclaredForeignKey.m_OnDelete == LiveForeignKey.m_OnDelete
				)
				{
					bDeclared = true;
				}
			}

			if (!bDeclared)
				co_return fUndeclared(LiveForeignKey.m_Display);
		}

		{
			NContainer::TCVector<CSqlValue> TableValues;
			TableValues.f_InsertLast(_Table.f_Name());
			auto LiveNotNullColumns = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name FROM pragma_table_xinfo(?1, 'main') WHERE \"notnull\""), TableValues);
			for (auto const &Row : LiveNotNullColumns.m_Rows)
			{
				NStr::CStr const &ColumnName = Row.m_Values[0].f_GetAsType<NStr::CStr>();
				bool bDeclared = false;
				for (auto const &DeclaredColumn : DeclaredNotNullColumns)
					bDeclared = bDeclared || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(DeclaredColumn, ColumnName);

				if (!bDeclared)
				{
					co_return DMibErrorDatabaseInstance
						(
							"SQLite table '{}' has NOT NULL on column '{}' that the schema does not declare. Adoption would remove the requirement"_f << _Table.f_Name() << ColumnName
						)
					;
				}
			}
		}

		// Even a change from BINARY can alter what a CHECK accepts or what a generated expression computes without changing its text.
		for (auto const &Column : _Table.m_Columns)
		{
			NStr::CStr ColumnName = fg_SqliteLowerAscii(Column.f_Name());
			NStr::CStr LiveCollation = fg_SqliteColumnCollation(Live.m_ColumnCollations, ColumnName);
			NStr::CStr DeclaredCollation = fg_SqliteColumnCollation(Declared.m_ColumnCollations, ColumnName);
			if (LiveCollation == DeclaredCollation)
				continue;

			if (LiveCollation != "BINARY")
				co_return fUndeclared("COLLATE {} on column '{}'"_f << LiveCollation << Column.f_Name());

			auto fCollationChangesExpression = [&](NStr::CStr const &_ExpressionSql) -> NException::CExceptionPointer
				{
					if (!NPrivate::fg_SqlTextMayMentionSqliteColumn(_ExpressionSql, Column.f_Name()))
						return {};

					return DMibErrorDatabaseInstance
						(
							"SQLite table '{}' uses column '{}' in ({}). Changing the collation to {} could change the expression's result"_f
							<< _Table.f_Name()
							<< Column.f_Name()
							<< _ExpressionSql
							<< DeclaredCollation
						)
					;
				}
			;

			for (auto const &Generated : Live.m_GeneratedExpressions)
			{
				if (auto pException = fCollationChangesExpression(Generated.m_Expression.m_Sql))
					co_return fg_Move(pException);
			}

			for (auto const &Check : Live.m_Checks)
			{
				if (auto pException = fCollationChangesExpression(Check.m_Sql))
					co_return fg_Move(pException);
			}
		}

		NContainer::TCVector<bool> DeclaredCheckUsed;
		DeclaredCheckUsed.f_SetLen(Declared.m_Checks.f_GetLen());
		for (auto &bUsed : DeclaredCheckUsed)
			bUsed = false;

		for (auto const &LiveCheck : Live.m_Checks)
		{
			bool bDeclared = false;
			for (umint iDeclared = 0; iDeclared < Declared.m_Checks.f_GetLen() && !bDeclared; ++iDeclared)
			{
				if (!DeclaredCheckUsed[iDeclared] && Declared.m_Checks[iDeclared].m_Expression == LiveCheck.m_Expression)
				{
					DeclaredCheckUsed[iDeclared] = true;
					bDeclared = true;
				}
			}

			if (!bDeclared)
			{
				if (LiveCheck.m_Name.f_IsEmpty())
					co_return fUndeclared("CHECK ({})"_f << LiveCheck.m_Sql);

				co_return fUndeclared("'{}' (CHECK ({}))"_f << LiveCheck.m_Name << LiveCheck.m_Sql);
			}
		}

		NStr::CStr ReplacedUniqueIndex = co_await fg_SqliteUniqueIndexWeakenedByDeclaration(_Database, _Table, nullptr);
		if (!ReplacedUniqueIndex.f_IsEmpty())
			co_return fUndeclared(ReplacedUniqueIndex);

		co_return {};
	}
}
