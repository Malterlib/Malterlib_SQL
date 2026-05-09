// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_SQLiteDatabase_Migration.h"

namespace NMib::NSQL::NPrivate
{
	// Refuse a rebuild if an object depends on the table and the backend cannot preserve it. Check temporary objects too. The scan cannot
	// resolve names, so a possible reference can block a rebuild.
	auto fg_SqliteCheckRebuildSchemaEntries(CSQLiteDatabaseHandle &_Database, NStr::CStr const &_TableName) -> NConcurrency::TCWrapped<void>
	{
		using namespace NStr;

		auto fRefuse = [&](NStr::CStr const &_Schema, NStr::CStr const &_Type, NStr::CStr const &_Name) -> NException::CExceptionPointer
			{
				return DMibErrorDatabaseInstance
					(
						"Cannot rebuild SQLite table '{}' because the rebuild cannot preserve {} {} '{}'. Drop the dependent object first and recreate it afterward"_f
						<< _TableName
						<< _Schema
						<< _Type
						<< _Name
					)
				;
			}
		;

		auto fMentions = [&](NStr::CStr const &_Sql)
			{
				if (NPrivate::fg_SqlTextHasIdentifierToken(_Sql, _TableName))
					return true;

				for (auto const &Token : fg_SqliteNormalizedTokens(_Sql))
				{
					if
					(
						Token.m_Kind == CSqliteSqlToken::EKind::mc_String
						&& Token.m_Text.f_GetLen() >= 2
						&& NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Token.m_Text.f_Extract(1, Token.m_Text.f_GetLen() - 2).f_Replace("''", "'"), _TableName)
					)
					{
						return true;
					}
				}

				return false;
			}
		;

		auto Temporary = co_await _Database.f_SelectRaw(NStr::CStr("SELECT type, name, tbl_name, COALESCE(sql, '') FROM temp.sqlite_master"), {});
		for (auto const &Entry : Temporary.m_Rows)
		{
			if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Entry.m_Values[2].f_GetAsType<NStr::CStr>(), _TableName) || fMentions(Entry.m_Values[3].f_GetAsType<NStr::CStr>()))
				co_return fRefuse(NStr::CStr("temporary"), Entry.m_Values[0].f_GetAsType<NStr::CStr>(), Entry.m_Values[1].f_GetAsType<NStr::CStr>());
		}

		auto Main = co_await _Database.f_SelectRaw(NStr::CStr("SELECT type, name, tbl_name, COALESCE(sql, '') FROM main.sqlite_master"), {});
		for (auto const &Entry : Main.m_Rows)
		{
			NStr::CStr const &Type = Entry.m_Values[0].f_GetAsType<NStr::CStr>();
			NStr::CStr const &Sql = Entry.m_Values[3].f_GetAsType<NStr::CStr>();
			if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Entry.m_Values[2].f_GetAsType<NStr::CStr>(), _TableName))
			{
				if (Type == "table" || Type == "index" || Type == "trigger")
					continue;
			}
			else if (Type == "view" || Type == "trigger" || Type == "index")
			{
				// Check views and triggers separately for indirect dependencies through other views. An index on another table cannot read this
				// one.
				continue;
			}
			else if (Type == "table")
			{
				// A virtual table can name another table in its arguments. Ordinary tables refer to other tables through foreign keys.
				auto Tokens = fg_SqliteNormalizedTokens(Sql);
				bool bVirtual = Tokens.f_GetLen() >= 2 && Tokens[0].m_Text == "create" && Tokens[1].m_Text == "virtual";
				if (!bVirtual || !fMentions(Sql))
					continue;

				co_return fRefuse(NStr::CStr("virtual"), Type, Entry.m_Values[1].f_GetAsType<NStr::CStr>());
			}

			co_return fRefuse(NStr::CStr("the"), Type, Entry.m_Values[1].f_GetAsType<NStr::CStr>());
		}

		co_return {};
	}

	// Check dependencies before replacing the table. Reusing the same SQL can change what an index enforces, which parent a foreign key matches
	// or which values a view or trigger reads.
	// A null _pPreviousTable means the backend is adopting the live table.
	auto fg_SqliteCheckRebuildKeepsUntrackedObjects
		(
			CSQLiteDatabaseHandle &_Database
			, CSqlTableDescription const &_Table
			, CSqlTableDescription const *_pPreviousTable
			, NStr::CStr const *_pDroppedColumn
			, CSqlSchemaVersionDescription const &_TargetSchema
			, bool _bRowidsChange
		)
		-> NConcurrency::TCWrapped<CSqliteRebuildKeptObjects>
	{
		using namespace NStr;

		CSqliteRebuildKeptObjects KeptObjects;

		co_await fg_SqliteCheckRebuildSchemaEntries(_Database, _Table.f_Name());

		if (_pPreviousTable)
			co_await fg_SqliteCheckLiveTableMatchesDeclaration(_Database, _Table, *_pPreviousTable, _pDroppedColumn);

		// Replacing an undeclared unique index by name must preserve its uniqueness rule.
		co_await fg_SqliteCheckUntrackedUniqueIndexesKept(_Database, _Table, _pPreviousTable);

		NContainer::TCVector<CSqlValue> TableValues;
		TableValues.f_InsertLast(_Table.f_Name());

		auto LiveColumns = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, type, hidden FROM pragma_table_xinfo(?1, 'main')"), TableValues);
		NContainer::TCVector<NStr::CStr> DroppedColumns;
		for (auto const &LiveColumn : LiveColumns.m_Rows)
		{
			NStr::CStr const &LiveName = LiveColumn.m_Values[0].f_GetAsType<NStr::CStr>();
			bool bKept = false;
			for (auto const &Column : _Table.m_Columns)
				bKept = bKept || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), LiveName);

			if (!bKept)
				DroppedColumns.f_InsertLast(LiveName);
		}

		NContainer::TCVector<NStr::CStr const *> AddedColumns;
		for (auto const &Column : _Table.m_Columns)
		{
			bool bLive = false;
			for (auto const &LiveColumn : LiveColumns.m_Rows)
				bLive = bLive || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), LiveColumn.m_Values[0].f_GetAsType<NStr::CStr>());

			if (!bLive)
				AddedColumns.f_InsertLast(&Column.f_Name());
		}

		NContainer::TCVector<NStr::CStr> ChangedComparisonColumns;
		{
			auto LiveTable = co_await _Database.f_SelectRaw(NStr::CStr("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ? COLLATE NOCASE"), TableValues);
			if (LiveTable.m_Rows.f_GetLen() == 1 && LiveTable.m_Rows[0].m_Values[0].f_GetTypeID() == ESqlValueType::mc_Text)
				ChangedComparisonColumns = fg_SqliteColumnsChangingComparisons(LiveTable.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), LiveColumns, _Table, _pDroppedColumn);
		}

		// Views and triggers can depend on column positions, comparisons and rowids. A new column under a dropped name does not preserve the
		// old values.
		bool bColumnListChanged = _pDroppedColumn || !ChangedComparisonColumns.f_IsEmpty() || LiveColumns.m_Rows.f_GetLen() != _Table.m_Columns.f_GetLen();
		for (umint iColumn = 0; !bColumnListChanged && iColumn < _Table.m_Columns.f_GetLen(); ++iColumn)
		{
			auto const &Live = LiveColumns.m_Rows[iColumn].m_Values;
			auto const &Column = _Table.m_Columns[iColumn];
			NException::CExceptionPointer pTypeException;
			NStr::CStr DeclaredType = fg_SqliteColumnType(Column.m_Type, pTypeException);
			bColumnListChanged
				= Live[0].f_GetAsType<NStr::CStr>() != Column.f_Name()
				|| fg_SqliteLowerAscii(Live[1].f_GetAsType<NStr::CStr>()) != fg_SqliteLowerAscii(DeclaredType)
				|| (Live[2].f_GetAsType<int64>() != 0) != fg_SqliteColumnIsGenerated(Column)
			;
		}

		// Follow references through intermediate views. The scan can mistake an alias, column or common table expression for a table reference.
		if (bColumnListChanged || _bRowidsChange)
		{
			auto Views = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, sql FROM sqlite_master WHERE type = 'view' AND sql IS NOT NULL"), {});
			NContainer::TCVector<NStr::CStr> DependencyNames;
			fg_SqliteViewsReadingTable(Views, _Table.f_Name(), DependencyNames);

			auto Users = co_await _Database.f_SelectRaw
				(
					NStr::CStr("SELECT type, name, tbl_name, sql FROM sqlite_master WHERE type IN ('trigger', 'view') AND sql IS NOT NULL ORDER BY type, rowid")
					, {}
				)
			;

			NStr::CStr UserList;
			for (auto const &User : Users.m_Rows)
			{
				bool bUsesTable = NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(User.m_Values[2].f_GetAsType<NStr::CStr>(), _Table.f_Name());
				for (auto const &DependencyName : DependencyNames)
					bUsesTable = bUsesTable || NPrivate::fg_SqlTextHasIdentifierToken(User.m_Values[3].f_GetAsType<NStr::CStr>(), DependencyName);

				if (!bUsesTable)
					continue;

				if (!UserList.f_IsEmpty())
					UserList += ", ";

				UserList += "{} '{}'"_f << User.m_Values[0].f_GetAsType<NStr::CStr>() << User.m_Values[1].f_GetAsType<NStr::CStr>();
			}

			if (!UserList.f_IsEmpty())
			{
				co_return DMibErrorDatabaseInstance
					(
						"SQLite table '{}' may be used by {}. The rebuild could change {}. Drop those objects before applying the schema and recreate them afterward"_f
						<< _Table.f_Name()
						<< UserList
						<<
						(bColumnListChanged ? NStr::CStr("the names, order, types, collations or generated expressions of the table's columns") : NStr::CStr("the table's existing rowids"))
					)
				;
			}
		}

		// Indexes and triggers move with the renamed table and disappear when it is dropped, so the rebuild creates them again from their SQL.
		auto Dependents = co_await _Database.f_SelectRaw
			(
				NStr::CStr
				(
					"SELECT m.type, m.name, m.sql, "
					"(SELECT group_concat(length(CAST(i.name AS BLOB)) || ':' || i.name, ',') FROM pragma_index_info(m.name) AS i WHERE i.name IS NOT NULL), "
					"COALESCE((SELECT il.\"unique\" FROM pragma_index_list(m.tbl_name) AS il WHERE il.name = m.name), 0) "
					"FROM sqlite_master AS m WHERE m.type IN ('index', 'trigger') AND m.tbl_name = ? COLLATE NOCASE AND m.sql IS NOT NULL "
					"ORDER BY m.type = 'trigger', m.rowid"
				)
				, TableValues
			)
		;

		NContainer::TCVector<NStr::CStr> RemovedIndexes = fg_SqliteRemovedIndexes(_Table, _pPreviousTable);
		for (auto const &Dependent : Dependents.m_Rows)
		{
			NStr::CStr const &DependentName = Dependent.m_Values[1].f_GetAsType<NStr::CStr>();
			NStr::CStr const &DependentSql = Dependent.m_Values[2].f_GetAsType<NStr::CStr>();
			if (Dependent.m_Values[0].f_GetAsType<NStr::CStr>() == "trigger")
			{
				KeptObjects.m_DependentSql.f_InsertLast(DependentSql);
				continue;
			}

			// The caller recreates the target indexes. Indexes declared only in the previous version go with the old table.
			bool bTargetDeclares = false;
			for (auto const &Index : _Table.m_Indexes)
				bTargetDeclares = bTargetDeclares || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Index.f_Name(), DependentName);

			CSqlIndexDescription const *pPreviousIndex = nullptr;
			if (_pPreviousTable)
			{
				for (auto const &Index : _pPreviousTable->m_Indexes)
				{
					if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Index.f_Name(), DependentName))
						pPreviousIndex = &Index;
				}
			}
			bool bPreviouslyDeclared = pPreviousIndex != nullptr;

			// If the schema declares an index in both versions, verify the old definition before replacing it. An external change may have made
			// the index unique.
			if (bTargetDeclares && pPreviousIndex)
			{
				auto fEncode = [](NStr::CStr const &_Sql)
					{
						NStr::CStr Encoded;
						for (auto const &Token : fg_SqliteNormalizedTokens(_Sql))
							Encoded += fg_SqliteEncodeToken(Token);

						return Encoded;
					}
				;

				if (fEncode(DependentSql) != fEncode(fg_SqliteCreateIndex(*_pPreviousTable, *pPreviousIndex, false)))
				{
					co_return DMibErrorDatabaseInstance
						(
							"SQLite table '{}' has index '{}' ({}) with a different definition from "
							"the previous schema. Restore the previous definition before rebuilding"_f
							<< _Table.f_Name()
							<< DependentName
							<< DependentSql
						)
					;
				}
			}

			bool bOwned = bTargetDeclares;
			for (auto const &RemovedIndex : RemovedIndexes)
				bOwned = bOwned || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(RemovedIndex, DependentName);

			// An index on a dropped key column goes with the column. A new column of the same name must not inherit that index.
			bool bKeyColumnDropped
				= Dependent.m_Values[3].f_GetTypeID() == ESqlValueType::mc_Text && !fg_SqliteTableHasAllColumns(_Table, Dependent.m_Values[3].f_GetAsType<NStr::CStr>(), _pDroppedColumn)
			;

			// pragma_index_info lists key columns without reporting column references inside expressions or predicates. A keyword such as offset
			// can name a column there.
			NStr::CStr const *pMentionedDroppedColumn = nullptr;
			for (auto const &DroppedColumn : DroppedColumns)
			{
				if (!pMentionedDroppedColumn && NPrivate::fg_SqlTextMayMentionSqliteColumn(DependentSql, DroppedColumn, true))
					pMentionedDroppedColumn = &DroppedColumn;
			}

			if (!pMentionedDroppedColumn && _pDroppedColumn && NPrivate::fg_SqlTextMayMentionSqliteColumn(DependentSql, *_pDroppedColumn, true))
				pMentionedDroppedColumn = _pDroppedColumn;

			// A replacement for an undeclared unique index must still reject every duplicate the existing index rejects. Replaying its SQL after
			// a change in collation or affinity can weaken the rule even when the index text stays the same.
			if (!bPreviouslyDeclared && !bKeyColumnDropped && Dependent.m_Values[4].f_GetAsType<int64>() != 0)
			{
				if (pMentionedDroppedColumn && !bTargetDeclares)
				{
					co_return DMibErrorDatabaseInstance
						(
							"SQLite unique index '{}' may use column '{}.{}' scheduled for removal. Drop the index before applying the schema"_f
							<< DependentName
							<< _Table.f_Name()
							<< *pMentionedDroppedColumn
						)
					;
				}

				// A rebuild can change the rowid values that a partial index predicate reads. Only a column in the live table can hide the
				// alias in the existing index.
				if (_bRowidsChange && !bTargetDeclares)
				{
					for (ch8 const *pRowidName : {"rowid", "_rowid_", "oid"})
					{
						bool bShadowed = false;
						for (auto const &LiveColumn : LiveColumns.m_Rows)
							bShadowed = bShadowed || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(LiveColumn.m_Values[0].f_GetAsType<NStr::CStr>(), pRowidName);

						if (bShadowed || !NPrivate::fg_SqlTextMayMentionSqliteColumn(DependentSql, pRowidName, true))
							continue;

						co_return DMibErrorDatabaseInstance
							(
								"SQLite unique index '{}' may read the rowid of table '{}' as '{}'. The "
								"rebuild can change rowids. Drop the index before applying the schema"_f
								<< DependentName
								<< _Table.f_Name()
								<< pRowidName
							)
						;
					}
				}

				// Use the catalog for key columns because SQLite can accept a single-quoted name that the scan reads as a literal. Scan
				// expressions and predicates separately.
				NContainer::TCVector<NStr::CStr> KeyColumns;
				if (Dependent.m_Values[3].f_GetTypeID() == ESqlValueType::mc_Text)
					fg_SqliteDecodeColumnList(Dependent.m_Values[3].f_GetAsType<NStr::CStr>(), KeyColumns);

				for (auto const &ChangedColumn : ChangedComparisonColumns)
				{
					bool bKeyColumn = false;
					for (auto const &KeyColumn : KeyColumns)
						bKeyColumn = bKeyColumn || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(KeyColumn, ChangedColumn);

					if (bKeyColumn || NPrivate::fg_SqlTextMayMentionSqliteColumn(DependentSql, ChangedColumn, true))
					{
						co_return DMibErrorDatabaseInstance
							(
								"SQLite unique index '{}' may use column '{}.{}'. The rebuild could change which values count "
								"as duplicates by changing the column's affinity, collation or source of values"_f
								<< DependentName
								<< _Table.f_Name()
								<< ChangedColumn
							)
						;
					}
				}
			}

			if (bOwned || bKeyColumnDropped)
				continue;

			// A text match alone cannot justify dropping the index. Refuse the rebuild rather than risk losing an unrelated index.
			if (pMentionedDroppedColumn)
			{
				co_return DMibErrorDatabaseInstance
					(
						"SQLite index '{}' may use column '{}.{}' in an expression or WHERE clause. Drop the index before removing the column"_f
						<< DependentName
						<< _Table.f_Name()
						<< *pMentionedDroppedColumn
					)
				;
			}

			// An added column can turn TRUE or FALSE into a column reference without changing the index SQL.
			for (auto const *pAddedColumn : AddedColumns)
			{
				if (!NPrivate::fg_SqlTextMayMentionSqliteColumn(DependentSql, *pAddedColumn, true))
					continue;

				co_return DMibErrorDatabaseInstance
					(
						"SQLite index '{}' may interpret '{}' differently after the rebuild adds column '{}.{}'. Drop the index before applying the schema"_f
						<< DependentName
						<< *pAddedColumn
						<< _Table.f_Name()
						<< *pAddedColumn
					)
				;
			}

			KeptObjects.m_DependentSql.f_InsertLast(DependentSql);
		}

		NContainer::TCVector<NStr::CStr const *> DeclaredPrimaryKey;
		for (auto const &Column : _Table.m_Columns)
		{
			if (fg_IsSet(Column.m_Flags, ESqlColumnFlag::mc_PrimaryKey))
				DeclaredPrimaryKey.f_InsertLast(&Column.f_Name());
		}
		for (auto const &Constraint : _Table.m_Constraints)
		{
			if (Constraint.m_Type == ESqlConstraintType::mc_PrimaryKey)
				DeclaredPrimaryKey.f_Insert(Constraint.m_Columns);
		}

		// A foreign key without a parent column list follows the parent's primary key. Changing that key can redirect existing references.
		{
			auto LivePrimaryKey = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name FROM pragma_table_info(?1, 'main') WHERE pk > 0 ORDER BY pk"), TableValues);
			bool bSamePrimaryKey = DeclaredPrimaryKey.f_GetLen() == LivePrimaryKey.m_Rows.f_GetLen();
			for (umint iColumn = 0; bSamePrimaryKey && iColumn < DeclaredPrimaryKey.f_GetLen(); ++iColumn)
				bSamePrimaryKey = NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*DeclaredPrimaryKey[iColumn], LivePrimaryKey.m_Rows[iColumn].m_Values[0].f_GetAsType<NStr::CStr>());

			if (!bSamePrimaryKey)
			{
				auto ImplicitReferences = co_await _Database.f_SelectRaw
					(
						NStr::CStr
						(
							"SELECT m.name FROM sqlite_master AS m JOIN pragma_foreign_key_list(m.name) AS fk "
							"WHERE m.type = 'table' AND m.name <> ?1 COLLATE NOCASE AND fk.\"table\" = ?1 COLLATE NOCASE AND fk.\"to\" IS NULL LIMIT 1"
						)
						, TableValues
					)
				;
				if (!ImplicitReferences.m_Rows.f_IsEmpty())
				{
					co_return DMibErrorDatabaseInstance
						(
							"SQLite table '{}' references table '{}' without naming its columns. Changing "
							"the primary key could redirect the reference to a different row"_f
							<< ImplicitReferences.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>()
							<< _Table.f_Name()
						)
					;
				}
			}
		}

		// SQLite compares foreign keys using the parent column's collation and affinity. foreign_key_check can miss a reference that now
		// matches a different row.
		{
			auto References = co_await _Database.f_SelectRaw
				(
					NStr::CStr
					(
						"SELECT m.name, fk.\"to\" FROM sqlite_master AS m JOIN pragma_foreign_key_list(m.name) AS fk "
						"WHERE m.type = 'table' AND m.name <> ?1 COLLATE NOCASE AND fk.\"table\" = ?1 COLLATE NOCASE"
					)
					, TableValues
				)
			;
			for (auto const &Reference : References.m_Rows)
			{
				NStr::CStr const &ChildName = Reference.m_Values[0].f_GetAsType<NStr::CStr>();
				bool bDeclaredChild = false;
				for (auto const &Table : _TargetSchema.m_Database.m_Tables)
					bDeclaredChild = bDeclaredChild || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Table.f_Name(), ChildName);

				if (bDeclaredChild)
					continue;

				NContainer::TCVector<NStr::CStr> ReferencedColumns;
				if (Reference.m_Values[1].f_GetTypeID() == ESqlValueType::mc_Text)
					ReferencedColumns.f_InsertLast(Reference.m_Values[1].f_GetAsType<NStr::CStr>());
				else
				{
					for (auto const *pColumn : DeclaredPrimaryKey)
						ReferencedColumns.f_InsertLast(*pColumn);
				}

				for (auto const &ReferencedColumn : ReferencedColumns)
				{
					bool bKept = !_pDroppedColumn || !NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(ReferencedColumn, *_pDroppedColumn);
					bool bDeclared = false;
					for (auto const &Column : _Table.m_Columns)
						bDeclared = bDeclared || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), ReferencedColumn);

					bool bChanged = false;
					for (auto const &ChangedColumn : ChangedComparisonColumns)
						bChanged = bChanged || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(ChangedColumn, ReferencedColumn);

					if (bKept && bDeclared && !bChanged)
						continue;

					co_return DMibErrorDatabaseInstance
						(
							"SQLite table '{}', which the schema does not declare, references column '{}.{}'. The rebuild could "
							"remove or change the referenced key. Drop or change the foreign key before applying the schema"_f
							<< ChildName
							<< _Table.f_Name()
							<< ReferencedColumn
						)
					;
				}
			}
		}

		co_return fg_Move(KeptObjects);
	}

	// Find an undeclared unique index whose replacement cannot be shown to preserve its uniqueness rule.
	auto fg_SqliteUniqueIndexWeakenedByDeclaration(CSQLiteDatabaseHandle &_Database, CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable)
		-> NConcurrency::TCWrapped<NStr::CStr>
	{
		using namespace NStr;

		NContainer::TCVector<CSqlValue> TableValues;
		TableValues.f_InsertLast(_Table.f_Name());
		auto LiveIndexes = co_await _Database.f_SelectRaw
			(
				NStr::CStr
				(
					"SELECT m.name, il.\"unique\", m.sql "
					"FROM sqlite_master AS m JOIN pragma_index_list(m.tbl_name) AS il ON il.name = m.name "
					"WHERE m.type = 'index' AND m.tbl_name = ? COLLATE NOCASE AND m.sql IS NOT NULL"
				)
				, TableValues
			)
		;
		for (auto const &Row : LiveIndexes.m_Rows)
		{
			if (Row.m_Values[1].f_GetAsType<int64>() == 0)
				continue;

			NStr::CStr const &IndexName = Row.m_Values[0].f_GetAsType<NStr::CStr>();
			bool bPreviouslyDeclared = false;
			if (_pPreviousTable)
			{
				for (auto const &PreviousIndex : _pPreviousTable->m_Indexes)
					bPreviouslyDeclared = bPreviouslyDeclared || NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(PreviousIndex.f_Name(), IndexName);
			}

			if (bPreviouslyDeclared)
				continue;

			for (auto const &Index : _Table.m_Indexes)
			{
				if (!NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Index.f_Name(), IndexName))
					continue;

				// The replacement must enforce uniqueness for all values the live collations consider equal.
				// A full index can enforce the same key over the rows covered by a partial index.
				if (!Index.f_IsUnique() || !fg_SqliteKeyEnforces(fg_SqliteDeclaredIndexKey(_Table, Index.m_Columns), co_await fg_SqliteIndexKey(_Database, IndexName, NStr::CStr("main"))))
				{
					NStr::CStr Description = "'{}' ({})"_f << IndexName << Row.m_Values[2].f_GetAsType<NStr::CStr>();
					co_return fg_Move(Description);
				}
			}
		}

		co_return {};
	}

	auto fg_SqliteCheckUntrackedUniqueIndexesKept(CSQLiteDatabaseHandle &_Database, CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable)
		-> NConcurrency::TCWrapped<void>
	{
		using namespace NStr;

		NStr::CStr ReplacedUniqueIndex = co_await fg_SqliteUniqueIndexWeakenedByDeclaration(_Database, _Table, _pPreviousTable);
		if (!ReplacedUniqueIndex.f_IsEmpty())
		{
			co_return DMibErrorDatabaseInstance
				(
					"SQLite table '{}' has unique index {} outside the schema. Replacing it with the declared index could allow duplicate keys that the current index rejects"_f
					<< _Table.f_Name()
					<< ReplacedUniqueIndex
				)
			;
		}

		co_return {};
	}
}
