// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_SQLiteDatabase_Migration.h"

namespace NMib::NSQL::NPrivate
{
	// _Columns uses a byte-length prefix for each comma-separated name, preserving names that contain commas. Returns false when _Columns is malformed.
	bool fg_SqliteDecodeColumnList(NStr::CStr const &_Columns, NContainer::TCVector<NStr::CStr> &o_Names)
	{
		ch8 const *pChar = _Columns.f_GetStr();
		while (*pChar)
		{
			umint Length = 0;
			while (*pChar >= '0' && *pChar <= '9')
				Length = Length * 10 + umint(*pChar++ - '0');
			if (*pChar != ':')
				return false;
			++pChar;

			o_Names.f_InsertLast(NStr::CStr(pChar, aint(Length)));
			pChar += Length;
			if (*pChar == ',')
				++pChar;
		}

		return true;
	}

	// Exclude _pDroppedColumn even if the target declares a new column under the same name.
	bool fg_SqliteTableHasAllColumns(CSqlTableDescription const &_Table, NStr::CStr const &_Columns, NStr::CStr const *_pDroppedColumn)
	{
		NContainer::TCVector<NStr::CStr> Names;
		if (!fg_SqliteDecodeColumnList(_Columns, Names))
			return false;

		for (auto const &Name : Names)
		{
			if (_pDroppedColumn && NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*_pDroppedColumn, Name))
				return false;

			bool bFound = false;
			for (auto const &Column : _Table.m_Columns)
			{
				if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Column.f_Name(), Name))
					bFound = true;
			}

			if (!bFound)
				return false;
		}

		return true;
	}

	// A view can depend on the table through other views. Include those indirect dependencies in o_DependencyNames.
	auto fg_SqliteViewsReadingTable(CSqlRawResult const &_Views, NStr::CStr const &_TableName, NContainer::TCVector<NStr::CStr> &o_DependencyNames) -> NContainer::TCVector<bool>
	{
		o_DependencyNames.f_InsertLast(_TableName);
		NContainer::TCVector<bool> ViewDepends;
		ViewDepends.f_SetLen(_Views.m_Rows.f_GetLen());
		for (auto &bDepends : ViewDepends)
			bDepends = false;

		for (bool bAdded = true; bAdded;)
		{
			bAdded = false;
			for (umint iView = 0; iView < _Views.m_Rows.f_GetLen(); ++iView)
			{
				if (ViewDepends[iView])
					continue;

				NStr::CStr const &ViewSql = _Views.m_Rows[iView].m_Values[1].f_GetAsType<NStr::CStr>();
				for (auto const &DependencyName : o_DependencyNames)
				{
					if (NPrivate::fg_SqlTextHasIdentifierToken(ViewSql, DependencyName))
					{
						ViewDepends[iView] = true;
						break;
					}
				}

				if (ViewDepends[iView])
				{
					o_DependencyNames.f_InsertLast(_Views.m_Rows[iView].m_Values[0].f_GetAsType<NStr::CStr>());
					bAdded = true;
				}
			}
		}

		return ViewDepends;
	}

	// A replacement table can satisfy foreign_key_check even if the child rows now match different parents. Require the target schema to declare the reference.
	auto fg_SqliteCheckForeignKeysToReplacedTable(CSQLiteDatabaseHandle &_Database, CSqliteDroppedTable const &_DroppedTable, CSqlSchemaVersionDescription const &_TargetSchema)
		-> NConcurrency::TCWrapped<NException::CExceptionPointer>
	{
		using namespace NStr;

		NStr::CStr const &TableName = _DroppedTable.m_ReferencedName;

		NContainer::TCVector<CSqlValue> Values;
		Values.f_InsertLast(TableName);
		auto ForeignKeys = co_await _Database.f_SelectRaw
			(
				NStr::CStr
				(
					"SELECT m.name, fk.id, fk.\"from\", COALESCE(fk.\"to\", '') FROM sqlite_master AS m JOIN pragma_foreign_key_list(m.name) AS fk "
					"WHERE m.type = 'table' AND fk.\"table\" = ? COLLATE NOCASE ORDER BY m.name, fk.id, fk.seq"
				)
				, Values
			)
		;

		umint iRow = 0;
		while (iRow < ForeignKeys.m_Rows.f_GetLen())
		{
			NStr::CStr const &ChildName = ForeignKeys.m_Rows[iRow].m_Values[0].f_GetAsType<NStr::CStr>();
			int64 ForeignKeyID = ForeignKeys.m_Rows[iRow].m_Values[1].f_GetAsType<int64>();

			NContainer::TCVector<NStr::CStr> Columns;
			NContainer::TCVector<NStr::CStr> ReferencedColumns;
			for (; iRow < ForeignKeys.m_Rows.f_GetLen(); ++iRow)
			{
				auto const &Row = ForeignKeys.m_Rows[iRow];
				if (Row.m_Values[0].f_GetAsType<NStr::CStr>() != ChildName || Row.m_Values[1].f_GetAsType<int64>() != ForeignKeyID)
					break;

				Columns.f_InsertLast(Row.m_Values[2].f_GetAsType<NStr::CStr>());
				ReferencedColumns.f_InsertLast(Row.m_Values[3].f_GetAsType<NStr::CStr>());
			}

			auto fColumnsEqual = [](NContainer::TCVector<NStr::CStr const *> const &_Declared, NContainer::TCVector<NStr::CStr> const &_Live)
				{
					if (_Declared.f_GetLen() != _Live.f_GetLen())
						return false;

					for (umint iColumn = 0; iColumn < _Live.f_GetLen(); ++iColumn)
					{
						if (!_Declared[iColumn] || !NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(*_Declared[iColumn], _Live[iColumn]))
							return false;
					}

					return true;
				}
			;

			bool bDeclared = false;
			for (auto const &Table : _TargetSchema.m_Database.m_Tables)
			{
				if (!NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Table.f_Name(), ChildName))
					continue;

				for (auto const &Constraint : Table.m_Constraints)
				{
					bDeclared
						= bDeclared
						||
						(
							Constraint.m_Type == ESqlConstraintType::mc_ForeignKey
							&& NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Constraint.f_ReferencedTable(), TableName)
							&& fColumnsEqual(Constraint.m_Columns, Columns)
							&& fColumnsEqual(Constraint.m_ReferencedColumns, ReferencedColumns)
						)
					;
				}
			}

			if (!bDeclared)
			{
				co_return DMibErrorDatabaseInstance
					(
						"SQLite table '{}' has a foreign key that references table '{}', which took the place of table '{}'. "
						"The schema does not declare this reference. Drop or change the key before applying the schema"_f
						<< ChildName
						<< TableName
						<< _DroppedTable.m_Name
					)
				;
			}
		}

		co_return {};
	}

	auto fg_SqliteCheckNoReferencesToDroppedTables
		(
			CSQLiteDatabaseHandle &_Database
			, NContainer::TCVector<CSqliteDroppedTable> const &_DroppedTables
			, CSqlSchemaVersionDescription const &_TargetSchema
		)
		-> NConcurrency::TCWrapped<void>
	{
		using namespace NStr;

		for (auto const &DroppedTable : _DroppedTables)
		{
			NStr::CStr const &TableName = DroppedTable.m_ReferencedName;

			// A table that a later version recreates can lack columns that a view reads, so views are prepared against the final schema either way.
			auto Views = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, sql FROM sqlite_master WHERE type = 'view' AND sql IS NOT NULL"), {});
			NContainer::TCVector<NStr::CStr> DependencyNames;
			NContainer::TCVector<bool> ViewDepends = fg_SqliteViewsReadingTable(Views, TableName, DependencyNames);
			for (umint iView = 0; iView < Views.m_Rows.f_GetLen(); ++iView)
			{
				if (!ViewDepends[iView])
					continue;

				NStr::CStr const &ViewName = Views.m_Rows[iView].m_Values[0].f_GetAsType<NStr::CStr>();

				NStr::CStr CheckSql;
				{
					NStr::CStr::CAppender Appender(CheckSql);
					Appender += "SELECT * FROM ";
					fg_SqliteAppendQuotedIdentifier(Appender, ViewName);
					Appender += " LIMIT 0";
				}

				auto CheckResult = _Database.f_SelectRaw(CheckSql, {});
				if (!CheckResult)
					co_return DMibErrorDatabaseInstance("SQLite view '{}' fails after the migration drops table '{}': {}"_f << ViewName << TableName << CheckResult.f_GetExceptionStr());
			}

			// Views and triggers can use columns by position, including through other views. Compare the replacement's columns even if the
			// table name still resolves.
			if (co_await _Database.f_HasTable(TableName))
			{
				// A foreign key that omits parent columns takes the replacement's primary key. Check that the target schema actually declares
				// the reference.
				if (auto pException = co_await fg_SqliteCheckForeignKeysToReplacedTable(_Database, DroppedTable, _TargetSchema))
					co_return fg_Move(pException);

				if (!DroppedTable.m_ColumnList || *DroppedTable.m_ColumnList == co_await fg_SqliteColumnList(_Database, TableName))
					continue;

				auto Views = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, sql FROM sqlite_master WHERE type = 'view' AND sql IS NOT NULL"), {});
				NContainer::TCVector<NStr::CStr> DependencyNames;
				fg_SqliteViewsReadingTable(Views, TableName, DependencyNames);

				auto Users = co_await _Database.f_SelectRaw
					(
						NStr::CStr("SELECT type, name, tbl_name, sql FROM sqlite_master WHERE type IN ('trigger', 'view') AND sql IS NOT NULL ORDER BY type, rowid")
						, {}
					)
				;
				for (auto const &User : Users.m_Rows)
				{
					if (NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(User.m_Values[2].f_GetAsType<NStr::CStr>(), TableName))
						continue;

					bool bUsesTable = false;
					for (auto const &DependencyName : DependencyNames)
						bUsesTable = bUsesTable || NPrivate::fg_SqlTextHasIdentifierToken(User.m_Values[3].f_GetAsType<NStr::CStr>(), DependencyName);

					if (!bUsesTable)
						continue;

					co_return DMibErrorDatabaseInstance
						(
							"SQLite {} '{}' may use table '{}', which replaced table '{}' with a different column list. "
							"Drop the dependent object before applying the schema and recreate it afterward"_f
							<< User.m_Values[0].f_GetAsType<NStr::CStr>()
							<< User.m_Values[1].f_GetAsType<NStr::CStr>()
							<< TableName
							<< DroppedTable.m_Name
						)
					;
				}

				continue;
			}

			auto Triggers = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND sql IS NOT NULL"), {});
			for (auto const &Trigger : Triggers.m_Rows)
			{
				if (NPrivate::fg_SqlTextHasIdentifierToken(Trigger.m_Values[1].f_GetAsType<NStr::CStr>(), TableName))
					co_return DMibErrorDatabaseInstance("SQLite trigger '{}' may use table '{}' that the migration drops"_f << Trigger.m_Values[0].f_GetAsType<NStr::CStr>() << TableName);
			}

			NContainer::TCVector<CSqlValue> Values;
			Values.f_InsertLast(TableName);
			auto Referencing = co_await _Database.f_SelectRaw
				(
					NStr::CStr
					(
						"SELECT m.name FROM sqlite_master AS m JOIN pragma_foreign_key_list(m.name) AS fk "
						"WHERE m.type = 'table' AND fk.\"table\" = ? COLLATE NOCASE LIMIT 1"
					)
					, Values
				)
			;
			if (!Referencing.m_Rows.f_IsEmpty())
			{
				co_return DMibErrorDatabaseInstance
					(
						"SQLite table '{}' references table '{}' that the migration drops"_f << Referencing.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() << TableName
					)
				;
			}
		}

		co_return {};
	}

	// Preserve the live column order because views and triggers can use columns by position.
	auto fg_SqliteColumnList(CSQLiteDatabaseHandle &_Database, NStr::CStr const &_TableName) -> NConcurrency::TCWrapped<NStr::CStr>
	{
		using namespace NStr;

		NContainer::TCVector<CSqlValue> TableValues;
		TableValues.f_InsertLast(_TableName);
		auto Columns = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, type, hidden FROM pragma_table_xinfo(?1, 'main')"), TableValues);
		auto Table = co_await _Database.f_SelectRaw(NStr::CStr("SELECT sql FROM main.sqlite_master WHERE type = 'table' AND name = ?1 COLLATE NOCASE"), TableValues);

		NStr::CStr CreateTableSql;
		if (Table.m_Rows.f_GetLen() == 1 && Table.m_Rows[0].m_Values[0].f_GetTypeID() == ESqlValueType::mc_Text)
			CreateTableSql = Table.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>();

		auto Collations = fg_SqliteColumnCollations(CreateTableSql);
		auto GeneratedExpressions = fg_SqliteGeneratedExpressions(CreateTableSql);

		NStr::CStr ColumnList;
		for (auto const &Column : Columns.m_Rows)
		{
			// Views name their result columns as the table spells them, so the list keeps the spelling and only the lookups fold case.
			NStr::CStr const &Name = Column.m_Values[0].f_GetAsType<NStr::CStr>();
			NStr::CStr FoldedName = fg_SqliteLowerAscii(Name);
			NStr::CStr GeneratedExpression;
			for (auto const &Generated : GeneratedExpressions)
			{
				if (Generated.m_Column == FoldedName)
					GeneratedExpression = Generated.m_Expression.m_Expression;
			}

			NStr::CStr Type = fg_SqliteLowerAscii(Column.m_Values[1].f_GetAsType<NStr::CStr>());
			NStr::CStr Collation = fg_SqliteColumnCollation(Collations, FoldedName);
			ColumnList
				+= "{}:{};{}:{};{};{}:{};{}:{}\n"_f
				<< Name.f_GetLen()
				<< Name
				<< Type.f_GetLen()
				<< Type
				<< Column.m_Values[2].f_GetAsType<int64>()
				<< Collation.f_GetLen()
				<< Collation
				<< GeneratedExpression.f_GetLen()
				<< GeneratedExpression
			;
		}

		co_return fg_Move(ColumnList);
	}

	// SQLite can defer checking INDEXED BY until a view runs or a trigger fires. Verify that the named index still belongs to the table,
	// accounting for aliases. Reject a hint if the scan cannot identify its table.
	// pragma_index_list includes the primary key index of a WITHOUT ROWID table even when sqlite_master omits it.
	auto fg_SqliteCheckIndexedByReferencesExist(CSQLiteDatabaseHandle &_Database) -> NConcurrency::TCWrapped<void>
	{
		using namespace NStr;

		auto Users = co_await _Database.f_SelectRaw
			(
				NStr::CStr("SELECT type, name, sql FROM main.sqlite_master WHERE type IN ('trigger', 'view') AND sql IS NOT NULL ORDER BY type, rowid")
				, {}
			)
		;
		for (auto const &User : Users.m_Rows)
		{
			auto Tokens = fg_SqliteNormalizedTokens(User.m_Values[2].f_GetAsType<NStr::CStr>());
			for (umint iToken = 0; iToken + 2 < Tokens.f_GetLen(); ++iToken)
			{
				if
				(
					Tokens[iToken].m_Kind != CSqliteSqlToken::EKind::mc_Word
					|| Tokens[iToken].m_Text != "indexed"
					|| Tokens[iToken + 1].m_Kind != CSqliteSqlToken::EKind::mc_Word
					|| Tokens[iToken + 1].m_Text != "by"
				)
				{
					continue;
				}

				auto fIsName = [&](aint _iName)
					{
						return _iName >= 0 && Tokens[umint(_iName)].m_Kind != CSqliteSqlToken::EKind::mc_Symbol;
					}
				;

				auto fIsWord = [&](aint _iName, ch8 const *_pWord)
					{
						return _iName >= 0 && Tokens[umint(_iName)].m_Kind == CSqliteSqlToken::EKind::mc_Word && Tokens[umint(_iName)].m_Text == _pWord;
					}
				;

				// An alias can separate the table name from INDEXED BY, with or without AS.
				aint iTable = aint(iToken) - 1;
				if (fIsWord(iTable - 1, "as"))
					iTable -= 2;
				else if (fIsName(iTable - 1) && !fIsWord(iTable - 1, "from") && !fIsWord(iTable - 1, "join"))
					iTable -= 1;

				NStr::CStr IndexName = fg_SqliteDefinitionName(Tokens[iToken + 2]);
				NStr::CStr TableName = fIsName(iTable) ? fg_SqliteDefinitionName(Tokens[umint(iTable)]) : NStr::CStr();

				bool bExists = false;
				if (!TableName.f_IsEmpty())
				{
					NContainer::TCVector<CSqlValue> Values;
					Values.f_InsertLast(TableName);
					Values.f_InsertLast(IndexName);
					bExists = co_await _Database.f_HasRows(NStr::CStr("SELECT 1 FROM pragma_index_list(?1, 'main') WHERE name = ?2 COLLATE NOCASE"), Values);
				}

				if (bExists)
					continue;

				co_return DMibErrorDatabaseInstance
					(
						"SQLite {} '{}' uses index '{}' with INDEXED BY on table '{}'. The schema check could not verify the index. "
						"Drop the {} before applying the schema and check its index reference before recreating it"_f
						<< User.m_Values[0].f_GetAsType<NStr::CStr>()
						<< User.m_Values[1].f_GetAsType<NStr::CStr>()
						<< IndexName
						<< TableName
						<< User.m_Values[0].f_GetAsType<NStr::CStr>()
					)
				;
			}
		}

		co_return {};
	}
}
