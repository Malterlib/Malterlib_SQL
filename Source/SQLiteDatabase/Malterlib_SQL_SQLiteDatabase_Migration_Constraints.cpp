// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_SQLiteDatabase_Migration.h"

namespace NMib::NSQL::NPrivate
{
	NStr::CStr fg_SqliteKeyDisplay(NContainer::TCVector<NStr::CStr> const &_Names, CSqliteKey const &_Key)
	{
		NStr::CStr Display;
		for (umint iColumn = 0; iColumn < _Key.f_GetLen(); ++iColumn)
		{
			if (!Display.f_IsEmpty())
				Display += ", ";
			Display += _Names[iColumn];
			if (_Key[iColumn].m_Collation != "BINARY")
			{
				Display += " COLLATE ";
				Display += _Key[iColumn].m_Collation;
			}
		}

		return Display;
	}

	// Returns the key columns and collations, retaining original spellings for diagnostics.
	auto fg_SqliteIndexKey(CSQLiteDatabaseHandle &_Database, NStr::CStr const &_IndexName, NStr::CStr const &_Schema, NContainer::TCVector<NStr::CStr> *o_pNames)
		-> NConcurrency::TCWrapped<CSqliteKey>
	{
		NContainer::TCVector<CSqlValue> Values;
		Values.f_InsertLast(_IndexName);
		Values.f_InsertLast(_Schema);

		auto Rows = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, upper(coll) FROM pragma_index_xinfo(?1, ?2) WHERE key ORDER BY seqno"), Values);

		CSqliteKey Key;
		for (auto const &Row : Rows.m_Rows)
		{
			NStr::CStr Name = Row.m_Values[0].f_GetTypeID() == ESqlValueType::mc_Text ? Row.m_Values[0].f_GetAsType<NStr::CStr>() : NStr::CStr();
			NStr::CStr Collation = Row.m_Values[1].f_GetTypeID() == ESqlValueType::mc_Text ? Row.m_Values[1].f_GetAsType<NStr::CStr>() : NStr::CStr("BINARY");
			Key.f_InsertLast(CSqliteKeyColumn{.m_Name = fg_SqliteLowerAscii(Name), .m_Collation = fg_Move(Collation)});
			if (o_pNames)
				o_pNames->f_InsertLast(fg_Move(Name));
		}

		co_return fg_Move(Key);
	}

	// A replacement key must reject every duplicate the existing key rejects. Any collation preserves equality under BINARY.
	bool fg_SqliteKeyEnforces(CSqliteKey const &_Declared, CSqliteKey const &_Live)
	{
		if (_Declared.f_GetLen() != _Live.f_GetLen())
			return false;

		for (umint iColumn = 0; iColumn < _Live.f_GetLen(); ++iColumn)
		{
			if (_Live[iColumn].m_Name.f_IsEmpty() || _Declared[iColumn].m_Name != _Live[iColumn].m_Name)
				return false;

			if (_Declared[iColumn].m_Collation != _Live[iColumn].m_Collation && _Live[iColumn].m_Collation != "BINARY")
				return false;
		}

		return true;
	}

	auto fg_SqliteConstraintShape(CSQLiteDatabaseHandle &_Database, NStr::CStr const &_TableName, NStr::CStr const &_Schema) -> NConcurrency::TCWrapped<CSqliteConstraintShape>
	{
		CSqliteConstraintShape Shape;
		NContainer::TCVector<CSqlValue> Values;
		Values.f_InsertLast(_TableName);
		Values.f_InsertLast(_Schema);

		auto fText = [](CSqlValue const &_Value)
			{
				return _Value.f_GetTypeID() == ESqlValueType::mc_Text ? _Value.f_GetAsType<NStr::CStr>() : NStr::CStr();
			}
		;

		auto Indexes = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name, origin FROM pragma_index_list(?1, ?2) WHERE origin IN ('pk', 'u') ORDER BY seq"), Values);

		// A rowid alias has no separate index and compares integers.
		bool bPrimaryKeyIndex = false;
		for (auto const &Row : Indexes.m_Rows)
		{
			NContainer::TCVector<NStr::CStr> Names;
			CSqliteKey Key = co_await fg_SqliteIndexKey(_Database, fText(Row.m_Values[0]), _Schema, &Names);
			NStr::CStr Display = fg_SqliteKeyDisplay(Names, Key);
			if (fText(Row.m_Values[1]) == "pk")
			{
				bPrimaryKeyIndex = true;
				Shape.m_PrimaryKey = fg_Move(Key);
				Shape.m_PrimaryKeyDisplay = fg_Move(Display);
			}
			else
			{
				Shape.m_UniqueKeys.f_InsertLast(fg_Move(Key));
				Shape.m_UniqueKeyDisplays.f_InsertLast(fg_Move(Display));
			}
		}

		if (!bPrimaryKeyIndex)
		{
			auto PrimaryKey = co_await _Database.f_SelectRaw(NStr::CStr("SELECT name FROM pragma_table_info(?1, ?2) WHERE pk > 0 ORDER BY pk"), Values);
			NContainer::TCVector<NStr::CStr> Names;
			for (auto const &Row : PrimaryKey.m_Rows)
			{
				NStr::CStr Name = fText(Row.m_Values[0]);
				Shape.m_PrimaryKey.f_InsertLast(CSqliteKeyColumn{.m_Name = fg_SqliteLowerAscii(Name), .m_Collation = NStr::CStr("BINARY")});
				Names.f_InsertLast(fg_Move(Name));
			}
			Shape.m_PrimaryKeyDisplay = fg_SqliteKeyDisplay(Names, Shape.m_PrimaryKey);
		}

		auto ForeignKeys = co_await _Database.f_SelectRaw
			(
				NStr::CStr
				(
					"SELECT lower(\"table\"), group_concat(From_, ','), group_concat(To_, ','), sum(\"to\" IS NULL), group_concat(\"from\", ', '), \"table\", "
					"max(on_update), max(on_delete) FROM "
					"(SELECT id, \"table\", \"from\", \"to\", on_update, on_delete, length(CAST(lower(\"from\") AS BLOB)) || ':' || lower(\"from\") AS From_, "
					"CASE WHEN \"to\" IS NULL THEN '' ELSE length(CAST(lower(\"to\") AS BLOB)) || ':' || lower(\"to\") END AS To_ "
					"FROM pragma_foreign_key_list(?1, ?2) ORDER BY id, seq) GROUP BY id"
				)
				, Values
			)
		;
		for (auto const &Row : ForeignKeys.m_Rows)
		{
			NStr::CStr OnUpdate = fText(Row.m_Values[6]);
			NStr::CStr OnDelete = fText(Row.m_Values[7]);

			NStr::CStr Display = "FOREIGN KEY (";
			Display += fText(Row.m_Values[4]);
			Display += ") REFERENCES ";
			Display += fText(Row.m_Values[5]);
			Display += " ON UPDATE ";
			Display += OnUpdate;
			Display += " ON DELETE ";
			Display += OnDelete;

			// If REFERENCES omits the parent columns, use the parent's primary key columns in key order.
			NStr::CStr To = fText(Row.m_Values[2]);
			if (Row.m_Values[3].f_GetTypeID() == ESqlValueType::mc_Integer64 && Row.m_Values[3].f_GetAsType<int64>() != 0)
			{
				NContainer::TCVector<CSqlValue> ParentValues;
				ParentValues.f_InsertLast(fText(Row.m_Values[5]));
				ParentValues.f_InsertLast(_Schema);
				auto ParentKey = co_await _Database.f_SelectRaw
					(
						NStr::CStr
						(
							"SELECT group_concat(Name_, ',') FROM (SELECT length(CAST(lower(name) AS BLOB)) || ':' || lower(name) AS Name_ "
							"FROM pragma_table_info(?1, ?2) WHERE pk > 0 ORDER BY pk)"
						)
						, ParentValues
					)
				;
				To = ParentKey.m_Rows.f_GetLen() == 1 ? fText(ParentKey.m_Rows[0].m_Values[0]) : NStr::CStr();
			}

			Shape.m_ForeignKeys.f_InsertLast
				(
					CSqliteForeignKeyShape
					{
						.m_Table = fText(Row.m_Values[0])
						, .m_From = fText(Row.m_Values[1])
						, .m_To = fg_Move(To)
						, .m_OnUpdate = fg_Move(OnUpdate)
						, .m_OnDelete = fg_Move(OnDelete)
						, .m_Display = fg_Move(Display)
					}
				)
			;
		}

		NContainer::TCVector<CSqlValue> TableValues;
		TableValues.f_InsertLast(_TableName);
		auto CreateSql = co_await _Database.f_SelectRaw
			(
				_Schema == "temp"
				? NStr::CStr("SELECT sql FROM temp.sqlite_master WHERE type = 'table' AND name = ? COLLATE NOCASE")
				: NStr::CStr("SELECT sql FROM main.sqlite_master WHERE type = 'table' AND name = ? COLLATE NOCASE")
				, TableValues
			)
		;
		if (CreateSql.m_Rows.f_GetLen() == 1)
		{
			Shape.m_Checks = fg_SqliteTableChecks(fText(CreateSql.m_Rows[0].m_Values[0]));
			Shape.m_GeneratedExpressions = fg_SqliteGeneratedExpressions(fText(CreateSql.m_Rows[0].m_Values[0]));
			Shape.m_DeferredForeignKeys = fg_SqliteDeferredForeignKeys(fText(CreateSql.m_Rows[0].m_Values[0]));
			Shape.m_bAutoIncrement = fg_SqliteHasAutoIncrement(fText(CreateSql.m_Rows[0].m_Values[0]));
			Shape.m_ConflictClauses = fg_SqliteConflictClauses(fText(CreateSql.m_Rows[0].m_Values[0]));
			Shape.m_ColumnCollations = fg_SqliteColumnCollations(fText(CreateSql.m_Rows[0].m_Values[0]));
		}

		co_return fg_Move(Shape);
	}

	// An index inherits its columns' collations. A COLLATE clause in custom SQL comes last and overrides an earlier column collation.
	CSqliteKey fg_SqliteDeclaredIndexKey(CSqlTableDescription const &_Table, NContainer::TCVector<NStr::CStr const *> const &_Columns)
	{
		CSqliteKey Key;
		for (auto const *pColumn : _Columns)
		{
			NStr::CStr Collation = "BINARY";
			for (auto const &Column : _Table.m_Columns)
			{
				if (Column.f_Name() != *pColumn)
					continue;

				CNonPortableColumnOptions const *pNonPortableOptions = Column.f_NonPortableOptions(NStr::gc_Str<"sqlite">.m_Str);
				if (pNonPortableOptions && !pNonPortableOptions->m_pCollationSql->f_IsEmpty())
					Collation = fg_SqliteCollationName(*pNonPortableOptions->m_pCollationSql);

				if (pNonPortableOptions && !pNonPortableOptions->m_pCustomSql->f_IsEmpty())
				{
					for (auto const &CustomCollation : fg_SqliteColumnCollations(NStr::CStr("CREATE TABLE t (c ") + *pNonPortableOptions->m_pCustomSql + ")"))
					{
						if (CustomCollation.m_Name == "c")
							Collation = CustomCollation.m_Collation;
					}
				}
			}

			Key.f_InsertLast(CSqliteKeyColumn{.m_Name = fg_SqliteLowerAscii(*pColumn), .m_Collation = fg_Move(Collation)});
		}

		return Key;
	}

	// IF NOT EXISTS can silently keep an index with the same ASCII-folded name even if it is on another table or has a different definition.
	NConcurrency::TCWrapped<void> fg_SqliteEnsureIndex(CSQLiteDatabaseHandle &_Database, CSqlTableDescription const &_Table, CSqlIndexDescription const &_Index)
	{
		using namespace NStr;

		co_await _Database.f_Execute(fg_SqliteCreateIndex(_Table, _Index, true));

		NContainer::TCVector<CSqlValue> Values;
		Values.f_InsertLast(_Index.f_Name());
		auto Existing = co_await _Database.f_SelectRaw
			(
				NStr::CStr
				(
					"SELECT m.name, m.tbl_name, il.\"unique\", il.origin, "
					"(SELECT group_concat(length(CAST(name AS BLOB)) || ':' || name || ':' || upper(coll) || ':' || \"desc\", ',') FROM "
					"(SELECT name, coll, \"desc\" FROM pragma_index_xinfo(m.name) WHERE key ORDER BY seqno)), "
					"il.partial = 0 AND NOT EXISTS (SELECT 1 FROM pragma_index_info(m.name) WHERE name IS NULL) "
					"FROM sqlite_master m JOIN pragma_index_list(m.tbl_name) il ON il.name = m.name "
					"WHERE m.type = 'index' AND m.name = ? COLLATE NOCASE"
				)
				, Values
			)
		;
		if (Existing.m_Rows.f_GetLen() != 1)
			co_return DMibErrorDatabaseInstance("SQLite index '{}' of table '{}' could not be found after creating it"_f << _Index.f_Name() << _Table.f_Name());

		// Length prefixes keep separators in column names unambiguous. Check inherited collations and sort order as well as names.
		auto DeclaredKey = fg_SqliteDeclaredIndexKey(_Table, _Index.m_Columns);
		NStr::CStr Columns;
		for (umint iColumn = 0; iColumn < _Index.m_Columns.f_GetLen(); ++iColumn)
		{
			NStr::CStr const &Column = *_Index.m_Columns[iColumn];
			if (!Columns.f_IsEmpty())
				Columns += ",";
			Columns += "{}:{}:{}:0"_f << Column.f_GetLen() << Column << DeclaredKey[iColumn].m_Collation;
		}

		auto const &Row = Existing.m_Rows[0].m_Values;
		bool bSameTable = NPrivate::fg_SqlIdentifiersEqualIgnoringAsciiCase(Row[1].f_GetAsType<NStr::CStr>(), _Table.f_Name());
		bool bStandalone = Row[3].f_GetAsType<NStr::CStr>() == "c";
		bool bMatches
			= (Row[2].f_GetAsType<int64>() != 0) == _Index.f_IsUnique()
			&& Row[4].f_GetTypeID() == ESqlValueType::mc_Text
			&& Row[4].f_GetAsType<NStr::CStr>() == Columns
			&& Row[5].f_GetAsType<int64>() != 0
		;

		if (bMatches && bSameTable && bStandalone)
			co_return {};

		if (!bSameTable || !bStandalone)
			co_return DMibErrorDatabaseInstance("SQLite index name '{}' of table '{}' is already used by another index"_f << _Index.f_Name() << _Table.f_Name());

		NStr::CStr DropSql;
		{
			NStr::CStr::CAppender Appender(DropSql);
			Appender += "DROP INDEX ";
			fg_SqliteAppendQuotedIdentifier(Appender, _Index.f_Name());
		}
		co_await _Database.f_Execute(DropSql);
		co_await _Database.f_Execute(fg_SqliteCreateIndex(_Table, _Index, false));

		co_return {};
	}
}
