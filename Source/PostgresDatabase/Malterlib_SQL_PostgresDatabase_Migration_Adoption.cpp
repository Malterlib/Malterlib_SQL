// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresDatabase_Migration.h"

namespace NMib::NSQL::NPrivate
{
	// Distinguish a matching index from one that merely preserves uniqueness. A full unique index can cover a partial one even when the sort
	// order differs. INCLUDE columns do not participate in uniqueness.
	auto fg_PostgresLiveIndexOfDeclaration(NConcurrency::TCActor<CPostgresClientActor> _Client, CSqlTableDescription _Table, CSqlIndexDescription _Index)
		-> NConcurrency::TCFuture<EPostgresLiveIndex>
	{
		using namespace NStr;

		NContainer::TCVector<CPostgresValue> Values;
		Values.f_InsertLast(_Index.f_Name());
		// Read indnullsnotdistinct through to_jsonb for compatibility with PostgreSQL versions before 15.
		// Compare the stored schema name directly because a regnamespace cast parses it as an identifier and folds its case.
		auto Result = co_await _Client
			(
				&CPostgresClientActor::f_ExecuteWithParameters
				, NStr::CStr
				(
					"SELECT tbl.relname::text, idx.indisunique, EXISTS (SELECT 1 FROM pg_constraint con WHERE con.contype IN ('p', 'u', 'x') AND con.conindid = idx.indexrelid), "
					"array_to_string(ARRAY(SELECT octet_length(att.attname)::text || ':' || att.attname::text FROM unnest(idx.indkey::int2[]) WITH ORDINALITY AS key(attnum, ord) "
					"JOIN pg_attribute att ON att.attrelid = idx.indrelid AND att.attnum = key.attnum WHERE key.ord <= idx.indnkeyatts ORDER BY key.ord), ','), "
					"idx.indpred IS NULL, "
					"idx.indisvalid AND idx.indisready, "
					"ARRAY(SELECT unnest(idx.indcollation::oid[])) = ARRAY(SELECT att.attcollation FROM unnest(idx.indkey::int2[]) WITH ORDINALITY AS key(attnum, ord) "
					"JOIN pg_attribute att ON att.attrelid = idx.indrelid AND att.attnum = key.attnum WHERE key.ord <= idx.indnkeyatts ORDER BY key.ord), "
					"NOT COALESCE((to_jsonb(idx)->>'indnullsnotdistinct')::boolean, false), "
					"idx.indexprs IS NULL, "
					"NOT EXISTS (SELECT 1 FROM unnest(idx.indclass::oid[]) AS cls(oid) JOIN pg_opclass opc ON opc.oid = cls.oid WHERE NOT opc.opcdefault), "
					"idx.indnatts = idx.indnkeyatts, "
					"ic.relam = (SELECT am.oid FROM pg_am am WHERE am.amname = 'btree') "
					"AND NOT EXISTS (SELECT 1 FROM unnest(idx.indoption::int2[]) WITH ORDINALITY AS opt(flags, ord) WHERE opt.ord <= idx.indnkeyatts AND opt.flags <> 0) "
					"FROM pg_index idx JOIN pg_class ic ON ic.oid = idx.indexrelid JOIN pg_namespace ns ON ns.oid = ic.relnamespace JOIN pg_class tbl ON tbl.oid = idx.indrelid "
					"WHERE ic.relname = $1 AND ns.nspname = current_schema()"
				)
				, fg_Move(Values)
			)
		;

		NStr::CStr Columns;
		for (auto const *pColumn : _Index.m_Columns)
		{
			if (!Columns.f_IsEmpty())
				Columns += ",";
			Columns += "{}:{}"_f << pColumn->f_GetLen() << *pColumn;
		}

		if (Result.m_Rows.f_GetLen() != 1 || Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() != _Table.f_Name() || Result.m_Rows[0].m_Values[2].f_GetAsType<bool>())
			co_return EPostgresLiveIndex::mc_NotOwned;

		auto const &Live = Result.m_Rows[0].m_Values;
		bool bLiveUnique = Live[1].f_GetAsType<bool>();
		bool bSameKey
			= Live[3].f_GetAsType<NStr::CStr>() == Columns && Live[6].f_GetAsType<bool>() && Live[7].f_GetAsType<bool>() && Live[8].f_GetAsType<bool>() && Live[9].f_GetAsType<bool>()
		;

		if (bSameKey && bLiveUnique == _Index.f_IsUnique() && Live[4].f_GetAsType<bool>() && Live[5].f_GetAsType<bool>() && Live[10].f_GetAsType<bool>() && Live[11].f_GetAsType<bool>())
			co_return EPostgresLiveIndex::mc_Declared;

		if (bSameKey && bLiveUnique && _Index.f_IsUnique())
			co_return EPostgresLiveIndex::mc_UniqueKeyKept;

		co_return bLiveUnique ? EPostgresLiveIndex::mc_Unique : EPostgresLiveIndex::mc_Other;
	}

	// A matching name alone does not guarantee that the replacement enforces the same key.
	NException::CExceptionPointer fg_PostgresUntrackedUniqueIndexReplacedError(CSqlTableDescription const &_Table, CSqlIndexDescription const &_Index)
	{
		using namespace NStr;

		return DMibErrorDatabaseInstance
			(
				"PostgreSQL table '{}' has unique index '{}' outside the schema. Replacing it with the declared index could allow duplicate keys that the current index rejects"_f
				<< _Table.f_Name()
				<< _Index.f_Name()
			)
		;
	}

	// IF NOT EXISTS can silently skip an index when another relation has the name.
	NConcurrency::TCFuture<void> fg_PostgresEnsureIndex(NConcurrency::TCActor<CPostgresClientActor> _Client, CSqlTableDescription _Table, CSqlIndexDescription _Index, bool _bUntracked)
	{
		using namespace NStr;

		co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresCreateIndex(_Table, _Index, true));

		auto LiveIndex = co_await fg_PostgresLiveIndexOfDeclaration(_Client, _Table, _Index);
		if (LiveIndex == EPostgresLiveIndex::mc_NotOwned)
			co_return DMibErrorDatabaseInstance("PostgreSQL index name '{}' of table '{}' is already used by another index"_f << _Index.f_Name() << _Table.f_Name());

		if (LiveIndex == EPostgresLiveIndex::mc_Declared)
			co_return {};

		if (_bUntracked && LiveIndex == EPostgresLiveIndex::mc_Unique)
			co_return fg_PostgresUntrackedUniqueIndexReplacedError(_Table, _Index);

		NStr::CStr DropSql;
		{
			NStr::CStr::CAppender Appender(DropSql);
			Appender += "DROP INDEX ";
			fg_PostgresAppendQuotedIdentifier(Appender, _Index.f_Name());
		}
		co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(DropSql));
		co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresCreateIndex(_Table, _Index, false));

		co_return {};
	}

	bool fg_PostgresColumnListsEqual(NContainer::TCVector<NStr::CStr const *> const &_Declared, TCPostgresArray<NStr::CStr> const &_Live)
	{
		if (_Declared.f_GetLen() != _Live.m_Values.f_GetLen())
			return false;

		for (umint iColumn = 0; iColumn < _Declared.f_GetLen(); ++iColumn)
		{
			if (!_Live.m_Values[iColumn] || *_Declared[iColumn] != *_Live.m_Values[iColumn])
				return false;
		}

		return true;
	}

	bool fg_PostgresColumnListsEqual(TCPostgresArray<NStr::CStr> const &_Left, TCPostgresArray<NStr::CStr> const &_Right)
	{
		if (_Left.m_Values.f_GetLen() != _Right.m_Values.f_GetLen())
			return false;

		for (umint iColumn = 0; iColumn < _Left.m_Values.f_GetLen(); ++iColumn)
		{
			if (!_Left.m_Values[iColumn] || !_Right.m_Values[iColumn] || *_Left.m_Values[iColumn] != *_Right.m_Values[iColumn])
				return false;
		}

		return true;
	}

	// Compare live constraints with a temporary table created from the declaration. Check foreign keys separately because a temporary table
	// cannot reference a permanent one.
	NConcurrency::TCFuture<void> fg_PostgresCheckNoUndeclaredConstraints(NConcurrency::TCActor<CPostgresClientActor> _Client, CSqlTableDescription _Table)
	{
		using namespace NStr;

		NStr::CStr TableReference;
		{
			NStr::CStr::CAppender Appender(TableReference);
			Appender += "quote_ident(";
			fg_PostgresAppendStringLiteral(Appender, _Table.f_Name());
			Appender += ")";
		}

		// The rebuild computes a generated column instead of copying it, so it would replace the values of a column the live table stores.
		{
			NStr::CStr StoredColumnsSql;
			{
				NStr::CStr::CAppender Appender(StoredColumnsSql);
				Appender += "SELECT attname::text FROM pg_attribute WHERE attnum > 0 AND NOT attisdropped AND attgenerated = '' AND attrelid = ";
				Appender += TableReference;
				Appender += "::regclass";
			}

			auto StoredColumns = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(StoredColumnsSql));
			for (auto const &Row : StoredColumns.m_Rows)
			{
				NStr::CStr const &ColumnName = Row.m_Values[0].f_GetAsType<NStr::CStr>();
				for (auto const &Column : _Table.m_Columns)
				{
					if (fg_PostgresColumnIsGenerated(Column) && Column.f_Name() == ColumnName)
					{
						co_return DMibErrorDatabaseInstance
							(
								"PostgreSQL table '{}' stores column '{}' that the schema declares as generated. Adoption would overwrite its stored values"_f
								<< _Table.f_Name()
								<< ColumnName
							)
						;
					}
				}
			}
		}

		auto LiveConstraints = co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresConstraintsOfTableSql(TableReference));

		NStr::CStr ScratchName = fg_PostgresScratchTableName("__mib_adopt_check_", _Table.f_Name());
		CSqlTableDescription ScratchTable = _Table;
		ScratchTable.m_pName = &ScratchName;

		NStr::CStr CreateScratchSql = fg_PostgresCreateTable(ScratchTable, false, false);
		CreateScratchSql = "CREATE TEMPORARY TABLE " + CreateScratchSql.f_Extract(NStr::CStr("CREATE TABLE ").f_GetLen());
		co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(CreateScratchSql));

		NStr::CStr ScratchReference;
		{
			NStr::CStr::CAppender Appender(ScratchReference);
			Appender += "('pg_temp.' || quote_ident(";
			fg_PostgresAppendStringLiteral(Appender, ScratchName);
			Appender += "))";
		}

		auto ScratchConstraints = co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresConstraintsOfTableSql(ScratchReference));

		// Use the replacement's nullability and collation when checking which duplicates its keys would reject.
		NStr::CStr ScratchColumnsSql;
		{
			NStr::CStr::CAppender Appender(ScratchColumnsSql);
			Appender += "SELECT attname::text, attnotnull, ";
			Appender += fg_PostgresNondeterministicCollationSql("attcollation");
			Appender += ", format_type(atttypid, atttypmod)::text, attcollation::oid::text, COALESCE((SELECT collname::text FROM pg_collation WHERE oid = attcollation), '') "
				"FROM pg_attribute WHERE attnum > 0 AND NOT attisdropped AND attrelid = "
			;
			Appender += ScratchReference;
			Appender += "::regclass";
		}
		auto ScratchColumns = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(ScratchColumnsSql));

		auto fGeneratedExpressionsSql = [](NStr::CStr const &_Reference)
			{
				NStr::CStr Sql;
				{
					NStr::CStr::CAppender Appender(Sql);
					Appender += "SELECT Attribute_.attname::text, pg_get_expr(Default_.adbin, Default_.adrelid)::text, Attribute_.attgenerated::text FROM pg_attribute AS Attribute_ "
						"JOIN pg_attrdef AS Default_ ON Default_.adrelid = Attribute_.attrelid AND Default_.adnum = Attribute_.attnum "
						"WHERE Attribute_.attnum > 0 AND NOT Attribute_.attisdropped AND Attribute_.attgenerated <> '' AND Attribute_.attrelid = "
					;
					Appender += _Reference;
					Appender += "::regclass";
				}

				return Sql;
			}
		;
		auto ScratchGenerated = co_await _Client(&CPostgresClientActor::f_Execute, fGeneratedExpressionsSql(ScratchReference));

		auto fDefaultsSql = [](NStr::CStr const &_Reference)
			{
				NStr::CStr Sql;
				{
					NStr::CStr::CAppender Appender(Sql);
					Appender += "SELECT Column_.attname::text, (";
					Appender += fg_PostgresLiveDefaultSql(_Reference);
					Appender += ")::text FROM pg_attribute AS Column_ JOIN pg_attrdef AS Default_ ON Default_.adrelid = Column_.attrelid AND Default_.adnum = Column_.attnum "
						"WHERE Column_.attnum > 0 AND NOT Column_.attisdropped AND Column_.attgenerated = '' AND Column_.attrelid = "
					;
					Appender += _Reference;
					Appender += "::regclass";
				}

				return Sql;
			}
		;
		auto ScratchDefaults = co_await _Client(&CPostgresClientActor::f_Execute, fDefaultsSql(ScratchReference));

		{
			NStr::CStr DropScratchSql;
			{
				NStr::CStr::CAppender Appender(DropScratchSql);
				Appender += "DROP TABLE pg_temp.";
				fg_PostgresAppendQuotedIdentifier(Appender, ScratchName);
			}
			co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(DropScratchSql));
		}

		// Compare the generated expressions as PostgreSQL prints them. A different expression can replace stored values, and an ordinary column
		// would stop following changes to its inputs.
		{
			auto LiveGenerated = co_await _Client(&CPostgresClientActor::f_Execute, fGeneratedExpressionsSql(TableReference));
			for (auto const &Live : LiveGenerated.m_Rows)
			{
				NStr::CStr const &ColumnName = Live.m_Values[0].f_GetAsType<NStr::CStr>();
				bool bDeclaredGenerated = false;
				for (auto const &Scratch : ScratchGenerated.m_Rows)
				{
					NStr::CStr const &LiveExpression = Live.m_Values[1].f_GetAsType<NStr::CStr>();
					NStr::CStr const &DeclaredExpression = Scratch.m_Values[1].f_GetAsType<NStr::CStr>();
					if (Scratch.m_Values[0].f_GetAsType<NStr::CStr>() != ColumnName)
						continue;

					bDeclaredGenerated = true;

					// Declarations create STORED columns. Rebuilding a VIRTUAL column would store its value in every row.
					if (Live.m_Values[2].f_GetAsType<NStr::CStr>() != Scratch.m_Values[2].f_GetAsType<NStr::CStr>())
					{
						co_return DMibErrorDatabaseInstance
							(
								"PostgreSQL table '{}' computes generated column '{}' when "
								"it is read (VIRTUAL). The schema requires a STORED column"_f
								<< _Table.f_Name()
								<< ColumnName
							)
						;
					}

					if (DeclaredExpression == LiveExpression)
						continue;

					co_return DMibErrorDatabaseInstance
						(
							"PostgreSQL table '{}' generates column '{}' as ({}). The schema specifies a different expression ({})"_f
							<< _Table.f_Name()
							<< ColumnName
							<< LiveExpression
							<< DeclaredExpression
						)
					;
				}

				if (bDeclaredGenerated)
					continue;

				for (auto const &Column : _Table.m_Columns)
				{
					if (Column.f_Name() != ColumnName)
						continue;

					co_return DMibErrorDatabaseInstance
						(
							"PostgreSQL table '{}' generates column '{}' that the schema declares as ordinary. Adoption would stop evaluating the generation expression for that column"_f
							<< _Table.f_Name()
							<< ColumnName
						)
					;
				}
			}
		}

		// Check the declared type separately. The printed expression can omit the conversion to the column type.
		{
			NStr::CStr LiveTypesSql;
			{
				NStr::CStr::CAppender Appender(LiveTypesSql);
				Appender += "SELECT attname::text, format_type(atttypid, atttypmod)::text, pg_get_serial_sequence(";
				Appender += TableReference;
				Appender += ", attname::text) IS NOT NULL, attidentity::text FROM pg_attribute WHERE attnum > 0 AND NOT attisdropped AND attrelid = ";
				Appender += TableReference;
				Appender += "::regclass";
			}

			auto LiveTypes = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(LiveTypesSql));
			for (auto const &Live : LiveTypes.m_Rows)
			{
				NStr::CStr const &ColumnName = Live.m_Values[0].f_GetAsType<NStr::CStr>();
				NStr::CStr const &LiveType = Live.m_Values[1].f_GetAsType<NStr::CStr>();

				// Replacing an identity column with a serial column can change required privileges and whether explicit values are accepted.
				if (!Live.m_Values[3].f_GetAsType<NStr::CStr>().f_IsEmpty())
				{
					for (auto const &Column : _Table.m_Columns)
					{
						if (Column.f_Name() != ColumnName || !fg_IsSet(Column.m_Flags, ESqlColumnFlag::mc_AutoIncrement))
							continue;

						co_return DMibErrorDatabaseInstance
							(
								"PostgreSQL table '{}' has identity column '{}'. Replacing it with a serial "
								"column could change insert privileges or allow explicit values"_f
								<< _Table.f_Name()
								<< ColumnName
							)
						;
					}
				}

				// Dropping the old table also drops its owned sequences. Only mc_AutoIncrement gives the new column a sequence.
				if (Live.m_Values[2].f_GetAsType<bool>())
				{
					for (auto const &Column : _Table.m_Columns)
					{
						if (Column.f_Name() != ColumnName || fg_IsSet(Column.m_Flags, ESqlColumnFlag::mc_AutoIncrement))
							continue;

						co_return DMibErrorDatabaseInstance
							(
								"PostgreSQL table '{}' fills column '{}' from a sequence that the schema does not declare. Adoption would drop the sequence"_f
								<< _Table.f_Name()
								<< ColumnName
							)
						;
					}
				}

				for (auto const &Scratch : ScratchColumns.m_Rows)
				{
					if (Scratch.m_Values[0].f_GetAsType<NStr::CStr>() != ColumnName)
						continue;

					NStr::CStr const &DeclaredType = Scratch.m_Values[3].f_GetAsType<NStr::CStr>();
					if (fg_PostgresTypeChangeKeepsValues(LiveType, DeclaredType))
						continue;

					co_return DMibErrorDatabaseInstance
						(
							"PostgreSQL table '{}' has column '{}' of type '{}'. The schema declares {}. Adoption refuses this type change"_f
							<< _Table.f_Name()
							<< ColumnName
							<< LiveType
							<< DeclaredType
						)
					;
				}
			}
		}

		// Changing or removing a default affects future inserts that omit the column. Compare both defaults as PostgreSQL prints them.
		{
			auto LiveDefaults = co_await _Client(&CPostgresClientActor::f_Execute, fDefaultsSql(TableReference));
			for (auto const &Live : LiveDefaults.m_Rows)
			{
				NStr::CStr const &ColumnName = Live.m_Values[0].f_GetAsType<NStr::CStr>();
				NStr::CStr const &LiveDefault = Live.m_Values[1].f_GetAsType<NStr::CStr>();
				bool bDeclared = false;
				for (auto const &Column : _Table.m_Columns)
					bDeclared = bDeclared || Column.f_Name() == ColumnName;

				if (!bDeclared)
					continue;

				NStr::CStr DeclaredDefault;
				for (auto const &Scratch : ScratchDefaults.m_Rows)
				{
					if (Scratch.m_Values[0].f_GetAsType<NStr::CStr>() == ColumnName)
						DeclaredDefault = Scratch.m_Values[1].f_GetAsType<NStr::CStr>();
				}

				if (DeclaredDefault == LiveDefault)
					continue;

				co_return DMibErrorDatabaseInstance
					(
						"PostgreSQL table '{}' fills column '{}' with a default that the "
						"schema does not declare ({}). The declared default expression is [{}] (empty brackets mean no default)"_f
						<< _Table.f_Name()
						<< ColumnName
						<< LiveDefault
						<< DeclaredDefault
					)
				;
			}
		}

		// Even with the same expression text, changing a column type can select a different overload and changing a collation can alter comparisons.
		{
			NStr::CStr LiveCollationsSql;
			{
				NStr::CStr::CAppender Appender(LiveCollationsSql);
				Appender += "SELECT Column_.attname::text, Column_.attcollation::oid::text, "
					"EXISTS (SELECT 1 FROM pg_constraint AS Check_ WHERE Check_.contype = 'c' AND Check_.conrelid = Column_.attrelid AND Column_.attnum = ANY(Check_.conkey)) "
					"OR EXISTS (SELECT 1 FROM pg_attribute AS Generated_ "
					"JOIN pg_attrdef AS Default_ ON Default_.adrelid = Generated_.attrelid AND Default_.adnum = Generated_.attnum "
					"JOIN pg_depend AS Depend_ ON (Depend_.classid = 'pg_attrdef'::regclass AND Depend_.objid = Default_.oid) "
					"OR (Depend_.classid = 'pg_class'::regclass AND Depend_.objid = Generated_.attrelid AND Depend_.objsubid = Generated_.attnum) "
					"WHERE Generated_.attrelid = Column_.attrelid AND Generated_.attgenerated <> '' AND NOT Generated_.attisdropped "
					"AND Depend_.refclassid = 'pg_class'::regclass AND Depend_.refobjid = Column_.attrelid AND Depend_.refobjsubid = Column_.attnum), "
					"format_type(Column_.atttypid, Column_.atttypmod)::text "
					"FROM pg_attribute AS Column_ WHERE Column_.attnum > 0 AND NOT Column_.attisdropped AND Column_.attrelid = "
				;
				Appender += TableReference;
				Appender += "::regclass";
			}

			auto LiveCollations = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(LiveCollationsSql));
			for (auto const &Live : LiveCollations.m_Rows)
			{
				if (!Live.m_Values[2].f_GetAsType<bool>())
					continue;

				NStr::CStr const &ColumnName = Live.m_Values[0].f_GetAsType<NStr::CStr>();
				for (auto const &Scratch : ScratchColumns.m_Rows)
				{
					if
					(
						Scratch.m_Values[0].f_GetAsType<NStr::CStr>() != ColumnName
						||
						(
							Scratch.m_Values[4].f_GetAsType<NStr::CStr>() == Live.m_Values[1].f_GetAsType<NStr::CStr>()
							&& Scratch.m_Values[3].f_GetAsType<NStr::CStr>() == Live.m_Values[3].f_GetAsType<NStr::CStr>()
						)
					)
					{
						continue;
					}

					co_return DMibErrorDatabaseInstance
						(
							"Cannot adopt PostgreSQL table '{}'. Column '{}' has type {}. The schema declares type {} with collation '{}'. "
							"Adoption requires matching types and collations for generated columns and columns used in a generated expression or CHECK"_f
							<< _Table.f_Name()
							<< ColumnName
							<< Live.m_Values[3].f_GetAsType<NStr::CStr>()
							<< Scratch.m_Values[3].f_GetAsType<NStr::CStr>()
							<< Scratch.m_Values[5].f_GetAsType<NStr::CStr>()
						)
					;
				}
			}
		}

		auto fUndeclared = [&](NStr::CStr const &_Name, NStr::CStr const &_Definition) -> NException::CExceptionPointer
			{
				return DMibErrorDatabaseInstance
					(
						"Cannot adopt PostgreSQL table '{}'. The schema does not declare a compatible rule for '{}' ({})"_f << _Table.f_Name() << _Name << _Definition
					)
				;
			}
		;

		// A replacement key must cover the same columns and equate every value the live collations equate.
		// If the live key treats NULLs as equal, every declared key column must reject NULL.
		auto fDeclaredKeyEnforces = [&](TCPostgresArray<NStr::CStr> const &_LiveColumns, TCPostgresArray<NStr::CStr> const &_LiveCollations, bool _bLiveNullsNotDistinct)
			{
				for (umint iColumn = 0; iColumn < _LiveColumns.m_Values.f_GetLen(); ++iColumn)
				{
					if (!_LiveColumns.m_Values[iColumn])
						return false;

					NStr::CStr const *pLiveCollation = iColumn < _LiveCollations.m_Values.f_GetLen() && _LiveCollations.m_Values[iColumn] ? &*_LiveCollations.m_Values[iColumn] : nullptr;

					bool bFound = false;
					for (auto const &Column : ScratchColumns.m_Rows)
					{
						if (Column.m_Values[0].f_GetAsType<NStr::CStr>() != *_LiveColumns.m_Values[iColumn])
							continue;

						bFound = true;
						if (_bLiveNullsNotDistinct && !Column.m_Values[1].f_GetAsType<bool>())
							return false;

						if (pLiveCollation && !pLiveCollation->f_IsEmpty() && Column.m_Values[2].f_GetAsType<NStr::CStr>() != *pLiveCollation)
							return false;
					}

					if (!bFound)
						return false;
				}

				return true;
			}
		;

		{
			NStr::CStr LiveNotNullSql;
			{
				NStr::CStr::CAppender Appender(LiveNotNullSql);
				Appender += "SELECT attname::text FROM pg_attribute WHERE attnum > 0 AND NOT attisdropped AND attnotnull AND attrelid = ";
				Appender += TableReference;
				Appender += "::regclass";
			}

			auto LiveNotNullColumns = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(LiveNotNullSql));
			for (auto const &Live : LiveNotNullColumns.m_Rows)
			{
				NStr::CStr const &ColumnName = Live.m_Values[0].f_GetAsType<NStr::CStr>();
				bool bDeclared = false;
				for (auto const &Column : ScratchColumns.m_Rows)
					bDeclared = bDeclared || (Column.m_Values[0].f_GetAsType<NStr::CStr>() == ColumnName && Column.m_Values[1].f_GetAsType<bool>());

				if (!bDeclared)
				{
					co_return DMibErrorDatabaseInstance
						(
							"PostgreSQL table '{}' has NOT NULL on column '{}' that the schema does not declare. Adoption would remove the requirement"_f << _Table.f_Name() << ColumnName
						)
					;
				}
			}
		}

		NContainer::TCVector<bool> ScratchUsed;
		ScratchUsed.f_SetLen(ScratchConstraints.m_Rows.f_GetLen());
		for (auto &bUsed : ScratchUsed)
			bUsed = false;

		// Compare referenced relations because the same table name can resolve to different schemas.
		NContainer::TCVector<NStr::CStr> DeclaredReferencedOids;
		for (auto const &Constraint : _Table.m_Constraints)
		{
			NStr::CStr ReferencedOid;
			if (Constraint.m_Type == ESqlConstraintType::mc_ForeignKey)
			{
				NContainer::TCVector<CPostgresValue> Values;
				Values.f_InsertLast(Constraint.f_ReferencedTable());
				auto Result = co_await _Client(&CPostgresClientActor::f_ExecuteWithParameters, NStr::CStr("SELECT COALESCE(to_regclass(quote_ident($1))::oid::text, '')"), fg_Move(Values));
				if (Result.m_Rows.f_GetLen() == 1)
					ReferencedOid = Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>();
			}

			DeclaredReferencedOids.f_InsertLast(fg_Move(ReferencedOid));
		}

		for (auto const &Live : LiveConstraints.m_Rows)
		{
			NStr::CStr const &Name = Live.m_Values[0].f_GetAsType<NStr::CStr>();
			NStr::CStr const &Type = Live.m_Values[1].f_GetAsType<NStr::CStr>();
			NStr::CStr const &Definition = Live.m_Values[2].f_GetAsType<NStr::CStr>();
			auto const &Columns = Live.m_Values[3].f_GetAsType<TCPostgresArray<NStr::CStr>>();

			bool bDeclared = false;
			if (Type == "f")
			{
				NStr::CStr const &ReferencedOid = Live.m_Values[4].f_GetAsType<NStr::CStr>();
				auto const &ReferencedColumns = Live.m_Values[5].f_GetAsType<TCPostgresArray<NStr::CStr>>();
				NStr::CStr const &Behavior = Live.m_Values[8].f_GetAsType<NStr::CStr>();
				for (umint iConstraint = 0; iConstraint < _Table.m_Constraints.f_GetLen(); ++iConstraint)
				{
					auto const &Constraint = _Table.m_Constraints[iConstraint];
					// Different actions, deferral or validation can change what parent updates or deletes do and which rows or transactions the key accepts.
					if
					(
						Constraint.m_Type == ESqlConstraintType::mc_ForeignKey
						&& !DeclaredReferencedOids[iConstraint].f_IsEmpty()
						&& DeclaredReferencedOids[iConstraint] == ReferencedOid
						&& fg_PostgresColumnListsEqual(Constraint.m_Columns, Columns)
						&& fg_PostgresColumnListsEqual(Constraint.m_ReferencedColumns, ReferencedColumns)
						&& fg_PostgresDeclaredForeignKeyBehavior(Constraint) == Behavior
					)
					{
						bDeclared = true;
					}
				}
			}
			else
			{
				bool bLiveNullsNotDistinct = Live.m_Values[6].f_GetAsType<bool>();
				auto const &LiveCollations = Live.m_Values[7].f_GetAsType<TCPostgresArray<NStr::CStr>>();
				// An immediate replacement would reject a transaction that temporarily duplicates a value before resolving the conflict at commit.
				NStr::CStr const &Deferral = Live.m_Values[8].f_GetAsType<NStr::CStr>();
				for (umint iScratch = 0; iScratch < ScratchConstraints.m_Rows.f_GetLen() && !bDeclared; ++iScratch)
				{
					if (ScratchUsed[iScratch])
						continue;

					auto const &Scratch = ScratchConstraints.m_Rows[iScratch];
					NStr::CStr const &ScratchType = Scratch.m_Values[1].f_GetAsType<NStr::CStr>();
					bool bMatches = false;
					if (Type == "p" || Type == "u")
					{
						// A primary key also preserves uniqueness on the same columns.
						bMatches
							= (ScratchType == Type || (Type == "u" && ScratchType == "p"))
							&& fg_PostgresColumnListsEqual(Columns, Scratch.m_Values[3].f_GetAsType<TCPostgresArray<NStr::CStr>>())
							&& Scratch.m_Values[8].f_GetAsType<NStr::CStr>() == Deferral
							&& fDeclaredKeyEnforces(Columns, LiveCollations, bLiveNullsNotDistinct)
						;
					}
					else
						bMatches = ScratchType == Type && Scratch.m_Values[2].f_GetAsType<NStr::CStr>() == Definition;

					if (bMatches)
					{
						ScratchUsed[iScratch] = true;
						bDeclared = true;
					}
				}

				// A unique index can replace a nondeferrable unique constraint. A constraint with no deferral reports spaces in the deferral field.
				if (!bDeclared && Type == "u" && Deferral.f_Find("d") < 0 && Deferral.f_Find("D") < 0)
				{
					for (auto const &Index : _Table.m_Indexes)
					{
						if (Index.f_IsUnique() && fg_PostgresColumnListsEqual(Index.m_Columns, Columns) && fDeclaredKeyEnforces(Columns, LiveCollations, bLiveNullsNotDistinct))
							bDeclared = true;
					}
				}
			}

			if (!bDeclared)
				co_return fUndeclared(Name, Definition);
		}

		NStr::CStr IndexesSql;
		{
			NStr::CStr::CAppender Appender(IndexesSql);
			// INCLUDE columns do not participate in uniqueness.
			Appender += "SELECT IndexClass_.relname::text, Index_.indisunique::text, "
				"ARRAY(SELECT Attribute_.attname::text FROM unnest(Index_.indkey::int2[]) WITH ORDINALITY AS Key_(attnum, ord) "
				"JOIN pg_attribute AS Attribute_ ON Attribute_.attrelid = Index_.indrelid AND Attribute_.attnum = Key_.attnum WHERE Key_.ord <= Index_.indnkeyatts "
				"ORDER BY Key_.ord), "
				"pg_get_indexdef(Index_.indexrelid)::text, "
				"COALESCE((to_jsonb(Index_)->>'indnullsnotdistinct')::boolean, false), "
				"ARRAY(SELECT "
			;
			Appender += fg_PostgresNondeterministicCollationSql("Collation_.colloid");
			Appender += " FROM unnest(Index_.indkey::int2[]) WITH ORDINALITY AS Key_(attnum, ord) "
				"JOIN unnest(Index_.indcollation::oid[]) WITH ORDINALITY AS Collation_(colloid, ord) ON Collation_.ord = Key_.ord "
				"JOIN pg_attribute AS Attribute_ ON Attribute_.attrelid = Index_.indrelid AND Attribute_.attnum = Key_.attnum ORDER BY Key_.ord), "
				"NOT EXISTS (SELECT 1 FROM unnest(Index_.indclass::oid[]) AS Class_(oid) JOIN pg_opclass AS OpClass_ ON OpClass_.oid = Class_.oid WHERE NOT OpClass_.opcdefault) "
				"FROM pg_index AS Index_ JOIN pg_class AS IndexClass_ ON IndexClass_.oid = Index_.indexrelid "
				"WHERE NOT EXISTS (SELECT 1 FROM pg_constraint WHERE contype IN ('p', 'u', 'x') AND conindid = Index_.indexrelid) AND Index_.indrelid = "
			;
			Appender += TableReference;
			Appender += "::regclass";
		}

		auto LiveIndexes = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(IndexesSql));
		for (auto const &Live : LiveIndexes.m_Rows)
		{
			if (Live.m_Values[1].f_GetAsType<NStr::CStr>() != "true")
				continue;

			NStr::CStr const &Name = Live.m_Values[0].f_GetAsType<NStr::CStr>();
			for (auto const &Index : _Table.m_Indexes)
			{
				if (Index.f_Name() != Name)
					continue;

				// The replacement must enforce uniqueness for all values the live key considers equal under its collations, operator classes and NULL rules.
				// A full index can enforce the same key over the rows covered by a partial index.
				auto const &LiveColumns = Live.m_Values[2].f_GetAsType<TCPostgresArray<NStr::CStr>>();
				if
				(
					!Index.f_IsUnique()
					|| !Live.m_Values[6].f_GetAsType<bool>()
					|| !fg_PostgresColumnListsEqual(Index.m_Columns, LiveColumns)
					|| !fDeclaredKeyEnforces(LiveColumns, Live.m_Values[5].f_GetAsType<TCPostgresArray<NStr::CStr>>(), Live.m_Values[4].f_GetAsType<bool>())
				)
				{
					co_return fUndeclared(Name, Live.m_Values[3].f_GetAsType<NStr::CStr>());
				}
			}
		}

		// Refuse changes from a nondefault collation even when no CHECK or generated expression depends on the column.
		{
			NStr::CStr LiveCollationsSql;
			{
				NStr::CStr::CAppender Appender(LiveCollationsSql);
				Appender += "SELECT attname::text, attcollation::oid::text, COALESCE((SELECT collname::text FROM pg_collation WHERE oid = attcollation), '') "
					"FROM pg_attribute WHERE attnum > 0 AND NOT attisdropped AND attcollation <> 0 "
					"AND attcollation <> (SELECT oid FROM pg_collation WHERE collname = 'default' AND collnamespace = 'pg_catalog'::regnamespace) AND attrelid = "
				;
				Appender += TableReference;
				Appender += "::regclass";
			}

			auto LiveCollations = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(LiveCollationsSql));
			for (auto const &Live : LiveCollations.m_Rows)
			{
				NStr::CStr const &ColumnName = Live.m_Values[0].f_GetAsType<NStr::CStr>();
				for (auto const &Scratch : ScratchColumns.m_Rows)
				{
					if (Scratch.m_Values[0].f_GetAsType<NStr::CStr>() != ColumnName || Scratch.m_Values[4].f_GetAsType<NStr::CStr>() == Live.m_Values[1].f_GetAsType<NStr::CStr>())
						continue;

					co_return DMibErrorDatabaseInstance
						(
							"PostgreSQL table '{}' has column '{}' in collation '{}' that the schema does "
							"not declare. Adopting collation '{}' could change how its values compare"_f
							<< _Table.f_Name()
							<< ColumnName
							<< Live.m_Values[2].f_GetAsType<NStr::CStr>()
							<< Scratch.m_Values[5].f_GetAsType<NStr::CStr>()
						)
					;
				}
			}
		}

		co_return {};
	}
}
