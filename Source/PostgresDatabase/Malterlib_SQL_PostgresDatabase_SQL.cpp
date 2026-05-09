// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresDatabase_Internal.h"

namespace NMib::NSQL::NPrivate
{
	void fg_PostgresAppendParameterIndex(NStr::CStr::CAppender &_Appender, umint _iParameter);

	// Make the server reject out-of-range integers and infinite times before commit. The failing cast raises the error only for invalid values.
	// Adding an interval preserves the timestamp type.
	void fg_PostgresAppendReturningColumn(NStr::CStr::CAppender &_Appender, NStr::CStr const &_ColumnName, ESqlValueType _ValueType)
	{
		enum class ECheck
		{
			mc_None
			, mc_Range
			, mc_Finite
			, mc_FiniteElements
		};

		ECheck Check = ECheck::mc_None;
		ch8 const *pRangeSql = nullptr;
		ch8 const *pTypeSql = nullptr;
		switch (_ValueType)
		{
		case ESqlValueType::mc_Integer8:
			Check = ECheck::mc_Range;
			pRangeSql = " BETWEEN -128 AND 127";
			pTypeSql = "smallint";
			break;
		case ESqlValueType::mc_UnsignedInteger8:
			Check = ECheck::mc_Range;
			pRangeSql = " BETWEEN 0 AND 255";
			pTypeSql = "smallint";
			break;
		case ESqlValueType::mc_UnsignedInteger16:
			Check = ECheck::mc_Range;
			pRangeSql = " BETWEEN 0 AND 65535";
			pTypeSql = "integer";
			break;
		case ESqlValueType::mc_UnsignedInteger32:
			Check = ECheck::mc_Range;
			pRangeSql = " BETWEEN 0 AND 4294967295";
			pTypeSql = "bigint";
			break;
		case ESqlValueType::mc_UnsignedInteger64:
			Check = ECheck::mc_Range;
			pRangeSql = " >= 0";
			pTypeSql = "bigint";
			break;
		case ESqlValueType::mc_Time: Check = ECheck::mc_Finite; break;
		case ESqlValueType::mc_Date:
			Check = ECheck::mc_Finite;
			pTypeSql = "date";
			break;
		case ESqlValueType::mc_Timestamp:
			Check = ECheck::mc_Finite;
			pTypeSql = "timestamp";
			break;
		case ESqlValueType::mc_TimestampTz:
			Check = ECheck::mc_Finite;
			pTypeSql = "timestamptz";
			break;
		case ESqlValueType::mc_Interval:
			Check = ECheck::mc_Finite;
			pTypeSql = "interval";
			break;
		case ESqlValueType::mc_Array_Date:
			Check = ECheck::mc_FiniteElements;
			pTypeSql = "date[]";
			break;
		case ESqlValueType::mc_Array_Timestamp:
			Check = ECheck::mc_FiniteElements;
			pTypeSql = "timestamp[]";
			break;
		case ESqlValueType::mc_Array_TimestampTz:
			Check = ECheck::mc_FiniteElements;
			pTypeSql = "timestamptz[]";
			break;
		case ESqlValueType::mc_Array_Interval:
			Check = ECheck::mc_FiniteElements;
			pTypeSql = "interval[]";
			break;
		default: break;
		}

		if (Check == ECheck::mc_None)
		{
			fg_PostgresAppendQuotedIdentifier(_Appender, _ColumnName);
			return;
		}

		_Appender += "CASE WHEN ";
		switch (Check)
		{
		case ECheck::mc_None: break;
		case ECheck::mc_Range:
			fg_PostgresAppendQuotedIdentifier(_Appender, _ColumnName);
			_Appender += pRangeSql;
			break;
		case ECheck::mc_Finite:
			_Appender += "isfinite(";
			fg_PostgresAppendQuotedIdentifier(_Appender, _ColumnName);
			_Appender += ")";
			break;
		case ECheck::mc_FiniteElements:
			_Appender += "(SELECT bool_and(isfinite(\"element\")) FROM unnest(";
			fg_PostgresAppendQuotedIdentifier(_Appender, _ColumnName);
			_Appender += ") AS \"element\") IS NOT FALSE";
			break;
		}
		_Appender += " THEN ";
		fg_PostgresAppendQuotedIdentifier(_Appender, _ColumnName);
		_Appender += " ELSE ";
		if (!pTypeSql)
		{
			fg_PostgresAppendQuotedIdentifier(_Appender, _ColumnName);
			_Appender += " + ";
		}
		_Appender += "(";
		fg_PostgresAppendStringLiteral(_Appender, NStr::CStr::CFormat("PostgreSQL column '{}' contains a value outside the range of its field: ") << _ColumnName);
		_Appender += " || ";
		fg_PostgresAppendQuotedIdentifier(_Appender, _ColumnName);
		_Appender += "::text)::";
		_Appender += pTypeSql ? pTypeSql : "interval";
		_Appender += " END";
	}

	NStr::CStr fg_PostgresInsertSql(CSqlInsertOperation const &_Operation)
	{
		CSqlPreparedInsertStatementDescription Description;
		NContainer::TCVector<NStr::CStr> const *pColumns = nullptr;
		NStr::CStr Sql;
		if (_Operation.m_pDescription)
		{
			Description = _Operation.m_pDescription->m_pStatement->f_Describe();
			pColumns = &Description.m_InsertColumns;
		}
		else
		{
			Description.m_TableName = _Operation.m_TableName;
			for (auto const &Value : _Operation.m_Values)
				Description.m_InsertColumns.f_InsertLast(Value.m_ColumnName);

			pColumns = &Description.m_InsertColumns;
		}

		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "INSERT INTO ";
			fg_PostgresAppendQuotedIdentifier(Appender, Description.m_TableName);

			if (pColumns->f_IsEmpty())
			{
				// An empty insert column list is invalid SQL. Use DEFAULT VALUES when every column is filled by the database, as with a lone autoincrement key.
				Appender += " DEFAULT VALUES";
			}
			else
			{
				Appender += " (";

				for (umint iColumn = 0; iColumn < pColumns->f_GetLen(); ++iColumn)
				{
					if (iColumn != 0)
						Appender += ", ";

					fg_PostgresAppendQuotedIdentifier(Appender, (*pColumns)[iColumn]);
				}

				Appender += ") VALUES (";

				for (umint iColumn = 0; iColumn < pColumns->f_GetLen(); ++iColumn)
				{
					if (iColumn != 0)
						Appender += ", ";

					fg_PostgresAppendParameterIndex(Appender, iColumn);
				}

				Appender += ")";
			}

			if (_Operation.m_bReturning)
			{
				Appender += " RETURNING ";
				fg_PostgresAppendReturningColumn(Appender, _Operation.m_ReturningColumnName, _Operation.m_ReturningValueType);
			}
		}

		return Sql;
	}

	NStr::CStr fg_PostgresUpsertSql(CSqlPreparedUpsertStatementDescription const &_Description);

	NStr::CStr fg_PostgresUpsertSql(CSqlUpsertOperation const &_Operation)
	{
		CSqlPreparedUpsertStatementDescription Description = _Operation.m_pDescription->m_pStatement->f_Describe();

		NStr::CStr Sql = fg_PostgresUpsertSql(Description);
		if (_Operation.m_bReturning)
		{
			Sql += " RETURNING ";
			NStr::CStr::CAppender Appender(Sql);
			fg_PostgresAppendReturningColumn(Appender, _Operation.m_ReturningColumnName, _Operation.m_ReturningValueType);
		}

		return Sql;
	}

	NStr::CStr fg_PostgresUpsertSql(CSqlPreparedUpsertStatementDescription const &_Description)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "INSERT INTO ";
			fg_PostgresAppendQuotedIdentifier(Appender, _Description.m_TableName);
			// Without an alias, a destination table named excluded would hide the incoming row.
			Appender += " AS \"__mib_upsert_target\" (";

			for (umint iInsertColumn = 0; iInsertColumn < _Description.m_InsertColumns.f_GetLen(); ++iInsertColumn)
			{
				if (iInsertColumn != 0)
					Appender += ", ";

				fg_PostgresAppendQuotedIdentifier(Appender, _Description.m_InsertColumns[iInsertColumn]);
			}

			Appender += ") VALUES (";

			for (umint iInsertColumn = 0; iInsertColumn < _Description.m_InsertColumns.f_GetLen(); ++iInsertColumn)
			{
				if (iInsertColumn != 0)
					Appender += ", ";

				fg_PostgresAppendParameterIndex(Appender, iInsertColumn);
			}

			Appender += ") ON CONFLICT (";

			for (umint iConflictColumn = 0; iConflictColumn < _Description.m_ConflictColumns.f_GetLen(); ++iConflictColumn)
			{
				if (iConflictColumn != 0)
					Appender += ", ";

				fg_PostgresAppendQuotedIdentifier(Appender, _Description.m_ConflictColumns[iConflictColumn]);
			}

			Appender += ") DO UPDATE SET ";

			for (umint iUpdateColumn = 0; iUpdateColumn < _Description.m_UpdateColumns.f_GetLen(); ++iUpdateColumn)
			{
				if (iUpdateColumn != 0)
					Appender += ", ";

				fg_PostgresAppendQuotedIdentifier(Appender, _Description.m_UpdateColumns[iUpdateColumn]);
				Appender += " = excluded.";
				fg_PostgresAppendQuotedIdentifier(Appender, _Description.m_UpdateColumns[iUpdateColumn]);
			}
		}

		return Sql;
	}

	void fg_PostgresAppendParameterIndex(NStr::CStr::CAppender &_Appender, umint _iParameter)
	{
		using namespace NStr;

		_Appender += "$";
		{
			auto Committed = _Appender.f_Commit();
			Committed.m_String += "{}"_f << (_iParameter + 1);
		}
	}

	void fg_PostgresAppendPredicateSql(NStr::CStr::CAppender &_Appender, CSqlPredicateDescription const &_Predicate, umint _iParameterOffset = 0);

	// Use a scalar subquery so the server rejects multiple matches before the mutation commits. A client-side check would be too late.
	NStr::CStr fg_PostgresSingleRowReturningSql(NStr::CStr const &_MutationSql)
	{
		NStr::CStr Sql = "WITH \"__mib_returning\" AS (";
		Sql += _MutationSql;
		Sql += ") SELECT (SELECT * FROM \"__mib_returning\") FROM \"__mib_returning\" LIMIT 1";

		return Sql;
	}

	NStr::CStr fg_PostgresUpdateSql(CSqlPreparedUpdateStatementDescription const &_Description)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "UPDATE ";
			fg_PostgresAppendQuotedIdentifier(Appender, _Description.m_TableName);
			Appender += " SET ";

			for (umint iUpdateColumn = 0; iUpdateColumn < _Description.m_UpdateColumns.f_GetLen(); ++iUpdateColumn)
			{
				if (iUpdateColumn != 0)
					Appender += ", ";

				fg_PostgresAppendQuotedIdentifier(Appender, _Description.m_UpdateColumns[iUpdateColumn]);
				Appender += " = ";
				fg_PostgresAppendParameterIndex(Appender, iUpdateColumn);
			}

			Appender += " WHERE ";
			fg_PostgresAppendPredicateSql(Appender, _Description.m_Predicate, _Description.m_UpdateColumns.f_GetLen());
		}

		return Sql;
	}

	NStr::CStr fg_PostgresUpdateSql(CSqlUpdateOperation const &_Operation)
	{
		CSqlPreparedUpdateStatementDescription Description = _Operation.m_pDescription->m_pStatement->f_Describe();

		NStr::CStr Sql = fg_PostgresUpdateSql(Description);
		if (_Operation.m_bReturning)
		{
			Sql += " RETURNING ";
			{
				NStr::CStr::CAppender Appender(Sql);
				fg_PostgresAppendReturningColumn(Appender, _Operation.m_ReturningColumnName, _Operation.m_ReturningValueType);
			}
			Sql = fg_PostgresSingleRowReturningSql(Sql);
		}

		return Sql;
	}

	NStr::CStr fg_PostgresDeleteSql(CSqlPreparedDeleteStatementDescription const &_Description)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "DELETE FROM ";
			fg_PostgresAppendQuotedIdentifier(Appender, _Description.m_TableName);
			Appender += " WHERE ";
			fg_PostgresAppendPredicateSql(Appender, _Description.m_Predicate);
		}

		return Sql;
	}

	NStr::CStr fg_PostgresDeleteSql(CSqlDeleteOperation const &_Operation)
	{
		CSqlPreparedDeleteStatementDescription Description = _Operation.m_pDescription->m_pStatement->f_Describe();

		NStr::CStr Sql = fg_PostgresDeleteSql(Description);
		if (_Operation.m_bReturning)
		{
			Sql += " RETURNING ";
			{
				NStr::CStr::CAppender Appender(Sql);
				fg_PostgresAppendReturningColumn(Appender, _Operation.m_ReturningColumnName, _Operation.m_ReturningValueType);
			}
			Sql = fg_PostgresSingleRowReturningSql(Sql);
		}

		return Sql;
	}

	void fg_PostgresAppendNumber(NStr::CStr::CAppender &_Appender, umint _Value)
	{
		using namespace NStr;

		{
			auto Committed = _Appender.f_Commit();
			Committed.m_String += "{}"_f << _Value;
		}
	}

	void fg_PostgresAppendTableAlias(NStr::CStr::CAppender &_Appender, umint _iTable)
	{
		_Appender += "t";
		fg_PostgresAppendNumber(_Appender, _iTable);
	}

	void fg_PostgresAppendQualifiedColumn(NStr::CStr::CAppender &_Appender, CSqlQualifiedColumnDescription const &_Column)
	{
		fg_PostgresAppendTableAlias(_Appender, _Column.m_iTable);
		_Appender += ".";
		fg_PostgresAppendQuotedIdentifier(_Appender, _Column.m_ColumnName);
	}

	void fg_PostgresAppendSelectExpressionSql(NStr::CStr::CAppender &_Appender, CSqlSelectExpressionDescription const &_Expression);
	umint fg_PostgresSelectLocalParameterCount(CSqlPreparedSelectStatementDescription const &_Statement);
	void fg_PostgresAppendSelectSql(NStr::CStr::CAppender &_Appender, CSqlPreparedSelectStatementDescription const &_Statement, umint _iParameterOffset, umint _nWhereParameterCount);

	void fg_PostgresAppendSubquerySql(NStr::CStr::CAppender &_Appender, ICSqlPreparedSelectStatement const *_pStatement, umint _iParameterOffset)
	{
		DMibCheck(_pStatement != nullptr);
		auto Statement = _pStatement->f_Describe();

		// An unparenthesized operand's LIMIT can bind to the whole compound or fail to parse.
		if (fg_PostgresSelectHasSetOperandModifiers(Statement))
			DMibErrorDatabase("PostgreSQL set operation operands cannot have ORDER BY, LIMIT, or OFFSET modifiers");

		_Appender += "(";
		fg_PostgresAppendSelectSql(_Appender, Statement, _iParameterOffset, fg_PostgresSelectLocalParameterCount(Statement));
		_Appender += ")";
	}

	void fg_PostgresAppendSetOperationType(NStr::CStr::CAppender &_Appender, ESqlSetOperationType _Type)
	{
		switch (_Type)
		{
		case ESqlSetOperationType::mc_Union: _Appender += " UNION "; break;
		case ESqlSetOperationType::mc_UnionAll: _Appender += " UNION ALL "; break;
		case ESqlSetOperationType::mc_Intersect: _Appender += " INTERSECT "; break;
		case ESqlSetOperationType::mc_Except: _Appender += " EXCEPT "; break;
		}
	}

	// PostgreSQL gives INTERSECT higher precedence than UNION and EXCEPT. Parenthesize left operands to preserve the description's left-to-right grouping.
	void fg_PostgresAppendSetChainOpenSql(NStr::CStr::CAppender &_Appender, CSqlPreparedSelectStatementDescription const &_Statement)
	{
		for (umint iSetOperation = 1; iSetOperation < _Statement.m_SetOperations.f_GetLen(); ++iSetOperation)
			_Appender += "(";
	}

	void fg_PostgresAppendSetChainCloseSql(NStr::CStr::CAppender &_Appender, CSqlPreparedSelectStatementDescription const &_Statement, umint _iSetOperation)
	{
		if (_iSetOperation + 1 < _Statement.m_SetOperations.f_GetLen())
			_Appender += ")";
	}

	template <typename tf_FAppendOperand>
	void fg_PostgresAppendSetOperandSql(NStr::CStr::CAppender &_Appender, CSqlPreparedSelectStatementDescription const &_Operand, tf_FAppendOperand &&_fAppendOperand)
	{
		if (_Operand.m_SetOperations.f_IsEmpty())
		{
			_fAppendOperand();
			return;
		}

		_Appender += "(";
		_fAppendOperand();
		_Appender += ")";
	}

	void fg_PostgresAppendPredicateSubject(NStr::CStr::CAppender &_Appender, CSqlPredicateDescription const &_Predicate)
	{
		if (_Predicate.m_bExpression)
			fg_PostgresAppendSelectExpressionSql(_Appender, _Predicate.m_Expression);
		else
			fg_PostgresAppendQuotedIdentifier(_Appender, _Predicate.m_ColumnName);
	}

	void fg_PostgresAppendCompareOperator(NStr::CStr::CAppender &_Appender, ESqlPredicateType _Type)
	{
		switch (_Type)
		{
		case ESqlPredicateType::mc_EqualParameter: _Appender += " = "; break;
		case ESqlPredicateType::mc_NotEqualParameter: _Appender += " <> "; break;
		case ESqlPredicateType::mc_LessParameter: _Appender += " < "; break;
		case ESqlPredicateType::mc_LessEqualParameter: _Appender += " <= "; break;
		case ESqlPredicateType::mc_GreaterParameter: _Appender += " > "; break;
		case ESqlPredicateType::mc_GreaterEqualParameter: _Appender += " >= "; break;
		default: DMibCheck(false);
		}
	}

	void fg_PostgresAppendPredicateSql(NStr::CStr::CAppender &_Appender, CSqlPredicateDescription const &_Predicate, umint _iParameterOffset)
	{
		switch (_Predicate.m_Type)
		{
		case ESqlPredicateType::mc_EqualParameter:
			fg_PostgresAppendPredicateSubject(_Appender, _Predicate);
			_Appender += " = ";
			fg_PostgresAppendParameterIndex(_Appender, _iParameterOffset + _Predicate.m_iParameter);
			break;
		case ESqlPredicateType::mc_NotEqualParameter:
			fg_PostgresAppendPredicateSubject(_Appender, _Predicate);
			_Appender += " <> ";
			fg_PostgresAppendParameterIndex(_Appender, _iParameterOffset + _Predicate.m_iParameter);
			break;
		case ESqlPredicateType::mc_LessParameter:
			fg_PostgresAppendPredicateSubject(_Appender, _Predicate);
			_Appender += " < ";
			fg_PostgresAppendParameterIndex(_Appender, _iParameterOffset + _Predicate.m_iParameter);
			break;
		case ESqlPredicateType::mc_LessEqualParameter:
			fg_PostgresAppendPredicateSubject(_Appender, _Predicate);
			_Appender += " <= ";
			fg_PostgresAppendParameterIndex(_Appender, _iParameterOffset + _Predicate.m_iParameter);
			break;
		case ESqlPredicateType::mc_GreaterParameter:
			fg_PostgresAppendPredicateSubject(_Appender, _Predicate);
			_Appender += " > ";
			fg_PostgresAppendParameterIndex(_Appender, _iParameterOffset + _Predicate.m_iParameter);
			break;
		case ESqlPredicateType::mc_GreaterEqualParameter:
			fg_PostgresAppendPredicateSubject(_Appender, _Predicate);
			_Appender += " >= ";
			fg_PostgresAppendParameterIndex(_Appender, _iParameterOffset + _Predicate.m_iParameter);
			break;
		case ESqlPredicateType::mc_LikeParameter:
			fg_PostgresAppendQuotedIdentifier(_Appender, _Predicate.m_ColumnName);
			_Appender += " LIKE ";
			fg_PostgresAppendParameterIndex(_Appender, _iParameterOffset + _Predicate.m_iParameter);
			_Appender += " ESCAPE '\\'";
			break;
		case ESqlPredicateType::mc_IsNull:
			fg_PostgresAppendQuotedIdentifier(_Appender, _Predicate.m_ColumnName);
			_Appender += " IS NULL";
			break;
		case ESqlPredicateType::mc_IsNotNull:
			fg_PostgresAppendQuotedIdentifier(_Appender, _Predicate.m_ColumnName);
			_Appender += " IS NOT NULL";
			break;
		case ESqlPredicateType::mc_InParameters:
			fg_PostgresAppendQuotedIdentifier(_Appender, _Predicate.m_ColumnName);
			_Appender += " IN (";
			for (umint iParameter = 0; iParameter < _Predicate.m_nParameters; ++iParameter)
			{
				if (iParameter != 0)
					_Appender += ", ";

				fg_PostgresAppendParameterIndex(_Appender, _iParameterOffset + _Predicate.m_iParameter + iParameter);
			}
			_Appender += ")";
			break;
		case ESqlPredicateType::mc_InSubquery:
			fg_PostgresAppendQuotedIdentifier(_Appender, _Predicate.m_ColumnName);
			_Appender += " IN ";
			fg_PostgresAppendSubquerySql(_Appender, _Predicate.m_pSubqueryStatement, _iParameterOffset + _Predicate.m_iParameter);
			break;
		case ESqlPredicateType::mc_Exists:
			_Appender += "EXISTS ";
			fg_PostgresAppendSubquerySql(_Appender, _Predicate.m_pSubqueryStatement, _iParameterOffset + _Predicate.m_iParameter);
			break;
		case ESqlPredicateType::mc_NotExists:
			_Appender += "NOT EXISTS ";
			fg_PostgresAppendSubquerySql(_Appender, _Predicate.m_pSubqueryStatement, _iParameterOffset + _Predicate.m_iParameter);
			break;
		case ESqlPredicateType::mc_And:
		case ESqlPredicateType::mc_Or:
			_Appender += "(";
			fg_PostgresAppendPredicateSql(_Appender, _Predicate.m_Children[0], _iParameterOffset);
			_Appender += _Predicate.m_Type == ESqlPredicateType::mc_And ? " AND " : " OR ";
			fg_PostgresAppendPredicateSql(_Appender, _Predicate.m_Children[1], _iParameterOffset);
			_Appender += ")";
			break;
		case ESqlPredicateType::mc_Not:
			_Appender += "(NOT ";
			fg_PostgresAppendPredicateSql(_Appender, _Predicate.m_Children[0], _iParameterOffset);
			_Appender += ")";
			break;
		case ESqlPredicateType::mc_AllRows: _Appender += "TRUE"; break;
		}
	}

	void fg_PostgresAppendLimitOffsetSql(NStr::CStr::CAppender &_Appender, CSqlPreparedSelectStatementDescription const &_Statement, umint _iParameterOffset, umint _nWhereParameterCount)
	{
		umint iParam = _iParameterOffset + _nWhereParameterCount;
		if (_Statement.m_LimitOffset.m_bHasLimit)
		{
			_Appender += " LIMIT ";
			fg_PostgresAppendParameterIndex(_Appender, iParam++);
		}

		if (_Statement.m_LimitOffset.m_bHasOffset)
		{
			_Appender += " OFFSET ";
			fg_PostgresAppendParameterIndex(_Appender, iParam++);
		}
	}

	void fg_PostgresAppendSelectSourceSql(NStr::CStr::CAppender &_Appender, CSqlPreparedSelectStatementDescription const &_Statement, umint _iParameterOffset = 0)
	{
		_Appender += " FROM ";
		fg_PostgresAppendQuotedIdentifier(_Appender, _Statement.m_TableName);
		if (!_Statement.m_Joins.f_IsEmpty())
		{
			_Appender += " AS ";
			fg_PostgresAppendTableAlias(_Appender, 0);
			for (umint iJoin = 0; iJoin < _Statement.m_Joins.f_GetLen(); ++iJoin)
			{
				auto const &Join = _Statement.m_Joins[iJoin];
				_Appender += Join.m_Type == ESqlJoinType::mc_Inner ? " INNER JOIN " : " LEFT JOIN ";
				fg_PostgresAppendQuotedIdentifier(_Appender, Join.m_TableName);
				_Appender += " AS ";
				fg_PostgresAppendTableAlias(_Appender, iJoin + 1);
				_Appender += " ON ";
				for (umint iOn = 0; iOn < Join.m_On.f_GetLen(); ++iOn)
				{
					if (iOn != 0)
						_Appender += " AND ";

					auto const &On = Join.m_On[iOn];
					fg_PostgresAppendTableAlias(_Appender, On.m_iLeftTable);
					_Appender += ".";
					fg_PostgresAppendQuotedIdentifier(_Appender, On.m_LeftColumnName);
					fg_PostgresAppendCompareOperator(_Appender, On.m_Type);
					fg_PostgresAppendTableAlias(_Appender, On.m_iRightTable);
					_Appender += ".";
					fg_PostgresAppendQuotedIdentifier(_Appender, On.m_RightColumnName);
				}
			}
		}
		_Appender += " WHERE ";
		fg_PostgresAppendPredicateSql(_Appender, _Statement.m_Predicate, _iParameterOffset);
	}

	void fg_PostgresAppendSelectGroupHavingSql(NStr::CStr::CAppender &_Appender, CSqlPreparedSelectStatementDescription const &_Statement, umint _iParameterOffset)
	{
		if (!_Statement.m_GroupBy.f_IsEmpty())
		{
			_Appender += " GROUP BY ";
			for (umint iGroupByColumn = 0; iGroupByColumn < _Statement.m_GroupBy.f_GetLen(); ++iGroupByColumn)
			{
				if (iGroupByColumn != 0)
					_Appender += ", ";

				fg_PostgresAppendQuotedIdentifier(_Appender, _Statement.m_GroupBy[iGroupByColumn].m_ColumnName);
			}
		}

		if (_Statement.m_bHasHaving)
		{
			_Appender += " HAVING ";
			fg_PostgresAppendPredicateSql(_Appender, _Statement.m_Having, _iParameterOffset);
		}
	}

	// Use Boolean aggregates for Boolean values. Under the C collation, hexadecimal text preserves byte order for uuid and bytea.
	void fg_PostgresAppendMinMaxSql(NStr::CStr::CAppender &_Appender, CSqlSelectExpressionDescription const &_Expression)
	{
		bool bMin = _Expression.m_Type == ESqlSelectExpressionType::mc_Min;
		switch (_Expression.m_ResultType)
		{
		case ESqlValueType::mc_Boolean:
			_Appender += bMin ? "BOOL_AND(" : "BOOL_OR(";
			fg_PostgresAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
			_Appender += ")";
			break;
		case ESqlValueType::mc_UUID:
			_Appender += bMin ? "MIN(" : "MAX(";
			fg_PostgresAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
			_Appender += "::text COLLATE \"C\")::uuid";
			break;
		case ESqlValueType::mc_Blob:
			_Appender += bMin ? "decode(MIN(encode(" : "decode(MAX(encode(";
			fg_PostgresAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
			_Appender += ", 'hex') COLLATE \"C\"), 'hex')";
			break;
		default:
			_Appender += bMin ? "MIN(" : "MAX(";
			fg_PostgresAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
			_Appender += ")";
			break;
		}
	}

	void fg_PostgresAppendSelectExpressionSql(NStr::CStr::CAppender &_Appender, CSqlSelectExpressionDescription const &_Expression)
	{
		auto fAppendBinary = [&_Appender, &_Expression](NStr::CStr const &_Operator)
			{
				_Appender += "(";
				fg_PostgresAppendQuotedIdentifier(_Appender, _Expression.m_LeftColumnName);
				// PostgreSQL evaluates in the operand type, so narrow operands can overflow before conversion to the result type.
				if (_Expression.m_ResultType == ESqlValueType::mc_Integer64)
					_Appender += "::bigint";
				else if (_Expression.m_ResultType == ESqlValueType::mc_Float64)
					_Appender += "::double precision";
				_Appender += _Operator;
				fg_PostgresAppendQuotedIdentifier(_Appender, _Expression.m_RightColumnName);
				_Appender += ")";
			}
		;

		switch (_Expression.m_Type)
		{
		case ESqlSelectExpressionType::mc_Column: fg_PostgresAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName); break;
		case ESqlSelectExpressionType::mc_Count: _Appender += "COUNT(*)"; break;
		case ESqlSelectExpressionType::mc_Sum:
			// PostgreSQL returns NUMERIC for SUM(bigint), which the int64 decoder does not accept. Casting to BIGINT yields the wire type the projection expects.
			if (_Expression.m_ResultType == ESqlValueType::mc_Integer64)
			{
				_Appender += "CAST(SUM(";
				fg_PostgresAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
				_Appender += ") AS BIGINT)";
			}
			else if (_Expression.m_ResultType == ESqlValueType::mc_Float64)
			{
				// SUM over REAL accumulates in REAL, so widen the operand to match the declared result type.
				_Appender += "SUM(";
				fg_PostgresAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
				_Appender += "::double precision)";
			}
			else
			{
				_Appender += "SUM(";
				fg_PostgresAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
				_Appender += ")";
			}
			break;
		case ESqlSelectExpressionType::mc_Avg:
			_Appender += "AVG(";
			fg_PostgresAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
			_Appender += ")::double precision";
			break;
		case ESqlSelectExpressionType::mc_Min:
		case ESqlSelectExpressionType::mc_Max:
			fg_PostgresAppendMinMaxSql(_Appender, _Expression);
			break;
		case ESqlSelectExpressionType::mc_Add: fAppendBinary(" + "); break;
		case ESqlSelectExpressionType::mc_Subtract: fAppendBinary(" - "); break;
		case ESqlSelectExpressionType::mc_Multiply: fAppendBinary(" * "); break;
		case ESqlSelectExpressionType::mc_Divide:
			_Appender += "(";
			fg_PostgresAppendQuotedIdentifier(_Appender, _Expression.m_LeftColumnName);
			_Appender += "::double precision / ";
			fg_PostgresAppendQuotedIdentifier(_Appender, _Expression.m_RightColumnName);
			_Appender += ")";
			break;
		case ESqlSelectExpressionType::mc_Lower:
			_Appender += "LOWER(";
			fg_PostgresAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
			_Appender += ")";
			break;
		case ESqlSelectExpressionType::mc_Upper:
			_Appender += "UPPER(";
			fg_PostgresAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
			_Appender += ")";
			break;
		case ESqlSelectExpressionType::mc_Length:
			_Appender += "LENGTH(";
			fg_PostgresAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
			_Appender += ")";
			break;
		case ESqlSelectExpressionType::mc_CastFloat:
			fg_PostgresAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
			_Appender += "::double precision";
			break;
		case ESqlSelectExpressionType::mc_BackendFunction:
			_Appender += _Expression.m_FunctionName;
			_Appender += "(";
			fg_PostgresAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
			_Appender += ")";
			break;
		}
	}

	void fg_PostgresAppendSelectProjectionSql(NStr::CStr::CAppender &_Appender, CSqlPreparedSelectStatementDescription const &_Statement)
	{
		umint nSelectColumns
			= !_Statement.m_SelectExpressions.f_IsEmpty()
			? _Statement.m_SelectExpressions.f_GetLen()
			: (!_Statement.m_QualifiedSelectColumns.f_IsEmpty() ? _Statement.m_QualifiedSelectColumns.f_GetLen() : _Statement.m_SelectColumns.f_GetLen())
		;
		for (umint iSelectColumn = 0; iSelectColumn < nSelectColumns; ++iSelectColumn)
		{
			if (iSelectColumn != 0)
				_Appender += ", ";

			if (!_Statement.m_SelectExpressions.f_IsEmpty())
				fg_PostgresAppendSelectExpressionSql(_Appender, _Statement.m_SelectExpressions[iSelectColumn]);
			else if (!_Statement.m_QualifiedSelectColumns.f_IsEmpty())
				fg_PostgresAppendQualifiedColumn(_Appender, _Statement.m_QualifiedSelectColumns[iSelectColumn]);
			else
				fg_PostgresAppendQuotedIdentifier(_Appender, _Statement.m_SelectColumns[iSelectColumn]);
		}
	}

	umint fg_PostgresSelectLocalParameterCount(CSqlPreparedSelectStatementDescription const &_Statement)
	{
		umint nParameters = _Statement.m_Predicate.m_nParameters;
		if (_Statement.m_bHasHaving)
			nParameters += _Statement.m_Having.m_nParameters;

		return nParameters;
	}

	umint fg_PostgresSelectParameterCount(CSqlPreparedSelectStatementDescription const &_Statement)
	{
		umint nParameters = fg_PostgresSelectLocalParameterCount(_Statement);
		if (_Statement.m_LimitOffset.m_bHasLimit)
			++nParameters;
		if (_Statement.m_LimitOffset.m_bHasOffset)
			++nParameters;

		for (auto const &SetOperation : _Statement.m_SetOperations)
			nParameters += fg_PostgresSelectParameterCount(SetOperation.m_pStatement->f_Describe());

		return nParameters;
	}

	umint fg_PostgresSelectNoLimitParameterCount(CSqlPreparedSelectStatementDescription const &_Statement)
	{
		umint nParameters = fg_PostgresSelectLocalParameterCount(_Statement);
		for (auto const &SetOperation : _Statement.m_SetOperations)
			nParameters += fg_PostgresSelectNoLimitParameterCount(SetOperation.m_pStatement->f_Describe());

		return nParameters;
	}

	auto fg_PostgresAppendSelectExistenceProjectionSql
		(
			NStr::CStr::CAppender &_Appender
			, CSqlPreparedSelectStatementDescription const &_Statement
			, umint _iParameterOffset
			, bool _bPreserveProjection = false
		)
		-> void
	{
		fg_PostgresAppendSetChainOpenSql(_Appender, _Statement);
		_Appender += "SELECT ";
		// A grouped projection can use SELECT 1 only if each group produces one row. Backend functions here must not return sets.
		if (_Statement.m_bDistinct || _bPreserveProjection || !_Statement.m_SetOperations.f_IsEmpty() || fg_SqlSelectCanBeUngroupedAggregate(_Statement))
		{
			if (_Statement.m_bDistinct)
				_Appender += "DISTINCT ";

			fg_PostgresAppendSelectProjectionSql(_Appender, _Statement);
		}
		else
			_Appender += "1";

		fg_PostgresAppendSelectSourceSql(_Appender, _Statement, _iParameterOffset);
		fg_PostgresAppendSelectGroupHavingSql(_Appender, _Statement, _iParameterOffset);

		umint iSetParameterOffset = _iParameterOffset + fg_PostgresSelectLocalParameterCount(_Statement);
		for (umint iSetOperation = 0; iSetOperation < _Statement.m_SetOperations.f_GetLen(); ++iSetOperation)
		{
			auto const &SetOperation = _Statement.m_SetOperations[iSetOperation];
			auto SetStatement = SetOperation.m_pStatement->f_Describe();
			fg_PostgresAppendSetOperationType(_Appender, SetOperation.m_Type);
			fg_PostgresAppendSetOperandSql
				(
					_Appender
					, SetStatement
					, [&]
					{
						fg_PostgresAppendSelectExistenceProjectionSql(_Appender, SetStatement, iSetParameterOffset, true);
					}
				)
			;
			fg_PostgresAppendSetChainCloseSql(_Appender, _Statement, iSetOperation);
			iSetParameterOffset += fg_PostgresSelectNoLimitParameterCount(SetStatement);
		}
	}

	void fg_PostgresAppendSelectSql(NStr::CStr::CAppender &_Appender, CSqlPreparedSelectStatementDescription const &_Statement, umint _iParameterOffset, umint _nWhereParameterCount)
	{
		fg_PostgresAppendSetChainOpenSql(_Appender, _Statement);
		_Appender += "SELECT ";
		if (_Statement.m_bDistinct)
			_Appender += "DISTINCT ";

		fg_PostgresAppendSelectProjectionSql(_Appender, _Statement);

		fg_PostgresAppendSelectSourceSql(_Appender, _Statement, _iParameterOffset);

		fg_PostgresAppendSelectGroupHavingSql(_Appender, _Statement, _iParameterOffset);

		if (!_Statement.m_OrderBy.f_IsEmpty())
		{
			_Appender += " ORDER BY ";
			for (umint iOrderByTerm = 0; iOrderByTerm < _Statement.m_OrderBy.f_GetLen(); ++iOrderByTerm)
			{
				if (iOrderByTerm != 0)
					_Appender += ", ";

				fg_PostgresAppendQuotedIdentifier(_Appender, _Statement.m_OrderBy[iOrderByTerm].m_ColumnName);
				_Appender += _Statement.m_OrderBy[iOrderByTerm].m_bDescending ? " DESC" : " ASC";
			}
		}

		fg_PostgresAppendLimitOffsetSql(_Appender, _Statement, _iParameterOffset, _nWhereParameterCount);

		// The top-level modifiers of a compound apply to its left operand.
		umint iSetParameterOffset = _iParameterOffset + fg_PostgresSelectLocalParameterCount(_Statement);
		if (_Statement.m_LimitOffset.m_bHasLimit)
			++iSetParameterOffset;
		if (_Statement.m_LimitOffset.m_bHasOffset)
			++iSetParameterOffset;

		for (umint iSetOperation = 0; iSetOperation < _Statement.m_SetOperations.f_GetLen(); ++iSetOperation)
		{
			auto const &SetOperation = _Statement.m_SetOperations[iSetOperation];
			auto SetStatement = SetOperation.m_pStatement->f_Describe();
			fg_PostgresAppendSetOperationType(_Appender, SetOperation.m_Type);
			fg_PostgresAppendSetOperandSql
				(
					_Appender
					, SetStatement
					, [&]
					{
						fg_PostgresAppendSelectSql(_Appender, SetStatement, iSetParameterOffset, fg_PostgresSelectLocalParameterCount(SetStatement));
					}
				)
			;
			fg_PostgresAppendSetChainCloseSql(_Appender, _Statement, iSetOperation);
			iSetParameterOffset += fg_PostgresSelectParameterCount(SetStatement);
		}
	}

	NStr::CStr fg_PostgresSelectSql(CSqlPreparedSelectStatementDescription const &_Statement, umint _nWhereParameterCount)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			fg_PostgresAppendSelectSql(Appender, _Statement, 0, _nWhereParameterCount);
		}

		return Sql;
	}

	NStr::CStr fg_PostgresSelectCountSql(CSqlPreparedSelectStatementDescription const &_Statement)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "SELECT COUNT(*) FROM (";
			fg_PostgresAppendSelectExistenceProjectionSql(Appender, _Statement, 0);
			Appender += ") AS ";
			fg_PostgresAppendQuotedIdentifier(Appender, "malterlib_count");
		}

		return Sql;
	}

	NStr::CStr fg_PostgresSelectExistsSql(CSqlPreparedSelectStatementDescription const &_Statement)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "SELECT EXISTS(";
			fg_PostgresAppendSelectExistenceProjectionSql(Appender, _Statement, 0);
			Appender += ")";
		}

		return Sql;
	}

	NStr::CStr fg_PostgresPreparedSelectName(CSqlQueryID _QueryID)
	{
		return NStr::CStr::CFormat("MalterlibSelectCache_{}") << _QueryID.m_Value;
	}

	NStr::CStr fg_PostgresPreparedInsertName(CSqlQueryID _QueryID)
	{
		return NStr::CStr::CFormat("MalterlibInsertCache_{}") << _QueryID.m_Value;
	}

	NStr::CStr fg_PostgresPreparedUpdateName(CSqlQueryID _QueryID)
	{
		return NStr::CStr::CFormat("MalterlibUpdateCache_{}") << _QueryID.m_Value;
	}

	NStr::CStr fg_PostgresPreparedDeleteName(CSqlQueryID _QueryID)
	{
		return NStr::CStr::CFormat("MalterlibDeleteCache_{}") << _QueryID.m_Value;
	}

	NStr::CStr fg_PostgresPreparedUpsertName(CSqlQueryID _QueryID)
	{
		return NStr::CStr::CFormat("MalterlibUpsertCache_{}") << _QueryID.m_Value;
	}
}
