// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_SQLiteDatabase_Internal.h"

namespace NMib::NSQL::NPrivate
{
	CSqlErrorData fg_SqliteErrorData(sqlite3 *_pDatabase)
	{
		int ExtendedCode = sqlite3_extended_errcode(_pDatabase);
		ESqlErrorCategory Category = ESqlErrorCategory::mc_Generic;
		ESqlErrorRetryClass RetryClass = ESqlErrorRetryClass::mc_Permanent;

		switch (ExtendedCode)
		{
		case SQLITE_CONSTRAINT_UNIQUE:
		case SQLITE_CONSTRAINT_PRIMARYKEY:
		case SQLITE_CONSTRAINT_ROWID:
			Category = ESqlErrorCategory::mc_DuplicateKey;
			break;
		case SQLITE_CONSTRAINT_FOREIGNKEY: Category = ESqlErrorCategory::mc_ForeignKeyViolation; break;
		default:
			// Other extended codes, such as SQLITE_IOERR_READ, use their primary code's classification.
			switch (ExtendedCode & 0xff)
			{
			case SQLITE_CONSTRAINT: Category = ESqlErrorCategory::mc_ConstraintViolation; break;
			case SQLITE_BUSY:
			case SQLITE_LOCKED:
				Category = ESqlErrorCategory::mc_SerializationFailure;
				RetryClass = ESqlErrorRetryClass::mc_RetryTransaction;
				break;
			case SQLITE_IOERR:
			case SQLITE_CANTOPEN:
				Category = ESqlErrorCategory::mc_ConnectionLoss;
				RetryClass = ESqlErrorRetryClass::mc_RetryConnection;
				break;
			default: break;
			}

			break;
		}

		return fg_SqlErrorData(Category, RetryClass, "sqlite", NStr::CStr::fs_ToStr(ExtendedCode), sqlite3_errmsg(_pDatabase));
	}

	CExceptionSql fg_SqliteError(sqlite3 *_pDatabase, NStr::CStr const &_Message)
	{
		using namespace NStr;

		CSqlErrorData ErrorData = fg_SqliteErrorData(_pDatabase);
		return DMibErrorSqlInstance("{}: {}"_f << _Message << ErrorData.m_BackendMessage, fg_Move(ErrorData));
	}

	NException::CExceptionPointer fg_SqliteUnsupportedColumnTypeError(ESqlColumnType _Type)
	{
		using namespace NStr;

		return DMibErrorDatabaseInstance("SQLite backend does not support ORM column type '{}'"_f << fg_SqlColumnTypeName(_Type));
	}

	NException::CExceptionPointer fg_SqliteUnsupportedValueTypeError(ESqlValueType _Type)
	{
		using namespace NStr;

		return DMibErrorDatabaseInstance("SQLite backend does not support ORM value type '{}'"_f << fg_SqlValueTypeName(_Type));
	}

	void fg_SqliteAppendQuotedIdentifier(NStr::CStr::CAppender &_Appender, NStr::CStr const &_Identifier)
	{
		_Appender += "\"";
		for (aint iChar = 0; iChar < _Identifier.f_GetLen(); ++iChar)
		{
			auto Character = _Identifier.f_GetAt(iChar);
			_Appender += Character;
			if (Character == '"')
				_Appender += "\"";
		}
		_Appender += "\"";
	}

	void fg_SqliteAppendStringLiteral(NStr::CStr::CAppender &_Appender, NStr::CStr const &_String)
	{
		_Appender += "'";
		for (aint iChar = 0; iChar < _String.f_GetLen(); ++iChar)
		{
			auto Character = _String.f_GetAt(iChar);
			_Appender += Character;
			if (Character == '\'')
				_Appender += "'";
		}
		_Appender += "'";
	}

	NStr::CStr fg_SqliteInsertSql(CSqlInsertOperation const &_Operation)
	{
		CSqlPreparedInsertStatementDescription Description;
		NContainer::TCVector<NStr::CStr> const *pColumns = nullptr;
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

		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "INSERT INTO ";
			fg_SqliteAppendQuotedIdentifier(Appender, Description.m_TableName);

			if (pColumns->f_IsEmpty())
			{
				// Use DEFAULT VALUES when the database supplies every column. SQLite rejects an empty column list.
				Appender += " DEFAULT VALUES";
			}
			else
			{
				Appender += " (";

				for (umint iColumn = 0; iColumn < pColumns->f_GetLen(); ++iColumn)
				{
					if (iColumn != 0)
						Appender += ", ";

					fg_SqliteAppendQuotedIdentifier(Appender, (*pColumns)[iColumn]);
				}

				Appender += ") VALUES (";

				for (umint iColumn = 0; iColumn < pColumns->f_GetLen(); ++iColumn)
				{
					if (iColumn != 0)
						Appender += ", ";

					Appender += "?";
				}

				Appender += ")";
			}
		}

		return Sql;
	}

	void fg_SqliteAppendPredicateSql(NStr::CStr::CAppender &_Appender, CSqlPredicateDescription const &_Predicate);

	NStr::CStr fg_SqliteUpsertSql(CSqlPreparedUpsertStatementDescription const &_Description)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "INSERT INTO ";
			fg_SqliteAppendQuotedIdentifier(Appender, _Description.m_TableName);
			// Without an alias, a destination table named excluded would hide the incoming row.
			Appender += " AS \"__mib_upsert_target\" (";

			for (umint iInsertColumn = 0; iInsertColumn < _Description.m_InsertColumns.f_GetLen(); ++iInsertColumn)
			{
				if (iInsertColumn != 0)
					Appender += ", ";

				fg_SqliteAppendQuotedIdentifier(Appender, _Description.m_InsertColumns[iInsertColumn]);
			}

			Appender += ") VALUES (";

			for (umint iInsertColumn = 0; iInsertColumn < _Description.m_InsertColumns.f_GetLen(); ++iInsertColumn)
			{
				if (iInsertColumn != 0)
					Appender += ", ";

				Appender += "?";
			}

			Appender += ") ON CONFLICT (";

			for (umint iConflictColumn = 0; iConflictColumn < _Description.m_ConflictColumns.f_GetLen(); ++iConflictColumn)
			{
				if (iConflictColumn != 0)
					Appender += ", ";

				fg_SqliteAppendQuotedIdentifier(Appender, _Description.m_ConflictColumns[iConflictColumn]);
			}

			Appender += ") DO UPDATE SET ";

			for (umint iUpdateColumn = 0; iUpdateColumn < _Description.m_UpdateColumns.f_GetLen(); ++iUpdateColumn)
			{
				if (iUpdateColumn != 0)
					Appender += ", ";

				fg_SqliteAppendQuotedIdentifier(Appender, _Description.m_UpdateColumns[iUpdateColumn]);
				Appender += " = excluded.";
				fg_SqliteAppendQuotedIdentifier(Appender, _Description.m_UpdateColumns[iUpdateColumn]);
			}
		}

		return Sql;
	}

	NStr::CStr fg_SqliteUpsertSql(CSqlUpsertOperation const &_Operation)
	{
		CSqlPreparedUpsertStatementDescription Description = _Operation.m_pDescription->m_pStatement->f_Describe();

		return fg_SqliteUpsertSql(Description);
	}

	NStr::CStr fg_SqliteUpdateSql(CSqlPreparedUpdateStatementDescription const &_Description)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "UPDATE ";
			fg_SqliteAppendQuotedIdentifier(Appender, _Description.m_TableName);
			Appender += " SET ";

			for (umint iUpdateColumn = 0; iUpdateColumn < _Description.m_UpdateColumns.f_GetLen(); ++iUpdateColumn)
			{
				if (iUpdateColumn != 0)
					Appender += ", ";

				fg_SqliteAppendQuotedIdentifier(Appender, _Description.m_UpdateColumns[iUpdateColumn]);
				Appender += " = ?";
			}

			Appender += " WHERE ";
			fg_SqliteAppendPredicateSql(Appender, _Description.m_Predicate);
		}

		return Sql;
	}

	NStr::CStr fg_SqliteUpdateSql(CSqlUpdateOperation const &_Operation)
	{
		CSqlPreparedUpdateStatementDescription Description = _Operation.m_pDescription->m_pStatement->f_Describe();

		return fg_SqliteUpdateSql(Description);
	}

	NStr::CStr fg_SqliteDeleteSql(CSqlPreparedDeleteStatementDescription const &_Description)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "DELETE FROM ";
			fg_SqliteAppendQuotedIdentifier(Appender, _Description.m_TableName);
			Appender += " WHERE ";
			fg_SqliteAppendPredicateSql(Appender, _Description.m_Predicate);
		}

		return Sql;
	}

	NStr::CStr fg_SqliteDeleteSql(CSqlDeleteOperation const &_Operation)
	{
		CSqlPreparedDeleteStatementDescription Description = _Operation.m_pDescription->m_pStatement->f_Describe();

		return fg_SqliteDeleteSql(Description);
	}

	void fg_SqliteAppendSelectExpressionSql(NStr::CStr::CAppender &_Appender, CSqlSelectExpressionDescription const &_Expression);
	void fg_SqliteAppendSelectSql(NStr::CStr::CAppender &_Appender, CSqlPreparedSelectStatementDescription const &_Statement);

	void fg_SqliteAppendSubquerySql(NStr::CStr::CAppender &_Appender, ICSqlPreparedSelectStatement const *_pStatement)
	{
		DMibCheck(_pStatement != nullptr);
		auto Statement = _pStatement->f_Describe();

		// Without wrapping the operand, LIMIT can apply to the whole compound or fail to parse.
		if (fg_SqliteSelectHasSetOperandModifiers(Statement))
			DMibErrorDatabase("SQLite set operation operands cannot have ORDER BY, LIMIT, or OFFSET modifiers");

		_Appender += "(";
		fg_SqliteAppendSelectSql(_Appender, Statement);
		_Appender += ")";
	}

	void fg_SqliteAppendSetOperationType(NStr::CStr::CAppender &_Appender, ESqlSetOperationType _Type)
	{
		switch (_Type)
		{
		case ESqlSetOperationType::mc_Union: _Appender += " UNION "; break;
		case ESqlSetOperationType::mc_UnionAll: _Appender += " UNION ALL "; break;
		case ESqlSetOperationType::mc_Intersect: _Appender += " INTERSECT "; break;
		case ESqlSetOperationType::mc_Except: _Appender += " EXCEPT "; break;
		}
	}

	template <typename tf_FAppendOperand>
	void fg_SqliteAppendSetOperandSql(NStr::CStr::CAppender &_Appender, CSqlPreparedSelectStatementDescription const &_Operand, tf_FAppendOperand &&_fAppendOperand)
	{
		if (_Operand.m_SetOperations.f_IsEmpty())
		{
			_fAppendOperand(_Operand);
			return;
		}

		// SQLite evaluates compounds left to right and rejects a parenthesized compound operand. A subquery preserves grouping on the right.
		_Appender += "SELECT * FROM (";
		_fAppendOperand(_Operand);
		_Appender += ")";
	}

	void fg_SqliteAppendPredicateSubject(NStr::CStr::CAppender &_Appender, CSqlPredicateDescription const &_Predicate)
	{
		if (_Predicate.m_bExpression)
			fg_SqliteAppendSelectExpressionSql(_Appender, _Predicate.m_Expression);
		else
			fg_SqliteAppendQuotedIdentifier(_Appender, _Predicate.m_ColumnName);
	}

	void fg_SqliteAppendCompareOperator(NStr::CStr::CAppender &_Appender, ESqlPredicateType _Type)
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

	void fg_SqliteAppendPredicateSql(NStr::CStr::CAppender &_Appender, CSqlPredicateDescription const &_Predicate)
	{
		switch (_Predicate.m_Type)
		{
		case ESqlPredicateType::mc_EqualParameter:
			fg_SqliteAppendPredicateSubject(_Appender, _Predicate);
			_Appender += " = ?";
			break;
		case ESqlPredicateType::mc_NotEqualParameter:
			fg_SqliteAppendPredicateSubject(_Appender, _Predicate);
			_Appender += " <> ?";
			break;
		case ESqlPredicateType::mc_LessParameter:
			fg_SqliteAppendPredicateSubject(_Appender, _Predicate);
			_Appender += " < ?";
			break;
		case ESqlPredicateType::mc_LessEqualParameter:
			fg_SqliteAppendPredicateSubject(_Appender, _Predicate);
			_Appender += " <= ?";
			break;
		case ESqlPredicateType::mc_GreaterParameter:
			fg_SqliteAppendPredicateSubject(_Appender, _Predicate);
			_Appender += " > ?";
			break;
		case ESqlPredicateType::mc_GreaterEqualParameter:
			fg_SqliteAppendPredicateSubject(_Appender, _Predicate);
			_Appender += " >= ?";
			break;
		case ESqlPredicateType::mc_LikeParameter:
			fg_SqliteAppendQuotedIdentifier(_Appender, _Predicate.m_ColumnName);
			_Appender += " LIKE ? ESCAPE '\\'";
			break;
		case ESqlPredicateType::mc_IsNull:
			fg_SqliteAppendQuotedIdentifier(_Appender, _Predicate.m_ColumnName);
			_Appender += " IS NULL";
			break;
		case ESqlPredicateType::mc_IsNotNull:
			fg_SqliteAppendQuotedIdentifier(_Appender, _Predicate.m_ColumnName);
			_Appender += " IS NOT NULL";
			break;
		case ESqlPredicateType::mc_InParameters:
			fg_SqliteAppendQuotedIdentifier(_Appender, _Predicate.m_ColumnName);
			_Appender += " IN (";
			for (umint iParameter = 0; iParameter < _Predicate.m_nParameters; ++iParameter)
			{
				if (iParameter != 0)
					_Appender += ", ";

				_Appender += "?";
			}
			_Appender += ")";
			break;
		case ESqlPredicateType::mc_InSubquery:
			fg_SqliteAppendQuotedIdentifier(_Appender, _Predicate.m_ColumnName);
			_Appender += " IN ";
			fg_SqliteAppendSubquerySql(_Appender, _Predicate.m_pSubqueryStatement);
			break;
		case ESqlPredicateType::mc_Exists:
			_Appender += "EXISTS ";
			fg_SqliteAppendSubquerySql(_Appender, _Predicate.m_pSubqueryStatement);
			break;
		case ESqlPredicateType::mc_NotExists:
			_Appender += "NOT EXISTS ";
			fg_SqliteAppendSubquerySql(_Appender, _Predicate.m_pSubqueryStatement);
			break;
		case ESqlPredicateType::mc_And:
		case ESqlPredicateType::mc_Or:
			_Appender += "(";
			fg_SqliteAppendPredicateSql(_Appender, _Predicate.m_Children[0]);
			_Appender += _Predicate.m_Type == ESqlPredicateType::mc_And ? " AND " : " OR ";
			fg_SqliteAppendPredicateSql(_Appender, _Predicate.m_Children[1]);
			_Appender += ")";
			break;
		case ESqlPredicateType::mc_Not:
			_Appender += "(NOT ";
			fg_SqliteAppendPredicateSql(_Appender, _Predicate.m_Children[0]);
			_Appender += ")";
			break;
		case ESqlPredicateType::mc_AllRows: _Appender += "1 = 1"; break;
		}
	}

	void fg_SqliteAppendNumber(NStr::CStr::CAppender &_Appender, umint _Value)
	{
		using namespace NStr;

		{
			auto Committed = _Appender.f_Commit();
			Committed.m_String += "{}"_f << _Value;
		}
	}

	void fg_SqliteAppendTableAlias(NStr::CStr::CAppender &_Appender, umint _iTable)
	{
		_Appender += "t";
		fg_SqliteAppendNumber(_Appender, _iTable);
	}

	void fg_SqliteAppendQualifiedColumn(NStr::CStr::CAppender &_Appender, CSqlQualifiedColumnDescription const &_Column)
	{
		fg_SqliteAppendTableAlias(_Appender, _Column.m_iTable);
		_Appender += ".";
		fg_SqliteAppendQuotedIdentifier(_Appender, _Column.m_ColumnName);
	}

	void fg_SqliteAppendSelectExpressionSql(NStr::CStr::CAppender &_Appender, CSqlSelectExpressionDescription const &_Expression)
	{
		auto fAppendBinary = [&_Appender, &_Expression](NStr::CStr const &_Operator)
			{
				_Appender += "(";
				fg_SqliteAppendQuotedIdentifier(_Appender, _Expression.m_LeftColumnName);
				_Appender += _Operator;
				fg_SqliteAppendQuotedIdentifier(_Appender, _Expression.m_RightColumnName);
				_Appender += ")";
			}
		;

		switch (_Expression.m_Type)
		{
		case ESqlSelectExpressionType::mc_Column: fg_SqliteAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName); break;
		case ESqlSelectExpressionType::mc_Count: _Appender += "COUNT(*)"; break;
		case ESqlSelectExpressionType::mc_Sum:
			_Appender += "SUM(";
			fg_SqliteAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
			_Appender += ")";
			break;
		case ESqlSelectExpressionType::mc_Avg:
			_Appender += "AVG(";
			fg_SqliteAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
			_Appender += ")";
			break;
		case ESqlSelectExpressionType::mc_Min:
			_Appender += "MIN(";
			fg_SqliteAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
			_Appender += ")";
			break;
		case ESqlSelectExpressionType::mc_Max:
			_Appender += "MAX(";
			fg_SqliteAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
			_Appender += ")";
			break;
		case ESqlSelectExpressionType::mc_Add: fAppendBinary(" + "); break;
		case ESqlSelectExpressionType::mc_Subtract: fAppendBinary(" - "); break;
		case ESqlSelectExpressionType::mc_Multiply: fAppendBinary(" * "); break;
		case ESqlSelectExpressionType::mc_Divide:
			_Appender += "(CAST(";
			fg_SqliteAppendQuotedIdentifier(_Appender, _Expression.m_LeftColumnName);
			_Appender += " AS REAL) / ";
			fg_SqliteAppendQuotedIdentifier(_Appender, _Expression.m_RightColumnName);
			_Appender += ")";
			break;
		case ESqlSelectExpressionType::mc_Lower:
			_Appender += "LOWER(";
			fg_SqliteAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
			_Appender += ")";
			break;
		case ESqlSelectExpressionType::mc_Upper:
			_Appender += "UPPER(";
			fg_SqliteAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
			_Appender += ")";
			break;
		case ESqlSelectExpressionType::mc_Length:
			_Appender += "LENGTH(";
			fg_SqliteAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
			_Appender += ")";
			break;
		case ESqlSelectExpressionType::mc_CastFloat:
			_Appender += "CAST(";
			fg_SqliteAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
			_Appender += " AS REAL)";
			break;
		case ESqlSelectExpressionType::mc_BackendFunction:
			_Appender += _Expression.m_FunctionName;
			_Appender += "(";
			fg_SqliteAppendQuotedIdentifier(_Appender, _Expression.m_ColumnName);
			_Appender += ")";
			break;
		}
	}

	void fg_SqliteAppendLimitOffsetSql(NStr::CStr::CAppender &_Appender, CSqlPreparedSelectStatementDescription const &_Statement)
	{
		if (_Statement.m_LimitOffset.m_bHasLimit)
			_Appender += " LIMIT ?";
		else if (_Statement.m_LimitOffset.m_bHasOffset)
			_Appender += " LIMIT -1";

		if (_Statement.m_LimitOffset.m_bHasOffset)
			_Appender += " OFFSET ?";
	}

	void fg_SqliteAppendSelectSourceSql(NStr::CStr::CAppender &_Appender, CSqlPreparedSelectStatementDescription const &_Statement)
	{
		_Appender += " FROM ";
		fg_SqliteAppendQuotedIdentifier(_Appender, _Statement.m_TableName);
		if (!_Statement.m_Joins.f_IsEmpty())
		{
			_Appender += " AS ";
			fg_SqliteAppendTableAlias(_Appender, 0);
			for (umint iJoin = 0; iJoin < _Statement.m_Joins.f_GetLen(); ++iJoin)
			{
				auto const &Join = _Statement.m_Joins[iJoin];
				_Appender += Join.m_Type == ESqlJoinType::mc_Inner ? " INNER JOIN " : " LEFT JOIN ";
				fg_SqliteAppendQuotedIdentifier(_Appender, Join.m_TableName);
				_Appender += " AS ";
				fg_SqliteAppendTableAlias(_Appender, iJoin + 1);
				_Appender += " ON ";
				for (umint iOn = 0; iOn < Join.m_On.f_GetLen(); ++iOn)
				{
					if (iOn != 0)
						_Appender += " AND ";

					auto const &On = Join.m_On[iOn];
					fg_SqliteAppendTableAlias(_Appender, On.m_iLeftTable);
					_Appender += ".";
					fg_SqliteAppendQuotedIdentifier(_Appender, On.m_LeftColumnName);
					fg_SqliteAppendCompareOperator(_Appender, On.m_Type);
					fg_SqliteAppendTableAlias(_Appender, On.m_iRightTable);
					_Appender += ".";
					fg_SqliteAppendQuotedIdentifier(_Appender, On.m_RightColumnName);
				}
			}
		}
		_Appender += " WHERE ";
		fg_SqliteAppendPredicateSql(_Appender, _Statement.m_Predicate);
	}

	void fg_SqliteAppendSelectGroupHavingSql(NStr::CStr::CAppender &_Appender, CSqlPreparedSelectStatementDescription const &_Statement)
	{
		if (!_Statement.m_GroupBy.f_IsEmpty())
		{
			_Appender += " GROUP BY ";
			for (umint iGroupByColumn = 0; iGroupByColumn < _Statement.m_GroupBy.f_GetLen(); ++iGroupByColumn)
			{
				if (iGroupByColumn != 0)
					_Appender += ", ";

				fg_SqliteAppendQuotedIdentifier(_Appender, _Statement.m_GroupBy[iGroupByColumn].m_ColumnName);
			}
		}

		if (_Statement.m_bHasHaving)
		{
			_Appender += " HAVING ";
			fg_SqliteAppendPredicateSql(_Appender, _Statement.m_Having);
		}
	}

	void fg_SqliteAppendSelectSql(NStr::CStr::CAppender &_Appender, CSqlPreparedSelectStatementDescription const &_Statement)
	{
		_Appender += "SELECT ";
		if (_Statement.m_bDistinct)
			_Appender += "DISTINCT ";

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
				fg_SqliteAppendSelectExpressionSql(_Appender, _Statement.m_SelectExpressions[iSelectColumn]);
			else if (!_Statement.m_QualifiedSelectColumns.f_IsEmpty())
				fg_SqliteAppendQualifiedColumn(_Appender, _Statement.m_QualifiedSelectColumns[iSelectColumn]);
			else
				fg_SqliteAppendQuotedIdentifier(_Appender, _Statement.m_SelectColumns[iSelectColumn]);
		}

		fg_SqliteAppendSelectSourceSql(_Appender, _Statement);

		fg_SqliteAppendSelectGroupHavingSql(_Appender, _Statement);

		if (!_Statement.m_OrderBy.f_IsEmpty())
		{
			_Appender += " ORDER BY ";
			for (umint iOrderByTerm = 0; iOrderByTerm < _Statement.m_OrderBy.f_GetLen(); ++iOrderByTerm)
			{
				if (iOrderByTerm != 0)
					_Appender += ", ";

				fg_SqliteAppendQuotedIdentifier(_Appender, _Statement.m_OrderBy[iOrderByTerm].m_ColumnName);
				_Appender += _Statement.m_OrderBy[iOrderByTerm].m_bDescending ? " DESC" : " ASC";
			}
		}

		fg_SqliteAppendLimitOffsetSql(_Appender, _Statement);

		// The top-level modifiers of a compound apply to its left operand.
		for (auto const &SetOperation : _Statement.m_SetOperations)
		{
			fg_SqliteAppendSetOperationType(_Appender, SetOperation.m_Type);
			fg_SqliteAppendSetOperandSql
				(
					_Appender
					, SetOperation.m_pStatement->f_Describe()
					, [&](CSqlPreparedSelectStatementDescription const &_Operand)
					{
						fg_SqliteAppendSelectSql(_Appender, _Operand);
					}
				)
			;
		}
	}

	void fg_SqliteAppendSelectProjectionSql(NStr::CStr::CAppender &_Appender, CSqlPreparedSelectStatementDescription const &_Statement)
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
				fg_SqliteAppendSelectExpressionSql(_Appender, _Statement.m_SelectExpressions[iSelectColumn]);
			else if (!_Statement.m_QualifiedSelectColumns.f_IsEmpty())
				fg_SqliteAppendQualifiedColumn(_Appender, _Statement.m_QualifiedSelectColumns[iSelectColumn]);
			else
				fg_SqliteAppendQuotedIdentifier(_Appender, _Statement.m_SelectColumns[iSelectColumn]);
		}
	}

	void fg_SqliteAppendSelectExistenceProjectionSql(NStr::CStr::CAppender &_Appender, CSqlPreparedSelectStatementDescription const &_Statement, bool _bPreserveProjection = false)
	{
		_Appender += "SELECT ";
		if (_Statement.m_bDistinct || _bPreserveProjection || !_Statement.m_SetOperations.f_IsEmpty() || fg_SqlSelectCanBeUngroupedAggregate(_Statement))
		{
			if (_Statement.m_bDistinct)
				_Appender += "DISTINCT ";

			fg_SqliteAppendSelectProjectionSql(_Appender, _Statement);
		}
		else
			_Appender += "1";

		fg_SqliteAppendSelectSourceSql(_Appender, _Statement);
		fg_SqliteAppendSelectGroupHavingSql(_Appender, _Statement);

		for (auto const &SetOperation : _Statement.m_SetOperations)
		{
			fg_SqliteAppendSetOperationType(_Appender, SetOperation.m_Type);
			fg_SqliteAppendSetOperandSql
				(
					_Appender
					, SetOperation.m_pStatement->f_Describe()
					, [&](CSqlPreparedSelectStatementDescription const &_Operand)
					{
						fg_SqliteAppendSelectExistenceProjectionSql(_Appender, _Operand, true);
					}
				)
			;
		}
	}

	NStr::CStr fg_SqliteSelectSql(CSqlPreparedSelectStatementDescription const &_Statement)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			fg_SqliteAppendSelectSql(Appender, _Statement);
		}

		return Sql;
	}

	NStr::CStr fg_SqliteSelectCountSql(CSqlPreparedSelectStatementDescription const &_Statement)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "SELECT COUNT(*) FROM (";
			fg_SqliteAppendSelectExistenceProjectionSql(Appender, _Statement);
			Appender += ") AS ";
			fg_SqliteAppendQuotedIdentifier(Appender, "malterlib_count");
		}

		return Sql;
	}

	NStr::CStr fg_SqliteSelectExistsSql(CSqlPreparedSelectStatementDescription const &_Statement)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "SELECT EXISTS(";
			fg_SqliteAppendSelectExistenceProjectionSql(Appender, _Statement);
			Appender += ")";
		}

		return Sql;
	}

	bool fg_SqliteUsesSingleConnection(NStr::CStr const &_Path)
	{
		// An empty path or :memory: gives each connection a private database. The read pool would not see the writer's rows.
		return _Path == ":memory:" || _Path.f_IsEmpty();
	}
}
