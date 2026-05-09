// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

namespace NMib::NSQL
{
	// A backend function can name an aggregate.
	inline bool fg_SqlSelectExpressionCanBeAggregate(ESqlSelectExpressionType _Type)
	{
		switch (_Type)
		{
		case ESqlSelectExpressionType::mc_Count:
		case ESqlSelectExpressionType::mc_Sum:
		case ESqlSelectExpressionType::mc_Avg:
		case ESqlSelectExpressionType::mc_Min:
		case ESqlSelectExpressionType::mc_Max:
		case ESqlSelectExpressionType::mc_BackendFunction:
			return true;
		default: return false;
		}
	}

	inline bool fg_SqlSelectCanBeUngroupedAggregate(CSqlPreparedSelectStatementDescription const &_Statement)
	{
		// Replacing an ungrouped aggregate projection with SELECT 1 would lose the group that the aggregate forms even on empty input.
		if (!_Statement.m_GroupBy.f_IsEmpty())
			return false;

		for (auto const &Expression : _Statement.m_SelectExpressions)
		{
			if (fg_SqlSelectExpressionCanBeAggregate(Expression.m_Type))
				return true;
		}

		return false;
	}

	template <auto tf_pMember>
	consteval auto fg_SqlParamEq()
	{
		return TCSqlParameterPredicate<tf_pMember, ESqlPredicateType::mc_EqualParameter>{};
	}

	template <auto tf_pMember>
	consteval auto fg_SqlParamNe()
	{
		return TCSqlParameterPredicate<tf_pMember, ESqlPredicateType::mc_NotEqualParameter>{};
	}

	template <auto tf_pMember>
	consteval auto fg_SqlParamLt()
	{
		return TCSqlParameterPredicate<tf_pMember, ESqlPredicateType::mc_LessParameter>{};
	}

	template <auto tf_pMember>
	consteval auto fg_SqlParamLe()
	{
		return TCSqlParameterPredicate<tf_pMember, ESqlPredicateType::mc_LessEqualParameter>{};
	}

	template <auto tf_pMember>
	consteval auto fg_SqlParamGt()
	{
		return TCSqlParameterPredicate<tf_pMember, ESqlPredicateType::mc_GreaterParameter>{};
	}

	template <auto tf_pMember>
	consteval auto fg_SqlParamGe()
	{
		return TCSqlParameterPredicate<tf_pMember, ESqlPredicateType::mc_GreaterEqualParameter>{};
	}

	// Use % for any sequence of characters and _ for a single character. Escape literal %, _ and backslash with a backslash. Avoid an unpaired
	// trailing backslash.
	// The backend determines case sensitivity. SQLite ignores ASCII case by default.
	template <auto tf_pMember>
	consteval auto fg_SqlParamLike()
	{
		return TCSqlParameterPredicate<tf_pMember, ESqlPredicateType::mc_LikeParameter>{};
	}

	template <auto tf_pMember>
	consteval auto fg_SqlIsNull()
	{
		return TCSqlNullPredicate<tf_pMember, ESqlPredicateType::mc_IsNull>{};
	}

	template <auto tf_pMember>
	consteval auto fg_SqlIsNotNull()
	{
		return TCSqlNullPredicate<tf_pMember, ESqlPredicateType::mc_IsNotNull>{};
	}

	template <auto tf_pMember, umint tf_nParameters>
	consteval auto fg_SqlParamIn()
		requires (tf_nParameters > 0)
	{
		return TCSqlInPredicate<tf_pMember, tf_nParameters>{};
	}

	template <auto tf_pMember, auto &tf_Subquery>
	consteval auto fg_SqlInSubquery()
	{
		return TCSqlInSubqueryPredicate<tf_pMember, tf_Subquery>{};
	}

	template <auto &tf_Subquery>
	consteval auto fg_SqlExists()
	{
		return TCSqlExistsPredicate<tf_Subquery, ESqlPredicateType::mc_Exists>{};
	}

	template <auto &tf_Subquery>
	consteval auto fg_SqlNotExists()
	{
		return TCSqlExistsPredicate<tf_Subquery, ESqlPredicateType::mc_NotExists>{};
	}

	template <typename tf_CLeft, typename tf_CRight>
	consteval auto fg_SqlAnd(tf_CLeft _Left, tf_CRight _Right)
	{
		return TCSqlBinaryPredicate<tf_CLeft, tf_CRight, ESqlPredicateType::mc_And>{.m_Left = _Left, .m_Right = _Right};
	}

	template <typename tf_CLeft, typename tf_CRight>
	consteval auto fg_SqlOr(tf_CLeft _Left, tf_CRight _Right)
	{
		return TCSqlBinaryPredicate<tf_CLeft, tf_CRight, ESqlPredicateType::mc_Or>{.m_Left = _Left, .m_Right = _Right};
	}

	template <typename tf_CPredicate>
	consteval auto fg_SqlNot(tf_CPredicate _Predicate)
	{
		return TCSqlNotPredicate<tf_CPredicate>{.m_Predicate = _Predicate};
	}

	consteval auto fg_SqlCount()
	{
		return TCSqlAggregateExpression<ESqlSelectExpressionType::mc_Count>{};
	}

	template <auto tf_pMember>
	consteval auto fg_SqlColumn()
	{
		return TCSqlColumnExpression<tf_pMember>{};
	}

	template <auto tf_pResultMember, typename tf_CExpression>
	consteval auto fg_SqlAlias(tf_CExpression _Expression)
	{
		return TCSqlAliasedExpression<tf_pResultMember, tf_CExpression>{.m_Expression = _Expression};
	}

	template <auto tf_pLeftMember, auto tf_pRightMember>
	consteval auto fg_SqlAdd()
	{
		return TCSqlBinaryColumnExpression<ESqlSelectExpressionType::mc_Add, tf_pLeftMember, tf_pRightMember>{};
	}

	template <auto tf_pLeftMember, auto tf_pRightMember>
	consteval auto fg_SqlSubtract()
	{
		return TCSqlBinaryColumnExpression<ESqlSelectExpressionType::mc_Subtract, tf_pLeftMember, tf_pRightMember>{};
	}

	template <auto tf_pLeftMember, auto tf_pRightMember>
	consteval auto fg_SqlMultiply()
	{
		return TCSqlBinaryColumnExpression<ESqlSelectExpressionType::mc_Multiply, tf_pLeftMember, tf_pRightMember>{};
	}

	template <auto tf_pLeftMember, auto tf_pRightMember>
	consteval auto fg_SqlDivide()
	{
		return TCSqlBinaryColumnExpression<ESqlSelectExpressionType::mc_Divide, tf_pLeftMember, tf_pRightMember>{};
	}

	template <auto tf_pMember>
	consteval auto fg_SqlLower()
	{
		return TCSqlUnaryColumnExpression<ESqlSelectExpressionType::mc_Lower, tf_pMember>{};
	}

	template <auto tf_pMember>
	consteval auto fg_SqlUpper()
	{
		return TCSqlUnaryColumnExpression<ESqlSelectExpressionType::mc_Upper, tf_pMember>{};
	}

	template <auto tf_pMember>
	consteval auto fg_SqlLength()
	{
		return TCSqlUnaryColumnExpression<ESqlSelectExpressionType::mc_Length, tf_pMember>{};
	}

	template <auto tf_pMember>
	consteval auto fg_SqlCastFloat()
	{
		return TCSqlUnaryColumnExpression<ESqlSelectExpressionType::mc_CastFloat, tf_pMember>{};
	}

	template <auto &tf_FunctionName, auto tf_pMember>
	consteval auto fg_SqlBackendFunction()
	{
		return TCSqlBackendFunctionExpression<tf_FunctionName, tf_pMember>{};
	}

	template <auto tf_pMember>
	consteval auto fg_SqlSum()
	{
		return TCSqlAggregateExpression<ESqlSelectExpressionType::mc_Sum, tf_pMember>{};
	}

	template <auto tf_pMember>
	consteval auto fg_SqlAvg()
	{
		return TCSqlAggregateExpression<ESqlSelectExpressionType::mc_Avg, tf_pMember>{};
	}

	template <auto tf_pMember>
	consteval auto fg_SqlMin()
	{
		return TCSqlAggregateExpression<ESqlSelectExpressionType::mc_Min, tf_pMember>{};
	}

	template <auto tf_pMember>
	consteval auto fg_SqlMax()
	{
		return TCSqlAggregateExpression<ESqlSelectExpressionType::mc_Max, tf_pMember>{};
	}

	template <typename tf_CExpression>
	consteval auto fg_SqlHavingGt(tf_CExpression _Expression)
	{
		return TCSqlHavingAggregatePredicate<tf_CExpression, ESqlPredicateType::mc_GreaterParameter>{.m_Expression = _Expression};
	}

	template <typename tf_CExpression>
	consteval auto fg_SqlHavingGe(tf_CExpression _Expression)
	{
		return TCSqlHavingAggregatePredicate<tf_CExpression, ESqlPredicateType::mc_GreaterEqualParameter>{.m_Expression = _Expression};
	}

	template <typename tf_CExpression>
	consteval auto fg_SqlHavingLt(tf_CExpression _Expression)
	{
		return TCSqlHavingAggregatePredicate<tf_CExpression, ESqlPredicateType::mc_LessParameter>{.m_Expression = _Expression};
	}

	template <typename tf_CExpression>
	consteval auto fg_SqlHavingLe(tf_CExpression _Expression)
	{
		return TCSqlHavingAggregatePredicate<tf_CExpression, ESqlPredicateType::mc_LessEqualParameter>{.m_Expression = _Expression};
	}

	template <typename tf_CExpression>
	consteval auto fg_SqlHavingEq(tf_CExpression _Expression)
	{
		return TCSqlHavingAggregatePredicate<tf_CExpression, ESqlPredicateType::mc_EqualParameter>{.m_Expression = _Expression};
	}
}
