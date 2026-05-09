// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

namespace NMib::NSQL
{
	inline CSqlRowDataPointer CSqlRowMapping::f_CreateRow() const
	{
		return m_fCreateRow();
	}

	constexpr ICSqlPreparedSelectStatement::ICSqlPreparedSelectStatement(CSqlQueryID _QueryID)
		: m_QueryID(_QueryID)
	{
	}

	constexpr ICSqlPreparedInsertStatement::ICSqlPreparedInsertStatement(CSqlQueryID _QueryID)
		: m_QueryID(_QueryID)
	{
	}

	constexpr ICSqlPreparedUpdateStatement::ICSqlPreparedUpdateStatement(CSqlQueryID _QueryID)
		: m_QueryID(_QueryID)
	{
	}

	constexpr ICSqlPreparedDeleteStatement::ICSqlPreparedDeleteStatement(CSqlQueryID _QueryID)
		: m_QueryID(_QueryID)
	{
	}

	constexpr ICSqlPreparedUpsertStatement::ICSqlPreparedUpsertStatement(CSqlQueryID _QueryID)
		: m_QueryID(_QueryID)
	{
	}

	constexpr ESqlValueType CSqlParameterTypesDescription::f_GetType(umint _iParameter) const
	{
		return m_pTypes[_iParameter];
	}

	template <ESqlValueType ...tp_Types>
	constexpr CSqlQueryID TCSqlParameterTypes<tp_Types...>::fs_QueryID()
	{
		CSqlQueryID QueryID{14695981039346656037ull};
		((QueryID = NPrivate::fg_SqlMixQueryID(QueryID, tp_Types)), ...);

		return QueryID;
	}

	template <ESqlValueType ...tp_Types>
	constexpr CSqlParameterTypesDescription TCSqlParameterTypes<tp_Types...>::fs_Describe()
	{
		return
			{
				.m_QueryID = fs_QueryID()
				, .m_pTypes = mc_nTypes ? mc_Types : nullptr
				, .m_nTypes = mc_nTypes
			}
		;
	}

	template <typename t_CTable, typename t_CPredicate, typename t_COrderBy, typename t_CLimitOffset, typename t_CDistinct, typename t_CSelection, typename t_CGroupBy, typename t_CHaving>
	constexpr TCSqlPreparedSelect<t_CTable, t_CPredicate, t_COrderBy, t_CLimitOffset, t_CDistinct, t_CSelection, t_CGroupBy, t_CHaving>::TCSqlPreparedSelect
		(
			CTable const &_Table
			, CPredicate _Predicate
			, COrderBy _OrderBy
			, CLimitOffset _LimitOffset
			, CDistinct _Distinct
			, CSelection _Selection
			, CGroupBy _GroupBy
			, CHaving _Having
		)
		: ICSqlPreparedSelectStatement(NPrivate::fg_SqlPreparedSelectQueryID(_Table, _Predicate, _OrderBy, _LimitOffset, _Distinct, _Selection, _GroupBy, _Having))
		, m_Table(_Table)
		, m_Predicate(_Predicate)
		, m_OrderBy(_OrderBy)
		, m_LimitOffset(_LimitOffset)
		, m_Distinct(_Distinct)
		, m_Selection(_Selection)
		, m_GroupBy(_GroupBy)
		, m_Having(_Having)
	{
	}

	template <typename t_CTable>
	template <typename tf_CPredicate>
	consteval auto TCSqlPreparedSelectBuilder<t_CTable>::f_Where(tf_CPredicate _Predicate) const
	{
		return TCSqlPreparedSelect<CTable, tf_CPredicate>(m_Table, _Predicate);
	}

	template <typename t_CTable, typename t_CPredicate, typename t_COrderBy, typename t_CLimitOffset, typename t_CDistinct, typename t_CSelection, typename t_CGroupBy, typename t_CHaving>
	template <auto tf_pMember>
	consteval auto TCSqlPreparedSelect<t_CTable, t_CPredicate, t_COrderBy, t_CLimitOffset, t_CDistinct, t_CSelection, t_CGroupBy, t_CHaving>::f_OrderByAscending() const
	{
		return TCSqlPreparedSelect
			<
				CTable
				, CPredicate
				, typename NPrivate::TCSqlAppendOrderBy<COrderBy, TCSqlOrderByTerm<tf_pMember, false>>::CType
				, CLimitOffset
				, CDistinct
				, CSelection
				, CGroupBy
				, CHaving
			>
			(m_Table, m_Predicate, {}, m_LimitOffset, m_Distinct, m_Selection, m_GroupBy, m_Having)
		;
	}

	template <typename t_CTable, typename t_CPredicate, typename t_COrderBy, typename t_CLimitOffset, typename t_CDistinct, typename t_CSelection, typename t_CGroupBy, typename t_CHaving>
	template <auto tf_pMember>
	consteval auto TCSqlPreparedSelect<t_CTable, t_CPredicate, t_COrderBy, t_CLimitOffset, t_CDistinct, t_CSelection, t_CGroupBy, t_CHaving>::f_OrderByDescending() const
	{
		return TCSqlPreparedSelect
			<
				CTable
				, CPredicate
				, typename NPrivate::TCSqlAppendOrderBy<COrderBy, TCSqlOrderByTerm<tf_pMember, true>>::CType
				, CLimitOffset
				, CDistinct
				, CSelection
				, CGroupBy
				, CHaving
			>
			(m_Table, m_Predicate, {}, m_LimitOffset, m_Distinct, m_Selection, m_GroupBy, m_Having)
		;
	}

	template <typename t_CTable, typename t_CPredicate, typename t_COrderBy, typename t_CLimitOffset, typename t_CDistinct, typename t_CSelection, typename t_CGroupBy, typename t_CHaving>
	consteval auto TCSqlPreparedSelect<t_CTable, t_CPredicate, t_COrderBy, t_CLimitOffset, t_CDistinct, t_CSelection, t_CGroupBy, t_CHaving>::f_WithLimit() const
	{
		return TCSqlPreparedSelect<CTable, CPredicate, COrderBy, TCSqlLimitOffset<true, CLimitOffset::mc_bHasOffset>, CDistinct, CSelection, CGroupBy, CHaving>
			(
				m_Table
				, m_Predicate
				, m_OrderBy
				, {}
				, m_Distinct
				, m_Selection
				, m_GroupBy
				, m_Having
			)
		;
	}

	template <typename t_CTable, typename t_CPredicate, typename t_COrderBy, typename t_CLimitOffset, typename t_CDistinct, typename t_CSelection, typename t_CGroupBy, typename t_CHaving>
	consteval auto TCSqlPreparedSelect<t_CTable, t_CPredicate, t_COrderBy, t_CLimitOffset, t_CDistinct, t_CSelection, t_CGroupBy, t_CHaving>::f_WithOffset() const
	{
		return TCSqlPreparedSelect<CTable, CPredicate, COrderBy, TCSqlLimitOffset<CLimitOffset::mc_bHasLimit, true>, CDistinct, CSelection, CGroupBy, CHaving>
			(
				m_Table
				, m_Predicate
				, m_OrderBy
				, {}
				, m_Distinct
				, m_Selection
				, m_GroupBy
				, m_Having
			)
		;
	}

	template <typename t_CTable, typename t_CPredicate, typename t_COrderBy, typename t_CLimitOffset, typename t_CDistinct, typename t_CSelection, typename t_CGroupBy, typename t_CHaving>
	consteval auto TCSqlPreparedSelect<t_CTable, t_CPredicate, t_COrderBy, t_CLimitOffset, t_CDistinct, t_CSelection, t_CGroupBy, t_CHaving>::f_Distinct() const
	{
		return TCSqlPreparedSelect<CTable, CPredicate, COrderBy, CLimitOffset, CSqlDistinct, CSelection, CGroupBy, CHaving>
			(
				m_Table
				, m_Predicate
				, m_OrderBy
				, m_LimitOffset
				, {}
				, m_Selection
				, m_GroupBy
				, m_Having
			)
		;
	}

	template <typename t_CTable, typename t_CPredicate, typename t_COrderBy, typename t_CLimitOffset, typename t_CDistinct, typename t_CSelection, typename t_CGroupBy, typename t_CHaving>
	template <auto ...tfp_pMembers>
	consteval auto TCSqlPreparedSelect<t_CTable, t_CPredicate, t_COrderBy, t_CLimitOffset, t_CDistinct, t_CSelection, t_CGroupBy, t_CHaving>::f_Select() const
	{
		return TCSqlPreparedSelect<CTable, CPredicate, COrderBy, CLimitOffset, CDistinct, TCSqlSelectedColumns<tfp_pMembers...>, CGroupBy, CHaving>
			(
				m_Table
				, m_Predicate
				, m_OrderBy
				, m_LimitOffset
				, m_Distinct
				, {}
				, m_GroupBy
				, m_Having
			)
		;
	}

	template <typename t_CTable, typename t_CPredicate, typename t_COrderBy, typename t_CLimitOffset, typename t_CDistinct, typename t_CSelection, typename t_CGroupBy, typename t_CHaving>
	template <typename ...tfp_CExpressions>
	consteval auto TCSqlPreparedSelect<t_CTable, t_CPredicate, t_COrderBy, t_CLimitOffset, t_CDistinct, t_CSelection, t_CGroupBy, t_CHaving>::f_Select
		(
			tfp_CExpressions ...p_Expressions
		)
		const
		requires (gc_bSqlExpressionsConsistentAliasing<tfp_CExpressions...>)
	{
		return TCSqlPreparedSelect<CTable, CPredicate, COrderBy, CLimitOffset, CDistinct, TCSqlSelectedExpressions<tfp_CExpressions...>, CGroupBy, CHaving>
			(
				m_Table
				, m_Predicate
				, m_OrderBy
				, m_LimitOffset
				, m_Distinct
				, {}
				, m_GroupBy
				, m_Having
			)
		;
	}

	template <typename t_CTable, typename t_CPredicate, typename t_COrderBy, typename t_CLimitOffset, typename t_CDistinct, typename t_CSelection, typename t_CGroupBy, typename t_CHaving>
	template <auto ...tfp_pMembers>
	consteval auto TCSqlPreparedSelect<t_CTable, t_CPredicate, t_COrderBy, t_CLimitOffset, t_CDistinct, t_CSelection, t_CGroupBy, t_CHaving>::f_GroupBy() const
	{
		return TCSqlPreparedSelect<CTable, CPredicate, COrderBy, CLimitOffset, CDistinct, CSelection, TCSqlGroupBy<tfp_pMembers...>, CHaving>
			(
				m_Table
				, m_Predicate
				, m_OrderBy
				, m_LimitOffset
				, m_Distinct
				, m_Selection
				, {}
				, m_Having
			)
		;
	}

	template <typename t_CTable, typename t_CPredicate, typename t_COrderBy, typename t_CLimitOffset, typename t_CDistinct, typename t_CSelection, typename t_CGroupBy, typename t_CHaving>
	template <typename tf_CHaving>
	consteval auto TCSqlPreparedSelect<t_CTable, t_CPredicate, t_COrderBy, t_CLimitOffset, t_CDistinct, t_CSelection, t_CGroupBy, t_CHaving>::f_Having(tf_CHaving _Having) const
	{
		return TCSqlPreparedSelect<CTable, CPredicate, COrderBy, CLimitOffset, CDistinct, CSelection, CGroupBy, tf_CHaving>
			(
				m_Table
				, m_Predicate
				, m_OrderBy
				, m_LimitOffset
				, m_Distinct
				, m_Selection
				, m_GroupBy
				, _Having
			)
		;
	}

	template <typename tf_CTable>
	consteval auto fg_SqlPreparedSelect(tf_CTable const &_Table)
	{
		return TCSqlPreparedSelectBuilder<NTraits::TCRemoveReferenceAndQualifiers<tf_CTable>>{.m_Table = _Table};
	}

	template <auto tf_pLeftMember, auto tf_pRightMember>
	consteval auto fg_SqlJoinOnEq()
	{
		return TCSqlJoinOnEqual<tf_pLeftMember, tf_pRightMember>{};
	}

	template <auto tf_pLeftMember, auto tf_pRightMember>
	consteval auto fg_SqlJoinOnNe()
	{
		return TCSqlJoinOnCompare<tf_pLeftMember, tf_pRightMember, ESqlPredicateType::mc_NotEqualParameter>{};
	}

	template <auto tf_pLeftMember, auto tf_pRightMember>
	consteval auto fg_SqlJoinOnLt()
	{
		return TCSqlJoinOnCompare<tf_pLeftMember, tf_pRightMember, ESqlPredicateType::mc_LessParameter>{};
	}

	template <auto tf_pLeftMember, auto tf_pRightMember>
	consteval auto fg_SqlJoinOnLe()
	{
		return TCSqlJoinOnCompare<tf_pLeftMember, tf_pRightMember, ESqlPredicateType::mc_LessEqualParameter>{};
	}

	template <auto tf_pLeftMember, auto tf_pRightMember>
	consteval auto fg_SqlJoinOnGt()
	{
		return TCSqlJoinOnCompare<tf_pLeftMember, tf_pRightMember, ESqlPredicateType::mc_GreaterParameter>{};
	}

	template <auto tf_pLeftMember, auto tf_pRightMember>
	consteval auto fg_SqlJoinOnGe()
	{
		return TCSqlJoinOnCompare<tf_pLeftMember, tf_pRightMember, ESqlPredicateType::mc_GreaterEqualParameter>{};
	}

	template <typename ...tfp_CPredicates>
	consteval auto fg_SqlJoinOnAll(tfp_CPredicates ...p_Predicates)
	{
		return TCSqlJoinOnAll<tfp_CPredicates...>{};
	}

	template <typename t_CLeftTable, typename t_CRightTable, typename t_CJoinOn, ESqlJoinType t_JoinType>
	constexpr TCSqlPreparedJoinSelect<t_CLeftTable, t_CRightTable, t_CJoinOn, t_JoinType>::TCSqlPreparedJoinSelect
		(
			CLeftTable const &_LeftTable
			, CRightTable const &_RightTable
			, CJoinOn _JoinOn
		)
		: ICSqlPreparedSelectStatement(NPrivate::fg_SqlPreparedJoinSelectQueryID<t_JoinType>(_LeftTable, _RightTable, _JoinOn))
		, m_LeftTable(_LeftTable)
		, m_RightTable(_RightTable)
		, m_JoinOn(_JoinOn)
	{
	}

	template <typename t_CLeftTable, typename t_CRightTable, typename t_CJoinOn, ESqlJoinType t_JoinType>
	template <typename tf_CNextTable, typename tf_CJoinOn>
	consteval auto TCSqlPreparedJoinSelect<t_CLeftTable, t_CRightTable, t_CJoinOn, t_JoinType>::f_InnerJoin(tf_CNextTable const &_NextTable, tf_CJoinOn _JoinOn) const
	{
		return TCSqlPreparedJoinNSelect
			<
				TCSqlJoinedTables<CLeftTable, CRightTable, NTraits::TCRemoveReferenceAndQualifiers<tf_CNextTable>>
				, TCSqlJoinTerms<TCSqlJoinTerm<CRightTable, CJoinOn, t_JoinType>, TCSqlJoinTerm<NTraits::TCRemoveReferenceAndQualifiers<tf_CNextTable>, tf_CJoinOn, ESqlJoinType::mc_Inner>>
			>
			(m_LeftTable, m_RightTable, _NextTable, m_JoinOn, _JoinOn)
		;
	}

	template <typename t_CLeftTable, typename t_CRightTable, typename t_CJoinOn, ESqlJoinType t_JoinType>
	template <typename tf_CNextTable, typename tf_CJoinOn>
	consteval auto TCSqlPreparedJoinSelect<t_CLeftTable, t_CRightTable, t_CJoinOn, t_JoinType>::f_LeftJoin(tf_CNextTable const &_NextTable, tf_CJoinOn _JoinOn) const
	{
		static_assert
			(
				NPrivate::fg_SqlTableMembersAllNullable<NTraits::TCRemoveReferenceAndQualifiers<tf_CNextTable>>()
				, "Every column on the right of a LEFT JOIN must use TCOptional because a missing match produces NULL"
			)
		;
		return TCSqlPreparedJoinNSelect
			<
				TCSqlJoinedTables<CLeftTable, CRightTable, NTraits::TCRemoveReferenceAndQualifiers<tf_CNextTable>>
				, TCSqlJoinTerms<TCSqlJoinTerm<CRightTable, CJoinOn, t_JoinType>, TCSqlJoinTerm<NTraits::TCRemoveReferenceAndQualifiers<tf_CNextTable>, tf_CJoinOn, ESqlJoinType::mc_Left>>
			>
			(m_LeftTable, m_RightTable, _NextTable, m_JoinOn, _JoinOn)
		;
	}

	template <typename ...tp_CTables, typename ...tp_CTerms>
	constexpr TCSqlPreparedJoinNSelect<TCSqlJoinedTables<tp_CTables...>, TCSqlJoinTerms<tp_CTerms...>>::TCSqlPreparedJoinNSelect
		(
			tp_CTables const & ...p_Tables
			, typename tp_CTerms::CJoinOn ...p_JoinOns
		)
		: ICSqlPreparedSelectStatement(NPrivate::fg_SqlPreparedJoinNSelectQueryID(TCSqlJoinTerms<tp_CTerms...>{}, p_Tables...))
		, m_Tables(p_Tables...)
		, m_JoinOns(p_JoinOns...)
	{
	}

	template <typename ...tp_CTables, typename ...tp_CTerms>
	template <typename tf_CNextTable, typename tf_CJoinOn>
	consteval auto TCSqlPreparedJoinNSelect<TCSqlJoinedTables<tp_CTables...>, TCSqlJoinTerms<tp_CTerms...>>::f_InnerJoin(tf_CNextTable const &_NextTable, tf_CJoinOn _JoinOn) const
	{
		return NPrivate::fg_SqlAppendPreparedJoin<ESqlJoinType::mc_Inner>(*this, _NextTable, _JoinOn);
	}

	template <typename ...tp_CTables, typename ...tp_CTerms>
	template <typename tf_CNextTable, typename tf_CJoinOn>
	consteval auto TCSqlPreparedJoinNSelect<TCSqlJoinedTables<tp_CTables...>, TCSqlJoinTerms<tp_CTerms...>>::f_LeftJoin(tf_CNextTable const &_NextTable, tf_CJoinOn _JoinOn) const
	{
		static_assert
			(
				NPrivate::fg_SqlTableMembersAllNullable<NTraits::TCRemoveReferenceAndQualifiers<tf_CNextTable>>()
				, "Every column on the right of a LEFT JOIN must use TCOptional because a missing match produces NULL"
			)
		;
		return NPrivate::fg_SqlAppendPreparedJoin<ESqlJoinType::mc_Left>(*this, _NextTable, _JoinOn);
	}

	template
	<
		typename t_CLeftTable
		, typename t_CMiddleTable
		, typename t_CRightTable
		, typename t_CFirstJoinOn
		, typename t_CSecondJoinOn
		, ESqlJoinType t_FirstJoinType
		, ESqlJoinType t_SecondJoinType
	>
	constexpr TCSqlPreparedJoin3Select<t_CLeftTable, t_CMiddleTable, t_CRightTable, t_CFirstJoinOn, t_CSecondJoinOn, t_FirstJoinType, t_SecondJoinType>::TCSqlPreparedJoin3Select
		(
			CLeftTable const &_LeftTable
			, CMiddleTable const &_MiddleTable
			, CRightTable const &_RightTable
			, CFirstJoinOn _FirstJoinOn
			, CSecondJoinOn _SecondJoinOn
		)
		: ICSqlPreparedSelectStatement(NPrivate::fg_SqlPreparedJoin3SelectQueryID<t_FirstJoinType, t_SecondJoinType>(_LeftTable, _MiddleTable, _RightTable, _FirstJoinOn, _SecondJoinOn))
		, m_LeftTable(_LeftTable)
		, m_MiddleTable(_MiddleTable)
		, m_RightTable(_RightTable)
		, m_FirstJoinOn(_FirstJoinOn)
		, m_SecondJoinOn(_SecondJoinOn)
	{
	}

	template <typename tf_CLeftTable, typename tf_CRightTable, typename tf_CJoinOn>
	consteval auto fg_SqlPreparedInnerJoin(tf_CLeftTable const &_LeftTable, tf_CRightTable const &_RightTable, tf_CJoinOn _JoinOn)
	{
		return TCSqlPreparedJoinSelect<NTraits::TCRemoveReferenceAndQualifiers<tf_CLeftTable>, NTraits::TCRemoveReferenceAndQualifiers<tf_CRightTable>, tf_CJoinOn, ESqlJoinType::mc_Inner>
			(
				_LeftTable
				, _RightTable
				, _JoinOn
			)
		;
	}

	// Use optional members for the right table. A default value could also occur in a matching row, so it cannot stand for NULL.
	template <typename tf_CLeftTable, typename tf_CRightTable, typename tf_CJoinOn>
	consteval auto fg_SqlPreparedLeftJoin(tf_CLeftTable const &_LeftTable, tf_CRightTable const &_RightTable, tf_CJoinOn _JoinOn)
	{
		static_assert
			(
				NPrivate::fg_SqlTableMembersAllNullable<NTraits::TCRemoveReferenceAndQualifiers<tf_CRightTable>>()
				, "Every column on the right of a LEFT JOIN must use TCOptional because a missing match produces NULL"
			)
		;
		return TCSqlPreparedJoinSelect<NTraits::TCRemoveReferenceAndQualifiers<tf_CLeftTable>, NTraits::TCRemoveReferenceAndQualifiers<tf_CRightTable>, tf_CJoinOn, ESqlJoinType::mc_Left>
			(
				_LeftTable
				, _RightTable
				, _JoinOn
			)
		;
	}

	template <auto &t_LeftSelect, auto &t_RightSelect, ESqlSetOperationType t_Type>
	constexpr TCSqlPreparedSetSelect<t_LeftSelect, t_RightSelect, t_Type>::TCSqlPreparedSetSelect()
		: ICSqlPreparedSelectStatement(NPrivate::fg_SqlPreparedSetSelectQueryID<t_LeftSelect, t_RightSelect, t_Type>())
	{
	}

	template <auto &t_LeftSelect, auto &t_RightSelect, ESqlSetOperationType t_Type>
	CSqlPreparedSelectStatementDescription TCSqlPreparedSetSelect<t_LeftSelect, t_RightSelect, t_Type>::f_Describe() const
	{
		CSqlPreparedSelectStatementDescription Description = t_LeftSelect.f_Describe();

		// The mapper decodes both operands with the left operand's field offsets and types.
		CSqlPreparedSelectStatementDescription RightDescription = t_RightSelect.f_Describe();
		auto const &LeftFields = Description.m_RowMapping.m_Fields;
		auto const &RightFields = RightDescription.m_RowMapping.m_Fields;
		bool bSameMapping = LeftFields.f_GetLen() == RightFields.f_GetLen();
		for (umint iField = 0; bSameMapping && iField < LeftFields.f_GetLen(); ++iField)
			bSameMapping = LeftFields[iField].m_Offset == RightFields[iField].m_Offset && LeftFields[iField].m_ValueType == RightFields[iField].m_ValueType;

		if (!bSameMapping)
			DMibErrorDatabase("SQL set operation operands must select the same columns into the same row members");

		Description.m_QueryID = m_QueryID;
		Description.m_SetOperations.f_InsertLast({.m_Type = t_Type, .m_pStatement = &t_RightSelect});

		return Description;
	}

	template <auto &tf_LeftSelect, auto &tf_RightSelect>
	consteval auto fg_SqlUnion()
	{
		return TCSqlPreparedSetSelect<tf_LeftSelect, tf_RightSelect, ESqlSetOperationType::mc_Union>{};
	}

	template <auto &tf_LeftSelect, auto &tf_RightSelect>
	consteval auto fg_SqlUnionAll()
	{
		return TCSqlPreparedSetSelect<tf_LeftSelect, tf_RightSelect, ESqlSetOperationType::mc_UnionAll>{};
	}

	template <auto &tf_LeftSelect, auto &tf_RightSelect>
	consteval auto fg_SqlIntersect()
	{
		return TCSqlPreparedSetSelect<tf_LeftSelect, tf_RightSelect, ESqlSetOperationType::mc_Intersect>{};
	}

	template <auto &tf_LeftSelect, auto &tf_RightSelect>
	consteval auto fg_SqlExcept()
	{
		return TCSqlPreparedSetSelect<tf_LeftSelect, tf_RightSelect, ESqlSetOperationType::mc_Except>{};
	}

	template <typename t_CTable, auto ...tp_pMembers>
	constexpr TCSqlPreparedInsert<t_CTable, tp_pMembers...>::TCSqlPreparedInsert(CTable const &_Table)
		: ICSqlPreparedInsertStatement(NPrivate::fg_SqlPreparedInsertQueryID<tp_pMembers...>(_Table))
		, m_Table(_Table)
	{
	}

	template <typename t_CTable, auto ...tp_pMembers>
	template <auto ...tfp_pMembers>
	consteval auto TCSqlPreparedInsert<t_CTable, tp_pMembers...>::f_Columns() const
	{
		return TCSqlPreparedInsert<CTable, tfp_pMembers...>(m_Table);
	}

	template <typename tf_CTable>
	consteval auto fg_SqlPreparedInsert(tf_CTable const &_Table)
	{
		return TCSqlPreparedInsert<NTraits::TCRemoveReferenceAndQualifiers<tf_CTable>>(_Table);
	}

	template <typename t_CTable, typename t_CPredicate, typename t_CSet>
	constexpr TCSqlPreparedUpdate<t_CTable, t_CPredicate, t_CSet>::TCSqlPreparedUpdate(CTable const &_Table, CPredicate _Predicate, CSet _Set)
		: ICSqlPreparedUpdateStatement(NPrivate::fg_SqlPreparedUpdateQueryID(_Table, _Predicate, _Set))
		, m_Table(_Table)
		, m_Predicate(_Predicate)
		, m_Set(_Set)
	{
	}

	template <typename t_CTable, typename t_CPredicate>
	template <auto ...tfp_pMembers>
	consteval auto TCSqlPreparedUpdateSetBuilder<t_CTable, t_CPredicate>::f_Set() const
		requires (sizeof...(tfp_pMembers) > 0)
	{
		return TCSqlPreparedUpdate<CTable, CPredicate, TCSqlSelectedColumns<tfp_pMembers...>>(m_Table, m_Predicate, {});
	}

	template <typename t_CTable>
	template <typename tf_CPredicate>
	consteval auto TCSqlPreparedUpdateBuilder<t_CTable>::f_Where(tf_CPredicate _Predicate) const
	{
		return TCSqlPreparedUpdateSetBuilder<CTable, tf_CPredicate>{.m_Table = m_Table, .m_Predicate = _Predicate};
	}

	template <typename t_CTable>
	consteval auto TCSqlPreparedUpdateBuilder<t_CTable>::f_AllRows() const
	{
		return TCSqlPreparedUpdateSetBuilder<CTable, CSqlAllRowsPredicate>{.m_Table = m_Table, .m_Predicate = {}};
	}

	template <typename tf_CTable>
	consteval auto fg_SqlPreparedUpdate(tf_CTable const &_Table)
	{
		return TCSqlPreparedUpdateBuilder<NTraits::TCRemoveReferenceAndQualifiers<tf_CTable>>{.m_Table = _Table};
	}

	template <typename t_CTable, typename t_CPredicate>
	constexpr TCSqlPreparedDelete<t_CTable, t_CPredicate>::TCSqlPreparedDelete(CTable const &_Table, CPredicate _Predicate)
		: ICSqlPreparedDeleteStatement(NPrivate::fg_SqlPreparedDeleteQueryID(_Table, _Predicate))
		, m_Table(_Table)
		, m_Predicate(_Predicate)
	{
	}

	template <typename t_CTable>
	template <typename tf_CPredicate>
	consteval auto TCSqlPreparedDeleteBuilder<t_CTable>::f_Where(tf_CPredicate _Predicate) const
	{
		return TCSqlPreparedDelete<CTable, tf_CPredicate>(m_Table, _Predicate);
	}

	template <typename t_CTable>
	consteval auto TCSqlPreparedDeleteBuilder<t_CTable>::f_AllRows() const
	{
		return TCSqlPreparedDelete<CTable, CSqlAllRowsPredicate>(m_Table, {});
	}

	template <typename tf_CTable>
	consteval auto fg_SqlPreparedDelete(tf_CTable const &_Table)
	{
		return TCSqlPreparedDeleteBuilder<NTraits::TCRemoveReferenceAndQualifiers<tf_CTable>>{.m_Table = _Table};
	}

	template <typename t_CTable, typename t_CConflict, typename t_CUpdate>
	constexpr TCSqlPreparedUpsert<t_CTable, t_CConflict, t_CUpdate>::TCSqlPreparedUpsert(CTable const &_Table, CConflict _Conflict, CUpdate _Update)
		: ICSqlPreparedUpsertStatement(NPrivate::fg_SqlPreparedUpsertQueryID(_Table, _Conflict, _Update))
		, m_Table(_Table)
		, m_Conflict(_Conflict)
		, m_Update(_Update)
	{
	}

	template <typename t_CTable, typename t_CConflict>
	template <auto ...tfp_pMembers>
	consteval auto TCSqlPreparedUpsertUpdateBuilder<t_CTable, t_CConflict>::f_Update() const
		requires (sizeof...(tfp_pMembers) > 0)
	{
		return TCSqlPreparedUpsert<CTable, CConflict, TCSqlSelectedColumns<tfp_pMembers...>>(m_Table, m_Conflict, {});
	}

	template <typename t_CTable>
	template <auto ...tfp_pMembers>
	consteval auto TCSqlPreparedUpsertBuilder<t_CTable>::f_OnConflict() const
		requires (sizeof...(tfp_pMembers) > 0)
	{
		return TCSqlPreparedUpsertUpdateBuilder<CTable, TCSqlSelectedColumns<tfp_pMembers...>>{.m_Table = m_Table, .m_Conflict = {}};
	}

	template <typename tf_CTable>
	consteval auto fg_SqlPreparedUpsert(tf_CTable const &_Table)
	{
		return TCSqlPreparedUpsertBuilder<NTraits::TCRemoveReferenceAndQualifiers<tf_CTable>>{.m_Table = _Table};
	}

	template <typename t_CTable, typename t_CPredicate, typename t_COrderBy, typename t_CLimitOffset, typename t_CDistinct, typename t_CSelection, typename t_CGroupBy, typename t_CHaving>
	CSqlPreparedSelectStatementDescription TCSqlPreparedSelect<t_CTable, t_CPredicate, t_COrderBy, t_CLimitOffset, t_CDistinct, t_CSelection, t_CGroupBy, t_CHaving>::f_Describe() const
	{
		CSqlPreparedSelectStatementDescription Description;
		Description.m_QueryID = m_QueryID;
		Description.m_TableName = m_Table.f_Name();
		Description.m_bDistinct = CDistinct::mc_bDistinct;
		Description.m_Predicate = NPrivate::fg_SqlPredicateDescription(m_Table, m_Predicate);
		NPrivate::fg_SqlAppendGroupBy(Description, m_Table, m_GroupBy);
		// The static WHERE parameter count omits subquery parameters. Use the described count so HAVING starts after the last WHERE placeholder.
		NPrivate::fg_SqlApplyHaving(Description, m_Table, m_Having, Description.m_Predicate.m_nParameters);
		NPrivate::fg_SqlAppendOrderBy(Description, m_Table, m_OrderBy);
		NPrivate::fg_SqlApplyLimitOffset<CLimitOffset>(Description);
		NPrivate::fg_SqlApplySelectColumns(Description, m_Table, m_Selection);

		return Description;
	}

	template <typename t_CLeftTable, typename t_CRightTable, typename t_CJoinOn, ESqlJoinType t_JoinType>
	CSqlPreparedSelectStatementDescription TCSqlPreparedJoinSelect<t_CLeftTable, t_CRightTable, t_CJoinOn, t_JoinType>::f_Describe() const
	{
		CSqlPreparedSelectStatementDescription Description;
		Description.m_QueryID = m_QueryID;
		Description.m_TableName = m_LeftTable.f_Name();
		Description.m_Predicate = NPrivate::fg_SqlPredicateDescription(m_LeftTable, CSqlAllRowsPredicate{});
		NPrivate::fg_SqlApplyJoinedRowColumns<CRow>(Description, m_LeftTable, m_RightTable);
		NPrivate::fg_SqlApplyJoinOn(Description, m_LeftTable, m_RightTable, m_JoinOn, t_JoinType);

		return Description;
	}

	template
	<
		typename t_CLeftTable
		, typename t_CMiddleTable
		, typename t_CRightTable
		, typename t_CFirstJoinOn
		, typename t_CSecondJoinOn
		, ESqlJoinType t_FirstJoinType
		, ESqlJoinType t_SecondJoinType
	>
	auto TCSqlPreparedJoin3Select<t_CLeftTable, t_CMiddleTable, t_CRightTable, t_CFirstJoinOn, t_CSecondJoinOn, t_FirstJoinType, t_SecondJoinType>::f_Describe() const
		-> CSqlPreparedSelectStatementDescription
	{
		CSqlPreparedSelectStatementDescription Description;
		Description.m_QueryID = m_QueryID;
		Description.m_TableName = m_LeftTable.f_Name();
		Description.m_Predicate = NPrivate::fg_SqlPredicateDescription(m_LeftTable, CSqlAllRowsPredicate{});
		NPrivate::fg_SqlApplyJoinedRowColumns<CRow>(Description, m_LeftTable, m_MiddleTable, m_RightTable);
		NPrivate::fg_SqlApplyJoinOn(Description, m_LeftTable, m_MiddleTable, m_FirstJoinOn, t_FirstJoinType);
		NPrivate::fg_SqlApplyJoinOn(Description, m_LeftTable, m_MiddleTable, m_RightTable, m_SecondJoinOn, t_SecondJoinType);

		return Description;
	}

	template <typename ...tp_CTables, typename ...tp_CTerms>
	CSqlPreparedSelectStatementDescription TCSqlPreparedJoinNSelect<TCSqlJoinedTables<tp_CTables...>, TCSqlJoinTerms<tp_CTerms...>>::f_Describe() const
	{
		CSqlPreparedSelectStatementDescription Description;
		Description.m_QueryID = m_QueryID;
		Description.m_TableName = fg_Get<0>(m_Tables).f_Name();
		Description.m_Predicate = NPrivate::fg_SqlPredicateDescription(fg_Get<0>(m_Tables), CSqlAllRowsPredicate{});
		NPrivate::fg_SqlApplyJoinedRowColumns<CRow>(Description, m_Tables);
		NPrivate::fg_SqlApplyJoinTerms<CTerms>(Description, m_Tables, m_JoinOns);

		return Description;
	}

	template <typename t_CTable, auto ...tp_pMembers>
	CSqlPreparedInsertStatementDescription TCSqlPreparedInsert<t_CTable, tp_pMembers...>::f_Describe() const
	{
		CSqlPreparedInsertStatementDescription Description;
		Description.m_QueryID = m_QueryID;
		Description.m_TableName = m_Table.f_Name();

		if constexpr (sizeof...(tp_pMembers) != 0)
		{
			// Positional binding requires the placeholder and value lists to follow the same member order.
			(
				[&]
				{
					using CMember = typename NPrivate::TCSqlMemberPointerTraits<tp_pMembers>::CMember;
					Description.m_InsertColumns.f_InsertLast(NPrivate::fg_SqlColumnNameForMember(m_Table, tp_pMembers));
					Description.m_InsertColumnTypes.f_InsertLast(NPrivate::TCSqlValueType<CMember>::mc_Type);
				}
				()
				, ...
			);
		}
		else
		{
			m_Table.f_ForEachColumn
				(
					[&](auto const & ...p_Columns)
					{
						(
							[&]
							{
								if (!NPrivate::fg_SqlPreparedInsertColumnIsSelected<decltype(p_Columns)>(p_Columns))
									return;

								Description.m_InsertColumns.f_InsertLast(p_Columns.f_Name());
								Description.m_InsertColumnTypes.f_InsertLast(NPrivate::TCSqlValueType<typename NTraits::TCDecay<decltype(p_Columns)>::CMember>::mc_Type);
							}
							()
							, ...
						);
					}
				)
			;
		}

		return Description;
	}

	template <typename t_CTable, typename t_CPredicate, typename t_CSet>
	CSqlPreparedUpdateStatementDescription TCSqlPreparedUpdate<t_CTable, t_CPredicate, t_CSet>::f_Describe() const
	{
		CSqlPreparedUpdateStatementDescription Description;
		Description.m_QueryID = m_QueryID;
		Description.m_TableName = m_Table.f_Name();
		Description.m_Predicate = NPrivate::fg_SqlPredicateDescription(m_Table, m_Predicate);
		NPrivate::fg_SqlApplyUpdateColumns(Description, m_Table, m_Set);

		return Description;
	}

	template <typename t_CTable, typename t_CPredicate>
	CSqlPreparedDeleteStatementDescription TCSqlPreparedDelete<t_CTable, t_CPredicate>::f_Describe() const
	{
		CSqlPreparedDeleteStatementDescription Description;
		Description.m_QueryID = m_QueryID;
		Description.m_TableName = m_Table.f_Name();
		Description.m_Predicate = NPrivate::fg_SqlPredicateDescription(m_Table, m_Predicate);

		return Description;
	}

	template <typename t_CTable, typename t_CConflict, typename t_CUpdate>
	CSqlPreparedUpsertStatementDescription TCSqlPreparedUpsert<t_CTable, t_CConflict, t_CUpdate>::f_Describe() const
	{
		CSqlPreparedUpsertStatementDescription Description;
		Description.m_QueryID = m_QueryID;
		Description.m_TableName = m_Table.f_Name();
		NPrivate::fg_SqlApplyImplicitInsertColumns(Description, m_Table);
		NPrivate::fg_SqlApplyUpsertConflictColumns(Description, m_Table, m_Conflict);
		NPrivate::fg_SqlApplyUpsertUpdateColumns(Description, m_Table, m_Update);

		return Description;
	}
}
