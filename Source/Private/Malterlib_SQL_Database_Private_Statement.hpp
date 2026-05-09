// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

namespace NMib::NSQL::NPrivate
{
	template <typename tf_CResult, auto ...tfp_pMembers, typename tf_CRow>
	tf_CResult fg_SqlProjectionResultFromRow(tf_CRow &&_Row)
	{
		using CResult = NTraits::TCRemoveReferenceAndQualifiers<tf_CResult>;
		using CRow = NTraits::TCRemoveReferenceAndQualifiers<tf_CRow>;

		if constexpr (NTraits::cIsSame<CResult, CRow>)
			return fg_Move(_Row);
		else
		{
			return [&]<umint ...tfp_iMembers>(NMeta::TCIndices<tfp_iMembers...> _MemberIndices)
				{
					return tf_CResult{fg_Move(fg_Get<tfp_iMembers>(_Row))...};
				}
				(NMeta::TCConsecutiveIndices<sizeof...(tfp_pMembers)>())
			;
		}
	}

	template <typename tf_CTable>
	void fg_SqlApplySelectColumns(CSqlPreparedSelectStatementDescription &_Description, tf_CTable const &_Table, CSqlAllColumns const &_Columns)
	{
		_Description.m_SelectColumns.f_Clear();
		_Description.m_QualifiedSelectColumns.f_Clear();
		_Description.m_SelectExpressions.f_Clear();
		_Description.m_RowMapping = fg_SqlRowMapping(_Table);
		_Table.f_ForEachColumn
			(
				[&](auto const & ...p_Columns)
				{
					(
						[&]
						{
							_Description.m_SelectColumns.f_InsertLast(p_Columns.f_Name());
						}
						()
						, ...
					);
				}
			)
		;
	}

	template <typename tf_CTable, typename ...tfp_CExpressions>
	void fg_SqlApplySelectColumns(CSqlPreparedSelectStatementDescription &_Description, tf_CTable const &_Table, TCSqlSelectedExpressions<tfp_CExpressions...> const &_Selection)
	{
		using CRow = typename TCSqlSelectedExpressions<tfp_CExpressions...>::CRow;

		fg_SqlApplyAggregateExpressions<CRow, tf_CTable, tfp_CExpressions...>(_Description, _Table, _Selection, NMeta::TCConsecutiveIndices<sizeof...(tfp_CExpressions)>());
	}

	template <typename tf_CTable, auto ...tfp_pMembers>
	void fg_SqlApplySelectColumns(CSqlPreparedSelectStatementDescription &_Description, tf_CTable const &_Table, TCSqlSelectedColumns<tfp_pMembers...> const &_Columns)
	{
		using CRow = typename TCSqlSelectedColumns<tfp_pMembers...>::CRow;

		fg_SqlApplyProjectionColumns<CRow, tf_CTable, tfp_pMembers...>(_Description, _Table, NMeta::TCConsecutiveIndices<sizeof...(tfp_pMembers)>());
	}

	template <typename tf_CTable, typename tf_CMember>
	NStr::CStr fg_SqlColumnNameForMember(tf_CTable const &_Table, tf_CMember tf_CTable::CRow:: *_pMember);

	template <typename tf_CTable, typename tf_CMember>
	void fg_SqlAppendUpdateColumn(CSqlPreparedUpdateStatementDescription &_Description, tf_CTable const &_Table, tf_CMember tf_CTable::CRow:: *_pMember)
	{
		_Table.f_ForEachColumn
			(
				[&](auto const & ...p_Columns)
				{
					(
						[&]
						{
							if constexpr (requires { p_Columns.m_pMember == _pMember; })
							{
								if (p_Columns.m_pMember == _pMember)
								{
									using CColumn = NTraits::TCDecay<decltype(p_Columns)>;
									using CStoredMember = typename CColumn::CStoredMember;

									_Description.m_UpdateColumns.f_InsertLast(p_Columns.f_Name());
									_Description.m_UpdateColumnTypes.f_InsertLast(TCSqlValueType<CStoredMember>::mc_Type);
								}
							}
						}
						()
						, ...
					);
				}
			)
		;
	}

	template <typename tf_CTable, auto ...tfp_pMembers>
	void fg_SqlApplyUpdateColumns(CSqlPreparedUpdateStatementDescription &_Description, tf_CTable const &_Table, TCSqlSelectedColumns<tfp_pMembers...> const &_Columns)
	{
		(fg_SqlAppendUpdateColumn(_Description, _Table, tfp_pMembers), ...);
	}

	template <typename tf_CDescription, typename tf_CTable>
	void fg_SqlApplyImplicitInsertColumns(tf_CDescription &_Description, tf_CTable const &_Table)
	{
		_Table.f_ForEachColumn
			(
				[&](auto const & ...p_Columns)
				{
					(
						[&]
						{
							if (!fg_SqlPreparedInsertColumnIsImplicitlySelected(p_Columns))
								return;

							using CColumn = NTraits::TCDecay<decltype(p_Columns)>;
							using CStoredMember = typename CColumn::CStoredMember;

							_Description.m_InsertColumns.f_InsertLast(p_Columns.f_Name());
							_Description.m_InsertColumnTypes.f_InsertLast(TCSqlValueType<CStoredMember>::mc_Type);
						}
						()
						, ...
					);
				}
			)
		;
	}

	template <typename tf_CTable, typename tf_CMember>
	void fg_SqlAppendColumnNameForMember(NContainer::TCVector<NStr::CStr> &_ColumnNames, tf_CTable const &_Table, tf_CMember tf_CTable::CRow:: *_pMember)
	{
		_ColumnNames.f_InsertLast(fg_SqlColumnNameForMember(_Table, _pMember));
	}

	template <typename tf_CTable, auto ...tfp_pMembers>
	void fg_SqlApplyUpsertConflictColumns(CSqlPreparedUpsertStatementDescription &_Description, tf_CTable const &_Table, TCSqlSelectedColumns<tfp_pMembers...> const &_Columns)
	{
		(fg_SqlAppendColumnNameForMember(_Description.m_ConflictColumns, _Table, tfp_pMembers), ...);
	}

	template <typename tf_CTable, auto ...tfp_pMembers>
	void fg_SqlApplyUpsertUpdateColumns(CSqlPreparedUpsertStatementDescription &_Description, tf_CTable const &_Table, TCSqlSelectedColumns<tfp_pMembers...> const &_Columns)
	{
		(fg_SqlAppendColumnNameForMember(_Description.m_UpdateColumns, _Table, tfp_pMembers), ...);
	}

	template <typename tf_CTable, typename tf_CMember>
	NStr::CStr fg_SqlColumnNameForMember(tf_CTable const &_Table, tf_CMember tf_CTable::CRow:: *_pMember)
	{
		NStr::CStr ColumnName;
		_Table.f_ForEachColumn
			(
				[&](auto const & ...p_Columns)
				{
					(
						[&]
						{
							if constexpr (requires { p_Columns.m_pMember == _pMember; })
							{
								if (p_Columns.m_pMember == _pMember)
									ColumnName = p_Columns.f_Name();
							}
						}
						()
						, ...
					);
				}
			)
		;

		return ColumnName;
	}

	template <typename tf_CTable, typename tf_CPredicate>
	CSqlPredicateDescription fg_SqlPredicateDescription(tf_CTable const &_Table, tf_CPredicate const &_Predicate, umint &o_iParameter);

	template <typename tf_CLeftTable, typename tf_CRightTable, auto tf_pLeftMember, auto tf_pRightMember, ESqlPredicateType tf_Type>
	auto fg_SqlAppendJoinOn
		(
			CSqlJoinDescription &_Join
			, tf_CLeftTable const &_LeftTable
			, tf_CRightTable const &_RightTable
			, TCSqlJoinOnCompare<tf_pLeftMember, tf_pRightMember, tf_Type> const &_JoinOn
		)
		-> void
	{
		_Join.m_On.f_InsertLast
			(
				{
					.m_Type = tf_Type
					, .m_iLeftTable = 0
					, .m_iRightTable = 1
					, .m_LeftColumnName = fg_SqlColumnNameForMember(_LeftTable, tf_pLeftMember)
					, .m_RightColumnName = fg_SqlColumnNameForMember(_RightTable, tf_pRightMember)
				}
			)
		;
	}

	template <typename tf_CLeftTable, typename tf_CRightTable, auto tf_pLeftMember, auto tf_pRightMember>
	void fg_SqlAppendJoinOn(CSqlJoinDescription &_Join, tf_CLeftTable const &_LeftTable, tf_CRightTable const &_RightTable, TCSqlJoinOnEqual<tf_pLeftMember, tf_pRightMember> const &_JoinOn)
	{
		fg_SqlAppendJoinOn(_Join, _LeftTable, _RightTable, TCSqlJoinOnCompare<tf_pLeftMember, tf_pRightMember, ESqlPredicateType::mc_EqualParameter>{});
	}

	template <typename tf_CLeftTable, typename tf_CRightTable, typename ...tfp_CPredicates>
	void fg_SqlAppendJoinOn(CSqlJoinDescription &_Join, tf_CLeftTable const &_LeftTable, tf_CRightTable const &_RightTable, TCSqlJoinOnAll<tfp_CPredicates...> const &_JoinOn)
	{
		(fg_SqlAppendJoinOn(_Join, _LeftTable, _RightTable, tfp_CPredicates{}), ...);
	}

	template <typename tf_CLeftTable, typename tf_CRightTable, typename tf_CJoinOn>
	auto fg_SqlApplyJoinOn
		(
			CSqlPreparedSelectStatementDescription &_Description
			, tf_CLeftTable const &_LeftTable
			, tf_CRightTable const &_RightTable
			, tf_CJoinOn const &_JoinOn
			, ESqlJoinType _JoinType
		)
		-> void
	{
		CSqlJoinDescription Join;
		Join.m_Type = _JoinType;
		Join.m_TableName = _RightTable.f_Name();
		fg_SqlAppendJoinOn(Join, _LeftTable, _RightTable, _JoinOn);
		_Description.m_Joins.f_InsertLast(fg_Move(Join));
	}

	template <typename tf_CLeftTable, typename tf_CMiddleTable, typename tf_CRightTable, auto tf_pLeftMember, auto tf_pRightMember, ESqlPredicateType tf_Type>
	auto fg_SqlAppendJoinOn
		(
			CSqlJoinDescription &_Join
			, tf_CLeftTable const &_LeftTable
			, tf_CMiddleTable const &_MiddleTable
			, tf_CRightTable const &_RightTable
			, TCSqlJoinOnCompare<tf_pLeftMember, tf_pRightMember, tf_Type> const &_JoinOn
		)
		-> void
	{
		using CLeftPredicateRow = typename TCSqlMemberPointerTraits<tf_pLeftMember>::CRow;
		constexpr umint c_iLeftTable = NTraits::cIsSame<CLeftPredicateRow, typename tf_CMiddleTable::CRow> ? umint(1) : umint(0);
		auto LeftColumnName = [&]
			{
				if constexpr (c_iLeftTable == 1)
					return fg_SqlColumnNameForMember(_MiddleTable, tf_pLeftMember);
				else
					return fg_SqlColumnNameForMember(_LeftTable, tf_pLeftMember);
			}
			()
		;

		_Join.m_On.f_InsertLast
			(
				{
					.m_Type = tf_Type
					, .m_iLeftTable = c_iLeftTable
					, .m_iRightTable = 2
					, .m_LeftColumnName = fg_Move(LeftColumnName)
					, .m_RightColumnName = fg_SqlColumnNameForMember(_RightTable, tf_pRightMember)
				}
			)
		;
	}

	template <typename tf_CLeftTable, typename tf_CMiddleTable, typename tf_CRightTable, auto tf_pLeftMember, auto tf_pRightMember>
	auto fg_SqlAppendJoinOn
		(
			CSqlJoinDescription &_Join
			, tf_CLeftTable const &_LeftTable
			, tf_CMiddleTable const &_MiddleTable
			, tf_CRightTable const &_RightTable
			, TCSqlJoinOnEqual<tf_pLeftMember, tf_pRightMember> const &_JoinOn
		)
		-> void
	{
		fg_SqlAppendJoinOn(_Join, _LeftTable, _MiddleTable, _RightTable, TCSqlJoinOnCompare<tf_pLeftMember, tf_pRightMember, ESqlPredicateType::mc_EqualParameter>{});
	}

	template <typename tf_CLeftTable, typename tf_CMiddleTable, typename tf_CRightTable, typename ...tfp_CPredicates>
	auto fg_SqlAppendJoinOn
		(
			CSqlJoinDescription &_Join
			, tf_CLeftTable const &_LeftTable
			, tf_CMiddleTable const &_MiddleTable
			, tf_CRightTable const &_RightTable
			, TCSqlJoinOnAll<tfp_CPredicates...> const &_JoinOn
		)
		-> void
	{
		(fg_SqlAppendJoinOn(_Join, _LeftTable, _MiddleTable, _RightTable, tfp_CPredicates{}), ...);
	}

	template <typename tf_CLeftTable, typename tf_CMiddleTable, typename tf_CRightTable, typename tf_CJoinOn>
	auto fg_SqlApplyJoinOn
		(
			CSqlPreparedSelectStatementDescription &_Description
			, tf_CLeftTable const &_LeftTable
			, tf_CMiddleTable const &_MiddleTable
			, tf_CRightTable const &_RightTable
			, tf_CJoinOn const &_JoinOn
			, ESqlJoinType _JoinType
		)
		-> void
	{
		CSqlJoinDescription Join;
		Join.m_Type = _JoinType;
		Join.m_TableName = _RightTable.f_Name();
		fg_SqlAppendJoinOn(Join, _LeftTable, _MiddleTable, _RightTable, _JoinOn);
		_Description.m_Joins.f_InsertLast(fg_Move(Join));
	}

	template <umint tf_iRightTable, typename tf_CTables, auto tf_pLeftMember, auto tf_pRightMember, ESqlPredicateType tf_Type>
	void fg_SqlAppendJoinOn(CSqlJoinDescription &_Join, tf_CTables const &_Tables, TCSqlJoinOnCompare<tf_pLeftMember, tf_pRightMember, tf_Type> const &_JoinOn);

	template <umint tf_iRightTable, typename ...tfp_CTables, auto tf_pLeftMember, auto tf_pRightMember, ESqlPredicateType tf_Type>
	void fg_SqlAppendJoinOn
		(
			CSqlJoinDescription &_Join
			, NStorage::TCTuple<tfp_CTables const & ...> const &_Tables
			, TCSqlJoinOnCompare<tf_pLeftMember, tf_pRightMember, tf_Type> const &_JoinOn
		)
	{
		using CLeftPredicateRow = typename TCSqlMemberPointerTraits<tf_pLeftMember>::CRow;
		using CLeftIndex = TCSqlJoinLeftTableIndex<CLeftPredicateRow, tf_iRightTable, 0, tfp_CTables...>;
		static_assert(CLeftIndex::mc_bFound, "SQL chained join predicate left member must refer to a table already present in the join chain");
		constexpr umint c_iLeftTable = CLeftIndex::mc_iTable;

		_Join.m_On.f_InsertLast
			(
				{
					.m_Type = tf_Type
					, .m_iLeftTable = c_iLeftTable
					, .m_iRightTable = tf_iRightTable
					, .m_LeftColumnName = fg_SqlColumnNameForMember(fg_Get<c_iLeftTable>(_Tables), tf_pLeftMember)
					, .m_RightColumnName = fg_SqlColumnNameForMember(fg_Get<tf_iRightTable>(_Tables), tf_pRightMember)
				}
			)
		;
	}

	template <umint tf_iRightTable, typename tf_CTables, auto tf_pLeftMember, auto tf_pRightMember>
	void fg_SqlAppendJoinOn(CSqlJoinDescription &_Join, tf_CTables const &_Tables, TCSqlJoinOnEqual<tf_pLeftMember, tf_pRightMember> const &_JoinOn)
	{
		fg_SqlAppendJoinOn<tf_iRightTable>(_Join, _Tables, TCSqlJoinOnCompare<tf_pLeftMember, tf_pRightMember, ESqlPredicateType::mc_EqualParameter>{});
	}

	template <umint tf_iRightTable, typename tf_CTables, typename ...tfp_CPredicates>
	void fg_SqlAppendJoinOn(CSqlJoinDescription &_Join, tf_CTables const &_Tables, TCSqlJoinOnAll<tfp_CPredicates...> const &_JoinOn)
	{
		(fg_SqlAppendJoinOn<tf_iRightTable>(_Join, _Tables, tfp_CPredicates{}), ...);
	}

	template <umint tf_iTerm, typename tf_CTerm, typename tf_CTables, typename tf_CJoinOn>
	void fg_SqlApplyJoinTerm(CSqlPreparedSelectStatementDescription &_Description, tf_CTables const &_Tables, tf_CJoinOn const &_JoinOn)
	{
		constexpr umint c_iRightTable = tf_iTerm + 1;
		CSqlJoinDescription Join;
		Join.m_Type = tf_CTerm::mc_JoinType;
		Join.m_TableName = fg_Get<c_iRightTable>(_Tables).f_Name();
		fg_SqlAppendJoinOn<c_iRightTable>(Join, _Tables, _JoinOn);
		_Description.m_Joins.f_InsertLast(fg_Move(Join));
	}

	template <typename tf_CTerms, typename tf_CTables, typename tf_CJoinOns, umint ...tfp_iTerms>
	void fg_SqlApplyJoinTerms(CSqlPreparedSelectStatementDescription &_Description, tf_CTables const &_Tables, tf_CJoinOns const &_JoinOns, NMeta::TCIndices<tfp_iTerms...> _TermIndices);

	template <typename ...tfp_CTerms, typename tf_CTables, typename tf_CJoinOns, umint ...tfp_iTerms>
	auto fg_SqlApplyJoinTerms
		(
			CSqlPreparedSelectStatementDescription &_Description
			, tf_CTables const &_Tables
			, tf_CJoinOns const &_JoinOns
			, TCSqlJoinTerms<tfp_CTerms...> const &_Terms
			, NMeta::TCIndices<tfp_iTerms...> _TermIndices
		)
		-> void
	{
		(fg_SqlApplyJoinTerm<tfp_iTerms, tfp_CTerms>(_Description, _Tables, fg_Get<tfp_iTerms>(_JoinOns)), ...);
	}

	template <typename tf_CTerms, typename tf_CTables, typename tf_CJoinOns>
	void fg_SqlApplyJoinTerms(CSqlPreparedSelectStatementDescription &_Description, tf_CTables const &_Tables, tf_CJoinOns const &_JoinOns)
	{
		fg_SqlApplyJoinTerms(_Description, _Tables, _JoinOns, tf_CTerms{}, NMeta::TCConsecutiveIndices<NStorage::gc_Tuple_Len<tf_CJoinOns>>());
	}

	template <ESqlJoinType tf_JoinType, typename ...tfp_CTables, typename ...tfp_CTerms, typename tf_CNextTable, typename tf_CJoinOn, umint ...tfp_iTables, umint ...tfp_iTerms>
	consteval auto fg_SqlAppendPreparedJoin
		(
			TCSqlPreparedJoinNSelect<TCSqlJoinedTables<tfp_CTables...>, TCSqlJoinTerms<tfp_CTerms...>> const &_Select
			, tf_CNextTable const &_NextTable
			, tf_CJoinOn _JoinOn
			, NMeta::TCIndices<tfp_iTables...> _TableIndices
			, NMeta::TCIndices<tfp_iTerms...> _TermIndices
		)
	{
		using CNextTable = NTraits::TCRemoveReferenceAndQualifiers<tf_CNextTable>;
		using CResult = TCSqlPreparedJoinNSelect<TCSqlJoinedTables<tfp_CTables..., CNextTable>, TCSqlJoinTerms<tfp_CTerms..., TCSqlJoinTerm<CNextTable, tf_CJoinOn, tf_JoinType>>>;

		return CResult(fg_Get<tfp_iTables>(_Select.m_Tables)..., _NextTable, fg_Get<tfp_iTerms>(_Select.m_JoinOns)..., _JoinOn);
	}

	template <ESqlJoinType tf_JoinType, typename tf_CJoinSelect, typename tf_CNextTable, typename tf_CJoinOn>
	consteval auto fg_SqlAppendPreparedJoin(tf_CJoinSelect const &_Select, tf_CNextTable const &_NextTable, tf_CJoinOn _JoinOn)
	{
		return fg_SqlAppendPreparedJoin<tf_JoinType>
			(
				_Select
				, _NextTable
				, _JoinOn
				, NMeta::TCConsecutiveIndices<NStorage::gc_Tuple_Len<decltype(_Select.m_Tables)>>()
				, NMeta::TCConsecutiveIndices<NStorage::gc_Tuple_Len<decltype(_Select.m_JoinOns)>>()
			)
		;
	}

	template <typename tf_CTable, typename tf_CLeft, typename tf_CRight, ESqlPredicateType tf_Type>
	CSqlPredicateDescription fg_SqlPredicateDescription(tf_CTable const &_Table, TCSqlBinaryPredicate<tf_CLeft, tf_CRight, tf_Type> const &_Predicate, umint &o_iParameter);

	template <typename tf_CTable, typename tf_CPredicate>
	CSqlPredicateDescription fg_SqlPredicateDescription(tf_CTable const &_Table, TCSqlNotPredicate<tf_CPredicate> const &_Predicate, umint &o_iParameter);

	template <typename tf_CTable, auto tf_pMember, ESqlPredicateType tf_Type>
	CSqlPredicateDescription fg_SqlPredicateDescription(tf_CTable const &_Table, TCSqlParameterPredicate<tf_pMember, tf_Type> const &_Predicate, umint &o_iParameter)
	{
		umint iParameter = o_iParameter++;

		return
			{
				.m_Type = tf_Type
				, .m_ColumnName = fg_SqlColumnNameForMember(_Table, tf_pMember)
				, .m_iParameter = iParameter
			}
		;
	}

	template <typename tf_CTable, auto tf_pMember, ESqlPredicateType tf_Type>
	CSqlPredicateDescription fg_SqlPredicateDescription(tf_CTable const &_Table, TCSqlNullPredicate<tf_pMember, tf_Type> const &_Predicate, umint &o_iParameter)
	{
		// IS NULL and IS NOT NULL bind nothing. Counting either as one parameter would leave a gap in PostgreSQL's placeholder numbers.
		return
			{
				.m_Type = tf_Type
				, .m_ColumnName = fg_SqlColumnNameForMember(_Table, tf_pMember)
				, .m_iParameter = 0
				, .m_nParameters = 0
			}
		;
	}

	template <typename tf_CTable>
	CSqlPredicateDescription fg_SqlPredicateDescription(tf_CTable const &_Table, CSqlAllRowsPredicate const &_Predicate, umint &o_iParameter)
	{
		return
			{
				.m_Type = ESqlPredicateType::mc_AllRows
				, .m_iParameter = 0
				, .m_nParameters = 0
			}
		;
	}

	template <typename tf_CTable, auto tf_pMember, umint tf_nParameters>
	CSqlPredicateDescription fg_SqlPredicateDescription(tf_CTable const &_Table, TCSqlInPredicate<tf_pMember, tf_nParameters> const &_Predicate, umint &o_iParameter)
	{
		umint iParameter = o_iParameter;
		o_iParameter += tf_nParameters;

		return
			{
				.m_Type = ESqlPredicateType::mc_InParameters
				, .m_ColumnName = fg_SqlColumnNameForMember(_Table, tf_pMember)
				, .m_iParameter = iParameter
				, .m_nParameters = tf_nParameters
			}
		;
	}

	template <typename tf_CTable, auto tf_pMember, auto &tf_Subquery>
	CSqlPredicateDescription fg_SqlPredicateDescription(tf_CTable const &_Table, TCSqlInSubqueryPredicate<tf_pMember, tf_Subquery> const &_Predicate, umint &o_iParameter)
	{
		using CSubquery = NTraits::TCDecay<decltype(tf_Subquery)>;
		umint iParameter = o_iParameter;
		constexpr umint c_nParameters = TCSqlPreparedSelectNestedParameterTypesList<CSubquery>::CType::mc_nTypes;
		o_iParameter += c_nParameters;

		return
			{
				.m_Type = ESqlPredicateType::mc_InSubquery
				, .m_ColumnName = fg_SqlColumnNameForMember(_Table, tf_pMember)
				, .m_iParameter = iParameter
				, .m_nParameters = c_nParameters
				, .m_pSubqueryStatement = &tf_Subquery
			}
		;
	}

	template <typename tf_CTable, auto &tf_Subquery, ESqlPredicateType tf_Type>
	CSqlPredicateDescription fg_SqlPredicateDescription(tf_CTable const &_Table, TCSqlExistsPredicate<tf_Subquery, tf_Type> const &_Predicate, umint &o_iParameter)
	{
		using CSubquery = NTraits::TCDecay<decltype(tf_Subquery)>;
		umint iParameter = o_iParameter;
		constexpr umint c_nParameters = TCSqlPreparedSelectNestedParameterTypesList<CSubquery>::CType::mc_nTypes;
		o_iParameter += c_nParameters;

		return
			{
				.m_Type = tf_Type
				, .m_iParameter = iParameter
				, .m_nParameters = c_nParameters
				, .m_pSubqueryStatement = &tf_Subquery
			}
		;
	}

	template <typename tf_CTable, typename tf_CLeft, typename tf_CRight, ESqlPredicateType tf_Type>
	CSqlPredicateDescription fg_SqlPredicateDescription(tf_CTable const &_Table, TCSqlBinaryPredicate<tf_CLeft, tf_CRight, tf_Type> const &_Predicate, umint &o_iParameter)
	{
		CSqlPredicateDescription Description;
		Description.m_Type = tf_Type;
		Description.m_Children.f_InsertLast(fg_SqlPredicateDescription(_Table, _Predicate.m_Left, o_iParameter));
		Description.m_Children.f_InsertLast(fg_SqlPredicateDescription(_Table, _Predicate.m_Right, o_iParameter));

		// An EXISTS or IN subquery can bind parameters even when its static count is zero. Using that count would reuse PostgreSQL placeholder numbers.
		Description.m_nParameters = Description.m_Children[0].m_nParameters + Description.m_Children[1].m_nParameters;

		return Description;
	}

	template <typename tf_CTable, typename tf_CPredicate>
	CSqlPredicateDescription fg_SqlPredicateDescription(tf_CTable const &_Table, TCSqlNotPredicate<tf_CPredicate> const &_Predicate, umint &o_iParameter)
	{
		CSqlPredicateDescription Description;
		Description.m_Type = ESqlPredicateType::mc_Not;
		Description.m_Children.f_InsertLast(fg_SqlPredicateDescription(_Table, _Predicate.m_Predicate, o_iParameter));

		Description.m_nParameters = Description.m_Children[0].m_nParameters;

		return Description;
	}

	template <typename tf_CTable, typename tf_CPredicate>
	CSqlPredicateDescription fg_SqlPredicateDescription(tf_CTable const &_Table, tf_CPredicate const &_Predicate)
	{
		umint iParameter = 0;

		return fg_SqlPredicateDescription(_Table, _Predicate, iParameter);
	}

	template <typename tf_CTable>
	void fg_SqlAppendOrderBy(CSqlPreparedSelectStatementDescription &_Description, tf_CTable const &_Table, CSqlNoOrderBy const &_OrderBy)
	{
	}

	template <typename tf_CTable, auto tf_pMember, bool tf_bDescending>
	void fg_SqlAppendOrderByTerm(CSqlPreparedSelectStatementDescription &_Description, tf_CTable const &_Table, TCSqlOrderByTerm<tf_pMember, tf_bDescending> const &_Term)
	{
		_Description.m_OrderBy.f_InsertLast
			(
				{
					.m_ColumnName = fg_SqlColumnNameForMember(_Table, tf_pMember)
					, .m_bDescending = tf_bDescending
				}
			)
		;
	}

	template <typename tf_CTable, typename ...tfp_CTerms>
	void fg_SqlAppendOrderBy(CSqlPreparedSelectStatementDescription &_Description, tf_CTable const &_Table, TCSqlOrderBy<tfp_CTerms...> const &_OrderBy)
	{
		(fg_SqlAppendOrderByTerm(_Description, _Table, tfp_CTerms{}), ...);
	}

	template <typename tf_CTable>
	void fg_SqlAppendGroupBy(CSqlPreparedSelectStatementDescription &_Description, tf_CTable const &_Table, CSqlNoGroupBy const &_GroupBy)
	{
	}

	template <typename tf_CTable, auto ...tfp_pMembers>
	void fg_SqlAppendGroupBy(CSqlPreparedSelectStatementDescription &_Description, tf_CTable const &_Table, TCSqlGroupBy<tfp_pMembers...> const &_GroupBy)
	{
		(_Description.m_GroupBy.f_InsertLast({.m_ColumnName = fg_SqlColumnNameForMember(_Table, tfp_pMembers)}), ...);
	}

	template <typename tf_CTable>
	void fg_SqlApplyHaving(CSqlPreparedSelectStatementDescription &_Description, tf_CTable const &_Table, CSqlNoHaving const &_Having, umint _iParameter)
	{
	}

	template <typename tf_CTable, typename tf_CExpression, ESqlPredicateType tf_Type>
	auto fg_SqlApplyHaving
		(
			CSqlPreparedSelectStatementDescription &_Description
			, tf_CTable const &_Table
			, TCSqlHavingAggregatePredicate<tf_CExpression, tf_Type> const &_Having
			, umint _iParameter
		)
		-> void
	{
		_Description.m_bHasHaving = true;
		_Description.m_Having =
			{
				.m_Type = tf_Type
				, .m_Expression = fg_SqlSelectExpressionDescription(_Table, _Having.m_Expression)
				, .m_bExpression = true
				, .m_iParameter = _iParameter
			}
		;
	}

	template <typename tf_CLimitOffset>
	void fg_SqlApplyLimitOffset(CSqlPreparedSelectStatementDescription &_Description)
	{
		_Description.m_LimitOffset =
			{
				.m_bHasLimit = tf_CLimitOffset::mc_bHasLimit
				, .m_bHasOffset = tf_CLimitOffset::mc_bHasOffset
			}
		;
	}

	template <typename tf_CMember>
	void fg_SqlAppendSelectParameters(CSqlSelectOperation &_Operation)
	{
	}

	template <typename tf_CMember, typename tf_CParam, typename ...tfp_CParams>
	void fg_SqlAppendSelectParameters(CSqlSelectOperation &_Operation, tf_CParam _Param, tfp_CParams ...p_Params)
	{
		_Operation.m_Parameters.f_InsertLast(fg_SqlCoercedValue<tf_CMember>(fg_Move(_Param)));
		fg_SqlAppendSelectParameters<tf_CMember>(_Operation, fg_Move(p_Params)...);
	}

	template <typename t_CMemberList>
	struct TCSqlSelectParameterAppender;

	template <>
	struct TCSqlSelectParameterAppender<TCSqlMemberList<>>
	{
		static void fs_Append(CSqlSelectOperation &_Operation)
		{
		}
	};

	template <typename t_CMemberList>
	struct TCSqlUpdateValueAppender;

	template <>
	struct TCSqlUpdateValueAppender<TCSqlMemberList<>>
	{
		template <typename tf_COperation>
		static void fs_Append(tf_COperation &_Operation)
		{
		}
	};

	template <auto t_pMember, auto ...tp_pMembers>
	struct TCSqlUpdateValueAppender<TCSqlMemberList<t_pMember, tp_pMembers...>>
	{
		template <typename tf_COperation, typename tf_CValue, typename ...tfp_CValues>
		static void fs_Append(tf_COperation &_Operation, tf_CValue &&_Value, tfp_CValues && ...p_Values)
		{
			using CMember = typename TCSqlMemberPointerTraits<t_pMember>::CMember;

			_Operation.m_Values.f_InsertLast(fg_SqlCoercedValue<CMember>(fg_Forward<tf_CValue>(_Value)));
			TCSqlUpdateValueAppender<TCSqlMemberList<tp_pMembers...>>::fs_Append(_Operation, fg_Forward<tfp_CValues>(p_Values)...);
		}
	};

	template <auto t_pMember, auto ...tp_pMembers>
	struct TCSqlSelectParameterAppender<TCSqlMemberList<t_pMember, tp_pMembers...>>
	{
		template <typename tf_CParam, typename ...tfp_CParams>
		static void fs_Append(CSqlSelectOperation &_Operation, tf_CParam &&_Param, tfp_CParams && ...p_Params)
		{
			using CMember = typename TCSqlMemberPointerTraits<t_pMember>::CMember;
			_Operation.m_Parameters.f_InsertLast(fg_SqlCoercedValue<CMember>(fg_Forward<tf_CParam>(_Param)));
			TCSqlSelectParameterAppender<TCSqlMemberList<tp_pMembers...>>::fs_Append(_Operation, fg_Forward<tfp_CParams>(p_Params)...);
		}
	};

	template <typename t_CTypeList>
	struct TCSqlSelectTypeParameterAppender;

	template <>
	struct TCSqlSelectTypeParameterAppender<TCSqlTypeList<>>
	{
		static void fs_Append(CSqlSelectOperation &_Operation)
		{
		}
	};

	template <typename t_CType, typename ...tp_CTypes>
	struct TCSqlSelectTypeParameterAppender<TCSqlTypeList<t_CType, tp_CTypes...>>
	{
		template <typename tf_CParam, typename ...tfp_CParams>
		static void fs_Append(CSqlSelectOperation &_Operation, tf_CParam &&_Param, tfp_CParams && ...p_Params)
		{
			_Operation.m_Parameters.f_InsertLast(fg_SqlCoercedValue<t_CType>(fg_Forward<tf_CParam>(_Param)));
			TCSqlSelectTypeParameterAppender<TCSqlTypeList<tp_CTypes...>>::fs_Append(_Operation, fg_Forward<tfp_CParams>(p_Params)...);
		}
	};

	// Subqueries can bind values that do not name columns, such as HAVING, LIMIT and OFFSET parameters.
	template <typename t_CTypeList>
	struct TCSqlMutationTypeValueAppender;

	template <>
	struct TCSqlMutationTypeValueAppender<TCSqlTypeList<>>
	{
		template <typename tf_COperation>
		static void fs_Append(tf_COperation &_Operation)
		{
		}
	};

	template <typename t_CType, typename ...tp_CTypes>
	struct TCSqlMutationTypeValueAppender<TCSqlTypeList<t_CType, tp_CTypes...>>
	{
		template <typename tf_COperation, typename tf_CValue, typename ...tfp_CValues>
		static void fs_Append(tf_COperation &_Operation, tf_CValue &&_Value, tfp_CValues && ...p_Values)
		{
			_Operation.m_Values.f_InsertLast(fg_SqlCoercedValue<t_CType>(fg_Forward<tf_CValue>(_Value)));
			TCSqlMutationTypeValueAppender<TCSqlTypeList<tp_CTypes...>>::fs_Append(_Operation, fg_Forward<tfp_CValues>(p_Values)...);
		}
	};

	template <typename t_CMemberList>
	struct TCSqlParameterTypesForMembers;

	template <auto ...tp_pMembers>
	struct TCSqlParameterTypesForMembers<TCSqlMemberList<tp_pMembers...>>
	{
		using CType = TCSqlParameterTypes<TCSqlValueType<typename TCSqlMemberPointerTraits<tp_pMembers>::CMember>::mc_Type...>;
	};

	template <typename t_CTypeList>
	struct TCSqlParameterTypesForTypeList;

	template <typename ...tp_CTypes>
	struct TCSqlParameterTypesForTypeList<TCSqlTypeList<tp_CTypes...>>
	{
		using CType = TCSqlParameterTypes<TCSqlValueType<tp_CTypes>::mc_Type...>;
	};

	template <typename t_CPreparedSelect, bool t_bHasHaving>
	struct TCSqlPreparedSelectParameterTypesList_WithHaving;

	template <typename t_CPreparedSelect>
	struct TCSqlPreparedSelectParameterTypesList_WithHaving<t_CPreparedSelect, true>
	{
		using CWhereTypes = typename TCSqlPredicateParameterTypes<typename t_CPreparedSelect::CPredicate>::CType;
		using CHavingTypes = typename TCSqlHavingParameterTypes<typename t_CPreparedSelect::CHaving>::CType;
		using CType = typename TCSqlTypeListConcat<CWhereTypes, CHavingTypes>::CType;
	};

	template <typename t_CPreparedSelect>
	struct TCSqlPreparedSelectParameterTypesList_WithHaving<t_CPreparedSelect, false>
	{
		using CType = typename TCSqlPredicateParameterTypes<typename t_CPreparedSelect::CPredicate>::CType;
	};

	template <typename t_CPreparedSelect>
	struct TCSqlPreparedSelectParameterTypesList : public TCSqlPreparedSelectParameterTypesList_WithHaving < t_CPreparedSelect, requires
		{
			typename t_CPreparedSelect::CHaving;
		} >
	{
	};

	template <auto &t_LeftSelect, auto &t_RightSelect, ESqlSetOperationType t_Type>
	struct TCSqlPreparedSelectParameterTypesList<TCSqlPreparedSetSelect<t_LeftSelect, t_RightSelect, t_Type>>
	{
		using CLeftTypes = typename TCSqlPreparedSelectParameterTypesList<NTraits::TCDecay<decltype(t_LeftSelect)>>::CType;
		using CRightTypes = typename TCSqlPreparedSelectParameterTypesList<NTraits::TCDecay<decltype(t_RightSelect)>>::CType;
		using CType = typename TCSqlTypeListConcat<CLeftTypes, CRightTypes>::CType;
	};

	template <typename t_CLimitOffset>
	struct TCSqlLimitOffsetParameterTypes
	{
		using CType = TCSqlTypeList<>;
	};

	template <>
	struct TCSqlLimitOffsetParameterTypes<TCSqlLimitOffset<true, false>>
	{
		using CType = TCSqlTypeList<int64>;
	};

	template <>
	struct TCSqlLimitOffsetParameterTypes<TCSqlLimitOffset<false, true>>
	{
		using CType = TCSqlTypeList<int64>;
	};

	template <>
	struct TCSqlLimitOffsetParameterTypes<TCSqlLimitOffset<true, true>>
	{
		using CType = TCSqlTypeList<int64, int64>;
	};

	template <typename t_CPreparedSelect>
	struct TCSqlPreparedSelectLimitOffsetType
	{
		using CType = void;
	};

	template <typename t_CPreparedSelect>
		requires requires
		{
			typename t_CPreparedSelect::CLimitOffset;
		}
	struct TCSqlPreparedSelectLimitOffsetType<t_CPreparedSelect>
	{
		using CType = typename t_CPreparedSelect::CLimitOffset;
	};

	template <typename t_CPreparedSelect>
	struct TCSqlPreparedSelectNestedParameterTypesList
	{
		using CParameterTypes = typename TCSqlPreparedSelectParameterTypesList<t_CPreparedSelect>::CType;
		using CLimitOffsetTypes = typename TCSqlLimitOffsetParameterTypes<typename TCSqlPreparedSelectLimitOffsetType<t_CPreparedSelect>::CType>::CType;
		using CType = typename TCSqlTypeListConcat<CParameterTypes, CLimitOffsetTypes>::CType;
	};

	template <auto &t_LeftSelect, auto &t_RightSelect, ESqlSetOperationType t_Type>
	struct TCSqlPreparedSelectNestedParameterTypesList<TCSqlPreparedSetSelect<t_LeftSelect, t_RightSelect, t_Type>>
	{
		using CLeftTypes = typename TCSqlPreparedSelectNestedParameterTypesList<NTraits::TCDecay<decltype(t_LeftSelect)>>::CType;
		using CRightTypes = typename TCSqlPreparedSelectNestedParameterTypesList<NTraits::TCDecay<decltype(t_RightSelect)>>::CType;
		using CType = typename TCSqlTypeListConcat<CLeftTypes, CRightTypes>::CType;
	};

	template <typename tf_CMember, typename ...tfp_CParams>
	constexpr CSqlParameterTypesDescription fg_SqlSelectParameterTypes(ESqlValueType const *_pTypes)
	{
		CSqlQueryID QueryID{14695981039346656037ull};
		for (umint iParam = 0; iParam < sizeof...(tfp_CParams); ++iParam)
			QueryID = fg_SqlMixQueryID(QueryID, TCSqlValueType<tf_CMember>::mc_Type);

		return
			{
				.m_QueryID = QueryID
				, .m_pTypes = _pTypes
				, .m_nTypes = sizeof...(tfp_CParams)
			}
		;
	}
}
