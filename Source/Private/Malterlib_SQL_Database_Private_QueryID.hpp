// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

namespace NMib::NSQL::NPrivate
{
	constexpr CSqlQueryID fg_SqlMixQueryID(CSqlQueryID _QueryID, ESqlValueType _Type)
	{
		_QueryID.m_Value ^= uint8(_Type);
		_QueryID.m_Value *= 1099511628211ull;

		return _QueryID;
	}

	constexpr CSqlQueryID fg_SqlMixQueryIDs(CSqlQueryID _Left, CSqlQueryID _Right)
	{
		for (umint iByte = 0; iByte < sizeof(_Right.m_Value); ++iByte)
		{
			_Left.m_Value ^= uint8(_Right.m_Value >> (iByte * 8));
			_Left.m_Value *= 1099511628211ull;
		}

		return _Left;
	}

	// The same column name can require different parameter or result types.
	template <typename tf_CColumn>
	constexpr uint64 fg_SqlColumnContentHash(tf_CColumn const &_Column)
	{
		uint64 Hash = fg_SqlHashMixValue(_Column.m_NameHash, uint64(_Column.m_Type));

		return fg_SqlHashMixValue(Hash, uint64(TCSqlValueType<typename tf_CColumn::CMember>::mc_Type));
	}

	// Returns zero for a member outside _Table so the node hasher can probe members without errors.
	template <typename tf_CTable, typename tf_CMember>
	constexpr uint64 fg_SqlColumnHashForMember(tf_CTable const &_Table, tf_CMember tf_CTable::CRow:: *_pMember)
	{
		uint64 Hash = 0;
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
									Hash = fg_SqlColumnContentHash(p_Columns);
							}
						}
						()
						, ...
					);
				}
			)
		;

		return Hash;
	}

	// Implicit column lists depend on the layout and flags, which can differ between descriptors of the same table.
	template <typename tf_CTable>
	constexpr uint64 fg_SqlHashTableColumns(uint64 _Hash, tf_CTable const &_Table)
	{
		_Table.f_ForEachColumn
			(
				[&](auto const & ...p_Columns)
				{
					_Hash = fg_SqlHashMixValue(_Hash, uint64(sizeof...(p_Columns)));
					(
						(
							_Hash = fg_SqlHashMixValue
							(
								fg_SqlHashMixValue(fg_SqlHashMixValue(_Hash, fg_SqlColumnContentHash(p_Columns)), uint64(p_Columns.m_Flags))
								, fg_SqlPreparedInsertColumnIsImplicitlySelected(p_Columns) ? 1u : 0u
							)
						)
						, ...
					);
				}
			)
		;

		return _Hash;
	}

	// Resolve member pointers to column properties so that query IDs do not depend on addresses.
	template <typename tf_CTable, typename tf_CNode>
	constexpr uint64 fg_SqlHashNode(uint64 _Hash, tf_CTable const &_Table, tf_CNode const &_Node)
	{
		if constexpr
		(
			requires
			{
				tf_CNode::mc_Type;
			}
		)
		{
			_Hash = fg_SqlHashMixValue(_Hash, uint64(tf_CNode::mc_Type));
		}
		if constexpr
		(
			requires
			{
				tf_CNode::mc_nParameters;
			}
		)
		{
			_Hash = fg_SqlHashMixValue(_Hash, uint64(tf_CNode::mc_nParameters));
		}
		if constexpr
		(
			requires
			{
				tf_CNode::mc_bDescending;
			}
		)
		{
			_Hash = fg_SqlHashMixValue(_Hash, tf_CNode::mc_bDescending ? 1u : 0u);
		}
		if constexpr
		(
			requires
			{
				tf_CNode::mc_bDistinct;
			}
		)
		{
			_Hash = fg_SqlHashMixValue(_Hash, tf_CNode::mc_bDistinct ? 1u : 0u);
		}
		if constexpr
		(
			requires
			{
				tf_CNode::mc_bHasLimit;
			}
		)
		{
			_Hash = fg_SqlHashMixValue(_Hash, (tf_CNode::mc_bHasLimit ? 1u : 0u) | (tf_CNode::mc_bHasOffset ? 2u : 0u));
		}

		if constexpr
		(
			requires
			{
				tf_CNode::mc_pMember;
			}
		)
		{
			if constexpr
			(
				requires
				{
					fg_SqlColumnHashForMember(_Table, tf_CNode::mc_pMember);
				}
			)
			{
				_Hash = fg_SqlHashMixValue(_Hash, fg_SqlColumnHashForMember(_Table, tf_CNode::mc_pMember));
			}
		}
		if constexpr
		(
			requires
			{
				tf_CNode::mc_pLeftMember;
			}
		)
		{
			if constexpr
			(
				requires
				{
					fg_SqlColumnHashForMember(_Table, tf_CNode::mc_pLeftMember);
				}
			)
			{
				_Hash = fg_SqlHashMixValue(_Hash, fg_SqlColumnHashForMember(_Table, tf_CNode::mc_pLeftMember));
			}
		}
		if constexpr
		(
			requires
			{
				tf_CNode::mc_pRightMember;
			}
		)
		{
			if constexpr
			(
				requires
				{
					fg_SqlColumnHashForMember(_Table, tf_CNode::mc_pRightMember);
				}
			)
			{
				_Hash = fg_SqlHashMixValue(_Hash, fg_SqlColumnHashForMember(_Table, tf_CNode::mc_pRightMember));
			}
		}

		if constexpr
		(
			requires
			{
				tf_CNode::mc_Subquery.m_QueryID;
			}
		)
		{
			_Hash = fg_SqlHashMixValue(_Hash, tf_CNode::mc_Subquery.m_QueryID.m_Value);
		}

		// A backend function has no operator enum, so its SQL name must distinguish its cached statement.
		if constexpr
		(
			requires
			{
				tf_CNode::mc_FunctionName;
			}
		)
		{
			_Hash = fg_SqlHashMixString(_Hash, tf_CNode::mc_FunctionName);
		}

		if constexpr
		(
			requires
			{
				_Node.m_Left;
				_Node.m_Right;
			}
		)
		{
			_Hash = fg_SqlHashNode(_Hash, _Table, _Node.m_Left);
			_Hash = fg_SqlHashNode(_Hash, _Table, _Node.m_Right);
		}
		if constexpr
		(
			requires
			{
				_Node.m_Predicate;
			}
		)
		{
			_Hash = fg_SqlHashNode(_Hash, _Table, _Node.m_Predicate);
		}
		if constexpr
		(
			requires
			{
				_Node.m_Expression;
			}
		)
		{
			_Hash = fg_SqlHashNode(_Hash, _Table, _Node.m_Expression);
		}

		return _Hash;
	}

	// Include list lengths to distinguish different ways of splitting the same columns between lists, such as the conflict and update lists of
	// an upsert.
	template <typename tf_CTable, auto ...tfp_pMembers>
	constexpr uint64 fg_SqlHashNode(uint64 _Hash, tf_CTable const &_Table, TCSqlGroupBy<tfp_pMembers...> const &_GroupBy)
	{
		_Hash = fg_SqlHashMixValue(_Hash, uint64(sizeof...(tfp_pMembers)));
		((_Hash = fg_SqlHashMixValue(_Hash, fg_SqlColumnHashForMember(_Table, tfp_pMembers))), ...);

		return _Hash;
	}

	template <typename tf_CTable, auto ...tfp_pMembers>
	constexpr uint64 fg_SqlHashNode(uint64 _Hash, tf_CTable const &_Table, TCSqlSelectedColumns<tfp_pMembers...> const &_Columns)
	{
		_Hash = fg_SqlHashMixValue(_Hash, uint64(sizeof...(tfp_pMembers)));
		((_Hash = fg_SqlHashMixValue(_Hash, fg_SqlColumnHashForMember(_Table, tfp_pMembers))), ...);

		return _Hash;
	}

	template <typename tf_CTable>
	constexpr uint64 fg_SqlHashNode(uint64 _Hash, tf_CTable const &_Table, CSqlAllColumns const &_Columns)
	{
		return fg_SqlHashTableColumns(_Hash, _Table);
	}

	template <typename tf_CTable, typename ...tfp_CTerms>
	constexpr uint64 fg_SqlHashNode(uint64 _Hash, tf_CTable const &_Table, TCSqlOrderBy<tfp_CTerms...> const &_OrderBy)
	{
		_Hash = fg_SqlHashMixValue(_Hash, uint64(sizeof...(tfp_CTerms)));
		((_Hash = fg_SqlHashNode(_Hash, _Table, tfp_CTerms{})), ...);

		return _Hash;
	}

	template <typename tf_CTable, typename ...tfp_CExpressions>
	constexpr uint64 fg_SqlHashNode(uint64 _Hash, tf_CTable const &_Table, TCSqlSelectedExpressions<tfp_CExpressions...> const &_Expressions)
	{
		_Hash = fg_SqlHashMixValue(_Hash, uint64(sizeof...(tfp_CExpressions)));
		((_Hash = fg_SqlHashNode(_Hash, _Table, tfp_CExpressions{})), ...);

		return _Hash;
	}

	template <auto &t_PreparedSelect>
	constexpr auto gc_SqlPreparedSelectWithLimit = t_PreparedSelect.f_WithLimit();

	// Projections take a prepared select of one table. A compound select has no table to project, so projecting one fails to compile.
	template <auto &tf_PreparedSelect, typename tf_CProjectionRow, auto ...tfp_pMembers>
	constexpr CSqlQueryID fg_SqlPreparedProjectedSelectQueryID()
	{
		uint64 Hash = gc_SqlHashSeed;
		Hash = fg_SqlHashMixValue(Hash, uint64(ESqlQueryTag::mc_ProjectedSelect));
		Hash = fg_SqlHashMixValue(Hash, tf_PreparedSelect.m_QueryID.m_Value);
		((Hash = fg_SqlHashMixValue(Hash, fg_SqlColumnHashForMember(tf_PreparedSelect.m_Table, tfp_pMembers))), ...);
		[&]<umint ...tfp_iMember>(NMeta::TCIndices<tfp_iMember...> _MemberIndices)
		{
			(
				(
					Hash = fg_SqlHashMixValue(Hash, uint64(TCSqlValueType<typename TCSqlProjectionMemberType<tf_CProjectionRow, tfp_iMember>::CType>::mc_Type))
					, Hash = fg_SqlHashMixValue(Hash, NStorage::cIsOptional<typename TCSqlProjectionMemberType<tf_CProjectionRow, tfp_iMember>::CType> ? 1u : 0u)
				)
				, ...
			);
		}
		(NMeta::TCConsecutiveIndices<sizeof...(tfp_pMembers)>());

		return {Hash};
	}

	template <auto &t_PreparedSelect, typename t_CProjectionRow, auto ...tp_pMembers>
	struct TCSqlSelectProjection : public ICSqlPreparedSelectStatement
	{
		constexpr TCSqlSelectProjection()
			: ICSqlPreparedSelectStatement(fg_SqlPreparedProjectedSelectQueryID<t_PreparedSelect, t_CProjectionRow, tp_pMembers...>())
		{
		}

		CSqlPreparedSelectStatementDescription f_Describe() const override
		{
			using CPreparedSelect = NTraits::TCDecay<decltype(t_PreparedSelect)>;
			using CTable = typename CPreparedSelect::CTable;

			CSqlPreparedSelectStatementDescription Description = t_PreparedSelect.f_Describe();
			Description.m_QueryID = m_QueryID;
			fg_SqlApplyProjectionColumns<t_CProjectionRow, CTable, tp_pMembers...>(Description, t_PreparedSelect.m_Table, NMeta::TCConsecutiveIndices<sizeof...(tp_pMembers)>());

			return Description;
		}
	};

	template
	<
		typename tf_CTable
		, typename tf_CPredicate
		, typename tf_COrderBy
		, typename tf_CLimitOffset
		, typename tf_CDistinct
		, typename tf_CSelection
		, typename tf_CGroupBy
		, typename tf_CHaving
	>
	constexpr auto fg_SqlPreparedSelectQueryID
		(
			tf_CTable const &_Table
			, tf_CPredicate const &_Predicate
			, tf_COrderBy const &_OrderBy
			, tf_CLimitOffset const &_LimitOffset
			, tf_CDistinct const &_Distinct
			, tf_CSelection const &_Selection
			, tf_CGroupBy const &_GroupBy
			, tf_CHaving const &_Having
		)
		-> CSqlQueryID
	{
		uint64 Hash = gc_SqlHashSeed;
		Hash = fg_SqlHashMixValue(Hash, uint64(ESqlQueryTag::mc_Select));
		Hash = fg_SqlHashMixValue(Hash, _Table.m_NameHash);
		Hash = fg_SqlHashNode(Hash, _Table, _Selection);
		Hash = fg_SqlHashNode(Hash, _Table, _Predicate);
		Hash = fg_SqlHashNode(Hash, _Table, _OrderBy);
		Hash = fg_SqlHashNode(Hash, _Table, _LimitOffset);
		Hash = fg_SqlHashNode(Hash, _Table, _Distinct);
		Hash = fg_SqlHashNode(Hash, _Table, _GroupBy);
		Hash = fg_SqlHashNode(Hash, _Table, _Having);

		return {Hash};
	}

	// In a join chain, the left member resolves to the nearest preceding table with its row type. Join against an earlier occurrence before
	// introducing another table of that type.
	template <typename t_CRow, umint t_iRightTable, umint t_iCurrentTable, typename ...tp_CTables>
	struct TCSqlJoinLeftTableIndex;

	template <typename t_CRow, umint t_iRightTable, umint t_iCurrentTable>
	struct TCSqlJoinLeftTableIndex<t_CRow, t_iRightTable, t_iCurrentTable>
	{
		static constexpr bool mc_bFound = false;
		static constexpr umint mc_iTable = 0;
	};

	template <typename t_CRow, umint t_iRightTable, umint t_iCurrentTable, typename t_CTable, typename ...tp_CTables>
	struct TCSqlJoinLeftTableIndex<t_CRow, t_iRightTable, t_iCurrentTable, t_CTable, tp_CTables...>
	{
		using CNext = TCSqlJoinLeftTableIndex<t_CRow, t_iRightTable, t_iCurrentTable + 1, tp_CTables...>;
		static constexpr bool mc_bCurrentMatches = t_iCurrentTable < t_iRightTable && NTraits::cIsSame<t_CRow, typename t_CTable::CRow>;
		static constexpr bool mc_bFound = CNext::mc_bFound || mc_bCurrentMatches;
		static constexpr umint mc_iTable = CNext::mc_bFound ? CNext::mc_iTable : (mc_bCurrentMatches ? t_iCurrentTable : 0);
	};

	// Include the table position because joined tables can have identically named columns.
	template <typename tf_CMember, typename ...tfp_CTables>
	constexpr uint64 fg_SqlColumnHashInTable(umint _iTable, tf_CMember _pMember, tfp_CTables const & ...p_Tables)
	{
		uint64 Hash = 0;
		umint iTable = 0;
		(
			[&]
			{
				if constexpr (requires { fg_SqlColumnHashForMember(p_Tables, _pMember); })
				{
					if (iTable == _iTable)
						Hash = fg_SqlHashMixValue(fg_SqlColumnHashForMember(p_Tables, _pMember), uint64(iTable + 1));
				}

				++iTable;
			}
			()
			, ...
		);

		return Hash;
	}

	template <umint tf_iRightTable, auto tf_pLeftMember, auto tf_pRightMember, ESqlPredicateType tf_Type, typename ...tfp_CTables>
	constexpr uint64 fg_SqlHashJoinOn(uint64 _Hash, TCSqlJoinOnCompare<tf_pLeftMember, tf_pRightMember, tf_Type> const &_JoinOn, tfp_CTables const & ...p_Tables)
	{
		using CLeftPredicateRow = typename TCSqlMemberPointerTraits<tf_pLeftMember>::CRow;
		constexpr umint c_iLeftTable = TCSqlJoinLeftTableIndex<CLeftPredicateRow, tf_iRightTable, 0, tfp_CTables...>::mc_iTable;

		_Hash = fg_SqlHashMixValue(_Hash, uint64(tf_Type));
		_Hash = fg_SqlHashMixValue(_Hash, fg_SqlColumnHashInTable(c_iLeftTable, tf_pLeftMember, p_Tables...));
		_Hash = fg_SqlHashMixValue(_Hash, fg_SqlColumnHashInTable(tf_iRightTable, tf_pRightMember, p_Tables...));

		return _Hash;
	}

	template <umint tf_iRightTable, auto tf_pLeftMember, auto tf_pRightMember, typename ...tfp_CTables>
	constexpr uint64 fg_SqlHashJoinOn(uint64 _Hash, TCSqlJoinOnEqual<tf_pLeftMember, tf_pRightMember> const &_JoinOn, tfp_CTables const & ...p_Tables)
	{
		return fg_SqlHashJoinOn<tf_iRightTable>(_Hash, TCSqlJoinOnCompare<tf_pLeftMember, tf_pRightMember, ESqlPredicateType::mc_EqualParameter>{}, p_Tables...);
	}

	template <umint tf_iRightTable, typename ...tfp_CPredicates, typename ...tfp_CTables>
	constexpr uint64 fg_SqlHashJoinOn(uint64 _Hash, TCSqlJoinOnAll<tfp_CPredicates...> const &_JoinOn, tfp_CTables const & ...p_Tables)
	{
		((_Hash = fg_SqlHashJoinOn<tf_iRightTable>(_Hash, tfp_CPredicates{}, p_Tables...)), ...);

		return _Hash;
	}

	template <typename ...tfp_CTerms, umint ...tfp_iTerms, typename ...tfp_CTables>
	constexpr uint64 fg_SqlHashJoinTerms(uint64 _Hash, TCSqlJoinTerms<tfp_CTerms...> const &_Terms, NMeta::TCIndices<tfp_iTerms...> _TermIndices, tfp_CTables const & ...p_Tables)
	{
		((_Hash = fg_SqlHashMixValue(_Hash, uint64(tfp_CTerms::mc_JoinType)), _Hash = fg_SqlHashJoinOn<tfp_iTerms + 1>(_Hash, typename tfp_CTerms::CJoinOn{}, p_Tables...)), ...);

		return _Hash;
	}

	template <ESqlJoinType tf_JoinType, typename tf_CLeftTable, typename tf_CRightTable, typename tf_CJoinOn>
	constexpr CSqlQueryID fg_SqlPreparedJoinSelectQueryID(tf_CLeftTable const &_LeftTable, tf_CRightTable const &_RightTable, tf_CJoinOn const &_JoinOn)
	{
		uint64 Hash = gc_SqlHashSeed;
		Hash = fg_SqlHashMixValue(Hash, uint64(ESqlQueryTag::mc_JoinSelect));
		Hash = fg_SqlHashMixValue(Hash, uint64(tf_JoinType));
		Hash = fg_SqlHashTableColumns(fg_SqlHashMixValue(Hash, _LeftTable.m_NameHash), _LeftTable);
		Hash = fg_SqlHashTableColumns(fg_SqlHashMixValue(Hash, _RightTable.m_NameHash), _RightTable);
		Hash = fg_SqlHashJoinOn<1>(Hash, _JoinOn, _LeftTable, _RightTable);

		return {Hash};
	}

	template
	<
		ESqlJoinType tf_FirstJoinType
		, ESqlJoinType tf_SecondJoinType
		, typename tf_CLeftTable
		, typename tf_CMiddleTable
		, typename tf_CRightTable
		, typename tf_CFirstJoinOn
		, typename tf_CSecondJoinOn
	>
	constexpr auto fg_SqlPreparedJoin3SelectQueryID
		(
			tf_CLeftTable const &_LeftTable
			, tf_CMiddleTable const &_MiddleTable
			, tf_CRightTable const &_RightTable
			, tf_CFirstJoinOn const &_FirstJoinOn
			, tf_CSecondJoinOn const &_SecondJoinOn
		)
		-> CSqlQueryID
	{
		uint64 Hash = gc_SqlHashSeed;
		Hash = fg_SqlHashMixValue(Hash, uint64(ESqlQueryTag::mc_Join3Select));
		Hash = fg_SqlHashMixValue(Hash, uint64(tf_FirstJoinType));
		Hash = fg_SqlHashMixValue(Hash, uint64(tf_SecondJoinType));
		Hash = fg_SqlHashTableColumns(fg_SqlHashMixValue(Hash, _LeftTable.m_NameHash), _LeftTable);
		Hash = fg_SqlHashTableColumns(fg_SqlHashMixValue(Hash, _MiddleTable.m_NameHash), _MiddleTable);
		Hash = fg_SqlHashTableColumns(fg_SqlHashMixValue(Hash, _RightTable.m_NameHash), _RightTable);
		Hash = fg_SqlHashJoinOn<1>(Hash, _FirstJoinOn, _LeftTable, _MiddleTable, _RightTable);
		Hash = fg_SqlHashJoinOn<2>(Hash, _SecondJoinOn, _LeftTable, _MiddleTable, _RightTable);

		return {Hash};
	}

	template <typename ...tfp_CTerms, typename ...tfp_CTables>
	constexpr CSqlQueryID fg_SqlPreparedJoinNSelectQueryID(TCSqlJoinTerms<tfp_CTerms...> const &_Terms, tfp_CTables const & ...p_Tables)
	{
		// Join operands are template arguments, so a default-constructed join condition carries everything the hash needs.
		uint64 Hash = gc_SqlHashSeed;
		Hash = fg_SqlHashMixValue(Hash, uint64(ESqlQueryTag::mc_JoinNSelect));
		((Hash = fg_SqlHashTableColumns(fg_SqlHashMixValue(Hash, p_Tables.m_NameHash), p_Tables)), ...);
		Hash = fg_SqlHashJoinTerms(Hash, _Terms, NMeta::TCConsecutiveIndices<sizeof...(tfp_CTerms)>(), p_Tables...);

		return {Hash};
	}

	template <auto &tf_LeftSelect, auto &tf_RightSelect, ESqlSetOperationType tf_Type>
	constexpr CSqlQueryID fg_SqlPreparedSetSelectQueryID()
	{
		uint64 Hash = gc_SqlHashSeed;
		Hash = fg_SqlHashMixValue(Hash, uint64(ESqlQueryTag::mc_SetSelect));
		Hash = fg_SqlHashMixValue(Hash, uint64(tf_Type));
		Hash = fg_SqlHashMixValue(Hash, tf_LeftSelect.m_QueryID.m_Value);
		Hash = fg_SqlHashMixValue(Hash, tf_RightSelect.m_QueryID.m_Value);

		return {Hash};
	}

	template <typename tf_CTable, typename tf_CPredicate, typename tf_CSet>
	constexpr CSqlQueryID fg_SqlPreparedUpdateQueryID(tf_CTable const &_Table, tf_CPredicate const &_Predicate, tf_CSet const &_Set)
	{
		uint64 Hash = gc_SqlHashSeed;
		Hash = fg_SqlHashMixValue(Hash, uint64(ESqlQueryTag::mc_Update));
		Hash = fg_SqlHashMixValue(Hash, _Table.m_NameHash);
		Hash = fg_SqlHashNode(Hash, _Table, _Set);
		Hash = fg_SqlHashNode(Hash, _Table, _Predicate);

		return {Hash};
	}

	template <typename tf_CTable, typename tf_CPredicate>
	constexpr CSqlQueryID fg_SqlPreparedDeleteQueryID(tf_CTable const &_Table, tf_CPredicate const &_Predicate)
	{
		uint64 Hash = gc_SqlHashSeed;
		Hash = fg_SqlHashMixValue(Hash, uint64(ESqlQueryTag::mc_Delete));
		Hash = fg_SqlHashMixValue(Hash, _Table.m_NameHash);
		Hash = fg_SqlHashNode(Hash, _Table, _Predicate);

		return {Hash};
	}

	template <typename tf_CTable, typename tf_CConflict, typename tf_CUpdate>
	constexpr CSqlQueryID fg_SqlPreparedUpsertQueryID(tf_CTable const &_Table, tf_CConflict const &_Conflict, tf_CUpdate const &_Update)
	{
		uint64 Hash = gc_SqlHashSeed;
		Hash = fg_SqlHashMixValue(Hash, uint64(ESqlQueryTag::mc_Upsert));
		Hash = fg_SqlHashMixValue(Hash, _Table.m_NameHash);
		Hash = fg_SqlHashTableColumns(Hash, _Table);
		Hash = fg_SqlHashNode(Hash, _Table, _Conflict);
		Hash = fg_SqlHashNode(Hash, _Table, _Update);

		return {Hash};
	}

	template <auto ...tfp_pMembers, typename tf_CTable>
	constexpr CSqlQueryID fg_SqlPreparedInsertQueryID(tf_CTable const &_Table)
	{
		// With an empty member pack, the table's layout and column flags determine the implicit insert list.
		uint64 Hash = gc_SqlHashSeed;
		Hash = fg_SqlHashMixValue(Hash, uint64(ESqlQueryTag::mc_Insert));
		Hash = fg_SqlHashMixValue(Hash, _Table.m_NameHash);
		if constexpr (sizeof...(tfp_pMembers) == 0)
			Hash = fg_SqlHashTableColumns(Hash, _Table);
		else
			((Hash = fg_SqlHashMixValue(Hash, fg_SqlColumnHashForMember(_Table, tfp_pMembers))), ...);

		return {Hash};
	}
}
