// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

namespace NMib::NSQL::NPrivate
{
	template <typename tf_CRow>
	CSqlRowDataPointer fg_SqlCreateRowData()
	{
		return NStorage::TCUniquePointer<ICRowData>(fg_Construct<TCRowData<tf_CRow>>());
	}

	template <typename tf_CRow, typename tf_CMember>
	umint fg_SqlMemberOffset(tf_CMember tf_CRow:: *_pMember)
	{
		TCRowData<tf_CRow> Row;

		return umint(reinterpret_cast<uint8 *>(&(Row.m_Data.*_pMember)) - reinterpret_cast<uint8 *>(static_cast<ICRowData *>(&Row)));
	}

	template <typename tf_CProjectionRow, umint tf_iMember>
	umint fg_SqlProjectionMemberOffset()
	{
		TCRowData<tf_CProjectionRow> Row;
		if constexpr
		(
			requires
			{
				fg_Get<tf_iMember>(Row.m_Data);
			}
		)
		{
			return umint(reinterpret_cast<uint8 *>(&fg_Get<tf_iMember>(Row.m_Data)) - reinterpret_cast<uint8 *>(static_cast<ICRowData *>(&Row)));
		}
		else
		{
			static_assert(tf_iMember == 0, "SQL scalar projection row can only map one selected member");

			return umint(reinterpret_cast<uint8 *>(&Row.m_Data) - reinterpret_cast<uint8 *>(static_cast<ICRowData *>(&Row)));
		}
	}

	template <typename tf_CJoinedRow, umint tf_iRow, typename tf_CRow, typename tf_CMember>
	umint fg_SqlJoinedRowMemberOffset(tf_CMember tf_CRow:: *_pMember)
	{
		TCRowData<tf_CJoinedRow> Row;

		return umint(reinterpret_cast<uint8 *>(&(fg_Get<tf_iRow>(Row.m_Data).*_pMember)) - reinterpret_cast<uint8 *>(static_cast<ICRowData *>(&Row)));
	}

	template <typename tf_CRow, typename tf_CMember>
	CSqlRowFieldMapping fg_SqlRowFieldMapping(TCSqlColumn<tf_CRow, tf_CMember> const &_Column)
	{
		using CMember = typename TCSqlColumn<tf_CRow, tf_CMember>::CMember;
		using CStoredMember = typename TCSqlColumn<tf_CRow, tf_CMember>::CStoredMember;
		using CTraits = TCSqlTypeTraits<CStoredMember>;

		static_assert(CTraits::mc_bSupported, "Unsupported SQL row field type");

		return
			{
				.m_ColumnName = _Column.f_Name()
				, .m_ValueType = CTraits::mc_ValueType
				, .m_bNullable = _Column.f_IsNullable()
				, .m_Offset = fg_SqlMemberOffset(_Column.m_pMember)
				, .m_fSetValue = &fg_SqlSetRowFieldValue<CMember>
			}
		;
	}

	template <typename tf_CTable>
	CSqlRowMapping fg_SqlRowMapping(tf_CTable const &_Table)
	{
		using CRow = typename tf_CTable::CRow;

		CSqlRowMapping Mapping;
		Mapping.m_fCreateRow = &fg_SqlCreateRowData<CRow>;
		_Table.f_ForEachColumn
			(
				[&](auto const & ...p_Columns)
				{
					(
						[&]
						{
							Mapping.m_Fields.f_InsertLast(fg_SqlRowFieldMapping(p_Columns));
						}
						()
						, ...
					);
				}
			)
		;

		return Mapping;
	}

	template <typename tf_CTable, typename tf_CMember>
	NStr::CStr fg_SqlColumnNameForMember(tf_CTable const &_Table, tf_CMember tf_CTable::CRow:: *_pMember);

	template <typename tf_CProjectionRow, umint tf_iProjectionMember, typename tf_CTable, typename tf_CMember>
	void fg_SqlAppendProjectionColumn(CSqlPreparedSelectStatementDescription &_Description, tf_CTable const &_Table, tf_CMember tf_CTable::CRow:: *_pMember)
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
									using CProjectionMember = typename TCSqlProjectionMemberType<tf_CProjectionRow, tf_iProjectionMember>::CType;

									auto Field = fg_SqlRowFieldMapping(p_Columns);
									Field.m_Offset = fg_SqlProjectionMemberOffset<tf_CProjectionRow, tf_iProjectionMember>();
									Field.m_fSetValue = &fg_SqlSetRowFieldValue<CProjectionMember>;

									_Description.m_SelectColumns.f_InsertLast(p_Columns.f_Name());
									_Description.m_RowMapping.m_Fields.f_InsertLast(fg_Move(Field));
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

	inline CSqlSelectExpressionDescription fg_SqlSelectExpressionDescription(TCSqlAggregateExpression<ESqlSelectExpressionType::mc_Count, nullptr> const &_Expression)
	{
		return {.m_Type = ESqlSelectExpressionType::mc_Count};
	}

	template <typename tf_CTable>
	CSqlSelectExpressionDescription fg_SqlSelectExpressionDescription(tf_CTable const &_Table, TCSqlAggregateExpression<ESqlSelectExpressionType::mc_Count, nullptr> const &_Expression)
	{
		return fg_SqlSelectExpressionDescription(TCSqlAggregateExpression<ESqlSelectExpressionType::mc_Count, nullptr>{});
	}

	template <auto tf_pMember, typename tf_CTable>
	CSqlSelectExpressionDescription fg_SqlSelectExpressionDescription(tf_CTable const &_Table, TCSqlColumnExpression<tf_pMember> const &_Expression)
	{
		return
			{
				.m_Type = ESqlSelectExpressionType::mc_Column
				, .m_ColumnName = fg_SqlColumnNameForMember(_Table, tf_pMember)
			}
		;
	}

	template <ESqlSelectExpressionType tf_Type, auto tf_pMember, typename tf_CTable>
	CSqlSelectExpressionDescription fg_SqlSelectExpressionDescription(tf_CTable const &_Table, TCSqlAggregateExpression<tf_Type, tf_pMember> const &_Expression)
	{
		// The backend needs the declared result type when SQL widens it. PostgreSQL SUM(bigint), for example, returns NUMERIC.
		return
			{
				.m_Type = tf_Type
				, .m_ColumnName = fg_SqlColumnNameForMember(_Table, tf_pMember)
				, .m_ResultType = TCSqlValueType<typename TCSqlExpressionResultType<TCSqlAggregateExpression<tf_Type, tf_pMember>>::CType>::mc_Type
			}
		;
	}

	template <ESqlSelectExpressionType tf_Type, auto tf_pLeftMember, auto tf_pRightMember, typename tf_CTable>
	CSqlSelectExpressionDescription fg_SqlSelectExpressionDescription(tf_CTable const &_Table, TCSqlBinaryColumnExpression<tf_Type, tf_pLeftMember, tf_pRightMember> const &_Expression)
	{
		return
			{
				.m_Type = tf_Type
				, .m_LeftColumnName = fg_SqlColumnNameForMember(_Table, tf_pLeftMember)
				, .m_RightColumnName = fg_SqlColumnNameForMember(_Table, tf_pRightMember)
				, .m_ResultType = TCSqlValueType<typename TCSqlExpressionResultType<TCSqlBinaryColumnExpression<tf_Type, tf_pLeftMember, tf_pRightMember>>::CType>::mc_Type
			}
		;
	}

	template <ESqlSelectExpressionType tf_Type, auto tf_pMember, typename tf_CTable>
	CSqlSelectExpressionDescription fg_SqlSelectExpressionDescription(tf_CTable const &_Table, TCSqlUnaryColumnExpression<tf_Type, tf_pMember> const &_Expression)
	{
		return
			{
				.m_Type = tf_Type
				, .m_ColumnName = fg_SqlColumnNameForMember(_Table, tf_pMember)
			}
		;
	}

	template <auto &tf_FunctionName, auto tf_pMember, typename tf_CTable>
	CSqlSelectExpressionDescription fg_SqlSelectExpressionDescription(tf_CTable const &_Table, TCSqlBackendFunctionExpression<tf_FunctionName, tf_pMember> const &_Expression)
	{
		return
			{
				.m_Type = ESqlSelectExpressionType::mc_BackendFunction
				, .m_ColumnName = fg_SqlColumnNameForMember(_Table, tf_pMember)
				, .m_FunctionName = tf_FunctionName.m_Str
			}
		;
	}

	template <auto tf_pResultMember, typename tf_CExpression, typename tf_CTable>
	CSqlSelectExpressionDescription fg_SqlSelectExpressionDescription(tf_CTable const &_Table, TCSqlAliasedExpression<tf_pResultMember, tf_CExpression> const &_Expression)
	{
		return fg_SqlSelectExpressionDescription(_Table, _Expression.m_Expression);
	}

	template <typename tf_CProjectionRow, umint tf_iProjectionMember>
	void fg_SqlAppendAggregateExpression(CSqlPreparedSelectStatementDescription &_Description, CSqlSelectExpressionDescription &&_ExpressionDescription)
	{
		using CProjectionMember = typename TCSqlProjectionMemberType<tf_CProjectionRow, tf_iProjectionMember>::CType;

		CSqlRowFieldMapping Field;
		Field.m_ColumnName = _ExpressionDescription.m_ColumnName;
		Field.m_ValueType = TCSqlValueType<CProjectionMember>::mc_Type;
		Field.m_bNullable = NStorage::cIsOptional<CProjectionMember>;
		Field.m_Offset = fg_SqlProjectionMemberOffset<tf_CProjectionRow, tf_iProjectionMember>();
		Field.m_fSetValue = &fg_SqlSetRowFieldValue<CProjectionMember>;

		_Description.m_SelectExpressions.f_InsertLast(fg_Move(_ExpressionDescription));
		_Description.m_RowMapping.m_Fields.f_InsertLast(fg_Move(Field));
	}

	template <typename tf_CProjectionRow, umint tf_iProjectionMember, typename tf_CTable, typename tf_CExpression>
	void fg_SqlAppendSelectExpression(CSqlPreparedSelectStatementDescription &_Description, tf_CTable const &_Table, tf_CExpression const &_Expression)
	{
		fg_SqlAppendAggregateExpression<tf_CProjectionRow, tf_iProjectionMember>(_Description, fg_SqlSelectExpressionDescription(_Table, _Expression));
	}

	template <typename tf_CProjectionRow, umint tf_iProjectionMember, typename tf_CTable, auto tf_pResultMember, typename tf_CExpression>
	auto fg_SqlAppendSelectExpression
		(
			CSqlPreparedSelectStatementDescription &_Description
			, tf_CTable const &_Table
			, TCSqlAliasedExpression<tf_pResultMember, tf_CExpression> const &_Expression
		)
		-> void
	{
		using CProjectionMember = typename TCSqlMemberPointerTraits<tf_pResultMember>::CMember;

		CSqlRowFieldMapping Field;
		Field.m_ValueType = TCSqlValueType<CProjectionMember>::mc_Type;
		Field.m_bNullable = NStorage::cIsOptional<CProjectionMember>;
		Field.m_Offset = fg_SqlMemberOffset(tf_pResultMember);
		Field.m_fSetValue = &fg_SqlSetRowFieldValue<CProjectionMember>;

		_Description.m_SelectExpressions.f_InsertLast(fg_SqlSelectExpressionDescription(_Table, _Expression.m_Expression));
		_Description.m_RowMapping.m_Fields.f_InsertLast(fg_Move(Field));
	}

	template <typename tf_CJoinedRow, umint tf_iTable, typename tf_CTable, typename tf_CMember>
	void fg_SqlAppendJoinedRowColumn(CSqlPreparedSelectStatementDescription &_Description, tf_CTable const &_Table, tf_CMember tf_CTable::CRow:: *_pMember)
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
									auto Field = fg_SqlRowFieldMapping(p_Columns);
									Field.m_Offset = fg_SqlJoinedRowMemberOffset<tf_CJoinedRow, tf_iTable>(_pMember);

									_Description.m_QualifiedSelectColumns.f_InsertLast({.m_iTable = tf_iTable, .m_ColumnName = p_Columns.f_Name()});
									_Description.m_RowMapping.m_Fields.f_InsertLast(fg_Move(Field));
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

	template <typename tf_CJoinedRow, umint tf_iTable, typename tf_CTable>
	void fg_SqlApplyJoinedRowTableColumns(CSqlPreparedSelectStatementDescription &_Description, tf_CTable const &_Table)
	{
		_Table.f_ForEachColumn
			(
				[&](auto const & ...p_Columns)
				{
					(fg_SqlAppendJoinedRowColumn<tf_CJoinedRow, tf_iTable>(_Description, _Table, p_Columns.m_pMember), ...);
				}
			)
		;
	}

	template <typename tf_CJoinedRow, typename tf_CLeftTable, typename tf_CRightTable>
	void fg_SqlApplyJoinedRowColumns(CSqlPreparedSelectStatementDescription &_Description, tf_CLeftTable const &_LeftTable, tf_CRightTable const &_RightTable)
	{
		_Description.m_SelectColumns.f_Clear();
		_Description.m_QualifiedSelectColumns.f_Clear();
		_Description.m_SelectExpressions.f_Clear();
		_Description.m_RowMapping.m_Fields.f_Clear();
		_Description.m_RowMapping.m_fCreateRow = &fg_SqlCreateRowData<tf_CJoinedRow>;
		fg_SqlApplyJoinedRowTableColumns<tf_CJoinedRow, 0>(_Description, _LeftTable);
		fg_SqlApplyJoinedRowTableColumns<tf_CJoinedRow, 1>(_Description, _RightTable);
	}

	template <typename tf_CJoinedRow, typename tf_CLeftTable, typename tf_CMiddleTable, typename tf_CRightTable>
	auto fg_SqlApplyJoinedRowColumns
		(
			CSqlPreparedSelectStatementDescription &_Description
			, tf_CLeftTable const &_LeftTable
			, tf_CMiddleTable const &_MiddleTable
			, tf_CRightTable const &_RightTable
		)
		-> void
	{
		_Description.m_SelectColumns.f_Clear();
		_Description.m_QualifiedSelectColumns.f_Clear();
		_Description.m_SelectExpressions.f_Clear();
		_Description.m_RowMapping.m_Fields.f_Clear();
		_Description.m_RowMapping.m_fCreateRow = &fg_SqlCreateRowData<tf_CJoinedRow>;
		fg_SqlApplyJoinedRowTableColumns<tf_CJoinedRow, 0>(_Description, _LeftTable);
		fg_SqlApplyJoinedRowTableColumns<tf_CJoinedRow, 1>(_Description, _MiddleTable);
		fg_SqlApplyJoinedRowTableColumns<tf_CJoinedRow, 2>(_Description, _RightTable);
	}

	template <typename tf_CJoinedRow, typename tf_CTables, umint ...tfp_iTables>
	void fg_SqlApplyJoinedRowColumns(CSqlPreparedSelectStatementDescription &_Description, tf_CTables const &_Tables, NMeta::TCIndices<tfp_iTables...> _TableIndices)
	{
		_Description.m_SelectColumns.f_Clear();
		_Description.m_QualifiedSelectColumns.f_Clear();
		_Description.m_SelectExpressions.f_Clear();
		_Description.m_RowMapping.m_Fields.f_Clear();
		_Description.m_RowMapping.m_fCreateRow = &fg_SqlCreateRowData<tf_CJoinedRow>;
		(fg_SqlApplyJoinedRowTableColumns<tf_CJoinedRow, tfp_iTables>(_Description, fg_Get<tfp_iTables>(_Tables)), ...);
	}

	template <typename tf_CJoinedRow, typename ...tfp_CTables>
	void fg_SqlApplyJoinedRowColumns(CSqlPreparedSelectStatementDescription &_Description, NStorage::TCTuple<tfp_CTables const & ...> const &_Tables)
	{
		fg_SqlApplyJoinedRowColumns<tf_CJoinedRow>(_Description, _Tables, NMeta::TCConsecutiveIndices<sizeof...(tfp_CTables)>());
	}

	template <typename tf_CProjectionRow, typename tf_CTable, auto ...tfp_pMembers, umint ...tfp_iMembers>
	void fg_SqlApplyProjectionColumns(CSqlPreparedSelectStatementDescription &_Description, tf_CTable const &_Table, NMeta::TCIndices<tfp_iMembers...> _MemberIndices)
	{
		_Description.m_SelectColumns.f_Clear();
		_Description.m_QualifiedSelectColumns.f_Clear();
		_Description.m_SelectExpressions.f_Clear();
		_Description.m_RowMapping.m_Fields.f_Clear();
		_Description.m_RowMapping.m_fCreateRow = &fg_SqlCreateRowData<tf_CProjectionRow>;
		(fg_SqlAppendProjectionColumn<tf_CProjectionRow, tfp_iMembers>(_Description, _Table, tfp_pMembers), ...);
	}

	template <typename tf_CProjectionRow, typename tf_CTable, typename ...tfp_CExpressions, umint ...tfp_iExpressions>
	auto fg_SqlApplyAggregateExpressions
		(
			CSqlPreparedSelectStatementDescription &_Description
			, tf_CTable const &_Table
			, TCSqlSelectedExpressions<tfp_CExpressions...> const &_Expressions
			, NMeta::TCIndices<tfp_iExpressions...> _ExpressionIndices
		)
		-> void
	{
		_Description.m_SelectColumns.f_Clear();
		_Description.m_QualifiedSelectColumns.f_Clear();
		_Description.m_SelectExpressions.f_Clear();
		_Description.m_RowMapping.m_Fields.f_Clear();
		_Description.m_RowMapping.m_fCreateRow = &fg_SqlCreateRowData<tf_CProjectionRow>;
		(fg_SqlAppendSelectExpression<tf_CProjectionRow, tfp_iExpressions>(_Description, _Table, tfp_CExpressions{}), ...);
	}

	enum class ESqlQueryTag : uint64
	{
		mc_Select = 1
		, mc_ProjectedSelect
		, mc_JoinSelect
		, mc_Join3Select
		, mc_JoinNSelect
		, mc_SetSelect
		, mc_Insert
		, mc_Update
		, mc_Delete
		, mc_Upsert
	};
}
