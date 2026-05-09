// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

namespace NMib::NSQL::NPrivate
{
	template <auto tf_pMember, typename tf_CColumn>
	constexpr bool fg_SqlPreparedInsertColumnIsSelectedByMember(tf_CColumn const &_Column)
	{
		if constexpr
		(
			requires
			{
				_Column.m_pMember == tf_pMember;
			}
		)
		{
			return _Column.m_pMember == tf_pMember;
		}
		else
			return false;
	}

	template <typename tf_CColumn, auto ...tfp_pMembers>
	constexpr bool fg_SqlPreparedInsertColumnIsSelected(tf_CColumn const &_Column)
	{
		if constexpr (sizeof...(tfp_pMembers) == 0)
			return fg_SqlPreparedInsertColumnIsImplicitlySelected(_Column);
		else
			return (fg_SqlPreparedInsertColumnIsSelectedByMember<tfp_pMembers>(_Column) || ...);
	}

	template <typename tf_CRow, typename tf_CMember>
	void fg_SqlAppendInsertColumnValue(CSqlInsertOperation &_Operation, TCSqlColumn<tf_CRow, tf_CMember> const &_Column, tf_CRow &&_Row)
	{
		_Operation.m_Values.f_InsertLast({.m_ColumnName = _Column.f_Name(), .m_Value = fg_SqlValue(fg_Move(_Column.f_Value(_Row)))});
	}

	template <typename tf_CRow, typename tf_CMember>
	void fg_SqlAppendInsertValue(CSqlInsertOperation &_Operation, TCSqlColumn<tf_CRow, tf_CMember> const &_Column, tf_CRow &&_Row)
	{
		if (!fg_SqlPreparedInsertColumnIsImplicitlySelected(_Column))
			return;

		fg_SqlAppendInsertColumnValue(_Operation, _Column, fg_Forward<tf_CRow>(_Row));
	}

	template <auto ...tp_pMembers>
	struct TCSqlPreparedInsertValueAppender;

	template <>
	struct TCSqlPreparedInsertValueAppender<>
	{
		template <typename tf_CTable>
		static void fs_Append(CSqlInsertOperation &_Operation, tf_CTable const &_Table)
		{
		}
	};

	template <auto t_pMember, auto ...tp_pMembers>
	struct TCSqlPreparedInsertValueAppender<t_pMember, tp_pMembers...>
	{
		template <typename tf_CTable, typename tf_CValue, typename ...tfp_CValues>
		static void fs_Append(CSqlInsertOperation &_Operation, tf_CTable const &_Table, tf_CValue &&_Value, tfp_CValues && ...p_Values)
		{
			using CMember = typename TCSqlMemberPointerTraits<t_pMember>::CMember;
			_Operation.m_Values.f_InsertLast({.m_ColumnName = fg_SqlColumnNameForMember(_Table, t_pMember), .m_Value = fg_SqlCoercedValue<CMember>(fg_Forward<tf_CValue>(_Value))});
			TCSqlPreparedInsertValueAppender<tp_pMembers...>::fs_Append(_Operation, _Table, fg_Forward<tfp_CValues>(p_Values)...);
		}
	};

	template <umint tf_iValue, typename tf_COperation, typename tf_CColumn, typename tf_CValue, typename ...tfp_CValues>
	void fg_SqlAppendPreparedInsertValueAt(tf_COperation &_Operation, tf_CColumn const &_Column, tf_CValue &&_Value, tfp_CValues && ...p_Values)
	{
		if constexpr (tf_iValue == 0)
		{
			using CMember = typename NTraits::TCRemoveReferenceAndQualifiers<tf_CColumn>::CMember;
			_Operation.m_Values.f_InsertLast({.m_ColumnName = _Column.f_Name(), .m_Value = fg_SqlCoercedValue<CMember>(fg_Forward<tf_CValue>(_Value))});
		}
		else
			fg_SqlAppendPreparedInsertValueAt<tf_iValue - 1>(_Operation, _Column, fg_Forward<tfp_CValues>(p_Values)...);
	}

	template <umint tf_iValue, typename tf_COperation, typename tf_CColumn>
	bool fg_SqlAppendTableInsertValueAt(tf_COperation &_Operation, tf_CColumn const &_Column, umint _iValue)
	{
		return false;
	}

	template <umint tf_iValue, typename tf_COperation, typename tf_CColumn, typename tf_CValue, typename ...tfp_CValues>
	bool fg_SqlAppendTableInsertValueAt(tf_COperation &_Operation, tf_CColumn const &_Column, umint _iValue, tf_CValue &&_Value, tfp_CValues && ...p_Values)
	{
		if (_iValue == tf_iValue)
		{
			using CMember = typename NTraits::TCRemoveReferenceAndQualifiers<tf_CColumn>::CMember;
			_Operation.m_Values.f_InsertLast({.m_ColumnName = _Column.f_Name(), .m_Value = fg_SqlCoercedValue<CMember>(fg_Forward<tf_CValue>(_Value))});
			return true;
		}

		return fg_SqlAppendTableInsertValueAt<tf_iValue + 1>(_Operation, _Column, _iValue, fg_Forward<tfp_CValues>(p_Values)...);
	}

	template <typename tf_CTable, umint tf_iColumn, umint tf_iValue, typename tf_COperation, typename ...tfp_CValues>
	void fg_SqlAppendTableInsertColumns(tf_COperation &_Operation, tf_CTable const &_Table, tfp_CValues && ...p_Values)
	{
		if constexpr (tf_iValue != sizeof...(tfp_CValues))
		{
			auto const &Column = fg_Get<tf_iColumn>(_Table.m_Columns.m_Columns);
			fg_SqlAppendPreparedInsertValueAt<tf_iValue>(_Operation, Column, fg_Forward<tfp_CValues>(p_Values)...);
			fg_SqlAppendTableInsertColumns<tf_CTable, tf_iColumn + 1, tf_iValue + 1>(_Operation, _Table, fg_Forward<tfp_CValues>(p_Values)...);
		}
	}

	template <auto &tf_Table, umint tf_iColumn, umint tf_iValue, typename tf_COperation, typename ...tfp_CValues>
	void fg_SqlAppendImplicitInsertColumns(tf_COperation &_Operation, tfp_CValues && ...p_Values)
	{
		if constexpr (tf_iColumn != NTraits::TCDecay<decltype(tf_Table)>::mc_nColumns)
		{
			constexpr auto const &c_Column = fg_Get<tf_iColumn>(tf_Table.m_Columns.m_Columns);
			if constexpr (fg_SqlPreparedInsertColumnIsImplicitlySelected(c_Column) && tf_iValue != sizeof...(tfp_CValues))
			{
				fg_SqlAppendPreparedInsertValueAt<tf_iValue>(_Operation, c_Column, fg_Forward<tfp_CValues>(p_Values)...);
				fg_SqlAppendImplicitInsertColumns<tf_Table, tf_iColumn + 1, tf_iValue + 1>(_Operation, fg_Forward<tfp_CValues>(p_Values)...);
			}
			else
				fg_SqlAppendImplicitInsertColumns<tf_Table, tf_iColumn + 1, tf_iValue>(_Operation, fg_Forward<tfp_CValues>(p_Values)...);
		}
	}

	template <auto &tf_PreparedInsert, umint tf_iColumn, umint tf_iValue, typename ...tfp_CValues>
	void fg_SqlAppendPreparedInsertColumns(CSqlInsertOperation &_Operation, tfp_CValues && ...p_Values)
	{
		using CPreparedInsert = NTraits::TCDecay<decltype(tf_PreparedInsert)>;
		if constexpr (tf_iColumn == CPreparedInsert::CTable::mc_nColumns)
			static_assert(tf_iValue == sizeof...(tfp_CValues), "Prepared insert value count must match selected columns");
		else
		{
			constexpr auto const &c_Column = fg_Get<tf_iColumn>(tf_PreparedInsert.m_Table.m_Columns.m_Columns);
			if constexpr (fg_SqlPreparedInsertColumnIsSelected<NTraits::TCRemoveReferenceAndQualifiers<decltype(c_Column)>>(c_Column))
			{
				fg_SqlAppendPreparedInsertValueAt<tf_iValue>(_Operation, c_Column, fg_Forward<tfp_CValues>(p_Values)...);
				fg_SqlAppendPreparedInsertColumns<tf_PreparedInsert, tf_iColumn + 1, tf_iValue + 1>(_Operation, fg_Forward<tfp_CValues>(p_Values)...);
			}
			else
				fg_SqlAppendPreparedInsertColumns<tf_PreparedInsert, tf_iColumn + 1, tf_iValue>(_Operation, fg_Forward<tfp_CValues>(p_Values)...);
		}
	}

	template <auto tf_pMember, typename tf_CTable, typename tf_CRow>
	void fg_SqlAppendInsertRowMemberValue(CSqlInsertOperation &_Operation, tf_CTable const &_Table, tf_CRow &&_Row)
	{
		_Table.f_ForEachColumn
			(
				[&](auto const & ...p_Columns)
				{
					(
						[&]
						{
							if constexpr (requires { p_Columns.m_pMember == tf_pMember; })
							{
								if (p_Columns.m_pMember == tf_pMember)
									fg_SqlAppendInsertColumnValue(_Operation, p_Columns, fg_Forward<tf_CRow>(_Row));
							}
						}
						()
						, ...
					);
				}
			)
		;
	}

	template <auto &tf_PreparedInsert, typename tf_CRow>
	void fg_SqlAppendPreparedInsertRow(CSqlInsertOperation &_Operation, tf_CRow &&_Row)
	{
		using CPreparedInsert = NTraits::TCDecay<decltype(tf_PreparedInsert)>;
		[&]<auto ...tfp_pMembers>(TCSqlPreparedInsert<typename CPreparedInsert::CTable, tfp_pMembers...> const *_pPreparedInsert)
		{
			if constexpr (sizeof...(tfp_pMembers) > 0)
				(fg_SqlAppendInsertRowMemberValue<tfp_pMembers>(_Operation, tf_PreparedInsert.m_Table, fg_Forward<tf_CRow>(_Row)), ...);
			else
			{
				tf_PreparedInsert.m_Table.f_ForEachColumn
					(
						[&](auto const & ...p_Columns)
						{
							(
								[&]
								{
									if (!fg_SqlPreparedInsertColumnIsImplicitlySelected(p_Columns))
										return;

									fg_SqlAppendInsertColumnValue(_Operation, p_Columns, fg_Forward<tf_CRow>(_Row));
								}
								()
								, ...
							);
						}
					)
				;
			}
		}
		(&tf_PreparedInsert);
	}

	template <auto &tf_PreparedInsert, typename tf_CValue>
	void fg_SqlAppendPreparedInsertImplicit(CSqlInsertOperation &_Operation, tf_CValue &&_Value)
	{
		if constexpr (fg_SqlPreparedInsertImplicitRowValueMatches<tf_PreparedInsert, tf_CValue>())
			fg_SqlAppendPreparedInsertRow<tf_PreparedInsert>(_Operation, fg_Forward<tf_CValue>(_Value));
		else
			fg_SqlAppendPreparedInsertColumns<tf_PreparedInsert, 0, 0>(_Operation, fg_Forward<tf_CValue>(_Value));
	}

	template <auto &tf_PreparedInsert, typename tf_CValue0, typename tf_CValue1, typename ...tfp_CValues>
	void fg_SqlAppendPreparedInsertImplicit(CSqlInsertOperation &_Operation, tf_CValue0 &&_Value0, tf_CValue1 &&_Value1, tfp_CValues && ...p_Values)
	{
		fg_SqlAppendPreparedInsertColumns<tf_PreparedInsert, 0, 0>(_Operation, fg_Forward<tf_CValue0>(_Value0), fg_Forward<tf_CValue1>(_Value1), fg_Forward<tfp_CValues>(p_Values)...);
	}

	template <typename tf_CTable>
	CSqlInsertOperation fg_SqlInsertOperation(tf_CTable const &_Table, typename tf_CTable::CRow &&_Row)
	{
		CSqlInsertOperation Operation;
		Operation.m_TableName = _Table.f_Name();
		_Table.f_ForEachColumn
			(
				[&](auto const & ...p_Columns)
				{
					(
						[&]
						{
							fg_SqlAppendInsertValue(Operation, p_Columns, fg_Move(_Row));
						}
						()
						, ...
					);
				}
			)
		;

		return Operation;
	}

	// This overload takes one value per column in declaration order. To omit generated columns, pass a row or use a prepared insert.
	template <typename tf_CTable, typename ...tfp_CValues>
	CSqlInsertOperation fg_SqlInsertOperation(tf_CTable const &_Table, tfp_CValues && ...p_Values)
		requires (fg_SqlTableInsertValuesMatch<tf_CTable, tfp_CValues...>())
	{
		CSqlInsertOperation Operation;
		Operation.m_TableName = _Table.f_Name();
		if constexpr (fg_SqlTableInsertValuesMatchFrom<tf_CTable, 0, tfp_CValues...>())
			fg_SqlAppendTableInsertColumns<tf_CTable, 0, 0>(Operation, _Table, fg_Forward<tfp_CValues>(p_Values)...);
		else
			fg_SqlAppendTableInsertColumns<tf_CTable, 1, 0>(Operation, _Table, fg_Forward<tfp_CValues>(p_Values)...);

		return Operation;
	}

	template <auto &tf_PreparedInsert>
	CSqlInsertOperation fg_SqlInsertOperationFromRow(typename NTraits::TCDecay<decltype(tf_PreparedInsert)>::CRow _Row)
	{
		CSqlInsertOperation Operation;
		Operation.m_TableName = tf_PreparedInsert.m_Table.f_Name();
		Operation.m_pDescription = &gc_SqlInsertOperationDescription<tf_PreparedInsert>;
		fg_SqlAppendPreparedInsertRow<tf_PreparedInsert>(Operation, fg_Move(_Row));

		return Operation;
	}

	template <auto &tf_PreparedInsert, typename ...tfp_CValues>
	CSqlInsertOperation fg_SqlInsertOperation(tfp_CValues && ...p_Values)
		requires (fg_SqlPreparedInsertValuesMatch<tf_PreparedInsert, tfp_CValues...>())
	{
		using CPreparedInsert = NTraits::TCDecay<decltype(tf_PreparedInsert)>;

		CSqlInsertOperation Operation;
		Operation.m_TableName = tf_PreparedInsert.m_Table.f_Name();
		Operation.m_pDescription = &gc_SqlInsertOperationDescription<tf_PreparedInsert>;
		[]
			<auto ...tfp_pMembers, typename ...tfp_CCallValues>
			(CSqlInsertOperation &o_Operation, TCSqlPreparedInsert<typename CPreparedInsert::CTable, tfp_pMembers...> const *_pPreparedInsert, tfp_CCallValues && ...p_CallValues)
		{
			if constexpr (sizeof...(tfp_pMembers) != 0)
				TCSqlPreparedInsertValueAppender<tfp_pMembers...>::fs_Append(o_Operation, tf_PreparedInsert.m_Table, fg_Forward<tfp_CCallValues>(p_CallValues)...);
			else if constexpr (sizeof...(tfp_CCallValues) != 0)
				fg_SqlAppendPreparedInsertImplicit<tf_PreparedInsert>(o_Operation, fg_Forward<tfp_CCallValues>(p_CallValues)...);
		}
		(Operation, &tf_PreparedInsert, fg_Forward<tfp_CValues>(p_Values)...);

		return Operation;
	}

	template <auto tf_pMember, auto &tf_PreparedInsert, typename ...tfp_CValues>
	CSqlInsertOperation fg_SqlInsertReturningOperation(tfp_CValues && ...p_Values)
		requires
		(
			fg_SqlPreparedInsertValuesMatch<tf_PreparedInsert, tfp_CValues...>()
			&& fg_SqlPreparedInsertGeneratedPrimaryKeyColumnCount<tf_PreparedInsert>() == 1
			&& fg_SqlTableMemberIsGeneratedPrimaryKey<tf_PreparedInsert.m_Table, tf_pMember>()
		)
	{
		using CMember = typename TCSqlMemberPointerTraits<tf_pMember>::CMember;
		using CStoredMember = NStorage::TCOptionalType<CMember>;
		using CTraits = TCSqlTypeTraits<CStoredMember>;

		auto Operation = fg_SqlInsertOperation<tf_PreparedInsert>(fg_Forward<tfp_CValues>(p_Values)...);
		Operation.m_ReturningColumnName = fg_SqlColumnNameForMember(tf_PreparedInsert.m_Table, tf_pMember);
		Operation.m_ReturningValueType = CTraits::mc_ValueType;
		Operation.m_bReturning = true;

		return Operation;
	}

	template <auto tf_pMember, typename tf_CTable>
	auto fg_SqlReturningMemberValue(CSqlValue &&_Value, tf_CTable const &_Table) -> NConcurrency::TCWrapped<typename TCSqlMemberPointerTraits<tf_pMember>::CMember>;

	template <auto tf_pMember, auto &tf_PreparedInsert>
	auto fg_SqlInsertReturningMemberValue(CSqlValue &&_Value) -> NConcurrency::TCWrapped<typename TCSqlMemberPointerTraits<tf_pMember>::CMember>
	{
		return fg_SqlReturningMemberValue<tf_pMember>(fg_Move(_Value), tf_PreparedInsert.m_Table);
	}

	template <auto tf_pMember, auto &tf_PreparedInsert, typename tf_CActor>
	auto fg_SqlInsertReturning(NConcurrency::TCActor<tf_CActor> _Actor, NConcurrency::TCWrapped<CSqlInsertOperation> _Operation)
		-> NConcurrency::TCFuture<typename TCSqlMemberPointerTraits<tf_pMember>::CMember>
	{
		// TCSqlTypeTraits::fs_FromSqlStorage can throw when converting a mapped member.
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		CSqlInsertOperation Operation = co_await fg_Move(_Operation);
		CSqlValue Value = co_await _Actor(&tf_CActor::f_InsertReturning, fg_Move(Operation));

		// A standalone insert can commit before the mapped type converts the result. Use an explicit transaction and roll it back if a conversion
		// failure must undo the insert.
		co_return fg_SqlInsertReturningMemberValue<tf_pMember, tf_PreparedInsert>(fg_Move(Value));
	}

	template <auto &tf_Table, auto tf_pIDMember, auto tf_pVersionMember, auto ...tfp_pSetMembers, typename tf_CActor>
	auto fg_SqlSave(NConcurrency::TCActor<tf_CActor> _Actor, typename NTraits::TCDecay<decltype(tf_Table)>::CRow _Row)
		-> NConcurrency::TCFuture<TCSqlSaveResult<typename NTraits::TCDecay<decltype(tf_Table)>::CRow>>
	{
		using CTable = NTraits::TCDecay<decltype(tf_Table)>;
		using CRow = typename CTable::CRow;
		using CID = typename TCSqlMemberPointerTraits<tf_pIDMember>::CMember;
		using CVersion = typename TCSqlMemberPointerTraits<tf_pVersionMember>::CMember;

		// TCSqlTypeTraits::fs_ToSqlStorage can throw while building the operations.
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		if (_Row.*tf_pIDMember == CID{})
		{
			// Insert a copy so the result can return the original row with its generated ID.
			_Row.*tf_pVersionMember = CVersion(1);
			_Row.*tf_pIDMember = co_await fg_SqlInsertReturning<tf_pIDMember, gc_SqlSaveInsert<tf_Table>>
				(
					_Actor
					, fg_SqlInsertReturningOperation<tf_pIDMember, gc_SqlSaveInsert<tf_Table>>(CRow(_Row))
				)
			;

			co_return TCSqlSaveResult<CRow>{.m_Result = ESqlSaveResult::mc_Inserted, .m_Row = fg_Move(_Row)};
		}

		CVersion OldVersion = _Row.*tf_pVersionMember;
		// Version rollover could let a stale row match again.
		if (OldVersion == TCLimitsInt<CVersion>::mc_Max)
			co_return DMibErrorDatabaseInstance("Cannot save the SQL row because its version has reached the maximum value");

		CVersion NewVersion = OldVersion + CVersion(1);
		umint nUpdated = co_await _Actor
			(
				&tf_CActor::f_Update
				, fg_SqlUpdateOperation<gc_SqlSaveUpdate<tf_Table, tf_pIDMember, tf_pVersionMember, tfp_pSetMembers...>>(_Row.*tfp_pSetMembers..., NewVersion, _Row.*tf_pIDMember, OldVersion)
			)
		;

		if (nUpdated == 0)
			co_return TCSqlSaveResult<CRow>{.m_Result = ESqlSaveResult::mc_StaleOrMissing, .m_Row = fg_Move(_Row)};

		if (nUpdated != 1)
			co_return DMibErrorDatabaseInstance("SQL save by ID updated more than one row");

		_Row.*tf_pVersionMember = NewVersion;

		co_return TCSqlSaveResult<CRow>{.m_Result = ESqlSaveResult::mc_Updated, .m_Row = fg_Move(_Row)};
	}

	template <auto &tf_PreparedUpdate, typename ...tfp_CValues>
	CSqlUpdateOperation fg_SqlUpdateOperation(tfp_CValues && ...p_Values)
	{
		using CPreparedUpdate = NTraits::TCDecay<decltype(tf_PreparedUpdate)>;
		using CSetTypes = typename TCSqlTypeListForMemberList<typename TCSqlSetParameterMembers<typename CPreparedUpdate::CSet>::CType>::CType;
		using CPredicateTypes = typename TCSqlPredicateParameterTypes<typename CPreparedUpdate::CPredicate>::CType;
		using CParameterTypes = typename TCSqlTypeListConcat<CSetTypes, CPredicateTypes>::CType;

		CSqlUpdateOperation Operation;
		Operation.m_pDescription = &gc_SqlUpdateOperationDescription<tf_PreparedUpdate>;
		TCSqlMutationTypeValueAppender<CParameterTypes>::fs_Append(Operation, fg_Forward<tfp_CValues>(p_Values)...);

		return Operation;
	}

	template <auto &tf_PreparedDelete, typename ...tfp_CValues>
	CSqlDeleteOperation fg_SqlDeleteOperation(tfp_CValues && ...p_Values)
	{
		using CPreparedDelete = NTraits::TCDecay<decltype(tf_PreparedDelete)>;
		using CParameterTypes = typename TCSqlPredicateParameterTypes<typename CPreparedDelete::CPredicate>::CType;

		CSqlDeleteOperation Operation;
		Operation.m_pDescription = &gc_SqlDeleteOperationDescription<tf_PreparedDelete>;
		TCSqlMutationTypeValueAppender<CParameterTypes>::fs_Append(Operation, fg_Forward<tfp_CValues>(p_Values)...);

		return Operation;
	}

	template <auto &tf_PreparedUpsert, typename ...tfp_CValues>
	CSqlUpsertOperation fg_SqlUpsertOperation(tfp_CValues && ...p_Values)
	{
		CSqlUpsertOperation Operation;
		Operation.m_pDescription = &gc_SqlUpsertOperationDescription<tf_PreparedUpsert>;
		fg_SqlAppendImplicitInsertColumns<tf_PreparedUpsert.m_Table, 0, 0>(Operation, fg_Forward<tfp_CValues>(p_Values)...);

		return Operation;
	}

	template <auto tf_pMember, typename tf_COperation, typename tf_CTable>
	void fg_SqlApplyReturning(tf_COperation &o_Operation, tf_CTable const &_Table)
	{
		using CMember = typename TCSqlMemberPointerTraits<tf_pMember>::CMember;
		using CStoredMember = NStorage::TCOptionalType<CMember>;
		using CTraits = TCSqlTypeTraits<CStoredMember>;

		o_Operation.m_ReturningColumnName = fg_SqlColumnNameForMember(_Table, tf_pMember);
		o_Operation.m_ReturningValueType = CTraits::mc_ValueType;
		o_Operation.m_bReturning = true;
	}

	template <auto tf_pMember, auto &tf_PreparedUpdate, typename ...tfp_CValues>
	CSqlUpdateOperation fg_SqlUpdateReturningOperation(tfp_CValues && ...p_Values)
		requires (fg_SqlPreparedUpdateValuesMatch<tf_PreparedUpdate, tfp_CValues...>())
	{
		auto Operation = fg_SqlUpdateOperation<tf_PreparedUpdate>(fg_Forward<tfp_CValues>(p_Values)...);
		fg_SqlApplyReturning<tf_pMember>(Operation, tf_PreparedUpdate.m_Table);

		return Operation;
	}

	template <auto tf_pMember, auto &tf_PreparedDelete, typename ...tfp_CValues>
	CSqlDeleteOperation fg_SqlDeleteReturningOperation(tfp_CValues && ...p_Values)
		requires (fg_SqlPreparedDeleteValuesMatch<tf_PreparedDelete, tfp_CValues...>())
	{
		auto Operation = fg_SqlDeleteOperation<tf_PreparedDelete>(fg_Forward<tfp_CValues>(p_Values)...);
		fg_SqlApplyReturning<tf_pMember>(Operation, tf_PreparedDelete.m_Table);

		return Operation;
	}

	template <auto tf_pMember, auto &tf_PreparedUpsert, typename ...tfp_CValues>
	CSqlUpsertOperation fg_SqlUpsertReturningOperation(tfp_CValues && ...p_Values)
		requires (fg_SqlPreparedUpsertValuesMatch<tf_PreparedUpsert, tfp_CValues...>())
	{
		auto Operation = fg_SqlUpsertOperation<tf_PreparedUpsert>(fg_Forward<tfp_CValues>(p_Values)...);
		fg_SqlApplyReturning<tf_pMember>(Operation, tf_PreparedUpsert.m_Table);

		return Operation;
	}

	template <auto tf_pMember, typename tf_CTable>
	auto fg_SqlReturningMemberValue(CSqlValue &&_Value, tf_CTable const &_Table) -> NConcurrency::TCWrapped<typename TCSqlMemberPointerTraits<tf_pMember>::CMember>
	{
		using CMember = typename TCSqlMemberPointerTraits<tf_pMember>::CMember;

		// The underlying storage converter rejects NULL even if the destination member is optional.
		if constexpr (NStorage::cIsOptional<CMember>)
		{
			if (_Value.f_GetTypeID() == ESqlValueType::mc_Null)
				return CMember();

			auto WrappedValue = fg_SqlMappedValueFromValue<NStorage::TCOptionalType<CMember>>(fg_Move(_Value), fg_SqlColumnNameForMember(_Table, tf_pMember));
			if (!WrappedValue)
				return fg_Move(WrappedValue).f_GetException();

			return CMember(fg_Move(*WrappedValue));
		}
		else
		{
			if (_Value.f_GetTypeID() == ESqlValueType::mc_Null)
				return fg_SqlConversionError(fg_SqlColumnNameForMember(_Table, tf_pMember), "NULL cannot be assigned to non-nullable field");

			return fg_SqlMappedValueFromValue<CMember>(fg_Move(_Value), fg_SqlColumnNameForMember(_Table, tf_pMember));
		}
	}

	template <auto tf_pMember, auto &tf_PreparedMutation, typename tf_CActor, typename tf_COperation, typename tf_FFunction>
	auto fg_SqlMutationReturning(NConcurrency::TCActor<tf_CActor> _Actor, tf_FFunction _fFunction, NConcurrency::TCWrapped<tf_COperation> _Operation)
		-> NConcurrency::TCFuture<typename TCSqlMemberPointerTraits<tf_pMember>::CMember>
	{
		// TCSqlTypeTraits::fs_FromSqlStorage can throw when converting a mapped member.
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		tf_COperation Operation = co_await fg_Move(_Operation);
		CSqlValue Value = co_await _Actor(_fFunction, fg_Move(Operation));

		// Mapped-type conversion runs after a standalone mutation commits.
		co_return fg_SqlReturningMemberValue<tf_pMember>(fg_Move(Value), tf_PreparedMutation.m_Table);
	}

	template <auto &tf_PreparedSelect, typename tf_CParam>
	CSqlSelectOperation fg_SqlSelectOperation(tf_CParam &&_Param, CSqlSelectSettings _Settings)
		requires (fg_SqlPreparedSelectParameterMatches<tf_PreparedSelect, tf_CParam>())
	{
		using CPreparedSelect = NTraits::TCDecay<decltype(tf_PreparedSelect)>;
		using CParameterTypeList = typename TCSqlPreparedSelectParameterTypesList<CPreparedSelect>::CType;
		using CParameterTypes = typename TCSqlParameterTypesForTypeList<CParameterTypeList>::CType;
		constexpr CSqlParameterTypesDescription c_ParameterTypes = CParameterTypes::fs_Describe();
		static constexpr CSqlSelectOperationDescription c_Description =
			{
				.m_pStatement = &tf_PreparedSelect
				, .m_QueryID = fg_SqlMixQueryIDs(tf_PreparedSelect.m_QueryID, c_ParameterTypes.m_QueryID)
				, .m_ParameterTypes = c_ParameterTypes
			}
		;

		CSqlSelectOperation Operation;
		Operation.m_pDescription = &c_Description;
		TCSqlSelectTypeParameterAppender<CParameterTypeList>::fs_Append(Operation, fg_Forward<tf_CParam>(_Param));
		Operation.m_nRowsPerBatch = _Settings.m_nRowsPerBatch;
		Operation.m_nResultRowLimit = _Settings.m_nResultRowLimit;
		Operation.m_nResultRowOffset = _Settings.m_nResultRowOffset;

		return Operation;
	}

	template <auto &tf_PreparedSelect, typename tf_CParam>
	CSqlSelectOperation fg_SqlSelectOperation(CSqlSelectSettings _Settings, tf_CParam &&_Param)
		requires (fg_SqlPreparedSelectParameterMatches<tf_PreparedSelect, tf_CParam>())
	{
		return fg_SqlSelectOperation<tf_PreparedSelect>(fg_Forward<tf_CParam>(_Param), _Settings);
	}

	template <auto &tf_PreparedSelect>
	CSqlSelectOperation fg_SqlSelectOperation(CSqlSelectSettings _Settings)
		requires (fg_SqlPreparedSelectHasNoParameters<tf_PreparedSelect>())
	{
		constexpr CSqlParameterTypesDescription c_ParameterTypes =
			{
				.m_QueryID = {14695981039346656037ull}
				, .m_pTypes = nullptr
				, .m_nTypes = 0
			}
		;
		static constexpr CSqlSelectOperationDescription c_Description =
			{
				.m_pStatement = &tf_PreparedSelect
				, .m_QueryID = fg_SqlMixQueryIDs(tf_PreparedSelect.m_QueryID, c_ParameterTypes.m_QueryID)
				, .m_ParameterTypes = c_ParameterTypes
			}
		;

		CSqlSelectOperation Operation;
		Operation.m_pDescription = &c_Description;
		Operation.m_nRowsPerBatch = _Settings.m_nRowsPerBatch;
		Operation.m_nResultRowLimit = _Settings.m_nResultRowLimit;
		Operation.m_nResultRowOffset = _Settings.m_nResultRowOffset;

		return Operation;
	}

	template <auto &tf_PreparedSelect, typename ...tfp_CParams>
	CSqlSelectOperation fg_SqlSelectOperation(CSqlSelectSettings _Settings, tfp_CParams && ...p_Params)
		requires (fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>() && sizeof...(tfp_CParams) > 1)
	{
		using CPreparedSelect = NTraits::TCDecay<decltype(tf_PreparedSelect)>;
		using CParameterTypeList = typename TCSqlPreparedSelectParameterTypesList<CPreparedSelect>::CType;
		using CParameterTypes = typename TCSqlParameterTypesForTypeList<CParameterTypeList>::CType;
		constexpr CSqlParameterTypesDescription c_ParameterTypes = CParameterTypes::fs_Describe();
		static constexpr CSqlSelectOperationDescription c_Description =
			{
				.m_pStatement = &tf_PreparedSelect
				, .m_QueryID = fg_SqlMixQueryIDs(tf_PreparedSelect.m_QueryID, c_ParameterTypes.m_QueryID)
				, .m_ParameterTypes = c_ParameterTypes
			}
		;

		CSqlSelectOperation Operation;
		Operation.m_pDescription = &c_Description;
		TCSqlSelectTypeParameterAppender<CParameterTypeList>::fs_Append(Operation, fg_Forward<tfp_CParams>(p_Params)...);
		Operation.m_nRowsPerBatch = _Settings.m_nRowsPerBatch;
		Operation.m_nResultRowLimit = _Settings.m_nResultRowLimit;
		Operation.m_nResultRowOffset = _Settings.m_nResultRowOffset;

		return Operation;
	}

	template <auto &tf_PreparedSelect, typename tf_CResult, auto ...tfp_pMembers, typename ...tfp_CParams>
	CSqlSelectOperation fg_SqlProjectionSelectOperation(CSqlSelectSettings _Settings, tfp_CParams && ...p_Params)
		requires (fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		using CPreparedSelect = NTraits::TCDecay<decltype(tf_PreparedSelect)>;
		using CParameterTypeList = typename TCSqlPreparedSelectParameterTypesList<CPreparedSelect>::CType;
		using CParameterTypes = typename TCSqlParameterTypesForTypeList<CParameterTypeList>::CType;
		using CProjectionRow = TCSqlProjectionBackendRow<tf_CResult, tfp_pMembers...>;
		static constexpr TCSqlSelectProjection<tf_PreparedSelect, CProjectionRow, tfp_pMembers...> c_Projection;
		constexpr CSqlParameterTypesDescription c_ParameterTypes = CParameterTypes::fs_Describe();
		static constexpr CSqlSelectOperationDescription c_Description =
			{
				.m_pStatement = &c_Projection
				, .m_QueryID = fg_SqlMixQueryIDs(c_Projection.m_QueryID, c_ParameterTypes.m_QueryID)
				, .m_ParameterTypes = c_ParameterTypes
			}
		;

		CSqlSelectOperation Operation;
		Operation.m_pDescription = &c_Description;
		TCSqlSelectTypeParameterAppender<CParameterTypeList>::fs_Append(Operation, fg_Forward<tfp_CParams>(p_Params)...);
		Operation.m_nRowsPerBatch = _Settings.m_nRowsPerBatch;
		Operation.m_nResultRowLimit = _Settings.m_nResultRowLimit;
		Operation.m_nResultRowOffset = _Settings.m_nResultRowOffset;

		return Operation;
	}

	// Two rows suffice to distinguish a unique result from multiple matches. Compound selects have no f_WithLimit, so the consumer stops them early.
	template <auto &tf_PreparedSelect, typename ...tfp_CParams>
	CSqlSelectOperation fg_SqlTwoRowSelectOperation(tfp_CParams && ...p_Params)
	{
		if constexpr
		(
			requires
			{
				tf_PreparedSelect.f_WithLimit();
			}
		)
		{
			constexpr auto const &c_WithLimit = gc_SqlPreparedSelectWithLimit<tf_PreparedSelect>;
			return fg_SqlSelectOperation<c_WithLimit>(CSqlSelectSettings{.m_nResultRowLimit = 2}, fg_Forward<tfp_CParams>(p_Params)...);
		}
		else
			return fg_SqlSelectOperation<tf_PreparedSelect>(CSqlSelectSettings{}, fg_Forward<tfp_CParams>(p_Params)...);
	}

	template <auto &tf_PreparedSelect, typename tf_CResult, auto ...tfp_pMembers, typename ...tfp_CParams>
	CSqlSelectOperation fg_SqlTwoRowProjectionSelectOperation(tfp_CParams && ...p_Params)
	{
		if constexpr
		(
			requires
			{
				tf_PreparedSelect.f_WithLimit();
			}
		)
		{
			constexpr auto const &c_WithLimit = gc_SqlPreparedSelectWithLimit<tf_PreparedSelect>;
			return fg_SqlProjectionSelectOperation<c_WithLimit, tf_CResult, tfp_pMembers...>(CSqlSelectSettings{.m_nResultRowLimit = 2}, fg_Forward<tfp_CParams>(p_Params)...);
		}
		else
			return fg_SqlProjectionSelectOperation<tf_PreparedSelect, tf_CResult, tfp_pMembers...>(CSqlSelectSettings{}, fg_Forward<tfp_CParams>(p_Params)...);
	}

	// Capture conversion and range errors while building the operation so the asynchronous call can report them. A coroutine caller may have
	// no exception capture scope.
	template <typename tf_FBuild>
	auto fg_SqlBuildOperation(tf_FBuild &&_fBuild) -> NConcurrency::TCWrapped<decltype(_fBuild())>
	{
		try
		{
			return _fBuild();
		}
		catch (...)
		{
			return NException::fg_CurrentException();
		}
	}

	template <typename tf_CActor, typename tf_CActorClass, typename tf_CReturn, typename tf_COperation, typename tf_FBuild>
	auto fg_SqlCallWithOperation(tf_CActor &_Actor, NConcurrency::TCFuture<tf_CReturn>(tf_CActorClass:: *_fFunction)(tf_COperation _Operation), tf_FBuild &&_fBuild)
		-> NConcurrency::TCFuture<tf_CReturn>
	{
		auto Operation = fg_SqlBuildOperation(fg_Forward<tf_FBuild>(_fBuild));
		if (!Operation)
			return fg_Move(Operation).f_GetException();

		return _Actor(_fFunction, fg_Move(*Operation));
	}

	// A non-coroutine callback can throw before returning a future. Capture that error so the scope can still roll back.
	template <typename tf_FFunction, typename tf_CTransaction>
	auto fg_SqlCallScopeFunction(tf_FFunction &&_fFunction, tf_CTransaction &&_Transaction) -> decltype(_fFunction(fg_Forward<tf_CTransaction>(_Transaction)))
	{
		try
		{
			return NConcurrency::fg_CallSafe(fg_Forward<tf_FFunction>(_fFunction), fg_Forward<tf_CTransaction>(_Transaction));
		}
		catch (...)
		{
			return NException::fg_CurrentException();
		}
	}
}
