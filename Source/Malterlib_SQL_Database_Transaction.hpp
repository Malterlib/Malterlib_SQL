// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

namespace NMib::NSQL
{
	template <auto &tf_Repository>
	auto CSqlTransaction::f_Repository() -> TCSqlRepositoryConnection<CSqlTransaction, tf_Repository>
	{
		return TCSqlRepositoryConnection<CSqlTransaction, tf_Repository>(this);
	}

	// Keep the original transaction handle alive until the callback and its savepoint cleanup finish. The callback must leave the transaction
	// open.
	// If the callback fails, the transaction rolls back to the savepoint. A failure during savepoint cleanup takes precedence over the callback
	// error.
	// Wait for each nested scope to finish before resuming work in the outer scope. All statements use the innermost savepoint, even through
	// the outer handle.
	// If the outer scope ends first, both scopes fail. The transaction blocks statements, new savepoints and commits until the inner scope
	// exits.
	template <typename tf_FFunction>
	auto CSqlTransaction::f_WithTransaction(tf_FFunction _fFunction) -> NConcurrency::TCFuture<typename decltype(_fFunction(fg_Move(*static_cast<CSqlTransaction *>(nullptr))))::CValue>
		requires (!NPrivate::cSqlTransactionRowStream<typename decltype(_fFunction(fg_Move(*static_cast<CSqlTransaction *>(nullptr))))::CValue>)
	{
		// The scope needs its own handle because the callback can destroy the handle it receives.
		return fsp_WithTransaction(fp_CopyHandleForScope(), fg_Move(_fFunction));
	}

	template <typename tf_FFunction>
	auto CSqlTransaction::fsp_WithTransaction(CSqlTransaction _Transaction, tf_FFunction _fFunction)
		-> NConcurrency::TCFuture<typename decltype(_fFunction(fg_Move(*static_cast<CSqlTransaction *>(nullptr))))::CValue>
	{
		using CReturn = typename decltype(_fFunction(fg_Move(*static_cast<CSqlTransaction *>(nullptr))))::CValue;

		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		// If cleanup never receives the savepoint name, the open scope prevents a commit.
		auto Savepoint = co_await _Transaction.fp_CreateScopeSavepoint();
		auto CallbackTransaction = _Transaction.fp_CopyHandleForScope();

		// If the caller abandons the callback, cleanup must still attempt to undo its work. A rollback failure is logged.
		auto RollbackAbandonedScope = co_await NConcurrency::fg_AsyncDestroyLogError
			(
				[&]() -> NConcurrency::TCFuture<void>
				{
					auto Transaction = _Transaction.fp_CopyHandleForScope();
					auto AbandonedSavepoint = Savepoint;

					co_await Transaction.fp_EndScopeSavepoint(fg_Move(AbandonedSavepoint), ESqlTransactionScopeEnd::mc_RollbackAndRelease);

					co_return {};
				}
			)
		;

		auto Result = co_await NPrivate::fg_SqlCallScopeFunction(fg_Move(_fFunction), fg_Move(CallbackTransaction)).f_Wrap();
		RollbackAbandonedScope.f_Clear();

		if (!Result)
		{
			co_await _Transaction.fp_EndScopeSavepoint(fg_Move(Savepoint), ESqlTransactionScopeEnd::mc_RollbackAndRelease);
			co_return Result.f_GetException();
		}

		co_await _Transaction.fp_EndScopeSavepoint(fg_Move(Savepoint), ESqlTransactionScopeEnd::mc_Release);

		if constexpr (NTraits::cIsVoid<CReturn>)
			co_return {};
		else
			co_return Result.f_Move();
	}

	template <typename tf_CTable>
	NConcurrency::TCFuture<void> CSqlTransaction::f_Insert(tf_CTable const &_Table, typename tf_CTable::CRow &&_Row)
	{
		return NPrivate::fg_SqlCallWithOperation
			(
				mp_Transaction
				, &ICSqlTransactionActor::f_Insert
				, [&]
				{
					return NPrivate::fg_SqlInsertOperation(_Table, fg_Move(_Row));
				}
			)
		;
	}

	template <typename tf_CTable, typename ...tfp_CValues>
	NConcurrency::TCFuture<void> CSqlTransaction::f_Insert(tf_CTable const &_Table, tfp_CValues && ...p_Values)
		requires (NPrivate::fg_SqlTableInsertValuesMatch<tf_CTable, tfp_CValues...>())
	{
		return NPrivate::fg_SqlCallWithOperation
			(
				mp_Transaction
				, &ICSqlTransactionActor::f_Insert
				, [&]
				{
					return NPrivate::fg_SqlInsertOperation(_Table, fg_Forward<tfp_CValues>(p_Values)...);
				}
			)
		;
	}

	template <auto &tf_PreparedInsert, typename ...tfp_CValues>
	NConcurrency::TCFuture<void> CSqlTransaction::f_Insert(tfp_CValues && ...p_Values)
		requires (NPrivate::fg_SqlPreparedInsertValuesMatch<tf_PreparedInsert, tfp_CValues...>())
	{
		return NPrivate::fg_SqlCallWithOperation
			(
				mp_Transaction
				, &ICSqlTransactionActor::f_Insert
				, [&]
				{
					return NPrivate::fg_SqlInsertOperation<tf_PreparedInsert>(fg_Forward<tfp_CValues>(p_Values)...);
				}
			)
		;
	}

	// A failed bulk insert can leave earlier rows in the transaction. To continue after a failure, run the insert in an f_WithTransaction scope
	// and propagate the error from the callback.
	template <auto &tf_PreparedInsert>
	auto CSqlTransaction::f_InsertMany(NConcurrency::TCAsyncGenerator<NContainer::TCVector<typename NTraits::TCDecay<decltype(tf_PreparedInsert)>::CRow>> _RowBatches)
		-> NConcurrency::TCFuture<umint>
	{
		CSqlBulkInsertOperation Operation;
		Operation.m_pDescription = &NPrivate::gc_SqlInsertOperationDescription<tf_PreparedInsert>;
		Operation.m_RowBatches = NPrivate::fg_SqlBulkInsertGenerator<tf_PreparedInsert>(fg_Move(_RowBatches));

		return mp_Transaction(&ICSqlTransactionActor::f_InsertMany, fg_Move(Operation));
	}

	template <auto tf_pMember, auto &tf_PreparedInsert, typename ...tfp_CValues>
	auto CSqlTransaction::f_InsertReturning(tfp_CValues && ...p_Values) -> NConcurrency::TCFuture<typename NPrivate::TCSqlMemberPointerTraits<tf_pMember>::CMember>
		requires
		(
			NPrivate::fg_SqlPreparedInsertValuesMatch<tf_PreparedInsert, tfp_CValues...>()
			&& NPrivate::fg_SqlPreparedInsertGeneratedPrimaryKeyColumnCount<tf_PreparedInsert>() == 1
			&& NPrivate::fg_SqlTableMemberIsGeneratedPrimaryKey<tf_PreparedInsert.m_Table, tf_pMember>()
		)
	{
		return NPrivate::fg_SqlInsertReturning<tf_pMember, tf_PreparedInsert>
			(
				mp_Transaction
				, NPrivate::fg_SqlBuildOperation
				(
					[&]
					{
						return NPrivate::fg_SqlInsertReturningOperation<tf_pMember, tf_PreparedInsert>(fg_Forward<tfp_CValues>(p_Values)...);
					}
				)
			)
		;
	}

	template <auto &tf_PreparedUpsert, typename ...tfp_CValues>
	NConcurrency::TCFuture<umint> CSqlTransaction::f_Upsert(tfp_CValues && ...p_Values)
		requires (NPrivate::fg_SqlPreparedUpsertValuesMatch<tf_PreparedUpsert, tfp_CValues...>())
	{
		return NPrivate::fg_SqlCallWithOperation
			(
				mp_Transaction
				, &ICSqlTransactionActor::f_Upsert
				, [&]
				{
					return NPrivate::fg_SqlUpsertOperation<tf_PreparedUpsert>(fg_Forward<tfp_CValues>(p_Values)...);
				}
			)
		;
	}

	template <auto tf_pMember, auto &tf_PreparedUpsert, typename ...tfp_CValues>
	auto CSqlTransaction::f_UpsertReturning(tfp_CValues && ...p_Values) -> NConcurrency::TCFuture<typename NPrivate::TCSqlMemberPointerTraits<tf_pMember>::CMember>
		requires (NPrivate::fg_SqlPreparedUpsertValuesMatch<tf_PreparedUpsert, tfp_CValues...>())
	{
		return NPrivate::fg_SqlMutationReturning<tf_pMember, tf_PreparedUpsert>
			(
				mp_Transaction
				, &ICSqlTransactionActor::f_UpsertReturning
				, NPrivate::fg_SqlBuildOperation
				(
					[&]
					{
						return NPrivate::fg_SqlUpsertReturningOperation<tf_pMember, tf_PreparedUpsert>(fg_Forward<tfp_CValues>(p_Values)...);
					}
				)
			)
		;
	}

	template <auto &tf_PreparedUpdate, typename ...tfp_CValues>
	NConcurrency::TCFuture<umint> CSqlTransaction::f_Update(tfp_CValues && ...p_Values)
		requires (NPrivate::fg_SqlPreparedUpdateValuesMatch<tf_PreparedUpdate, tfp_CValues...>())
	{
		return NPrivate::fg_SqlCallWithOperation
			(
				mp_Transaction
				, &ICSqlTransactionActor::f_Update
				, [&]
				{
					return NPrivate::fg_SqlUpdateOperation<tf_PreparedUpdate>(fg_Forward<tfp_CValues>(p_Values)...);
				}
			)
		;
	}

	template <auto tf_pMember, auto &tf_PreparedUpdate, typename ...tfp_CValues>
	auto CSqlTransaction::f_UpdateReturning(tfp_CValues && ...p_Values) -> NConcurrency::TCFuture<typename NPrivate::TCSqlMemberPointerTraits<tf_pMember>::CMember>
		requires (NPrivate::fg_SqlPreparedUpdateValuesMatch<tf_PreparedUpdate, tfp_CValues...>())
	{
		return NPrivate::fg_SqlMutationReturning<tf_pMember, tf_PreparedUpdate>
			(
				mp_Transaction
				, &ICSqlTransactionActor::f_UpdateReturning
				, NPrivate::fg_SqlBuildOperation
				(
					[&]
					{
						return NPrivate::fg_SqlUpdateReturningOperation<tf_pMember, tf_PreparedUpdate>(fg_Forward<tfp_CValues>(p_Values)...);
					}
				)
			)
		;
	}

	template <auto &tf_PreparedDelete, typename ...tfp_CValues>
	NConcurrency::TCFuture<umint> CSqlTransaction::f_Delete(tfp_CValues && ...p_Values)
		requires (NPrivate::fg_SqlPreparedDeleteValuesMatch<tf_PreparedDelete, tfp_CValues...>())
	{
		return NPrivate::fg_SqlCallWithOperation
			(
				mp_Transaction
				, &ICSqlTransactionActor::f_Delete
				, [&]
				{
					return NPrivate::fg_SqlDeleteOperation<tf_PreparedDelete>(fg_Forward<tfp_CValues>(p_Values)...);
				}
			)
		;
	}

	template <auto tf_pMember, auto &tf_PreparedDelete, typename ...tfp_CValues>
	auto CSqlTransaction::f_DeleteReturning(tfp_CValues && ...p_Values) -> NConcurrency::TCFuture<typename NPrivate::TCSqlMemberPointerTraits<tf_pMember>::CMember>
		requires (NPrivate::fg_SqlPreparedDeleteValuesMatch<tf_PreparedDelete, tfp_CValues...>())
	{
		return NPrivate::fg_SqlMutationReturning<tf_pMember, tf_PreparedDelete>
			(
				mp_Transaction
				, &ICSqlTransactionActor::f_DeleteReturning
				, NPrivate::fg_SqlBuildOperation
				(
					[&]
					{
						return NPrivate::fg_SqlDeleteReturningOperation<tf_pMember, tf_PreparedDelete>(fg_Forward<tfp_CValues>(p_Values)...);
					}
				)
			)
		;
	}

	template <auto &tf_Table, auto tf_pMember, typename tf_CValue>
	auto CSqlTransaction::f_GetByID(tf_CValue _Value) -> NConcurrency::TCFuture<NStorage::TCOptional<typename NTraits::TCDecay<decltype(tf_Table)>::CRow>>
		requires
		(
			NPrivate::fg_SqlTablePrimaryKeyColumnCount<tf_Table>() == 1
			&& NPrivate::fg_SqlTableMemberIsPrimaryKey<tf_Table, tf_pMember>()
			&& NPrivate::fg_SqlPreparedSelectParameterMatches<NPrivate::gc_SqlSelectByID<tf_Table, tf_pMember>, tf_CValue>()
		)
	{
		return f_QueryOptional<NPrivate::gc_SqlSelectByID<tf_Table, tf_pMember>>(fg_Move(_Value));
	}

	template <auto &tf_Table, typename tf_CCompositeID, typename ...tfp_CValues>
	auto CSqlTransaction::f_GetByCompositeID(tfp_CValues && ...p_Values) -> NConcurrency::TCFuture<NStorage::TCOptional<typename NTraits::TCDecay<decltype(tf_Table)>::CRow>>
		requires (NPrivate::fg_SqlCompositeIDMatchesTable<tf_Table, tf_CCompositeID>() && NPrivate::fg_SqlCompositeIDSelectParametersMatch<tf_Table, tf_CCompositeID, tfp_CValues...>())
	{
		return []<auto ...tfp_pMembers, typename ...tfp_CCallValues>(CSqlTransaction *_pThis, TCSqlCompositeID<tfp_pMembers...> const *_pCompositeID, tfp_CCallValues && ...p_CallValues)
			{
				return _pThis->f_QueryOptional<NPrivate::gc_SqlSelectByID<tf_Table, tfp_pMembers...>>(fg_Forward<tfp_CCallValues>(p_CallValues)...);
			}
			(this, static_cast<tf_CCompositeID const *>(nullptr), fg_Forward<tfp_CValues>(p_Values)...)
		;
	}

	template <auto &tf_Table, auto tf_pMember, auto ...tfp_pSetMembers, typename ...tfp_CValues>
	auto CSqlTransaction::f_UpdateByID(tfp_CValues && ...p_Values) -> NConcurrency::TCFuture<umint>
		requires
		(
			sizeof...(tfp_pSetMembers) > 0
			&& NPrivate::fg_SqlTablePrimaryKeyColumnCount<tf_Table>() == 1
			&& NPrivate::fg_SqlTableMemberIsPrimaryKey<tf_Table, tf_pMember>()
			&& NPrivate::fg_SqlPreparedUpdateValuesMatch<NPrivate::gc_SqlUpdateByID<tf_Table, tf_pMember, tfp_pSetMembers...>, tfp_CValues...>()
		)
	{
		return f_Update<NPrivate::gc_SqlUpdateByID<tf_Table, tf_pMember, tfp_pSetMembers...>>(fg_Forward<tfp_CValues>(p_Values)...);
	}

	template <auto &tf_Table, auto tf_pMember, typename tf_CValue>
	auto CSqlTransaction::f_DeleteByID(tf_CValue &&_Value) -> NConcurrency::TCFuture<umint>
		requires
		(
			NPrivate::fg_SqlTablePrimaryKeyColumnCount<tf_Table>() == 1
			&& NPrivate::fg_SqlTableMemberIsPrimaryKey<tf_Table, tf_pMember>()
			&& NPrivate::fg_SqlPreparedDeleteValuesMatch<NPrivate::gc_SqlDeleteByID<tf_Table, tf_pMember>, tf_CValue>()
		)
	{
		return f_Delete<NPrivate::gc_SqlDeleteByID<tf_Table, tf_pMember>>(fg_Forward<tf_CValue>(_Value));
	}

	template <auto &tf_Table, typename tf_CCompositeID, typename ...tfp_CValues>
	auto CSqlTransaction::f_DeleteByCompositeID(tfp_CValues && ...p_Values) -> NConcurrency::TCFuture<umint>
		requires (NPrivate::fg_SqlCompositeIDMatchesTable<tf_Table, tf_CCompositeID>() && NPrivate::fg_SqlCompositeIDDeleteValuesMatch<tf_Table, tf_CCompositeID, tfp_CValues...>())
	{
		return []<auto ...tfp_pMembers, typename ...tfp_CCallValues>(CSqlTransaction *_pThis, TCSqlCompositeID<tfp_pMembers...> const *_pCompositeID, tfp_CCallValues && ...p_CallValues)
			{
				return _pThis->f_Delete<NPrivate::gc_SqlDeleteByID<tf_Table, tfp_pMembers...>>(fg_Forward<tfp_CCallValues>(p_CallValues)...);
			}
			(this, static_cast<tf_CCompositeID const *>(nullptr), fg_Forward<tfp_CValues>(p_Values)...)
		;
	}

	template <auto &tf_Table, auto tf_pIDMember, auto tf_pVersionMember, auto ...tfp_pSetMembers>
	auto CSqlTransaction::f_Save(typename NTraits::TCDecay<decltype(tf_Table)>::CRow _Row) -> NConcurrency::TCFuture<TCSqlSaveResult<typename NTraits::TCDecay<decltype(tf_Table)>::CRow>>
		requires
		(
			sizeof...(tfp_pSetMembers) > 0
			&& NPrivate::fg_SqlTablePrimaryKeyColumnCount<tf_Table>() == 1
			&& NPrivate::fg_SqlTableMemberIsGeneratedPrimaryKey<tf_Table, tf_pIDMember>()
			&& NPrivate::fg_SqlTableMemberIsPrimaryKey<tf_Table, tf_pIDMember>()
		)
	{
		return NPrivate::fg_SqlSave<tf_Table, tf_pIDMember, tf_pVersionMember, tfp_pSetMembers...>(mp_Transaction, fg_Move(_Row));
	}

	template <auto &tf_PreparedSelect, typename tf_CParam>
	auto CSqlTransaction::f_Query(tf_CParam _Param, CSqlSelectSettings _Settings)
		requires (NPrivate::fg_SqlPreparedSelectParameterMatches<tf_PreparedSelect, tf_CParam>())
	{
		return CSqlDatabaseClient::fsp_SelectRows<ICSqlTransactionActor, typename NTraits::TCDecay<decltype(tf_PreparedSelect)>::CRow>
			(
				mp_Transaction.f_GetActor()
				, NPrivate::fg_SqlBuildOperation
				(
					[&]
					{
						return NPrivate::fg_SqlSelectOperation<tf_PreparedSelect>(fg_Move(_Param), _Settings);
					}
				)
				, m_nPipelineLength
			)
		;
	}

	template <auto &tf_PreparedSelect, typename tf_CParam0, typename tf_CParam1, typename ...tfp_CParams>
	auto CSqlTransaction::f_Query(tf_CParam0 _Param0, tf_CParam1 _Param1, tfp_CParams ...p_Params)
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tf_CParam0, tf_CParam1, tfp_CParams...>())
	{
		return CSqlDatabaseClient::fsp_SelectRows<ICSqlTransactionActor, typename NTraits::TCDecay<decltype(tf_PreparedSelect)>::CRow>
			(
				mp_Transaction.f_GetActor()
				, NPrivate::fg_SqlBuildOperation
				(
					[&]
					{
						return NPrivate::fg_SqlSelectOperation<tf_PreparedSelect>(CSqlSelectSettings{}, fg_Move(_Param0), fg_Move(_Param1), fg_Move(p_Params)...);
					}
				)
				, m_nPipelineLength
			)
		;
	}

	template <auto &tf_PreparedSelect, typename tf_CParam0, typename tf_CParam1, typename ...tfp_CParams>
	auto CSqlTransaction::f_Query(CSqlSelectSettings _Settings, tf_CParam0 _Param0, tf_CParam1 _Param1, tfp_CParams ...p_Params)
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tf_CParam0, tf_CParam1, tfp_CParams...>())
	{
		return CSqlDatabaseClient::fsp_SelectRows<ICSqlTransactionActor, typename NTraits::TCDecay<decltype(tf_PreparedSelect)>::CRow>
			(
				mp_Transaction.f_GetActor()
				, NPrivate::fg_SqlBuildOperation
				(
					[&]
					{
						return NPrivate::fg_SqlSelectOperation<tf_PreparedSelect>(_Settings, fg_Move(_Param0), fg_Move(_Param1), fg_Move(p_Params)...);
					}
				)
				, m_nPipelineLength
			)
		;
	}

	template <auto &tf_PreparedSelect>
	auto CSqlTransaction::f_Query(CSqlSelectSettings _Settings)
		requires (NPrivate::fg_SqlPreparedSelectHasNoParameters<tf_PreparedSelect>())
	{
		return CSqlDatabaseClient::fsp_SelectRows<ICSqlTransactionActor, typename NTraits::TCDecay<decltype(tf_PreparedSelect)>::CRow>
			(
				mp_Transaction.f_GetActor()
				, NPrivate::fg_SqlBuildOperation
				(
					[&]
					{
						return NPrivate::fg_SqlSelectOperation<tf_PreparedSelect>(_Settings);
					}
				)
				, m_nPipelineLength
			)
		;
	}

	template <auto &tf_PreparedSelect, typename ...tfp_CParams>
	auto CSqlTransaction::f_QueryStream(tfp_CParams ...p_Params)
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		return f_Query<tf_PreparedSelect>(fg_Move(p_Params)...);
	}

	template <auto &tf_PreparedSelect, typename ...tfp_CParams>
	auto CSqlTransaction::f_QueryVector(tfp_CParams ...p_Params) -> NConcurrency::TCFuture<NContainer::TCVector<typename NTraits::TCDecay<decltype(tf_PreparedSelect)>::CRow>>
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		using CRow = typename NTraits::TCDecay<decltype(tf_PreparedSelect)>::CRow;

		return CSqlDatabaseClient::fsp_QueryVector<CRow>(f_Query<tf_PreparedSelect>(fg_Move(p_Params)...), m_nPipelineLength);
	}

	template <auto &tf_PreparedJoin, typename tf_CResult>
	auto CSqlTransaction::f_QueryJoinedVectorAs() -> NConcurrency::TCFuture<NContainer::TCVector<tf_CResult>>
		requires (NPrivate::fg_SqlPreparedSelectHasNoParameters<tf_PreparedJoin>())
	{
		using CRow = typename NTraits::TCDecay<decltype(tf_PreparedJoin)>::CRow;

		return CSqlDatabaseClient::fsp_QueryJoinedVectorAs<tf_CResult>
			(
				CSqlDatabaseClient::fsp_SelectRows<ICSqlTransactionActor, CRow>
				(
					mp_Transaction.f_GetActor()
					, NPrivate::fg_SqlBuildOperation
					(
						[&]
						{
							return NPrivate::fg_SqlSelectOperation<tf_PreparedJoin>(CSqlSelectSettings{});
						}
					)
					, m_nPipelineLength
				)
				, m_nPipelineLength
			)
		;
	}

	template <auto &tf_PreparedSelect, typename tf_CResult, auto ...tfp_pMembers, typename ...tfp_CParams>
	auto CSqlTransaction::f_QueryVectorAs(tfp_CParams ...p_Params) -> NConcurrency::TCFuture<NContainer::TCVector<tf_CResult>>
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		using CProjectionRow = NPrivate::TCSqlProjectionBackendRow<tf_CResult, tfp_pMembers...>;

		return CSqlDatabaseClient::fsp_QueryVectorAs<tf_CResult, tfp_pMembers...>
			(
				CSqlDatabaseClient::fsp_SelectRows<ICSqlTransactionActor, CProjectionRow>
				(
					mp_Transaction.f_GetActor()
					, NPrivate::fg_SqlBuildOperation
					(
						[&]
						{
							return NPrivate::fg_SqlProjectionSelectOperation<tf_PreparedSelect, tf_CResult, tfp_pMembers...>(CSqlSelectSettings{}, fg_Move(p_Params)...);
						}
					)
					, m_nPipelineLength
				)
				, m_nPipelineLength
			)
		;
	}

	template <auto &tf_PreparedSelect, typename ...tfp_CParams>
	auto CSqlTransaction::f_QueryOptional(tfp_CParams ...p_Params) -> NConcurrency::TCFuture<NStorage::TCOptional<typename NTraits::TCDecay<decltype(tf_PreparedSelect)>::CRow>>
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		using CRow = typename NTraits::TCDecay<decltype(tf_PreparedSelect)>::CRow;

		return CSqlDatabaseClient::fsp_QueryOptional<CRow>
			(
				CSqlDatabaseClient::fsp_SelectRows<ICSqlTransactionActor, CRow>
				(
					mp_Transaction.f_GetActor()
					, NPrivate::fg_SqlBuildOperation
					(
						[&]
						{
							return NPrivate::fg_SqlTwoRowSelectOperation<tf_PreparedSelect>(fg_Move(p_Params)...);
						}
					)
					, m_nPipelineLength
				)
				, m_nPipelineLength
			)
		;
	}

	template <auto &tf_PreparedSelect, typename tf_CResult, auto ...tfp_pMembers, typename ...tfp_CParams>
	auto CSqlTransaction::f_QueryOptionalAs(tfp_CParams ...p_Params) -> NConcurrency::TCFuture<NStorage::TCOptional<tf_CResult>>
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		using CProjectionRow = NPrivate::TCSqlProjectionBackendRow<tf_CResult, tfp_pMembers...>;

		return CSqlDatabaseClient::fsp_QueryOptionalAs<tf_CResult, tfp_pMembers...>
			(
				CSqlDatabaseClient::fsp_SelectRows<ICSqlTransactionActor, CProjectionRow>
				(
					mp_Transaction.f_GetActor()
					, NPrivate::fg_SqlBuildOperation
					(
						[&]
						{
							return NPrivate::fg_SqlTwoRowProjectionSelectOperation<tf_PreparedSelect, tf_CResult, tfp_pMembers...>(fg_Move(p_Params)...);
						}
					)
					, m_nPipelineLength
				)
				, m_nPipelineLength
			)
		;
	}

	template <auto &tf_PreparedSelect, typename ...tfp_CParams>
	auto CSqlTransaction::f_QueryOne(tfp_CParams ...p_Params) -> NConcurrency::TCFuture<typename NTraits::TCDecay<decltype(tf_PreparedSelect)>::CRow>
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		using CRow = typename NTraits::TCDecay<decltype(tf_PreparedSelect)>::CRow;

		return CSqlDatabaseClient::fsp_QueryOne<CRow>
			(
				CSqlDatabaseClient::fsp_SelectRows<ICSqlTransactionActor, CRow>
				(
					mp_Transaction.f_GetActor()
					, NPrivate::fg_SqlBuildOperation
					(
						[&]
						{
							return NPrivate::fg_SqlTwoRowSelectOperation<tf_PreparedSelect>(fg_Move(p_Params)...);
						}
					)
					, m_nPipelineLength
				)
				, m_nPipelineLength
			)
		;
	}

	template <auto &tf_PreparedSelect, typename tf_CResult, auto ...tfp_pMembers, typename ...tfp_CParams>
	auto CSqlTransaction::f_QueryOneAs(tfp_CParams ...p_Params) -> NConcurrency::TCFuture<tf_CResult>
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		using CProjectionRow = NPrivate::TCSqlProjectionBackendRow<tf_CResult, tfp_pMembers...>;

		return CSqlDatabaseClient::fsp_QueryOneAs<tf_CResult, tfp_pMembers...>
			(
				CSqlDatabaseClient::fsp_SelectRows<ICSqlTransactionActor, CProjectionRow>
				(
					mp_Transaction.f_GetActor()
					, NPrivate::fg_SqlBuildOperation
					(
						[&]
						{
							return NPrivate::fg_SqlTwoRowProjectionSelectOperation<tf_PreparedSelect, tf_CResult, tfp_pMembers...>(fg_Move(p_Params)...);
						}
					)
					, m_nPipelineLength
				)
				, m_nPipelineLength
			)
		;
	}

	template <auto &tf_PreparedSelect, typename ...tfp_CParams>
	auto CSqlTransaction::f_Count(tfp_CParams ...p_Params) -> NConcurrency::TCFuture<umint>
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		return NPrivate::fg_SqlCallWithOperation
			(
				mp_Transaction
				, &ICSqlTransactionActor::f_Count
				, [&]
				{
					return NPrivate::fg_SqlSelectOperation<tf_PreparedSelect>({}, fg_Move(p_Params)...);
				}
			)
		;
	}

	template <auto &tf_PreparedSelect, typename ...tfp_CParams>
	auto CSqlTransaction::f_Exists(tfp_CParams ...p_Params) -> NConcurrency::TCFuture<bool>
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		return NPrivate::fg_SqlCallWithOperation
			(
				mp_Transaction
				, &ICSqlTransactionActor::f_Exists
				, [&]
				{
					return NPrivate::fg_SqlSelectOperation<tf_PreparedSelect>({}, fg_Move(p_Params)...);
				}
			)
		;
	}
}
