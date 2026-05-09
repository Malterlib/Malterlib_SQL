// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

namespace NMib::NSQL
{
	template <auto &tf_Repository>
	auto CSqlDatabaseClient::f_Repository() -> TCSqlRepositoryConnection<CSqlDatabaseClient, tf_Repository>
	{
		return TCSqlRepositoryConnection<CSqlDatabaseClient, tf_Repository>(this);
	}

	template <typename tf_CTable>
	NConcurrency::TCFuture<void> CSqlDatabaseClient::f_Insert(tf_CTable const &_Table, typename tf_CTable::CRow &&_Row)
	{
		return NPrivate::fg_SqlCallWithOperation
			(
				mp_Backend
				, &ICSqlDatabaseBackendActor::f_Insert
				, [&]
				{
					return NPrivate::fg_SqlInsertOperation(_Table, fg_Move(_Row));
				}
			)
		;
	}

	template <typename tf_CTable, typename ...tfp_CValues>
	NConcurrency::TCFuture<void> CSqlDatabaseClient::f_Insert(tf_CTable const &_Table, tfp_CValues && ...p_Values)
		requires (NPrivate::fg_SqlTableInsertValuesMatch<tf_CTable, tfp_CValues...>())
	{
		return NPrivate::fg_SqlCallWithOperation
			(
				mp_Backend
				, &ICSqlDatabaseBackendActor::f_Insert
				, [&]
				{
					return NPrivate::fg_SqlInsertOperation(_Table, fg_Forward<tfp_CValues>(p_Values)...);
				}
			)
		;
	}

	template <auto &tf_PreparedInsert, typename ...tfp_CValues>
	NConcurrency::TCFuture<void> CSqlDatabaseClient::f_Insert(tfp_CValues && ...p_Values)
		requires (NPrivate::fg_SqlPreparedInsertValuesMatch<tf_PreparedInsert, tfp_CValues...>())
	{
		return NPrivate::fg_SqlCallWithOperation
			(
				mp_Backend
				, &ICSqlDatabaseBackendActor::f_Insert
				, [&]
				{
					return NPrivate::fg_SqlInsertOperation<tf_PreparedInsert>(fg_Forward<tfp_CValues>(p_Values)...);
				}
			)
		;
	}

	namespace NPrivate
	{
		template <auto &tf_PreparedInsert>
		auto fg_SqlBulkInsertGenerator(NConcurrency::TCAsyncGenerator<NContainer::TCVector<typename NTraits::TCDecay<decltype(tf_PreparedInsert)>::CRow>> _RowBatches)
			-> NConcurrency::TCAsyncGenerator<CSqlBulkInsertRowBatch>
		{
			auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

			for (auto iBatch = co_await fg_Move(_RowBatches).f_GetPipelinedIterator(); iBatch; co_await ++iBatch)
			{
				CSqlBulkInsertRowBatch Batch;
				Batch.f_Reserve((*iBatch).f_GetLen());
				for (auto &Row : *iBatch)
				{
					CSqlInsertOperation Op;
					fg_SqlAppendPreparedInsertRow<tf_PreparedInsert>(Op, fg_Move(Row));
					Batch.f_InsertLast(fg_Move(Op.m_Values));
				}

				co_yield fg_Move(Batch);
			}

			co_return {};
		}
	}

	// The insert holds a connection while it waits for batches. If the producer needs the same connection to run a query, both operations wait
	// forever. This can happen with an in-memory SQLite database.
	template <auto &tf_PreparedInsert>
	auto CSqlDatabaseClient::f_InsertMany(NConcurrency::TCAsyncGenerator<NContainer::TCVector<typename NTraits::TCDecay<decltype(tf_PreparedInsert)>::CRow>> _RowBatches)
		-> NConcurrency::TCFuture<umint>
	{
		return f_WithTransaction
			(
				[RowBatches = fg_Move(_RowBatches)](CSqlTransaction _Transaction) mutable -> NConcurrency::TCFuture<umint>
				{
					auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
					auto Transaction = fg_Move(_Transaction);

					co_return co_await Transaction.template f_InsertMany<tf_PreparedInsert>(fg_Move(RowBatches));
				}
			)
		;
	}

	template <auto tf_pMember, auto &tf_PreparedInsert, typename ...tfp_CValues>
	auto CSqlDatabaseClient::f_InsertReturning(tfp_CValues && ...p_Values) -> NConcurrency::TCFuture<typename NPrivate::TCSqlMemberPointerTraits<tf_pMember>::CMember>
		requires
		(
			NPrivate::fg_SqlPreparedInsertValuesMatch<tf_PreparedInsert, tfp_CValues...>()
			&& NPrivate::fg_SqlPreparedInsertGeneratedPrimaryKeyColumnCount<tf_PreparedInsert>() == 1
			&& NPrivate::fg_SqlTableMemberIsGeneratedPrimaryKey<tf_PreparedInsert.m_Table, tf_pMember>()
		)
	{
		return NPrivate::fg_SqlInsertReturning<tf_pMember, tf_PreparedInsert>
			(
				mp_Backend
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
	NConcurrency::TCFuture<umint> CSqlDatabaseClient::f_Upsert(tfp_CValues && ...p_Values)
		requires (NPrivate::fg_SqlPreparedUpsertValuesMatch<tf_PreparedUpsert, tfp_CValues...>())
	{
		return NPrivate::fg_SqlCallWithOperation
			(
				mp_Backend
				, &ICSqlDatabaseBackendActor::f_Upsert
				, [&]
				{
					return NPrivate::fg_SqlUpsertOperation<tf_PreparedUpsert>(fg_Forward<tfp_CValues>(p_Values)...);
				}
			)
		;
	}

	template <auto tf_pMember, auto &tf_PreparedUpsert, typename ...tfp_CValues>
	auto CSqlDatabaseClient::f_UpsertReturning(tfp_CValues && ...p_Values) -> NConcurrency::TCFuture<typename NPrivate::TCSqlMemberPointerTraits<tf_pMember>::CMember>
		requires (NPrivate::fg_SqlPreparedUpsertValuesMatch<tf_PreparedUpsert, tfp_CValues...>())
	{
		return NPrivate::fg_SqlMutationReturning<tf_pMember, tf_PreparedUpsert>
			(
				mp_Backend
				, &ICSqlDatabaseBackendActor::f_UpsertReturning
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
	NConcurrency::TCFuture<umint> CSqlDatabaseClient::f_Update(tfp_CValues && ...p_Values)
		requires (NPrivate::fg_SqlPreparedUpdateValuesMatch<tf_PreparedUpdate, tfp_CValues...>())
	{
		return NPrivate::fg_SqlCallWithOperation
			(
				mp_Backend
				, &ICSqlDatabaseBackendActor::f_Update
				, [&]
				{
					return NPrivate::fg_SqlUpdateOperation<tf_PreparedUpdate>(fg_Forward<tfp_CValues>(p_Values)...);
				}
			)
		;
	}

	template <auto tf_pMember, auto &tf_PreparedUpdate, typename ...tfp_CValues>
	auto CSqlDatabaseClient::f_UpdateReturning(tfp_CValues && ...p_Values) -> NConcurrency::TCFuture<typename NPrivate::TCSqlMemberPointerTraits<tf_pMember>::CMember>
		requires (NPrivate::fg_SqlPreparedUpdateValuesMatch<tf_PreparedUpdate, tfp_CValues...>())
	{
		return NPrivate::fg_SqlMutationReturning<tf_pMember, tf_PreparedUpdate>
			(
				mp_Backend
				, &ICSqlDatabaseBackendActor::f_UpdateReturning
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
	NConcurrency::TCFuture<umint> CSqlDatabaseClient::f_Delete(tfp_CValues && ...p_Values)
		requires (NPrivate::fg_SqlPreparedDeleteValuesMatch<tf_PreparedDelete, tfp_CValues...>())
	{
		return NPrivate::fg_SqlCallWithOperation
			(
				mp_Backend
				, &ICSqlDatabaseBackendActor::f_Delete
				, [&]
				{
					return NPrivate::fg_SqlDeleteOperation<tf_PreparedDelete>(fg_Forward<tfp_CValues>(p_Values)...);
				}
			)
		;
	}

	template <auto tf_pMember, auto &tf_PreparedDelete, typename ...tfp_CValues>
	auto CSqlDatabaseClient::f_DeleteReturning(tfp_CValues && ...p_Values) -> NConcurrency::TCFuture<typename NPrivate::TCSqlMemberPointerTraits<tf_pMember>::CMember>
		requires (NPrivate::fg_SqlPreparedDeleteValuesMatch<tf_PreparedDelete, tfp_CValues...>())
	{
		return NPrivate::fg_SqlMutationReturning<tf_pMember, tf_PreparedDelete>
			(
				mp_Backend
				, &ICSqlDatabaseBackendActor::f_DeleteReturning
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
	auto CSqlDatabaseClient::f_GetByID(tf_CValue _Value) -> NConcurrency::TCFuture<NStorage::TCOptional<typename NTraits::TCDecay<decltype(tf_Table)>::CRow>>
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
	auto CSqlDatabaseClient::f_GetByCompositeID(tfp_CValues && ...p_Values) -> NConcurrency::TCFuture<NStorage::TCOptional<typename NTraits::TCDecay<decltype(tf_Table)>::CRow>>
		requires (NPrivate::fg_SqlCompositeIDMatchesTable<tf_Table, tf_CCompositeID>() && NPrivate::fg_SqlCompositeIDSelectParametersMatch<tf_Table, tf_CCompositeID, tfp_CValues...>())
	{
		return []<auto ...tfp_pMembers, typename ...tfp_CCallValues>(CSqlDatabaseClient *_pThis, TCSqlCompositeID<tfp_pMembers...> const *_pCompositeID, tfp_CCallValues && ...p_CallValues)
			{
				return _pThis->f_QueryOptional<NPrivate::gc_SqlSelectByID<tf_Table, tfp_pMembers...>>(fg_Forward<tfp_CCallValues>(p_CallValues)...);
			}
			(this, static_cast<tf_CCompositeID const *>(nullptr), fg_Forward<tfp_CValues>(p_Values)...)
		;
	}

	template <auto &tf_Table, auto tf_pMember, auto ...tfp_pSetMembers, typename ...tfp_CValues>
	auto CSqlDatabaseClient::f_UpdateByID(tfp_CValues && ...p_Values) -> NConcurrency::TCFuture<umint>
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
	auto CSqlDatabaseClient::f_DeleteByID(tf_CValue &&_Value) -> NConcurrency::TCFuture<umint>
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
	auto CSqlDatabaseClient::f_DeleteByCompositeID(tfp_CValues && ...p_Values) -> NConcurrency::TCFuture<umint>
		requires (NPrivate::fg_SqlCompositeIDMatchesTable<tf_Table, tf_CCompositeID>() && NPrivate::fg_SqlCompositeIDDeleteValuesMatch<tf_Table, tf_CCompositeID, tfp_CValues...>())
	{
		return []<auto ...tfp_pMembers, typename ...tfp_CCallValues>(CSqlDatabaseClient *_pThis, TCSqlCompositeID<tfp_pMembers...> const *_pCompositeID, tfp_CCallValues && ...p_CallValues)
			{
				return _pThis->f_Delete<NPrivate::gc_SqlDeleteByID<tf_Table, tfp_pMembers...>>(fg_Forward<tfp_CCallValues>(p_CallValues)...);
			}
			(this, static_cast<tf_CCompositeID const *>(nullptr), fg_Forward<tfp_CValues>(p_Values)...)
		;
	}

	template <auto &tf_Table, auto tf_pIDMember, auto tf_pVersionMember, auto ...tfp_pSetMembers>
	auto CSqlDatabaseClient::f_Save(typename NTraits::TCDecay<decltype(tf_Table)>::CRow _Row) -> NConcurrency::TCFuture<TCSqlSaveResult<typename NTraits::TCDecay<decltype(tf_Table)>::CRow>>
		requires
		(
			sizeof...(tfp_pSetMembers) > 0
			&& NPrivate::fg_SqlTablePrimaryKeyColumnCount<tf_Table>() == 1
			&& NPrivate::fg_SqlTableMemberIsGeneratedPrimaryKey<tf_Table, tf_pIDMember>()
			&& NPrivate::fg_SqlTableMemberIsPrimaryKey<tf_Table, tf_pIDMember>()
		)
	{
		return NPrivate::fg_SqlSave<tf_Table, tf_pIDMember, tf_pVersionMember, tfp_pSetMembers...>(mp_Backend, fg_Move(_Row));
	}

	template <auto &tf_PreparedSelect, typename tf_CParam>
	auto CSqlDatabaseClient::f_Query(tf_CParam _Param, CSqlSelectSettings _Settings)
		requires (NPrivate::fg_SqlPreparedSelectParameterMatches<tf_PreparedSelect, tf_CParam>())
	{
		return fp_Query<tf_PreparedSelect>(fg_Move(_Param), _Settings);
	}

	template <auto &tf_PreparedSelect, typename tf_CParam0, typename tf_CParam1, typename ...tfp_CParams>
	auto CSqlDatabaseClient::f_Query(tf_CParam0 _Param0, tf_CParam1 _Param1, tfp_CParams ...p_Params)
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tf_CParam0, tf_CParam1, tfp_CParams...>())
	{
		return fp_Query<tf_PreparedSelect>(CSqlSelectSettings{}, fg_Move(_Param0), fg_Move(_Param1), fg_Move(p_Params)...);
	}

	// C++ cannot deduce a function parameter pack followed by a settings parameter.
	template <auto &tf_PreparedSelect, typename tf_CParam0, typename tf_CParam1, typename ...tfp_CParams>
	auto CSqlDatabaseClient::f_Query(CSqlSelectSettings _Settings, tf_CParam0 _Param0, tf_CParam1 _Param1, tfp_CParams ...p_Params)
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tf_CParam0, tf_CParam1, tfp_CParams...>())
	{
		return fp_Query<tf_PreparedSelect>(_Settings, fg_Move(_Param0), fg_Move(_Param1), fg_Move(p_Params)...);
	}

	template <auto &tf_PreparedSelect>
	auto CSqlDatabaseClient::f_Query(CSqlSelectSettings _Settings)
		requires (NPrivate::fg_SqlPreparedSelectHasNoParameters<tf_PreparedSelect>())
	{
		return fp_Query<tf_PreparedSelect>(_Settings);
	}

	template <auto &tf_PreparedSelect, typename tf_CParam>
	auto CSqlDatabaseClient::fp_Query(tf_CParam _Param, CSqlSelectSettings _Settings)
		requires (NPrivate::fg_SqlPreparedSelectParameterMatches<tf_PreparedSelect, tf_CParam>())
	{
		return fsp_SelectRows<ICSqlDatabaseBackendActor, typename NTraits::TCDecay<decltype(tf_PreparedSelect)>::CRow>
			(
				mp_Backend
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

	template <auto &tf_PreparedSelect, typename ...tfp_CParams>
	auto CSqlDatabaseClient::fp_Query(CSqlSelectSettings _Settings, tfp_CParams ...p_Params)
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		return fsp_SelectRows<ICSqlDatabaseBackendActor, typename NTraits::TCDecay<decltype(tf_PreparedSelect)>::CRow>
			(
				mp_Backend
				, NPrivate::fg_SqlBuildOperation
				(
					[&]
					{
						return NPrivate::fg_SqlSelectOperation<tf_PreparedSelect>(_Settings, fg_Move(p_Params)...);
					}
				)
				, m_nPipelineLength
			)
		;
	}

	template <auto &tf_PreparedSelect>
	auto CSqlDatabaseClient::fp_Query(CSqlSelectSettings _Settings)
		requires (NPrivate::fg_SqlPreparedSelectHasNoParameters<tf_PreparedSelect>())
	{
		return fsp_SelectRows<ICSqlDatabaseBackendActor, typename NTraits::TCDecay<decltype(tf_PreparedSelect)>::CRow>
			(
				mp_Backend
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
	auto CSqlDatabaseClient::f_QueryStream(tfp_CParams ...p_Params)
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		return f_Query<tf_PreparedSelect>(fg_Move(p_Params)...);
	}

	template <auto &tf_PreparedSelect, typename ...tfp_CParams>
	auto CSqlDatabaseClient::f_QueryVector(tfp_CParams ...p_Params) -> NConcurrency::TCFuture<NContainer::TCVector<typename NTraits::TCDecay<decltype(tf_PreparedSelect)>::CRow>>
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		using CRow = typename NTraits::TCDecay<decltype(tf_PreparedSelect)>::CRow;

		return fsp_QueryVector<CRow>(f_Query<tf_PreparedSelect>(fg_Move(p_Params)...), m_nPipelineLength);
	}

	template <auto &tf_PreparedJoin, typename tf_CResult>
	auto CSqlDatabaseClient::f_QueryJoinedVectorAs() -> NConcurrency::TCFuture<NContainer::TCVector<tf_CResult>>
		requires (NPrivate::fg_SqlPreparedSelectHasNoParameters<tf_PreparedJoin>())
	{
		using CRow = typename NTraits::TCDecay<decltype(tf_PreparedJoin)>::CRow;

		return fsp_QueryJoinedVectorAs<tf_CResult>
			(
				fsp_SelectRows<ICSqlDatabaseBackendActor, CRow>
				(
					mp_Backend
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
	auto CSqlDatabaseClient::f_QueryVectorAs(tfp_CParams ...p_Params) -> NConcurrency::TCFuture<NContainer::TCVector<tf_CResult>>
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		using CProjectionRow = NPrivate::TCSqlProjectionBackendRow<tf_CResult, tfp_pMembers...>;

		return fsp_QueryVectorAs<tf_CResult, tfp_pMembers...>
			(
				fsp_SelectRows<ICSqlDatabaseBackendActor, CProjectionRow>
				(
					mp_Backend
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
	auto CSqlDatabaseClient::f_QueryOptional(tfp_CParams ...p_Params) -> NConcurrency::TCFuture<NStorage::TCOptional<typename NTraits::TCDecay<decltype(tf_PreparedSelect)>::CRow>>
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		using CRow = typename NTraits::TCDecay<decltype(tf_PreparedSelect)>::CRow;

		return fsp_QueryOptional<CRow>
			(
				fsp_SelectRows<ICSqlDatabaseBackendActor, CRow>
				(
					mp_Backend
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
	auto CSqlDatabaseClient::f_QueryOptionalAs(tfp_CParams ...p_Params) -> NConcurrency::TCFuture<NStorage::TCOptional<tf_CResult>>
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		using CProjectionRow = NPrivate::TCSqlProjectionBackendRow<tf_CResult, tfp_pMembers...>;

		return fsp_QueryOptionalAs<tf_CResult, tfp_pMembers...>
			(
				fsp_SelectRows<ICSqlDatabaseBackendActor, CProjectionRow>
				(
					mp_Backend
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
	auto CSqlDatabaseClient::f_QueryOne(tfp_CParams ...p_Params) -> NConcurrency::TCFuture<typename NTraits::TCDecay<decltype(tf_PreparedSelect)>::CRow>
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		using CRow = typename NTraits::TCDecay<decltype(tf_PreparedSelect)>::CRow;

		return fsp_QueryOne<CRow>
			(
				fsp_SelectRows<ICSqlDatabaseBackendActor, CRow>
				(
					mp_Backend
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
	auto CSqlDatabaseClient::f_QueryOneAs(tfp_CParams ...p_Params) -> NConcurrency::TCFuture<tf_CResult>
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		using CProjectionRow = NPrivate::TCSqlProjectionBackendRow<tf_CResult, tfp_pMembers...>;

		return fsp_QueryOneAs<tf_CResult, tfp_pMembers...>
			(
				fsp_SelectRows<ICSqlDatabaseBackendActor, CProjectionRow>
				(
					mp_Backend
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
	auto CSqlDatabaseClient::f_Count(tfp_CParams ...p_Params) -> NConcurrency::TCFuture<umint>
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		return NPrivate::fg_SqlCallWithOperation
			(
				mp_Backend
				, &ICSqlDatabaseBackendActor::f_Count
				, [&]
				{
					return NPrivate::fg_SqlSelectOperation<tf_PreparedSelect>({}, fg_Move(p_Params)...);
				}
			)
		;
	}

	template <auto &tf_PreparedSelect, typename ...tfp_CParams>
	auto CSqlDatabaseClient::f_Exists(tfp_CParams ...p_Params) -> NConcurrency::TCFuture<bool>
		requires (NPrivate::fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tfp_CParams...>())
	{
		return NPrivate::fg_SqlCallWithOperation
			(
				mp_Backend
				, &ICSqlDatabaseBackendActor::f_Exists
				, [&]
				{
					return NPrivate::fg_SqlSelectOperation<tf_PreparedSelect>({}, fg_Move(p_Params)...);
				}
			)
		;
	}

	template <typename tf_CActor, typename tf_CRow>
	auto CSqlDatabaseClient::fsp_SelectRows(NConcurrency::TCActor<tf_CActor> _Backend, NConcurrency::TCWrapped<CSqlSelectOperation> _Operation, uint32 _nPipelineLength)
		-> NConcurrency::TCAsyncGenerator<NContainer::TCVector<NStorage::TCUniquePointer<TCRowData<tf_CRow>>>>
	{
		CSqlSelectOperation Operation = co_await fg_Move(_Operation);
		auto BackendBatches = co_await _Backend(&tf_CActor::f_Select, fg_Move(Operation));
		for (auto iBatch = co_await fg_Move(BackendBatches).f_GetPipelinedIterator(_nPipelineLength); iBatch; co_await ++iBatch)
		{
			NContainer::TCVector<NStorage::TCUniquePointer<TCRowData<tf_CRow>>> Batch;
			for (CSqlRowDataPointer &pRow : *iBatch)
				Batch.f_InsertLast(NStorage::TCUniquePointer<TCRowData<tf_CRow>>(static_cast<TCRowData<tf_CRow> *>(pRow.f_Detach())));

			co_yield fg_Move(Batch);
		}

		co_return {};
	}

	template <typename tf_CRow>
	auto CSqlDatabaseClient::fsp_QueryVector(NConcurrency::TCAsyncGenerator<NContainer::TCVector<NStorage::TCUniquePointer<TCRowData<tf_CRow>>>> _Rows, uint32 _nPipelineLength)
		-> NConcurrency::TCFuture<NContainer::TCVector<tf_CRow>>
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		NContainer::TCVector<tf_CRow> Rows;
		for (auto iBatch = co_await fg_Move(_Rows).f_GetPipelinedIterator(_nPipelineLength); iBatch; co_await ++iBatch)
		{
			for (auto &pRow : *iBatch)
				Rows.f_InsertLast(fg_Move(pRow->m_Data));
		}

		co_return Rows;
	}

	template <typename tf_CResult, auto ...tfp_pMembers, typename tf_CRow>
	auto CSqlDatabaseClient::fsp_QueryVectorAs(NConcurrency::TCAsyncGenerator<NContainer::TCVector<NStorage::TCUniquePointer<TCRowData<tf_CRow>>>> _Rows, uint32 _nPipelineLength)
		-> NConcurrency::TCFuture<NContainer::TCVector<tf_CResult>>
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		NContainer::TCVector<tf_CResult> Rows;
		for (auto iBatch = co_await fg_Move(_Rows).f_GetPipelinedIterator(_nPipelineLength); iBatch; co_await ++iBatch)
		{
			for (auto &pRow : *iBatch)
				Rows.f_InsertLast(NPrivate::fg_SqlProjectionResultFromRow<tf_CResult, tfp_pMembers...>(fg_Move(pRow->m_Data)));
		}

		co_return Rows;
	}

	template <typename tf_CResult, typename tf_CRow>
	auto CSqlDatabaseClient::fsp_QueryJoinedVectorAs(NConcurrency::TCAsyncGenerator<NContainer::TCVector<NStorage::TCUniquePointer<TCRowData<tf_CRow>>>> _Rows, uint32 _nPipelineLength)
		-> NConcurrency::TCFuture<NContainer::TCVector<tf_CResult>>
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		NContainer::TCVector<tf_CResult> Rows;
		for (auto iBatch = co_await fg_Move(_Rows).f_GetPipelinedIterator(_nPipelineLength); iBatch; co_await ++iBatch)
		{
			for (auto &pRow : *iBatch)
			{
				[&]<umint ...tfp_iTables>(NMeta::TCIndices<tfp_iTables...> _TableIndices)
				{
					Rows.f_InsertLast(tf_CResult{fg_Move(fg_Get<tfp_iTables>(pRow->m_Data))...});
				}
				(NMeta::TCConsecutiveIndices<NStorage::gc_Tuple_Len<tf_CRow>>());
			}
		}

		co_return Rows;
	}

	template <typename tf_CRow>
	auto CSqlDatabaseClient::fsp_QueryOptional(NConcurrency::TCAsyncGenerator<NContainer::TCVector<NStorage::TCUniquePointer<TCRowData<tf_CRow>>>> _Rows, uint32 _nPipelineLength)
		-> NConcurrency::TCFuture<NStorage::TCOptional<tf_CRow>>
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		NStorage::TCOptional<tf_CRow> Row;
		for (auto iBatch = co_await fg_Move(_Rows).f_GetPipelinedIterator(_nPipelineLength); iBatch; co_await ++iBatch)
		{
			for (auto &pRow : *iBatch)
			{
				if (Row)
					co_return DMibErrorSqlInstance("SQL query expected at most one row but returned multiple rows", fg_SqlErrorData(ESqlErrorCategory::mc_TooManyRows));

				Row = fg_Move(pRow->m_Data);
			}
		}

		co_return Row;
	}

	template <typename tf_CResult, auto ...tfp_pMembers, typename tf_CRow>
	auto CSqlDatabaseClient::fsp_QueryOptionalAs(NConcurrency::TCAsyncGenerator<NContainer::TCVector<NStorage::TCUniquePointer<TCRowData<tf_CRow>>>> _Rows, uint32 _nPipelineLength)
		-> NConcurrency::TCFuture<NStorage::TCOptional<tf_CResult>>
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		NStorage::TCOptional<tf_CResult> Row;
		for (auto iBatch = co_await fg_Move(_Rows).f_GetPipelinedIterator(_nPipelineLength); iBatch; co_await ++iBatch)
		{
			for (auto &pRow : *iBatch)
			{
				if (Row)
					co_return DMibErrorSqlInstance("SQL query expected at most one row but returned multiple rows", fg_SqlErrorData(ESqlErrorCategory::mc_TooManyRows));

				Row = NPrivate::fg_SqlProjectionResultFromRow<tf_CResult, tfp_pMembers...>(fg_Move(pRow->m_Data));
			}
		}

		co_return Row;
	}

	template <typename tf_CRow>
	auto CSqlDatabaseClient::fsp_QueryOne(NConcurrency::TCAsyncGenerator<NContainer::TCVector<NStorage::TCUniquePointer<TCRowData<tf_CRow>>>> _Rows, uint32 _nPipelineLength)
		-> NConcurrency::TCFuture<tf_CRow>
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		NStorage::TCOptional<tf_CRow> Row = co_await fsp_QueryOptional<tf_CRow>(fg_Move(_Rows), _nPipelineLength);
		if (!Row)
			co_return DMibErrorSqlInstance("SQL query expected one row but returned no rows", fg_SqlErrorData(ESqlErrorCategory::mc_MissingRow));

		co_return fg_Move(*Row);
	}

	template <typename tf_CResult, auto ...tfp_pMembers, typename tf_CRow>
	auto CSqlDatabaseClient::fsp_QueryOneAs(NConcurrency::TCAsyncGenerator<NContainer::TCVector<NStorage::TCUniquePointer<TCRowData<tf_CRow>>>> _Rows, uint32 _nPipelineLength)
		-> NConcurrency::TCFuture<tf_CResult>
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		NStorage::TCOptional<tf_CResult> Row = co_await fsp_QueryOptionalAs<tf_CResult, tfp_pMembers...>(fg_Move(_Rows), _nPipelineLength);
		if (!Row)
			co_return DMibErrorSqlInstance("SQL query expected one row but returned no rows", fg_SqlErrorData(ESqlErrorCategory::mc_MissingRow));

		co_return fg_Move(*Row);
	}

	template <typename tf_CRow>
	auto CSqlDatabaseClient::fsp_Count(NConcurrency::TCAsyncGenerator<NContainer::TCVector<NStorage::TCUniquePointer<TCRowData<tf_CRow>>>> _Rows, uint32 _nPipelineLength)
		-> NConcurrency::TCFuture<umint>
	{
		umint nRows = 0;
		for (auto iBatch = co_await fg_Move(_Rows).f_GetPipelinedIterator(_nPipelineLength); iBatch; co_await ++iBatch)
			nRows += (*iBatch).f_GetLen();

		co_return nRows;
	}

	template <typename tf_CRow>
	auto CSqlDatabaseClient::fsp_Exists(NConcurrency::TCAsyncGenerator<NContainer::TCVector<NStorage::TCUniquePointer<TCRowData<tf_CRow>>>> _Rows, uint32 _nPipelineLength)
		-> NConcurrency::TCFuture<bool>
	{
		for (auto iBatch = co_await fg_Move(_Rows).f_GetPipelinedIterator(_nPipelineLength); iBatch; co_await ++iBatch)
		{
			if ((*iBatch).f_GetLen() > 0)
				co_return true;
		}

		co_return false;
	}

	template <typename tf_FFunction>
	auto CSqlDatabaseClient::f_WithTransaction(tf_FFunction _fFunction) -> NConcurrency::TCFuture<typename decltype(_fFunction(fg_Move(*static_cast<CTransaction *>(nullptr))))::CValue>
		requires (!NPrivate::cSqlTransactionRowStream<typename decltype(_fFunction(fg_Move(*static_cast<CTransaction *>(nullptr))))::CValue>)
	{
		return fsp_WithTransaction(mp_Backend, m_nPipelineLength, fg_Move(_fFunction));
	}

	template <typename tf_FFunction>
	auto CSqlDatabaseClient::f_WithReadTransaction(tf_FFunction _fFunction) -> NConcurrency::TCFuture<typename decltype(_fFunction(fg_Move(*static_cast<CTransaction *>(nullptr))))::CValue>
		requires (!NPrivate::cSqlTransactionRowStream<typename decltype(_fFunction(fg_Move(*static_cast<CTransaction *>(nullptr))))::CValue>)
	{
		return fsp_WithReadTransaction(mp_Backend, m_nPipelineLength, fg_Move(_fFunction));
	}

	template <typename tf_FFunction>
	auto CSqlDatabaseClient::fsp_WithTransaction(NConcurrency::TCActor<ICSqlDatabaseBackendActor> _Backend, uint32 _nPipelineLength, tf_FFunction _fFunction)
		-> NConcurrency::TCFuture<typename decltype(_fFunction(fg_Move(*static_cast<CTransaction *>(nullptr))))::CValue>
	{
		using CReturn = typename decltype(_fFunction(fg_Move(*static_cast<CTransaction *>(nullptr))))::CValue;

		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		auto Transaction = co_await fsp_BeginTransaction(fg_Move(_Backend), {}, _nPipelineLength);
		auto CallbackTransaction = Transaction.fp_CopyHandleForScope();
		auto Result = co_await NPrivate::fg_SqlCallScopeFunction(fg_Move(_fFunction), fg_Move(CallbackTransaction)).f_Wrap();
		if (!Result)
		{
			co_await Transaction.f_Rollback();
			co_return Result.f_GetException();
		}

		co_await Transaction.f_Commit();

		if constexpr (NTraits::cIsVoid<CReturn>)
			co_return {};
		else
			co_return Result.f_Move();
	}

	template <typename tf_FFunction>
	auto CSqlDatabaseClient::fsp_WithReadTransaction(NConcurrency::TCActor<ICSqlDatabaseBackendActor> _Backend, uint32 _nPipelineLength, tf_FFunction _fFunction)
		-> NConcurrency::TCFuture<typename decltype(_fFunction(fg_Move(*static_cast<CTransaction *>(nullptr))))::CValue>
	{
		using CReturn = typename decltype(_fFunction(fg_Move(*static_cast<CTransaction *>(nullptr))))::CValue;

		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		auto Transaction = co_await fsp_BeginReadTransaction(fg_Move(_Backend), {}, _nPipelineLength);
		auto CallbackTransaction = Transaction.fp_CopyHandleForScope();
		auto Result = co_await NPrivate::fg_SqlCallScopeFunction(fg_Move(_fFunction), fg_Move(CallbackTransaction)).f_Wrap();
		if (!Result)
		{
			co_await Transaction.f_Rollback();
			co_return Result.f_GetException();
		}

		co_await Transaction.f_Commit();

		if constexpr (NTraits::cIsVoid<CReturn>)
			co_return {};
		else
			co_return Result.f_Move();
	}
}
