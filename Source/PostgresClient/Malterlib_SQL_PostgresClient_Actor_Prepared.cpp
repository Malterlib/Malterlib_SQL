// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresClient_Actor_Internal.h"

namespace NMib::NSQL
{
	NConcurrency::TCFuture<void> CPostgresClientActor::f_PrepareStatement(NStr::CStr _Name, NStr::CStr _Sql, NContainer::TCVector<EPostgresValueType> _ParameterTypes)
	{
		auto &Internal = *mp_pInternal;

		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		if (_Name.f_IsEmpty())
			co_return DMibErrorInstance("PostgreSQL prepared statement name is required");

		if (_Sql.f_IsEmpty())
			co_return DMibErrorInstance("PostgreSQL prepared statement SQL is required");

		// The wire format stores the parameter count in 16 bits.
		if (_ParameterTypes.f_GetLen() > TCLimitsInt<uint16>::mc_Max)
			co_return DMibErrorDatabaseInstance("PostgreSQL statements can have at most 65535 parameters");

		// Replacing a statement under a reserved name would leave the client's cache pointing to different SQL.
		if (_Name.f_StartsWith("malterlib_"))
			co_return DMibErrorInstance("PostgreSQL prepared statement names starting with 'malterlib_' are reserved");

		if (!co_await Internal.f_WaitForProtocolCommand())
			co_return fg_PostgresConnectionLossError("PostgreSQL socket is not connected");

		if (!Internal.m_Socket || Internal.m_bClosed)
		{
			Internal.f_EndProtocolCommand();
			co_return fg_PostgresConnectionLossError("PostgreSQL socket is not connected");
		}

		auto ProtocolCommandCleanup = g_OnScopeExit / [&]
			{
				Internal.f_EndProtocolCommand();
			}
		;

		NContainer::TCVector<uint32> ParameterTypeOIDs;
		for (EPostgresValueType ParameterType : _ParameterTypes)
		{
			// The client encodes string arrays with the text element OID. Declare text[] on the wire because PostgreSQL rejects that OID for
			// varchar[]. Cast in SQL when the distinction affects overload resolution.
			if (ParameterType == EPostgresValueType::mc_Varchar)
				ParameterType = EPostgresValueType::mc_Text;
			else if (ParameterType == EPostgresValueType::mc_Array_Varchar)
				ParameterType = EPostgresValueType::mc_Array_Text;

			// OID 0 asks the server to infer a type for a NULL or unrecognized parameter. Bind checks an unrecognized value's OID against the inferred type.
			uint32 TypeOID = fg_PostgresGetValueTypeOID(ParameterType);
			DMibCheck(TypeOID != 0 || ParameterType == EPostgresValueType::mc_Null || ParameterType == EPostgresValueType::mc_Unrecognized);
			ParameterTypeOIDs.f_InsertLast(TypeOID);
		}

		// The statement name can remain allocated after cache invalidation. Closing a missing statement is safe, so preparing can replace either case.
		CPostgresWriteStream QueryMessages;
		umint nSentStatementCloses = Internal.f_WritePendingStatementCloses(QueryMessages);
		fg_PostgresWriteClose(QueryMessages, EPostgresDescribeTarget::mc_Statement, _Name);
		co_await fg_PostgresWriteParse(QueryMessages, _Name, _Sql, ParameterTypeOIDs);
		// Executions must validate parameters against the types the server resolves, including inferred types.
		fg_PostgresWriteDescribe(QueryMessages, EPostgresDescribeTarget::mc_Statement, _Name);
		fg_PostgresWriteSync(QueryMessages);
		Internal.m_PreparedParameterTypes.f_Remove(_Name);
		co_await fp_Send(QueryMessages.f_MoveVector());
		Internal.f_RemoveSentStatementCloses(nSentStatementCloses);

		NStorage::TCOptional<CPostgresErrorResponse> ErrorResponse;
		NStorage::TCOptional<NContainer::TCVector<uint32>> ServerParameterTypeOIDs;
		while (true)
		{
			auto MessageRef = co_await fp_ReadBackendMessageRef();
			CPostgresReadStream Stream;
			Stream.f_OpenRead(Internal.m_ReceiveBuffer, MessageRef.m_PayloadOffset, MessageRef.m_PayloadLength);
			auto MessageCleanup = g_OnScopeExit / [&]
				{
					fp_ConsumeBackendMessage(MessageRef);
				}
			;
			// The stream borrows receive buffer bytes, so decoding must finish before suspension.
#if DMibEnableSafeCheck > 0
			auto SuspendGuard = NConcurrency::g_OnSuspend / []
				{
					DMibFastCheck(false);
				}
			;
#endif

			switch (MessageRef.m_Type)
			{
			case '3': break;
			case '1': co_await fg_PostgresDecodeParseComplete(Stream); break;
			case 't': ServerParameterTypeOIDs = co_await fg_PostgresDecodeParameterDescription(Stream); break;
			case 'T': co_await fg_PostgresDecodeRowDescription(Stream); break;
			case 'n': co_await fg_PostgresDecodeNoData(Stream); break;
			case 'N': co_await fg_PostgresDecodeErrorResponse(Stream); break;
			case 'E': ErrorResponse = co_await fg_PostgresDecodeErrorResponse(Stream); break;
			case 'Z':
				Internal.f_UpdateReadyStatus(co_await fg_PostgresDecodeReadyForQuery(Stream));
				if (ErrorResponse)
				{
					auto ErrorMessage = NStr::CStr::CFormat("PostgreSQL query failed ({}): {}");
					ErrorMessage << ErrorResponse->m_Code;
					ErrorMessage << ErrorResponse->m_Message;

					co_return fg_PostgresSqlError(ErrorMessage, *ErrorResponse);
				}

				if (!ServerParameterTypeOIDs)
					co_return DMibErrorInstance("PostgreSQL did not describe the parameters of a prepared statement");

				Internal.m_PreparedParameterTypes[_Name] = fg_Move(*ServerParameterTypeOIDs);

				co_return {};
			case 'I': break;
			default: co_return fp_UnexpectedBackendMessage(MessageRef.m_Type);
			}
		}
	}

	// Hold the command turn while describing the statement. A reused name can have new parameter types after DEALLOCATE. Use the returned types
	// because closing the connection can clear the cache before the caller resumes.
	NConcurrency::TCFuture<NContainer::TCVector<uint32>> CPostgresClientActor::fp_DescribePreparedParameterTypes(NStr::CStr _Name)
	{
		auto &Internal = *mp_pInternal;

		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		CPostgresWriteStream QueryMessages;
		fg_PostgresWriteDescribe(QueryMessages, EPostgresDescribeTarget::mc_Statement, _Name);
		fg_PostgresWriteSync(QueryMessages);
		co_await fp_Send(QueryMessages.f_MoveVector());

		NStorage::TCOptional<CPostgresErrorResponse> ErrorResponse;
		NStorage::TCOptional<NContainer::TCVector<uint32>> ServerParameterTypeOIDs;
		while (true)
		{
			auto MessageRef = co_await fp_ReadBackendMessageRef();
			CPostgresReadStream Stream;
			Stream.f_OpenRead(Internal.m_ReceiveBuffer, MessageRef.m_PayloadOffset, MessageRef.m_PayloadLength);
			auto MessageCleanup = g_OnScopeExit / [&]
				{
					fp_ConsumeBackendMessage(MessageRef);
				}
			;
			// The stream borrows receive buffer bytes, so decoding must finish before suspension.
#if DMibEnableSafeCheck > 0
			auto SuspendGuard = NConcurrency::g_OnSuspend / []
				{
					DMibFastCheck(false);
				}
			;
#endif

			switch (MessageRef.m_Type)
			{
			case 't': ServerParameterTypeOIDs = co_await fg_PostgresDecodeParameterDescription(Stream); break;
			case 'T': co_await fg_PostgresDecodeRowDescription(Stream); break;
			case 'n': co_await fg_PostgresDecodeNoData(Stream); break;
			case 'N': co_await fg_PostgresDecodeErrorResponse(Stream); break;
			case 'E': ErrorResponse = co_await fg_PostgresDecodeErrorResponse(Stream); break;
			case 'Z':
				Internal.f_UpdateReadyStatus(co_await fg_PostgresDecodeReadyForQuery(Stream));
				if (ErrorResponse)
				{
					auto ErrorMessage = NStr::CStr::CFormat("PostgreSQL query failed ({}): {}");
					ErrorMessage << ErrorResponse->m_Code;
					ErrorMessage << ErrorResponse->m_Message;

					co_return fg_PostgresSqlError(ErrorMessage, *ErrorResponse);
				}

				if (!ServerParameterTypeOIDs)
					co_return DMibErrorInstance("PostgreSQL did not describe the parameters of a prepared statement");

				Internal.m_PreparedParameterTypes[_Name] = *ServerParameterTypeOIDs;

				co_return fg_Move(*ServerParameterTypeOIDs);
			case 'I': break;
			default: co_return fp_UnexpectedBackendMessage(MessageRef.m_Type);
			}
		}
	}

	NConcurrency::TCFuture<CPostgresQueryResult> CPostgresClientActor::f_ExecutePrepared(NStr::CStr _Name, NContainer::TCVector<CPostgresValue> _Parameters)
	{
		auto &Internal = *mp_pInternal;

		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		if (_Name.f_IsEmpty())
			co_return DMibErrorInstance("PostgreSQL prepared statement name is required");

		if (!co_await Internal.f_WaitForProtocolCommand())
			co_return fg_PostgresConnectionLossError("PostgreSQL socket is not connected");

		if (!Internal.m_Socket || Internal.m_bClosed)
		{
			Internal.f_EndProtocolCommand();
			co_return fg_PostgresConnectionLossError("PostgreSQL socket is not connected");
		}

		auto ProtocolCommandCleanup = g_OnScopeExit / [&]
			{
				Internal.f_EndProtocolCommand();
			}
		;

		NContainer::TCVector<uint32> ParameterTypeOIDs;
		if (auto const *pParameterTypeOIDs = Internal.m_PreparedParameterTypes.f_FindEqual(_Name))
			ParameterTypeOIDs = *pParameterTypeOIDs;
		else
			ParameterTypeOIDs = co_await fp_DescribePreparedParameterTypes(_Name);

		if (auto pException = fg_PostgresCheckParameterTypes(_Name, ParameterTypeOIDs, _Parameters))
			co_return fg_Move(pException);

		CPostgresWriteStream QueryMessages;
		NContainer::TCVector<uint16> ResultFormats;
		ResultFormats.f_InsertLast(uint16(1));
		co_await fg_PostgresWriteBind(QueryMessages, {}, _Name, _Parameters, ResultFormats);
		fg_PostgresWriteDescribe(QueryMessages, EPostgresDescribeTarget::mc_Portal, {});
		fg_PostgresWriteExecute(QueryMessages, {});
		fg_PostgresWriteSync(QueryMessages);
		co_await fp_Send(QueryMessages.f_MoveVector());

		CPostgresQueryResult Result;
		NException::CExceptionPointer pDecodeException;
		NStorage::TCOptional<CPostgresErrorResponse> ErrorResponse;
		NStorage::TCOptional<CPostgresRowDescription> RowDescription;
		while (true)
		{
			auto MessageRef = co_await fp_ReadBackendMessageRef();
			CPostgresReadStream Stream;
			Stream.f_OpenRead(Internal.m_ReceiveBuffer, MessageRef.m_PayloadOffset, MessageRef.m_PayloadLength);
			auto MessageCleanup = g_OnScopeExit / [&]
				{
					fp_ConsumeBackendMessage(MessageRef);
				}
			;
			// The stream borrows receive buffer bytes, so decoding must finish before suspension.
#if DMibEnableSafeCheck > 0
			auto SuspendGuard = NConcurrency::g_OnSuspend / []
				{
					DMibFastCheck(false);
				}
			;
#endif

			switch (MessageRef.m_Type)
			{
			case '2': co_await fg_PostgresDecodeBindComplete(Stream); break;
			case 'n': co_await fg_PostgresDecodeNoData(Stream); break;
			case 'T':
				Result.m_RowDescription = co_await fg_PostgresDecodeRowDescription(Stream);
				RowDescription = *Result.m_RowDescription;
				break;
			case 'D':
				{
					if (!RowDescription)
						co_return DMibErrorInstance("PostgreSQL DataRow arrived before RowDescription");

					// Drain through ReadyForQuery before reporting a row decoding error so the next command cannot read this command's remaining replies.
					auto Row = fg_PostgresDecodeDataRow(Stream, *RowDescription);
					if (!Row)
					{
						if (!pDecodeException)
							pDecodeException = fg_Move(Row).f_GetException();
					}
					else if (!pDecodeException)
						Result.m_Rows.f_InsertLast(Row.f_Move());
				}
				break;
			case 'C': Result.m_CommandComplete = co_await fg_PostgresDecodeCommandComplete(Stream); break;
			case 'N': co_await fg_PostgresDecodeErrorResponse(Stream); break;
			case 'E': ErrorResponse = co_await fg_PostgresDecodeErrorResponse(Stream); break;
			case 'Z':
				Result.m_ReadyStatus = co_await fg_PostgresDecodeReadyForQuery(Stream);
				Internal.f_UpdateReadyStatus(Result.m_ReadyStatus);
				if (Result.m_CommandComplete)
					Internal.f_OnStatementsDropped(Internal.f_OnCommandComplete(*Result.m_CommandComplete));

				if (ErrorResponse)
				{
					auto ErrorMessage = NStr::CStr::CFormat("PostgreSQL query failed ({}): {}");
					ErrorMessage << ErrorResponse->m_Code;
					ErrorMessage << ErrorResponse->m_Message;

					co_return fg_PostgresSqlError(ErrorMessage, *ErrorResponse);
				}

				if (pDecodeException)
					co_return fg_Move(pDecodeException);

				co_return Result;
			case 'I': break;
			default: co_return fp_UnexpectedBackendMessage(MessageRef.m_Type);
			}
		}
	}

	// Returns owned data because consuming the message invalidates its receive buffer bytes.
	auto CPostgresClientActor::fp_DecodeBulkResponse(CBackendMessageRef _MessageRef) -> NConcurrency::TCFuture<CBulkResponse>
	{
		auto &Internal = *mp_pInternal;

		CPostgresReadStream Stream;
		Stream.f_OpenRead(Internal.m_ReceiveBuffer, _MessageRef.m_PayloadOffset, _MessageRef.m_PayloadLength);
		auto MessageRef = _MessageRef;
		auto MessageCleanup = g_OnScopeExit / [&]
			{
				fp_ConsumeBackendMessage(MessageRef);
			}
		;
		// The stream borrows receive buffer bytes, so decoding must finish before suspension.
#if DMibEnableSafeCheck > 0
		auto SuspendGuard = NConcurrency::g_OnSuspend / []
			{
				DMibFastCheck(false);
			}
		;
#endif

		CBulkResponse Response;
		Response.m_Type = MessageRef.m_Type;

		switch (MessageRef.m_Type)
		{
		case '2': co_await fg_PostgresDecodeBindComplete(Stream); break;
		case 'D': break; // A statement with RETURNING sends rows before its CommandComplete, which carries the affected row count.
		case 'C':
			{
				// Use bulk execution for repeated data changes. Use f_Execute or f_ExecutePrepared for commands that end transactions or drop
				// statements so the client can track those effects.
				auto Command = co_await fg_PostgresDecodeCommandComplete(Stream);
				auto const &Tag = Command.m_Tag;
				// In CommandComplete, the affected row count follows the OID for INSERT. Commands such as TRUNCATE or CALL complete without a count.
				umint iCountStart = Tag.f_GetLen();
				while (iCountStart != 0 && Tag[iCountStart - 1] >= '0' && Tag[iCountStart - 1] <= '9')
					--iCountStart;

				if (iCountStart != 0 && iCountStart != Tag.f_GetLen() && Tag[iCountStart - 1] == ' ')
				{
					for (umint iChar = iCountStart; iChar < Tag.f_GetLen(); ++iChar)
						Response.m_AffectedRows = Response.m_AffectedRows * 10 + umint(Tag[iChar] - '0');
				}

				Response.m_bAffectedRowsValid = true;
			}
			break;
		case 'N': co_await fg_PostgresDecodeErrorResponse(Stream); break;
		case 'E': Response.m_ErrorResponse = co_await fg_PostgresDecodeErrorResponse(Stream); break;
		case 'Z':
			{
				auto ReadyStatus = co_await fg_PostgresDecodeReadyForQuery(Stream);
				Internal.f_UpdateReadyStatus(ReadyStatus);
			}
			break;
		default: Response.m_pProtocolError = fp_UnexpectedBackendMessage(MessageRef.m_Type); break;
		}

		co_return Response;
	}

	auto CPostgresClientActor::fp_ReadBulkResponse() -> NConcurrency::TCFuture<CBulkResponse>
	{
		auto MessageRef = co_await fp_ReadBackendMessageRef();

		co_return co_await fp_DecodeBulkResponse(MessageRef);
	}

	// Inspect only buffered bytes. Return an empty optional for an incomplete message and report an invalid length as soon as the header
	// arrives.
	auto CPostgresClientActor::fp_TryReadBulkResponse() -> NConcurrency::TCFuture<NStorage::TCOptional<CBulkResponse>>
	{
		auto &Internal = *mp_pInternal;

		while (true)
		{
			if (Internal.m_ReceiveBuffer.f_GetLen() < 5)
				co_return NStorage::TCOptional<CBulkResponse>{};

			uint8 HeaderBytes[5];
			Internal.m_ReceiveBuffer.f_ReadFront
				(
					5
					, [&](umint _iStart, uint8 const *_pData, umint _nReadBytes) -> bool
					{
						NMemory::fg_MemCopy(HeaderBytes + _iStart, _pData, _nReadBytes);
						return true;
					}
				)
			;

			uint32 Length = (uint32(HeaderBytes[1]) << 24) | (uint32(HeaderBytes[2]) << 16) | (uint32(HeaderBytes[3]) << 8) | uint32(HeaderBytes[4]);
			if (auto pException = fg_PostgresCheckBackendMessageLength(Length))
			{
				CBulkResponse Response;
				Response.m_pProtocolError = fg_Move(pException);

				co_return Response;
			}

			umint TotalLength = umint(Length) + 1;
			if (Internal.m_ReceiveBuffer.f_GetLen() < TotalLength)
				co_return NStorage::TCOptional<CBulkResponse>{};

			CBackendMessageRef MessageRef{.m_Type = HeaderBytes[0], .m_PayloadOffset = 5, .m_PayloadLength = umint(Length) - 4, .m_TotalLength = TotalLength};
			if (fg_PostgresIsAsynchronousMessage(MessageRef.m_Type))
			{
				auto pException = fp_CheckParameterStatus(MessageRef);
				fp_ConsumeBackendMessage(MessageRef);
				if (pException)
				{
					CBulkResponse Response;
					Response.m_pProtocolError = fg_Move(pException);

					co_return Response;
				}

				continue;
			}

			co_return co_await fp_DecodeBulkResponse(MessageRef);
		}
	}

	auto CPostgresClientActor::f_ExecutePreparedBulk(NStr::CStr _Name, NConcurrency::TCAsyncGenerator<NContainer::TCVector<NContainer::TCVector<CPostgresValue>>> _ParameterBatches)
		-> NConcurrency::TCFuture<umint>
	{
		auto &Internal = *mp_pInternal;

		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		if (_Name.f_IsEmpty())
			co_return DMibErrorInstance("PostgreSQL prepared statement name is required");

		if (!co_await Internal.f_WaitForProtocolCommand())
			co_return fg_PostgresConnectionLossError("PostgreSQL socket is not connected");

		if (!Internal.m_Socket || Internal.m_bClosed)
		{
			Internal.f_EndProtocolCommand();
			co_return fg_PostgresConnectionLossError("PostgreSQL socket is not connected");
		}

		bool bAnythingSent = false;
		bool bFinalSyncSent = false;
		bool bResynchronized = false;
		auto ProtocolCommandCleanup = co_await NConcurrency::fg_AsyncDestroy
			(
				[&]() -> NConcurrency::TCFuture<void>
				{
					auto pThis = this;
					auto pInternal = mp_pInternal.f_Get();
					bool bAnythingSentLocal = bAnythingSent;
					bool bFinalSyncSentLocal = bFinalSyncSent;
					bool bResynchronizedLocal = bResynchronized;
					auto EndProtocolCommand = g_OnScopeExit / [pInternal]
						{
							pInternal->f_EndProtocolCommand();
						}
					;

					// Drain to ReadyForQuery so the next command cannot read responses left by this pipeline.
					if (bAnythingSentLocal && !bResynchronizedLocal && pInternal->m_Socket && !pInternal->m_bClosed)
					{
						// If the final Sync was sent, drain its response without sending a second Sync.
						if (!bFinalSyncSentLocal)
						{
							CPostgresWriteStream SyncMessage;
							// Outside an explicit transaction, Sync would commit the batches already sent. Force a Parse error first so the
							// server rolls them back.
							if (!pInternal->m_bInTransaction)
								co_await fg_PostgresWriteParse(SyncMessage, NStr::CStr(), NStr::CStr("malterlib abort bulk"));
							fg_PostgresWriteSync(SyncMessage);
							co_await pThis->fp_Send(SyncMessage.f_MoveVector());
						}

						while (true)
						{
							auto MessageRef = co_await pThis->fp_ReadBackendMessageRef();
							if (MessageRef.m_Type == 'Z')
							{
								CPostgresReadStream Stream;
								Stream.f_OpenRead(pInternal->m_ReceiveBuffer, MessageRef.m_PayloadOffset, MessageRef.m_PayloadLength);
								pInternal->f_UpdateReadyStatus(co_await fg_PostgresDecodeReadyForQuery(Stream));
								pThis->fp_ConsumeBackendMessage(MessageRef);

								break;
							}

							pThis->fp_ConsumeBackendMessage(MessageRef);
						}
					}

					co_return {};
				}
			)
		;

		// Closing the connection can clear the cached types while the pipeline is suspended, so keep a copy.
		NContainer::TCVector<uint32> ParameterTypeOIDs;
		if (auto const *pParameterTypeOIDs = Internal.m_PreparedParameterTypes.f_FindEqual(_Name))
			ParameterTypeOIDs = *pParameterTypeOIDs;
		else
			ParameterTypeOIDs = co_await fp_DescribePreparedParameterTypes(_Name);

		NContainer::TCVector<uint16> ResultFormats;
		ResultFormats.f_InsertLast(uint16(1));

		umint nExpectedResults = 0;
		umint nTotalAffected = 0;
		umint nResultsReceived = 0;
		NStorage::TCOptional<CPostgresErrorResponse> ErrorResponse;

		umint nMaxInFlightBatches = Internal.m_Settings.m_nPipelineLength != 0 ? Internal.m_Settings.m_nPipelineLength : 1;

		// The server replies in send order, so each CommandComplete belongs to the oldest in-flight batch.
		NContainer::TCVector<umint> InFlightBatchRemainingCommands;
		InFlightBatchRemainingCommands.f_SetLen(nMaxInFlightBatches);
		umint iRingHead = 0;
		umint nInFlightBatches = 0;
		bool bUnflushedSends = false;

		NException::CExceptionPointer pProtocolError;
		auto fApplyResponseAndCheckError = [&](CBulkResponse &&_Response) -> bool
			{
				if (_Response.m_pProtocolError)
				{
					pProtocolError = fg_Move(_Response.m_pProtocolError);

					return true;
				}

				if (_Response.m_bAffectedRowsValid)
				{
					nTotalAffected += _Response.m_AffectedRows;
					++nResultsReceived;
					if (--InFlightBatchRemainingCommands[iRingHead] == 0)
					{
						iRingHead = (iRingHead + 1) % nMaxInFlightBatches;
						--nInFlightBatches;
					}
				}

				if (_Response.m_ErrorResponse)
				{
					ErrorResponse = fg_Move(_Response.m_ErrorResponse);

					return true;
				}

				return false;
			}
		;

		for (auto iBatch = co_await fg_Move(_ParameterBatches).f_GetPipelinedIterator(nMaxInFlightBatches); iBatch; co_await ++iBatch)
		{
			if ((*iBatch).f_IsEmpty())
				continue;

			// Drain buffered replies to reclaim pipeline slots and keep the receive buffer small without waiting for the server.
			for (;;)
			{
				NStorage::TCOptional<CBulkResponse> Response = co_await fp_TryReadBulkResponse();
				if (!Response)
					break;

				if (fApplyResponseAndCheckError(fg_Move(*Response)))
					break;
			}

			if (pProtocolError)
				co_return pProtocolError;
			if (ErrorResponse)
				break;

			// The server may buffer replies, so waiting for a slot before flushing could stall the pipeline.
			// Flush delivers those replies without ending the implicit transaction.
			while (nInFlightBatches >= nMaxInFlightBatches)
			{
				if (bUnflushedSends)
				{
					CPostgresWriteStream FlushMessage;
					fg_PostgresWriteFlush(FlushMessage);
					co_await fp_Send(FlushMessage.f_MoveVector());
					bUnflushedSends = false;
				}

				if (fApplyResponseAndCheckError(co_await fp_ReadBulkResponse()))
					break;
			}

			if (pProtocolError)
				co_return pProtocolError;
			if (ErrorResponse)
				break;

			for (auto const &Parameters : *iBatch)
			{
				if (auto pException = fg_PostgresCheckParameterTypes(_Name, ParameterTypeOIDs, Parameters))
					co_return fg_Move(pException);
			}

			CPostgresWriteStream BatchMessages;
			for (auto const &Parameters : *iBatch)
			{
				co_await fg_PostgresWriteBind(BatchMessages, {}, _Name, Parameters, ResultFormats);
				fg_PostgresWriteExecute(BatchMessages, {});
			}

			umint nBatchCommands = (*iBatch).f_GetLen();
			nExpectedResults += nBatchCommands;
			co_await fp_Send(BatchMessages.f_MoveVector());
			bAnythingSent = true;
			bUnflushedSends = true;

			InFlightBatchRemainingCommands[(iRingHead + nInFlightBatches) % nMaxInFlightBatches] = nBatchCommands;
			++nInFlightBatches;
		}

		if (nExpectedResults == 0)
			co_return umint(0);

		// After an error the server skips messages until Sync. Sync also ends an implicit transaction.
		CPostgresWriteStream SyncMessage;
		fg_PostgresWriteSync(SyncMessage);
		co_await fp_Send(SyncMessage.f_MoveVector());
		bFinalSyncSent = true;

		for (;;)
		{
			CBulkResponse Response = co_await fp_ReadBulkResponse();
			if (Response.m_pProtocolError)
				co_return Response.m_pProtocolError;

			if (Response.m_bAffectedRowsValid)
			{
				nTotalAffected += Response.m_AffectedRows;
				++nResultsReceived;
			}

			if (Response.m_ErrorResponse)
				ErrorResponse = fg_Move(Response.m_ErrorResponse);

			if (Response.m_Type == 'Z')
				break;
		}

		// Cleanup must not wait for another ReadyForQuery after this one has been consumed.
		bResynchronized = true;

		if (ErrorResponse)
		{
			auto ErrorMessage = NStr::CStr::CFormat("PostgreSQL query failed ({}): {}");
			ErrorMessage << ErrorResponse->m_Code;
			ErrorMessage << ErrorResponse->m_Message;

			co_return fg_PostgresSqlError(ErrorMessage, *ErrorResponse);
		}

		if (nResultsReceived != nExpectedResults)
			co_return DMibErrorInstance("PostgreSQL pipelined execution returned fewer CommandComplete messages than expected");

		co_return nTotalAffected;
	}

	auto CPostgresClientActor::f_ExecutePreparedRows(NStr::CStr _Name, NContainer::TCVector<CPostgresValue> _Parameters, umint _nRowsPerBatch)
		-> NConcurrency::TCAsyncGenerator<CPostgresDataRowBatch>
	{
		auto &Internal = *mp_pInternal;

		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		if (_Name.f_IsEmpty())
			co_return DMibErrorInstance("PostgreSQL prepared statement name is required");

		if (_nRowsPerBatch == 0)
			co_return DMibErrorInstance("PostgreSQL row stream batch size must be at least one");

		if (!co_await Internal.f_WaitForProtocolCommand())
			co_return fg_PostgresConnectionLossError("PostgreSQL socket is not connected");

		if (!Internal.m_Socket || Internal.m_bClosed)
		{
			Internal.f_EndProtocolCommand();
			co_return fg_PostgresConnectionLossError("PostgreSQL socket is not connected");
		}

		bool bStreamFinished = false;
		bool bCommandSent = false;
		bool bSyncSent = false;
		auto ProtocolCommandCleanup = co_await NConcurrency::fg_AsyncDestroy
			(
				[&]() -> NConcurrency::TCFuture<void>
				{
					auto pThis = this;
					auto pInternal = mp_pInternal.f_Get();
					bool bStreamFinishedLocal = bStreamFinished;
					bool bCommandSentLocal = bCommandSent;
					bool bSyncSentLocal = bSyncSent;
					auto EndProtocolCommand = g_OnScopeExit / [pInternal]
						{
							pInternal->f_EndProtocolCommand();
						}
					;

					// Once the send starts, cleanup must drain the response even if the caller abandons the stream.
					if (!bStreamFinishedLocal && bCommandSentLocal && pInternal->m_Socket && !pInternal->m_bClosed)
					{
						if (!bSyncSentLocal)
						{
							CPostgresWriteStream SyncMessage;
							fg_PostgresWriteSync(SyncMessage);
							co_await pThis->fp_Send(SyncMessage.f_MoveVector());
						}

						while (true)
						{
							auto MessageRef = co_await pThis->fp_ReadBackendMessageRef();
							CPostgresReadStream Stream;
							Stream.f_OpenRead(pInternal->m_ReceiveBuffer, MessageRef.m_PayloadOffset, MessageRef.m_PayloadLength);
							auto MessageCleanup = g_OnScopeExit / [&]
								{
									pThis->fp_ConsumeBackendMessage(MessageRef);
								}
							;
#if DMibEnableSafeCheck > 0
							auto SuspendGuard = NConcurrency::g_OnSuspend / []
								{
									DMibFastCheck(false);
								}
							;
#endif

							if (MessageRef.m_Type == 'Z')
							{
								pInternal->f_UpdateReadyStatus(co_await fg_PostgresDecodeReadyForQuery(Stream));
								break;
							}
						}
					}

					co_return {};
				}
			)
		;

		NContainer::TCVector<uint32> ParameterTypeOIDs;
		if (auto const *pParameterTypeOIDs = Internal.m_PreparedParameterTypes.f_FindEqual(_Name))
			ParameterTypeOIDs = *pParameterTypeOIDs;
		else
			ParameterTypeOIDs = co_await fp_DescribePreparedParameterTypes(_Name);

		if (auto pException = fg_PostgresCheckParameterTypes(_Name, ParameterTypeOIDs, _Parameters))
			co_return fg_Move(pException);

		CPostgresWriteStream QueryMessages;
		NContainer::TCVector<uint16> ResultFormats;
		ResultFormats.f_InsertLast(uint16(1));
		co_await fg_PostgresWriteBind(QueryMessages, {}, _Name, _Parameters, ResultFormats);
		fg_PostgresWriteDescribe(QueryMessages, EPostgresDescribeTarget::mc_Portal, {});
		// One batch can span several Execute requests. The row limit bounds delivery, but the server may still materialize the full result.
		uint32 const nRowsPerExecute = fg_PostgresRowsPerExecute(_nRowsPerBatch);
		fg_PostgresWriteExecute(QueryMessages, {}, nRowsPerExecute);
		fg_PostgresWriteFlush(QueryMessages);
		// The socket can finish sending after the stream is abandoned. Set bCommandSent before awaiting the send so cleanup knows to drain the response.
		bCommandSent = true;
		co_await fp_Send(QueryMessages.f_MoveVector());

		EPostgresStatementDrop StatementDrop = EPostgresStatementDrop::mc_None;
		NStorage::TCOptional<CPostgresErrorResponse> ErrorResponse;
		NStorage::TCOptional<CPostgresRowDescription> RowDescription;
		CPostgresDataRowBatch Batch;
		while (true)
		{
			auto MessageRef = co_await fp_ReadBackendMessageRef();
			bool bShouldYieldBatch = false;
			bool bShouldFinish = false;
			bool bShouldSync = false;
			bool bShouldExecuteMore = false;

			{
				CPostgresReadStream Stream;
				Stream.f_OpenRead(Internal.m_ReceiveBuffer, MessageRef.m_PayloadOffset, MessageRef.m_PayloadLength);
				auto MessageCleanup = g_OnScopeExit / [&]
					{
						fp_ConsumeBackendMessage(MessageRef);
					}
				;
				// The stream borrows receive buffer bytes, so decoding must finish before suspension.
#if DMibEnableSafeCheck > 0
				auto SuspendGuard = NConcurrency::g_OnSuspend / []
					{
						DMibFastCheck(false);
					}
				;
#endif

				switch (MessageRef.m_Type)
				{
				case '2': co_await fg_PostgresDecodeBindComplete(Stream); break;
				case 'n': co_await fg_PostgresDecodeNoData(Stream); break;
				case 'T': RowDescription = co_await fg_PostgresDecodeRowDescription(Stream); break;
				case 'D':
					if (!RowDescription)
						co_return DMibErrorInstance("PostgreSQL DataRow arrived before RowDescription");

					Batch.f_InsertLast(co_await fg_PostgresDecodeDataRow(Stream, *RowDescription));

					if (Batch.f_GetLen() >= _nRowsPerBatch)
						bShouldYieldBatch = true;
					break;
				case 'C':
					StatementDrop = Internal.f_OnCommandComplete(co_await fg_PostgresDecodeCommandComplete(Stream));
					bShouldSync = true;
					break;
				case 's': bShouldExecuteMore = true; break;
				case 'N': co_await fg_PostgresDecodeErrorResponse(Stream); break;
				case 'E':
					ErrorResponse = co_await fg_PostgresDecodeErrorResponse(Stream);
					bShouldSync = true;
					break;
				case 'Z':
					Internal.f_UpdateReadyStatus(co_await fg_PostgresDecodeReadyForQuery(Stream));
					bStreamFinished = true;
					Internal.f_OnStatementsDropped(StatementDrop);
					if (ErrorResponse)
					{
						auto ErrorMessage = NStr::CStr::CFormat("PostgreSQL query failed ({}): {}");
						ErrorMessage << ErrorResponse->m_Code;
						ErrorMessage << ErrorResponse->m_Message;

						co_return fg_PostgresSqlError(ErrorMessage, *ErrorResponse);
					}

					if (Batch.f_GetLen() != 0)
						bShouldYieldBatch = true;

					bShouldFinish = true;
					break;
				case 'I': bShouldSync = true; break;
				default: co_return fp_UnexpectedBackendMessage(MessageRef.m_Type);
				}
			}

			if (bShouldSync && !bSyncSent)
			{
				CPostgresWriteStream SyncMessage;
				fg_PostgresWriteSync(SyncMessage);
				// Mark Sync before the send can suspend. A duplicate Sync from cleanup would leave an extra ReadyForQuery for the next command.
				bSyncSent = true;
				co_await fp_Send(SyncMessage.f_MoveVector());
			}
			else if (bShouldExecuteMore)
			{
				CPostgresWriteStream ExecuteMessages;
				fg_PostgresWriteExecute(ExecuteMessages, {}, nRowsPerExecute);
				fg_PostgresWriteFlush(ExecuteMessages);
				co_await fp_Send(ExecuteMessages.f_MoveVector());
			}

			if (bShouldYieldBatch)
				co_yield fg_Move(Batch);

			if (bShouldFinish)
				co_return {};
		}
	}

	NConcurrency::TCFuture<void> CPostgresClientActor::f_DeallocatePrepared(NStr::CStr _Name)
	{
		auto &Internal = *mp_pInternal;

		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		if (_Name.f_IsEmpty())
			co_return DMibErrorInstance("PostgreSQL prepared statement name is required");

		// Closing a statement reserved for the client cache would leave a dangling cache entry.
		if (_Name.f_StartsWith("malterlib_"))
			co_return DMibErrorInstance("PostgreSQL prepared statement names starting with 'malterlib_' are reserved");

		if (!co_await Internal.f_WaitForProtocolCommand())
			co_return fg_PostgresConnectionLossError("PostgreSQL socket is not connected");

		if (!Internal.m_Socket || Internal.m_bClosed)
		{
			Internal.f_EndProtocolCommand();
			co_return fg_PostgresConnectionLossError("PostgreSQL socket is not connected");
		}

		auto ProtocolCommandCleanup = g_OnScopeExit / [&]
			{
				Internal.f_EndProtocolCommand();
			}
		;

		CPostgresWriteStream QueryMessages;
		fg_PostgresWriteClose(QueryMessages, EPostgresDescribeTarget::mc_Statement, _Name);
		fg_PostgresWriteSync(QueryMessages);
		Internal.m_PreparedParameterTypes.f_Remove(_Name);
		co_await fp_Send(QueryMessages.f_MoveVector());

		NStorage::TCOptional<CPostgresErrorResponse> ErrorResponse;
		while (true)
		{
			auto MessageRef = co_await fp_ReadBackendMessageRef();
			CPostgresReadStream Stream;
			Stream.f_OpenRead(Internal.m_ReceiveBuffer, MessageRef.m_PayloadOffset, MessageRef.m_PayloadLength);
			auto MessageCleanup = g_OnScopeExit / [&]
				{
					fp_ConsumeBackendMessage(MessageRef);
				}
			;
			// The stream borrows receive buffer bytes, so decoding must finish before suspension.
#if DMibEnableSafeCheck > 0
			auto SuspendGuard = NConcurrency::g_OnSuspend / []
				{
					DMibFastCheck(false);
				}
			;
#endif

			switch (MessageRef.m_Type)
			{
			case '3': co_await fg_PostgresDecodeCloseComplete(Stream); break;
			case 'N': co_await fg_PostgresDecodeErrorResponse(Stream); break;
			case 'E': ErrorResponse = co_await fg_PostgresDecodeErrorResponse(Stream); break;
			case 'Z':
				Internal.f_UpdateReadyStatus(co_await fg_PostgresDecodeReadyForQuery(Stream));
				if (ErrorResponse)
				{
					auto ErrorMessage = NStr::CStr::CFormat("PostgreSQL query failed ({}): {}");
					ErrorMessage << ErrorResponse->m_Code;
					ErrorMessage << ErrorResponse->m_Message;

					co_return fg_PostgresSqlError(ErrorMessage, *ErrorResponse);
				}

				co_return {};
			case 'I': break;
			default: co_return fp_UnexpectedBackendMessage(MessageRef.m_Type);
			}
		}
	}
}
