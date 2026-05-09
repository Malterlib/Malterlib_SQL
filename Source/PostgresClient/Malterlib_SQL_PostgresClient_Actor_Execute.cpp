// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresClient_Actor_Internal.h"

namespace NMib::NSQL
{
	NConcurrency::TCFuture<CPostgresQueryResult> CPostgresClientActor::f_Execute(NStr::CStr _Sql)
	{
		co_return co_await f_ExecuteWithParameters(fg_Move(_Sql), {});
	}

	NConcurrency::TCFuture<CPostgresQueryResult> CPostgresClientActor::f_ExecuteWithParameters(NStr::CStr _Sql, NContainer::TCVector<CPostgresValue> _Parameters)
	{
		co_return co_await fp_ExecuteWithParameters(fg_Move(_Sql), fg_Move(_Parameters), true);
	}

	// Skips returned rows without decoding them. A value the client cannot decode therefore does not fail the statement.
	NConcurrency::TCFuture<CPostgresQueryResult> CPostgresClientActor::f_ExecuteWithParametersSkipRows(NStr::CStr _Sql, NContainer::TCVector<CPostgresValue> _Parameters)
	{
		co_return co_await fp_ExecuteWithParameters(fg_Move(_Sql), fg_Move(_Parameters), false);
	}

	NConcurrency::TCFuture<CPostgresQueryResult> CPostgresClientActor::fp_ExecuteWithParameters(NStr::CStr _Sql, NContainer::TCVector<CPostgresValue> _Parameters, bool _bDecodeRows)
	{
		auto &Internal = *mp_pInternal;

		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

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

		// A schema change can invalidate a cached statement if its result columns change. List columns explicitly when a table can gain columns
		// during the session.
		NContainer::TCVector<uint32> ParameterTypeOIDs = fg_PostgresBuildParameterTypeOIDs(_Parameters);
		CPostgresPreparedStatementKey PreparedStatementKey{_Sql, ParameterTypeOIDs};
		NStr::CStr PreparedStatementName;
		bool bParseStatement = false;
		if (NStr::CStr const *pCachedStatementName = Internal.m_PreparedStatementCache.f_FindEqual(PreparedStatementKey))
			PreparedStatementName = *pCachedStatementName;
		else
		{
			PreparedStatementName = "malterlib_";
			PreparedStatementName += NStr::CStr::fs_ToStr(++Internal.m_NextPreparedStatementID);
			bParseStatement = true;
		}

		CPostgresWriteStream QueryMessages;
		umint nSentStatementCloses = Internal.f_WritePendingStatementCloses(QueryMessages);
		if (bParseStatement)
			co_await fg_PostgresWriteParse(QueryMessages, PreparedStatementName, _Sql, ParameterTypeOIDs);

		NContainer::TCVector<uint16> ResultFormats;
		ResultFormats.f_InsertLast(uint16(1));
		co_await fg_PostgresWriteBind(QueryMessages, {}, PreparedStatementName, _Parameters, ResultFormats);
		fg_PostgresWriteDescribe(QueryMessages, EPostgresDescribeTarget::mc_Portal, {});
		fg_PostgresWriteExecute(QueryMessages, {});
		fg_PostgresWriteSync(QueryMessages);
		co_await fp_Send(QueryMessages.f_MoveVector());
		Internal.f_RemoveSentStatementCloses(nSentStatementCloses);

		CPostgresQueryResult Result;
		NException::CExceptionPointer pDecodeException;
		NStorage::TCOptional<CPostgresErrorResponse> ErrorResponse;
		NStorage::TCOptional<CPostgresRowDescription> RowDescription;
		bool bParseCompleted = !bParseStatement;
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
			case '1':
				co_await fg_PostgresDecodeParseComplete(Stream);
				bParseCompleted = true;

				break;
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

					if (!_bDecodeRows)
						break;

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
				// A successful Parse allocates a named statement even if Bind or Execute fails. Cache it so retries do not leak statements.
				if (bParseStatement && bParseCompleted)
					Internal.f_CacheStatement(fg_Move(PreparedStatementKey), PreparedStatementName);

				if (Result.m_CommandComplete)
					Internal.f_OnStatementsDropped(Internal.f_OnCommandComplete(*Result.m_CommandComplete));

				// A schema change can invalidate the result shape, and a command tag can miss a deallocation. Both cases require a fresh Parse.
				if (ErrorResponse && !bParseStatement && (ErrorResponse->m_Code == "0A000" || ErrorResponse->m_Code == "26000"))
					Internal.f_EvictStatement(PreparedStatementKey);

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
			case '3': break;
			case 'I': break;
			default: co_return fp_UnexpectedBackendMessage(MessageRef.m_Type);
			}
		}
	}

	NConcurrency::TCAsyncGenerator<CPostgresDataRowBatch> CPostgresClientActor::f_ExecuteRows(NStr::CStr _Sql, NContainer::TCVector<CPostgresValue> _Parameters, umint _nRowsPerBatch)
	{
		auto &Internal = *mp_pInternal;

		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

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
		bool bParseStatement = false;
		bool bParseCompleted = false;
		CPostgresPreparedStatementKey PreparedStatementKey;
		NStr::CStr PreparedStatementName;
		auto ProtocolCommandCleanup = co_await NConcurrency::fg_AsyncDestroy
			(
				[&]() -> NConcurrency::TCFuture<void>
				{
					auto pThis = this;
					auto pInternal = &Internal;
					bool bStreamFinishedLocal = bStreamFinished;
					bool bCommandSentLocal = bCommandSent;
					bool bSyncSentLocal = bSyncSent;
					bool bParseStatementLocal = bParseStatement;
					bool bParseCompletedLocal = bParseCompleted;
					CPostgresPreparedStatementKey PreparedStatementKeyLocal = PreparedStatementKey;
					NStr::CStr PreparedStatementNameLocal = PreparedStatementName;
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

							if (MessageRef.m_Type == '1')
								bParseCompletedLocal = true;
							else if (MessageRef.m_Type == 'Z')
							{
								pInternal->f_UpdateReadyStatus(co_await fg_PostgresDecodeReadyForQuery(Stream));
								break;
							}
						}

						if (bParseStatementLocal && bParseCompletedLocal)
							pInternal->f_CacheStatement(fg_Move(PreparedStatementKeyLocal), PreparedStatementNameLocal);
					}

					co_return {};
				}
			)
		;

		NContainer::TCVector<uint32> ParameterTypeOIDs = fg_PostgresBuildParameterTypeOIDs(_Parameters);
		PreparedStatementKey = CPostgresPreparedStatementKey{_Sql, ParameterTypeOIDs};
		if (NStr::CStr const *pCachedStatementName = Internal.m_PreparedStatementCache.f_FindEqual(PreparedStatementKey))
			PreparedStatementName = *pCachedStatementName;
		else
		{
			PreparedStatementName = "malterlib_";
			PreparedStatementName += NStr::CStr::fs_ToStr(++Internal.m_NextPreparedStatementID);
			bParseStatement = true;
		}

		CPostgresWriteStream QueryMessages;
		umint nSentStatementCloses = Internal.f_WritePendingStatementCloses(QueryMessages);
		if (bParseStatement)
			co_await fg_PostgresWriteParse(QueryMessages, PreparedStatementName, _Sql, ParameterTypeOIDs);

		NContainer::TCVector<uint16> ResultFormats;
		ResultFormats.f_InsertLast(uint16(1));
		co_await fg_PostgresWriteBind(QueryMessages, {}, PreparedStatementName, _Parameters, ResultFormats);
		fg_PostgresWriteDescribe(QueryMessages, EPostgresDescribeTarget::mc_Portal, {});
		// One batch can span several Execute requests. The row limit bounds delivery, but the server may still materialize the full result.
		uint32 const nRowsPerExecute = fg_PostgresRowsPerExecute(_nRowsPerBatch);
		fg_PostgresWriteExecute(QueryMessages, {}, nRowsPerExecute);
		fg_PostgresWriteFlush(QueryMessages);
		// The socket can finish sending after the stream is abandoned. Set bCommandSent before awaiting the send so cleanup knows to drain the response.
		bCommandSent = true;
		co_await fp_Send(QueryMessages.f_MoveVector());
		Internal.f_RemoveSentStatementCloses(nSentStatementCloses);

		NStorage::TCOptional<CPostgresErrorResponse> ErrorResponse;
		NStorage::TCOptional<CPostgresRowDescription> RowDescription;
		CPostgresDataRowBatch Batch;
		bParseCompleted = !bParseStatement;
		EPostgresStatementDrop StatementDrop = EPostgresStatementDrop::mc_None;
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
				case '1':
					co_await fg_PostgresDecodeParseComplete(Stream);
					bParseCompleted = true;
					break;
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
					// A successful Parse allocates a named statement even if Bind or Execute fails. Cache it so retries do not leak statements.
					if (bParseStatement && bParseCompleted)
						Internal.f_CacheStatement(fg_Move(PreparedStatementKey), PreparedStatementName);

					Internal.f_OnStatementsDropped(StatementDrop);

					// A schema change can invalidate the result shape, and a command tag can miss a deallocation. Both cases require a fresh Parse.
					if (ErrorResponse && !bParseStatement && (ErrorResponse->m_Code == "0A000" || ErrorResponse->m_Code == "26000"))
						Internal.f_EvictStatement(PreparedStatementKey);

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
				case '3': break;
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

	NConcurrency::TCAsyncGenerator<CPostgresRowStreamItem> CPostgresClientActor::f_ExecuteRowsStream(NStr::CStr _Sql, NContainer::TCVector<CPostgresValue> _Parameters, umint _nRowsPerBatch)
	{
		auto &Internal = *mp_pInternal;

		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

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
		bool bParseStatement = false;
		bool bParseCompleted = false;
		CPostgresPreparedStatementKey PreparedStatementKey;
		NStr::CStr PreparedStatementName;
		auto ProtocolCommandCleanup = co_await NConcurrency::fg_AsyncDestroy
			(
				[&]() -> NConcurrency::TCFuture<void>
				{
					auto pThis = this;
					auto pInternal = &Internal;
					bool bStreamFinishedLocal = bStreamFinished;
					bool bCommandSentLocal = bCommandSent;
					bool bSyncSentLocal = bSyncSent;
					bool bParseStatementLocal = bParseStatement;
					bool bParseCompletedLocal = bParseCompleted;
					CPostgresPreparedStatementKey PreparedStatementKeyLocal = PreparedStatementKey;
					NStr::CStr PreparedStatementNameLocal = PreparedStatementName;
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

							if (MessageRef.m_Type == '1')
								bParseCompletedLocal = true;
							else if (MessageRef.m_Type == 'Z')
							{
								pInternal->f_UpdateReadyStatus(co_await fg_PostgresDecodeReadyForQuery(Stream));
								break;
							}
						}

						if (bParseStatementLocal && bParseCompletedLocal)
							pInternal->f_CacheStatement(fg_Move(PreparedStatementKeyLocal), PreparedStatementNameLocal);
					}

					co_return {};
				}
			)
		;

		NContainer::TCVector<uint32> ParameterTypeOIDs = fg_PostgresBuildParameterTypeOIDs(_Parameters);
		PreparedStatementKey = CPostgresPreparedStatementKey{_Sql, ParameterTypeOIDs};
		if (NStr::CStr const *pCachedStatementName = Internal.m_PreparedStatementCache.f_FindEqual(PreparedStatementKey))
			PreparedStatementName = *pCachedStatementName;
		else
		{
			PreparedStatementName = "malterlib_";
			PreparedStatementName += NStr::CStr::fs_ToStr(++Internal.m_NextPreparedStatementID);
			bParseStatement = true;
		}

		CPostgresWriteStream QueryMessages;
		umint nSentStatementCloses = Internal.f_WritePendingStatementCloses(QueryMessages);
		if (bParseStatement)
			co_await fg_PostgresWriteParse(QueryMessages, PreparedStatementName, _Sql, ParameterTypeOIDs);

		NContainer::TCVector<uint16> ResultFormats;
		ResultFormats.f_InsertLast(uint16(1));
		co_await fg_PostgresWriteBind(QueryMessages, {}, PreparedStatementName, _Parameters, ResultFormats);
		fg_PostgresWriteDescribe(QueryMessages, EPostgresDescribeTarget::mc_Portal, {});
		// One batch can span several Execute requests. The row limit bounds delivery, but the server may still materialize the full result.
		uint32 const nRowsPerExecute = fg_PostgresRowsPerExecute(_nRowsPerBatch);
		fg_PostgresWriteExecute(QueryMessages, {}, nRowsPerExecute);
		fg_PostgresWriteFlush(QueryMessages);
		// The socket can finish sending after the stream is abandoned. Set bCommandSent before awaiting the send so cleanup knows to drain the response.
		bCommandSent = true;
		co_await fp_Send(QueryMessages.f_MoveVector());
		Internal.f_RemoveSentStatementCloses(nSentStatementCloses);

		NStorage::TCOptional<CPostgresErrorResponse> ErrorResponse;
		NStorage::TCOptional<CPostgresRowDescription> RowDescription;
		bool bDescriptionYielded = false;
		CPostgresDataRowBatch Batch;
		bParseCompleted = !bParseStatement;
		EPostgresStatementDrop StatementDrop = EPostgresStatementDrop::mc_None;
		while (true)
		{
			auto MessageRef = co_await fp_ReadBackendMessageRef();
			bool bShouldYieldDescription = false;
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
				case '1':
					co_await fg_PostgresDecodeParseComplete(Stream);
					bParseCompleted = true;
					break;
				case '2': co_await fg_PostgresDecodeBindComplete(Stream); break;
				case 'n': co_await fg_PostgresDecodeNoData(Stream); break;
				case 'T': RowDescription = co_await fg_PostgresDecodeRowDescription(Stream); break;
				case 'D':
					if (!RowDescription)
						co_return DMibErrorInstance("PostgreSQL DataRow arrived before RowDescription");

					Batch.f_InsertLast(co_await fg_PostgresDecodeDataRow(Stream, *RowDescription));

					if (!bDescriptionYielded)
					{
						bDescriptionYielded = true;
						bShouldYieldDescription = true;
					}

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
					// A successful Parse allocates a named statement even if Bind or Execute fails. Cache it so retries do not leak statements.
					if (bParseStatement && bParseCompleted)
						Internal.f_CacheStatement(fg_Move(PreparedStatementKey), PreparedStatementName);

					Internal.f_OnStatementsDropped(StatementDrop);

					// A schema change can invalidate the result shape, and a command tag can miss a deallocation. Both cases require a fresh Parse.
					if (ErrorResponse && !bParseStatement && (ErrorResponse->m_Code == "0A000" || ErrorResponse->m_Code == "26000"))
						Internal.f_EvictStatement(PreparedStatementKey);

					if (ErrorResponse)
					{
						auto ErrorMessage = NStr::CStr::CFormat("PostgreSQL query failed ({}): {}");
						ErrorMessage << ErrorResponse->m_Code;
						ErrorMessage << ErrorResponse->m_Message;

						co_return fg_PostgresSqlError(ErrorMessage, *ErrorResponse);
					}

					if (!bDescriptionYielded && RowDescription)
					{
						bDescriptionYielded = true;
						bShouldYieldDescription = true;
					}

					if (Batch.f_GetLen() != 0)
						bShouldYieldBatch = true;

					bShouldFinish = true;
					break;
				case '3': break;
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

			if (bShouldYieldDescription)
				co_yield CPostgresRowStreamItem{.m_Description = *RowDescription};

			if (bShouldYieldBatch)
				co_yield CPostgresRowStreamItem{.m_Rows = fg_Move(Batch)};

			if (bShouldFinish)
				co_return {};
		}
	}

	NStr::CStr fg_PostgresBeginTransactionSql(bool _bReadOnly, CSqlTransactionSettings _Settings)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "BEGIN TRANSACTION";
			if (_bReadOnly)
				Appender += " READ ONLY";

			auto const bNeedsIsolationSeparator = _bReadOnly && _Settings.m_Isolation != ESqlTransactionIsolation::mc_Default;
			if (bNeedsIsolationSeparator)
				Appender += ",";

			switch (_Settings.m_Isolation)
			{
			case ESqlTransactionIsolation::mc_Default: break;
			case ESqlTransactionIsolation::mc_ReadCommitted: Appender += " ISOLATION LEVEL READ COMMITTED"; break;
			case ESqlTransactionIsolation::mc_RepeatableRead: Appender += " ISOLATION LEVEL REPEATABLE READ"; break;
			case ESqlTransactionIsolation::mc_Serializable: Appender += " ISOLATION LEVEL SERIALIZABLE"; break;
			}
		}

		return Sql;
	}

	NConcurrency::TCFuture<void> CPostgresClientActor::f_BeginTransaction(bool _bReadOnly, CSqlTransactionSettings _Settings)
	{
		CPostgresQueryResult Result = co_await f_Execute(fg_PostgresBeginTransactionSql(_bReadOnly, _Settings));
		if (!Result.m_CommandComplete || Result.m_CommandComplete->m_Tag != "BEGIN")
			co_return DMibErrorInstance("PostgreSQL did not acknowledge transaction begin");

		if (Result.m_ReadyStatus != EPostgresReadyForQueryStatus::mc_InTransaction)
			co_return DMibErrorInstance("PostgreSQL acknowledged BEGIN but did not report an active transaction");

		co_return {};
	}

	NConcurrency::TCFuture<void> CPostgresClientActor::f_CommitTransaction()
	{
		CPostgresQueryResult Result = co_await f_Execute("COMMIT TRANSACTION");
		if (!Result.m_CommandComplete || Result.m_CommandComplete->m_Tag != "COMMIT")
			co_return DMibErrorInstance("PostgreSQL did not acknowledge transaction commit");

		if (Result.m_ReadyStatus != EPostgresReadyForQueryStatus::mc_Idle)
			co_return DMibErrorInstance("PostgreSQL acknowledged COMMIT but did not report an idle session");

		co_return {};
	}

	NConcurrency::TCFuture<void> CPostgresClientActor::f_RollbackTransaction()
	{
		CPostgresQueryResult Result = co_await f_Execute("ROLLBACK TRANSACTION");
		if (!Result.m_CommandComplete || Result.m_CommandComplete->m_Tag != "ROLLBACK")
			co_return DMibErrorInstance("PostgreSQL did not acknowledge transaction rollback");

		if (Result.m_ReadyStatus != EPostgresReadyForQueryStatus::mc_Idle)
			co_return DMibErrorInstance("PostgreSQL acknowledged ROLLBACK but did not report an idle session");

		co_return {};
	}
}
