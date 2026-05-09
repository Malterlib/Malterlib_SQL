// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresClient_Actor_Internal.h"

namespace NMib::NSQL
{
	using CPostgresWriteRefStream = NStream::TCBinaryStreamMemoryRef<NStream::CBinaryStreamBigEndian, NContainer::CIOByteVector>;

	NStr::CStr fg_PostgresByteVectorToString(NContainer::CIOByteVector const &_Data)
	{
		return NStr::CStr((ch8 const *)_Data.f_GetArray(), _Data.f_GetLen());
	}

	CExceptionSql fg_PostgresConnectionLossError(NStr::CStr const &_Message)
	{
		return DMibErrorSqlInstance
			(
				_Message
				, fg_SqlErrorData(ESqlErrorCategory::mc_ConnectionLoss, ESqlErrorRetryClass::mc_RetryConnection, "postgres", NStr::CStr(), fg_TempCopy(_Message))
			)
		;
	}

	EPostgresStatementDrop fg_PostgresCommandStatementDrop(CPostgresCommandComplete const &_Command)
	{
		if (_Command.m_Tag == "DEALLOCATE ALL" || _Command.m_Tag == "DISCARD ALL")
			return EPostgresStatementDrop::mc_All;

		if (_Command.m_Tag.f_StartsWith("DEALLOCATE"))
			return EPostgresStatementDrop::mc_One;

		return EPostgresStatementDrop::mc_None;
	}

	// Session notifications can arrive between replies to a command.
	bool fg_PostgresIsAsynchronousMessage(uint8 _Type)
	{
		return _Type == 'S' || _Type == 'A';
	}

	// PostgreSQL treats the Execute row limit as signed 32-bit and finishes the portal when the limit is zero or negative.
	uint32 fg_PostgresRowsPerExecute(umint _nRowsPerBatch)
	{
		DMibFastCheck(_nRowsPerBatch != 0);
		constexpr umint c_MaxRowsPerExecute = umint(TCLimitsInt<int32>::mc_Max);
		return uint32(_nRowsPerBatch < c_MaxRowsPerExecute ? _nRowsPerBatch : c_MaxRowsPerExecute);
	}

	void CPostgresClientActor::CInternal::f_UpdateReadyStatus(EPostgresReadyForQueryStatus _ReadyStatus)
	{
		m_bInTransaction = _ReadyStatus != EPostgresReadyForQueryStatus::mc_Idle;
		m_bTransactionFailed = _ReadyStatus == EPostgresReadyForQueryStatus::mc_FailedTransaction;
		m_bResponsePending = false;
	}

	// Each distinct SQL text and parameter type list can keep a statement allocated on the server.
	void CPostgresClientActor::CInternal::f_CacheStatement(CPostgresPreparedStatementKey &&_Key, NStr::CStr const &_Name)
	{
		constexpr umint c_MaxCachedStatements = 256;
		if (!m_PreparedStatementCache.f_FindEqual(_Key) && m_PreparedStatementCache.f_GetLen() >= c_MaxCachedStatements)
		{
			auto iOldest = m_PreparedStatementCache.f_GetIterator();
			m_PendingStatementCloses.f_InsertLast(*iOldest);
			m_PreparedStatementCache.f_Remove(iOldest.f_GetKey());
		}

		m_PreparedStatementCache[fg_Move(_Key)] = _Name;
	}

	void CPostgresClientActor::CInternal::f_EvictStatement(CPostgresPreparedStatementKey const &_Key)
	{
		if (auto *pName = m_PreparedStatementCache.f_FindEqual(_Key))
		{
			m_PendingStatementCloses.f_InsertLast(*pName);
			m_PreparedStatementCache.f_Remove(_Key);
		}
	}

	EPostgresStatementDrop CPostgresClientActor::CInternal::f_OnCommandComplete(CPostgresCommandComplete const &_Command)
	{
		if (_Command.m_Tag == "COMMIT" || _Command.m_Tag == "ROLLBACK" || _Command.m_Tag == "PREPARE TRANSACTION")
			++m_nTransactionEndTags;
		else if (_Command.m_Tag == "RESET")
			++m_nResetTags;

		return fg_PostgresCommandStatementDrop(_Command);
	}

	// A DEALLOCATE tag omits the statement name. Invalidate the cache but queue closes for statements that may still exist on the server.
	void CPostgresClientActor::CInternal::f_OnStatementsDropped(EPostgresStatementDrop _Drop)
	{
		if (_Drop == EPostgresStatementDrop::mc_None)
			return;

		++m_nStatementDrops;

		// Another statement can reuse a dropped name with different parameter types.
		m_PreparedParameterTypes.f_Clear();

		if (_Drop == EPostgresStatementDrop::mc_One)
		{
			for (auto const &Name : m_PreparedStatementCache)
				m_PendingStatementCloses.f_InsertLast(Name);
		}

		m_PreparedStatementCache.f_Clear();
	}

	// Building the rest of the request can fail, so closes stay queued until f_RemoveSentStatementCloses.
	umint CPostgresClientActor::CInternal::f_WritePendingStatementCloses(CPostgresWriteStream &_Stream)
	{
		for (auto const &Name : m_PendingStatementCloses)
			fg_PostgresWriteClose(_Stream, EPostgresDescribeTarget::mc_Statement, Name);

		return m_PendingStatementCloses.f_GetLen();
	}

	void CPostgresClientActor::CInternal::f_RemoveSentStatementCloses(umint _nSent)
	{
		m_PendingStatementCloses.f_Remove(0, _nSent);
	}

	void CPostgresClientActor::CInternal::f_StopKeepAlive()
	{
		m_KeepAliveTimerSubscription.f_Clear();
	}

	void CPostgresClientActor::CInternal::f_MarkClosed()
	{
		bool bWasOpen = !m_bClosed;
		m_bClosed = true;
		m_bInTransaction = false;
		m_bTransactionFailed = false;

		if (m_ClosedPromise)
		{
			m_ClosedPromise->f_SetResult();
			m_ClosedPromise.f_Clear();
		}

		if (bWasOpen && m_fOnConnectionLost)
			DMibLogWarningOrDiscardResult(m_fOnConnectionLost(), "PostgreSQL client", "Failed to report a lost PostgreSQL connection");
	}

	// A paused stream can retain the command turn after the connection closes. Return false to waiting callers without transferring the turn.
	NConcurrency::TCFuture<bool> CPostgresClientActor::CInternal::f_WaitForProtocolCommand()
	{
		if (!m_bProtocolCommandInProgress)
		{
			m_bProtocolCommandInProgress = true;
			co_return true;
		}

		if (m_bClosed && !m_bConnectAgain)
			co_return false;

		NConcurrency::TCPromiseFuturePair<bool> Waiter;
		m_ProtocolCommandWaiters.f_InsertLast(fg_Move(Waiter.m_Promise));

		co_return co_await fg_Move(Waiter.m_Future);
	}

	void CPostgresClientActor::CInternal::f_FailProtocolCommandWaiters()
	{
		auto Waiters = fg_Move(m_ProtocolCommandWaiters);
		for (auto &Waiter : Waiters)
			Waiter.f_SetResult(false);
	}

	void CPostgresClientActor::CInternal::f_EndProtocolCommand()
	{
		// Reusing the connection before ReadyForQuery would hand this command's remaining response to the next command.
		if (m_bResponsePending)
		{
			f_MarkClosed();
			m_bResponsePending = false;
		}

		if (m_bClosed || !m_Socket)
		{
			m_bProtocolCommandInProgress = false;
			f_FailProtocolCommandWaiters();
			return;
		}

		// Hand the turn directly to the next waiter so another call cannot start before the waiter resumes.
		if (!m_ProtocolCommandWaiters.f_IsEmpty())
		{
			m_ProtocolCommandWaiters.f_PopFirst().f_SetResult(true);
			return;
		}

		m_bProtocolCommandInProgress = false;
	}

	NConcurrency::TCFuture<void> CPostgresClientActor::CInternal::f_ResetStartupConnection()
	{
		auto Socket = fg_Move(m_Socket);
		f_MarkClosed();
		m_ReceiveBuffer.f_RemoveFront(m_ReceiveBuffer.f_GetLen());
		m_ReceivePromise.f_Clear();
		m_ScramClientFirst.f_Clear();
		m_ScramClientFinal.f_Clear();

		if (Socket)
		{
			co_await Socket(&NNetwork::CAsyncSocketActor::f_CloseWithLinger, NNetwork::EAsyncSocketStatus_NormalClosure, NStr::CStr("PostgreSQL startup failed"), 1.0).f_Wrap()
				> NConcurrency::fg_LogError("PostgreSQL client", "Failed to close the PostgreSQL socket after startup failed")
			;
		}

		co_return {};
	}

	CPostgresClientActor::CPostgresClientActor()
		: mp_pInternal(fg_Construct())
	{
	}

	CPostgresClientActor::~CPostgresClientActor()
	{
	}

	NConcurrency::TCActor<CPostgresClientActor> fg_CreatePostgresClient()
	{
		return NConcurrency::fg_ConstructActor<CPostgresClientActor>();
	}

	NConcurrency::TCFuture<void> CPostgresClientActor::f_Close()
	{
		auto &Internal = *mp_pInternal;
		++Internal.m_nCloses;
		Internal.f_StopKeepAlive();

		// Do not wait for the command turn here. The caller closing the connection may also hold a paused row stream.
		co_await fp_CloseSocket();

		co_return {};
	}

	NConcurrency::TCFuture<void> CPostgresClientActor::fp_CloseSocket()
	{
		auto &Internal = *mp_pInternal;

		// A new connection can start while the socket closes. Clear the old state before suspending.
		auto Socket = fg_Move(Internal.m_Socket);
		Internal.f_MarkClosed();
		Internal.m_bConnectAgain = false; // The close ends an f_Connect in progress, so later commands fail at once.
		Internal.f_FailProtocolCommandWaiters(); // While f_Connect waits for TCP there is no socket whose close would fail them.
		Internal.m_PreparedStatementCache.f_Clear();
		Internal.m_PreparedParameterTypes.f_Clear();
		Internal.m_NextPreparedStatementID = 0;

		if (Socket)
		{
			co_await Socket(&NNetwork::CAsyncSocketActor::f_CloseWithLinger, NNetwork::EAsyncSocketStatus_NormalClosure, NStr::CStr("PostgreSQL client closed"), 1.0).f_Wrap()
				> NConcurrency::fg_LogError("PostgreSQL client", "Failed to close PostgreSQL socket")
			;
		}

		co_return {};
	}

	// The caller borrows receive buffer bytes, so this function must complete without suspension.
	void CPostgresClientActor::fp_CloseAfterProtocolViolation(NStr::CStr const &_Reason)
	{
		auto &Internal = *mp_pInternal;

		if (Internal.m_Socket)
		{
			Internal.m_Socket(&NNetwork::CAsyncSocketActor::f_CloseWithLinger, NNetwork::EAsyncSocketStatus_NormalClosure, _Reason, 1.0) > []
				(NConcurrency::TCAsyncResult<NNetwork::CAsyncSocketActor::CCloseInfo> &&_Result)
				{
					if (!_Result)
						DMibLogWithCategory(PostgreSQL, Info, "Failed to close PostgreSQL socket: {}", _Result.f_GetExceptionStr());
				}
			;
			Internal.m_Socket.f_Clear();
		}

		Internal.f_MarkClosed();
		Internal.m_PreparedStatementCache.f_Clear();
		Internal.m_PreparedParameterTypes.f_Clear();
		Internal.m_NextPreparedStatementID = 0;
	}

	// An unexpected response may be impossible to drain. For example, Sync cannot finish COPY FROM STDIN while the server waits for data. Close
	// without suspending because the caller borrows receive buffer bytes.
	NException::CExceptionPointer CPostgresClientActor::fp_UnexpectedBackendMessage(uint8 _Type)
	{
		fp_CloseAfterProtocolViolation(NStr::CStr("PostgreSQL client closed after an unexpected backend message"));

		if (_Type == 'G' || _Type == 'H' || _Type == 'W')
			return DMibErrorInstance("The PostgreSQL client closed the connection because it does not support COPY").f_ExceptionPointer();

		return DMibErrorInstance(NStr::CStr::CFormat("The PostgreSQL client closed the connection after receiving unexpected message type {}") << _Type).f_ExceptionPointer();
	}

	// This flag includes failed transactions. A buffered ReadyForQuery can update it after the socket closes, so check f_IsConnected
	// separately.
	NConcurrency::TCFuture<bool> CPostgresClientActor::f_IsInTransaction()
	{
		co_return mp_pInternal->m_bInTransaction;
	}

	NConcurrency::TCFuture<bool> CPostgresClientActor::f_IsTransactionFailed()
	{
		co_return mp_pInternal->m_bTransactionFailed;
	}

	NConcurrency::TCFuture<bool> CPostgresClientActor::f_IsConnected()
	{
		co_return mp_pInternal->m_Socket && !mp_pInternal->m_bClosed;
	}

	// The callback runs on close, or immediately if disconnected. Reconnecting clears the callback.
	NConcurrency::TCFuture<void> CPostgresClientActor::f_SetOnConnectionLost(NConcurrency::TCActorFunctorWeak<NConcurrency::TCFuture<void> ()> _fOnConnectionLost)
	{
		auto &Internal = *mp_pInternal;

		if (!Internal.m_Socket || Internal.m_bClosed)
		{
			DMibLogWarningOrDiscardResult(_fOnConnectionLost(), "PostgreSQL client", "Failed to report a lost PostgreSQL connection");

			co_return {};
		}

		Internal.m_fOnConnectionLost = fg_Move(_fOnConnectionLost);

		co_return {};
	}

	NConcurrency::TCFuture<uint64> CPostgresClientActor::f_GetStatementDropCount()
	{
		co_return mp_pInternal->m_nStatementDrops;
	}

	NConcurrency::TCFuture<CPostgresSessionCounters> CPostgresClientActor::f_GetSessionCounters()
	{
		co_return CPostgresSessionCounters
			{
				.m_nStatementDrops = mp_pInternal->m_nStatementDrops
				, .m_nTransactionEndTags = mp_pInternal->m_nTransactionEndTags
				, .m_nResetTags = mp_pInternal->m_nResetTags
			}
		;
	}

	// Wait for the current command to finish before reading the session state. A closed connection can wake the waiter early.
	NConcurrency::TCFuture<CPostgresSessionState> CPostgresClientActor::f_GetSessionState()
	{
		auto &Internal = *mp_pInternal;

		if (!co_await Internal.f_WaitForProtocolCommand())
			co_return CPostgresSessionState{.m_nStatementMismatches = Internal.m_nStatementMismatches};

		CPostgresSessionState State;
		State.m_nStatementMismatches = Internal.m_nStatementMismatches;
		if (Internal.m_bTransactionFailed)
			State.m_ReadyStatus = EPostgresReadyForQueryStatus::mc_FailedTransaction;
		else if (Internal.m_bInTransaction)
			State.m_ReadyStatus = EPostgresReadyForQueryStatus::mc_InTransaction;
		State.m_bConnected = Internal.m_Socket && !Internal.m_bClosed;

		Internal.f_EndProtocolCommand();

		co_return State;
	}

	NConcurrency::TCFuture<void> CPostgresClientActor::fp_Destroy()
	{
		auto &Internal = *mp_pInternal;

		++Internal.m_nCloses; // Coroutines still run until this function has finished, so end an f_Connect in progress.
		Internal.f_StopKeepAlive();
		co_await fp_CloseSocket();
		Internal.f_FailProtocolCommandWaiters();

		if (Internal.m_ClientActor)
			co_await fg_Move(Internal.m_ClientActor).f_Destroy();

		co_return {};
	}

	NConcurrency::TCFuture<void> CPostgresClientActor::fp_OnSocketData(uint64 _iConnection, NContainer::CSharedByteVector _Data)
	{
		auto &Internal = *mp_pInternal;

		if (_iConnection != Internal.m_iConnection)
			co_return {};

		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		Internal.m_ReceiveBuffer.f_InsertBack(_Data.f_GetArray(), _Data.f_GetLen());

		if (Internal.m_ReceivePromise)
		{
			Internal.m_ReceivePromise->f_SetResult();
			Internal.m_ReceivePromise.f_Clear();
		}

		co_return {};
	}

	NConcurrency::TCFuture<void> CPostgresClientActor::fp_OnSocketClose(uint64 _iConnection, bool _bTimedOut, NStr::CStr _Reason)
	{
		auto &Internal = *mp_pInternal;

		if (_iConnection != Internal.m_iConnection)
			co_return {};

		Internal.f_StopKeepAlive();
		Internal.m_bTimedOut = _bTimedOut;
		Internal.f_MarkClosed();

		if (Internal.m_ReceivePromise)
		{
			Internal.m_ReceivePromise->f_SetException(fg_PostgresConnectionLossError(NStr::CStr::CFormat("PostgreSQL socket closed ({})") << _Reason));
			Internal.m_ReceivePromise.f_Clear();
		}

		// Pending commands cannot use a closed connection even while a suspended stream owns the turn.
		Internal.m_bConnectAgain = Internal.m_bConnectAgain && _bTimedOut;
		if (!Internal.m_bConnectAgain)
			Internal.f_FailProtocolCommandWaiters();

		co_return {};
	}

	NConcurrency::TCFuture<void> CPostgresClientActor::fp_KeepAlive()
	{
		auto &Internal = *mp_pInternal;

		if (Internal.m_bClosed || !Internal.m_Socket)
			co_return {};

		// A keepalive query would queue behind a paused stream or run inside the caller's transaction. Refresh the timeout instead, unless the
		// client is waiting for the server.
		if (Internal.m_bProtocolCommandInProgress || Internal.m_bInTransaction)
		{
			if (Internal.m_nServerWaits == 0)
			{
				co_await Internal.m_Socket(&NNetwork::CAsyncSocketActor::f_SetTimeout, Internal.m_Settings.m_SocketTimeout).f_Wrap()
					> NConcurrency::fg_LogError("PostgreSQL client", "PostgreSQL keepalive failed to restart the socket timeout")
				;
			}

			co_return {};
		}

		co_await f_Execute("SELECT 1").f_Wrap() > NConcurrency::fg_LogError("PostgreSQL client", "PostgreSQL keepalive failed");

		co_return {};
	}

	NConcurrency::TCFuture<void> CPostgresClientActor::fp_Send(NContainer::CIOByteVector _Data)
	{
		auto &Internal = *mp_pInternal;

		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		if (!Internal.m_Socket || Internal.m_bClosed)
			co_return fg_PostgresConnectionLossError("PostgreSQL socket is not connected");

		Internal.m_bResponsePending = true;
		++Internal.m_nServerWaits;
		auto ServerWaitCleanup = g_OnScopeExit / [&]
			{
				--Internal.m_nServerWaits;
			}
		;
		auto SendResult = co_await Internal.m_Socket(&NNetwork::CAsyncSocketActor::f_SendData, NContainer::CSharedByteVector(fg_Move(_Data)), uint32(0)).f_Wrap();
		if (!SendResult)
		{
			// The server may have received only part of the message, so the connection cannot continue.
			Internal.f_MarkClosed();
			co_return fg_PostgresConnectionLossError(NStr::CStr::CFormat("PostgreSQL send failed: {}") << SendResult.f_GetExceptionStr());
		}

		co_return {};
	}

	// If another read starts before this one finishes, an abandoned stream has handed the response to cleanup. Only the new reader may consume the
	// wakeup and response. The bytes that a read waited for can be gone when it resumes, so check this after each wait.
	NException::CExceptionPointer CPostgresClientActor::fp_CheckLatestRead(uint64 _iReceiveWaiter) const
	{
		if (mp_pInternal->m_iReceiveWaiter != _iReceiveWaiter) [[unlikely]]
			return DMibErrorInstance("PostgreSQL read was superseded by a later read").f_ExceptionPointer();

		return {};
	}

	NConcurrency::TCFuture<void> CPostgresClientActor::fp_WaitForReceiveBytes(umint _nBytes, uint64 _iReceiveWaiter)
	{
		auto &Internal = *mp_pInternal;

		while (Internal.m_ReceiveBuffer.f_GetLen() < _nBytes)
		{
			if (Internal.m_bClosed)
				co_return fg_PostgresConnectionLossError("PostgreSQL socket closed while waiting for data");

			if (Internal.m_ReceivePromise)
				Internal.m_ReceivePromise->f_SetException(DMibErrorInstance("PostgreSQL read was superseded by a later read"));

			NConcurrency::TCPromiseFuturePair<void> Promise;
			Internal.m_ReceivePromise = Promise.m_Promise;

			{
				++Internal.m_nServerWaits;
				auto ServerWaitCleanup = g_OnScopeExit / [&]
					{
						--Internal.m_nServerWaits;
					}
				;
				co_await fg_Move(Promise.m_Future);
			}

			if (auto pException = fp_CheckLatestRead(_iReceiveWaiter))
				co_return fg_Move(pException);
		}

		co_return {};
	}

	NConcurrency::TCFuture<NContainer::CIOByteVector> CPostgresClientActor::fp_ReadBytes(umint _nBytes)
	{
		auto &Internal = *mp_pInternal;

		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		uint64 iReceiveWaiter = ++Internal.m_iReceiveWaiter;
		co_await fp_WaitForReceiveBytes(_nBytes, iReceiveWaiter);
		if (auto pException = fp_CheckLatestRead(iReceiveWaiter))
			co_return fg_Move(pException);

		NContainer::CIOByteVector Data;
		Data.f_Reserve(_nBytes);
		Internal.m_ReceiveBuffer.f_ReadFront
			(
				_nBytes
				, [&](umint _iStart, uint8 const *_pData, umint _nReadBytes) -> bool
				{
					Data.f_InsertLast(_pData, _nReadBytes);
					return true;
				}
			)
		;

		Internal.m_ReceiveBuffer.f_RemoveFront(_nBytes);

		co_return Data;
	}

	NConcurrency::TCFuture<CPostgresClientActor::CBackendMessageRef> CPostgresClientActor::fp_ReadBackendMessageRef()
	{
		auto &Internal = *mp_pInternal;

		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		uint64 iReceiveWaiter = ++Internal.m_iReceiveWaiter;
		while (true)
		{
			co_await fp_WaitForReceiveBytes(5, iReceiveWaiter);
			if (auto pException = fp_CheckLatestRead(iReceiveWaiter))
				co_return fg_Move(pException);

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

			uint8 Type = HeaderBytes[0];
			uint32 Length = (uint32(HeaderBytes[1]) << 24) | (uint32(HeaderBytes[2]) << 16) | (uint32(HeaderBytes[3]) << 8) | uint32(HeaderBytes[4]);

			if (auto pException = fg_PostgresCheckBackendMessageLength(Length))
				co_return fg_Move(pException);

			umint TotalLength = umint(Length) + 1;
			co_await fp_WaitForReceiveBytes(TotalLength, iReceiveWaiter);
			if (auto pException = fp_CheckLatestRead(iReceiveWaiter))
				co_return fg_Move(pException);

			CBackendMessageRef MessageRef{.m_Type = Type, .m_PayloadOffset = 5, .m_PayloadLength = umint(Length) - 4, .m_TotalLength = TotalLength};

			if (fg_PostgresIsAsynchronousMessage(Type))
			{
				auto pException = fp_CheckParameterStatus(MessageRef);
				fp_ConsumeBackendMessage(MessageRef);
				if (pException)
					co_return fg_Move(pException);

				continue;
			}

			co_return MessageRef;
		}
	}

	// The client sends and reads UTF-8 text. Generated literals rely on standard_conforming_strings to preserve backslashes.
	// ParameterStatus reports settings already in effect, so close the session if either setting is unsupported.
	NException::CExceptionPointer CPostgresClientActor::fp_CheckParameterStatus(CBackendMessageRef const &_Ref)
	{
		using namespace NStr;

		if (_Ref.m_Type != 'S')
			return {};

		CPostgresReadStream Stream;
		Stream.f_OpenRead(mp_pInternal->m_ReceiveBuffer, _Ref.m_PayloadOffset, _Ref.m_PayloadLength);
		auto Status = fg_PostgresDecodeParameterStatus(Stream);
		if (!Status)
		{
			fp_CloseAfterProtocolViolation(NStr::CStr("PostgreSQL client closed after an invalid ParameterStatus message"));
			return fg_Move(Status).f_GetException();
		}

		NStr::CStr const *pRequired = nullptr;
		if (Status->m_Name == "client_encoding")
			pRequired = &NStr::gc_Str<"UTF8">.m_Str;
		else if (Status->m_Name == "standard_conforming_strings")
			pRequired = &NStr::gc_Str<"on">.m_Str;

		if (!pRequired || Status->m_Value == *pRequired)
			return {};

		fp_CloseAfterProtocolViolation(NStr::CStr("PostgreSQL client closed after an unsupported session setting"));

		return DMibErrorInstance("PostgreSQL changed {} to '{}', which the client does not support. The client closed the connection"_f << Status->m_Name << Status->m_Value)
			.f_ExceptionPointer()
		;
	}

	// Count possible statement mismatches here so the pool also sees errors consumed while draining an abandoned command.
	void CPostgresClientActor::fp_ConsumeBackendMessage(CBackendMessageRef const &_Ref)
	{
		auto &Internal = *mp_pInternal;

		if (_Ref.m_Type == 'E')
		{
			CPostgresReadStream Stream;
			Stream.f_OpenRead(Internal.m_ReceiveBuffer, _Ref.m_PayloadOffset, _Ref.m_PayloadLength);
			auto Error = fg_PostgresDecodeErrorResponse(Stream);
			if (Error && (Error->m_Code == "0A000" || Error->m_Code == "26000" || Error->m_Code == "42P05"))
				++Internal.m_nStatementMismatches;
		}

		Internal.m_ReceiveBuffer.f_RemoveFront(_Ref.m_TotalLength);
	}
}
