// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresClient_Internal.h"

#include <Mib/Container/Map>
#include <Mib/Container/PagedByteVector>
#include <Mib/Concurrency/AsyncDestroy>
#include <Mib/Concurrency/LogError>
#include <Mib/Cryptography/Certificate>
#include <Mib/Network/AsyncSocket>
#include <Mib/Network/SSL>
#include <Mib/Network/Sockets/SSL>
#include <Mib/Network/Sockets/TCP>
#include <Mib/Stream/ByteVector>
#include <Mib/Storage/SharedPointer>

namespace NMib::NSQL
{
	namespace
	{
		using CPostgresWriteRefStream = NStream::TCBinaryStreamMemoryRef<NStream::CBinaryStreamBigEndian, NContainer::CIOByteVector>;

		NStr::CStr fg_PostgresByteVectorToString(NContainer::CIOByteVector const &_Data)
		{
			return NStr::CStr((ch8 const *)_Data.f_GetArray(), _Data.f_GetLen());
		}

		struct CPostgresPreparedStatementKey
		{
			constexpr auto operator <=> (CPostgresPreparedStatementKey const &_Other) const noexcept = default;

			NStr::CStr m_Sql;
			NContainer::TCVector<uint32> m_ParameterTypeOIDs;
		};

		CExceptionSql fg_PostgresConnectionLossError(NStr::CStr const &_Message)
		{
			return DMibErrorSqlInstance
				(
					_Message
					, fg_SqlErrorData(ESqlErrorCategory::mc_ConnectionLoss, ESqlErrorRetryClass::mc_RetryConnection, "postgres", NStr::CStr(), fg_TempCopy(_Message))
				)
			;
		}

		enum class EPostgresStatementDrop
		{
			mc_None
			, mc_One // The command tag omits the name of a statement dropped by a named DEALLOCATE.
			, mc_All
		};

		EPostgresStatementDrop fg_PostgresCommandStatementDrop(CPostgresCommandComplete const &_Command)
		{
			if (_Command.m_Tag == "DEALLOCATE ALL" || _Command.m_Tag == "DISCARD ALL")
				return EPostgresStatementDrop::mc_All;

			if (_Command.m_Tag.f_StartsWith("DEALLOCATE"))
				return EPostgresStatementDrop::mc_One;

			return EPostgresStatementDrop::mc_None;
		}

		// Filter ParameterStatus and NotificationResponse before passing messages to the command response loops.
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

		struct CPostgresChannelBindingState
		{
			NThread::CLowLevelLock m_Lock;
			NContainer::CByteVector m_Data;
		};
	}

	struct CPostgresClientActor::CInternal : public NConcurrency::CActorInternal
	{
		void f_UpdateReadyStatus(EPostgresReadyForQueryStatus _ReadyStatus);
		void f_CacheStatement(CPostgresPreparedStatementKey &&_Key, NStr::CStr const &_Name);
		void f_EvictStatement(CPostgresPreparedStatementKey const &_Key);
		EPostgresStatementDrop f_OnCommandComplete(CPostgresCommandComplete const &_Command);
		void f_OnStatementsDropped(EPostgresStatementDrop _Drop);
		umint f_WritePendingStatementCloses(CPostgresWriteStream &_Stream);
		void f_RemoveSentStatementCloses(umint _nSent);
		void f_StopKeepAlive();
		void f_MarkClosed();
		NConcurrency::TCFuture<bool> f_WaitForProtocolCommand();
		void f_FailProtocolCommandWaiters();
		void f_EndProtocolCommand();
		NConcurrency::TCFuture<void> f_ResetStartupConnection();

		CPostgresConnectionSettings m_Settings;
		NConcurrency::TCActor<NNetwork::CAsyncSocketClientActor> m_ClientActor;
		NConcurrency::TCActorInterface<NNetwork::CAsyncSocketActor> m_Socket;
		NConcurrency::CActorSubscription m_KeepAliveTimerSubscription;
		NConcurrency::TCActorFunctorWeak<NConcurrency::TCFuture<void> ()> m_fOnConnectionLost;
		NContainer::CPagedByteVector m_ReceiveBuffer{4096};
		NStorage::TCOptional<NConcurrency::TCPromise<void>> m_ReceivePromise;
		uint64 m_iReceiveWaiter = 0;                                                          // The latest read owns the wakeup from m_ReceivePromise.
		NContainer::TCLinkedList<NConcurrency::TCPromise<bool>> m_ProtocolCommandWaiters;
		NStorage::TCOptional<CPostgresScramClientFirstMessage> m_ScramClientFirst;
		NStorage::TCOptional<CPostgresScramClientFinalMessage> m_ScramClientFinal;
		NContainer::TCMap<CPostgresPreparedStatementKey, NStr::CStr> m_PreparedStatementCache;
		NContainer::TCVector<NStr::CStr> m_PendingStatementCloses;                            // The next SQL text request or f_PrepareStatement closes these uncached statements.
		NContainer::TCMap<NStr::CStr, NContainer::TCVector<uint32>> m_PreparedParameterTypes; // The server's parameter type OIDs for each named statement.
		uint64 m_nStatementDrops = 0;                                                         // Counts tags that can drop statements, even if the session had none.
		uint64 m_nTransactionEndTags = 0;
		uint64 m_nResetTags = 0;
		uint64 m_nStatementMismatches = 0;
		uint64 m_NextPreparedStatementID = 0;
		uint64 m_nCloses = 0;                                                                 // A call to f_Close invalidates any f_Connect still in progress.
		uint64 m_iConnection = 0;                                                             // Deliveries from the socket of an earlier connection are ignored.
		bool m_bProtocolCommandInProgress = false;
		bool m_bClosed = false;
		bool m_bInTransaction = false;
		bool m_bTransactionFailed = false;
		bool m_bResponsePending = false;                                                      // A send was attempted. Ending before reading ReadyForQuery marks the connection closed.
		umint m_nServerWaits = 0;                                                             // Counts in-progress sends and reads that wait for the server.
	};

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

	// A named DEALLOCATE can invalidate any cached statement. The rest can still exist on the server and need to be closed.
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

		if (bWasOpen && m_fOnConnectionLost)
			DMibLogWarningOrDiscardResult(m_fOnConnectionLost(), "PostgreSQL client", "Failed to report a lost PostgreSQL connection");
	}

	// Returns false without acquiring the turn when the connection closes while another call owns it. A suspended row stream can still own the turn.
	NConcurrency::TCFuture<bool> CPostgresClientActor::CInternal::f_WaitForProtocolCommand()
	{
		if (!m_bProtocolCommandInProgress)
		{
			m_bProtocolCommandInProgress = true;
			co_return true;
		}

		if (m_bClosed)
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
		// Clear the connection state before suspending, as fp_CloseSocket does.
		auto Socket = fg_Move(m_Socket);
		f_MarkClosed();
		m_ReceiveBuffer.f_RemoveFront(m_ReceiveBuffer.f_GetLen());
		m_ReceivePromise.f_Clear();
		m_ScramClientFirst.f_Clear();
		m_ScramClientFinal.f_Clear();

		if (Socket)
		{
			co_await Socket(&NNetwork::CAsyncSocketActor::f_CloseWithLinger, NNetwork::EAsyncSocketStatus_NormalClosure, NStr::CStr("PostgreSQL startup failed"), 1.0).f_Wrap()
				> NConcurrency::fg_LogError("PostgreSQL client", "Failed to close failed PostgreSQL startup socket")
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

	NConcurrency::TCFuture<void> CPostgresClientActor::f_Connect(CPostgresConnectionSettings _Settings)
	{
		auto &Internal = *mp_pInternal;
		uint64 nCloses = Internal.m_nCloses;

		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		// A suspended stream can still own the closed connection's turn. Reconnecting would let that stream read from the new socket.
		if (!co_await Internal.f_WaitForProtocolCommand())
			co_return fg_PostgresConnectionLossError("PostgreSQL connection is still used by an unfinished row stream");

		if (Internal.m_Socket && !Internal.m_bClosed)
		{
			Internal.f_EndProtocolCommand();
			co_return DMibErrorInstance("PostgreSQL socket is already connected");
		}

		// A closed socket can still deliver data and its close while this call clears the receive state and connects the new socket.
		uint64 iConnection = ++Internal.m_iConnection;

		auto ProtocolCommandCleanup = g_OnScopeExit / [&]
			{
				Internal.f_EndProtocolCommand();
			}
		;

		// A close during socket setup must cancel the connection even if there is no socket to close yet.
		auto OnResume = co_await NConcurrency::fg_OnResume
			(
				[&]() -> NException::CExceptionPointer
				{
					if (Internal.m_nCloses != nCloses)
						return fg_PostgresConnectionLossError("PostgreSQL client was closed while connecting").f_ExceptionPointer();

					return {};
				}
			)
		;

		if (_Settings.m_Host.f_IsEmpty())
			co_return DMibErrorInstance("PostgreSQL host is required");

		if (_Settings.m_User.f_IsEmpty())
			co_return DMibErrorInstance("PostgreSQL user is required");

		if (_Settings.m_Database.f_IsEmpty())
			co_return DMibErrorInstance("PostgreSQL database is required");

		// Timers need a period of at least a millisecond, and an interval of zero or less turns the keepalive off.
		if (_Settings.m_KeepAliveInterval > 0.0 && _Settings.m_KeepAliveInterval < 0.001)
			co_return DMibErrorInstance("PostgreSQL keepalive interval must be at least one millisecond, or zero to turn it off");

		// The socket checks its timeout with a timer of half the timeout, and a timeout of zero turns it off.
		if (_Settings.m_SocketTimeout != 0.0 && !(_Settings.m_SocketTimeout >= 0.002))
			co_return DMibErrorInstance("PostgreSQL socket timeout must be at least two milliseconds, or zero to turn it off");

		if (Internal.m_ClientActor)
			co_await fg_Move(Internal.m_ClientActor).f_Destroy();

		Internal.f_StopKeepAlive();
		Internal.m_fOnConnectionLost.f_Clear();
		Internal.m_Settings = _Settings;
		Internal.m_Socket.f_Clear();
		Internal.m_ReceiveBuffer.f_RemoveFront(Internal.m_ReceiveBuffer.f_GetLen());
		Internal.m_ReceivePromise.f_Clear();
		Internal.m_ScramClientFirst.f_Clear();
		Internal.m_ScramClientFinal.f_Clear();
		Internal.m_PreparedStatementCache.f_Clear();
		Internal.m_PreparedParameterTypes.f_Clear();
		Internal.m_NextPreparedStatementID = 0;

		Internal.m_ClientActor = NConcurrency::fg_ConstructActor<NNetwork::CAsyncSocketClientActor>();
		co_await Internal.m_ClientActor(&NNetwork::CAsyncSocketClientActor::f_SetDefaultTimeout, _Settings.m_SocketTimeout);
		// A socket size rejection would close the connection even for valid frontend messages. Parse and Bind enforce PostgreSQL's own length limit.
		co_await Internal.m_ClientActor(&NNetwork::CAsyncSocketClientActor::f_SetDefaultMaxMessageSize, TCLimitsInt<umint>::mc_Max);
		if (_Settings.m_bRequireTLS)
		{
			// The server accepts SSLRequest with one byte, 'S', then waits for the TLS handshake.
			NNetwork::FAsyncSocketUpgradeCheckFactory fCheckUpgradeFactory = []() -> NNetwork::FAsyncSocketUpgradeCheck
				{
					return [](NContainer::CPagedByteVector const &_Data) -> NNetwork::CAsyncSocketUpgradeCheckResult
						{
							if (_Data.f_IsEmpty())
								return {};

							uint8 Response = 0;
							_Data.f_ReadFront
								(
									1
									, [&](umint _iStart, uint8 const *_pData, umint _nBytes) -> bool
									{
										Response = _pData[0];
										return false;
									}
								)
							;

							if (Response == 'S')
								return {.m_Result = NNetwork::EAsyncSocketUpgradeCheckResult_Upgrade, .m_nBytesConsumed = 1};

							return {.m_Result = NNetwork::EAsyncSocketUpgradeCheckResult_UpgradeWillNeverHappen};
						}
					;
				}
			;
			co_await Internal.m_ClientActor(&NNetwork::CAsyncSocketClientActor::f_SetDefaultUpgradeCheckFactory, fCheckUpgradeFactory);
		}

		Internal.m_bClosed = false;
		Internal.m_bInTransaction = false;
		Internal.m_bTransactionFailed = false;

		// A server that is restarting refuses connections, so a failure to reach it is a connection loss that a retry can resolve.
		auto ConnectResult = co_await Internal.m_ClientActor
			(
				&NNetwork::CAsyncSocketClientActor::f_Connect
				, _Settings.m_Host
				, NStr::CStr()
				, NNetwork::ENetAddressType_None
				, _Settings.m_Port
				, NNetwork::CSocket_TCP::fs_GetFactory()
			)
			.f_Wrap()
		;
		if (!ConnectResult)
			co_return fg_PostgresConnectionLossError(NStr::CStr::CFormat("PostgreSQL connection failed: {}") << ConnectResult.f_GetExceptionStr());

		NNetwork::CAsyncSocketNewClientConnection NewConnection = fg_Move(*ConnectResult);

		// The socket owns its callbacks and the client owns the socket. Strong callback references would keep the session alive after its users release it.
		// The direct call actor forwards each delivery synchronously to preserve delivery order.
		NConcurrency::TCWeakActor<CPostgresClientActor> WeakThis = NConcurrency::fg_ThisActor(this);
		NNetwork::CAsyncSocketCallbacks Callbacks;
		Callbacks.m_fOnReceiveData = NConcurrency::g_ActorFunctor(NConcurrency::fg_DirectCallActor()) / [WeakThis, iConnection]
			(NContainer::CSharedByteVector _Data) -> NConcurrency::TCFuture<void>
			{
				DMibLogWarningOrDiscardResult(WeakThis(&CPostgresClientActor::fp_OnSocketData, iConnection, fg_Move(_Data)), "PostgreSQL client", "Failed to deliver PostgreSQL socket data");

				co_return {};
			}
		;
		Callbacks.m_fOnClose = NConcurrency::g_ActorFunctor(NConcurrency::fg_DirectCallActor()) / [WeakThis, iConnection]
			(NNetwork::EAsyncSocketStatus _Status, NStr::CStr _Message, NNetwork::EAsyncSocketCloseOrigin _CloseOrigin) -> NConcurrency::TCFuture<void>
			{
				DMibLogWarningOrDiscardResult(WeakThis(&CPostgresClientActor::fp_OnSocketClose, iConnection), "PostgreSQL client", "Failed to deliver PostgreSQL socket close");

				co_return {};
			}
		;
		Internal.m_Socket = co_await NewConnection.f_Accept(fg_Move(Callbacks));

		NStorage::TCSharedPointer<CPostgresChannelBindingState> pChannelBindingState = fg_Construct();
		if (_Settings.m_bRequireTLS)
		{
			co_await fp_Send(fg_PostgresBuildSSLRequest());
			NContainer::CIOByteVector SSLResponse = co_await fp_ReadBytes(1);

			if (SSLResponse.f_GetArray()[0] != 'S')
			{
				co_await Internal.f_ResetStartupConnection();

				co_return DMibErrorInstance("PostgreSQL server refused TLS");
			}

			NNetwork::CSSLSettings SSLSettings = _Settings.m_TLSSettings;
			if (_Settings.m_bVerifyTLS)
			{
				SSLSettings.m_VerificationFlags = NNetwork::CSSLSettings::EVerificationFlag
					(
						SSLSettings.m_VerificationFlags | NNetwork::CSSLSettings::EVerificationFlag_VerifyHostnameMatches
					)
				;
				if (SSLSettings.m_CACertificateData.f_IsEmpty() && SSLSettings.m_CAStoreLocation.f_IsEmpty())
				{
					SSLSettings.m_VerificationFlags = NNetwork::CSSLSettings::EVerificationFlag
						(
							SSLSettings.m_VerificationFlags | NNetwork::CSSLSettings::EVerificationFlag_UseOSStoreIfNoCASpecified
						)
					;
				}
			}
			else
			{
				// IgnoreVerificationFailures does not cover trust failures such as a self-signed certificate.
				SSLSettings.m_VerificationFlags = NNetwork::CSSLSettings::EVerificationFlag
					(
						SSLSettings.m_VerificationFlags | NNetwork::CSSLSettings::EVerificationFlag_IgnoreVerificationFailures | NNetwork::CSSLSettings::EVerificationFlag_IgnoreTrustFailures
					)
				;
			}
			NStorage::TCSharedPointer<NNetwork::CSSLContext> pSSLContext = fg_Construct(NNetwork::CSSLContext::EType_Client, SSLSettings);
			auto fAuthenticationResult = [pChannelBindingState](NNetwork::CSSLConnection::EAuthenticationResult _Result, NNetwork::CSSLConnectionResult const &_ConnectionResult)
				{
					if (_Result != NNetwork::CSSLConnection::EAuthenticationResult_Success)
						return;

					NContainer::CByteVector PeerCertificate = _ConnectionResult.f_GetPeerCertificate();
					if (!PeerCertificate.f_IsEmpty())
					{
						NContainer::CByteVector ChannelBindingData = NCryptography::CCertificate::fs_GetCertificateTLSServerEndPointData(PeerCertificate);

						DMibLock(pChannelBindingState->m_Lock);
						pChannelBindingState->m_Data = fg_Move(ChannelBindingData);
					}
				}
			;
			co_await Internal.m_Socket(&NNetwork::CAsyncSocketActor::f_UpgradeSocket, NNetwork::CSocket_SSL::fs_GetFactory(pSSLContext, fAuthenticationResult), _Settings.m_Host);
		}

		NContainer::CByteVector ChannelBindingData;
		{
			DMibLock(pChannelBindingState->m_Lock);
			ChannelBindingData = pChannelBindingState->m_Data;
		}

		co_await fp_Send(fg_PostgresBuildStartupMessage(_Settings));
		bool bScramStarted = false;
		bool bScramServerVerified = false;
		bool bAuthenticated = false;
		while (true)
		{
			auto MessageRef = co_await fp_ReadBackendMessageRef();
			NStorage::TCOptional<NContainer::CIOByteVector> NextToSend;
			NStorage::TCOptional<CPostgresScramServerFirstMessage> ScramServerFirst;
			NException::CExceptionPointer pStartupException;
			bool bConnected = false;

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
				case 'R':
					{
						CPostgresAuthenticationRequest Auth = co_await fg_PostgresDecodeAuthenticationRequest(Stream);
						if (Auth.m_Type == EPostgresAuthenticationRequestType::mc_OK)
						{
							// During SCRAM, AuthenticationOk alone cannot authenticate the server. Verify the server signature before accepting it.
							if (bScramStarted && !bScramServerVerified)
								pStartupException = DMibErrorInstance("PostgreSQL server completed SCRAM authentication without proving its identity");
							else
								bAuthenticated = true;

							break;
						}

						if (Auth.m_Type == EPostgresAuthenticationRequestType::mc_SASL)
						{
							bool bSupportsScramSHA256 = false;
							bool bSupportsScramSHA256Plus = false;
							for (auto const &Mechanism : Auth.m_SASLMechanisms)
							{
								if (Mechanism == "SCRAM-SHA-256")
									bSupportsScramSHA256 = true;

								if (Mechanism == "SCRAM-SHA-256-PLUS")
									bSupportsScramSHA256Plus = true;
							}

							bool bUseChannelBinding = bSupportsScramSHA256Plus && !ChannelBindingData.f_IsEmpty();
							if (!bSupportsScramSHA256 && !bUseChannelBinding)
							{
								pStartupException = DMibErrorInstance("PostgreSQL server does not offer SCRAM-SHA-256");
								break;
							}

							NStr::CStr Mechanism = NStr::gc_Str<"SCRAM-SHA-256">;
							NStr::CStr GS2Header = NStr::gc_Str<"n,,">;
							if (bUseChannelBinding)
							{
								Mechanism = "SCRAM-SHA-256-PLUS";
								GS2Header = "p=tls-server-end-point,,";
							}
							else if (!ChannelBindingData.f_IsEmpty())
							{
								// The y flag lets a channel-binding server detect that an intermediary removed its PLUS mechanisms from the offer.
								GS2Header = "y,,";
							}

							bScramStarted = true;
							Internal.m_ScramClientFirst = fg_PostgresScramBuildClientFirstMessage(_Settings.m_User, NStr::CStr(), GS2Header);
							NextToSend = fg_PostgresBuildSASLInitialResponse(Mechanism, Internal.m_ScramClientFirst->m_Message);
							break;
						}

						if (Auth.m_Type == EPostgresAuthenticationRequestType::mc_SASLContinue)
						{
							if (!Internal.m_ScramClientFirst)
							{
								pStartupException = DMibErrorInstance("PostgreSQL SCRAM server-first message arrived before client-first state");
								break;
							}

							ScramServerFirst = co_await fg_PostgresScramParseServerFirstMessage(fg_PostgresByteVectorToString(Auth.m_SASLData), Internal.m_ScramClientFirst->m_ClientNonce);
							break;
						}

						if (Auth.m_Type == EPostgresAuthenticationRequestType::mc_SASLFinal)
						{
							if (!Internal.m_ScramClientFinal)
							{
								pStartupException = DMibErrorInstance("PostgreSQL SCRAM server-final message arrived before client-final state");
								break;
							}

							CPostgresScramServerFinalMessage ServerFinal = co_await fg_PostgresScramParseServerFinalMessage(fg_PostgresByteVectorToString(Auth.m_SASLData));
							if (!fg_PostgresScramVerifyServerFinalMessage(*Internal.m_ScramClientFinal, ServerFinal))
							{
								pStartupException = DMibErrorInstance("PostgreSQL SCRAM server signature verification failed");
								break;
							}

							bScramServerVerified = true;
							break;
						}

						pStartupException = DMibErrorInstance("PostgreSQL server requested unsupported authentication method");
						break;
					}
				case 'K': break;
				case 'E':
					{
						CPostgresErrorResponse Error = co_await fg_PostgresDecodeErrorResponse(Stream);
						auto ErrorMessage = NStr::CStr::CFormat("PostgreSQL startup failed ({}): {}");
						ErrorMessage << Error.m_Code;
						ErrorMessage << Error.m_Message;

						pStartupException = fg_PostgresSqlError(ErrorMessage, Error);
						break;
					}
				case 'Z':
					Internal.f_UpdateReadyStatus(co_await fg_PostgresDecodeReadyForQuery(Stream));
					// ReadyForQuery can arrive without proof that authentication completed.
					if (bAuthenticated)
						bConnected = true;
					else
						pStartupException = DMibErrorInstance("PostgreSQL server reported ready before authentication completed");
					break;
				default: break;
				}
			}

			if (pStartupException)
			{
				co_await Internal.f_ResetStartupConnection();

				co_return pStartupException;
			}

			if (ScramServerFirst)
			{
				// The c= attribute includes TLS channel-binding bytes only for a p= GS2 header.
				bool bChannelBound = !Internal.m_ScramClientFirst->m_GS2Header.f_IsEmpty() && Internal.m_ScramClientFirst->m_GS2Header[0] == 'p';
				// The server chooses the PBKDF2 iteration count. Deriving the proof on this actor could stall other actors on the same thread.
				Internal.m_ScramClientFinal = co_await
					(
						NConcurrency::g_Dispatch(NConcurrency::fg_ConcurrentActorHighCPU()) /
						[
							Password = _Settings.m_Password
							, ClientFirst = *Internal.m_ScramClientFirst
							, ServerFirst = fg_Move(*ScramServerFirst)
							, ChannelBinding = bChannelBound ? ChannelBindingData : NContainer::CByteVector()
						]
						{
							return fg_PostgresScramBuildClientFinalMessage(Password, ClientFirst, ServerFirst, ChannelBinding);
						}
					)
				;
				NextToSend = fg_PostgresBuildSASLResponse(Internal.m_ScramClientFinal->m_Message);
			}

			if (NextToSend)
				co_await fp_Send(fg_Move(*NextToSend));

			if (bConnected)
			{
				if (_Settings.m_KeepAliveInterval > 0.0)
				{
					// The registration completes after this call returns, so a close or a reconnect can come first. The timer belongs to this connection only:
					// a subscription that arrives after the connection ended is dropped, and the timer of an earlier connection does nothing.
					NConcurrency::TCActor<CPostgresClientActor> ThisActor = NConcurrency::fg_ThisActor(this);
					NConcurrency::fg_RegisterTimer
						(
							_Settings.m_KeepAliveInterval
							, [this, iConnection]() -> NConcurrency::TCFuture<void>
							{
								if (mp_pInternal->m_iConnection != iConnection)
									co_return {};

								co_await fp_KeepAlive();

								co_return {};
							}
							, ThisActor
						)
						> [this, iConnection](NConcurrency::TCAsyncResult<NConcurrency::CActorSubscription> &&_Subscription)
						{
							auto &Internal = *mp_pInternal;
							if (_Subscription && Internal.m_iConnection == iConnection && !Internal.m_bClosed)
								Internal.m_KeepAliveTimerSubscription = fg_Move(*_Subscription);
						}
					;
				}

				co_return {};
			}
		}
	}

	NConcurrency::TCFuture<void> CPostgresClientActor::f_Close()
	{
		auto &Internal = *mp_pInternal;
		++Internal.m_nCloses;
		Internal.f_StopKeepAlive();

		// A consumer paused between row batches still owns the turn, so f_Close cannot wait for it. In-flight commands fail if they still need data from the socket.
		co_await fp_CloseSocket();
		if (!Internal.m_bProtocolCommandInProgress)
			Internal.f_FailProtocolCommandWaiters();

		co_return {};
	}

	NConcurrency::TCFuture<void> CPostgresClientActor::fp_CloseSocket()
	{
		auto &Internal = *mp_pInternal;

		// A failed command can reconnect while the close lingers, so the connection state must be cleared before suspending.
		auto Socket = fg_Move(Internal.m_Socket);
		Internal.f_MarkClosed();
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

	// An unknown response cannot be drained safely, and Sync does not end COPY FROM STDIN while the server is waiting for data.
	// Close the connection without suspending while the caller still borrows receive buffer bytes.
	NException::CExceptionPointer CPostgresClientActor::fp_UnexpectedBackendMessage(uint8 _Type)
	{
		fp_CloseAfterProtocolViolation(NStr::CStr("PostgreSQL client closed after an unexpected backend message"));

		if (_Type == 'G' || _Type == 'H' || _Type == 'W')
			return DMibErrorInstance("PostgreSQL COPY is not supported, so the connection was closed").f_ExceptionPointer();

		return DMibErrorInstance(NStr::CStr::CFormat("PostgreSQL returned unexpected backend message type {}, so the connection was closed") << _Type).f_ExceptionPointer();
	}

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

		// Statements stay prepared for the session under their SQL. PostgreSQL refuses to run a prepared statement whose result columns a schema change
		// altered, so SQL whose result columns can change, such as SELECT * from a table that raw DDL or another process alters, must name its columns.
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
				// A successful Parse allocates a named statement even if Bind or Execute fails. Caching it lets the next call reuse it without leaking a statement.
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

		// The row stream cannot be aborted before its first value, so cleanup will release any turn acquired here.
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

					// There is no response to drain before the send. Afterward, the portal's bounded batches limit the work needed to reuse the connection.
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

						// Parse leaves the named statement allocated even if execution does not finish.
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
		// Each Execute requests at most INT32_MAX rows, so a larger batch can span several requests.
		// A slow consumer delays delivery. The server can still materialize the result, for example for RETURNING.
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
					// A successful Parse leaves the named statement allocated even when execution fails.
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

		// The row stream cannot be aborted before its first value, so cleanup will release any turn acquired here.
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

					// There is no response to drain before the send. Afterward, the portal's bounded batches limit the work needed to reuse the connection.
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

						// Parse leaves the named statement allocated even if execution does not finish.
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
		// Each Execute requests at most INT32_MAX rows, so a larger batch can span several requests.
		// A slow consumer delays delivery. The server can still materialize the result, for example for RETURNING.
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
					// A successful Parse leaves the named statement allocated even when execution fails.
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
			// String arrays carry the text element OID, which PostgreSQL rejects for varchar[].
			// Prepare declared varchar[] parameters as text[] to match that OID. An inferred varchar[] still rejects the encoded array, and SQL that needs
			// a varchar overload of a function casts the parameter.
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

	// Describes a named statement with unknown parameter types. After DEALLOCATE, another statement can reuse the name with different parameter types.
	// The caller must own the connection's command turn. A close can clear the cached types before the caller resumes, so callers use the returned types.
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
				// Bulk execution repeats a data statement. A statement that drops prepared statements or ends the transaction goes through f_Execute or
				// f_ExecutePrepared, which track those effects.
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

	// Returns an empty optional for an incomplete header or an incomplete message with a valid length.
	// An invalid length reports a protocol error as soon as the header is buffered. This function never waits for the socket.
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
							// Sync would commit already-sent batches outside an explicit transaction. A Parse error makes the implicit transaction fail, so Sync rolls it back.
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

		// Sync finishes any remaining implicit transaction and tells the backend to resume handling messages after an error.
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

		// The row stream cannot be aborted before its first value, so cleanup will release any turn acquired here.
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

					// There is no response to drain before the send. Afterward, the portal's bounded batches limit the work needed to reuse the connection.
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
		// Each Execute requests at most INT32_MAX rows, so a larger batch can span several requests.
		// A slow consumer delays delivery. The server can still materialize the result, for example for RETURNING.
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

	namespace
	{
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
	}

	NConcurrency::TCFuture<void> CPostgresClientActor::f_BeginTransaction(bool _bReadOnly, CSqlTransactionSettings _Settings)
	{
		CPostgresQueryResult Result = co_await f_Execute(fg_PostgresBeginTransactionSql(_bReadOnly, _Settings));
		if (!Result.m_CommandComplete || Result.m_CommandComplete->m_Tag != "BEGIN")
			co_return DMibErrorInstance("PostgreSQL did not acknowledge transaction begin");

		if (Result.m_ReadyStatus != EPostgresReadyForQueryStatus::mc_InTransaction)
			co_return DMibErrorInstance("PostgreSQL transaction begin did not enter transaction state");

		co_return {};
	}

	NConcurrency::TCFuture<void> CPostgresClientActor::f_CommitTransaction()
	{
		CPostgresQueryResult Result = co_await f_Execute("COMMIT TRANSACTION");
		if (!Result.m_CommandComplete || Result.m_CommandComplete->m_Tag != "COMMIT")
			co_return DMibErrorInstance("PostgreSQL did not acknowledge transaction commit");

		if (Result.m_ReadyStatus != EPostgresReadyForQueryStatus::mc_Idle)
			co_return DMibErrorInstance("PostgreSQL transaction commit did not return to idle state");

		co_return {};
	}

	NConcurrency::TCFuture<void> CPostgresClientActor::f_RollbackTransaction()
	{
		CPostgresQueryResult Result = co_await f_Execute("ROLLBACK TRANSACTION");
		if (!Result.m_CommandComplete || Result.m_CommandComplete->m_Tag != "ROLLBACK")
			co_return DMibErrorInstance("PostgreSQL did not acknowledge transaction rollback");

		if (Result.m_ReadyStatus != EPostgresReadyForQueryStatus::mc_Idle)
			co_return DMibErrorInstance("PostgreSQL transaction rollback did not return to idle state");

		co_return {};
	}

	// Returns the cached transaction flag. ReadyForQuery sets it for an open or failed transaction and clears it for an idle session.
	// Closing the connection also clears it.
	// A closed connection can still read a buffered ReadyForQuery, so check f_IsConnected separately.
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

	// Waits for the command in progress, so an abandoned row stream has drained its response before the state is read.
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

	NConcurrency::TCFuture<void> CPostgresClientActor::fp_OnSocketClose(uint64 _iConnection)
	{
		auto &Internal = *mp_pInternal;

		if (_iConnection != Internal.m_iConnection)
			co_return {};

		Internal.f_StopKeepAlive();
		Internal.f_MarkClosed();

		if (Internal.m_ReceivePromise)
		{
			Internal.m_ReceivePromise->f_SetException(fg_PostgresConnectionLossError("PostgreSQL socket closed"));
			Internal.m_ReceivePromise.f_Clear();
		}

		// Pending commands cannot use a closed connection even while a suspended stream owns the turn.
		Internal.f_FailProtocolCommandWaiters();

		co_return {};
	}

	NConcurrency::TCFuture<void> CPostgresClientActor::fp_KeepAlive()
	{
		auto &Internal = *mp_pInternal;

		if (Internal.m_bClosed || !Internal.m_Socket)
			co_return {};

		// A stream paused in its consumer still owns the command turn, so a keepalive query would wait behind it.
		// Even when no command is running, a keepalive query would execute inside an open transaction.
		// Refresh the socket timeout when skipping the query unless a send or read is waiting for the server.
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

	NConcurrency::TCFuture<void> CPostgresClientActor::fp_WaitForReceiveBytes(umint _nBytes)
	{
		auto &Internal = *mp_pInternal;

		// Reads are sequential. A reader still waiting when another starts belongs to an abandoned stream and must leave the response and wakeup to the new reader.
		uint64 iReceiveWaiter = ++Internal.m_iReceiveWaiter;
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

			if (Internal.m_iReceiveWaiter != iReceiveWaiter)
				co_return DMibErrorInstance("PostgreSQL read was superseded by a later read");
		}

		co_return {};
	}

	NConcurrency::TCFuture<NContainer::CIOByteVector> CPostgresClientActor::fp_ReadBytes(umint _nBytes)
	{
		auto &Internal = *mp_pInternal;

		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		co_await fp_WaitForReceiveBytes(_nBytes);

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

		while (true)
		{
			co_await fp_WaitForReceiveBytes(5);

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
			co_await fp_WaitForReceiveBytes(TotalLength);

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

		return DMibErrorInstance("PostgreSQL {} changed to '{}', which the client does not support, so the connection was closed"_f << Status->m_Name << Status->m_Value)
			.f_ExceptionPointer()
		;
	}

	// Every response loop consumes its messages here, so this is where an ErrorResponse that shows a statement cached by name to be stale is counted.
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
