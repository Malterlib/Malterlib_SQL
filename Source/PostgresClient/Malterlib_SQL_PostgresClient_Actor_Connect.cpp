// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresClient_Actor_Internal.h"

namespace NMib::NSQL
{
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

		if (_Settings.m_StartupTimeout != 0.0 && !(_Settings.m_StartupTimeout >= 0.002))
			co_return DMibErrorInstance("PostgreSQL startup timeout must be at least two milliseconds, or zero to turn it off");

		bool bLimitFirstAttempt = _Settings.m_StartupTimeout > 0.0 && (_Settings.m_SocketTimeout == 0.0 || _Settings.m_StartupTimeout <= _Settings.m_SocketTimeout);
		if (!bLimitFirstAttempt)
		{
			co_await fp_ConnectOnce(fg_Move(_Settings), nCloses, false);

			co_return {};
		}

		auto ConnectAgainCleanup = g_OnScopeExit / [&]
			{
				Internal.m_bConnectAgain = false;
			}
		;

		// On Windows a PostgreSQL server can miss the first message after the TLS handshake and then never answers. It has run no command yet, so
		// another connection can safely replace this one.
		auto FirstSettings = _Settings;
		FirstSettings.m_SocketTimeout = _Settings.m_StartupTimeout;
		auto FirstResult = co_await fp_ConnectOnce(fg_Move(FirstSettings), nCloses, true).f_Wrap();
		if (FirstResult)
		{
			// Received data restarts the timeout, so it can only expire here if this process stalls for that long after the server's last answer. The next
			// command then reports the lost connection, as for any connection that closes after f_Connect.
			Internal.m_Settings.m_SocketTimeout = _Settings.m_SocketTimeout;
			co_await Internal.m_Socket(&NNetwork::CAsyncSocketActor::f_SetTimeout, _Settings.m_SocketTimeout);

			co_return {};
		}

		if (!Internal.m_bTimedOut)
			co_return FirstResult.f_GetException();

		DMibLogWithCategory
			(
				PostgreSQL
				, Info
				, "The PostgreSQL server at {}:{} did not answer within {} s while connecting, connecting again"
				, _Settings.m_Host
				, _Settings.m_Port
				, _Settings.m_StartupTimeout
			)
		;

		co_await fp_ConnectOnce(fg_Move(_Settings), nCloses, false);

		co_return {};
	}

	// The caller must hold the command turn. _nCloses is the number of closes when the caller started to connect. With _bConnectAgain, commands
	// that wait for the turn keep waiting if the server does not answer, and the caller must connect again.
	NConcurrency::TCFuture<void> CPostgresClientActor::fp_ConnectOnce(CPostgresConnectionSettings _Settings, uint64 _nCloses, bool _bConnectAgain)
	{
		auto &Internal = *mp_pInternal;

		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		// The old socket can still deliver data or signal a close while the new connection is being established.
		uint64 iConnection = ++Internal.m_iConnection;

		// A close during socket setup must cancel the connection even if there is no socket to close yet.
		auto OnResume = co_await NConcurrency::fg_OnResume
			(
				[&]() -> NException::CExceptionPointer
				{
					if (Internal.m_nCloses != _nCloses)
						return fg_PostgresConnectionLossError("PostgreSQL client was closed while connecting").f_ExceptionPointer();

					return {};
				}
			)
		;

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
		// Allow the full range of message sizes that Parse and Bind accept. The PostgreSQL client treats a rejected send as a lost connection.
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
		Internal.m_bTimedOut = false;
		Internal.m_bConnectAgain = _bConnectAgain;
		Internal.m_bResponsePending = false;
		Internal.m_bInTransaction = false;
		Internal.m_bTransactionFailed = false;

		// A server restart can make a connection attempt fail temporarily.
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

		// Use weak callbacks to avoid a cycle between the socket and the client. Synchronous forwarding through the direct call actor preserves
		// delivery order.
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
				DMibLogWarningOrDiscardResult
					(
						WeakThis(&CPostgresClientActor::fp_OnSocketClose, iConnection, _Status == NNetwork::EAsyncSocketStatus_Timeout, fg_Move(_Message))
						, "PostgreSQL client"
						, "Failed to notify the client that the socket closed"
					)
				;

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
			auto UpgradeResult = co_await Internal.m_Socket
				(
					&NNetwork::CAsyncSocketActor::f_UpgradeSocket
					, NNetwork::CSocket_SSL::fs_GetFactory(pSSLContext, fAuthenticationResult)
					, _Settings.m_Host
				)
				.f_Wrap()
			;
			if (!UpgradeResult)
			{
				// The upgrade can fail before the socket reports why it closed, and f_Connect needs to know if that was a timeout. The upgrade can also
				// be refused on a socket that stays open, so close it here to get a report in both cases.
				if (_bConnectAgain && !Internal.m_bClosed)
				{
					DMibLogWarningOrDiscardResult
						(
							Internal.m_Socket(&NNetwork::CAsyncSocketActor::f_CloseWithLinger, NNetwork::EAsyncSocketStatus_NormalClosure, NStr::CStr("PostgreSQL TLS handshake failed"), 1.0)
							, "PostgreSQL client"
							, "Failed to close the PostgreSQL socket after the TLS handshake failed"
						)
					;

					auto ClosedFuture = Internal.m_ClosedPromise.f_CreateNew().f_Future();
					co_await fg_Move(ClosedFuture).f_Timeout(1.0, "The PostgreSQL socket did not report that it closed").f_Wrap()
						> NConcurrency::fg_LogError("PostgreSQL client", "Failed to wait for the PostgreSQL socket to close after the TLS handshake failed")
					;
				}

				co_return UpgradeResult.f_GetException();
			}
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
								pStartupException = DMibErrorInstance("The PostgreSQL client received a SCRAM server-first message before preparing its first message");
								break;
							}

							ScramServerFirst = co_await fg_PostgresScramParseServerFirstMessage(fg_PostgresByteVectorToString(Auth.m_SASLData), Internal.m_ScramClientFirst->m_ClientNonce);
							break;
						}

						if (Auth.m_Type == EPostgresAuthenticationRequestType::mc_SASLFinal)
						{
							if (!Internal.m_ScramClientFinal)
							{
								pStartupException = DMibErrorInstance("The PostgreSQL client received a SCRAM server-final message before preparing its final message");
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
					// Timer registration can finish after a close or reconnect. Ignore late registrations and callbacks from older connections.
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
}
