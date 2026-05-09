// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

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
	struct CPostgresPreparedStatementKey
	{
		constexpr auto operator <=> (CPostgresPreparedStatementKey const &_Other) const noexcept = default;

		NStr::CStr m_Sql;
		NContainer::TCVector<uint32> m_ParameterTypeOIDs;
	};

	enum class EPostgresStatementDrop
	{
		mc_None
		, mc_One // The command tag omits the name of a statement dropped by a named DEALLOCATE.
		, mc_All
	};

	struct CPostgresChannelBindingState
	{
		NThread::CLowLevelLock m_Lock;
		NContainer::CByteVector m_Data;
	};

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
		NStorage::TCOptional<NConcurrency::TCPromise<void>> m_ClosedPromise;                  // Set when the connection closes.
		uint64 m_iReceiveWaiter = 0;                                                          // The latest read owns the wakeup from m_ReceivePromise.
		NContainer::TCLinkedList<NConcurrency::TCPromise<bool>> m_ProtocolCommandWaiters;
		NStorage::TCOptional<CPostgresScramClientFirstMessage> m_ScramClientFirst;
		NStorage::TCOptional<CPostgresScramClientFinalMessage> m_ScramClientFinal;
		NContainer::TCMap<CPostgresPreparedStatementKey, NStr::CStr> m_PreparedStatementCache;
		NContainer::TCVector<NStr::CStr> m_PendingStatementCloses;                            // Eviction leaves server statements open until a later request sends the queued closes.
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
		bool m_bTimedOut = false;                                                             // The socket closed because the server did not answer.
		bool m_bConnectAgain = false;                                                         // If the server does not answer, f_Connect connects again, so commands keep waiting.
		bool m_bInTransaction = false;
		bool m_bTransactionFailed = false;
		bool m_bResponsePending = false;                                                      // If a command ends with a response pending, the client must close the connection.
		umint m_nServerWaits = 0;                                                             // Counts in-progress sends and reads that wait for the server.
	};

	NStr::CStr fg_PostgresByteVectorToString(NContainer::CIOByteVector const &_Data);
	CExceptionSql fg_PostgresConnectionLossError(NStr::CStr const &_Message);
	bool fg_PostgresIsAsynchronousMessage(uint8 _Type);
	uint32 fg_PostgresRowsPerExecute(umint _nRowsPerBatch);
}
