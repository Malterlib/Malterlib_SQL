// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresDatabase_Internal.h"

namespace NMib::NSQL::NPrivate
{
	void CPostgresConnectionCheckout::f_MarkReusable(bool _bReusable)
	{
		if (m_pState)
			m_pState->m_bReusable = _bReusable;
	}

	void CPostgresConnectionCheckout::f_MarkSessionStateChanged()
	{
		if (m_pState)
			m_pState->m_bSessionStateChanged = true;
	}

	// Raw SQL can leave temporary objects or settings that redirect unqualified names. Preserve cached statements only when the session can be
	// reset without invalidating the client's cache.
	NConcurrency::TCFuture<bool> fg_PostgresResetSession(NConcurrency::TCActor<CPostgresClientActor> _Client)
	{
		{
			auto Result = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT EXISTS (SELECT 1 FROM pg_prepared_statements WHERE from_sql)")).f_Wrap();
			if (!Result)
			{
				NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to check for SQL prepared statements after raw SQL")(fg_Move(Result));
				co_return false;
			}

			if (Result->m_Rows.f_GetLen() != 1 || Result->m_Rows[0].m_Values[0].f_GetAsType<bool>())
				co_return false;
		}

		for
		(
			ch8 const *pSql :
			{
				"CLOSE ALL"
				, "SET SESSION AUTHORIZATION DEFAULT"
				, "RESET ALL"
				, "UNLISTEN *"
				, "SELECT pg_advisory_unlock_all()"
				, "DISCARD PLANS"
				, "DISCARD TEMP"
				, "DISCARD SEQUENCES"
			}
		)
		{
			auto Result = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr(pSql)).f_Wrap();
			if (!Result)
			{
				NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to reset session after raw SQL")(fg_Move(Result));
				co_return false;
			}
		}

		co_return true;
	}

	NConcurrency::TCFuture<void> CPostgresDatabaseBackendActor::fp_Destroy()
	{
		auto pDestroyedException = DMibErrorDatabaseInstance("PostgreSQL database backend destroyed while waiting for connection").f_ExceptionPointer();
		for (NConcurrency::TCPromise<void> &Promise : mp_ConnectionPoolWaiters)
			Promise.f_SetException(pDestroyedException);

		mp_ConnectionPoolWaiters.f_Clear();

		NConcurrency::TCFutureVector<void> DestroyFutures;
		for (CPostgresConnectionPoolEntry &Entry : mp_ConnectionPool)
		{
			if (Entry.m_Client)
				fg_Move(Entry.m_Client).f_Destroy() > DestroyFutures;
		}

		co_await NConcurrency::fg_AllDone(DestroyFutures);

		co_return {};
	}

	namespace
	{
		void fg_PostgresClearPreparedCaches(CPostgresConnectionPoolEntry &o_Entry)
		{
			o_Entry.m_PreparedSelectCache.f_Clear();
			o_Entry.m_PreparedInsertCache.f_Clear();
			o_Entry.m_PreparedUpdateCache.f_Clear();
			o_Entry.m_PreparedDeleteCache.f_Clear();
			o_Entry.m_PreparedUpsertCache.f_Clear();
		}

		struct CPostgresSessionRecovery
		{
			uint64 m_nStatementMismatches = 0;
			bool m_bRecovered = false;
			bool m_bStatementsDropped = false; // The server no longer has the statements that the pool entry caches.
		};

		// Try to make the session safe for reuse. Return an unsuccessful recovery if the pool needs to reconnect.
		auto fg_PostgresRecoverSession(NConcurrency::TCActor<CPostgresClientActor> _Client, bool _bSessionStateChanged, uint64 _nStatementMismatchesHandled, fp64 _Timeout)
			-> NConcurrency::TCFuture<CPostgresSessionRecovery>
		{
			CPostgresSessionRecovery Recovery;

			// A zero socket timeout also disables the deadline for waiting on the current command.
			NConcurrency::TCAsyncResult<CPostgresSessionState> StateResult;
			if (_Timeout == 0.0)
				StateResult = co_await _Client(&CPostgresClientActor::f_GetSessionState).f_Wrap();
			else
			{
				StateResult = co_await _Client(&CPostgresClientActor::f_GetSessionState)
					.f_Timeout(_Timeout, "Timed out waiting for the PostgreSQL connection to finish its command")
					.f_Wrap()
				;
			}

			if (!StateResult)
			{
				DMibLogWithCategory(PostgreSQL, Info, "Connecting again because the state of a released connection is unknown: {}", StateResult.f_GetExceptionStr());
				co_return Recovery;
			}

			if (!StateResult->m_bConnected)
				co_return Recovery;

			if (StateResult->m_ReadyStatus != EPostgresReadyForQueryStatus::mc_Idle)
			{
				auto RollbackResult = co_await _Client(&CPostgresClientActor::f_RollbackTransaction).f_Wrap();
				if (!RollbackResult)
				{
					DMibLogWithCategory(PostgreSQL, Info, "Connecting again because rolling back a released connection failed: {}", RollbackResult.f_GetExceptionStr());
					co_return Recovery;
				}
			}

			// Roll back before DISCARD ALL because PostgreSQL refuses it inside a transaction. Raw SQL can leave session state beyond prepared
			// statements.
			if (_bSessionStateChanged || StateResult->m_nStatementMismatches != _nStatementMismatchesHandled)
			{
				auto DiscardResult = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr(_bSessionStateChanged ? "DISCARD ALL" : "DEALLOCATE ALL")).f_Wrap();
				if (!DiscardResult)
				{
					DMibLogWithCategory(PostgreSQL, Info, "Connecting again because resetting a released connection failed: {}", DiscardResult.f_GetExceptionStr());
					co_return Recovery;
				}

				Recovery.m_bStatementsDropped = true;
			}

			Recovery.m_nStatementMismatches = StateResult->m_nStatementMismatches;
			Recovery.m_bRecovered = true;

			co_return Recovery;
		}
	}

	NConcurrency::TCFuture<CPostgresConnectionCheckout> CPostgresDatabaseBackendActor::fp_CheckoutConnection()
	{
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();
		if (mp_Settings.m_ConnectionPoolSize == 0)
			co_return DMibErrorDatabaseInstance("PostgreSQL connection pool size must be at least 1");

		if (mp_Settings.m_nSelectRowsPerBatch == 0)
			co_return DMibErrorDatabaseInstance("PostgreSQL select rows per batch must be at least 1");

		if (mp_Settings.m_nPipelineLength == 0)
			co_return DMibErrorDatabaseInstance("PostgreSQL pipeline length must be at least 1");

		CPostgresConnectionPoolEntry *pEntry = nullptr;

		for (;;)
		{
			pEntry = mp_FreeConnectionPoolEntries.f_Pop();
			if (!pEntry)
			{
				if (mp_ConnectionPool.f_GetLen() >= mp_Settings.m_ConnectionPoolSize)
				{
					co_await mp_ConnectionPoolWaiters.f_InsertLast().f_Future();

					continue;
				}

				pEntry = &mp_ConnectionPool.f_InsertLast();
			}

			// A schema change can invalidate the result type of a cached statement until it is prepared again.
			if (pEntry->m_bConnected && pEntry->m_SchemaGeneration != mp_SchemaGeneration)
			{
				uint64 SchemaGeneration = mp_SchemaGeneration;
				fg_PostgresClearPreparedCaches(*pEntry);
				auto DeallocateResult = co_await pEntry->m_Client(&CPostgresClientActor::f_Execute, NStr::CStr("DEALLOCATE ALL")).f_Wrap();
				if (DeallocateResult)
				{
					// NOLINTNEXTLINE(malterlib-coroutine-actor-reference): The entry is off the free list, and CheckDestroy prevents resumption after the pool actor is destroyed.
					pEntry->m_SchemaGeneration = SchemaGeneration;
				}
				else
				{
					NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to drop prepared statements after a schema change")(fg_Move(DeallocateResult));
					// NOLINTNEXTLINE(malterlib-coroutine-actor-reference): The entry is off the free list, and CheckDestroy prevents resumption after the pool actor is destroyed.
					pEntry->m_bConnected = false;
				}
			}

			if (!pEntry->m_bConnected)
			{
				// If an idle connection closed, its cached statements do not exist on the new session.
				fg_PostgresClearPreparedCaches(*pEntry);
				if (pEntry->m_Client)
					co_await fg_Move(pEntry->m_Client).f_Destroy().f_Wrap() > NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to destroy closed PostgreSQL connection");
				// NOLINTNEXTLINE(malterlib-coroutine-actor-reference): The entry is off the free list, and CheckDestroy prevents resumption after the pool actor is destroyed.
				pEntry->m_Client = fg_CreatePostgresClient();
				pEntry->m_nStatementMismatches = 0;

				uint64 SchemaGeneration = mp_SchemaGeneration;
				auto ConnectResult = co_await pEntry->m_Client(&CPostgresClientActor::f_Connect, mp_Settings.m_ConnectionSettings).f_Wrap();
				if (!ConnectResult)
				{
					// NOLINTNEXTLINE(malterlib-coroutine-actor-reference): The entry is off the free list, and CheckDestroy prevents resumption after the pool actor is destroyed.
					pEntry->m_bConnected = false;
					fg_PostgresClearPreparedCaches(*pEntry);
					co_await fg_Move(pEntry->m_Client).f_Destroy().f_Wrap()
						> NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to destroy the PostgreSQL client after the connection attempt failed")
					;
					mp_FreeConnectionPoolEntries.f_InsertLast(pEntry);
					fp_NotifyConnectionAvailable();

					NConcurrency::TCAsyncResult<CPostgresConnectionCheckout> CheckoutResult;
					CheckoutResult.f_SetException(fg_Move(ConnectResult));

					co_return fg_Move(CheckoutResult);
				}

				pEntry->m_bConnected = true;
				pEntry->m_SchemaGeneration = SchemaGeneration;
				co_await fp_WatchConnection(pEntry).f_Wrap() > NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to watch PostgreSQL connection");
			}

			break;
		}

		CPostgresConnectionCheckout Checkout;
		Checkout.m_Client = pEntry->m_Client;
		Checkout.m_pPreparedSelectCache = &pEntry->m_PreparedSelectCache;
		Checkout.m_pPreparedInsertCache = &pEntry->m_PreparedInsertCache;
		Checkout.m_pPreparedUpdateCache = &pEntry->m_PreparedUpdateCache;
		Checkout.m_pPreparedDeleteCache = &pEntry->m_PreparedDeleteCache;
		Checkout.m_pPreparedUpsertCache = &pEntry->m_PreparedUpsertCache;
		Checkout.m_pState = fg_Construct<CPostgresConnectionCheckoutState>();
		Checkout.m_ReleaseSubscription = fp_MakeReleaseSubscription(pEntry, Checkout.m_pState);

		co_return fg_Move(Checkout);
	}

	auto CPostgresDatabaseBackendActor::fp_MakeReleaseSubscription(CPostgresConnectionPoolEntry *_pEntry, NStorage::TCSharedPointer<CPostgresConnectionCheckoutState> const &_pState)
		-> NConcurrency::CActorSubscription
	{
		return NConcurrency::g_ActorSubscription / [this, pEntry = _pEntry, pState = _pState]() -> NConcurrency::TCFuture<void>
			{
				if (pState && pState->m_bReusable && pEntry->m_bConnected)
				{
					mp_FreeConnectionPoolEntries.f_InsertFirst(pEntry);
					fp_NotifyConnectionAvailable();

					co_return {};
				}

				// A failed or abandoned command can leave a usable connection. Wait for the client to finish reading the response before trying
				// to recover the session. Reconnect if recovery fails.
				if (pEntry->m_bConnected && pEntry->m_Client)
				{
					uint64 SchemaGeneration = mp_SchemaGeneration;
					auto Recovery = co_await fg_PostgresRecoverSession
						(
							pEntry->m_Client
							, pState && pState->m_bSessionStateChanged
							, pEntry->m_nStatementMismatches
							, mp_Settings.m_ConnectionSettings.m_SocketTimeout
						)
					;
					if (Recovery.m_bRecovered && pEntry->m_bConnected)
					{
						if (Recovery.m_bStatementsDropped)
						{
							fg_PostgresClearPreparedCaches(*pEntry);
							pEntry->m_SchemaGeneration = SchemaGeneration;
						}

						pEntry->m_nStatementMismatches = Recovery.m_nStatementMismatches;
						mp_FreeConnectionPoolEntries.f_InsertFirst(pEntry);
						fp_NotifyConnectionAvailable();

						co_return {};
					}
				}

				if (pEntry->m_Client)
					co_await fg_Move(pEntry->m_Client).f_Destroy();

				pEntry->m_bConnected = false;
				fg_PostgresClearPreparedCaches(*pEntry);
				pEntry->m_Client = fg_CreatePostgresClient();
				pEntry->m_nStatementMismatches = 0;
				uint64 SchemaGeneration = mp_SchemaGeneration;
				auto ConnectResult = co_await pEntry->m_Client(&CPostgresClientActor::f_Connect, mp_Settings.m_ConnectionSettings).f_Wrap();
				if (ConnectResult)
				{
					pEntry->m_bConnected = true;
					pEntry->m_SchemaGeneration = SchemaGeneration;
					co_await fp_WatchConnection(pEntry).f_Wrap() > NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to watch PostgreSQL connection");
				}
				else
				{
					co_await fg_Move(pEntry->m_Client).f_Destroy().f_Wrap()
						> NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to destroy the PostgreSQL client after reconnection failed")
					;
					NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to reconnect PostgreSQL connection during release")(fg_Move(ConnectResult));
				}

				mp_FreeConnectionPoolEntries.f_InsertLast(pEntry);
				fp_NotifyConnectionAvailable();

				co_return {};
			}
		;
	}

	// Marks the entry disconnected when its current session closes. The pool reconnects on release or at the next checkout.
	NConcurrency::TCFuture<void> CPostgresDatabaseBackendActor::fp_WatchConnection(CPostgresConnectionPoolEntry *_pEntry)
	{
		uint64 Generation = ++_pEntry->m_ConnectionGeneration;

		return _pEntry->m_Client
			(
				&CPostgresClientActor::f_SetOnConnectionLost
				, NConcurrency::g_ActorFunctorWeak / [pEntry = _pEntry, Generation]() -> NConcurrency::TCFuture<void>
				{
					if (pEntry->m_ConnectionGeneration == Generation)
						pEntry->m_bConnected = false;

					co_return {};
				}
			)
			.f_Call()
		;
	}

	void CPostgresDatabaseBackendActor::fp_NotifyConnectionAvailable()
	{
		if (mp_ConnectionPoolWaiters.f_IsEmpty())
			return;

		mp_ConnectionPoolWaiters.f_PopFirst().f_SetResult();
	}
}
