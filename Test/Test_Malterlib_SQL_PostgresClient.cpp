// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include <Mib/SQL/PostgresClientProtocol>
#include <Mib/Concurrency/AsyncDestroy>
#include <Mib/Cryptography/RandomID>
#include <Mib/Encoding/Base64>
#include <Mib/Network/AsyncSocket>
#include <Mib/Stream/ByteVector>
#include <Mib/Test/Exception>

#include "Test_Malterlib_SQL_PostgresShared.h"

using namespace NMib;
using namespace NMib::NContainer;
using namespace NMib::NConcurrency;
using namespace NMib::NCryptography;
using namespace NMib::NSQL;
using namespace NMib::NSQL::NTest::NPostgres;
using namespace NMib::NStr;

namespace
{
	// The test holds this advisory lock so another session blocks until its socket times out.
	constexpr int64 gc_UnansweredLockKey = 7316005;

	TCFuture<TCAsyncResult<CPostgresQueryResult>> fg_ExecuteUnansweredStatement(CPostgresConnectionSettings _Settings, fp64 _SocketTimeout)
	{
		_Settings.m_SocketTimeout = _SocketTimeout;
		_Settings.m_KeepAliveInterval = 0.0;

		TCActor<CPostgresClientActor> Client = fg_CreatePostgresClient();
		auto CleanupClient = co_await fg_AsyncDestroy(Client);

		co_await Client(&CPostgresClientActor::f_Connect, fg_Move(_Settings)).f_Timeout(gc_Timeout, "Timed out connecting the PostgreSQL client for the socket timeout test");

		co_return co_await Client(&CPostgresClientActor::f_Execute, "select pg_advisory_lock({})"_f << gc_UnansweredLockKey)
			.f_Timeout(gc_Timeout, "Timed out waiting for the PostgreSQL socket timeout")
			.f_Wrap()
		;
	}

	// Use a separate connection as a timer while the client under test is idle.
	TCFuture<void> fg_WaitForSocketTimeout(CPostgresConnectionSettings _Settings, fp64 _SocketTimeout)
	{
		auto Result = co_await fg_ExecuteUnansweredStatement(fg_Move(_Settings), _SocketTimeout);
		if (Result)
			co_return DMibErrorInstance("The PostgreSQL client did not time out");

		auto ErrorData = fg_TryGetSqlErrorData(Result.f_GetException());
		if (!ErrorData || ErrorData->m_RetryClass != ESqlErrorRetryClass::mc_RetryConnection)
			co_return DMibErrorInstance("Expected a PostgreSQL connection error while waiting for the lock, but received {}"_f << Result.f_GetExceptionStr());

		co_return {};
	}

	TCFuture<umint> fg_ReadRowsPausedPastSocketTimeout(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _MarkerSettings, fp64 _MarkerSocketTimeout)
	{
		auto PausedRows = co_await _Client(&CPostgresClientActor::f_ExecuteRows, CStr("select generate_series(1, 3)::int8 as value"), TCVector<CPostgresValue>(), umint(1))
			.f_Timeout(gc_Timeout, "Timed out creating paused PostgreSQL row stream")
		;

		umint nPausedRows = 0;
		for (auto iBatch = co_await fg_Move(PausedRows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
		{
			nPausedRows += (*iBatch).f_GetLen();
			if (nPausedRows == 1)
				co_await fg_WaitForSocketTimeout(_MarkerSettings, _MarkerSocketTimeout);
		}

		co_return nPausedRows;
	}

	TCFuture<void> fg_KeepTransactionIdlePastSocketTimeout(TCActor<CPostgresClientActor> _Client, CPostgresConnectionSettings _MarkerSettings, fp64 _MarkerSocketTimeout)
	{
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("begin")).f_Timeout(gc_Timeout, "Timed out beginning paused PostgreSQL transaction");
		co_await fg_WaitForSocketTimeout(fg_Move(_MarkerSettings), _MarkerSocketTimeout);
		co_await _Client(&CPostgresClientActor::f_Execute, CStr("commit")).f_Timeout(gc_Timeout, "Timed out committing paused PostgreSQL transaction");

		co_return {};
	}

	using CPostgresTestReadStream = NStream::TCBinaryStreamMemoryPtr<NStream::CBinaryStreamBigEndian>;
	using CPostgresTestWriteStream = NStream::TCBinaryStreamMemory<NStream::CBinaryStreamBigEndian, CIOByteVector>;
	using CPostgresTestWriteRefStream = NStream::TCBinaryStreamMemoryRef<NStream::CBinaryStreamBigEndian, CIOByteVector>;

	uint8 fg_ReadByte(CIOByteVector const &_Data, umint _Offset)
	{
		CPostgresTestReadStream Stream;
		Stream.f_OpenRead(_Data);
		Stream.f_AddPosition(_Offset);

		uint8 Value;
		Stream >> Value;

		return Value;
	}

	uint32 fg_ReadBE32(CIOByteVector const &_Data, umint _Offset)
	{
		CPostgresTestReadStream Stream;
		Stream.f_OpenRead(_Data);
		Stream.f_AddPosition(_Offset);

		uint32 Value;
		Stream >> Value;

		return Value;
	}

	bool fg_ContainsCString(CIOByteVector const &_Data, CStr const &_Value)
	{
		CPostgresTestReadStream Stream;
		Stream.f_OpenRead(_Data);

		umint Match = 0;
		while (!Stream.f_IsAtEndOfStream())
		{
			uint8 Byte;
			Stream >> Byte;

			if (Match < _Value.f_GetLen() && Byte == uint8(_Value.f_GetStr()[Match]))
			{
				++Match;
				if (Match == _Value.f_GetLen())
				{
					if (Stream.f_IsAtEndOfStream())
						return false;

					uint8 Terminator;
					Stream >> Terminator;

					if (Terminator == 0)
						return true;

					Match = Terminator == uint8(_Value.f_GetStr()[0]) ? 1 : 0;
				}
			}
			else
				Match = Byte == uint8(_Value.f_GetStr()[0]) ? 1 : 0;
		}

		return false;
	}

	void fg_AppendByte(CIOByteVector &o_Data, uint8 _Value)
	{
		CPostgresTestWriteRefStream Stream(o_Data);
		Stream.f_SetPositionFromEnd(0);
		Stream << _Value;
	}

	void fg_AppendInt16(CIOByteVector &o_Data, uint16 _Value)
	{
		CPostgresTestWriteRefStream Stream(o_Data);
		Stream.f_SetPositionFromEnd(0);
		Stream << _Value;
	}

	void fg_AppendInt32(CIOByteVector &o_Data, uint32 _Value)
	{
		CPostgresTestWriteRefStream Stream(o_Data);
		Stream.f_SetPositionFromEnd(0);
		Stream << _Value;
	}

	void fg_AppendCString(CIOByteVector &o_Data, CStr const &_Value)
	{
		CPostgresTestWriteRefStream Stream(o_Data);
		Stream.f_SetPositionFromEnd(0);
		Stream.f_FeedBytes(_Value.f_GetStr(), _Value.f_GetLen());
		Stream << uint8(0);
	}

	void fg_AppendBytes(CIOByteVector &o_Data, CIOByteVector const &_Bytes)
	{
		CPostgresTestReadStream Source;
		Source.f_OpenRead(_Bytes);

		CPostgresTestWriteRefStream Destination(o_Data);
		Destination.f_SetPositionFromEnd(0);
		Destination.f_FeedFromStream(Source, Source.f_GetLength());
	}

	void fg_AppendStringBytes(CIOByteVector &o_Data, CStr const &_Value)
	{
		CPostgresTestWriteRefStream Stream(o_Data);
		Stream.f_SetPositionFromEnd(0);
		Stream.f_FeedBytes(_Value.f_GetStr(), _Value.f_GetLen());
	}

	CIOByteVector fg_BackendMessage(uint8 _Type, CIOByteVector const &_Payload)
	{
		CPostgresTestWriteStream Stream;
		Stream << _Type;
		Stream << uint32(_Payload.f_GetLen() + 4);

		CPostgresTestReadStream PayloadStream;
		PayloadStream.f_OpenRead(_Payload);
		Stream.f_FeedFromStream(PayloadStream, PayloadStream.f_GetLength());

		return Stream.f_MoveVector();
	}

	CStr fg_BytesToString(CIOByteVector const &_Bytes)
	{
		return CStr((ch8 const *)_Bytes.f_GetArray(), _Bytes.f_GetLen());
	}

	uint64 fg_TestMicrosecondsToFractionInt(uint64 _Microseconds)
	{
		constexpr uint64 c_MicrosecondsPerSecond = 1000000;

		return (NTime::NPrivate::CConst::mc_FractionDividend / c_MicrosecondsPerSecond) * _Microseconds
			+ (NTime::NPrivate::CConst::mc_FractionDividend % c_MicrosecondsPerSecond) * _Microseconds / c_MicrosecondsPerSecond
		;
	}

	struct CPostgresIntegrationScenario
	{
		CStr m_TestPath;
		CStr m_DirectoryName;
		bool m_bTLS = false;
		bool m_bClientCertificate = false;
	};

	TCAsyncGenerator<TCVector<TCVector<CPostgresValue>>> fg_FailingBulkParameters()
	{
		TCVector<CPostgresValue> Row;
		Row.f_InsertLast(int64(1));

		TCVector<TCVector<CPostgresValue>> Batch;
		Batch.f_InsertLast(fg_Move(Row));

		co_yield fg_Move(Batch);

		co_return DMibErrorInstance("Injected bulk parameter failure");
	}

	TCAsyncGenerator<TCVector<TCVector<CPostgresValue>>> fg_Int32BulkParameters()
	{
		TCVector<CPostgresValue> Row;
		Row.f_InsertLast(int32(1));

		TCVector<TCVector<CPostgresValue>> Batch;
		Batch.f_InsertLast(fg_Move(Row));

		co_yield fg_Move(Batch);

		co_return {};
	}

	TCAsyncGenerator<TCVector<TCVector<CPostgresValue>>> fg_Int64BulkParameters(int64 _nRows)
	{
		TCVector<TCVector<CPostgresValue>> Batch;
		for (int64 iRow = 0; iRow < _nRows; ++iRow)
		{
			TCVector<CPostgresValue> Row;
			Row.f_InsertLast(iRow);
			Batch.f_InsertLast(fg_Move(Row));
		}

		co_yield fg_Move(Batch);

		co_return {};
	}

	TCAsyncGenerator<TCVector<TCVector<CPostgresValue>>> fg_NoParameterBulkParameters()
	{
		TCVector<TCVector<CPostgresValue>> Batch;
		Batch.f_InsertLast(TCVector<CPostgresValue>());

		co_yield fg_Move(Batch);

		co_return {};
	}

	TCFuture<void> fg_RunPostgresIntegrationScenario(CPostgresIntegrationScenario _Scenario)
	{
		DMibTestPath(_Scenario.m_TestPath);
		co_await fg_WithPostgresTestServer
			(
				{
					.m_DirectoryName = _Scenario.m_DirectoryName
					, .m_bTLS = _Scenario.m_bTLS
					, .m_bClientCertificate = _Scenario.m_bClientCertificate
					, .m_MissingExecutableWarning = "Warning: Failed to find postgres executables, disabling client actor tests\n"
				}
				, g_ActorFunctor / [](CPostgresConnectionSettings _Settings) -> TCFuture<void>
				{
					auto CaptureScope = co_await g_CaptureExceptions;

					auto ExtraClientSettings = _Settings;

					TCActor<CPostgresClientActor> Client = fg_CreatePostgresClient();
					auto CleanupClient = co_await fg_AsyncDestroy(Client);

					co_await Client(&CPostgresClientActor::f_Connect, fg_Move(_Settings)).f_Timeout(gc_Timeout, "Timed out connecting to PostgreSQL test server");

					// Hold the advisory lock while the timeout cases run so the server cannot complete their queries.
					TCActor<CPostgresClientActor> UnansweredLockClient = fg_CreatePostgresClient();
					auto CleanupUnansweredLockClient = co_await fg_AsyncDestroy(UnansweredLockClient);
					co_await UnansweredLockClient(&CPostgresClientActor::f_Connect, ExtraClientSettings).f_Timeout
						(
							gc_Timeout
							, "Timed out connecting the PostgreSQL client that holds the lock"
						)
					;
					co_await UnansweredLockClient(&CPostgresClientActor::f_Execute, "select pg_advisory_lock({})"_f << gc_UnansweredLockKey)
						.f_Timeout(gc_Timeout, "Timed out acquiring the advisory lock for the socket timeout test")
					;

					// Connecting is subject to the same timeout and takes a while on a busy machine.
					auto TimeoutExecute = fg_ExecuteUnansweredStatement(ExtraClientSettings, 1.0);

					// Use twice the paused client's timeout to allow for the socket timer's polling interval.
					constexpr fp64 c_PausedSocketTimeout = 1.0;
					auto PausedSettings = ExtraClientSettings;
					PausedSettings.m_SocketTimeout = c_PausedSocketTimeout;
					PausedSettings.m_KeepAliveInterval = 0.05;

					TCActor<CPostgresClientActor> PausedStreamClient = fg_CreatePostgresClient();
					auto CleanupPausedStreamClient = co_await fg_AsyncDestroy(PausedStreamClient);
					co_await PausedStreamClient(&CPostgresClientActor::f_Connect, PausedSettings).f_Timeout(gc_Timeout, "Timed out connecting paused stream PostgreSQL client");
					auto PausedStreamRows = fg_ReadRowsPausedPastSocketTimeout(PausedStreamClient, ExtraClientSettings, c_PausedSocketTimeout + c_PausedSocketTimeout);

					TCActor<CPostgresClientActor> IdleTransactionClient = fg_CreatePostgresClient();
					auto CleanupIdleTransactionClient = co_await fg_AsyncDestroy(IdleTransactionClient);
					co_await IdleTransactionClient(&CPostgresClientActor::f_Connect, fg_Move(PausedSettings)).f_Timeout
						(
							gc_Timeout
							, "Timed out connecting idle transaction PostgreSQL client"
						)
					;
					auto IdleTransaction = fg_KeepTransactionIdlePastSocketTimeout(IdleTransactionClient, ExtraClientSettings, c_PausedSocketTimeout + c_PausedSocketTimeout);

					{
						auto DuplicateConnectResult = co_await Client(&CPostgresClientActor::f_Connect, ExtraClientSettings)
							.f_Timeout(gc_Timeout, "Timed out checking duplicate PostgreSQL connection rejection")
							.f_Wrap()
						;

						DMibExpectException(DuplicateConnectResult.f_Access(), DMibErrorInstance("PostgreSQL socket is already connected"));
					}
					{
						TCActor<CPostgresClientActor> ClosedClient = fg_CreatePostgresClient();
						auto CleanupClosedClient = co_await fg_AsyncDestroy(ClosedClient);

						co_await ClosedClient(&CPostgresClientActor::f_Connect, ExtraClientSettings).f_Timeout(gc_Timeout, "Timed out connecting close-check PostgreSQL client");
						co_await ClosedClient(&CPostgresClientActor::f_Close).f_Timeout(gc_Timeout, "Timed out closing close-check PostgreSQL client");

						auto ClosedExecuteResult = co_await ClosedClient(&CPostgresClientActor::f_Execute, CStr("select 1::int8 as value"))
							.f_Timeout(gc_Timeout, "Timed out checking closed PostgreSQL command rejection")
							.f_Wrap()
						;

						DMibExpectException(ClosedExecuteResult.f_Access(), DMibErrorSqlInstance("PostgreSQL socket is not connected", {}));

						co_await fg_Move(ClosedClient).f_Destroy();
						CleanupClosedClient.f_Clear();
					}
					{
						TCActor<CPostgresClientActor> ClosingClient = fg_CreatePostgresClient();
						auto CleanupClosingClient = co_await fg_AsyncDestroy(ClosingClient);

						TCFuture<void> Connect = ClosingClient(&CPostgresClientActor::f_Connect, ExtraClientSettings);
						co_await ClosingClient(&CPostgresClientActor::f_Close).f_Timeout(gc_Timeout, "Timed out closing connecting PostgreSQL client");

						auto ConnectResult = co_await fg_Move(Connect).f_Timeout(gc_Timeout, "Timed out connecting PostgreSQL client closed while connecting").f_Wrap();

						// The message depends on whether the close arrives while the client sets up the socket or while it waits for the server.
						DMibExpectFalse(bool(ConnectResult));
						if (!ConnectResult)
						{
							auto ConnectErrorData = fg_TryGetSqlErrorData(ConnectResult.f_GetException());
							DMibAssertTrue(bool(ConnectErrorData));
							DMibExpect(ConnectErrorData->m_Category, ==, ESqlErrorCategory::mc_ConnectionLoss);
						}

						auto ExecuteResult = co_await ClosingClient(&CPostgresClientActor::f_Execute, CStr("select 1::int8 as value"))
							.f_Timeout(gc_Timeout, "Timed out checking PostgreSQL command rejection after a close while connecting")
							.f_Wrap()
						;
						DMibExpectException(ExecuteResult.f_Access(), DMibErrorSqlInstance("PostgreSQL socket is not connected", {}));

						co_await fg_Move(ClosingClient).f_Destroy();
						CleanupClosingClient.f_Clear();
					}
					{
						DMibTestPath("released client ends its session");

						TCWeakActor<CPostgresClientActor> WeakReleasedClient;
						int64 ReleasedPid = 0;
						{
							TCActor<CPostgresClientActor> ReleasedClient = fg_CreatePostgresClient();
							WeakReleasedClient = ReleasedClient;

							co_await ReleasedClient(&CPostgresClientActor::f_Connect, ExtraClientSettings).f_Timeout(gc_Timeout, "Timed out connecting released PostgreSQL client");
							auto PidResult = co_await ReleasedClient(&CPostgresClientActor::f_Execute, CStr("select pg_backend_pid()::int8 as value"))
								.f_Timeout(gc_Timeout, "Timed out reading the released PostgreSQL client's backend")
							;
							ReleasedPid = PidResult.m_Rows[0].m_Values[0].f_GetAsType<int64>();

							co_await ReleasedClient(&CPostgresClientActor::f_Execute, "select pg_advisory_lock(7316003, {})"_f << ReleasedPid)
								.f_Timeout(gc_Timeout, "Timed out locking in the released PostgreSQL client's session")
							;
						}

						// Acquiring the released client's session lock here confirms that its session has ended.
						auto SessionLockResult = co_await Client(&CPostgresClientActor::f_Execute, "select pg_advisory_lock(7316003, {})"_f << ReleasedPid)
							.f_Timeout(gc_Timeout, "Timed out waiting for the released PostgreSQL client's session to end")
							.f_Wrap()
						;
						DMibExpect(SessionLockResult ? CStr() : SessionLockResult.f_GetExceptionStr(), ==, "");
						co_await Client(&CPostgresClientActor::f_Execute, "select pg_advisory_unlock(7316003, {})"_f << ReleasedPid)
							.f_Timeout(gc_Timeout, "Timed out unlocking the released PostgreSQL client's lock")
						;

						// The session ends while the actor is still being destroyed
						NTime::CStopwatch Stopwatch{true};
						while (WeakReleasedClient.f_Lock() && Stopwatch.f_GetTime() < gc_Timeout)
							co_await fg_Timeout(0.001);

						DMibExpectFalse(bool(WeakReleasedClient.f_Lock()));
					}
					for (ch8 const *pSetSql : {"set client_encoding = 'LATIN1'", "set standard_conforming_strings = off"})
					{
						DMibTestPath("unsupported session setting closes the connection: {}"_f << pSetSql);

						TCActor<CPostgresClientActor> SettingClient = fg_CreatePostgresClient();
						auto CleanupSettingClient = co_await fg_AsyncDestroy(SettingClient);

						co_await SettingClient(&CPostgresClientActor::f_Connect, ExtraClientSettings).f_Timeout(gc_Timeout, "Timed out connecting session setting PostgreSQL client");
						auto SetResult = co_await SettingClient(&CPostgresClientActor::f_Execute, CStr(pSetSql))
							.f_Timeout(gc_Timeout, "Timed out changing a PostgreSQL session setting")
							.f_Wrap()
						;
						DMibExpectFalse(bool(SetResult));
						if (!SetResult)
							DMibExpectTrue(SetResult.f_GetExceptionStr().f_Find("which the client does not support") >= 0);

						DMibExpectFalse(co_await SettingClient(&CPostgresClientActor::f_IsConnected).f_Timeout(gc_Timeout, "Timed out checking PostgreSQL connection state"));

						co_await fg_Move(SettingClient).f_Destroy();
						CleanupSettingClient.f_Clear();
					}
					{
						TCActor<CPostgresClientActor> ReconnectClient = fg_CreatePostgresClient();
						auto CleanupReconnectClient = co_await fg_AsyncDestroy(ReconnectClient);
						auto BadSettings = ExtraClientSettings;
						BadSettings.m_Port = uint16(1);
						BadSettings.m_SocketTimeout = 0.2;
						BadSettings.m_KeepAliveInterval = 0.0;

						auto FailedConnectResult = co_await ReconnectClient(&CPostgresClientActor::f_Connect, fg_Move(BadSettings))
							.f_Timeout(gc_Timeout, "Timed out checking failed PostgreSQL connect")
							.f_Wrap()
						;

						DMibExpect(bool(FailedConnectResult), ==, false);

						co_await ReconnectClient(&CPostgresClientActor::f_Connect, ExtraClientSettings).f_Timeout
							(
								gc_Timeout
								, "Timed out reconnecting PostgreSQL client after failed connect"
							)
						;

						auto ReconnectResult = co_await ReconnectClient(&CPostgresClientActor::f_Execute, CStr("select 1::int8 as value")).f_Timeout
							(
								gc_Timeout
								, "Timed out executing PostgreSQL query after failed connect"
							)
						;

						DMibExpect(ReconnectResult.m_Rows.f_GetLen(), ==, umint(1));
						DMibExpect(ReconnectResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

						co_await fg_Move(ReconnectClient).f_Destroy();
						CleanupReconnectClient.f_Clear();
					}
					{
						TCActor<CPostgresClientActor> KeepAliveClient = fg_CreatePostgresClient();
						auto CleanupKeepAliveClient = co_await fg_AsyncDestroy(KeepAliveClient);
						auto ShortKeepAliveSettings = ExtraClientSettings;
						ShortKeepAliveSettings.m_KeepAliveInterval = 0.0005;

						auto ShortKeepAliveResult = co_await KeepAliveClient(&CPostgresClientActor::f_Connect, fg_Move(ShortKeepAliveSettings))
							.f_Timeout(gc_Timeout, "Timed out checking PostgreSQL keepalive interval")
							.f_Wrap()
						;

						DMibExpectFalse(bool(ShortKeepAliveResult));
						if (!ShortKeepAliveResult)
							DMibExpectTrue(ShortKeepAliveResult.f_GetExceptionStr().f_Find("keepalive interval must be at least one millisecond") >= 0);

						DMibExpectFalse(co_await KeepAliveClient(&CPostgresClientActor::f_IsConnected).f_Timeout(gc_Timeout, "Timed out checking PostgreSQL connection state"));

						co_await fg_Move(KeepAliveClient).f_Destroy();
						CleanupKeepAliveClient.f_Clear();
					}
					static constexpr fp64 c_ShortSocketTimeouts[] = {-1.0, 0.001};
					for (fp64 SocketTimeout : c_ShortSocketTimeouts)
					{
						DMibTestPath(SocketTimeout < 0.0 ? "negative socket timeout" : "socket timeout under two milliseconds");
						TCActor<CPostgresClientActor> SocketTimeoutClient = fg_CreatePostgresClient();
						auto CleanupSocketTimeoutClient = co_await fg_AsyncDestroy(SocketTimeoutClient);
						auto ShortSocketTimeoutSettings = ExtraClientSettings;
						ShortSocketTimeoutSettings.m_SocketTimeout = SocketTimeout;

						auto ShortSocketTimeoutResult = co_await SocketTimeoutClient(&CPostgresClientActor::f_Connect, fg_Move(ShortSocketTimeoutSettings))
							.f_Timeout(gc_Timeout, "Timed out checking PostgreSQL socket timeout")
							.f_Wrap()
						;

						DMibExpectFalse(bool(ShortSocketTimeoutResult));
						if (!ShortSocketTimeoutResult)
							DMibExpectTrue(ShortSocketTimeoutResult.f_GetExceptionStr().f_Find("socket timeout must be at least two milliseconds") >= 0);

						DMibExpectFalse(co_await SocketTimeoutClient(&CPostgresClientActor::f_IsConnected).f_Timeout(gc_Timeout, "Timed out checking PostgreSQL connection state"));

						co_await fg_Move(SocketTimeoutClient).f_Destroy();
						CleanupSocketTimeoutClient.f_Clear();
					}
					{
						TCActor<CPostgresClientActor> AuthFailureClient = fg_CreatePostgresClient();
						auto CleanupAuthFailureClient = co_await fg_AsyncDestroy(AuthFailureClient);
						auto BadPasswordSettings = ExtraClientSettings;
						BadPasswordSettings.m_Password = "wrong_password";
						BadPasswordSettings.m_KeepAliveInterval = 0.0;

						auto AuthFailureResult = co_await AuthFailureClient(&CPostgresClientActor::f_Connect, fg_Move(BadPasswordSettings))
							.f_Timeout(gc_Timeout, "Timed out checking failed PostgreSQL authentication")
							.f_Wrap()
						;

						DMibExpect(bool(AuthFailureResult), ==, false);

						co_await AuthFailureClient(&CPostgresClientActor::f_Connect, ExtraClientSettings).f_Timeout
							(
								gc_Timeout
								, "Timed out reconnecting PostgreSQL client after failed authentication"
							)
						;

						auto AuthFailureReconnectResult = co_await AuthFailureClient(&CPostgresClientActor::f_Execute, CStr("select 1::int8 as value")).f_Timeout
							(
								gc_Timeout
								, "Timed out executing PostgreSQL query after failed authentication"
							)
						;

						DMibExpect(AuthFailureReconnectResult.m_Rows.f_GetLen(), ==, umint(1));
						DMibExpect(AuthFailureReconnectResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

						co_await fg_Move(AuthFailureClient).f_Destroy();
						CleanupAuthFailureClient.f_Clear();
					}

					TCVector<CPostgresValue> QueryParameters;
					QueryParameters.f_InsertLast(int64(42));

					auto QueryResult = co_await Client(&CPostgresClientActor::f_ExecuteWithParameters, CStr("select $1::int8 as value"), fg_Move(QueryParameters))
						.f_Timeout(gc_Timeout, "Timed out executing PostgreSQL query")
					;

					DMibExpect(bool(QueryResult.m_RowDescription), ==, true);
					DMibExpect(QueryResult.m_RowDescription->m_Fields.f_GetLen(), ==, umint(1));
					DMibExpect(QueryResult.m_RowDescription->m_Fields[0].m_Name, ==, "value");
					DMibExpect(QueryResult.m_Rows.f_GetLen(), ==, umint(1));
					DMibExpect(QueryResult.m_Rows[0].m_Values.f_GetLen(), ==, umint(1));
					DMibExpect(QueryResult.m_Rows[0].m_Values[0].f_GetTypeID(), ==, EPostgresValueType::mc_Integer64);
					DMibExpect(QueryResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(42));
					DMibExpect(bool(QueryResult.m_CommandComplete), ==, true);
					DMibExpect(QueryResult.m_CommandComplete->m_Tag, ==, "SELECT 1");
					DMibExpect(QueryResult.m_ReadyStatus, ==, EPostgresReadyForQueryStatus::mc_Idle);

					TCVector<CPostgresValue> CachedQueryParameters;
					CachedQueryParameters.f_InsertLast(int64(43));

					auto CachedResult = co_await Client(&CPostgresClientActor::f_ExecuteWithParameters, CStr("select $1::int8 as value"), fg_Move(CachedQueryParameters))
						.f_Timeout(gc_Timeout, "Timed out executing cached PostgreSQL query")
					;

					DMibExpect(CachedResult.m_Rows.f_GetLen(), ==, umint(1));
					DMibExpect(CachedResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(43));

					auto CachedStatementCount = co_await Client
						(
							&CPostgresClientActor::f_Execute
							, CStr("select count(*)::int8 as value from pg_prepared_statements where statement = 'select $1::int8 as value'")
						)
						.f_Timeout(gc_Timeout, "Timed out checking PostgreSQL prepared statement cache")
					;

					DMibExpect(CachedStatementCount.m_Rows.f_GetLen(), ==, umint(1));
					DMibExpect(CachedStatementCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

					// A successful Parse allocates the statement even if Bind or Execute fails. Repeating the failure must not allocate another statement for the same SQL.
					TCVector<CPostgresValue> FailingParameters;
					FailingParameters.f_InsertLast(int64(7));
					auto FirstFailingResult = co_await Client
						(
							&CPostgresClientActor::f_ExecuteWithParameters
							, CStr("select $1::int8 / ($1::int8 - $1::int8) as value")
							, fg_Move(FailingParameters)
						)
						.f_Timeout(gc_Timeout, "Timed out executing failing PostgreSQL query").f_Wrap()
					;
					DMibExpect(bool(FirstFailingResult), ==, false);

					TCVector<CPostgresValue> SecondFailingParameters;
					SecondFailingParameters.f_InsertLast(int64(8));
					auto SecondFailingResult = co_await Client
						(
							&CPostgresClientActor::f_ExecuteWithParameters
							, CStr("select $1::int8 / ($1::int8 - $1::int8) as value")
							, fg_Move(SecondFailingParameters)
						)
						.f_Timeout(gc_Timeout, "Timed out executing failing PostgreSQL query again").f_Wrap()
					;
					DMibExpect(bool(SecondFailingResult), ==, false);

					auto FailingStatementCount = co_await Client
						(
							&CPostgresClientActor::f_Execute
							, CStr("select count(*)::int8 as value from pg_prepared_statements where statement = 'select $1::int8 / ($1::int8 - $1::int8) as value'")
						)
						.f_Timeout(gc_Timeout, "Timed out checking failing PostgreSQL prepared statement cache")
					;

					DMibExpect(FailingStatementCount.m_Rows.f_GetLen(), ==, umint(1));
					DMibExpect(FailingStatementCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));

					{
						DMibTestPath("failing row stream keeps one prepared statement");

						CStr const FailingStreamSql = "select $1::int8 / ($1::int8 - $1::int8 + 0) as value";
						bool bAllStreamsFailed = true;
						for (int64 iIteration = 0; iIteration < 3; ++iIteration)
						{
							TCVector<CPostgresValue> FailingStreamParameters;
							FailingStreamParameters.f_InsertLast(iIteration);
							auto FailingRows = co_await Client(&CPostgresClientActor::f_ExecuteRows, FailingStreamSql, fg_Move(FailingStreamParameters), umint(1))
								.f_Timeout(gc_Timeout, "Timed out creating failing PostgreSQL row stream")
							;
							auto FailingIterator = co_await fg_Move(FailingRows).f_GetSimpleIterator().f_Wrap();
							bAllStreamsFailed = bAllStreamsFailed && !FailingIterator;
						}
						DMibExpectTrue(bAllStreamsFailed);

						auto FailingStreamStatementCount = co_await Client
							(
								&CPostgresClientActor::f_Execute
								, "select count(*)::int8 as value from pg_prepared_statements where statement = '{}'"_f << FailingStreamSql
							)
							.f_Timeout(gc_Timeout, "Timed out checking failing PostgreSQL row stream prepared statements")
						;
						DMibExpect(FailingStreamStatementCount.m_Rows.f_GetLen(), ==, umint(1));
						if (FailingStreamStatementCount.m_Rows.f_GetLen() == 1)
							DMibExpect(FailingStreamStatementCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(1));
					}

					{
						DMibTestPath("cached statement after its result shape changes");

						co_await Client(&CPostgresClientActor::f_Execute, CStr("create table malterlib_cache_shape(value int8)"))
							.f_Timeout(gc_Timeout, "Timed out creating cache shape table")
						;
						co_await Client(&CPostgresClientActor::f_Execute, CStr("select * from malterlib_cache_shape")).f_Timeout(gc_Timeout, "Timed out caching the shape select");
						co_await Client(&CPostgresClientActor::f_Execute, CStr("alter table malterlib_cache_shape add column extra int8"))
							.f_Timeout(gc_Timeout, "Timed out altering cache shape table")
						;

						auto ChangedResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("select * from malterlib_cache_shape"))
							.f_Timeout(gc_Timeout, "Timed out executing the changed shape select")
							.f_Wrap()
						;
						if (!ChangedResult)
						{
							co_await Client(&CPostgresClientActor::f_Execute, CStr("select * from malterlib_cache_shape"))
								.f_Timeout(gc_Timeout, "Timed out executing the changed shape select again")
							;
						}

						co_await Client(&CPostgresClientActor::f_Execute, CStr("drop table malterlib_cache_shape")).f_Timeout(gc_Timeout, "Timed out dropping cache shape table");
					}

					{
						DMibTestPath("statement cache is bounded");

						for (umint iIteration = 0; iIteration < 300; ++iIteration)
							co_await Client(&CPostgresClientActor::f_Execute, "select {}::int8 as value"_f << iIteration).f_Timeout(gc_Timeout, "Timed out executing distinct statements");

						auto PreparedCount = co_await Client(&CPostgresClientActor::f_Execute, CStr("select count(*)::int8 as value from pg_prepared_statements"))
							.f_Timeout(gc_Timeout, "Timed out counting prepared statements")
						;
						DMibExpect(PreparedCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), <=, int64(260));
					}

					{
						DMibTestPath("cached statements after DEALLOCATE ALL");

						co_await Client(&CPostgresClientActor::f_Execute, CStr("select 15::int8 as value")).f_Timeout(gc_Timeout, "Timed out caching a PostgreSQL statement");
						co_await Client(&CPostgresClientActor::f_Execute, CStr("DEALLOCATE ALL")).f_Timeout(gc_Timeout, "Timed out deallocating PostgreSQL statements");

						auto AfterDeallocateResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("select 15::int8 as value")).f_Timeout
							(
								gc_Timeout
								, "Timed out executing a PostgreSQL query after DEALLOCATE ALL"
							)
						;
						DMibExpect(AfterDeallocateResult.m_Rows.f_GetLen(), ==, umint(1));

						auto DeallocateRows = co_await Client(&CPostgresClientActor::f_ExecuteRows, CStr("DEALLOCATE ALL"), TCVector<CPostgresValue>(), umint(1))
							.f_Timeout(gc_Timeout, "Timed out streaming PostgreSQL DEALLOCATE ALL")
						;
						for (auto iBatch = co_await fg_Move(DeallocateRows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
						{
						}

						auto AfterStreamedDeallocateResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("select 15::int8 as value")).f_Timeout
							(
								gc_Timeout
								, "Timed out executing a PostgreSQL query after a streamed DEALLOCATE ALL"
							)
						;
						DMibExpect(AfterStreamedDeallocateResult.m_Rows.f_GetLen(), ==, umint(1));
					}

					{
						DMibTestPath("empty query keeps the connection in sync");

						auto EmptyResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("")).f_Timeout(gc_Timeout, "Timed out executing empty PostgreSQL query");
						DMibExpect(EmptyResult.m_Rows.f_GetLen(), ==, umint(0));

						auto AfterEmptyResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("select 12::int8 as value")).f_Timeout
							(
								gc_Timeout
								, "Timed out executing PostgreSQL query after an empty query"
							)
						;
						DMibExpect(AfterEmptyResult.m_Rows.f_GetLen(), ==, umint(1));
						if (AfterEmptyResult.m_Rows.f_GetLen() == 1)
							DMibExpect(AfterEmptyResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(12));
					}

					TCVector<CPostgresValue> StreamParameters;
					StreamParameters.f_InsertLast(int64(3));

					auto StreamRows = co_await Client(&CPostgresClientActor::f_ExecuteRows, CStr("select generate_series(1, $1::int8)::int8 as value"), fg_Move(StreamParameters), umint(2))
						.f_Timeout(gc_Timeout, "Timed out creating PostgreSQL row stream")
					;

					umint nStreamRows = 0;
					umint nStreamBatches = 0;
					int64 StreamSum = 0;
					bool bStreamRowsWellFormed = true;
					bool bStreamBatchSizesCorrect = true;

					for (auto iBatch = co_await fg_Move(StreamRows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
					{
						auto StreamBatch = *iBatch;
						bStreamBatchSizesCorrect &= StreamBatch.f_GetLen() == (nStreamBatches == 0 ? 2 : 1);

						for (auto &StreamRow : StreamBatch)
						{
							bStreamRowsWellFormed &= StreamRow.m_Values.f_GetLen() == 1;

							if (StreamRow.m_Values.f_GetLen() == 1)
								StreamSum += StreamRow.m_Values[0].f_GetAsType<int64>();

							++nStreamRows;
						}

						++nStreamBatches;
					}

					DMibExpect(bStreamRowsWellFormed, ==, true);
					DMibExpect(bStreamBatchSizesCorrect, ==, true);
					DMibExpect(nStreamBatches, ==, umint(2));
					DMibExpect(nStreamRows, ==, umint(3));
					DMibExpect(StreamSum, ==, int64(6));

					{
						DMibTestPath("Row stream dropped while another command holds the connection");

						// The holding command waits for a lock that another session holds until the stream has been abandoned.
						TCActor<CPostgresClientActor> LockClient = fg_CreatePostgresClient();
						auto CleanupLockClient = co_await fg_AsyncDestroy(LockClient);
						co_await LockClient(&CPostgresClientActor::f_Connect, ExtraClientSettings).f_Timeout(gc_Timeout, "Timed out connecting the locking PostgreSQL client");
						co_await LockClient(&CPostgresClientActor::f_Execute, CStr("select pg_advisory_lock(7316004)")).f_Timeout(gc_Timeout, "Timed out taking the holding lock");

						TCFuture<CPostgresQueryResult> HoldingCommand = Client(&CPostgresClientActor::f_Execute, CStr("select pg_advisory_xact_lock(7316004)"));
						auto DroppedRows = co_await Client(&CPostgresClientActor::f_ExecuteRows, CStr("select 1::int8 as value"), TCVector<CPostgresValue>(), umint(1))
							.f_Timeout(gc_Timeout, "Timed out creating the dropped PostgreSQL row stream")
						;

						// The stream waits behind the holding command and is abandoned before it can yield a batch.
						fg_Move(DroppedRows).f_GetPipelinedIterator(1).f_DiscardResult();

						co_await LockClient(&CPostgresClientActor::f_Execute, CStr("select pg_advisory_unlock(7316004)")).f_Timeout(gc_Timeout, "Timed out releasing the holding lock");
						co_await fg_Move(HoldingCommand).f_Timeout(gc_Timeout, "Timed out on the command holding the connection");
						auto AfterDropped = co_await Client(&CPostgresClientActor::f_Execute, CStr("select 7::int8 as value")).f_Timeout
							(
								gc_Timeout
								, "Timed out on the command after the dropped row stream"
							)
						;
						DMibAssert(AfterDropped.m_Rows.f_GetLen(), ==, umint(1));
						DMibExpect(AfterDropped.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(7));
					}

					co_await Client
						(
							&CPostgresClientActor::f_PrepareStatement
							, CStr("test_explicit_prepared")
							, CStr("select $1::int8 + 1 as value")
							, TCVector<EPostgresValueType>{EPostgresValueType::mc_Integer64}
						)
						.f_Timeout(gc_Timeout, "Timed out preparing explicit PostgreSQL statement")
					;

					TCVector<CPostgresValue> ExplicitPreparedParameters;
					ExplicitPreparedParameters.f_InsertLast(int64(44));

					auto ExplicitPreparedResult = co_await Client(&CPostgresClientActor::f_ExecutePrepared, CStr("test_explicit_prepared"), fg_Move(ExplicitPreparedParameters))
						.f_Timeout(gc_Timeout, "Timed out executing explicit PostgreSQL prepared statement")
					;

					DMibExpect(ExplicitPreparedResult.m_Rows.f_GetLen(), ==, umint(1));
					DMibExpect(ExplicitPreparedResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(45));

					co_await Client
						(
							&CPostgresClientActor::f_PrepareStatement
							, CStr("test_explicit_prepared_stream")
							, CStr("select generate_series(1, $1::int8)::int8 as value")
							, TCVector<EPostgresValueType>{EPostgresValueType::mc_Integer64}
						)
						.f_Timeout(gc_Timeout, "Timed out preparing explicit PostgreSQL streaming statement")
					;

					TCVector<CPostgresValue> ExplicitPreparedStreamParameters;
					ExplicitPreparedStreamParameters.f_InsertLast(int64(3));

					auto ExplicitPreparedStreamRows = co_await Client
						(
							&CPostgresClientActor::f_ExecutePreparedRows
							, CStr("test_explicit_prepared_stream")
							, fg_Move(ExplicitPreparedStreamParameters)
							, umint(2)
						)
						.f_Timeout(gc_Timeout, "Timed out creating explicit PostgreSQL prepared row stream")
					;

					umint nExplicitPreparedStreamRows = 0;
					umint nExplicitPreparedStreamBatches = 0;
					int64 ExplicitPreparedStreamSum = 0;
					bool bExplicitPreparedStreamRowsWellFormed = true;
					bool bExplicitPreparedStreamBatchSizesCorrect = true;

					for (auto iBatch = co_await fg_Move(ExplicitPreparedStreamRows).f_GetSimpleIterator(); iBatch; co_await ++iBatch)
					{
						auto ExplicitPreparedStreamBatch = *iBatch;
						bExplicitPreparedStreamBatchSizesCorrect &= ExplicitPreparedStreamBatch.f_GetLen() == (nExplicitPreparedStreamBatches == 0 ? 2 : 1);

						for (auto &ExplicitPreparedStreamRow : ExplicitPreparedStreamBatch)
						{
							bExplicitPreparedStreamRowsWellFormed &= ExplicitPreparedStreamRow.m_Values.f_GetLen() == 1;

							if (ExplicitPreparedStreamRow.m_Values.f_GetLen() == 1)
								ExplicitPreparedStreamSum += ExplicitPreparedStreamRow.m_Values[0].f_GetAsType<int64>();

							++nExplicitPreparedStreamRows;
						}

						++nExplicitPreparedStreamBatches;
					}

					DMibExpect(bExplicitPreparedStreamRowsWellFormed, ==, true);
					DMibExpect(bExplicitPreparedStreamBatchSizesCorrect, ==, true);
					DMibExpect(nExplicitPreparedStreamBatches, ==, umint(2));
					DMibExpect(nExplicitPreparedStreamRows, ==, umint(3));
					DMibExpect(ExplicitPreparedStreamSum, ==, int64(6));

					co_await Client(&CPostgresClientActor::f_DeallocatePrepared, CStr("test_explicit_prepared_stream"))
						.f_Timeout(gc_Timeout, "Timed out deallocating explicit PostgreSQL streaming statement")
					;

					co_await Client(&CPostgresClientActor::f_DeallocatePrepared, CStr("test_explicit_prepared"))
						.f_Timeout(gc_Timeout, "Timed out deallocating explicit PostgreSQL prepared statement")
					;

					auto ExplicitPreparedCount = co_await Client
						(
							&CPostgresClientActor::f_Execute
							, CStr("select count(*)::int8 as value from pg_prepared_statements where name = 'test_explicit_prepared'")
						)
						.f_Timeout(gc_Timeout, "Timed out checking explicit PostgreSQL prepared statement deallocation")
					;

					DMibExpect(ExplicitPreparedCount.m_Rows.f_GetLen(), ==, umint(1));
					DMibExpect(ExplicitPreparedCount.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

					auto ReservedPrepare = co_await Client(&CPostgresClientActor::f_PrepareStatement, CStr("malterlib_1"), CStr("select 2::int8 as value"), TCVector<EPostgresValueType>())
						.f_Timeout(gc_Timeout, "Timed out preparing a reserved PostgreSQL statement name")
						.f_Wrap()
					;
					DMibExpect(bool(ReservedPrepare), ==, false);

					{
						DMibTestPath("Prepared statements refuse values of another type than their parameters");

						// An int4 has the same width as the inferred real. PostgreSQL would accept those bytes but read a different value.
						co_await Client(&CPostgresClientActor::f_PrepareStatement, CStr("test_inferred_real"), CStr("select $1 + 0.5::real as value"), TCVector<EPostgresValueType>())
							.f_Timeout(gc_Timeout, "Timed out preparing a PostgreSQL statement with an inferred parameter type")
						;

						auto fIntegerParameters = []
							{
								TCVector<CPostgresValue> Parameters;
								Parameters.f_InsertLast(int32(1));
								return Parameters;
							}
						;

						auto MismatchedResult = co_await Client(&CPostgresClientActor::f_ExecutePrepared, CStr("test_inferred_real"), fIntegerParameters())
							.f_Timeout(gc_Timeout, "Timed out executing a PostgreSQL prepared statement with a mismatched parameter")
							.f_Wrap()
						;
						DMibAssert(bool(MismatchedResult), ==, false);
						DMibExpect(MismatchedResult.f_GetExceptionStr().f_Find("parameter $1") >= aint(0), ==, true);

						auto MismatchedRows = co_await Client(&CPostgresClientActor::f_ExecutePreparedRows, CStr("test_inferred_real"), fIntegerParameters(), umint(1))
							.f_Timeout(gc_Timeout, "Timed out creating a PostgreSQL prepared row stream with a mismatched parameter")
						;
						auto MismatchedIterator = co_await fg_Move(MismatchedRows).f_GetSimpleIterator().f_Wrap();
						DMibExpect(bool(MismatchedIterator), ==, false);

						auto MismatchedBulk = co_await Client(&CPostgresClientActor::f_ExecutePreparedBulk, CStr("test_inferred_real"), fg_Int32BulkParameters())
							.f_Timeout(gc_Timeout, "Timed out executing a PostgreSQL prepared bulk with a mismatched parameter")
							.f_Wrap()
						;
						DMibExpect(bool(MismatchedBulk), ==, false);

						TCVector<CPostgresValue> RealParameters;
						RealParameters.f_InsertLast(fp32(1.0f));
						auto RealResult = co_await Client(&CPostgresClientActor::f_ExecutePrepared, CStr("test_inferred_real"), fg_Move(RealParameters))
							.f_Timeout(gc_Timeout, "Timed out executing a PostgreSQL prepared statement with a real parameter")
						;
						DMibAssert(RealResult.m_Rows.f_GetLen(), ==, umint(1));
						DMibExpect(RealResult.m_Rows[0].m_Values[0].f_GetAsType<fp32>(), ==, fp32(1.5f));

						co_await Client(&CPostgresClientActor::f_DeallocatePrepared, CStr("test_inferred_real")).f_Timeout
							(
								gc_Timeout
								, "Timed out deallocating a PostgreSQL statement with an inferred parameter type"
							)
						;

						co_await Client(&CPostgresClientActor::f_Execute, CStr("prepare test_sql_prepared as select $1::real + 0.5::real as value"))
							.f_Timeout(gc_Timeout, "Timed out preparing a PostgreSQL statement with SQL")
						;

						auto SqlPreparedMismatch = co_await Client(&CPostgresClientActor::f_ExecutePrepared, CStr("test_sql_prepared"), fIntegerParameters())
							.f_Timeout(gc_Timeout, "Timed out executing a PostgreSQL statement prepared with SQL")
							.f_Wrap()
						;
						DMibExpect(bool(SqlPreparedMismatch), ==, false);

						co_await Client(&CPostgresClientActor::f_Execute, CStr("deallocate test_sql_prepared")).f_Timeout
							(
								gc_Timeout
								, "Timed out deallocating a PostgreSQL statement prepared with SQL"
							)
						;
						co_await Client(&CPostgresClientActor::f_Execute, CStr("prepare test_sql_prepared as select $1::int4 + 1 as value"))
							.f_Timeout(gc_Timeout, "Timed out preparing a PostgreSQL statement again with SQL")
						;

						auto SqlPreparedResult = co_await Client(&CPostgresClientActor::f_ExecutePrepared, CStr("test_sql_prepared"), fIntegerParameters())
							.f_Timeout(gc_Timeout, "Timed out executing a PostgreSQL statement prepared again with SQL")
						;
						DMibAssert(SqlPreparedResult.m_Rows.f_GetLen(), ==, umint(1));
						DMibExpect(SqlPreparedResult.m_Rows[0].m_Values[0].f_GetAsType<int32>(), ==, int32(2));

						co_await Client(&CPostgresClientActor::f_Execute, CStr("deallocate test_sql_prepared")).f_Timeout
							(
								gc_Timeout
								, "Timed out deallocating a PostgreSQL statement prepared again with SQL"
							)
						;
					}

					co_await Client(&CPostgresClientActor::f_Execute, CStr("drop table if exists malterlib_concurrency_guard"))
						.f_Timeout(gc_Timeout, "Timed out dropping existing PostgreSQL concurrency guard table")
					;

					co_await Client(&CPostgresClientActor::f_Execute, CStr("create table malterlib_concurrency_guard(value int8)"))
						.f_Timeout(gc_Timeout, "Timed out creating PostgreSQL concurrency guard table")
					;

					co_await Client(&CPostgresClientActor::f_BeginTransaction, false, CSqlTransactionSettings())
						.f_Timeout(gc_Timeout, "Timed out beginning PostgreSQL concurrency guard transaction")
					;

					co_await Client(&CPostgresClientActor::f_Execute, CStr("lock table malterlib_concurrency_guard in access exclusive mode"))
						.f_Timeout(gc_Timeout, "Timed out locking PostgreSQL concurrency guard table")
					;

					TCActor<CPostgresClientActor> BlockedClient = fg_CreatePostgresClient();
					auto CleanupBlockedClient = co_await fg_AsyncDestroy(BlockedClient);

					co_await BlockedClient(&CPostgresClientActor::f_Connect, ExtraClientSettings).f_Timeout(gc_Timeout, "Timed out connecting blocked PostgreSQL test client");

					auto BlockedQuery = BlockedClient(&CPostgresClientActor::f_Execute, CStr("select 11::int8 as value from malterlib_concurrency_guard"))
						.f_Timeout(gc_Timeout, "Timed out executing blocked PostgreSQL query")
					;
					auto ConcurrentQuery = BlockedClient(&CPostgresClientActor::f_Execute, CStr("select 12::int8 as value"))
						.f_Timeout(gc_Timeout, "Timed out executing queued PostgreSQL query")
					;

					co_await Client(&CPostgresClientActor::f_RollbackTransaction).f_Timeout(gc_Timeout, "Timed out releasing PostgreSQL concurrency guard lock");

					auto BlockedResult = co_await fg_Move(BlockedQuery);
					auto ConcurrentResult = co_await fg_Move(ConcurrentQuery);

					DMibExpect(BlockedResult.m_Rows.f_GetLen(), ==, umint(0));
					DMibExpect(ConcurrentResult.m_Rows.f_GetLen(), ==, umint(1));
					DMibExpect(ConcurrentResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(12));

					co_await fg_Move(BlockedClient).f_Destroy();
					CleanupBlockedClient.f_Clear();

					co_await Client(&CPostgresClientActor::f_Execute, CStr("drop table malterlib_concurrency_guard"))
						.f_Timeout(gc_Timeout, "Timed out dropping PostgreSQL concurrency guard table")
					;

					TCVector<CPostgresValue> TypedParameters;
					TypedParameters.f_InsertLast(fp64(3.5));
					TypedParameters.f_InsertLast(CStr("hello"));
					TypedParameters.f_InsertLast(true);

					CIOByteVector ByteParameter;
					fg_AppendByte(ByteParameter, uint8(0));
					fg_AppendByte(ByteParameter, uint8(1));
					fg_AppendByte(ByteParameter, uint8(2));

					CPostgresValue ByteParameterValue;
					ByteParameterValue.f_SetAsType<CIOByteVector>(fg_Move(ByteParameter));
					TypedParameters.f_InsertLast(fg_Move(ByteParameterValue));

					CPostgresValue IntervalParameterValue;
					IntervalParameterValue.f_SetAsType<CPostgresInterval>
						(
							CPostgresInterval
							{
								.m_Months = 2
								, .m_Days = 3
								, .m_Time = NTime::CTimeSpanConvert::fs_CreateSpanFromSeconds(14706, 0.789)
							}
						)
					;
					TypedParameters.f_InsertLast(fg_Move(IntervalParameterValue));

					CPostgresValue IntegerArrayParameterValue;
					TCPostgresArray<int64> IntegerArrayParameter;
					IntegerArrayParameter.m_Values.f_InsertLast(int64(1));
					IntegerArrayParameter.m_Values.f_InsertLast(NStorage::TCOptional<int64>());
					IntegerArrayParameter.m_Values.f_InsertLast(int64(3));

					IntegerArrayParameterValue.f_SetAsType<TCPostgresArray<int64>>(fg_Move(IntegerArrayParameter));
					TypedParameters.f_InsertLast(fg_Move(IntegerArrayParameterValue));

					TypedParameters.f_InsertLast(fp32(1.25));

					CPostgresValue Float32ArrayParameterValue;
					TCPostgresArray<fp32> Float32ArrayParameter;
					Float32ArrayParameter.m_Values.f_InsertLast(fp32(2.5));
					Float32ArrayParameter.m_Values.f_InsertLast(NStorage::TCOptional<fp32>());
					Float32ArrayParameter.m_Values.f_InsertLast(fp32(3.75));

					Float32ArrayParameterValue.f_SetAsType<TCPostgresArray<fp32>>(fg_Move(Float32ArrayParameter));
					TypedParameters.f_InsertLast(fg_Move(Float32ArrayParameterValue));

					TypedParameters.f_InsertLast(int16(-12));
					TypedParameters.f_InsertLast(int32(123456));

					CPostgresValue Integer16ArrayParameterValue;
					TCPostgresArray<int16> Integer16ArrayParameter;
					Integer16ArrayParameter.m_Values.f_InsertLast(int16(4));
					Integer16ArrayParameter.m_Values.f_InsertLast(NStorage::TCOptional<int16>());
					Integer16ArrayParameter.m_Values.f_InsertLast(int16(6));

					Integer16ArrayParameterValue.f_SetAsType<TCPostgresArray<int16>>(fg_Move(Integer16ArrayParameter));
					TypedParameters.f_InsertLast(fg_Move(Integer16ArrayParameterValue));

					CPostgresValue Integer32ArrayParameterValue;
					TCPostgresArray<int32> Integer32ArrayParameter;
					Integer32ArrayParameter.m_Values.f_InsertLast(int32(4000));
					Integer32ArrayParameter.m_Values.f_InsertLast(NStorage::TCOptional<int32>());
					Integer32ArrayParameter.m_Values.f_InsertLast(int32(6000));

					Integer32ArrayParameterValue.f_SetAsType<TCPostgresArray<int32>>(fg_Move(Integer32ArrayParameter));
					TypedParameters.f_InsertLast(fg_Move(Integer32ArrayParameterValue));

					auto TypedResult = co_await Client
						(
							&CPostgresClientActor::f_ExecuteWithParameters
							, CStr
							(
								"select $1::float8 as float_value, $2::text as text_value, $3::bool as bool_value, null::text as null_value"
								", $4::bytea as bytes_value, date '2020-01-02' as date_value"
								", time '03:04:05.123' as time_value, timestamp '2020-01-02 03:04:05.123' as timestamp_value"
								", timestamptz '2020-01-02 03:04:05.123+00' as timestamptz_value"
								", '{\"a\":1,\"b\":[true]}'::json as json_value, '{\"b\":2,\"a\":1}'::jsonb as jsonb_value"
								", $5::interval as interval_value"
								", $6::int8[] as integer_array_value, array[['a','b'],['c',null]]::text[] as text_array_value"
								", $7::float4 as float32_value, $8::float4[] as float32_array_value"
								", $9::int2 as integer16_value, $10::int4 as integer32_value"
								", $11::int2[] as integer16_array_value, $12::int4[] as integer32_array_value, point(1, 2) as unrecognized_value"
							)
							, fg_Move(TypedParameters)
						)
						.f_Timeout(gc_Timeout, "Timed out executing PostgreSQL typed value query")
					;
					DMibExpect(TypedResult.m_Rows.f_GetLen(), ==, umint(1));

					auto const &TypedValues = TypedResult.m_Rows[0].m_Values;

					DMibExpect(TypedValues.f_GetLen(), ==, umint(21));
					DMibExpect(TypedValues[0].f_GetTypeID(), ==, EPostgresValueType::mc_Float64);
					DMibExpect(TypedValues[0].f_GetAsType<fp64>(), ==, fp64(3.5));
					DMibExpect(TypedValues[1].f_GetTypeID(), ==, EPostgresValueType::mc_Text);
					DMibExpect(TypedValues[1].f_GetAsType<CStr>(), ==, "hello");
					DMibExpect(TypedValues[2].f_GetTypeID(), ==, EPostgresValueType::mc_Boolean);
					DMibExpect(TypedValues[2].f_GetAsType<bool>(), ==, true);
					DMibExpect(TypedValues[3].f_GetTypeID(), ==, EPostgresValueType::mc_Null);
					DMibExpect(TypedValues[4].f_GetTypeID(), ==, EPostgresValueType::mc_Bytes);
					DMibExpect(fg_BytesToString(TypedValues[4].f_GetAsType<CIOByteVector>()), ==, CStr("\0\1\2", 3));
					DMibExpect(TypedValues[5].f_GetTypeID(), ==, EPostgresValueType::mc_Date);
					DMibExpect(NTime::fg_GetFullTimeStr(TypedValues[5].f_GetAsType<CPostgresDate>().m_Time), ==, "2020-01-02 00:00:00.000");
					DMibExpect(TypedValues[6].f_GetTypeID(), ==, EPostgresValueType::mc_Time);
					DMibExpect(NTime::fg_GetFullTimeStr(TypedValues[6].f_GetAsType<CPostgresTime>().m_Time), ==, "1970-01-01 03:04:05.123");
					DMibExpect(TypedValues[7].f_GetTypeID(), ==, EPostgresValueType::mc_Timestamp);
					DMibExpect(NTime::fg_GetFullTimeStr(TypedValues[7].f_GetAsType<CPostgresTimestamp>().m_Time), ==, "2020-01-02 03:04:05.123");
					DMibExpect(TypedValues[8].f_GetTypeID(), ==, EPostgresValueType::mc_TimestampTz);
					DMibExpect(NTime::fg_GetFullTimeStr(TypedValues[8].f_GetAsType<CPostgresTimestampTz>().m_Time), ==, "2020-01-02 03:04:05.123");
					DMibExpect(TypedValues[9].f_GetTypeID(), ==, EPostgresValueType::mc_Json);
					DMibExpect(TypedValues[9].f_GetAsType<NEncoding::CJsonOrdered>()["a"].f_Integer(), ==, int64(1));
					DMibExpect(TypedValues[9].f_GetAsType<NEncoding::CJsonOrdered>()["b"].f_Array().f_GetLen(), ==, umint(1));
					DMibExpect(TypedValues[10].f_GetTypeID(), ==, EPostgresValueType::mc_Jsonb);
					DMibExpect(TypedValues[10].f_GetAsType<NEncoding::CJsonSorted>()["a"].f_Integer(), ==, int64(1));
					DMibExpect(TypedValues[10].f_GetAsType<NEncoding::CJsonSorted>()["b"].f_Integer(), ==, int64(2));
					DMibExpect(TypedValues[11].f_GetTypeID(), ==, EPostgresValueType::mc_Interval);
					DMibExpect(TypedValues[11].f_GetAsType<CPostgresInterval>().m_Months, ==, int32(2));
					DMibExpect(TypedValues[11].f_GetAsType<CPostgresInterval>().m_Days, ==, int32(3));
					DMibExpect(TypedValues[11].f_GetAsType<CPostgresInterval>().m_Time.f_GetSeconds(), ==, int64(14706));
					DMibExpect(TypedValues[11].f_GetAsType<CPostgresInterval>().m_Time.f_GetFractionInt(), ==, fg_TestMicrosecondsToFractionInt(789000));

					DMibExpect(TypedValues[12].f_GetTypeID(), ==, EPostgresValueType::mc_Array_Integer64);
					auto const &Integer64Array = TypedValues[12].f_GetAsType<TCPostgresArray<int64>>();

					DMibExpect(Integer64Array.m_Dimensions.f_GetLen(), ==, umint(1));
					DMibExpect(Integer64Array.m_Dimensions[0].m_Length, ==, int32(3));
					DMibExpect(Integer64Array.m_Dimensions[0].m_LowerBound, ==, int32(1));
					DMibExpect(Integer64Array.m_Values.f_GetLen(), ==, umint(3));
					DMibExpect(*Integer64Array.m_Values[0], ==, int64(1));
					DMibExpect(bool(Integer64Array.m_Values[1]), ==, false);
					DMibExpect(*Integer64Array.m_Values[2], ==, int64(3));

					DMibExpect(TypedValues[13].f_GetTypeID(), ==, EPostgresValueType::mc_Array_Text);
					auto const &TextArray = TypedValues[13].f_GetAsType<TCPostgresArray<CStr>>();

					DMibExpect(TextArray.m_Dimensions.f_GetLen(), ==, umint(2));
					DMibExpect(TextArray.m_Dimensions[0].m_Length, ==, int32(2));
					DMibExpect(TextArray.m_Dimensions[1].m_Length, ==, int32(2));
					DMibExpect(TextArray.m_Values.f_GetLen(), ==, umint(4));
					DMibExpect(*TextArray.m_Values[0], ==, "a");
					DMibExpect(*TextArray.m_Values[1], ==, "b");
					DMibExpect(*TextArray.m_Values[2], ==, "c");
					DMibExpect(bool(TextArray.m_Values[3]), ==, false);

					DMibExpect(TypedValues[14].f_GetTypeID(), ==, EPostgresValueType::mc_Float32);
					DMibExpect(TypedValues[14].f_GetAsType<fp32>(), ==, fp32(1.25));

					DMibExpect(TypedValues[15].f_GetTypeID(), ==, EPostgresValueType::mc_Array_Float32);
					auto const &Float32Array = TypedValues[15].f_GetAsType<TCPostgresArray<fp32>>();

					DMibExpect(Float32Array.m_Dimensions.f_GetLen(), ==, umint(1));
					DMibExpect(Float32Array.m_Dimensions[0].m_Length, ==, int32(3));
					DMibExpect(Float32Array.m_Dimensions[0].m_LowerBound, ==, int32(1));
					DMibExpect(Float32Array.m_Values.f_GetLen(), ==, umint(3));
					DMibExpect(*Float32Array.m_Values[0], ==, fp32(2.5));
					DMibExpect(bool(Float32Array.m_Values[1]), ==, false);
					DMibExpect(*Float32Array.m_Values[2], ==, fp32(3.75));

					DMibExpect(TypedValues[16].f_GetTypeID(), ==, EPostgresValueType::mc_Integer16);
					DMibExpect(TypedValues[16].f_GetAsType<int16>(), ==, int16(-12));
					DMibExpect(TypedValues[17].f_GetTypeID(), ==, EPostgresValueType::mc_Integer32);
					DMibExpect(TypedValues[17].f_GetAsType<int32>(), ==, int32(123456));

					DMibExpect(TypedValues[18].f_GetTypeID(), ==, EPostgresValueType::mc_Array_Integer16);
					auto const &Integer16Array = TypedValues[18].f_GetAsType<TCPostgresArray<int16>>();

					DMibExpect(Integer16Array.m_Dimensions.f_GetLen(), ==, umint(1));
					DMibExpect(Integer16Array.m_Dimensions[0].m_Length, ==, int32(3));
					DMibExpect(Integer16Array.m_Dimensions[0].m_LowerBound, ==, int32(1));
					DMibExpect(Integer16Array.m_Values.f_GetLen(), ==, umint(3));
					DMibExpect(*Integer16Array.m_Values[0], ==, int16(4));
					DMibExpect(bool(Integer16Array.m_Values[1]), ==, false);
					DMibExpect(*Integer16Array.m_Values[2], ==, int16(6));

					DMibExpect(TypedValues[19].f_GetTypeID(), ==, EPostgresValueType::mc_Array_Integer32);
					auto const &Integer32Array = TypedValues[19].f_GetAsType<TCPostgresArray<int32>>();

					DMibExpect(Integer32Array.m_Dimensions.f_GetLen(), ==, umint(1));
					DMibExpect(Integer32Array.m_Dimensions[0].m_Length, ==, int32(3));
					DMibExpect(Integer32Array.m_Dimensions[0].m_LowerBound, ==, int32(1));
					DMibExpect(Integer32Array.m_Values.f_GetLen(), ==, umint(3));
					DMibExpect(*Integer32Array.m_Values[0], ==, int32(4000));
					DMibExpect(bool(Integer32Array.m_Values[1]), ==, false);
					DMibExpect(*Integer32Array.m_Values[2], ==, int32(6000));

					DMibExpect(TypedValues[20].f_GetTypeID(), ==, EPostgresValueType::mc_Unrecognized);
					auto const &UnrecognizedValue = TypedValues[20].f_GetAsType<CPostgresUnrecognizedValue>();

					DMibExpect(UnrecognizedValue.m_TypeOID, ==, uint32(600));
					DMibExpect(UnrecognizedValue.m_Bytes.f_GetLen(), ==, umint(16));

					{
						DMibTestPath("Prepared statement binds a decoded unrecognized value");

						co_await Client
							(
								&CPostgresClientActor::f_PrepareStatement
								, CStr("test_prepared_unrecognized")
								, CStr("select $1::point ~= point(1, 2) as value")
								, TCVector<EPostgresValueType>{EPostgresValueType::mc_Unrecognized}
							)
							.f_Timeout(gc_Timeout, "Timed out preparing a PostgreSQL statement with an unrecognized parameter")
						;

						TCVector<CPostgresValue> UnrecognizedParameters;
						UnrecognizedParameters.f_InsertLast(TypedValues[20]);

						auto UnrecognizedResult = co_await Client(&CPostgresClientActor::f_ExecutePrepared, CStr("test_prepared_unrecognized"), fg_Move(UnrecognizedParameters))
							.f_Timeout(gc_Timeout, "Timed out executing a PostgreSQL prepared statement with an unrecognized parameter")
						;

						DMibAssert(UnrecognizedResult.m_Rows.f_GetLen(), ==, umint(1));
						DMibExpect(UnrecognizedResult.m_Rows[0].m_Values[0].f_GetAsType<bool>(), ==, true);

						co_await Client(&CPostgresClientActor::f_DeallocatePrepared, CStr("test_prepared_unrecognized")).f_Timeout
							(
								gc_Timeout
								, "Timed out deallocating a PostgreSQL statement with an unrecognized parameter"
							)
						;
					}

					{
						DMibTestPath("pre-epoch date with time component");

						// The PostgreSQL epoch is 2000-01-01. Noon on the preceding day belongs to day -1.
						CPostgresValue PreEpochDateValue;
						PreEpochDateValue.f_SetAsType<CPostgresDate>(CPostgresDate{.m_Time = NTime::CTimeConvert::fs_CreateTime(1999, 12, 31, 12, 0, 0)});

						TCVector<CPostgresValue> PreEpochDateParameters;
						PreEpochDateParameters.f_InsertLast(fg_Move(PreEpochDateValue));

						auto PreEpochDateResult = co_await Client(&CPostgresClientActor::f_ExecuteWithParameters, CStr("select $1::date as value"), fg_Move(PreEpochDateParameters))
							.f_Timeout(gc_Timeout, "Timed out executing pre-epoch date query")
						;

						DMibExpect(PreEpochDateResult.m_Rows.f_GetLen(), ==, umint(1));
						DMibExpect(PreEpochDateResult.m_Rows[0].m_Values[0].f_GetTypeID(), ==, EPostgresValueType::mc_Date);
						DMibExpect(NTime::fg_GetFullTimeStr(PreEpochDateResult.m_Rows[0].m_Values[0].f_GetAsType<CPostgresDate>().m_Time), ==, "1999-12-31 00:00:00.000");
					}

					{
						DMibTestPath("date just before midnight");

						CPostgresValue LateDateValue;
						LateDateValue.f_SetAsType<CPostgresDate>
							(
								CPostgresDate{.m_Time = NTime::CTimeConvert::fs_CreateTime(1999, 12, 31) + NTime::CTimeSpanConvert::fs_CreateSpan(0, 0, 23, 59, 59, 0.9999999)}
							)
						;

						TCVector<CPostgresValue> LateDateParameters;
						LateDateParameters.f_InsertLast(fg_Move(LateDateValue));

						auto LateDateResult = co_await Client(&CPostgresClientActor::f_ExecuteWithParameters, CStr("select $1::date::text as value"), fg_Move(LateDateParameters))
							.f_Timeout(gc_Timeout, "Timed out executing late date query")
						;
						DMibExpect(LateDateResult.m_Rows.f_GetLen(), ==, umint(1));
						if (LateDateResult.m_Rows.f_GetLen() == 1)
							DMibExpect(LateDateResult.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("1999-12-31"));
					}

					{
						DMibTestPath("end-of-day time round trip");

						auto EndOfDayResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("select '24:00:00'::time as value"))
							.f_Timeout(gc_Timeout, "Timed out reading end-of-day time")
						;
						DMibExpect(EndOfDayResult.m_Rows.f_GetLen(), ==, umint(1))(NMib::NTest::ETest_FailAndStop);

						TCVector<CPostgresValue> EndOfDayParameters;
						EndOfDayParameters.f_InsertLast(fg_Move(EndOfDayResult.m_Rows[0].m_Values[0]));

						auto EndOfDayTextResult = co_await Client(&CPostgresClientActor::f_ExecuteWithParameters, CStr("select $1::time::text as value"), fg_Move(EndOfDayParameters))
							.f_Timeout(gc_Timeout, "Timed out writing end-of-day time")
						;
						DMibExpect(EndOfDayTextResult.m_Rows.f_GetLen(), ==, umint(1));
						if (EndOfDayTextResult.m_Rows.f_GetLen() == 1)
							DMibExpect(EndOfDayTextResult.m_Rows[0].m_Values[0].f_GetAsType<CStr>(), ==, CStr("24:00:00"));
					}

					{
						DMibTestPath("infinite timestamps are rejected");

						auto InfiniteResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("select 'infinity'::timestamptz as value"))
							.f_Timeout(gc_Timeout, "Timed out reading infinite timestamp")
							.f_Wrap()
						;
						DMibExpect(bool(InfiniteResult), ==, false);

						auto AfterInfiniteResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("select 14::int8 as value")).f_Timeout
							(
								gc_Timeout
								, "Timed out executing PostgreSQL query after an infinite timestamp"
							)
						;
						DMibExpect(AfterInfiniteResult.m_Rows.f_GetLen(), ==, umint(1));
					}

					{
						DMibTestPath("array null flag without null elements");

						co_await Client(&CPostgresClientActor::f_Execute, CStr("create temp table malterlib_array_null_flag(value int4[])"))
							.f_Timeout(gc_Timeout, "Timed out creating array null flag table")
						;
						co_await Client(&CPostgresClientActor::f_Execute, CStr("insert into malterlib_array_null_flag values ('{1,NULL}')"))
							.f_Timeout(gc_Timeout, "Timed out inserting array null flag row")
						;
						co_await Client(&CPostgresClientActor::f_Execute, CStr("update malterlib_array_null_flag set value[2] = 2"))
							.f_Timeout(gc_Timeout, "Timed out replacing array null element")
						;

						auto ArrayResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("select value from malterlib_array_null_flag"))
							.f_Timeout(gc_Timeout, "Timed out reading array with null flag")
						;
						DMibExpect(ArrayResult.m_Rows.f_GetLen(), ==, umint(1));
						if (ArrayResult.m_Rows.f_GetLen() == 1)
						{
							auto const &Array = ArrayResult.m_Rows[0].m_Values[0].f_GetAsType<TCPostgresArray<int32>>();
							DMibExpect(Array.m_Values.f_GetLen(), ==, umint(2));
						}

						co_await Client(&CPostgresClientActor::f_Execute, CStr("drop table malterlib_array_null_flag")).f_Timeout(gc_Timeout, "Timed out dropping array null flag table");
					}

					{
						DMibTestPath("missing table error");

						auto ErrorResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("select * from malterlib_missing_table"))
							.f_Timeout(gc_Timeout, "Timed out executing failing PostgreSQL query")
							.f_Wrap()
						;

						DMibExpectException(ErrorResult.f_Access(), DMibErrorSqlInstance("PostgreSQL query failed (42P01): relation \"malterlib_missing_table\" does not exist", {}));

						auto Error = fg_TryGetSqlErrorData(ErrorResult.f_ExceptionPointer());
						DMibExpect(bool(Error), ==, true);

						if (Error)
						{
							DMibExpect(Error->m_Category, ==, ESqlErrorCategory::mc_Generic);
							DMibExpect(Error->m_Backend, ==, CStr("postgres"));
							DMibExpect(Error->m_BackendCode, ==, CStr("42P01"));
							DMibExpect(Error->m_BackendMessage, ==, CStr("relation \"malterlib_missing_table\" does not exist"));
						}
					}

					{
						DMibTestPath("failed bulk outside a transaction rolls back with a held cursor open");

						co_await Client(&CPostgresClientActor::f_Execute, CStr("declare malterlib_abort_bulk cursor with hold for select 1"))
							.f_Timeout(gc_Timeout, "Timed out declaring a held cursor")
						;
						co_await Client(&CPostgresClientActor::f_Execute, CStr("create temp table malterlib_bulk_rollback(value int8)"))
							.f_Timeout(gc_Timeout, "Timed out creating bulk rollback table")
						;
						co_await Client
							(
								&CPostgresClientActor::f_PrepareStatement
								, CStr("test_bulk_rollback_insert")
								, CStr("insert into malterlib_bulk_rollback values ($1)")
								, TCVector<EPostgresValueType>{EPostgresValueType::mc_Integer64}
							)
							.f_Timeout(gc_Timeout, "Timed out preparing bulk rollback insert")
						;

						auto BulkResult = co_await Client(&CPostgresClientActor::f_ExecutePreparedBulk, CStr("test_bulk_rollback_insert"), fg_FailingBulkParameters())
							.f_Timeout(gc_Timeout, "Timed out executing failing PostgreSQL bulk")
							.f_Wrap()
						;
						DMibExpect(bool(BulkResult), ==, false);

						auto CountResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("select count(*)::int8 as value from malterlib_bulk_rollback"))
							.f_Timeout(gc_Timeout, "Timed out counting bulk rollback rows")
						;
						DMibExpect(CountResult.m_Rows.f_GetLen(), ==, umint(1));
						if (CountResult.m_Rows.f_GetLen() == 1)
							DMibExpect(CountResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

						co_await Client(&CPostgresClientActor::f_Execute, CStr("close malterlib_abort_bulk")).f_Timeout(gc_Timeout, "Timed out closing held cursor");
						co_await Client(&CPostgresClientActor::f_Execute, CStr("drop table malterlib_bulk_rollback")).f_Timeout(gc_Timeout, "Timed out dropping bulk rollback table");
					}

					{
						DMibTestPath("bulk insert with returning counts the inserted rows");

						co_await Client(&CPostgresClientActor::f_Execute, CStr("create temp table malterlib_bulk_returning(value int8)"))
							.f_Timeout(gc_Timeout, "Timed out creating bulk returning table")
						;
						co_await Client
							(
								&CPostgresClientActor::f_PrepareStatement
								, CStr("test_bulk_returning_insert")
								, CStr("insert into malterlib_bulk_returning values ($1) returning value")
								, TCVector<EPostgresValueType>{EPostgresValueType::mc_Integer64}
							)
							.f_Timeout(gc_Timeout, "Timed out preparing bulk returning insert")
						;

						auto nInserted = co_await Client(&CPostgresClientActor::f_ExecutePreparedBulk, CStr("test_bulk_returning_insert"), fg_Int64BulkParameters(3))
							.f_Timeout(gc_Timeout, "Timed out executing PostgreSQL bulk with returning")
						;
						DMibExpect(nInserted, ==, umint(3));

						auto CountResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("select count(*)::int8 as value from malterlib_bulk_returning"))
							.f_Timeout(gc_Timeout, "Timed out counting bulk returning rows")
						;
						DMibExpect(CountResult.m_Rows.f_GetLen(), ==, umint(1));
						if (CountResult.m_Rows.f_GetLen() == 1)
							DMibExpect(CountResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(3));

						co_await Client(&CPostgresClientActor::f_Execute, CStr("drop table malterlib_bulk_returning")).f_Timeout(gc_Timeout, "Timed out dropping bulk returning table");
					}

					{
						DMibTestPath("bulk command without a row count counts as no affected rows");

						co_await Client(&CPostgresClientActor::f_Execute, CStr("create temp table malterlib_bulk_truncate(value int8)"))
							.f_Timeout(gc_Timeout, "Timed out creating bulk truncate table")
						;
						co_await Client(&CPostgresClientActor::f_Execute, CStr("insert into malterlib_bulk_truncate values (1), (2)"))
							.f_Timeout(gc_Timeout, "Timed out filling bulk truncate table")
						;
						co_await Client(&CPostgresClientActor::f_PrepareStatement, CStr("test_bulk_truncate"), CStr("truncate malterlib_bulk_truncate"), TCVector<EPostgresValueType>{})
							.f_Timeout(gc_Timeout, "Timed out preparing bulk truncate")
						;

						auto nTruncated = co_await Client(&CPostgresClientActor::f_ExecutePreparedBulk, CStr("test_bulk_truncate"), fg_NoParameterBulkParameters())
							.f_Timeout(gc_Timeout, "Timed out executing PostgreSQL bulk truncate")
						;
						DMibExpect(nTruncated, ==, umint(0));

						auto CountResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("select count(*)::int8 as value from malterlib_bulk_truncate"))
							.f_Timeout(gc_Timeout, "Timed out counting bulk truncate rows")
						;
						DMibExpect(CountResult.m_Rows.f_GetLen(), ==, umint(1));
						if (CountResult.m_Rows.f_GetLen() == 1)
							DMibExpect(CountResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(0));

						co_await Client(&CPostgresClientActor::f_Execute, CStr("drop table malterlib_bulk_truncate")).f_Timeout(gc_Timeout, "Timed out dropping bulk truncate table");
					}

					co_await Client(&CPostgresClientActor::f_BeginTransaction, false, CSqlTransactionSettings()).f_Timeout(gc_Timeout, "Timed out beginning PostgreSQL transaction");

					auto TransactionResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("select 7::int8 as value"))
						.f_Timeout(gc_Timeout, "Timed out executing PostgreSQL transaction query")
					;

					DMibExpect(TransactionResult.m_ReadyStatus, ==, EPostgresReadyForQueryStatus::mc_InTransaction);
					DMibExpect(TransactionResult.m_Rows.f_GetLen(), ==, umint(1));
					DMibExpect(TransactionResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(7));

					co_await Client(&CPostgresClientActor::f_CommitTransaction).f_Timeout(gc_Timeout, "Timed out committing PostgreSQL transaction");

					co_await Client(&CPostgresClientActor::f_BeginTransaction, true, CSqlTransactionSettings()).f_Timeout(gc_Timeout, "Timed out beginning read-only PostgreSQL transaction");

					auto ReadOnlyResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("select 8::int8 as value")).f_Timeout
						(
							gc_Timeout
							, "Timed out executing read-only PostgreSQL transaction query"
						)
					;

					DMibExpect(ReadOnlyResult.m_ReadyStatus, ==, EPostgresReadyForQueryStatus::mc_InTransaction);
					DMibExpect(ReadOnlyResult.m_Rows.f_GetLen(), ==, umint(1));
					DMibExpect(ReadOnlyResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(8));

					co_await Client(&CPostgresClientActor::f_RollbackTransaction).f_Timeout(gc_Timeout, "Timed out rolling back PostgreSQL transaction");

					{
						DMibTestPath("ParameterStatus after SET");

						co_await Client(&CPostgresClientActor::f_Execute, CStr("SET application_name = 'malterlib_parameter_status'"))
							.f_Timeout(gc_Timeout, "Timed out setting PostgreSQL application name")
						;

						auto AfterSetResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("select 9::int8 as value"))
							.f_Timeout(gc_Timeout, "Timed out executing PostgreSQL query after SET")
						;
						DMibExpect(AfterSetResult.m_Rows.f_GetLen(), ==, umint(1));
						if (AfterSetResult.m_Rows.f_GetLen() == 1)
							DMibExpect(AfterSetResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(9));
					}

					{
						DMibTestPath("Abandoned large row stream keeps the connection");

						{
							auto LargeRows = co_await Client
								(
									&CPostgresClientActor::f_ExecuteRows
									, CStr("select generate_series(1, 1000000)::int8 as value")
									, TCVector<CPostgresValue>()
									, umint(16)
								)
								.f_Timeout(gc_Timeout, "Timed out creating large PostgreSQL row stream")
							;
							auto iLargeBatch = co_await fg_Move(LargeRows).f_GetSimpleIterator();
							DMibExpect(bool(iLargeBatch), ==, true);
							if (iLargeBatch)
								DMibExpect((*iLargeBatch).f_GetLen(), ==, umint(16));
							co_await fg_Move(iLargeBatch).f_Destroy();
						}

						auto AfterAbandonResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("select 13::int8 as value")).f_Timeout
							(
								gc_Timeout
								, "Timed out executing PostgreSQL query after abandoning a large row stream"
							)
						;
						DMibExpect(AfterAbandonResult.m_Rows.f_GetLen(), ==, umint(1));
					}

					{
						DMibTestPath("Parameter larger than the socket's default message size");

						constexpr umint c_nLargeBytes = 30 * 1024 * 1024;
						CIOByteVector LargeBytes;
						LargeBytes.f_SetLen(c_nLargeBytes);
						uint8 *pLargeBytes = LargeBytes.f_GetArray();
						for (umint iByte = 0; iByte < c_nLargeBytes; ++iByte)
							pLargeBytes[iByte] = uint8(iByte);

						CPostgresValue LargeValue;
						LargeValue.f_SetAsType<CIOByteVector>(fg_Move(LargeBytes));
						TCVector<CPostgresValue> LargeParameters;
						LargeParameters.f_InsertLast(fg_Move(LargeValue));

						auto LargeResult = co_await Client(&CPostgresClientActor::f_ExecuteWithParameters, CStr("select octet_length($1::bytea)::int8 as length"), fg_Move(LargeParameters))
							.f_Timeout(gc_Timeout, "Timed out sending a large PostgreSQL parameter")
						;
						DMibAssert(LargeResult.m_Rows.f_GetLen(), ==, umint(1));
						DMibExpect(LargeResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(c_nLargeBytes));
					}

					{
						DMibTestPath("Row stream parameter failure before sending");

						co_await Client(&CPostgresClientActor::f_BeginTransaction, false, CSqlTransactionSettings())
							.f_Timeout(gc_Timeout, "Timed out beginning PostgreSQL row stream failure transaction")
						;

						TCPostgresArray<int64> MismatchedArray;
						MismatchedArray.m_Dimensions.f_InsertLast(CPostgresArrayDimension{.m_Length = 2});
						MismatchedArray.m_Values.f_InsertLast(int64(1));

						TCVector<CPostgresValue> MismatchedParameters;
						MismatchedParameters.f_InsertLast(fg_Move(MismatchedArray));

						auto MismatchedRows = co_await Client(&CPostgresClientActor::f_ExecuteRows, CStr("select $1::int8[] as value"), fg_Move(MismatchedParameters), umint(1))
							.f_Timeout(gc_Timeout, "Timed out creating PostgreSQL row stream with mismatched array")
						;
						auto MismatchedIterator = co_await fg_Move(MismatchedRows).f_GetSimpleIterator().f_Wrap();
						DMibExpect(bool(MismatchedIterator), ==, false);

						co_await Client(&CPostgresClientActor::f_RollbackTransaction).f_Timeout(gc_Timeout, "Timed out rolling back after PostgreSQL row stream failed before sending");
					}

					co_await Client(&CPostgresClientActor::f_BeginTransaction, false, CSqlTransactionSettings())
						.f_Timeout(gc_Timeout, "Timed out beginning failed PostgreSQL transaction test")
					;

					{
						DMibTestPath("transaction missing table error");

						auto TransactionErrorResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("select * from malterlib_missing_table_in_transaction"))
							.f_Timeout(gc_Timeout, "Timed out executing failing PostgreSQL transaction query")
							.f_Wrap()
						;

						DMibExpectException
							(
								TransactionErrorResult.f_Access()
								, DMibErrorSqlInstance("PostgreSQL query failed (42P01): relation \"malterlib_missing_table_in_transaction\" does not exist", {})
							)
						;

						auto Error = fg_TryGetSqlErrorData(TransactionErrorResult.f_ExceptionPointer());
						DMibExpect(bool(Error), ==, true);

						if (Error)
						{
							DMibExpect(Error->m_Category, ==, ESqlErrorCategory::mc_Generic);
							DMibExpect(Error->m_Backend, ==, CStr("postgres"));
							DMibExpect(Error->m_BackendCode, ==, CStr("42P01"));
							DMibExpect(Error->m_BackendMessage, ==, CStr("relation \"malterlib_missing_table_in_transaction\" does not exist"));
						}
					}

					{
						DMibTestPath("aborted transaction error");

						auto FailedTransactionResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("select 9::int8 as value"))
							.f_Timeout(gc_Timeout, "Timed out checking failed PostgreSQL transaction state")
							.f_Wrap()
						;

						DMibExpectException
							(
								FailedTransactionResult.f_Access()
								, DMibErrorSqlInstance("PostgreSQL query failed (25P02): current transaction is aborted, commands ignored until end of transaction block", {})
							)
						;

						auto Error = fg_TryGetSqlErrorData(FailedTransactionResult.f_ExceptionPointer());
						DMibExpect(bool(Error), ==, true);

						if (Error)
						{
							DMibExpect(Error->m_Category, ==, ESqlErrorCategory::mc_Generic);
							DMibExpect(Error->m_Backend, ==, CStr("postgres"));
							DMibExpect(Error->m_BackendCode, ==, CStr("25P02"));
							DMibExpect(Error->m_BackendMessage, ==, CStr("current transaction is aborted, commands ignored until end of transaction block"));
						}
					}

					co_await Client(&CPostgresClientActor::f_RollbackTransaction).f_Timeout(gc_Timeout, "Timed out rolling back failed PostgreSQL transaction");

					auto RecoveredResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("select 10::int8 as value")).f_Timeout
						(
							gc_Timeout
							, "Timed out checking PostgreSQL recovery after rollback"
						)
					;

					DMibExpect(RecoveredResult.m_ReadyStatus, ==, EPostgresReadyForQueryStatus::mc_Idle);
					DMibExpect(RecoveredResult.m_Rows.f_GetLen(), ==, umint(1));
					DMibExpect(RecoveredResult.m_Rows[0].m_Values[0].f_GetAsType<int64>(), ==, int64(10));

					co_await Client(&CPostgresClientActor::f_BeginTransaction, true, CSqlTransactionSettings())
						.f_Timeout(gc_Timeout, "Timed out beginning read-only failure PostgreSQL transaction")
					;

					{
						DMibTestPath("read-only write error");

						auto ReadOnlyWriteResult = co_await Client(&CPostgresClientActor::f_Execute, CStr("create temporary table malterlib_read_only_failure(value int8)"))
							.f_Timeout(gc_Timeout, "Timed out checking read-only PostgreSQL transaction failure")
							.f_Wrap()
						;

						DMibExpectException
							(
								ReadOnlyWriteResult.f_Access()
								, DMibErrorSqlInstance("PostgreSQL query failed (25006): cannot execute CREATE TABLE in a read-only transaction", {})
							)
						;

						auto Error = fg_TryGetSqlErrorData(ReadOnlyWriteResult.f_ExceptionPointer());
						DMibExpect(bool(Error), ==, true);

						if (Error)
						{
							DMibExpect(Error->m_Category, ==, ESqlErrorCategory::mc_Generic);
							DMibExpect(Error->m_Backend, ==, CStr("postgres"));
							DMibExpect(Error->m_BackendCode, ==, CStr("25006"));
							DMibExpect(Error->m_BackendMessage, ==, CStr("cannot execute CREATE TABLE in a read-only transaction"));
						}
					}

					co_await Client(&CPostgresClientActor::f_RollbackTransaction).f_Timeout(gc_Timeout, "Timed out rolling back read-only failure PostgreSQL transaction");

					{
						auto TimeoutExecuteResult = co_await fg_Move(TimeoutExecute);

						DMibExpectException(TimeoutExecuteResult.f_Access(), DMibErrorSqlInstance("PostgreSQL socket closed (Timeout(1.0) receiving data)", {}));

						auto TimeoutErrorData = fg_TryGetSqlErrorData(TimeoutExecuteResult.f_GetException());
						DMibExpect(bool(TimeoutErrorData), ==, true);
						if (TimeoutErrorData)
							DMibExpect(TimeoutErrorData->m_RetryClass, ==, ESqlErrorRetryClass::mc_RetryConnection);
					}
					{
						DMibTestPath("connection waiting for its user outlives the socket timeout");

						{
							DMibTestPath("row stream paused in its consumer");

							umint nPausedRows = co_await fg_Move(PausedStreamRows);
							DMibExpect(nPausedRows, ==, umint(3));
							DMibExpectTrue(co_await PausedStreamClient(&CPostgresClientActor::f_IsConnected).f_Timeout(gc_Timeout, "Timed out checking paused PostgreSQL connection state"));
						}

						{
							DMibTestPath("idle transaction");

							co_await fg_Move(IdleTransaction);
							DMibExpectTrue
								(
									co_await IdleTransactionClient(&CPostgresClientActor::f_IsConnected).f_Timeout(gc_Timeout, "Timed out checking paused PostgreSQL connection state")
								)
							;
						}
					}

					co_await fg_Move(PausedStreamClient).f_Destroy();
					CleanupPausedStreamClient.f_Clear();
					co_await fg_Move(IdleTransactionClient).f_Destroy();
					CleanupIdleTransactionClient.f_Clear();

					co_await UnansweredLockClient(&CPostgresClientActor::f_Execute, "select pg_advisory_unlock({})"_f << gc_UnansweredLockKey)
						.f_Timeout(gc_Timeout, "Timed out releasing the advisory lock for the socket timeout test")
					;
					co_await fg_Move(UnansweredLockClient).f_Destroy();
					CleanupUnansweredLockClient.f_Clear();

					co_await fg_Move(Client).f_Destroy();
					CleanupClient.f_Clear();

					co_return {};
				}
			)
		;

		co_return {};
	}

	// These cases come from PostgreSQL's src/test/authentication/t/002_saslprep.pl. SASLprep-equivalent passwords authenticate interchangeably.
	// A password SASLprep rejects still authenticates with its original bytes.
	TCFuture<void> fg_RunPostgresSASLprepScenario()
	{
		co_await fg_WithPostgresTestServer
			(
				{
					.m_DirectoryName = "PostgresClient_SASLprep"
					, .m_bTLS = false
					, .m_MissingExecutableWarning = "Warning: Failed to find postgres executables, disabling SASLprep tests\n"
				}
				, g_ActorFunctor / [](CPostgresConnectionSettings _Settings) -> TCFuture<void>
				{
					auto CaptureScope = co_await g_CaptureExceptions;

					struct CRole
					{
						ch8 const *m_pName;
						ch8 const *m_pPassword;
					};

					static constexpr CRole c_Roles[] =
						{
							{"saslpreptest1_role", "IX"}
							, {"saslpreptest4a_role", "a"}
							, {"saslpreptest4b_role", "\xc2\xaa"}
							, {"saslpreptest6_role", "foo\x07" "bar"}
							, {"saslpreptest7_role", "foo\xd8\xa7" "1bar"}
							, {"saslpreptest8_role", "pass\xe2\x85\xa8word"}
						}
					;

					{
						TCActor<CPostgresClientActor> Client = fg_CreatePostgresClient();
						auto CleanupClient = co_await fg_AsyncDestroy(Client);

						co_await Client(&CPostgresClientActor::f_Connect, _Settings).f_Timeout(gc_Timeout, "Timed out connecting to PostgreSQL test server");
						co_await Client(&CPostgresClientActor::f_Execute, CStr("SET client_encoding = 'UTF8'")).f_Timeout(gc_Timeout, "Timed out setting client encoding");
						for (auto const &Role : c_Roles)
						{
							co_await Client(&CPostgresClientActor::f_Execute, CStr("CREATE ROLE {} LOGIN PASSWORD '{}'"_f << Role.m_pName << Role.m_pPassword))
								.f_Timeout(gc_Timeout, "Timed out creating SASLprep test role")
							;
						}

						co_await fg_Move(Client).f_Destroy();
						CleanupClient.f_Clear();
					}

					struct CLogin
					{
						ch8 const *m_pRole;
						ch8 const *m_pPassword;
						bool m_bSucceeds;
					};

					static constexpr CLogin c_Logins[] =
						{
							{"saslpreptest1_role", "I\xc2\xadX", true}
							, {"saslpreptest1_role", "\xe2\x85\xa8", true}
							, {"saslpreptest1_role", "ix", false}
							, {"saslpreptest4a_role", "a", true}
							, {"saslpreptest4a_role", "\xc2\xaa", true}
							, {"saslpreptest4b_role", "a", true}
							, {"saslpreptest4b_role", "\xc2\xaa", true}
							, {"saslpreptest6_role", "foo\x07" "bar", true}
							, {"saslpreptest6_role", "foobar", false}
							, {"saslpreptest7_role", "foo\xd8\xa7" "1bar", true}
							, {"saslpreptest7_role", "foo1\xd8\xa7" "bar", false}
							, {"saslpreptest7_role", "foobar", false}
							, {"saslpreptest8_role", "pass\xe2\x85\xa8word", true}
							, {"saslpreptest8_role", "passIXword", true}
						}
					;

					for (auto const &Login : c_Logins)
					{
						DMibTestPath("{} with {}"_f << Login.m_pRole << NEncoding::fg_Base64Encode(CStr(Login.m_pPassword)));

						auto LoginSettings = _Settings;
						LoginSettings.m_User = Login.m_pRole;
						LoginSettings.m_Password = Login.m_pPassword;
						LoginSettings.m_KeepAliveInterval = 0.0;

						TCActor<CPostgresClientActor> Client = fg_CreatePostgresClient();
						auto CleanupClient = co_await fg_AsyncDestroy(Client);

						auto ConnectResult = co_await Client(&CPostgresClientActor::f_Connect, fg_Move(LoginSettings))
							.f_Timeout(gc_Timeout, "Timed out connecting SASLprep test role")
							.f_Wrap()
						;
						DMibExpect(bool(ConnectResult), ==, Login.m_bSucceeds);

						co_await fg_Move(Client).f_Destroy();
						CleanupClient.f_Clear();
					}

					co_return {};
				}
			)
		;

		co_return {};
	}

	TCFuture<void> fg_RunPostgresIntegrationSuite(CPostgresIntegrationScenario _Scenario)
	{
		co_await fg_RunPostgresIntegrationScenario(fg_Move(_Scenario));

		co_return {};
	}
}

struct CPostgresClientTestServer
{
	struct CConnections
	{
		NThread::CMutual m_Lock;
		TCVector<TCActorInterface<NNetwork::CAsyncSocketActor>> m_Sockets;
	};

	CPostgresConnectionSettings m_Settings;
	NStorage::TCSharedPointer<NAtomic::TCAtomic<umint>> m_pConnections;
	CActorSubscription m_ListenSubscription;
};

namespace
{
	// Listens on a free port. The server ignores the first connections and accepts the later ones without a password. It answers no commands. If
	// _TLSAnswer is set, the server sends it as the answer to the TLS request on every connection, but never takes part in the handshake.
	TCFuture<CPostgresClientTestServer> fg_StartFakePostgresServer(TCActor<NNetwork::CAsyncSocketServerActor> _Server, umint _nIgnored, CStr _TLSAnswer)
	{
		NStorage::TCSharedPointer<NAtomic::TCAtomic<umint>> pConnections = fg_Construct(umint(0));
		NStorage::TCSharedPointer<CPostgresClientTestServer::CConnections> pSockets = fg_Construct();

		NNetwork::CAsyncSocketServerCallbacks Callbacks;
		Callbacks.m_fNewConnection = g_ActorFunctor / [pConnections, pSockets, _nIgnored, _TLSAnswer](NNetwork::CAsyncSocketNewServerConnection _Connection) -> TCFuture<void>
			{
				bool bAnswer = pConnections->f_FetchAdd(1) >= _nIgnored;
				TCPromiseFuturePair<void> Started;

				NNetwork::CAsyncSocketCallbacks SocketCallbacks;
				SocketCallbacks.m_fOnReceiveData = g_ActorFunctor / [Promise = Started.m_Promise](CSharedByteVector _Data) -> TCFuture<void>
					{
						if (!Promise.f_IsSet())
							Promise.f_SetResult();

						co_return {};
					}
				;
				SocketCallbacks.m_fOnClose = g_ActorFunctor / [Promise = Started.m_Promise]
					(NNetwork::EAsyncSocketStatus _Reason, CStr _Message, NNetwork::EAsyncSocketCloseOrigin _Origin) -> TCFuture<void>
					{
						if (!Promise.f_IsSet())
							Promise.f_SetException(DMibErrorInstance("The client closed the connection before it sent anything"));

						co_return {};
					}
				;

				auto Socket = co_await _Connection.f_Accept(fg_Move(SocketCallbacks));
				if (!co_await fg_Move(Started.m_Future).f_Wrap())
					co_return {};

				if (bAnswer || !_TLSAnswer.f_IsEmpty())
				{
					uint8 const Answer[] = {'R', 0, 0, 0, 8, 0, 0, 0, 0, 'Z', 0, 0, 0, 5, 'I'}; // AuthenticationOk and ReadyForQuery
					CIOByteVector Data;
					if (!_TLSAnswer.f_IsEmpty())
						Data.f_Insert((uint8 const *)_TLSAnswer.f_GetStr(), _TLSAnswer.f_GetLen());
					else
						Data.f_Insert(Answer, sizeof(Answer));
					co_await Socket(&NNetwork::CAsyncSocketActor::f_SendData, CSharedByteVector(fg_Move(Data)), uint32(0));
				}

				DMibLock(pSockets->m_Lock);
				pSockets->m_Sockets.f_Insert(fg_Move(Socket));

				co_return {};
			}
		;

		auto Listen = co_await _Server
			(
				&NNetwork::CAsyncSocketServerActor::f_StartListenAddress
				, fg_CreateVector(NNetwork::CSocket::fs_ResolveAddress("127.0.0.1:0"))
				, NNetwork::ENetFlag_None
				, fg_Move(Callbacks)
				, nullptr
			)
		;

		CPostgresClientTestServer Result;
		Result.m_pConnections = pConnections;
		Result.m_ListenSubscription = fg_Move(Listen.m_Subscription);
		Result.m_Settings.m_Host = "127.0.0.1";
		Result.m_Settings.m_Port = uint16(Listen.m_ListenPorts[0]);
		Result.m_Settings.m_User = "test_user";
		Result.m_Settings.m_Database = "test_database";
		Result.m_Settings.m_bRequireTLS = !_TLSAnswer.f_IsEmpty();

		co_return fg_Move(Result);
	}
}

struct CPostgresClient_Tests : public NMib::NTest::CTest
{
	void f_DoTests();
};

void CPostgresClient_Tests::f_DoTests()
{
	DMibTestSuite("Postgres client protocol") -> NConcurrency::TCFuture<void>
	{
		{
			DMibTestPath("SSL request");
			auto Message = fg_PostgresBuildSSLRequest();

			DMibExpect(Message.f_GetLen(), ==, umint(8));
			DMibExpect(fg_ReadBE32(Message, 0), ==, uint32(8));
			DMibExpect(fg_ReadBE32(Message, 4), ==, uint32(80877103));
		}

		{
			DMibTestPath("Startup message");
			CPostgresConnectionSettings Settings;
			Settings.m_User = "test_user";
			Settings.m_Database = "test_database";
			Settings.m_ApplicationName = "MalterlibTest";

			auto Message = fg_PostgresBuildStartupMessage(Settings);

			DMibExpect(fg_ReadBE32(Message, 0), ==, uint32(Message.f_GetLen()));
			DMibExpect(fg_ReadBE32(Message, 4), ==, uint32(196608));
			DMibExpect(fg_ReadByte(Message, Message.f_GetLen() - 1), ==, uint8(0));
			DMibExpect(fg_ContainsCString(Message, "user"), ==, true);
			DMibExpect(fg_ContainsCString(Message, "test_user"), ==, true);
			DMibExpect(fg_ContainsCString(Message, "database"), ==, true);
			DMibExpect(fg_ContainsCString(Message, "test_database"), ==, true);
			DMibExpect(fg_ContainsCString(Message, "client_encoding"), ==, true);
			DMibExpect(fg_ContainsCString(Message, "UTF8"), ==, true);
		}

		{
			DMibTestPath("Frontend/backend frame");
			CIOByteVector Payload;
			fg_AppendByte(Payload, uint8('o'));
			fg_AppendByte(Payload, uint8('k'));
			auto FrontendMessage = fg_PostgresBuildFrontendMessage(uint8('Q'), Payload);

			DMibExpect(fg_ReadByte(FrontendMessage, 0), ==, uint8('Q'));
			DMibExpect(fg_ReadBE32(FrontendMessage, 1), ==, uint32(6));

			auto BackendMessage = co_await fg_PostgresReadBackendMessage(fg_Move(FrontendMessage));

			DMibExpect(BackendMessage.m_Type, ==, uint8('Q'));
			DMibExpect(BackendMessage.m_Payload.f_GetLen(), ==, Payload.f_GetLen());
			DMibExpect(fg_ReadByte(BackendMessage.m_Payload, 0), ==, uint8('o'));
			DMibExpect(fg_ReadByte(BackendMessage.m_Payload, 1), ==, uint8('k'));
		}

		{
			DMibTestPath("Backend frame length beyond the signed 32-bit range");
			DMibExpect(bool(fg_PostgresCheckBackendMessageLength(uint32(4))), ==, false);
			DMibExpect(bool(fg_PostgresCheckBackendMessageLength(uint32(0x7FFFFFFF))), ==, false);
			DMibExpect(bool(fg_PostgresCheckBackendMessageLength(uint32(3))), ==, true);
			DMibExpect(bool(fg_PostgresCheckBackendMessageLength(uint32(0x80000000))), ==, true);
			DMibExpect(bool(fg_PostgresCheckBackendMessageLength(uint32(0xFFFFFFFF))), ==, true);

			CIOByteVector Frame;
			fg_AppendByte(Frame, uint8('D'));
			for (uint8 Byte : {uint8(0xFF), uint8(0xFF), uint8(0xFF), uint8(0xFF)})
				fg_AppendByte(Frame, Byte);

			auto Result = fg_PostgresReadBackendMessage(fg_Move(Frame));
			DMibExpect(bool(Result), ==, false);
			if (!Result)
				DMibExpect(Result.f_GetExceptionStr().f_Find("invalid length") >= aint(0), ==, true);
		}

		{
			DMibTestPath("SASL frontend messages");
			auto Initial = fg_PostgresBuildSASLInitialResponse("SCRAM-SHA-256", "n,,n=user,r=nonce");

			DMibExpect(fg_ReadByte(Initial, 0), ==, uint8('p'));
			DMibExpect(fg_ReadBE32(Initial, 1), ==, uint32(39));
			DMibExpect(fg_ContainsCString(Initial, "SCRAM-SHA-256"), ==, true);
			DMibExpect(fg_ReadBE32(Initial, 19), ==, uint32(17));

			auto Response = fg_PostgresBuildSASLResponse("c=biws,r=nonce,p=proof");

			DMibExpect(fg_ReadByte(Response, 0), ==, uint8('p'));
			DMibExpect(fg_ReadBE32(Response, 1), ==, uint32(26));
		}

		{
			DMibTestPath("Extended query frontend messages");
			TCVector<uint32> ParameterOIDs;
			ParameterOIDs.f_InsertLast(23);
			auto Parse = co_await fg_PostgresBuildParse("stmt", "select $1", ParameterOIDs);

			DMibExpect(fg_ReadByte(Parse, 0), ==, uint8('P'));
			DMibExpect(fg_ReadBE32(Parse, 1), ==, uint32(25));
			DMibExpect(fg_ContainsCString(Parse, "stmt"), ==, true);
			DMibExpect(fg_ContainsCString(Parse, "select $1"), ==, true);

			TCVector<uint32> TooManyParameterOIDs;
			TooManyParameterOIDs.f_SetLen(umint(TCLimitsInt<uint16>::mc_Max) + 1);
			auto TooManyParameterOIDsParse = fg_PostgresBuildParse("stmt", "select $1", TooManyParameterOIDs);
			DMibExpect(bool(TooManyParameterOIDsParse), ==, false);

			TCVector<CPostgresValue> Parameters;
			Parameters.f_InsertLast(int64(42));
			Parameters.f_InsertLast(CPostgresValue());
			TCVector<uint16> ResultFormats;
			ResultFormats.f_InsertLast(uint16(0));
			auto Bind = co_await fg_PostgresBuildBind("portal", "stmt", Parameters, ResultFormats);

			DMibExpect(fg_ReadByte(Bind, 0), ==, uint8('B'));
			DMibExpect(fg_ReadBE32(Bind, 1), ==, uint32(44));

			TCVector<CPostgresValue> OutOfRangeParameters;
			OutOfRangeParameters.f_InsertLast(CPostgresInterval{.m_Time = NTime::CTimeSpan(int64(10'000'000'000'000))});
			auto OutOfRangeBind = fg_PostgresBuildBind("portal", "stmt", OutOfRangeParameters, ResultFormats);
			DMibExpect(bool(OutOfRangeBind), ==, false);

			TCVector<CPostgresValue> DaysOnlyParameters;
			DaysOnlyParameters.f_InsertLast(CPostgresInterval{.m_Days = 1});
			auto DaysOnlyBind = fg_PostgresBuildBind("portal", "stmt", DaysOnlyParameters, ResultFormats);
			DMibExpect(bool(DaysOnlyBind), ==, true);

			NTime::CTime EarliestFiniteDate = NTime::CTimeConvert::fs_CreateTime(2000, 1, 1) + NTime::CTimeSpan(int64(-2147483647) * 24 * 60 * 60);

			TCVector<CPostgresValue> EarliestDateParameters;
			EarliestDateParameters.f_InsertLast(CPostgresDate{.m_Time = EarliestFiniteDate});
			auto EarliestDateBind = fg_PostgresBuildBind("portal", "stmt", EarliestDateParameters, ResultFormats);
			DMibExpect(bool(EarliestDateBind), ==, true);

			// The preceding day is reserved for PostgreSQL's negative infinity date.
			TCVector<CPostgresValue> BeforeEarliestDateParameters;
			BeforeEarliestDateParameters.f_InsertLast(CPostgresDate{.m_Time = EarliestFiniteDate - NTime::CTimeSpan(int64(1))});
			auto BeforeEarliestDateBind = fg_PostgresBuildBind("portal", "stmt", BeforeEarliestDateParameters, ResultFormats);
			DMibExpect(bool(BeforeEarliestDateBind), ==, false);

			auto Describe = fg_PostgresBuildDescribe(EPostgresDescribeTarget::mc_Portal, "portal");

			DMibExpect(fg_ReadByte(Describe, 0), ==, uint8('D'));
			DMibExpect(fg_ReadByte(Describe, 5), ==, uint8('P'));

			auto Execute = fg_PostgresBuildExecute("portal", 25);

			DMibExpect(fg_ReadByte(Execute, 0), ==, uint8('E'));
			DMibExpect(fg_ReadBE32(Execute, 12), ==, uint32(25));

			auto Sync = fg_PostgresBuildSync();

			DMibExpect(fg_ReadByte(Sync, 0), ==, uint8('S'));
			DMibExpect(fg_ReadBE32(Sync, 1), ==, uint32(4));

			auto Terminate = fg_PostgresBuildTerminate();

			DMibExpect(fg_ReadByte(Terminate, 0), ==, uint8('X'));
			DMibExpect(fg_ReadBE32(Terminate, 1), ==, uint32(4));
		}

		{
			DMibTestPath("Authentication request decoding");
			CIOByteVector Payload;
			fg_AppendInt32(Payload, 10);
			fg_AppendCString(Payload, "SCRAM-SHA-256");
			fg_AppendCString(Payload, "SCRAM-SHA-256-PLUS");
			fg_AppendByte(Payload, uint8(0));

			auto Message = co_await fg_PostgresReadBackendMessage(fg_BackendMessage('R', Payload));
			auto Request = co_await fg_PostgresDecodeAuthenticationRequest(fg_Move(Message));

			DMibExpect(Request.m_Type, ==, EPostgresAuthenticationRequestType::mc_SASL);
			DMibExpect(Request.m_SASLMechanisms.f_GetLen(), ==, umint(2));
			DMibExpect(Request.m_SASLMechanisms[0], ==, "SCRAM-SHA-256");
			DMibExpect(Request.m_SASLMechanisms[1], ==, "SCRAM-SHA-256-PLUS");
		}

		{
			DMibTestPath("Startup backend decoding");
			CIOByteVector ParameterPayload;
			fg_AppendCString(ParameterPayload, "server_version");
			fg_AppendCString(ParameterPayload, "18.3");

			auto ParameterMessage = co_await fg_PostgresReadBackendMessage(fg_BackendMessage('S', ParameterPayload));
			auto ParameterStatus = co_await fg_PostgresDecodeParameterStatus(fg_Move(ParameterMessage));

			DMibExpect(ParameterStatus.m_Name, ==, "server_version");
			DMibExpect(ParameterStatus.m_Value, ==, "18.3");

			CIOByteVector KeyPayload;
			fg_AppendInt32(KeyPayload, 1234);
			fg_AppendInt32(KeyPayload, 5678);

			auto KeyMessage = co_await fg_PostgresReadBackendMessage(fg_BackendMessage('K', KeyPayload));
			auto KeyData = co_await fg_PostgresDecodeBackendKeyData(fg_Move(KeyMessage));

			DMibExpect(KeyData.m_ProcessID, ==, uint32(1234));
			DMibExpect(KeyData.m_SecretKey, ==, uint32(5678));

			CIOByteVector ReadyPayload;
			fg_AppendByte(ReadyPayload, uint8('I'));
			auto ReadyMessage = co_await fg_PostgresReadBackendMessage(fg_BackendMessage('Z', ReadyPayload));
			DMibExpect(co_await fg_PostgresDecodeReadyForQuery(fg_Move(ReadyMessage)), ==, EPostgresReadyForQueryStatus::mc_Idle);
		}

		{
			DMibTestPath("Result backend decoding");
			auto ParseMessage = co_await fg_PostgresReadBackendMessage(fg_BackendMessage('1', {}));
			co_await fg_PostgresDecodeParseComplete(fg_Move(ParseMessage));
			auto BindMessage = co_await fg_PostgresReadBackendMessage(fg_BackendMessage('2', {}));
			co_await fg_PostgresDecodeBindComplete(fg_Move(BindMessage));
			auto NoDataMessage = co_await fg_PostgresReadBackendMessage(fg_BackendMessage('n', {}));
			co_await fg_PostgresDecodeNoData(fg_Move(NoDataMessage));

			CIOByteVector CommandPayload;
			fg_AppendCString(CommandPayload, "SELECT 1");

			auto CommandMessage = co_await fg_PostgresReadBackendMessage(fg_BackendMessage('C', CommandPayload));
			auto Command = co_await fg_PostgresDecodeCommandComplete(fg_Move(CommandMessage));

			DMibExpect(Command.m_Tag, ==, "SELECT 1");

			CIOByteVector ErrorPayload;
			fg_AppendByte(ErrorPayload, uint8('S'));
			fg_AppendCString(ErrorPayload, "ERROR");
			fg_AppendByte(ErrorPayload, uint8('C'));
			fg_AppendCString(ErrorPayload, "42601");
			fg_AppendByte(ErrorPayload, uint8('M'));
			fg_AppendCString(ErrorPayload, "syntax error");
			fg_AppendByte(ErrorPayload, uint8(0));

			auto ErrorMessage = co_await fg_PostgresReadBackendMessage(fg_BackendMessage('E', ErrorPayload));
			auto Error = co_await fg_PostgresDecodeErrorResponse(fg_Move(ErrorMessage));

			DMibExpect(Error.m_Severity, ==, "ERROR");
			DMibExpect(Error.m_Code, ==, "42601");
			DMibExpect(Error.m_Message, ==, "syntax error");
		}

		{
			DMibTestPath("Row backend decoding");
			CIOByteVector RowDescriptionPayload;
			fg_AppendInt16(RowDescriptionPayload, 2);
			fg_AppendCString(RowDescriptionPayload, "value");
			fg_AppendInt32(RowDescriptionPayload, 0);
			fg_AppendInt16(RowDescriptionPayload, 0);
			fg_AppendInt32(RowDescriptionPayload, 23);
			fg_AppendInt16(RowDescriptionPayload, 4);
			fg_AppendInt32(RowDescriptionPayload, 0xffffffff);
			fg_AppendInt16(RowDescriptionPayload, 1);
			fg_AppendCString(RowDescriptionPayload, "unknown");
			fg_AppendInt32(RowDescriptionPayload, 0);
			fg_AppendInt16(RowDescriptionPayload, 0);
			fg_AppendInt32(RowDescriptionPayload, 99999);
			fg_AppendInt16(RowDescriptionPayload, 4);
			fg_AppendInt32(RowDescriptionPayload, 0xffffffff);
			fg_AppendInt16(RowDescriptionPayload, 1);

			auto RowDescriptionMessage = co_await fg_PostgresReadBackendMessage(fg_BackendMessage('T', RowDescriptionPayload));
			auto RowDescription = co_await fg_PostgresDecodeRowDescription(fg_Move(RowDescriptionMessage));

			DMibExpect(RowDescription.m_Fields.f_GetLen(), ==, umint(2));
			DMibExpect(RowDescription.m_Fields[0].m_Name, ==, "value");
			DMibExpect(RowDescription.m_Fields[0].m_TypeOID, ==, uint32(23));
			DMibExpect(RowDescription.m_Fields[1].m_Name, ==, "unknown");
			DMibExpect(RowDescription.m_Fields[1].m_TypeOID, ==, uint32(99999));

			CIOByteVector DataRowPayload;
			fg_AppendInt16(DataRowPayload, 2);
			fg_AppendInt32(DataRowPayload, 4);
			fg_AppendInt32(DataRowPayload, 42);
			fg_AppendInt32(DataRowPayload, 3);
			fg_AppendByte(DataRowPayload, uint8(1));
			fg_AppendByte(DataRowPayload, uint8(2));
			fg_AppendByte(DataRowPayload, uint8(3));

			auto DataRowMessage = co_await fg_PostgresReadBackendMessage(fg_BackendMessage('D', DataRowPayload));
			auto DataRow = co_await fg_PostgresDecodeDataRow(fg_Move(DataRowMessage), RowDescription);

			DMibExpect(DataRow.m_Values.f_GetLen(), ==, umint(2));
			DMibExpect(DataRow.m_Values[0].f_GetTypeID(), ==, EPostgresValueType::mc_Integer32);
			DMibExpect(DataRow.m_Values[0].f_GetAsType<int32>(), ==, int32(42));
			DMibExpect(DataRow.m_Values[1].f_GetTypeID(), ==, EPostgresValueType::mc_Unrecognized);

			auto const &Unrecognized = DataRow.m_Values[1].f_GetAsType<CPostgresUnrecognizedValue>();

			DMibExpect(Unrecognized.m_TypeOID, ==, uint32(99999));
			DMibExpect(fg_BytesToString(Unrecognized.m_Bytes), ==, CStr("\1\2\3", 3));

			CIOByteVector JsonDescriptionPayload;
			fg_AppendInt16(JsonDescriptionPayload, 1);
			fg_AppendCString(JsonDescriptionPayload, "document");
			fg_AppendInt32(JsonDescriptionPayload, 0);
			fg_AppendInt16(JsonDescriptionPayload, 0);
			fg_AppendInt32(JsonDescriptionPayload, 114);
			fg_AppendInt16(JsonDescriptionPayload, 0xffff);
			fg_AppendInt32(JsonDescriptionPayload, 0xffffffff);
			fg_AppendInt16(JsonDescriptionPayload, 1);

			auto JsonDescriptionMessage = co_await fg_PostgresReadBackendMessage(fg_BackendMessage('T', JsonDescriptionPayload));
			auto JsonDescription = co_await fg_PostgresDecodeRowDescription(fg_Move(JsonDescriptionMessage));

			CIOByteVector InvalidJsonPayload;
			fg_AppendInt16(InvalidJsonPayload, 1);
			fg_AppendInt32(InvalidJsonPayload, 1);
			fg_AppendByte(InvalidJsonPayload, uint8('{'));

			auto InvalidJsonMessage = co_await fg_PostgresReadBackendMessage(fg_BackendMessage('D', InvalidJsonPayload));
			auto InvalidJsonRow = fg_PostgresDecodeDataRow(fg_Move(InvalidJsonMessage), JsonDescription);

			DMibExpectFalse(bool(InvalidJsonRow));
			DMibExpect(InvalidJsonRow.f_GetExceptionStr().f_Find("PostgreSQL json value is invalid"), >=, aint(0));
		}

		{
			DMibTestPath("SCRAM message flow");
			auto ClientFirst = fg_PostgresScramBuildClientFirstMessage("user,name=1", "clientnonce");

			DMibExpect(ClientFirst.m_ClientNonce, ==, "clientnonce");
			DMibExpect(ClientFirst.m_BareMessage, ==, "n=user=2Cname=3D1,r=clientnonce");
			DMibExpect(ClientFirst.m_Message, ==, "n,,n=user=2Cname=3D1,r=clientnonce");

			auto ServerFirst = co_await fg_PostgresScramParseServerFirstMessage("r=clientnonceservernonce,s=c2FsdA==,i=1", ClientFirst.m_ClientNonce);

			DMibExpect(ServerFirst.m_Nonce, ==, "clientnonceservernonce");
			DMibExpect(ServerFirst.m_Salt.f_GetLen(), ==, umint(4));
			DMibExpect(ServerFirst.m_Iterations, ==, uint32(1));

			CStrSecure Password = "password";
			auto ClientFinal = fg_PostgresScramBuildClientFinalMessage(Password, ClientFirst, ServerFirst, {});

			DMibExpect(ClientFinal.m_WithoutProof, ==, "c=biws,r=clientnonceservernonce");

			auto ExtendedServerFirst = co_await fg_PostgresScramParseServerFirstMessage("r=clientnonceservernonce,s=c2FsdA==,i=1,x=extension", ClientFirst.m_ClientNonce);
			auto ExtendedClientFinal = fg_PostgresScramBuildClientFinalMessage(Password, ClientFirst, ExtendedServerFirst, {});
			DMibExpect(ExtendedClientFinal.m_AuthMessage.f_Find(",r=clientnonceservernonce,s=c2FsdA==,i=1,x=extension,c=biws"), >=, aint(0));
			DMibExpect(ClientFinal.m_Message.f_StartsWith("c=biws,r=clientnonceservernonce,p="), ==, true);
			DMibExpect(ClientFinal.m_ServerSignature.f_GetLen(), ==, umint(32));

			CStr ServerFinalMessage = "v=";
			ServerFinalMessage += NEncoding::fg_Base64Encode(ClientFinal.m_ServerSignature);
			auto ServerFinal = co_await fg_PostgresScramParseServerFinalMessage(ServerFinalMessage);

			DMibExpect(fg_PostgresScramVerifyServerFinalMessage(ClientFinal, ServerFinal), ==, true);

			ServerFinal.m_ServerSignature[0] ^= 0x01;
			DMibExpect(fg_PostgresScramVerifyServerFinalMessage(ClientFinal, ServerFinal), ==, false);
		}
		{
			DMibTestPath("SASLprep");

			struct CSASLprepCase
			{
				ch8 const *m_pInput;
				EPostgresSASLprepResult m_Result;
				ch8 const *m_pOutput;
			};

			// The cases come from RFC 4013 section 3 and PostgreSQL's SASLprep and authentication tests.
			static constexpr CSASLprepCase c_Cases[] =
				{
					{"I\xc2\xadX", EPostgresSASLprepResult::mc_Success, "IX"}
					, {"user", EPostgresSASLprepResult::mc_Success, "user"}
					, {"USER", EPostgresSASLprepResult::mc_Success, "USER"}
					, {"\xc2\xaa", EPostgresSASLprepResult::mc_Success, "a"}
					, {"\xe2\x85\xa8", EPostgresSASLprepResult::mc_Success, "IX"}
					, {"\x07", EPostgresSASLprepResult::mc_Prohibited, ""}
					, {"\xd8\xa7" "1", EPostgresSASLprepResult::mc_Prohibited, ""}
					, {"\xef", EPostgresSASLprepResult::mc_InvalidUTF8, ""}
					, {"foo\x07" "bar", EPostgresSASLprepResult::mc_Prohibited, ""}
					, {"foo\xd8\xa7" "1bar", EPostgresSASLprepResult::mc_Prohibited, ""}
					, {"\xd8\xa7" "1\xd8\xa7", EPostgresSASLprepResult::mc_Success, "\xd8\xa7" "1\xd8\xa7"}
					, {"\xc2\xad", EPostgresSASLprepResult::mc_Prohibited, ""}
					, {"a\xc2\xa0" "b", EPostgresSASLprepResult::mc_Success, "a b"}
					, {"e\xcc\x81", EPostgresSASLprepResult::mc_Success, "\xc3\xa9"}
					, {"\xef\xac\x81", EPostgresSASLprepResult::mc_Success, "fi"}
					, {"\xe1\x84\x80\xe1\x85\xa1", EPostgresSASLprepResult::mc_Success, "\xea\xb0\x80"}
					, {"\xea\xb0\x81", EPostgresSASLprepResult::mc_Success, "\xea\xb0\x81"}
					, {"a\xcc\xa3\xcc\x87", EPostgresSASLprepResult::mc_Success, "\xe1\xba\xa1\xcc\x87"}
					, {"a\xcc\x87\xcc\xa3", EPostgresSASLprepResult::mc_Success, "\xe1\xba\xa1\xcc\x87"}
					, {"\xc0\xaf", EPostgresSASLprepResult::mc_InvalidUTF8, ""}
					, {"\xed\xa0\x80", EPostgresSASLprepResult::mc_InvalidUTF8, ""}
					, {"\xf4\x90\x80\x80", EPostgresSASLprepResult::mc_InvalidUTF8, ""}
					, {"\xe2\x82", EPostgresSASLprepResult::mc_InvalidUTF8, ""}
					, {"\xf3\xa0\x80\x81", EPostgresSASLprepResult::mc_Prohibited, ""}
					, {"\xc8\xa1", EPostgresSASLprepResult::mc_Prohibited, ""}
				}
			;

			for (auto const &Case : c_Cases)
			{
				DMibTestPath(NEncoding::fg_Base64Encode(CStr(Case.m_pInput)));

				CStrSecure Output;
				DMibExpect(fg_PostgresSASLprep(CStrSecure(Case.m_pInput), Output), ==, Case.m_Result);
				DMibExpect(CStr(Output), ==, CStr(Case.m_pOutput));
			}

			for (uint32 Character = 1; Character < 128; ++Character)
			{
				DMibTestPath("ASCII {}"_f << Character);

				ch8 Input[2] = {ch8(Character), 0};
				bool bControl = Character < 32 || Character == 127;

				CStrSecure Output;
				DMibExpect(fg_PostgresSASLprep(CStrSecure(Input), Output), ==, bControl ? EPostgresSASLprepResult::mc_Prohibited : EPostgresSASLprepResult::mc_Success);
				if (!bControl)
					DMibExpect(CStr(Output), ==, CStr(Input));
			}

			// The output may be the input string. A failure leaves it unprepared, so the caller uses the original password.
			for (auto const &Case : c_Cases)
			{
				DMibTestPath("In place {}"_f << NEncoding::fg_Base64Encode(CStr(Case.m_pInput)));

				CStrSecure Password(Case.m_pInput);
				DMibExpect(fg_PostgresSASLprep(Password, Password), ==, Case.m_Result);
				DMibExpect(CStr(Password), ==, CStr(Case.m_Result == EPostgresSASLprepResult::mc_Success ? Case.m_pOutput : Case.m_pInput));
			}

			// The client uses the prepared password to derive the proof. If SASLprep fails, the client uses the original password.
			auto ClientFirst = fg_PostgresScramBuildClientFirstMessage("user", "clientnonce");
			auto ServerFirst = co_await fg_PostgresScramParseServerFirstMessage("r=clientnonceservernonce,s=c2FsdA==,i=1", ClientFirst.m_ClientNonce);
			auto fProof = [&](ch8 const *_pPassword)
				{
					return fg_PostgresScramBuildClientFinalMessage(CStrSecure(_pPassword), ClientFirst, ServerFirst, {}).m_Message;
				}
			;

			DMibExpect(fProof("\xe2\x85\xa8"), ==, fProof("IX"));
			DMibExpect(fProof("I\xc2\xadX"), ==, fProof("IX"));
			DMibExpect(fProof("foo\x07" "bar"), !=, fProof("foobar"));
			DMibExpect(fProof("\xef"), !=, fProof(""));
		}
		{
			DMibTestPath("SCRAM channel binding message flow");
			auto ClientFirst = fg_PostgresScramBuildClientFirstMessage("user", "clientnonce", "p=tls-server-end-point,,");

			DMibExpect(ClientFirst.m_GS2Header, ==, "p=tls-server-end-point,,");
			DMibExpect(ClientFirst.m_BareMessage, ==, "n=user,r=clientnonce");
			DMibExpect(ClientFirst.m_Message, ==, "p=tls-server-end-point,,n=user,r=clientnonce");

			auto ServerFirst = co_await fg_PostgresScramParseServerFirstMessage("r=clientnonceservernonce,s=c2FsdA==,i=1", ClientFirst.m_ClientNonce);

			CPostgresWriteStream ChannelBinding;
			ChannelBinding.f_FeedBytes(ClientFirst.m_GS2Header.f_GetStr(), ClientFirst.m_GS2Header.f_GetLen());
			ChannelBinding.f_FeedBytes("abc", 3);
			CStr ExpectedWithoutProof = "c=";
			ExpectedWithoutProof += NEncoding::fg_Base64Encode(ChannelBinding.f_MoveVector());
			ExpectedWithoutProof += ",r=clientnonceservernonce";

			CStrSecure Password = "password";
			auto ClientFinal = fg_PostgresScramBuildClientFinalMessage(Password, ClientFirst, ServerFirst, CByteVector((uint8 const *)"abc", 3));

			DMibExpect(ClientFinal.m_WithoutProof, ==, ExpectedWithoutProof);
			DMibExpect(ClientFinal.m_Message.f_StartsWith(ExpectedWithoutProof), ==, true);
			DMibExpect(ClientFinal.m_ServerSignature.f_GetLen(), ==, umint(32));
		}

		co_return {};
	};

	DMibTestSuite("Postgres client refused connection is a retryable connection loss") -> NConcurrency::TCFuture<void>
	{
		// This test assumes no service listens on loopback port 1.
		CPostgresConnectionSettings Settings;
		Settings.m_Host = "127.0.0.1";
		Settings.m_Port = 1;
		Settings.m_User = "test_user";
		Settings.m_Database = "test_database";

		TCActor<CPostgresClientActor> Client = fg_CreatePostgresClient();
		auto CleanupClient = co_await fg_AsyncDestroy(Client);

		auto ConnectResult = co_await Client(&CPostgresClientActor::f_Connect, fg_Move(Settings)).f_Timeout(gc_Timeout, "Timed out connecting to a refusing PostgreSQL port").f_Wrap();
		DMibExpect(bool(ConnectResult), ==, false);

		auto ErrorData = fg_TryGetSqlErrorData(ConnectResult.f_GetException());
		DMibAssert(bool(ErrorData), ==, true);
		DMibExpect(ErrorData->m_Category, ==, ESqlErrorCategory::mc_ConnectionLoss);
		DMibExpect(ErrorData->m_RetryClass, ==, ESqlErrorRetryClass::mc_RetryConnection);

		co_return {};
	};

	DMibTestSuite("Postgres client connects again when the server does not answer") -> NConcurrency::TCFuture<void>
	{
		auto fConnect = []
			(umint _nIgnored, fp64 _StartupTimeout, umint &o_nConnections, CStr &o_QueuedError, CStr _TLSAnswer = {}, fp64 _SocketTimeout = 1.0) -> TCUnsafeFuture<TCAsyncResult<void>>
			{
				TCActor<NNetwork::CAsyncSocketServerActor> Server = fg_ConstructActor<NNetwork::CAsyncSocketServerActor>();
				auto CleanupServer = co_await fg_AsyncDestroy(Server);
				CPostgresClientTestServer FakeServer = co_await fg_StartFakePostgresServer(Server, _nIgnored, _TLSAnswer);

				auto Settings = FakeServer.m_Settings;
				Settings.m_StartupTimeout = _StartupTimeout;
				Settings.m_SocketTimeout = _SocketTimeout;

				TCActor<CPostgresClientActor> Client = fg_CreatePostgresClient();
				auto CleanupClient = co_await fg_AsyncDestroy(Client);

				TCFuture<void> Connect = Client(&CPostgresClientActor::f_Connect, fg_Move(Settings));
				TCFuture<CPostgresQueryResult> Queued = Client(&CPostgresClientActor::f_Execute, CStr("select 1"));

				auto Result = co_await fg_Move(Connect).f_Timeout(gc_Timeout, "Timed out connecting to the silent PostgreSQL server").f_Wrap();
				o_nConnections = FakeServer.m_pConnections->f_Load();

				auto QueuedResult = co_await fg_Move(Queued).f_Timeout(gc_Timeout, "Timed out waiting for the queued command").f_Wrap();
				if (!QueuedResult)
					o_QueuedError = QueuedResult.f_GetExceptionStr();

				co_return fg_Move(Result);
			}
		;

		auto fIsTimeout = [](TCAsyncResult<void> const &_Result)
			{
				auto ErrorData = fg_TryGetSqlErrorData(_Result.f_GetException());
				bool bTimeoutReason = _Result.f_GetExceptionStr().f_Find("(Timeout(") >= 0;
				return ErrorData && ErrorData->m_RetryClass == ESqlErrorRetryClass::mc_RetryConnection && bTimeoutReason;
			}
		;

		{
			DMibTestPath("Second connection is answered");
			umint nConnections = 0;
			CStr QueuedError;
			auto Result = co_await fConnect(1, 0.1, nConnections, QueuedError);
			DMibExpectTrue(bool(Result));
			DMibExpect(nConnections, ==, umint(2));

			// The command that waited for the connection was sent on the second one, where the server does not answer commands.
			DMibExpect(QueuedError, ==, "PostgreSQL socket closed (Timeout(1.0) receiving data)");
		}

		{
			DMibTestPath("No connection is answered");
			umint nConnections = 0;
			CStr QueuedError;
			auto Result = co_await fConnect(10, 0.1, nConnections, QueuedError);
			DMibAssertFalse(bool(Result));
			DMibExpectTrue(fIsTimeout(Result));
			DMibExpect(nConnections, ==, umint(2));
			DMibExpect(QueuedError, ==, "PostgreSQL socket is not connected");
		}

		{
			DMibTestPath("TLS handshake is not answered");
			umint nConnections = 0;
			CStr QueuedError;
			auto Result = co_await fConnect(0, 0.1, nConnections, QueuedError, "S");
			DMibAssertFalse(bool(Result));
			DMibExpect(Result.f_GetExceptionStr(), ==, "Timeout(1.0) in non-connected state");
			DMibExpect(nConnections, ==, umint(2));
		}

		{
			DMibTestPath("TLS handshake fails at once");
			umint nConnections = 0;
			CStr QueuedError;
			auto Result = co_await fConnect(0, 0.5, nConnections, QueuedError, "S and more");
			DMibAssertFalse(bool(Result));
			DMibExpect(Result.f_GetExceptionStr().f_Find("Timeout"), <, 0);
			DMibExpect(nConnections, ==, umint(1));
		}

		{
			DMibTestPath("Same startup and socket timeout");
			umint nConnections = 0;
			CStr QueuedError;
			auto Result = co_await fConnect(10, 0.1, nConnections, QueuedError, {}, 0.1);
			DMibAssertFalse(bool(Result));
			DMibExpectTrue(fIsTimeout(Result));
			DMibExpect(nConnections, ==, umint(2));
		}

		{
			DMibTestPath("Turned off");
			umint nConnections = 0;
			CStr QueuedError;
			auto Result = co_await fConnect(10, 0.0, nConnections, QueuedError);
			DMibAssertFalse(bool(Result));
			DMibExpectTrue(fIsTimeout(Result));
			DMibExpect(nConnections, ==, umint(1));
		}

		co_return {};
	};

	DMibTestSuite("Postgres client destroyed while it connects") -> NConcurrency::TCFuture<void>
	{
		TCActor<NNetwork::CAsyncSocketServerActor> Server = fg_ConstructActor<NNetwork::CAsyncSocketServerActor>();
		auto CleanupServer = co_await fg_AsyncDestroy(Server);
		CPostgresClientTestServer FakeServer = co_await fg_StartFakePostgresServer(Server, 0, CStr());

		// Destroy the clients at different moments, from before the first message to after the connection is ready.
		constexpr umint c_nClients = 300;
		umint nConnected = 0;
		umint nFailed = 0;
		for (umint iClient = 0; iClient < c_nClients; ++iClient)
		{
			TCActor<CPostgresClientActor> Client = fg_CreatePostgresClient();
			TCFuture<void> Connect = Client(&CPostgresClientActor::f_Connect, FakeServer.m_Settings);

			NTime::CStopwatch Stopwatch(true);
			while (Stopwatch.f_GetTime() < fp64(iClient % 100) * 0.00002)
			{
				co_await
					(
						g_Dispatch(fg_ConcurrentActor()) / []
						{
						}
					)
				;
			}

			co_await fg_Move(Client).f_Destroy().f_Timeout(gc_Timeout, "Timed out destroying the connecting client");
			auto Result = co_await fg_Move(Connect).f_Timeout(gc_Timeout, "Timed out waiting for the connect to end").f_Wrap();
			if (Result)
				++nConnected;
			else if (Result.f_GetExceptionStr() != "Timed out waiting for the connect to end")
				++nFailed;
		}
		DMibExpect(nConnected + nFailed, ==, c_nClients);

		co_return {};
	};

	DMibTestSuite("Postgres client actor integration no TLS") -> NConcurrency::TCFuture<void>
	{
		co_await fg_RunPostgresIntegrationSuite({.m_TestPath = "connects without TLS", .m_DirectoryName = "PostgresClient_NoTLS", .m_bTLS = false});

		co_return {};
	};

	DMibTestSuite("Postgres client actor integration TLS") -> NConcurrency::TCFuture<void>
	{
		co_await fg_RunPostgresIntegrationSuite({.m_TestPath = "connects with TLS", .m_DirectoryName = "PostgresClient_TLS", .m_bTLS = true});

		co_return {};
	};

	DMibTestSuite("Postgres client actor SASLprep") -> NConcurrency::TCFuture<void>
	{
		co_await fg_RunPostgresSASLprepScenario();

		co_return {};
	};

	DMibTestSuite("Postgres client actor integration TLS client certificate") -> NConcurrency::TCFuture<void>
	{
		co_await fg_RunPostgresIntegrationSuite
			(
				{
					.m_TestPath = "connects with TLS client certificate"
					, .m_DirectoryName = "PostgresClient_TLSClientCertificate"
					, .m_bTLS = true
					, .m_bClientCertificate = true
				}
			)
		;

		co_return {};
	};
}

DMibTestRegister(CPostgresClient_Tests, Malterlib::SQL);
