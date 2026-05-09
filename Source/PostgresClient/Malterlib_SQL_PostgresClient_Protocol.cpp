// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresClient_Protocol_Internal.h"

namespace NMib::NSQL
{
	CSqlErrorData fg_PostgresSqlErrorData(CPostgresErrorResponse const &_Error)
	{
		ESqlErrorCategory Category = ESqlErrorCategory::mc_Generic;
		ESqlErrorRetryClass RetryClass = ESqlErrorRetryClass::mc_Permanent;

		if (_Error.m_Code == "23505")
			Category = ESqlErrorCategory::mc_DuplicateKey;
		else if (_Error.m_Code == "23503")
			Category = ESqlErrorCategory::mc_ForeignKeyViolation;
		else if (_Error.m_Code.f_StartsWith("23"))
			Category = ESqlErrorCategory::mc_ConstraintViolation;
		// A single-row RETURNING mutation can raise a cardinality violation when several rows match.
		else if (_Error.m_Code == "21000")
			Category = ESqlErrorCategory::mc_TooManyRows;
		else if (_Error.m_Code == "40P01")
		{
			Category = ESqlErrorCategory::mc_Deadlock;
			RetryClass = ESqlErrorRetryClass::mc_RetryTransaction;
		}
		else if (_Error.m_Code == "40001")
		{
			Category = ESqlErrorCategory::mc_SerializationFailure;
			RetryClass = ESqlErrorRetryClass::mc_RetryTransaction;
		}
		// SQLSTATEs 57P01 through 57P03 indicate administrative shutdown, crash shutdown or refusal of new connections.
		else if (_Error.m_Code.f_StartsWith("08") || _Error.m_Code == "57P01" || _Error.m_Code == "57P02" || _Error.m_Code == "57P03")
		{
			Category = ESqlErrorCategory::mc_ConnectionLoss;
			RetryClass = ESqlErrorRetryClass::mc_RetryConnection;
		}

		return fg_SqlErrorData(Category, RetryClass, "postgres", fg_TempCopy(_Error.m_Code), fg_TempCopy(_Error.m_Message), fg_TempCopy(_Error.m_Detail), fg_TempCopy(_Error.m_Hint));
	}

	CExceptionSql fg_PostgresSqlError(NStr::CStr const &_Message, CPostgresErrorResponse const &_Error)
	{
		return DMibErrorSqlInstance(_Message, fg_PostgresSqlErrorData(_Error));
	}

	umint fg_PostgresRemaining(CPostgresReadStream const &_Stream)
	{
		return umint(_Stream.f_GetLength() - _Stream.f_GetPosition());
	}

	void fg_PostgresWriteCString(CPostgresWriteStream &_Stream, NStr::CStr const &_Value)
	{
		_Stream.f_FeedBytes(_Value.f_GetStr(), _Value.f_GetLen());
		_Stream << uint8(0);
	}

	void fg_PostgresWriteStringBytes(CPostgresWriteStream &_Stream, NStr::CStr const &_Value)
	{
		_Stream.f_FeedBytes(_Value.f_GetStr(), _Value.f_GetLen());
	}

	void fg_PostgresWriteBytes(CPostgresWriteStream &_Stream, NContainer::CIOByteVector const &_Bytes)
	{
		_Stream.f_FeedBytes(_Bytes.f_GetArray(), _Bytes.f_GetLen());
	}

	void fg_PostgresBackfillInt32(CPostgresWriteStream &_Stream, NStream::CFilePos _Position, uint32 _Value)
	{
		NStream::CFilePos CurrentPosition = _Stream.f_GetPosition();
		_Stream.f_SetPosition(_Position);
		_Stream << _Value;
		_Stream.f_SetPosition(CurrentPosition);
	}

	void fg_PostgresBackfillMessageLength(CPostgresWriteStream &_Stream, NStream::CFilePos _LengthPosition)
	{
		fg_PostgresBackfillInt32(_Stream, _LengthPosition, uint32(_Stream.f_GetLength() - _LengthPosition));
	}

	NStream::CFilePos fg_PostgresBeginFrontendMessage(CPostgresWriteStream &_Stream, uint8 _Type)
	{
		_Stream << _Type;
		NStream::CFilePos LengthPosition = _Stream.f_GetPosition();
		_Stream << uint32(0);

		return LengthPosition;
	}

	void fg_PostgresFinishFrontendMessage(CPostgresWriteStream &_Stream, NStream::CFilePos _LengthPosition)
	{
		fg_PostgresBackfillMessageLength(_Stream, _LengthPosition);
	}

	// The server closes the connection if Parse or Bind exceeds PQ_LARGE_MESSAGE_LIMIT (MaxAllocSize - 1), including the length field.
	constexpr uint64 gc_PostgresMaxFrontendMessageLength = 0x3ffffffe;

	NException::CExceptionPointer fg_PostgresFinishCallerSizedFrontendMessage(CPostgresWriteStream &_Stream, NStream::CFilePos _LengthPosition)
	{
		if (uint64(_Stream.f_GetLength() - _LengthPosition) > gc_PostgresMaxFrontendMessageLength)
			return DMibErrorDatabaseInstance("PostgreSQL message is larger than the server accepts");

		fg_PostgresFinishFrontendMessage(_Stream, _LengthPosition);

		return {};
	}

	void fg_PostgresWriteSSLRequest(CPostgresWriteStream &_Stream)
	{
		_Stream << uint32(8);
		_Stream << uint32(80877103);
	}

	NContainer::CIOByteVector fg_PostgresBuildSSLRequest()
	{
		CPostgresWriteStream Message;
		fg_PostgresWriteSSLRequest(Message);

		return Message.f_MoveVector();
	}

	void fg_PostgresWriteStartupMessage(CPostgresWriteStream &_Stream, CPostgresConnectionSettings const &_Settings)
	{
		constexpr uint32 c_ProtocolVersion3_0 = 3u << 16;

		NStream::CFilePos LengthPosition = _Stream.f_GetPosition();
		_Stream << uint32(0);
		_Stream << c_ProtocolVersion3_0;
		fg_PostgresWriteCString(_Stream, "user");
		fg_PostgresWriteCString(_Stream, _Settings.m_User);
		fg_PostgresWriteCString(_Stream, "database");
		fg_PostgresWriteCString(_Stream, _Settings.m_Database);
		fg_PostgresWriteCString(_Stream, "application_name");
		fg_PostgresWriteCString(_Stream, _Settings.m_ApplicationName);
		fg_PostgresWriteCString(_Stream, "client_encoding");
		fg_PostgresWriteCString(_Stream, "UTF8");
		// Generated SQL escapes single quotes by doubling them and relies on standard_conforming_strings to preserve backslashes.
		fg_PostgresWriteCString(_Stream, "standard_conforming_strings");
		fg_PostgresWriteCString(_Stream, "on");
		_Stream << uint8(0);
		fg_PostgresBackfillMessageLength(_Stream, LengthPosition);
	}

	NContainer::CIOByteVector fg_PostgresBuildStartupMessage(CPostgresConnectionSettings const &_Settings)
	{
		CPostgresWriteStream Message;
		fg_PostgresWriteStartupMessage(Message, _Settings);

		return Message.f_MoveVector();
	}

	void fg_PostgresWriteFrontendMessage(CPostgresWriteStream &_Stream, uint8 _Type, NContainer::CIOByteVector const &_Payload)
	{
		NStream::CFilePos LengthPosition = fg_PostgresBeginFrontendMessage(_Stream, _Type);
		fg_PostgresWriteBytes(_Stream, _Payload);
		fg_PostgresFinishFrontendMessage(_Stream, LengthPosition);
	}

	NContainer::CIOByteVector fg_PostgresBuildFrontendMessage(uint8 _Type, NContainer::CIOByteVector const &_Payload)
	{
		CPostgresWriteStream Message;
		fg_PostgresWriteFrontendMessage(Message, _Type, _Payload);

		return Message.f_MoveVector();
	}

	uint32 fg_PostgresGetValueTypeOID(EPostgresValueType _Type)
	{
		if (_Type == EPostgresValueType::mc_Unrecognized)
			return 0;

		return uint32(_Type);
	}

	NContainer::TCVector<uint32> fg_PostgresBuildParameterTypeOIDs(NContainer::TCVector<CPostgresValue> const &_Parameters)
	{
		NContainer::TCVector<uint32> ParameterTypeOIDs;
		for (auto const &Parameter : _Parameters)
			ParameterTypeOIDs.f_InsertLast(fg_PostgresGetParameterTypeOID(Parameter));

		return ParameterTypeOIDs;
	}

	void fg_PostgresWriteSASLInitialResponse(CPostgresWriteStream &_Stream, NStr::CStr const &_Mechanism, NStr::CStr const &_InitialResponse)
	{
		NStream::CFilePos LengthPosition = fg_PostgresBeginFrontendMessage(_Stream, 'p');
		fg_PostgresWriteCString(_Stream, _Mechanism);
		_Stream << uint32(_InitialResponse.f_GetLen());
		fg_PostgresWriteStringBytes(_Stream, _InitialResponse);
		fg_PostgresFinishFrontendMessage(_Stream, LengthPosition);
	}

	NContainer::CIOByteVector fg_PostgresBuildSASLInitialResponse(NStr::CStr const &_Mechanism, NStr::CStr const &_InitialResponse)
	{
		CPostgresWriteStream Message;
		fg_PostgresWriteSASLInitialResponse(Message, _Mechanism, _InitialResponse);

		return Message.f_MoveVector();
	}

	void fg_PostgresWriteSASLResponse(CPostgresWriteStream &_Stream, NStr::CStr const &_Response)
	{
		NStream::CFilePos LengthPosition = fg_PostgresBeginFrontendMessage(_Stream, 'p');
		fg_PostgresWriteStringBytes(_Stream, _Response);
		fg_PostgresFinishFrontendMessage(_Stream, LengthPosition);
	}

	NContainer::CIOByteVector fg_PostgresBuildSASLResponse(NStr::CStr const &_Response)
	{
		CPostgresWriteStream Message;
		fg_PostgresWriteSASLResponse(Message, _Response);

		return Message.f_MoveVector();
	}

	auto fg_PostgresWriteParse(CPostgresWriteStream &_Stream, NStr::CStr const &_StatementName, NStr::CStr const &_Sql, NContainer::TCVector<uint32> const &_ParameterTypeOIDs)
		-> NConcurrency::TCWrapped<void>
	{
		// The wire format stores the parameter type count in 16 bits.
		if (_ParameterTypeOIDs.f_GetLen() > TCLimitsInt<uint16>::mc_Max)
			return DMibErrorDatabaseInstance("PostgreSQL statements can have at most 65535 parameters");

		NStream::CFilePos LengthPosition = fg_PostgresBeginFrontendMessage(_Stream, 'P');
		fg_PostgresWriteCString(_Stream, _StatementName);
		fg_PostgresWriteCString(_Stream, _Sql);
		_Stream << uint16(_ParameterTypeOIDs.f_GetLen());
		for (uint32 OID : _ParameterTypeOIDs)
			_Stream << OID;
		if (auto pException = fg_PostgresFinishCallerSizedFrontendMessage(_Stream, LengthPosition))
			return pException;

		return {};
	}

	auto fg_PostgresBuildParse(NStr::CStr const &_StatementName, NStr::CStr const &_Sql, NContainer::TCVector<uint32> const &_ParameterTypeOIDs)
		-> NConcurrency::TCWrapped<NContainer::CIOByteVector>
	{
		CPostgresWriteStream Message;
		auto Result = fg_PostgresWriteParse(Message, _StatementName, _Sql, _ParameterTypeOIDs);
		if (!Result)
			return fg_Move(Result).f_GetException();

		return Message.f_MoveVector();
	}

	auto fg_PostgresWriteBind
		(
			CPostgresWriteStream &_Stream
			, NStr::CStr const &_PortalName
			, NStr::CStr const &_StatementName
			, NContainer::TCVector<CPostgresValue> const &_Parameters
			, NContainer::TCVector<uint16> const &_ResultFormats
		)
		-> NConcurrency::TCWrapped<void>
	{
		// The wire format stores the parameter count in 16 bits.
		if (_Parameters.f_GetLen() > TCLimitsInt<uint16>::mc_Max || _ResultFormats.f_GetLen() > TCLimitsInt<uint16>::mc_Max)
			return DMibErrorDatabaseInstance("PostgreSQL statements can have at most 65535 parameters");

		NStream::CFilePos LengthPosition = fg_PostgresBeginFrontendMessage(_Stream, 'B');
		fg_PostgresWriteCString(_Stream, _PortalName);
		fg_PostgresWriteCString(_Stream, _StatementName);
		_Stream << uint16(_Parameters.f_GetLen());
		for (umint iParameter = 0; iParameter < _Parameters.f_GetLen(); ++iParameter)
			_Stream << uint16(1);
		_Stream << uint16(_Parameters.f_GetLen());
		for (auto const &Parameter : _Parameters)
		{
			auto Result = fg_PostgresWriteParameter(_Stream, Parameter);
			if (!Result)
				return fg_Move(Result);
		}
		_Stream << uint16(_ResultFormats.f_GetLen());
		for (uint16 Format : _ResultFormats)
			_Stream << Format;
		if (auto pException = fg_PostgresFinishCallerSizedFrontendMessage(_Stream, LengthPosition))
			return pException;

		return {};
	}

	auto fg_PostgresBuildBind
		(
			NStr::CStr const &_PortalName
			, NStr::CStr const &_StatementName
			, NContainer::TCVector<CPostgresValue> const &_Parameters
			, NContainer::TCVector<uint16> const &_ResultFormats
		)
		-> NConcurrency::TCWrapped<NContainer::CIOByteVector>
	{
		CPostgresWriteStream Message;
		auto Result = fg_PostgresWriteBind(Message, _PortalName, _StatementName, _Parameters, _ResultFormats);
		if (!Result)
			return fg_Move(Result).f_GetException();

		return Message.f_MoveVector();
	}

	void fg_PostgresWriteDescribe(CPostgresWriteStream &_Stream, EPostgresDescribeTarget _Target, NStr::CStr const &_Name)
	{
		NStream::CFilePos LengthPosition = fg_PostgresBeginFrontendMessage(_Stream, 'D');
		_Stream << (_Target == EPostgresDescribeTarget::mc_Statement ? uint8('S') : uint8('P'));
		fg_PostgresWriteCString(_Stream, _Name);
		fg_PostgresFinishFrontendMessage(_Stream, LengthPosition);
	}

	NContainer::CIOByteVector fg_PostgresBuildDescribe(EPostgresDescribeTarget _Target, NStr::CStr const &_Name)
	{
		CPostgresWriteStream Message;
		fg_PostgresWriteDescribe(Message, _Target, _Name);

		return Message.f_MoveVector();
	}

	void fg_PostgresWriteExecute(CPostgresWriteStream &_Stream, NStr::CStr const &_PortalName, uint32 _MaxRows)
	{
		NStream::CFilePos LengthPosition = fg_PostgresBeginFrontendMessage(_Stream, 'E');
		fg_PostgresWriteCString(_Stream, _PortalName);
		_Stream << _MaxRows;
		fg_PostgresFinishFrontendMessage(_Stream, LengthPosition);
	}

	void fg_PostgresWriteClose(CPostgresWriteStream &_Stream, EPostgresDescribeTarget _Target, NStr::CStr const &_Name)
	{
		NStream::CFilePos LengthPosition = fg_PostgresBeginFrontendMessage(_Stream, 'C');
		_Stream << (_Target == EPostgresDescribeTarget::mc_Statement ? uint8('S') : uint8('P'));
		fg_PostgresWriteCString(_Stream, _Name);
		fg_PostgresFinishFrontendMessage(_Stream, LengthPosition);
	}

	NContainer::CIOByteVector fg_PostgresBuildExecute(NStr::CStr const &_PortalName, uint32 _MaxRows)
	{
		CPostgresWriteStream Message;
		fg_PostgresWriteExecute(Message, _PortalName, _MaxRows);

		return Message.f_MoveVector();
	}

	void fg_PostgresWriteSync(CPostgresWriteStream &_Stream)
	{
		fg_PostgresWriteFrontendMessage(_Stream, 'S', {});
	}

	void fg_PostgresWriteFlush(CPostgresWriteStream &_Stream)
	{
		// Flush lets the client drain a long pipeline without committing its implicit transaction.
		fg_PostgresWriteFrontendMessage(_Stream, 'H', {});
	}

	NContainer::CIOByteVector fg_PostgresBuildSync()
	{
		CPostgresWriteStream Message;
		fg_PostgresWriteSync(Message);

		return Message.f_MoveVector();
	}

	void fg_PostgresWriteTerminate(CPostgresWriteStream &_Stream)
	{
		fg_PostgresWriteFrontendMessage(_Stream, 'X', {});
	}

	NContainer::CIOByteVector fg_PostgresBuildTerminate()
	{
		CPostgresWriteStream Message;
		fg_PostgresWriteTerminate(Message);

		return Message.f_MoveVector();
	}
}
