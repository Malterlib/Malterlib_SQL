// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresClient_Protocol_Internal.h"

namespace NMib::NSQL
{
	// The signed 32-bit wire length includes its own field. The bound also leaves room for the type byte when umint is 32 bits.
	NException::CExceptionPointer fg_PostgresCheckBackendMessageLength(uint32 _Length)
	{
		if (_Length < 4 || _Length > uint32(TCLimitsInt<int32>::mc_Max))
			return DMibErrorDatabaseInstance("PostgreSQL backend message has invalid length");

		return {};
	}

	NConcurrency::TCWrapped<CPostgresBackendMessage> fg_PostgresReadBackendMessage(NContainer::CIOByteVector _Message)
	{
		if (_Message.f_GetLen() < 5)
			return DMibErrorDatabaseInstance("PostgreSQL backend message is too short");

		uint8 const *pData = _Message.f_GetArray();
		uint8 Type = pData[0];
		uint32 Length = (uint32(pData[1]) << 24) | (uint32(pData[2]) << 16) | (uint32(pData[3]) << 8) | uint32(pData[4]);
		if (auto pException = fg_PostgresCheckBackendMessageLength(Length))
			return fg_Move(pException);

		if (Length + 1 != _Message.f_GetLen())
			return DMibErrorDatabaseInstance("PostgreSQL backend message length does not match frame size");

		CPostgresBackendMessage Result;
		Result.m_Type = Type;
		Result.m_Payload.f_Reserve(Length - 4);
		Result.m_Payload.f_InsertLast(pData + 5, Length - 4);

		return Result;
	}

	NConcurrency::TCWrapped<CPostgresAuthenticationRequest> fg_PostgresDecodeAuthenticationRequest(CPostgresReadStream &_Stream)
	{
		if (_Stream.f_GetLength() < 4)
			return DMibErrorDatabaseInstance("PostgreSQL authentication request is too short");

		uint32 AuthType;
		_Stream >> AuthType;

		CPostgresAuthenticationRequest Request;
		Request.m_Type = EPostgresAuthenticationRequestType(AuthType);

		if (Request.m_Type == EPostgresAuthenticationRequestType::mc_SASL)
		{
			while (!_Stream.f_IsAtEndOfStream())
			{
				NConcurrency::TCWrapped<NStr::CStr> MechanismResult = fg_PostgresReadCString(_Stream);
				if (!MechanismResult)
					return fg_Move(MechanismResult).f_GetException();
				NStr::CStr Mechanism = MechanismResult.f_Move();
				if (Mechanism.f_IsEmpty())
					break;
				Request.m_SASLMechanisms.f_InsertLast(fg_Move(Mechanism));
			}
		}
		else if (Request.m_Type == EPostgresAuthenticationRequestType::mc_SASLContinue || Request.m_Type == EPostgresAuthenticationRequestType::mc_SASLFinal)
			Request.m_SASLData = fg_PostgresReadBytes(_Stream, fg_PostgresRemaining(_Stream));

		return Request;
	}

	NConcurrency::TCWrapped<CPostgresParameterStatus> fg_PostgresDecodeParameterStatus(CPostgresReadStream &_Stream)
	{
		CPostgresParameterStatus Status;

		NConcurrency::TCWrapped<NStr::CStr> Name = fg_PostgresReadCString(_Stream);

		if (!Name)
			return fg_Move(Name).f_GetException();

		NConcurrency::TCWrapped<NStr::CStr> Value = fg_PostgresReadCString(_Stream);

		if (!Value)
			return fg_Move(Value).f_GetException();

		Status.m_Name = Name.f_Move();
		Status.m_Value = Value.f_Move();

		return Status;
	}

	NConcurrency::TCWrapped<CPostgresBackendKeyData> fg_PostgresDecodeBackendKeyData(CPostgresReadStream &_Stream)
	{
		if (_Stream.f_GetLength() != 8)
			return DMibErrorDatabaseInstance("PostgreSQL backend key data has unexpected length");

		CPostgresBackendKeyData KeyData;
		_Stream >> KeyData.m_ProcessID >> KeyData.m_SecretKey;

		return KeyData;
	}

	NConcurrency::TCWrapped<EPostgresReadyForQueryStatus> fg_PostgresDecodeReadyForQuery(CPostgresReadStream &_Stream)
	{
		if (_Stream.f_GetLength() != 1)
			return DMibErrorDatabaseInstance("PostgreSQL ReadyForQuery has unexpected length");

		uint8 Status;
		_Stream >> Status;

		return EPostgresReadyForQueryStatus(Status);
	}

	NConcurrency::TCWrapped<CPostgresCommandComplete> fg_PostgresDecodeCommandComplete(CPostgresReadStream &_Stream)
	{
		NConcurrency::TCWrapped<NStr::CStr> Tag = fg_PostgresReadCString(_Stream);
		if (!Tag)
			return fg_Move(Tag).f_GetException();

		return CPostgresCommandComplete{.m_Tag = Tag.f_Move()};
	}

	NConcurrency::TCWrapped<void> fg_PostgresDecodeParseComplete(CPostgresReadStream &_Stream)
	{
		if (!_Stream.f_IsAtEndOfStream())
			return DMibErrorDatabaseInstance("PostgreSQL ParseComplete has unexpected payload");

		return {};
	}

	NConcurrency::TCWrapped<void> fg_PostgresDecodeBindComplete(CPostgresReadStream &_Stream)
	{
		if (!_Stream.f_IsAtEndOfStream())
			return DMibErrorDatabaseInstance("PostgreSQL BindComplete has unexpected payload");

		return {};
	}

	NConcurrency::TCWrapped<void> fg_PostgresDecodeCloseComplete(CPostgresReadStream &_Stream)
	{
		if (!_Stream.f_IsAtEndOfStream())
			return DMibErrorDatabaseInstance("PostgreSQL CloseComplete has unexpected payload");

		return {};
	}

	NConcurrency::TCWrapped<void> fg_PostgresDecodeNoData(CPostgresReadStream &_Stream)
	{
		if (!_Stream.f_IsAtEndOfStream())
			return DMibErrorDatabaseInstance("PostgreSQL NoData has unexpected payload");

		return {};
	}

	NConcurrency::TCWrapped<NContainer::TCVector<uint32>> fg_PostgresDecodeParameterDescription(CPostgresReadStream &_Stream)
	{
		if (_Stream.f_GetLength() < 2)
			return DMibErrorDatabaseInstance("PostgreSQL ParameterDescription is too short");

		uint16 nParameters;
		_Stream >> nParameters;
		if (fg_PostgresRemaining(_Stream) != umint(nParameters) * 4)
			return DMibErrorDatabaseInstance("PostgreSQL ParameterDescription has unexpected length");

		NContainer::TCVector<uint32> ParameterTypeOIDs;
		ParameterTypeOIDs.f_SetLen(nParameters);
		for (uint32 &TypeOID : ParameterTypeOIDs)
			_Stream >> TypeOID;

		return ParameterTypeOIDs;
	}

	// PostgreSQL interprets the bytes as the prepared parameter type. A different type of the same width can silently change the value.
	bool fg_PostgresParameterAcceptsValue(uint32 _ParameterTypeOID, CPostgresValue const &_Value)
	{
		constexpr uint32 c_NameTypeOID = 19;
		constexpr uint32 c_CharacterTypeOID = 1042;

		switch (_Value.f_GetTypeID())
		{
		case EPostgresValueType::mc_Null: return true;
		case EPostgresValueType::mc_Unrecognized: return _Value.f_GetAsType<CPostgresUnrecognizedValue>().m_TypeOID == _ParameterTypeOID;
		case EPostgresValueType::mc_Text:
			// These character types and json use the same binary representation as text.
			return _ParameterTypeOID == uint32(EPostgresValueType::mc_Text)
				|| _ParameterTypeOID == uint32(EPostgresValueType::mc_Varchar)
				|| _ParameterTypeOID == uint32(EPostgresValueType::mc_Json)
				|| _ParameterTypeOID == c_CharacterTypeOID
				|| _ParameterTypeOID == c_NameTypeOID
			;
		default: return uint32(_Value.f_GetTypeID()) == _ParameterTypeOID;
		}
	}

	auto fg_PostgresCheckParameterTypes(NStr::CStr const &_StatementName, NContainer::TCVector<uint32> const &_ParameterTypeOIDs, NContainer::TCVector<CPostgresValue> const &_Parameters)
		-> NException::CExceptionPointer
	{
		using namespace NStr;

		// The server rejects a Bind with the wrong parameter count.
		umint nParameters = fg_Min(_ParameterTypeOIDs.f_GetLen(), _Parameters.f_GetLen());
		for (umint iParameter = 0; iParameter < nParameters; ++iParameter)
		{
			if (fg_PostgresParameterAcceptsValue(_ParameterTypeOIDs[iParameter], _Parameters[iParameter]))
				continue;

			return DMibErrorDatabaseInstance
				(
					"PostgreSQL statement '{}' expects type OID {} for parameter ${} but the supplied value has type OID {}"_f
					<< _StatementName
					<< _ParameterTypeOIDs[iParameter]
					<< iParameter + 1
					<< fg_PostgresGetParameterTypeOID(_Parameters[iParameter])
				)
			;
		}

		return {};
	}

	NConcurrency::TCWrapped<CPostgresErrorResponse> fg_PostgresDecodeErrorResponse(CPostgresReadStream &_Stream)
	{
		CPostgresErrorResponse Error;
		while (!_Stream.f_IsAtEndOfStream())
		{
			uint8 FieldType;
			_Stream >> FieldType;
			if (FieldType == 0)
				break;
			NConcurrency::TCWrapped<NStr::CStr> ValueResult = fg_PostgresReadCString(_Stream);
			if (!ValueResult)
				return fg_Move(ValueResult).f_GetException();
			NStr::CStr Value = ValueResult.f_Move();
			switch (FieldType)
			{
			case 'S': Error.m_Severity = fg_Move(Value); break;
			case 'C': Error.m_Code = fg_Move(Value); break;
			case 'M': Error.m_Message = fg_Move(Value); break;
			case 'D': Error.m_Detail = fg_Move(Value); break;
			case 'H': Error.m_Hint = fg_Move(Value); break;
			}
		}

		return Error;
	}

	NConcurrency::TCWrapped<CPostgresRowDescription> fg_PostgresDecodeRowDescription(CPostgresReadStream &_Stream)
	{
		if (_Stream.f_GetLength() < 2)
			return DMibErrorDatabaseInstance("PostgreSQL RowDescription is too short");

		CPostgresRowDescription Description;
		uint16 nFields;
		_Stream >> nFields;
		for (uint16 iField = 0; iField < nFields; ++iField)
		{
			CPostgresFieldDescription &Field = Description.m_Fields.f_InsertLast();
			NConcurrency::TCWrapped<NStr::CStr> Name = fg_PostgresReadCString(_Stream);
			if (!Name)
				return fg_Move(Name).f_GetException();

			Field.m_Name = Name.f_Move();

			if (fg_PostgresRemaining(_Stream) < 18)
				return DMibErrorDatabaseInstance("PostgreSQL RowDescription field is truncated");

			_Stream >> Field.m_TableOID;
			_Stream >> Field.m_ColumnAttributeNumber;
			_Stream >> Field.m_TypeOID;
			_Stream >> Field.m_TypeSize;
			_Stream >> Field.m_TypeModifier;
			_Stream >> Field.m_Format;
		}

		return Description;
	}

	NConcurrency::TCWrapped<CPostgresDataRow> fg_PostgresDecodeDataRow(CPostgresReadStream &_Stream, CPostgresRowDescription const &_Description)
	{
		if (_Stream.f_GetLength() < 2)
			return DMibErrorDatabaseInstance("PostgreSQL DataRow is too short");

		CPostgresDataRow Row;
		uint16 nColumns;
		_Stream >> nColumns;
		if (nColumns != _Description.m_Fields.f_GetLen())
			return DMibErrorDatabaseInstance("PostgreSQL DataRow column count does not match RowDescription");

		for (uint16 iColumn = 0; iColumn < nColumns; ++iColumn)
		{
			if (fg_PostgresRemaining(_Stream) < 4)
				return DMibErrorDatabaseInstance("PostgreSQL DataRow column length is truncated");

			uint32 Length;
			_Stream >> Length;
			if (Length == 0xffffffff)
			{
				Row.m_Values.f_InsertLast(CPostgresValue());
				continue;
			}

			if (fg_PostgresRemaining(_Stream) < Length)
				return DMibErrorDatabaseInstance("PostgreSQL DataRow column value is truncated");

			NConcurrency::TCWrapped<CPostgresValue> Value = fg_PostgresReadValue(_Stream, _Description.m_Fields[iColumn], Length);
			if (!Value)
				return fg_Move(Value).f_GetException();
			Row.m_Values.f_InsertLast(Value.f_Move());
		}

		return Row;
	}

	NConcurrency::TCWrapped<CPostgresAuthenticationRequest> fg_PostgresDecodeAuthenticationRequest(CPostgresBackendMessage _Message)
	{
		if (_Message.m_Type != 'R')
			return DMibErrorDatabaseInstance("PostgreSQL message is not an authentication request");

		NContainer::CPagedByteVector Buffer;
		if (!_Message.m_Payload.f_IsEmpty())
			Buffer.f_InsertBack(_Message.m_Payload.f_GetArray(), _Message.m_Payload.f_GetLen());
		CPostgresReadStream Stream;
		Stream.f_OpenRead(Buffer);

		return fg_PostgresDecodeAuthenticationRequest(Stream);
	}

	NConcurrency::TCWrapped<CPostgresParameterStatus> fg_PostgresDecodeParameterStatus(CPostgresBackendMessage _Message)
	{
		if (_Message.m_Type != 'S')
			return DMibErrorDatabaseInstance("PostgreSQL message is not a parameter status");

		NContainer::CPagedByteVector Buffer;
		if (!_Message.m_Payload.f_IsEmpty())
			Buffer.f_InsertBack(_Message.m_Payload.f_GetArray(), _Message.m_Payload.f_GetLen());
		CPostgresReadStream Stream;
		Stream.f_OpenRead(Buffer);

		return fg_PostgresDecodeParameterStatus(Stream);
	}

	NConcurrency::TCWrapped<CPostgresBackendKeyData> fg_PostgresDecodeBackendKeyData(CPostgresBackendMessage _Message)
	{
		if (_Message.m_Type != 'K')
			return DMibErrorDatabaseInstance("PostgreSQL message is not backend key data");

		NContainer::CPagedByteVector Buffer;
		if (!_Message.m_Payload.f_IsEmpty())
			Buffer.f_InsertBack(_Message.m_Payload.f_GetArray(), _Message.m_Payload.f_GetLen());
		CPostgresReadStream Stream;
		Stream.f_OpenRead(Buffer);

		return fg_PostgresDecodeBackendKeyData(Stream);
	}

	NConcurrency::TCWrapped<EPostgresReadyForQueryStatus> fg_PostgresDecodeReadyForQuery(CPostgresBackendMessage _Message)
	{
		if (_Message.m_Type != 'Z')
			return DMibErrorDatabaseInstance("PostgreSQL message is not ReadyForQuery");

		NContainer::CPagedByteVector Buffer;
		if (!_Message.m_Payload.f_IsEmpty())
			Buffer.f_InsertBack(_Message.m_Payload.f_GetArray(), _Message.m_Payload.f_GetLen());
		CPostgresReadStream Stream;
		Stream.f_OpenRead(Buffer);

		return fg_PostgresDecodeReadyForQuery(Stream);
	}

	NConcurrency::TCWrapped<CPostgresCommandComplete> fg_PostgresDecodeCommandComplete(CPostgresBackendMessage _Message)
	{
		if (_Message.m_Type != 'C')
			return DMibErrorDatabaseInstance("PostgreSQL message is not CommandComplete");

		NContainer::CPagedByteVector Buffer;
		if (!_Message.m_Payload.f_IsEmpty())
			Buffer.f_InsertBack(_Message.m_Payload.f_GetArray(), _Message.m_Payload.f_GetLen());
		CPostgresReadStream Stream;
		Stream.f_OpenRead(Buffer);

		return fg_PostgresDecodeCommandComplete(Stream);
	}

	NConcurrency::TCWrapped<void> fg_PostgresDecodeParseComplete(CPostgresBackendMessage _Message)
	{
		if (_Message.m_Type != '1')
			return DMibErrorDatabaseInstance("PostgreSQL message is not ParseComplete");

		NContainer::CPagedByteVector Buffer;
		if (!_Message.m_Payload.f_IsEmpty())
			Buffer.f_InsertBack(_Message.m_Payload.f_GetArray(), _Message.m_Payload.f_GetLen());
		CPostgresReadStream Stream;
		Stream.f_OpenRead(Buffer);

		return fg_PostgresDecodeParseComplete(Stream);
	}

	NConcurrency::TCWrapped<void> fg_PostgresDecodeBindComplete(CPostgresBackendMessage _Message)
	{
		if (_Message.m_Type != '2')
			return DMibErrorDatabaseInstance("PostgreSQL message is not BindComplete");

		NContainer::CPagedByteVector Buffer;
		if (!_Message.m_Payload.f_IsEmpty())
			Buffer.f_InsertBack(_Message.m_Payload.f_GetArray(), _Message.m_Payload.f_GetLen());
		CPostgresReadStream Stream;
		Stream.f_OpenRead(Buffer);

		return fg_PostgresDecodeBindComplete(Stream);
	}

	NConcurrency::TCWrapped<void> fg_PostgresDecodeCloseComplete(CPostgresBackendMessage _Message)
	{
		if (_Message.m_Type != '3')
			return DMibErrorDatabaseInstance("PostgreSQL message is not CloseComplete");

		NContainer::CPagedByteVector Buffer;
		if (!_Message.m_Payload.f_IsEmpty())
			Buffer.f_InsertBack(_Message.m_Payload.f_GetArray(), _Message.m_Payload.f_GetLen());
		CPostgresReadStream Stream;
		Stream.f_OpenRead(Buffer);

		return fg_PostgresDecodeCloseComplete(Stream);
	}

	NConcurrency::TCWrapped<void> fg_PostgresDecodeNoData(CPostgresBackendMessage _Message)
	{
		if (_Message.m_Type != 'n')
			return DMibErrorDatabaseInstance("PostgreSQL message is not NoData");

		NContainer::CPagedByteVector Buffer;
		if (!_Message.m_Payload.f_IsEmpty())
			Buffer.f_InsertBack(_Message.m_Payload.f_GetArray(), _Message.m_Payload.f_GetLen());
		CPostgresReadStream Stream;
		Stream.f_OpenRead(Buffer);

		return fg_PostgresDecodeNoData(Stream);
	}

	NConcurrency::TCWrapped<CPostgresErrorResponse> fg_PostgresDecodeErrorResponse(CPostgresBackendMessage _Message)
	{
		if (_Message.m_Type != 'E' && _Message.m_Type != 'N')
			return DMibErrorDatabaseInstance("PostgreSQL message is not ErrorResponse or NoticeResponse");

		NContainer::CPagedByteVector Buffer;
		if (!_Message.m_Payload.f_IsEmpty())
			Buffer.f_InsertBack(_Message.m_Payload.f_GetArray(), _Message.m_Payload.f_GetLen());
		CPostgresReadStream Stream;
		Stream.f_OpenRead(Buffer);

		return fg_PostgresDecodeErrorResponse(Stream);
	}

	NConcurrency::TCWrapped<CPostgresRowDescription> fg_PostgresDecodeRowDescription(CPostgresBackendMessage _Message)
	{
		if (_Message.m_Type != 'T')
			return DMibErrorDatabaseInstance("PostgreSQL message is not RowDescription");

		NContainer::CPagedByteVector Buffer;
		if (!_Message.m_Payload.f_IsEmpty())
			Buffer.f_InsertBack(_Message.m_Payload.f_GetArray(), _Message.m_Payload.f_GetLen());
		CPostgresReadStream Stream;
		Stream.f_OpenRead(Buffer);

		return fg_PostgresDecodeRowDescription(Stream);
	}

	NConcurrency::TCWrapped<CPostgresDataRow> fg_PostgresDecodeDataRow(CPostgresBackendMessage _Message, CPostgresRowDescription _Description)
	{
		if (_Message.m_Type != 'D')
			return DMibErrorDatabaseInstance("PostgreSQL message is not DataRow");

		NContainer::CPagedByteVector Buffer;
		if (!_Message.m_Payload.f_IsEmpty())
			Buffer.f_InsertBack(_Message.m_Payload.f_GetArray(), _Message.m_Payload.f_GetLen());
		CPostgresReadStream Stream;
		Stream.f_OpenRead(Buffer);

		return fg_PostgresDecodeDataRow(Stream, _Description);
	}
}
