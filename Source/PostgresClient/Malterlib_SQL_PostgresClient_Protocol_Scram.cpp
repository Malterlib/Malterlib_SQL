// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresClient_Protocol_Internal.h"

#include <Mib/Cryptography/RandomID>
#include <Mib/Cryptography/Scram>
#include <Mib/Encoding/Base64>

namespace NMib::NSQL
{
	NStr::CStr fg_PostgresScramEscapeUser(NStr::CStr const &_User)
	{
		NStr::CStr Escaped;
		for (umint iChar = 0; iChar < _User.f_GetLen(); ++iChar)
		{
			ch8 Character = _User.f_GetStr()[iChar];

			if (Character == ',')
				Escaped += "=2C";
			else if (Character == '=')
				Escaped += "=3D";
			else
				Escaped += NStr::CStr(&Character, 1);
		}

		return Escaped;
	}

	NConcurrency::TCWrapped<NStr::CStr> fg_PostgresScramGetAttribute(NStr::CStr const &_Message, ch8 _Attribute, bool _bRequired)
	{
		umint Offset = 0;
		while (Offset < _Message.f_GetLen())
		{
			umint Start = Offset;
			while (Offset < _Message.f_GetLen() && _Message.f_GetStr()[Offset] != ',')
				++Offset;
			umint End = Offset;
			if (Offset < _Message.f_GetLen())
				++Offset;

			if (End > Start + 2 && _Message.f_GetStr()[Start] == _Attribute && _Message.f_GetStr()[Start + 1] == '=')
				return NStr::CStr(_Message.f_GetStr() + Start + 2, End - Start - 2);
		}

		if (_bRequired)
			return DMibErrorDatabaseInstance("PostgreSQL SCRAM message is missing required attribute");

		return NStr::CStr();
	}

	constexpr uint32 gc_PostgresScramMaxIterations = 1000000;

	NConcurrency::TCWrapped<uint32> fg_PostgresScramParseIterations(NStr::CStr const &_Value)
	{
		uint32 Iterations = 0;
		for (umint iChar = 0; iChar < _Value.f_GetLen(); ++iChar)
		{
			ch8 Character = _Value.f_GetStr()[iChar];

			if (Character < '0' || Character > '9')
				return DMibErrorDatabaseInstance("PostgreSQL SCRAM iteration count is invalid");

			Iterations = Iterations * 10 + uint32(Character - '0');

			// The iteration limit bounds the CPU work a server can demand for SCRAM key derivation.
			if (Iterations > gc_PostgresScramMaxIterations)
				return DMibErrorDatabaseInstance("PostgreSQL SCRAM iteration count exceeds the client's limit");
		}

		if (Iterations == 0)
			return DMibErrorDatabaseInstance("PostgreSQL SCRAM iteration count is invalid");

		return Iterations;
	}

	NContainer::CByteVector fg_PostgresByteVectorFromDigest(NCryptography::CHashDigest_SHA256 const &_Digest)
	{
		CPostgresWriteStream Stream;
		Stream.f_FeedBytes(_Digest.f_GetData(), _Digest.mc_Size);

		return Stream.f_MoveVector();
	}

	CPostgresScramClientFirstMessage fg_PostgresScramBuildClientFirstMessage(NStr::CStr const &_User, NStr::CStr &&_ClientNonce, NStr::CStr const &_GS2Header)
	{
		if (_ClientNonce.f_IsEmpty())
			_ClientNonce = NCryptography::fg_HighEntropyRandomID(24);

		CPostgresScramClientFirstMessage Message;
		Message.m_ClientNonce = fg_Move(_ClientNonce);
		Message.m_GS2Header = _GS2Header;
		Message.m_BareMessage = "n=";
		Message.m_BareMessage += fg_PostgresScramEscapeUser(_User);
		Message.m_BareMessage += ",r=";
		Message.m_BareMessage += Message.m_ClientNonce;
		Message.m_Message = Message.m_GS2Header;
		Message.m_Message += Message.m_BareMessage;

		return Message;
	}

	NConcurrency::TCWrapped<CPostgresScramServerFirstMessage> fg_PostgresScramParseServerFirstMessage(NStr::CStr const &_Message, NStr::CStr const &_ClientNonce)
	{
		CPostgresScramServerFirstMessage Message;
		Message.m_Message = _Message;
		auto WrappedNonce = fg_PostgresScramGetAttribute(_Message, 'r', true);
		if (!WrappedNonce)
			return fg_Move(WrappedNonce).f_GetException();

		Message.m_Nonce = fg_Move(*WrappedNonce);
		if (!Message.m_Nonce.f_StartsWith(_ClientNonce))
			return DMibErrorDatabaseInstance("PostgreSQL SCRAM server nonce does not include the client nonce");

		auto WrappedSalt = fg_PostgresScramGetAttribute(_Message, 's', true);
		if (!WrappedSalt)
			return fg_Move(WrappedSalt).f_GetException();

		NEncoding::fg_Base64Decode(*WrappedSalt, Message.m_Salt);

		auto WrappedIterationsAttr = fg_PostgresScramGetAttribute(_Message, 'i', true);
		if (!WrappedIterationsAttr)
			return fg_Move(WrappedIterationsAttr).f_GetException();

		auto WrappedIterations = fg_PostgresScramParseIterations(*WrappedIterationsAttr);
		if (!WrappedIterations)
			return fg_Move(WrappedIterations).f_GetException();

		Message.m_Iterations = *WrappedIterations;

		return Message;
	}

	auto fg_PostgresScramBuildClientFinalMessage
		(
			NStr::CStrSecure const &_Password
			, CPostgresScramClientFirstMessage const &_ClientFirst
			, CPostgresScramServerFirstMessage const &_ServerFirst
			, NContainer::CByteVector const &_ChannelBindingData
		)
		-> CPostgresScramClientFinalMessage
	{
		CPostgresWriteStream ChannelBinding;
		ChannelBinding.f_FeedBytes(_ClientFirst.m_GS2Header.f_GetStr(), _ClientFirst.m_GS2Header.f_GetLen());
		ChannelBinding.f_FeedBytes(_ChannelBindingData.f_GetArray(), _ChannelBindingData.f_GetLen());

		CPostgresScramClientFinalMessage Message;
		Message.m_WithoutProof = "c=";
		Message.m_WithoutProof += NEncoding::fg_Base64Encode(ChannelBinding.f_MoveVector());
		Message.m_WithoutProof += ",r=";
		Message.m_WithoutProof += _ServerFirst.m_Nonce;
		Message.m_AuthMessage = _ClientFirst.m_BareMessage;
		Message.m_AuthMessage += ",";
		Message.m_AuthMessage += _ServerFirst.m_Message;
		Message.m_AuthMessage += ",";
		Message.m_AuthMessage += Message.m_WithoutProof;

		// PostgreSQL derives the verifier using the original password if it contains invalid UTF-8 or SASLprep rejects it.
		NStr::CStrSecure PreparedPassword;
		if (fg_PostgresSASLprep(_Password, PreparedPassword) != EPostgresSASLprepResult::mc_Success)
			PreparedPassword = _Password;

		NCryptography::CScramSHA256Keys Keys = NCryptography::fg_ScramSHA256DeriveKeys(PreparedPassword, _ServerFirst.m_Salt, _ServerFirst.m_Iterations);
		NContainer::CByteVector Proof = NCryptography::fg_ScramSHA256ClientProof(Keys, Message.m_AuthMessage);
		Message.m_ServerSignature = fg_PostgresByteVectorFromDigest(NCryptography::fg_ScramSHA256ServerSignature(Keys, Message.m_AuthMessage));
		Message.m_Message = Message.m_WithoutProof;
		Message.m_Message += ",p=";
		Message.m_Message += NEncoding::fg_Base64Encode(Proof);

		return Message;
	}

	NConcurrency::TCWrapped<CPostgresScramServerFinalMessage> fg_PostgresScramParseServerFinalMessage(NStr::CStr const &_Message)
	{
		CPostgresScramServerFinalMessage Message;
		auto WrappedError = fg_PostgresScramGetAttribute(_Message, 'e', false);
		if (!WrappedError)
			return fg_Move(WrappedError).f_GetException();

		if (!(*WrappedError).f_IsEmpty())
			return DMibErrorDatabaseInstance("PostgreSQL SCRAM server rejected authentication");

		auto WrappedSignature = fg_PostgresScramGetAttribute(_Message, 'v', true);
		if (!WrappedSignature)
			return fg_Move(WrappedSignature).f_GetException();

		NEncoding::fg_Base64Decode(*WrappedSignature, Message.m_ServerSignature);

		return Message;
	}

	bool fg_PostgresScramVerifyServerFinalMessage(CPostgresScramClientFinalMessage const &_ClientFinal, CPostgresScramServerFinalMessage const &_ServerFinal)
	{
		if (_ClientFinal.m_ServerSignature.f_GetLen() != _ServerFinal.m_ServerSignature.f_GetLen())
			return false;

		return NCryptography::fg_CryptographyConstantTimeEquals
			(
				_ClientFinal.m_ServerSignature.f_GetArray()
				, _ServerFinal.m_ServerSignature.f_GetArray()
				, _ClientFinal.m_ServerSignature.f_GetLen()
			)
		;
	}
}
