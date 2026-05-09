// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresClient_Protocol_Internal.h"

#include <Mib/Stream/ByteVector>

namespace NMib::NSQL
{
	NContainer::CIOByteVector fg_PostgresReadBytes(CPostgresReadStream &_Stream, umint _nBytes)
	{
		NContainer::CIOByteVector Data;
		{
			NStream::TCBinaryStreamMemoryRef<NStream::CBinaryStreamBigEndian, NContainer::CIOByteVector> OutStream(Data);
			OutStream.f_FeedFromStream(_Stream, _nBytes);
		}

		return Data;
	}

	NConcurrency::TCWrapped<NStr::CStr> fg_PostgresReadCString(CPostgresReadStream &_Stream)
	{
		NStr::CStr Value;
		NStr::CStr::CAppender Appender(Value);

		while (!_Stream.f_IsAtEndOfStream())
		{
			uint8 Character;
			_Stream >> Character;

			if (Character == 0)
				return Appender.f_Commit().m_String;

			Appender += Character;
		}

		return DMibErrorDatabaseInstance("PostgreSQL message contains unterminated string");
	}

	NTime::CTime fg_PostgresEpoch()
	{
		return NTime::CTimeConvert::fs_CreateTime(2000, 1, 1);
	}

	int64 fg_PostgresFractionIntToMicroseconds(uint64 _Fraction)
	{
		constexpr uint64 c_MicrosecondsPerSecond = 1000000;
		constexpr uint64 c_Divisor = NTime::NPrivate::CConst::mc_FractionDividend / c_MicrosecondsPerSecond;

		return int64((_Fraction + c_Divisor / 2) / c_Divisor);
	}

	uint64 fg_PostgresMicrosecondsToFractionInt(int64 _Microseconds)
	{
		constexpr uint64 c_MicrosecondsPerSecond = 1000000;
		uint64 Microseconds = uint64(_Microseconds);

		return (NTime::NPrivate::CConst::mc_FractionDividend / c_MicrosecondsPerSecond) * Microseconds
			+ (NTime::NPrivate::CConst::mc_FractionDividend % c_MicrosecondsPerSecond) * Microseconds / c_MicrosecondsPerSecond
		;
	}

	NTime::CTimeSpan fg_PostgresMicrosecondsToTimeSpan(int64 _Microseconds)
	{
		constexpr int64 c_MicrosecondsPerSecond = 1000000;
		int64 Seconds = _Microseconds / c_MicrosecondsPerSecond;
		int64 Microseconds = _Microseconds - Seconds * c_MicrosecondsPerSecond;

		if (Microseconds < 0)
		{
			--Seconds;
			Microseconds += c_MicrosecondsPerSecond;
		}

		return NTime::CTimeSpan(Seconds, fg_PostgresMicrosecondsToFractionInt(Microseconds));
	}

	int64 fg_PostgresTimeToMicroseconds(NTime::CTime const &_Time)
	{
		NTime::CTimeSpan TimeSpan = _Time - fg_PostgresEpoch();

		return TimeSpan.f_GetSeconds() * 1000000 + fg_PostgresFractionIntToMicroseconds(TimeSpan.f_GetFractionInt());
	}

	int64 fg_PostgresTimeSpanToMicroseconds(NTime::CTimeSpan const &_TimeSpan)
	{
		return _TimeSpan.f_GetSeconds() * 1000000 + fg_PostgresFractionIntToMicroseconds(_TimeSpan.f_GetFractionInt());
	}

	NTime::CTime fg_PostgresMicrosecondsToTime(int64 _Microseconds)
	{
		return fg_PostgresEpoch() + fg_PostgresMicrosecondsToTimeSpan(_Microseconds);
	}

	int64 fg_PostgresTimeToDaysUnbounded(NTime::CTime const &_Time)
	{
		// Rounding fractional seconds could move a time just before midnight into the next day. Floor division also keeps times before the PostgreSQL epoch on the correct day.
		int64 Seconds = (_Time - fg_PostgresEpoch()).f_GetSeconds();
		int64 SecondsPerDay = int64(24) * 60 * 60;
		int64 Days = Seconds / SecondsPerDay;
		if (Seconds < 0 && Seconds % SecondsPerDay != 0)
			--Days;

		return Days;
	}

	int32 fg_PostgresTimeToDays(NTime::CTime const &_Time)
	{
		return int32(fg_PostgresTimeToDaysUnbounded(_Time));
	}

	NTime::CTime fg_PostgresDaysToTime(int32 _Days)
	{
		return fg_PostgresEpoch() + NTime::CTimeSpanConvert::fs_CreateDaySpan(_Days);
	}

	int64 fg_PostgresTimeOfDayToMicroseconds(NTime::CTime const &_Time)
	{
		// The decoder maps PostgreSQL's 24:00:00 to midnight of the following day.
		if (_Time == NTime::CTimeConvert::fs_CreateTime(1970, 1, 2))
			return int64(24) * 60 * 60 * 1000000;

		NTime::CTimeConvert::CDateTime DateTime;
		NTime::CTimeConvert(_Time).f_ExtractDateTime(DateTime);
		int64 Seconds = (int64(DateTime.m_Hour) * 60 + DateTime.m_Minute) * 60 + DateTime.m_Second;

		return Seconds * 1000000 + fg_PostgresFractionIntToMicroseconds(DateTime.m_FractionInt);
	}

	NTime::CTime fg_PostgresMicrosecondsToTimeOfDay(int64 _Microseconds)
	{
		return NTime::CTimeConvert::fs_CreateTime(1970, 1, 1) + fg_PostgresMicrosecondsToTimeSpan(_Microseconds);
	}

	void fg_PostgresWriteSizedString(CPostgresWriteStream &_Stream, NStr::CStr const &_Value)
	{
		_Stream << uint32(_Value.f_GetLen());
		_Stream.f_FeedBytes(_Value.f_GetStr(), _Value.f_GetLen());
	}

	void fg_PostgresWriteSizedBytes(CPostgresWriteStream &_Stream, NContainer::CIOByteVector const &_Bytes)
	{
		_Stream << uint32(_Bytes.f_GetLen());
		_Stream.f_FeedBytes(_Bytes.f_GetArray(), _Bytes.f_GetLen());
	}

	void fg_PostgresWriteSizedUUID(CPostgresWriteStream &_Stream, NCryptography::CUniversallyUniqueIdentifier const &_UUID)
	{
		_Stream << uint32(16);
		_Stream << _UUID.m_TimeLow;
		_Stream << _UUID.m_TimeMid;
		_Stream << _UUID.m_TimeHiAndVersion;
		_Stream << _UUID.m_ClockSequenceHiAndReserved;
		_Stream << _UUID.m_ClockSquenceLow;

		for (uint8 Byte : _UUID.m_Node)
			_Stream << Byte;
	}

	// JSONB can return a whole-number float as an integer after expanding an exponent. Accept either numeric representation when reading
	// the result.
	void fg_PostgresWriteSizedJsonb(CPostgresWriteStream &_Stream, NEncoding::CJsonSorted const &_Json)
	{
		NStr::CStr Text = _Json.f_ToString(nullptr, NEncoding::EJsonDialectFlag_HighPrecisionFloat);
		_Stream << uint32(Text.f_GetLen() + 1);
		_Stream << uint8(1);
		_Stream.f_FeedBytes(Text.f_GetStr(), Text.f_GetLen());
	}

	void fg_PostgresWriteSizedInterval(CPostgresWriteStream &_Stream, CPostgresInterval const &_Interval)
	{
		_Stream << uint32(16);
		_Stream << fg_PostgresTimeSpanToMicroseconds(_Interval.m_Time);
		_Stream << _Interval.m_Days;
		_Stream << _Interval.m_Months;
	}

	void fg_PostgresWriteBinaryValue(CPostgresWriteStream &_Stream, int16 _Value)
	{
		_Stream << uint32(2);
		_Stream << _Value;
	}

	void fg_PostgresWriteBinaryValue(CPostgresWriteStream &_Stream, int32 _Value)
	{
		_Stream << uint32(4);
		_Stream << _Value;
	}

	void fg_PostgresWriteBinaryValue(CPostgresWriteStream &_Stream, int64 _Value)
	{
		_Stream << uint32(8);
		_Stream << _Value;
	}

	void fg_PostgresWriteBinaryValue(CPostgresWriteStream &_Stream, fp32 _Value)
	{
		_Stream << uint32(4);
		_Stream << fg_BitCast<uint32>(_Value);
	}

	void fg_PostgresWriteBinaryValue(CPostgresWriteStream &_Stream, fp64 _Value)
	{
		_Stream << uint32(8);
		_Stream << fg_BitCast<uint64>(_Value);
	}

	void fg_PostgresWriteBinaryValue(CPostgresWriteStream &_Stream, NStr::CStr const &_Value)
	{
		fg_PostgresWriteSizedString(_Stream, _Value);
	}

	void fg_PostgresWriteBinaryValue(CPostgresWriteStream &_Stream, bool _bValue)
	{
		_Stream << uint32(1);
		_Stream << uint8(_bValue ? 1 : 0);
	}

	void fg_PostgresWriteBinaryValue(CPostgresWriteStream &_Stream, NContainer::CIOByteVector const &_Value)
	{
		fg_PostgresWriteSizedBytes(_Stream, _Value);
	}

	void fg_PostgresWriteBinaryValue(CPostgresWriteStream &_Stream, CPostgresUnrecognizedValue const &_Value)
	{
		fg_PostgresWriteSizedBytes(_Stream, _Value.m_Bytes);
	}

	void fg_PostgresWriteBinaryValue(CPostgresWriteStream &_Stream, CPostgresDate const &_Value)
	{
		_Stream << uint32(4);
		_Stream << fg_PostgresTimeToDays(_Value.m_Time);
	}

	void fg_PostgresWriteBinaryValue(CPostgresWriteStream &_Stream, CPostgresTime const &_Value)
	{
		_Stream << uint32(8);
		_Stream << fg_PostgresTimeOfDayToMicroseconds(_Value.m_Time);
	}

	void fg_PostgresWriteBinaryValue(CPostgresWriteStream &_Stream, CPostgresTimestamp const &_Value)
	{
		_Stream << uint32(8);
		_Stream << fg_PostgresTimeToMicroseconds(_Value.m_Time);
	}

	void fg_PostgresWriteBinaryValue(CPostgresWriteStream &_Stream, CPostgresTimestampTz const &_Value)
	{
		_Stream << uint32(8);
		_Stream << fg_PostgresTimeToMicroseconds(_Value.m_Time);
	}

	void fg_PostgresWriteBinaryValue(CPostgresWriteStream &_Stream, NCryptography::CUniversallyUniqueIdentifier const &_Value)
	{
		fg_PostgresWriteSizedUUID(_Stream, _Value);
	}

	void fg_PostgresWriteBinaryValue(CPostgresWriteStream &_Stream, NEncoding::CJsonOrdered const &_Value)
	{
		fg_PostgresWriteSizedString(_Stream, _Value.f_ToString(nullptr, NEncoding::EJsonDialectFlag_HighPrecisionFloat));
	}

	void fg_PostgresWriteBinaryValue(CPostgresWriteStream &_Stream, NEncoding::CJsonSorted const &_Value)
	{
		fg_PostgresWriteSizedJsonb(_Stream, _Value);
	}

	void fg_PostgresWriteBinaryValue(CPostgresWriteStream &_Stream, CPostgresInterval const &_Value)
	{
		fg_PostgresWriteSizedInterval(_Stream, _Value);
	}

	// Leave room for fractional seconds when converting to signed 64-bit microseconds. The check conservatively excludes some values near
	// the endpoints.
	bool fg_PostgresSecondsFitMicroseconds(int64 _Seconds)
	{
		constexpr int64 c_MaxSeconds = TCLimitsInt<int64>::mc_Max / 1000000 - 1;

		return _Seconds >= -c_MaxSeconds && _Seconds <= c_MaxSeconds;
	}

	template <typename tf_CValue>
	bool fg_PostgresIsRepresentable(tf_CValue const &_Value)
	{
		return true;
	}

	// Encoding an invalid default-constructed time would store a valid value such as midnight.
	bool fg_PostgresIsRepresentable(CPostgresTime const &_Value)
	{
		return _Value.m_Time.f_IsValid();
	}

	bool fg_PostgresIsRepresentable(CPostgresDate const &_Value)
	{
		if (!_Value.m_Time.f_IsValid())
			return false;

		// PostgreSQL reserves the minimum and maximum int32 day values for negative and positive infinity.
		int64 Days = fg_PostgresTimeToDaysUnbounded(_Value.m_Time);

		return Days > TCLimitsInt<int32>::mc_Min && Days < TCLimitsInt<int32>::mc_Max;
	}

	bool fg_PostgresIsRepresentable(CPostgresTimestamp const &_Value)
	{
		return _Value.m_Time.f_IsValid() && fg_PostgresSecondsFitMicroseconds((_Value.m_Time - fg_PostgresEpoch()).f_GetSeconds());
	}

	bool fg_PostgresIsRepresentable(CPostgresTimestampTz const &_Value)
	{
		return _Value.m_Time.f_IsValid() && fg_PostgresSecondsFitMicroseconds((_Value.m_Time - fg_PostgresEpoch()).f_GetSeconds());
	}

	bool fg_PostgresIsRepresentable(CPostgresInterval const &_Value)
	{
		return _Value.m_Time.f_IsValid() && fg_PostgresSecondsFitMicroseconds(_Value.m_Time.f_GetSeconds());
	}

	template <typename tf_CValue>
	bool fg_PostgresIsRepresentable(TCPostgresArray<tf_CValue> const &_Array)
	{
		for (auto const &Value : _Array.m_Values)
		{
			if (Value && !fg_PostgresIsRepresentable(*Value))
				return false;
		}

		return true;
	}

	template <typename tf_CValue>
	umint fg_PostgresGetArrayValueCount(TCPostgresArray<tf_CValue> const &_Array)
	{
		if (!_Array.m_Dimensions.f_IsEmpty())
		{
			umint nValues = 1;
			for (auto const &Dimension : _Array.m_Dimensions)
				nValues *= umint(Dimension.m_Length);

			return nValues;
		}

		return _Array.m_Values.f_GetLen();
	}

	template <typename tf_CValue>
	NConcurrency::TCWrapped<void> fg_PostgresWriteSizedArray(CPostgresWriteStream &_Stream, TCPostgresArray<tf_CValue> const &_Array, uint32 _ElementTypeOID)
	{
		CPostgresWriteStream ArrayStream;
		umint nValues = fg_PostgresGetArrayValueCount(_Array);
		if (nValues != _Array.m_Values.f_GetLen())
			return DMibErrorDatabaseInstance("PostgreSQL array dimensions do not match value count");

		NContainer::TCVector<CPostgresArrayDimension> Dimensions = _Array.m_Dimensions;
		if (Dimensions.f_IsEmpty() && !_Array.m_Values.f_IsEmpty())
			Dimensions.f_InsertLast(CPostgresArrayDimension{.m_Length = int32(_Array.m_Values.f_GetLen()), .m_LowerBound = 1});

		bool bHasNull = false;
		for (auto const &Value : _Array.m_Values)
			bHasNull |= !Value;

		ArrayStream << int32(Dimensions.f_GetLen());
		ArrayStream << int32(bHasNull ? 1 : 0);
		ArrayStream << _ElementTypeOID;
		for (auto const &Dimension : Dimensions)
		{
			ArrayStream << Dimension.m_Length;
			ArrayStream << Dimension.m_LowerBound;
		}

		for (auto const &Value : _Array.m_Values)
		{
			if (!Value)
			{
				ArrayStream << uint32(0xffffffff);
				continue;
			}

			fg_PostgresWriteBinaryValue(ArrayStream, *Value);
		}

		NContainer::CIOByteVector ArrayBytes = ArrayStream.f_MoveVector();
		_Stream << uint32(ArrayBytes.f_GetLen());
		_Stream.f_FeedBytes(ArrayBytes.f_GetArray(), ArrayBytes.f_GetLen());

		return {};
	}

	uint32 fg_PostgresGetParameterTypeOID(CPostgresValue const &_Value)
	{
		if (_Value.f_GetTypeID() == EPostgresValueType::mc_Unrecognized)
			return _Value.f_GetAsType<CPostgresUnrecognizedValue>().m_TypeOID;

		return fg_PostgresGetValueTypeOID(_Value.f_GetTypeID());
	}

	NConcurrency::TCWrapped<void> fg_PostgresWriteParameter(CPostgresWriteStream &_Stream, CPostgresValue const &_Value)
	{
		bool bRepresentable = true;
		_Value.f_Visit
			(
				[&](auto const &_TypedValue)
				{
					bRepresentable = fg_PostgresIsRepresentable(_TypedValue);
				}
			)
		;
		if (!bRepresentable)
			return DMibErrorDatabaseInstance("PostgreSQL parameter time is invalid or outside the range PostgreSQL can encode");

		switch (_Value.f_GetTypeID())
		{
		case EPostgresValueType::mc_Null: _Stream << uint32(0xffffffff); break;
		case EPostgresValueType::mc_Integer16: fg_PostgresWriteBinaryValue(_Stream, _Value.f_GetAsType<int16>()); break;
		case EPostgresValueType::mc_Integer32: fg_PostgresWriteBinaryValue(_Stream, _Value.f_GetAsType<int32>()); break;
		case EPostgresValueType::mc_Integer64: fg_PostgresWriteBinaryValue(_Stream, _Value.f_GetAsType<int64>()); break;
		case EPostgresValueType::mc_Float32: fg_PostgresWriteBinaryValue(_Stream, _Value.f_GetAsType<fp32>()); break;
		case EPostgresValueType::mc_Float64: fg_PostgresWriteBinaryValue(_Stream, _Value.f_GetAsType<fp64>()); break;
		case EPostgresValueType::mc_Text: fg_PostgresWriteBinaryValue(_Stream, _Value.f_GetAsType<NStr::CStr>()); break;
		case EPostgresValueType::mc_Varchar: DMibNeverGetHere; break;
		case EPostgresValueType::mc_Boolean: fg_PostgresWriteBinaryValue(_Stream, _Value.f_GetAsType<bool>()); break;
		case EPostgresValueType::mc_Bytes: fg_PostgresWriteBinaryValue(_Stream, _Value.f_GetAsType<NContainer::CIOByteVector>()); break;
		case EPostgresValueType::mc_Unrecognized: fg_PostgresWriteBinaryValue(_Stream, _Value.f_GetAsType<CPostgresUnrecognizedValue>()); break;
		case EPostgresValueType::mc_Date: fg_PostgresWriteBinaryValue(_Stream, _Value.f_GetAsType<CPostgresDate>()); break;
		case EPostgresValueType::mc_Time: fg_PostgresWriteBinaryValue(_Stream, _Value.f_GetAsType<CPostgresTime>()); break;
		case EPostgresValueType::mc_Timestamp: fg_PostgresWriteBinaryValue(_Stream, _Value.f_GetAsType<CPostgresTimestamp>()); break;
		case EPostgresValueType::mc_TimestampTz: fg_PostgresWriteBinaryValue(_Stream, _Value.f_GetAsType<CPostgresTimestampTz>()); break;
		case EPostgresValueType::mc_UUID: fg_PostgresWriteBinaryValue(_Stream, _Value.f_GetAsType<NCryptography::CUniversallyUniqueIdentifier>()); break;
		case EPostgresValueType::mc_Json: fg_PostgresWriteBinaryValue(_Stream, _Value.f_GetAsType<NEncoding::CJsonOrdered>()); break;
		case EPostgresValueType::mc_Jsonb: fg_PostgresWriteBinaryValue(_Stream, _Value.f_GetAsType<NEncoding::CJsonSorted>()); break;
		case EPostgresValueType::mc_Interval: fg_PostgresWriteBinaryValue(_Stream, _Value.f_GetAsType<CPostgresInterval>()); break;
		case EPostgresValueType::mc_Array_Integer16:
			return fg_PostgresWriteSizedArray(_Stream, _Value.f_GetAsType<TCPostgresArray<int16>>(), uint32(EPostgresValueType::mc_Integer16));
			break;
		case EPostgresValueType::mc_Array_Integer32:
			return fg_PostgresWriteSizedArray(_Stream, _Value.f_GetAsType<TCPostgresArray<int32>>(), uint32(EPostgresValueType::mc_Integer32));
			break;
		case EPostgresValueType::mc_Array_Integer64:
			return fg_PostgresWriteSizedArray(_Stream, _Value.f_GetAsType<TCPostgresArray<int64>>(), uint32(EPostgresValueType::mc_Integer64));
			break;
		case EPostgresValueType::mc_Array_Float32: return fg_PostgresWriteSizedArray(_Stream, _Value.f_GetAsType<TCPostgresArray<fp32>>(), uint32(EPostgresValueType::mc_Float32)); break;
		case EPostgresValueType::mc_Array_Float64: return fg_PostgresWriteSizedArray(_Stream, _Value.f_GetAsType<TCPostgresArray<fp64>>(), uint32(EPostgresValueType::mc_Float64)); break;
		case EPostgresValueType::mc_Array_Text: return fg_PostgresWriteSizedArray(_Stream, _Value.f_GetAsType<TCPostgresArray<NStr::CStr>>(), uint32(EPostgresValueType::mc_Text)); break;
		case EPostgresValueType::mc_Array_Varchar: DMibNeverGetHere; break;
		case EPostgresValueType::mc_Array_Boolean: return fg_PostgresWriteSizedArray(_Stream, _Value.f_GetAsType<TCPostgresArray<bool>>(), uint32(EPostgresValueType::mc_Boolean)); break;
		case EPostgresValueType::mc_Array_Bytes:
			return fg_PostgresWriteSizedArray(_Stream, _Value.f_GetAsType<TCPostgresArray<NContainer::CIOByteVector>>(), uint32(EPostgresValueType::mc_Bytes));
			break;
		case EPostgresValueType::mc_Array_Date: return fg_PostgresWriteSizedArray(_Stream, _Value.f_GetAsType<TCPostgresArray<CPostgresDate>>(), uint32(EPostgresValueType::mc_Date)); break;
		case EPostgresValueType::mc_Array_Time: return fg_PostgresWriteSizedArray(_Stream, _Value.f_GetAsType<TCPostgresArray<CPostgresTime>>(), uint32(EPostgresValueType::mc_Time)); break;
		case EPostgresValueType::mc_Array_Timestamp:
			return fg_PostgresWriteSizedArray(_Stream, _Value.f_GetAsType<TCPostgresArray<CPostgresTimestamp>>(), uint32(EPostgresValueType::mc_Timestamp));
			break;
		case EPostgresValueType::mc_Array_TimestampTz:
			return fg_PostgresWriteSizedArray(_Stream, _Value.f_GetAsType<TCPostgresArray<CPostgresTimestampTz>>(), uint32(EPostgresValueType::mc_TimestampTz));
			break;
		case EPostgresValueType::mc_Array_UUID:
			return fg_PostgresWriteSizedArray(_Stream, _Value.f_GetAsType<TCPostgresArray<NCryptography::CUniversallyUniqueIdentifier>>(), uint32(EPostgresValueType::mc_UUID));
			break;
		case EPostgresValueType::mc_Array_Json:
			return fg_PostgresWriteSizedArray(_Stream, _Value.f_GetAsType<TCPostgresArray<NEncoding::CJsonOrdered>>(), uint32(EPostgresValueType::mc_Json));
			break;
		case EPostgresValueType::mc_Array_Jsonb:
			return fg_PostgresWriteSizedArray(_Stream, _Value.f_GetAsType<TCPostgresArray<NEncoding::CJsonSorted>>(), uint32(EPostgresValueType::mc_Jsonb));
			break;
		case EPostgresValueType::mc_Array_Interval:
			return fg_PostgresWriteSizedArray(_Stream, _Value.f_GetAsType<TCPostgresArray<CPostgresInterval>>(), uint32(EPostgresValueType::mc_Interval));
			break;
		}

		return {};
	}

	NConcurrency::TCWrapped<NStr::CStr> fg_PostgresReadStringBytes(CPostgresReadStream &_Stream, uint32 _Length)
	{
		NStr::CStr Value;
		NStr::CStr::CAppender Appender(Value);
		for (uint32 iByte = 0; iByte < _Length; ++iByte)
		{
			uint8 Character;
			_Stream >> Character;
			Appender.f_AddChar(Character);
		}

		return Appender.f_Commit().m_String;
	}

	template <typename tf_CValue>
	NConcurrency::TCWrapped<tf_CValue> fg_PostgresReadBinaryValue(CPostgresReadStream &_Stream, uint32 _Length, uint32 _TypeOID)
	{
		return DMibErrorDatabaseInstance("PostgreSQL binary value type is not supported");
	}

	template <>
	NConcurrency::TCWrapped<bool> fg_PostgresReadBinaryValue<bool>(CPostgresReadStream &_Stream, uint32 _Length, uint32 _TypeOID)
	{
		if (_TypeOID != 16)
			return DMibErrorDatabaseInstance("PostgreSQL boolean value has unexpected type");

		if (_Length != 1)
			return DMibErrorDatabaseInstance("PostgreSQL boolean value has invalid binary length");

		uint8 BoolValue;
		_Stream >> BoolValue;

		return BoolValue != 0;
	}

	template <>
	NConcurrency::TCWrapped<int16> fg_PostgresReadBinaryValue<int16>(CPostgresReadStream &_Stream, uint32 _Length, uint32 _TypeOID)
	{
		if (_TypeOID != 21)
			return DMibErrorDatabaseInstance("PostgreSQL int2 value has unexpected type");

		if (_Length != 2)
			return DMibErrorDatabaseInstance("PostgreSQL int2 value has invalid binary length");

		int16 Value;
		_Stream >> Value;

		return Value;
	}

	template <>
	NConcurrency::TCWrapped<int32> fg_PostgresReadBinaryValue<int32>(CPostgresReadStream &_Stream, uint32 _Length, uint32 _TypeOID)
	{
		if (_TypeOID != 23)
			return DMibErrorDatabaseInstance("PostgreSQL int4 value has unexpected type");

		if (_Length != 4)
			return DMibErrorDatabaseInstance("PostgreSQL int4 value has invalid binary length");

		int32 Value;
		_Stream >> Value;

		return Value;
	}

	template <>
	NConcurrency::TCWrapped<int64> fg_PostgresReadBinaryValue<int64>(CPostgresReadStream &_Stream, uint32 _Length, uint32 _TypeOID)
	{
		if (_TypeOID != 20)
			return DMibErrorDatabaseInstance("PostgreSQL int8 value has unexpected type");

		if (_Length != 8)
			return DMibErrorDatabaseInstance("PostgreSQL int8 value has invalid binary length");

		int64 Value;
		_Stream >> Value;

		return Value;
	}

	template <>
	NConcurrency::TCWrapped<fp32> fg_PostgresReadBinaryValue<fp32>(CPostgresReadStream &_Stream, uint32 _Length, uint32 _TypeOID)
	{
		if (_TypeOID != 700)
			return DMibErrorDatabaseInstance("PostgreSQL float4 value has unexpected type");

		if (_Length != 4)
			return DMibErrorDatabaseInstance("PostgreSQL float4 value has invalid binary length");

		uint32 Value;
		_Stream >> Value;

		return fg_BitCast<fp32>(Value);
	}

	template <>
	NConcurrency::TCWrapped<fp64> fg_PostgresReadBinaryValue<fp64>(CPostgresReadStream &_Stream, uint32 _Length, uint32 _TypeOID)
	{
		if (_TypeOID != 701)
			return DMibErrorDatabaseInstance("PostgreSQL float8 value has unexpected type");

		if (_Length != 8)
			return DMibErrorDatabaseInstance("PostgreSQL float8 value has invalid binary length");

		uint64 Value;
		_Stream >> Value;

		return fg_BitCast<fp64>(Value);
	}

	template <>
	NConcurrency::TCWrapped<NStr::CStr> fg_PostgresReadBinaryValue<NStr::CStr>(CPostgresReadStream &_Stream, uint32 _Length, uint32 _TypeOID)
	{
		if (_TypeOID != 25 && _TypeOID != 1043)
			return DMibErrorDatabaseInstance("PostgreSQL string value has unexpected type");

		return fg_PostgresReadStringBytes(_Stream, _Length);
	}

	template <>
	NConcurrency::TCWrapped<NContainer::CIOByteVector> fg_PostgresReadBinaryValue<NContainer::CIOByteVector>(CPostgresReadStream &_Stream, uint32 _Length, uint32 _TypeOID)
	{
		if (_TypeOID != 17)
			return DMibErrorDatabaseInstance("PostgreSQL bytes value has unexpected type");

		return fg_PostgresReadBytes(_Stream, _Length);
	}

	template <>
	NConcurrency::TCWrapped<CPostgresDate> fg_PostgresReadBinaryValue<CPostgresDate>(CPostgresReadStream &_Stream, uint32 _Length, uint32 _TypeOID)
	{
		if (_TypeOID != 1082)
			return DMibErrorDatabaseInstance("PostgreSQL date value has unexpected type");

		if (_Length != 4)
			return DMibErrorDatabaseInstance("PostgreSQL date value has invalid binary length");

		int32 Days;
		_Stream >> Days;

		if (Days == TCLimitsInt<int32>::mc_Max || Days == TCLimitsInt<int32>::mc_Min)
			return DMibErrorDatabaseInstance("PostgreSQL infinite date values are not supported");

		return CPostgresDate{.m_Time = fg_PostgresDaysToTime(Days)};
	}

	template <>
	NConcurrency::TCWrapped<CPostgresTime> fg_PostgresReadBinaryValue<CPostgresTime>(CPostgresReadStream &_Stream, uint32 _Length, uint32 _TypeOID)
	{
		if (_TypeOID != 1083)
			return DMibErrorDatabaseInstance("PostgreSQL time value has unexpected type");

		if (_Length != 8)
			return DMibErrorDatabaseInstance("PostgreSQL time value has invalid binary length");

		int64 Microseconds;
		_Stream >> Microseconds;

		return CPostgresTime{.m_Time = fg_PostgresMicrosecondsToTimeOfDay(Microseconds)};
	}

	template <>
	NConcurrency::TCWrapped<CPostgresTimestamp> fg_PostgresReadBinaryValue<CPostgresTimestamp>(CPostgresReadStream &_Stream, uint32 _Length, uint32 _TypeOID)
	{
		if (_TypeOID != 1114)
			return DMibErrorDatabaseInstance("PostgreSQL timestamp value has unexpected type");

		if (_Length != 8)
			return DMibErrorDatabaseInstance("PostgreSQL timestamp value has invalid binary length");

		int64 Microseconds;
		_Stream >> Microseconds;

		if (Microseconds == TCLimitsInt<int64>::mc_Max || Microseconds == TCLimitsInt<int64>::mc_Min)
			return DMibErrorDatabaseInstance("PostgreSQL infinite timestamp values are not supported");

		return CPostgresTimestamp{.m_Time = fg_PostgresMicrosecondsToTime(Microseconds)};
	}

	template <>
	NConcurrency::TCWrapped<CPostgresTimestampTz> fg_PostgresReadBinaryValue<CPostgresTimestampTz>(CPostgresReadStream &_Stream, uint32 _Length, uint32 _TypeOID)
	{
		if (_TypeOID != 1184)
			return DMibErrorDatabaseInstance("PostgreSQL timestamptz value has unexpected type");

		if (_Length != 8)
			return DMibErrorDatabaseInstance("PostgreSQL timestamptz value has invalid binary length");

		int64 Microseconds;
		_Stream >> Microseconds;

		if (Microseconds == TCLimitsInt<int64>::mc_Max || Microseconds == TCLimitsInt<int64>::mc_Min)
			return DMibErrorDatabaseInstance("PostgreSQL infinite timestamp values are not supported");

		return CPostgresTimestampTz{.m_Time = fg_PostgresMicrosecondsToTime(Microseconds)};
	}

	template <>
	auto fg_PostgresReadBinaryValue<NCryptography::CUniversallyUniqueIdentifier>(CPostgresReadStream &_Stream, uint32 _Length, uint32 _TypeOID)
		-> NConcurrency::TCWrapped<NCryptography::CUniversallyUniqueIdentifier>
	{
		if (_TypeOID != 2950)
			return DMibErrorDatabaseInstance("PostgreSQL uuid value has unexpected type");

		if (_Length != 16)
			return DMibErrorDatabaseInstance("PostgreSQL uuid value has invalid binary length");

		uint32 TimeLow;
		uint16 TimeMid;
		uint16 TimeHiAndVersion;
		uint8 ClockSequenceHiAndReserved;
		uint8 ClockSequenceLow;
		uint64 Node = 0;

		_Stream >> TimeLow;
		_Stream >> TimeMid;
		_Stream >> TimeHiAndVersion;
		_Stream >> ClockSequenceHiAndReserved;
		_Stream >> ClockSequenceLow;

		for (uint8 iIteration = 0; iIteration < 6; ++iIteration)
		{
			uint8 Byte;
			_Stream >> Byte;
			Node = (Node << 8) | Byte;
		}

		return NCryptography::CUniversallyUniqueIdentifier(TimeLow, TimeMid, TimeHiAndVersion, uint16(ClockSequenceHiAndReserved << 8 | ClockSequenceLow), Node);
	}

	// JSONB can expand an exponent into an integer outside int64. Read such numbers as floating point, including those that fit uint64.
	struct CPostgresJsonParseContext : public NEncoding::NJson::CParseContext
	{
		static constexpr bool mc_bOutOfRangeIntegersAsFloat = true;
	};

	// Returning the parse error lets the row loop drain the response through ReadyForQuery.
	template <typename tf_CJson>
	NConcurrency::TCWrapped<tf_CJson> fg_PostgresParseJson(NStr::CStr const &_String)
	{
		try
		{
			return tf_CJson::template fs_FromString<CPostgresJsonParseContext>(_String);
		}
		catch (NException::CException const &_Exception)
		{
			return DMibErrorDatabaseInstance(NStr::fg_Format("PostgreSQL json value is invalid: {}", _Exception.f_GetErrorStr()));
		}
	}

	template <>
	NConcurrency::TCWrapped<NEncoding::CJsonOrdered> fg_PostgresReadBinaryValue<NEncoding::CJsonOrdered>(CPostgresReadStream &_Stream, uint32 _Length, uint32 _TypeOID)
	{
		if (_TypeOID != 114)
			return DMibErrorDatabaseInstance("PostgreSQL json value has unexpected type");

		NConcurrency::TCWrapped<NStr::CStr> String = fg_PostgresReadStringBytes(_Stream, _Length);
		if (!String)
			return fg_Move(String).f_GetException();

		return fg_PostgresParseJson<NEncoding::CJsonOrdered>(String.f_Move());
	}

	template <>
	NConcurrency::TCWrapped<NEncoding::CJsonSorted> fg_PostgresReadBinaryValue<NEncoding::CJsonSorted>(CPostgresReadStream &_Stream, uint32 _Length, uint32 _TypeOID)
	{
		if (_TypeOID != 3802)
			return DMibErrorDatabaseInstance("PostgreSQL jsonb value has unexpected type");

		if (_Length < 1)
			return DMibErrorDatabaseInstance("PostgreSQL jsonb value has invalid binary length");

		uint8 JsonbVersion;
		_Stream >> JsonbVersion;

		if (JsonbVersion != 1)
			return DMibErrorDatabaseInstance("PostgreSQL jsonb value has unsupported binary version");

		NConcurrency::TCWrapped<NStr::CStr> String = fg_PostgresReadStringBytes(_Stream, _Length - 1);
		if (!String)
			return fg_Move(String).f_GetException();

		return fg_PostgresParseJson<NEncoding::CJsonSorted>(String.f_Move());
	}

	template <>
	NConcurrency::TCWrapped<CPostgresInterval> fg_PostgresReadBinaryValue<CPostgresInterval>(CPostgresReadStream &_Stream, uint32 _Length, uint32 _TypeOID)
	{
		if (_TypeOID != 1186)
			return DMibErrorDatabaseInstance("PostgreSQL interval value has unexpected type");

		if (_Length != 16)
			return DMibErrorDatabaseInstance("PostgreSQL interval value has invalid binary length");

		int64 TimeMicroseconds;
		int32 Days;
		int32 Months;

		_Stream >> TimeMicroseconds;
		_Stream >> Days;
		_Stream >> Months;

		// PostgreSQL 17 represents infinite intervals with every field at the corresponding extreme.
		bool bInfinity = TimeMicroseconds == TCLimitsInt<int64>::mc_Max && Days == TCLimitsInt<int32>::mc_Max && Months == TCLimitsInt<int32>::mc_Max;
		bool bNegativeInfinity = TimeMicroseconds == TCLimitsInt<int64>::mc_Min && Days == TCLimitsInt<int32>::mc_Min && Months == TCLimitsInt<int32>::mc_Min;
		if (bInfinity || bNegativeInfinity)
			return DMibErrorDatabaseInstance("PostgreSQL infinite interval values are not supported");

		return CPostgresInterval
			{
				.m_Months = Months
				, .m_Days = Days
				, .m_Time = fg_PostgresMicrosecondsToTimeSpan(TimeMicroseconds)
			}
		;
	}

	template <typename tf_CValue>
	NConcurrency::TCWrapped<TCPostgresArray<tf_CValue>> fg_PostgresReadArray(CPostgresReadStream &_Stream, uint32 _Length, uint32 _ExpectedElementTypeOID)
	{
		NStream::CFilePos EndPosition = _Stream.f_GetPosition() + _Length;
		if (_Length < 12)
			return DMibErrorDatabaseInstance("PostgreSQL array value has invalid binary length");

		int32 nDimensions;
		int32 bHasNull;
		uint32 ElementTypeOID;
		_Stream >> nDimensions;
		_Stream >> bHasNull;
		_Stream >> ElementTypeOID;

		if (nDimensions < 0)
			return DMibErrorDatabaseInstance("PostgreSQL array value has invalid dimension count");

		if (ElementTypeOID != _ExpectedElementTypeOID)
			return DMibErrorDatabaseInstance("PostgreSQL array value has unexpected element type");

		TCPostgresArray<tf_CValue> Array;
		umint nValues = 1;
		for (int32 iDimension = 0; iDimension < nDimensions; ++iDimension)
		{
			if (fg_PostgresRemaining(_Stream) < 8)
				return DMibErrorDatabaseInstance("PostgreSQL array dimension is truncated");

			CPostgresArrayDimension Dimension;
			_Stream >> Dimension.m_Length;
			_Stream >> Dimension.m_LowerBound;

			if (Dimension.m_Length < 0)
				return DMibErrorDatabaseInstance("PostgreSQL array dimension has invalid length");

			Array.m_Dimensions.f_InsertLast(Dimension);
			nValues *= umint(Dimension.m_Length);
		}

		if (nDimensions == 0)
			nValues = 0;

		bool bFoundNull = false;
		for (umint iValue = 0; iValue < nValues; ++iValue)
		{
			if (fg_PostgresRemaining(_Stream) < 4)
				return DMibErrorDatabaseInstance("PostgreSQL array element length is truncated");

			int32 ElementLength;
			_Stream >> ElementLength;

			if (ElementLength < 0)
			{
				Array.m_Values.f_InsertLast(NStorage::TCOptional<tf_CValue>());
				bFoundNull = true;
				continue;
			}

			if (fg_PostgresRemaining(_Stream) < uint32(ElementLength))
				return DMibErrorDatabaseInstance("PostgreSQL array element value is truncated");

			NConcurrency::TCWrapped<tf_CValue> Value = fg_PostgresReadBinaryValue<tf_CValue>(_Stream, uint32(ElementLength), ElementTypeOID);
			if (!Value)
				return fg_Move(Value).f_GetException();

			Array.m_Values.f_InsertLast(Value.f_Move());
		}

		// PostgreSQL can leave the null flag set after the last NULL element is replaced. A NULL element still requires the flag.
		if (bFoundNull && bHasNull == 0)
			return DMibErrorDatabaseInstance("PostgreSQL array null flag does not match contents");

		if (_Stream.f_GetPosition() != EndPosition)
			return DMibErrorDatabaseInstance("PostgreSQL array value has trailing data");

		return Array;
	}

	NConcurrency::TCWrapped<CPostgresValue> fg_PostgresReadValue(CPostgresReadStream &_Stream, CPostgresFieldDescription _Field, uint32 _Length)
	{
		if (_Field.m_Format != 1)
			return DMibErrorDatabaseInstance("PostgreSQL value is not in binary format");

		switch (EPostgresValueType(_Field.m_TypeOID))
		{
		case EPostgresValueType::mc_Boolean: return fg_PostgresReadBinaryValue<bool>(_Stream, _Length, _Field.m_TypeOID);
		case EPostgresValueType::mc_Integer16: return fg_PostgresReadBinaryValue<int16>(_Stream, _Length, _Field.m_TypeOID);
		case EPostgresValueType::mc_Integer32: return fg_PostgresReadBinaryValue<int32>(_Stream, _Length, _Field.m_TypeOID);
		case EPostgresValueType::mc_Integer64: return fg_PostgresReadBinaryValue<int64>(_Stream, _Length, _Field.m_TypeOID);
		case EPostgresValueType::mc_Bytes: return fg_PostgresReadBinaryValue<NContainer::CIOByteVector>(_Stream, _Length, _Field.m_TypeOID);
		case EPostgresValueType::mc_Float32: return fg_PostgresReadBinaryValue<fp32>(_Stream, _Length, _Field.m_TypeOID);
		case EPostgresValueType::mc_Float64: return fg_PostgresReadBinaryValue<fp64>(_Stream, _Length, _Field.m_TypeOID);
		case EPostgresValueType::mc_Text:
		case EPostgresValueType::mc_Varchar:
			return fg_PostgresReadBinaryValue<NStr::CStr>(_Stream, _Length, _Field.m_TypeOID);
		case EPostgresValueType::mc_Date: return fg_PostgresReadBinaryValue<CPostgresDate>(_Stream, _Length, _Field.m_TypeOID);
		case EPostgresValueType::mc_Time: return fg_PostgresReadBinaryValue<CPostgresTime>(_Stream, _Length, _Field.m_TypeOID);
		case EPostgresValueType::mc_Timestamp: return fg_PostgresReadBinaryValue<CPostgresTimestamp>(_Stream, _Length, _Field.m_TypeOID);
		case EPostgresValueType::mc_TimestampTz: return fg_PostgresReadBinaryValue<CPostgresTimestampTz>(_Stream, _Length, _Field.m_TypeOID);
		case EPostgresValueType::mc_UUID: return fg_PostgresReadBinaryValue<NCryptography::CUniversallyUniqueIdentifier>(_Stream, _Length, _Field.m_TypeOID);
		case EPostgresValueType::mc_Json: return fg_PostgresReadBinaryValue<NEncoding::CJsonOrdered>(_Stream, _Length, _Field.m_TypeOID);
		case EPostgresValueType::mc_Jsonb: return fg_PostgresReadBinaryValue<NEncoding::CJsonSorted>(_Stream, _Length, _Field.m_TypeOID);
		case EPostgresValueType::mc_Interval: return fg_PostgresReadBinaryValue<CPostgresInterval>(_Stream, _Length, _Field.m_TypeOID);
		case EPostgresValueType::mc_Array_Boolean: return fg_PostgresReadArray<bool>(_Stream, _Length, uint32(EPostgresValueType::mc_Boolean));
		case EPostgresValueType::mc_Array_Bytes: return fg_PostgresReadArray<NContainer::CIOByteVector>(_Stream, _Length, uint32(EPostgresValueType::mc_Bytes));
		case EPostgresValueType::mc_Array_Integer16: return fg_PostgresReadArray<int16>(_Stream, _Length, uint32(EPostgresValueType::mc_Integer16));
		case EPostgresValueType::mc_Array_Integer32: return fg_PostgresReadArray<int32>(_Stream, _Length, uint32(EPostgresValueType::mc_Integer32));
		case EPostgresValueType::mc_Array_Integer64: return fg_PostgresReadArray<int64>(_Stream, _Length, uint32(EPostgresValueType::mc_Integer64));
		case EPostgresValueType::mc_Array_Text: return fg_PostgresReadArray<NStr::CStr>(_Stream, _Length, uint32(EPostgresValueType::mc_Text));
		case EPostgresValueType::mc_Array_Varchar: return fg_PostgresReadArray<NStr::CStr>(_Stream, _Length, uint32(EPostgresValueType::mc_Varchar));
		case EPostgresValueType::mc_Array_Float32: return fg_PostgresReadArray<fp32>(_Stream, _Length, uint32(EPostgresValueType::mc_Float32));
		case EPostgresValueType::mc_Array_Float64: return fg_PostgresReadArray<fp64>(_Stream, _Length, uint32(EPostgresValueType::mc_Float64));
		case EPostgresValueType::mc_Array_Date: return fg_PostgresReadArray<CPostgresDate>(_Stream, _Length, uint32(EPostgresValueType::mc_Date));
		case EPostgresValueType::mc_Array_Time: return fg_PostgresReadArray<CPostgresTime>(_Stream, _Length, uint32(EPostgresValueType::mc_Time));
		case EPostgresValueType::mc_Array_Timestamp: return fg_PostgresReadArray<CPostgresTimestamp>(_Stream, _Length, uint32(EPostgresValueType::mc_Timestamp));
		case EPostgresValueType::mc_Array_TimestampTz: return fg_PostgresReadArray<CPostgresTimestampTz>(_Stream, _Length, uint32(EPostgresValueType::mc_TimestampTz));
		case EPostgresValueType::mc_Array_Interval: return fg_PostgresReadArray<CPostgresInterval>(_Stream, _Length, uint32(EPostgresValueType::mc_Interval));
		case EPostgresValueType::mc_Array_UUID: return fg_PostgresReadArray<NCryptography::CUniversallyUniqueIdentifier>(_Stream, _Length, uint32(EPostgresValueType::mc_UUID));
		case EPostgresValueType::mc_Array_Json: return fg_PostgresReadArray<NEncoding::CJsonOrdered>(_Stream, _Length, uint32(EPostgresValueType::mc_Json));
		case EPostgresValueType::mc_Array_Jsonb: return fg_PostgresReadArray<NEncoding::CJsonSorted>(_Stream, _Length, uint32(EPostgresValueType::mc_Jsonb));
		default: return CPostgresUnrecognizedValue{.m_TypeOID = _Field.m_TypeOID, .m_Bytes = fg_PostgresReadBytes(_Stream, _Length)};
		}
	}
}
