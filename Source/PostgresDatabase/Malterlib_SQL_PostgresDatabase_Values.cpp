// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresDatabase_Internal.h"

namespace NMib::NSQL::NPrivate
{
	CPostgresDate fg_PostgresElement(CSqlDate &&_Value)
	{
		return {.m_Time = fg_Move(_Value.m_Time)};
	}

	CPostgresTime fg_PostgresElement(CSqlTimeOfDay &&_Value)
	{
		return {.m_Time = fg_Move(_Value.m_Time)};
	}

	CPostgresTimestamp fg_PostgresElement(CSqlTimestamp &&_Value)
	{
		return {.m_Time = fg_Move(_Value.m_Time)};
	}

	CPostgresTimestampTz fg_PostgresElement(CSqlTimestampTz &&_Value)
	{
		return {.m_Time = fg_Move(_Value.m_Time)};
	}

	CPostgresInterval fg_PostgresElement(CSqlInterval &&_Value)
	{
		return {.m_Months = _Value.m_Months, .m_Days = _Value.m_Days, .m_Time = fg_Move(_Value.m_Time)};
	}

	CPostgresUnrecognizedValue fg_PostgresElement(CSqlUnrecognizedBackendValue &&_Value)
	{
		return {.m_TypeOID = _Value.m_TypeID, .m_Bytes = fg_Move(_Value.m_Bytes)};
	}

	template <typename tf_CValue>
	tf_CValue fg_PostgresElement(tf_CValue &&_Value)
	{
		return fg_Move(_Value);
	}

	CSqlDate fg_SqlElement(CPostgresDate &&_Value)
	{
		return {.m_Time = fg_Move(_Value.m_Time)};
	}

	CSqlTimeOfDay fg_SqlElement(CPostgresTime &&_Value)
	{
		return {.m_Time = fg_Move(_Value.m_Time)};
	}

	CSqlTimestamp fg_SqlElement(CPostgresTimestamp &&_Value)
	{
		return {.m_Time = fg_Move(_Value.m_Time)};
	}

	CSqlTimestampTz fg_SqlElement(CPostgresTimestampTz &&_Value)
	{
		return {.m_Time = fg_Move(_Value.m_Time)};
	}

	CSqlInterval fg_SqlElement(CPostgresInterval &&_Value)
	{
		return {.m_Months = _Value.m_Months, .m_Days = _Value.m_Days, .m_Time = fg_Move(_Value.m_Time)};
	}

	CSqlUnrecognizedBackendValue fg_SqlElement(CPostgresUnrecognizedValue &&_Value)
	{
		return {.m_TypeID = _Value.m_TypeOID, .m_Bytes = fg_Move(_Value.m_Bytes)};
	}

	template <typename tf_CValue>
	tf_CValue fg_SqlElement(tf_CValue &&_Value)
	{
		return fg_Move(_Value);
	}

	template <typename tf_CTo, typename tf_CFrom>
	TCPostgresArray<tf_CTo> fg_PostgresArrayFromSql(TCSqlArray<tf_CFrom> &&_Array)
	{
		TCPostgresArray<tf_CTo> Result;
		for (auto &Dimension : _Array.m_Dimensions)
			Result.m_Dimensions.f_InsertLast({.m_Length = Dimension.m_Length, .m_LowerBound = Dimension.m_LowerBound});

		for (auto &Value : _Array.m_Values)
		{
			if (Value)
				Result.m_Values.f_InsertLast(fg_PostgresElement(fg_Move(*Value)));
			else
				Result.m_Values.f_InsertLast(NStorage::TCOptional<tf_CTo>());
		}

		return Result;
	}

	template <typename tf_CTo, typename tf_CFrom>
	TCSqlArray<tf_CTo> fg_SqlArrayFromPostgres(TCPostgresArray<tf_CFrom> &&_Array)
	{
		TCSqlArray<tf_CTo> Result;
		for (auto &Dimension : _Array.m_Dimensions)
			Result.m_Dimensions.f_InsertLast({.m_Length = Dimension.m_Length, .m_LowerBound = Dimension.m_LowerBound});

		for (auto &Value : _Array.m_Values)
		{
			if (Value)
				Result.m_Values.f_InsertLast(fg_SqlElement(fg_Move(*Value)));
			else
				Result.m_Values.f_InsertLast(NStorage::TCOptional<tf_CTo>());
		}

		return Result;
	}

	NConcurrency::TCWrapped<CPostgresValue> fg_PostgresValue(CSqlValue &&_Value)
	{
		switch (_Value.f_GetTypeID())
		{
		case ESqlValueType::mc_Null: return CPostgresValue();
		case ESqlValueType::mc_Integer8: return int16(_Value.f_GetAsType<int8>());
		case ESqlValueType::mc_Integer16: return _Value.f_GetAsType<int16>();
		case ESqlValueType::mc_Integer32: return _Value.f_GetAsType<int32>();
		case ESqlValueType::mc_Integer64: return _Value.f_GetAsType<int64>();
		case ESqlValueType::mc_UnsignedInteger8: return int16(_Value.f_GetAsType<uint8>());
		case ESqlValueType::mc_UnsignedInteger16: return int32(_Value.f_GetAsType<uint16>());
		case ESqlValueType::mc_UnsignedInteger32: return int64(_Value.f_GetAsType<uint32>());
		case ESqlValueType::mc_UnsignedInteger64:
			{
				uint64 Value = _Value.f_GetAsType<uint64>();
				if (Value > uint64(TCLimitsInt<int64>::mc_Max))
					return DMibErrorDatabaseInstance("PostgreSQL unsigned integer parameter exceeds signed 64-bit database range");

				return int64(Value);
			}
		case ESqlValueType::mc_Float32: return _Value.f_GetAsType<fp32>();
		case ESqlValueType::mc_Float64: return _Value.f_GetAsType<fp64>();
		case ESqlValueType::mc_Text: return fg_Move(_Value.f_GetAsType<NStr::CStr>());
		case ESqlValueType::mc_Blob: return fg_Move(_Value.f_GetAsType<NContainer::CIOByteVector>());
		case ESqlValueType::mc_Boolean: return _Value.f_GetAsType<bool>();
		case ESqlValueType::mc_Time: return CPostgresTimestampTz{.m_Time = fg_Move(_Value.f_GetAsType<NTime::CTime>())};
		case ESqlValueType::mc_UUID: return fg_Move(_Value.f_GetAsType<NCryptography::CUniversallyUniqueIdentifier>());
		case ESqlValueType::mc_Date: return fg_PostgresElement(fg_Move(_Value.f_GetAsType<CSqlDate>()));
		case ESqlValueType::mc_TimeOfDay: return fg_PostgresElement(fg_Move(_Value.f_GetAsType<CSqlTimeOfDay>()));
		case ESqlValueType::mc_Timestamp: return fg_PostgresElement(fg_Move(_Value.f_GetAsType<CSqlTimestamp>()));
		case ESqlValueType::mc_TimestampTz: return fg_PostgresElement(fg_Move(_Value.f_GetAsType<CSqlTimestampTz>()));
		case ESqlValueType::mc_Interval: return fg_PostgresElement(fg_Move(_Value.f_GetAsType<CSqlInterval>()));
		case ESqlValueType::mc_Json: return fg_Move(_Value.f_GetAsType<NEncoding::CJsonOrdered>());
		case ESqlValueType::mc_Jsonb: return fg_Move(_Value.f_GetAsType<NEncoding::CJsonSorted>());
		case ESqlValueType::mc_UnrecognizedBackend: return fg_PostgresElement(fg_Move(_Value.f_GetAsType<CSqlUnrecognizedBackendValue>()));
		case ESqlValueType::mc_Array_Integer16: return fg_PostgresArrayFromSql<int16>(fg_Move(_Value.f_GetAsType<TCSqlArray<int16>>()));
		case ESqlValueType::mc_Array_Integer32: return fg_PostgresArrayFromSql<int32>(fg_Move(_Value.f_GetAsType<TCSqlArray<int32>>()));
		case ESqlValueType::mc_Array_Integer64: return fg_PostgresArrayFromSql<int64>(fg_Move(_Value.f_GetAsType<TCSqlArray<int64>>()));
		case ESqlValueType::mc_Array_Float32: return fg_PostgresArrayFromSql<fp32>(fg_Move(_Value.f_GetAsType<TCSqlArray<fp32>>()));
		case ESqlValueType::mc_Array_Float64: return fg_PostgresArrayFromSql<fp64>(fg_Move(_Value.f_GetAsType<TCSqlArray<fp64>>()));
		case ESqlValueType::mc_Array_Text: return fg_PostgresArrayFromSql<NStr::CStr>(fg_Move(_Value.f_GetAsType<TCSqlArray<NStr::CStr>>()));
		case ESqlValueType::mc_Array_Boolean: return fg_PostgresArrayFromSql<bool>(fg_Move(_Value.f_GetAsType<TCSqlArray<bool>>()));
		case ESqlValueType::mc_Array_Bytes: return fg_PostgresArrayFromSql<NContainer::CIOByteVector>(fg_Move(_Value.f_GetAsType<TCSqlArray<NContainer::CIOByteVector>>()));
		case ESqlValueType::mc_Array_Date: return fg_PostgresArrayFromSql<CPostgresDate>(fg_Move(_Value.f_GetAsType<TCSqlArray<CSqlDate>>()));
		case ESqlValueType::mc_Array_TimeOfDay: return fg_PostgresArrayFromSql<CPostgresTime>(fg_Move(_Value.f_GetAsType<TCSqlArray<CSqlTimeOfDay>>()));
		case ESqlValueType::mc_Array_Timestamp: return fg_PostgresArrayFromSql<CPostgresTimestamp>(fg_Move(_Value.f_GetAsType<TCSqlArray<CSqlTimestamp>>()));
		case ESqlValueType::mc_Array_TimestampTz: return fg_PostgresArrayFromSql<CPostgresTimestampTz>(fg_Move(_Value.f_GetAsType<TCSqlArray<CSqlTimestampTz>>()));
		case ESqlValueType::mc_Array_UUID:
			return fg_PostgresArrayFromSql<NCryptography::CUniversallyUniqueIdentifier>(fg_Move(_Value.f_GetAsType<TCSqlArray<NCryptography::CUniversallyUniqueIdentifier>>()));
		case ESqlValueType::mc_Array_Json: return fg_PostgresArrayFromSql<NEncoding::CJsonOrdered>(fg_Move(_Value.f_GetAsType<TCSqlArray<NEncoding::CJsonOrdered>>()));
		case ESqlValueType::mc_Array_Jsonb: return fg_PostgresArrayFromSql<NEncoding::CJsonSorted>(fg_Move(_Value.f_GetAsType<TCSqlArray<NEncoding::CJsonSorted>>()));
		case ESqlValueType::mc_Array_Interval: return fg_PostgresArrayFromSql<CPostgresInterval>(fg_Move(_Value.f_GetAsType<TCSqlArray<CSqlInterval>>()));
		}

		DMibNeverGetHere;
		return CPostgresValue();
	}

	NConcurrency::TCWrapped<NContainer::TCVector<CPostgresValue>> fg_PostgresValues(NContainer::TCVector<CSqlValue> &&_Values)
	{
		NContainer::TCVector<CPostgresValue> Values;
		Values.f_Reserve(_Values.f_GetLen());
		for (auto &Value : _Values)
		{
			auto WrappedValue = fg_PostgresValue(fg_Move(Value));
			if (!WrappedValue)
				return fg_Move(WrappedValue).f_GetException();

			Values.f_InsertLast(fg_Move(*WrappedValue));
		}

		return Values;
	}

	NConcurrency::TCWrapped<NContainer::TCVector<CPostgresValue>> fg_PostgresValues(NContainer::TCVector<CSqlColumnValue> &&_Values)
	{
		NContainer::TCVector<CPostgresValue> Values;
		Values.f_Reserve(_Values.f_GetLen());
		for (auto &Value : _Values)
		{
			auto WrappedValue = fg_PostgresValue(fg_Move(Value.m_Value));
			if (!WrappedValue)
				return fg_Move(WrappedValue).f_GetException();

			Values.f_InsertLast(fg_Move(*WrappedValue));
		}

		return Values;
	}

	EPostgresValueType fg_PostgresValueType(ESqlValueType _ValueType)
	{
		switch (_ValueType)
		{
		case ESqlValueType::mc_Null: return EPostgresValueType::mc_Null;
		case ESqlValueType::mc_Integer8: return EPostgresValueType::mc_Integer16;
		case ESqlValueType::mc_Integer16: return EPostgresValueType::mc_Integer16;
		case ESqlValueType::mc_Integer32: return EPostgresValueType::mc_Integer32;
		case ESqlValueType::mc_Integer64: return EPostgresValueType::mc_Integer64;
		case ESqlValueType::mc_UnsignedInteger8: return EPostgresValueType::mc_Integer16;
		case ESqlValueType::mc_UnsignedInteger16: return EPostgresValueType::mc_Integer32;
		case ESqlValueType::mc_UnsignedInteger32: return EPostgresValueType::mc_Integer64;
		case ESqlValueType::mc_UnsignedInteger64: return EPostgresValueType::mc_Integer64;
		case ESqlValueType::mc_Float32: return EPostgresValueType::mc_Float32;
		case ESqlValueType::mc_Float64: return EPostgresValueType::mc_Float64;
		case ESqlValueType::mc_Text: return EPostgresValueType::mc_Text;
		case ESqlValueType::mc_Blob: return EPostgresValueType::mc_Bytes;
		case ESqlValueType::mc_Boolean: return EPostgresValueType::mc_Boolean;
		case ESqlValueType::mc_Time: return EPostgresValueType::mc_TimestampTz;
		case ESqlValueType::mc_UUID: return EPostgresValueType::mc_UUID;
		case ESqlValueType::mc_Date: return EPostgresValueType::mc_Date;
		case ESqlValueType::mc_TimeOfDay: return EPostgresValueType::mc_Time;
		case ESqlValueType::mc_Timestamp: return EPostgresValueType::mc_Timestamp;
		case ESqlValueType::mc_TimestampTz: return EPostgresValueType::mc_TimestampTz;
		case ESqlValueType::mc_Interval: return EPostgresValueType::mc_Interval;
		case ESqlValueType::mc_Json: return EPostgresValueType::mc_Json;
		case ESqlValueType::mc_Jsonb: return EPostgresValueType::mc_Jsonb;
		case ESqlValueType::mc_UnrecognizedBackend: return EPostgresValueType::mc_Unrecognized;
		case ESqlValueType::mc_Array_Integer16: return EPostgresValueType::mc_Array_Integer16;
		case ESqlValueType::mc_Array_Integer32: return EPostgresValueType::mc_Array_Integer32;
		case ESqlValueType::mc_Array_Integer64: return EPostgresValueType::mc_Array_Integer64;
		case ESqlValueType::mc_Array_Float32: return EPostgresValueType::mc_Array_Float32;
		case ESqlValueType::mc_Array_Float64: return EPostgresValueType::mc_Array_Float64;
		case ESqlValueType::mc_Array_Text: return EPostgresValueType::mc_Array_Text;
		case ESqlValueType::mc_Array_Boolean: return EPostgresValueType::mc_Array_Boolean;
		case ESqlValueType::mc_Array_Bytes: return EPostgresValueType::mc_Array_Bytes;
		case ESqlValueType::mc_Array_Date: return EPostgresValueType::mc_Array_Date;
		case ESqlValueType::mc_Array_TimeOfDay: return EPostgresValueType::mc_Array_Time;
		case ESqlValueType::mc_Array_Timestamp: return EPostgresValueType::mc_Array_Timestamp;
		case ESqlValueType::mc_Array_TimestampTz: return EPostgresValueType::mc_Array_TimestampTz;
		case ESqlValueType::mc_Array_UUID: return EPostgresValueType::mc_Array_UUID;
		case ESqlValueType::mc_Array_Json: return EPostgresValueType::mc_Array_Json;
		case ESqlValueType::mc_Array_Jsonb: return EPostgresValueType::mc_Array_Jsonb;
		case ESqlValueType::mc_Array_Interval: return EPostgresValueType::mc_Array_Interval;
		}

		DMibNeverGetHere;
		return EPostgresValueType::mc_Null;
	}

	NConcurrency::TCWrapped<int64> fg_PostgresIntegerValue(CPostgresValue const &_Value, NStr::CStr const &_ColumnName)
	{
		switch (_Value.f_GetTypeID())
		{
		case EPostgresValueType::mc_Integer16: return _Value.f_GetAsType<int16>();
		case EPostgresValueType::mc_Integer32: return _Value.f_GetAsType<int32>();
		case EPostgresValueType::mc_Integer64: return _Value.f_GetAsType<int64>();
		default: return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL column '{}' has unexpected integer value type {}") << _ColumnName << uint32(_Value.f_GetTypeID()));
		}
	}

	template <typename tf_CInteger>
	NConcurrency::TCWrapped<CSqlValue> fg_PostgresSqlIntegerValue(CPostgresValue const &_Value, NStr::CStr const &_ColumnName)
	{
		auto WrappedValue = fg_PostgresIntegerValue(_Value, _ColumnName);
		if (!WrappedValue)
			return fg_Move(WrappedValue).f_GetException();

		int64 Value = *WrappedValue;

		if constexpr (NTraits::cIsSigned<tf_CInteger>)
		{
			if (Value < fg_SqlSignedIntegerMin<tf_CInteger>() || Value > fg_SqlSignedIntegerMax<tf_CInteger>())
				return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL column '{}' contains an integer outside target signed type range") << _ColumnName);
		}
		else
		{
			if (Value < 0)
				return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL column '{}' contains a negative value for an unsigned field") << _ColumnName);

			if (uint64(Value) > fg_SqlUnsignedIntegerMax<tf_CInteger>())
				return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL column '{}' contains an integer outside target unsigned type range") << _ColumnName);
		}

		return tf_CInteger(Value);
	}

	template <typename tf_CValue>
	auto fg_PostgresExpectedSqlValue(CPostgresValue &&_Value, CSqlRowFieldMapping const &_Field, EPostgresValueType _ExpectedType, NStr::CStr const &_ExpectedName)
		-> NConcurrency::TCWrapped<CSqlValue>
	{
		if (_Value.f_GetTypeID() != _ExpectedType)
		{
			return DMibErrorDatabaseInstance
				(
					NStr::CStr::CFormat("PostgreSQL column '{}' has unexpected {} value type {}") << _Field.m_ColumnName << _ExpectedName << uint32(_Value.f_GetTypeID())
				)
			;
		}

		return fg_Move(_Value.f_GetAsType<tf_CValue>());
	}

	template <typename tf_CSqlValue, typename tf_CPostgresValue>
	auto fg_PostgresExpectedSqlConvertedValue(CPostgresValue &&_Value, CSqlRowFieldMapping const &_Field, EPostgresValueType _ExpectedType, NStr::CStr const &_ExpectedName)
		-> NConcurrency::TCWrapped<CSqlValue>
	{
		if (_Value.f_GetTypeID() != _ExpectedType)
		{
			return DMibErrorDatabaseInstance
				(
					NStr::CStr::CFormat("PostgreSQL column '{}' has unexpected {} value type {}") << _Field.m_ColumnName << _ExpectedName << uint32(_Value.f_GetTypeID())
				)
			;
		}

		return fg_SqlElement(fg_Move(_Value.f_GetAsType<tf_CPostgresValue>()));
	}

	template <typename tf_CSqlValue, typename tf_CPostgresValue>
	auto fg_PostgresExpectedSqlArrayValue(CPostgresValue &&_Value, CSqlRowFieldMapping const &_Field, EPostgresValueType _ExpectedType, NStr::CStr const &_ExpectedName)
		-> NConcurrency::TCWrapped<CSqlValue>
	{
		if (_Value.f_GetTypeID() != _ExpectedType)
		{
			return DMibErrorDatabaseInstance
				(
					NStr::CStr::CFormat("PostgreSQL column '{}' has unexpected {} value type {}") << _Field.m_ColumnName << _ExpectedName << uint32(_Value.f_GetTypeID())
				)
			;
		}

		return fg_SqlArrayFromPostgres<tf_CSqlValue>(fg_Move(_Value.f_GetAsType<TCPostgresArray<tf_CPostgresValue>>()));
	}

	NConcurrency::TCWrapped<CSqlValue> fg_PostgresSqlValue(CPostgresValue &&_Value, CSqlRowFieldMapping const &_Field)
	{
		if (_Value.f_GetTypeID() == EPostgresValueType::mc_Null)
			return CSqlValue();

		switch (_Field.m_ValueType)
		{
		case ESqlValueType::mc_Integer8: return fg_PostgresSqlIntegerValue<int8>(_Value, _Field.m_ColumnName);
		case ESqlValueType::mc_Integer16: return fg_PostgresSqlIntegerValue<int16>(_Value, _Field.m_ColumnName);
		case ESqlValueType::mc_Integer32: return fg_PostgresSqlIntegerValue<int32>(_Value, _Field.m_ColumnName);
		case ESqlValueType::mc_Integer64: return fg_PostgresSqlIntegerValue<int64>(_Value, _Field.m_ColumnName);
		case ESqlValueType::mc_UnsignedInteger8: return fg_PostgresSqlIntegerValue<uint8>(_Value, _Field.m_ColumnName);
		case ESqlValueType::mc_UnsignedInteger16: return fg_PostgresSqlIntegerValue<uint16>(_Value, _Field.m_ColumnName);
		case ESqlValueType::mc_UnsignedInteger32: return fg_PostgresSqlIntegerValue<uint32>(_Value, _Field.m_ColumnName);
		case ESqlValueType::mc_UnsignedInteger64: return fg_PostgresSqlIntegerValue<uint64>(_Value, _Field.m_ColumnName);
		case ESqlValueType::mc_Float32:
			if (_Value.f_GetTypeID() == EPostgresValueType::mc_Float32)
				return _Value.f_GetAsType<fp32>();
			if (_Value.f_GetTypeID() == EPostgresValueType::mc_Float64)
			{
				fp64 Value = _Value.f_GetAsType<fp64>();
				if (!Value.f_IsNan() && !Value.f_IsInfinity() && (Value < fp64(fp32::fs_LimitMin()) || Value > fp64(fp32::fs_LimitMax())))
					return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL column '{}' contains a floating point value outside target fp32 range") << _Field.m_ColumnName);

				return fp32(Value);
			}

			return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL column '{}' has unexpected float value type {}") << _Field.m_ColumnName << uint32(_Value.f_GetTypeID()));
		case ESqlValueType::mc_Float64:
			if (_Value.f_GetTypeID() == EPostgresValueType::mc_Float32)
				return fp64(_Value.f_GetAsType<fp32>());
			if (_Value.f_GetTypeID() == EPostgresValueType::mc_Float64)
				return _Value.f_GetAsType<fp64>();

			return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL column '{}' has unexpected float value type {}") << _Field.m_ColumnName << uint32(_Value.f_GetTypeID()));
		case ESqlValueType::mc_Text:
			if (_Value.f_GetTypeID() != EPostgresValueType::mc_Text)
				return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL column '{}' has unexpected text value type {}") << _Field.m_ColumnName << uint32(_Value.f_GetTypeID()));

			return fg_Move(_Value.f_GetAsType<NStr::CStr>());
		case ESqlValueType::mc_Blob:
			if (_Value.f_GetTypeID() != EPostgresValueType::mc_Bytes)
				return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL column '{}' has unexpected blob value type {}") << _Field.m_ColumnName << uint32(_Value.f_GetTypeID()));

			return fg_Move(_Value.f_GetAsType<NContainer::CIOByteVector>());
		case ESqlValueType::mc_Boolean:
			if (_Value.f_GetTypeID() != EPostgresValueType::mc_Boolean)
				return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL column '{}' has unexpected boolean value type {}") << _Field.m_ColumnName << uint32(_Value.f_GetTypeID()));

			return CSqlValue(_Value.f_GetAsType<bool>());
		case ESqlValueType::mc_Time:
			if (_Value.f_GetTypeID() == EPostgresValueType::mc_TimestampTz)
				return fg_Move(_Value.f_GetAsType<CPostgresTimestampTz>().m_Time);
			if (_Value.f_GetTypeID() == EPostgresValueType::mc_Timestamp)
				return fg_Move(_Value.f_GetAsType<CPostgresTimestamp>().m_Time);

			return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL column '{}' has unexpected time value type {}") << _Field.m_ColumnName << uint32(_Value.f_GetTypeID()));
		case ESqlValueType::mc_UUID:
			if (_Value.f_GetTypeID() != EPostgresValueType::mc_UUID)
				return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL column '{}' has unexpected UUID value type {}") << _Field.m_ColumnName << uint32(_Value.f_GetTypeID()));

			return fg_Move(_Value.f_GetAsType<NCryptography::CUniversallyUniqueIdentifier>());
		case ESqlValueType::mc_Date:
			if (_Value.f_GetTypeID() != EPostgresValueType::mc_Date)
				return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL column '{}' has unexpected date value type {}") << _Field.m_ColumnName << uint32(_Value.f_GetTypeID()));

			return fg_SqlElement(fg_Move(_Value.f_GetAsType<CPostgresDate>()));
		case ESqlValueType::mc_TimeOfDay:
			if (_Value.f_GetTypeID() != EPostgresValueType::mc_Time)
				return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL column '{}' has unexpected time value type {}") << _Field.m_ColumnName << uint32(_Value.f_GetTypeID()));

			return fg_SqlElement(fg_Move(_Value.f_GetAsType<CPostgresTime>()));
		case ESqlValueType::mc_Timestamp:
			if (_Value.f_GetTypeID() != EPostgresValueType::mc_Timestamp)
				return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL column '{}' has unexpected timestamp value type {}") << _Field.m_ColumnName << uint32(_Value.f_GetTypeID()));

			return fg_SqlElement(fg_Move(_Value.f_GetAsType<CPostgresTimestamp>()));
		case ESqlValueType::mc_TimestampTz:
			if (_Value.f_GetTypeID() != EPostgresValueType::mc_TimestampTz)
			{
				return DMibErrorDatabaseInstance
					(
						NStr::CStr::CFormat("PostgreSQL column '{}' has unexpected timestamptz value type {}") << _Field.m_ColumnName << uint32(_Value.f_GetTypeID())
					)
				;
			}

			return fg_SqlElement(fg_Move(_Value.f_GetAsType<CPostgresTimestampTz>()));
		case ESqlValueType::mc_Interval:
			if (_Value.f_GetTypeID() != EPostgresValueType::mc_Interval)
				return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL column '{}' has unexpected interval value type {}") << _Field.m_ColumnName << uint32(_Value.f_GetTypeID()));

			return fg_SqlElement(fg_Move(_Value.f_GetAsType<CPostgresInterval>()));
		case ESqlValueType::mc_Json:
			if (_Value.f_GetTypeID() != EPostgresValueType::mc_Json)
				return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL column '{}' has unexpected JSON value type {}") << _Field.m_ColumnName << uint32(_Value.f_GetTypeID()));

			return fg_Move(_Value.f_GetAsType<NEncoding::CJsonOrdered>());
		case ESqlValueType::mc_Jsonb:
			if (_Value.f_GetTypeID() != EPostgresValueType::mc_Jsonb)
				return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL column '{}' has unexpected JSONB value type {}") << _Field.m_ColumnName << uint32(_Value.f_GetTypeID()));

			return fg_Move(_Value.f_GetAsType<NEncoding::CJsonSorted>());
		case ESqlValueType::mc_UnrecognizedBackend:
			if (_Value.f_GetTypeID() != EPostgresValueType::mc_Unrecognized)
			{
				return DMibErrorDatabaseInstance
					(
						NStr::CStr::CFormat("PostgreSQL column '{}' has unexpected unrecognized value type {}") << _Field.m_ColumnName << uint32(_Value.f_GetTypeID())
					)
				;
			}

			return fg_SqlElement(fg_Move(_Value.f_GetAsType<CPostgresUnrecognizedValue>()));
		case ESqlValueType::mc_Array_Integer16: return fg_PostgresExpectedSqlArrayValue<int16, int16>(fg_Move(_Value), _Field, EPostgresValueType::mc_Array_Integer16, "smallint array");
		case ESqlValueType::mc_Array_Integer32: return fg_PostgresExpectedSqlArrayValue<int32, int32>(fg_Move(_Value), _Field, EPostgresValueType::mc_Array_Integer32, "integer array");
		case ESqlValueType::mc_Array_Integer64: return fg_PostgresExpectedSqlArrayValue<int64, int64>(fg_Move(_Value), _Field, EPostgresValueType::mc_Array_Integer64, "bigint array");
		case ESqlValueType::mc_Array_Float32: return fg_PostgresExpectedSqlArrayValue<fp32, fp32>(fg_Move(_Value), _Field, EPostgresValueType::mc_Array_Float32, "real array");
		case ESqlValueType::mc_Array_Float64: return fg_PostgresExpectedSqlArrayValue<fp64, fp64>(fg_Move(_Value), _Field, EPostgresValueType::mc_Array_Float64, "double precision array");
		case ESqlValueType::mc_Array_Text: return fg_PostgresExpectedSqlArrayValue<NStr::CStr, NStr::CStr>(fg_Move(_Value), _Field, EPostgresValueType::mc_Array_Text, "text array");
		case ESqlValueType::mc_Array_Boolean: return fg_PostgresExpectedSqlArrayValue<bool, bool>(fg_Move(_Value), _Field, EPostgresValueType::mc_Array_Boolean, "boolean array");
		case ESqlValueType::mc_Array_Bytes:
			return fg_PostgresExpectedSqlArrayValue<NContainer::CIOByteVector, NContainer::CIOByteVector>(fg_Move(_Value), _Field, EPostgresValueType::mc_Array_Bytes, "bytea array");
		case ESqlValueType::mc_Array_Date: return fg_PostgresExpectedSqlArrayValue<CSqlDate, CPostgresDate>(fg_Move(_Value), _Field, EPostgresValueType::mc_Array_Date, "date array");
		case ESqlValueType::mc_Array_TimeOfDay:
			return fg_PostgresExpectedSqlArrayValue<CSqlTimeOfDay, CPostgresTime>(fg_Move(_Value), _Field, EPostgresValueType::mc_Array_Time, "time array");
		case ESqlValueType::mc_Array_Timestamp:
			return fg_PostgresExpectedSqlArrayValue<CSqlTimestamp, CPostgresTimestamp>(fg_Move(_Value), _Field, EPostgresValueType::mc_Array_Timestamp, "timestamp array");
		case ESqlValueType::mc_Array_TimestampTz:
			return fg_PostgresExpectedSqlArrayValue<CSqlTimestampTz, CPostgresTimestampTz>(fg_Move(_Value), _Field, EPostgresValueType::mc_Array_TimestampTz, "timestamptz array");
		case ESqlValueType::mc_Array_UUID:
			return fg_PostgresExpectedSqlArrayValue<NCryptography::CUniversallyUniqueIdentifier, NCryptography::CUniversallyUniqueIdentifier>
				(
					fg_Move(_Value)
					, _Field
					, EPostgresValueType::mc_Array_UUID
					, "UUID array"
				)
			;
		case ESqlValueType::mc_Array_Json:
			return fg_PostgresExpectedSqlArrayValue<NEncoding::CJsonOrdered, NEncoding::CJsonOrdered>(fg_Move(_Value), _Field, EPostgresValueType::mc_Array_Json, "JSON array");
		case ESqlValueType::mc_Array_Jsonb:
			return fg_PostgresExpectedSqlArrayValue<NEncoding::CJsonSorted, NEncoding::CJsonSorted>(fg_Move(_Value), _Field, EPostgresValueType::mc_Array_Jsonb, "JSONB array");
		case ESqlValueType::mc_Array_Interval:
			return fg_PostgresExpectedSqlArrayValue<CSqlInterval, CPostgresInterval>(fg_Move(_Value), _Field, EPostgresValueType::mc_Array_Interval, "interval array");
		case ESqlValueType::mc_Null: return {};
		}

		DMibNeverGetHere;
		return {};
	}

	ESqlValueType fg_PostgresSqlValueTypeForBackendType(EPostgresValueType _Type)
	{
		switch (_Type)
		{
		case EPostgresValueType::mc_Null: return ESqlValueType::mc_Null;
		case EPostgresValueType::mc_Integer16: return ESqlValueType::mc_Integer16;
		case EPostgresValueType::mc_Integer32: return ESqlValueType::mc_Integer32;
		case EPostgresValueType::mc_Integer64: return ESqlValueType::mc_Integer64;
		case EPostgresValueType::mc_Float32: return ESqlValueType::mc_Float32;
		case EPostgresValueType::mc_Float64: return ESqlValueType::mc_Float64;
		case EPostgresValueType::mc_Text:
		case EPostgresValueType::mc_Varchar:
			return ESqlValueType::mc_Text;
		case EPostgresValueType::mc_Boolean: return ESqlValueType::mc_Boolean;
		case EPostgresValueType::mc_Bytes: return ESqlValueType::mc_Blob;
		case EPostgresValueType::mc_Date: return ESqlValueType::mc_Date;
		case EPostgresValueType::mc_Time: return ESqlValueType::mc_TimeOfDay;
		case EPostgresValueType::mc_Timestamp: return ESqlValueType::mc_Timestamp;
		case EPostgresValueType::mc_TimestampTz: return ESqlValueType::mc_TimestampTz;
		case EPostgresValueType::mc_UUID: return ESqlValueType::mc_UUID;
		case EPostgresValueType::mc_Json: return ESqlValueType::mc_Json;
		case EPostgresValueType::mc_Jsonb: return ESqlValueType::mc_Jsonb;
		case EPostgresValueType::mc_Interval: return ESqlValueType::mc_Interval;
		case EPostgresValueType::mc_Array_Integer16: return ESqlValueType::mc_Array_Integer16;
		case EPostgresValueType::mc_Array_Integer32: return ESqlValueType::mc_Array_Integer32;
		case EPostgresValueType::mc_Array_Integer64: return ESqlValueType::mc_Array_Integer64;
		case EPostgresValueType::mc_Array_Float32: return ESqlValueType::mc_Array_Float32;
		case EPostgresValueType::mc_Array_Float64: return ESqlValueType::mc_Array_Float64;
		case EPostgresValueType::mc_Array_Text:
		case EPostgresValueType::mc_Array_Varchar:
			return ESqlValueType::mc_Array_Text;
		case EPostgresValueType::mc_Array_Boolean: return ESqlValueType::mc_Array_Boolean;
		case EPostgresValueType::mc_Array_Bytes: return ESqlValueType::mc_Array_Bytes;
		case EPostgresValueType::mc_Array_Date: return ESqlValueType::mc_Array_Date;
		case EPostgresValueType::mc_Array_Time: return ESqlValueType::mc_Array_TimeOfDay;
		case EPostgresValueType::mc_Array_Timestamp: return ESqlValueType::mc_Array_Timestamp;
		case EPostgresValueType::mc_Array_TimestampTz: return ESqlValueType::mc_Array_TimestampTz;
		case EPostgresValueType::mc_Array_UUID: return ESqlValueType::mc_Array_UUID;
		case EPostgresValueType::mc_Array_Json: return ESqlValueType::mc_Array_Json;
		case EPostgresValueType::mc_Array_Jsonb: return ESqlValueType::mc_Array_Jsonb;
		case EPostgresValueType::mc_Array_Interval: return ESqlValueType::mc_Array_Interval;
		case EPostgresValueType::mc_Unrecognized: return ESqlValueType::mc_UnrecognizedBackend;
		}

		return ESqlValueType::mc_UnrecognizedBackend;
	}

	CSqlValue fg_PostgresSqlValueRaw(CPostgresValue &&_Value)
	{
		switch (_Value.f_GetTypeID())
		{
		case EPostgresValueType::mc_Null: return {};
		case EPostgresValueType::mc_Integer16: return _Value.f_GetAsType<int16>();
		case EPostgresValueType::mc_Integer32: return _Value.f_GetAsType<int32>();
		case EPostgresValueType::mc_Integer64: return _Value.f_GetAsType<int64>();
		case EPostgresValueType::mc_Float32: return _Value.f_GetAsType<fp32>();
		case EPostgresValueType::mc_Float64: return _Value.f_GetAsType<fp64>();
		case EPostgresValueType::mc_Text:
		case EPostgresValueType::mc_Varchar:
			return fg_Move(_Value.f_GetAsType<NStr::CStr>());
		case EPostgresValueType::mc_Boolean: return _Value.f_GetAsType<bool>();
		case EPostgresValueType::mc_Bytes: return fg_Move(_Value.f_GetAsType<NContainer::CIOByteVector>());
		case EPostgresValueType::mc_Date: return fg_SqlElement(fg_Move(_Value.f_GetAsType<CPostgresDate>()));
		case EPostgresValueType::mc_Time: return fg_SqlElement(fg_Move(_Value.f_GetAsType<CPostgresTime>()));
		case EPostgresValueType::mc_Timestamp: return fg_SqlElement(fg_Move(_Value.f_GetAsType<CPostgresTimestamp>()));
		case EPostgresValueType::mc_TimestampTz: return fg_SqlElement(fg_Move(_Value.f_GetAsType<CPostgresTimestampTz>()));
		case EPostgresValueType::mc_UUID: return fg_Move(_Value.f_GetAsType<NCryptography::CUniversallyUniqueIdentifier>());
		case EPostgresValueType::mc_Json: return fg_Move(_Value.f_GetAsType<NEncoding::CJsonOrdered>());
		case EPostgresValueType::mc_Jsonb: return fg_Move(_Value.f_GetAsType<NEncoding::CJsonSorted>());
		case EPostgresValueType::mc_Interval: return fg_SqlElement(fg_Move(_Value.f_GetAsType<CPostgresInterval>()));
		case EPostgresValueType::mc_Unrecognized: return fg_SqlElement(fg_Move(_Value.f_GetAsType<CPostgresUnrecognizedValue>()));
		case EPostgresValueType::mc_Array_Integer16: return fg_SqlArrayFromPostgres<int16>(fg_Move(_Value.f_GetAsType<TCPostgresArray<int16>>()));
		case EPostgresValueType::mc_Array_Integer32: return fg_SqlArrayFromPostgres<int32>(fg_Move(_Value.f_GetAsType<TCPostgresArray<int32>>()));
		case EPostgresValueType::mc_Array_Integer64: return fg_SqlArrayFromPostgres<int64>(fg_Move(_Value.f_GetAsType<TCPostgresArray<int64>>()));
		case EPostgresValueType::mc_Array_Float32: return fg_SqlArrayFromPostgres<fp32>(fg_Move(_Value.f_GetAsType<TCPostgresArray<fp32>>()));
		case EPostgresValueType::mc_Array_Float64: return fg_SqlArrayFromPostgres<fp64>(fg_Move(_Value.f_GetAsType<TCPostgresArray<fp64>>()));
		case EPostgresValueType::mc_Array_Text:
		case EPostgresValueType::mc_Array_Varchar:
			return fg_SqlArrayFromPostgres<NStr::CStr>(fg_Move(_Value.f_GetAsType<TCPostgresArray<NStr::CStr>>()));
		case EPostgresValueType::mc_Array_Boolean: return fg_SqlArrayFromPostgres<bool>(fg_Move(_Value.f_GetAsType<TCPostgresArray<bool>>()));
		case EPostgresValueType::mc_Array_Bytes: return fg_SqlArrayFromPostgres<NContainer::CIOByteVector>(fg_Move(_Value.f_GetAsType<TCPostgresArray<NContainer::CIOByteVector>>()));
		case EPostgresValueType::mc_Array_Date: return fg_SqlArrayFromPostgres<CSqlDate>(fg_Move(_Value.f_GetAsType<TCPostgresArray<CPostgresDate>>()));
		case EPostgresValueType::mc_Array_Time: return fg_SqlArrayFromPostgres<CSqlTimeOfDay>(fg_Move(_Value.f_GetAsType<TCPostgresArray<CPostgresTime>>()));
		case EPostgresValueType::mc_Array_Timestamp: return fg_SqlArrayFromPostgres<CSqlTimestamp>(fg_Move(_Value.f_GetAsType<TCPostgresArray<CPostgresTimestamp>>()));
		case EPostgresValueType::mc_Array_TimestampTz: return fg_SqlArrayFromPostgres<CSqlTimestampTz>(fg_Move(_Value.f_GetAsType<TCPostgresArray<CPostgresTimestampTz>>()));
		case EPostgresValueType::mc_Array_UUID:
			return fg_SqlArrayFromPostgres<NCryptography::CUniversallyUniqueIdentifier>(fg_Move(_Value.f_GetAsType<TCPostgresArray<NCryptography::CUniversallyUniqueIdentifier>>()));
		case EPostgresValueType::mc_Array_Json: return fg_SqlArrayFromPostgres<NEncoding::CJsonOrdered>(fg_Move(_Value.f_GetAsType<TCPostgresArray<NEncoding::CJsonOrdered>>()));
		case EPostgresValueType::mc_Array_Jsonb: return fg_SqlArrayFromPostgres<NEncoding::CJsonSorted>(fg_Move(_Value.f_GetAsType<TCPostgresArray<NEncoding::CJsonSorted>>()));
		case EPostgresValueType::mc_Array_Interval: return fg_SqlArrayFromPostgres<CSqlInterval>(fg_Move(_Value.f_GetAsType<TCPostgresArray<CPostgresInterval>>()));
		}

		return {};
	}

	NContainer::TCVector<CSqlRawColumnDescription> fg_PostgresRawColumns(CPostgresRowDescription const &_Description)
	{
		NContainer::TCVector<CSqlRawColumnDescription> Columns;
		Columns.f_Reserve(_Description.m_Fields.f_GetLen());
		for (auto const &Field : _Description.m_Fields)
		{
			CSqlRawColumnDescription Column;
			Column.m_Name = Field.m_Name;
			Column.m_BackendTypeID = Field.m_TypeOID;
			Column.m_ValueType = fg_PostgresSqlValueTypeForBackendType(EPostgresValueType(Field.m_TypeOID));
			Columns.f_InsertLast(fg_Move(Column));
		}

		return Columns;
	}

	CSqlRawRow fg_PostgresRawRow(CPostgresDataRow &&_Row)
	{
		CSqlRawRow RawRow;
		RawRow.m_Values.f_Reserve(_Row.m_Values.f_GetLen());
		for (auto &Value : _Row.m_Values)
			RawRow.m_Values.f_InsertLast(fg_PostgresSqlValueRaw(fg_Move(Value)));

		return RawRow;
	}

	CSqlRawResult fg_PostgresRawResult(CPostgresQueryResult &&_QueryResult)
	{
		CSqlRawResult Result;
		if (_QueryResult.m_RowDescription)
			Result.m_Columns = fg_PostgresRawColumns(*_QueryResult.m_RowDescription);

		Result.m_Rows.f_Reserve(_QueryResult.m_Rows.f_GetLen());
		for (auto &Row : _QueryResult.m_Rows)
			Result.m_Rows.f_InsertLast(fg_PostgresRawRow(fg_Move(Row)));

		return Result;
	}

	NConcurrency::TCWrapped<CSqlRowDataPointer> fg_PostgresMapRow(CPostgresDataRow &&_Row, CSqlRowMapping const &_Mapping)
	{
		if (_Row.m_Values.f_GetLen() != _Mapping.m_Fields.f_GetLen())
		{
			return DMibErrorDatabaseInstance
				(
					NStr::CStr::CFormat("PostgreSQL row value count {} does not match mapping field count {}") << _Row.m_Values.f_GetLen() << _Mapping.m_Fields.f_GetLen()
				)
			;
		}

		auto pRow = _Mapping.f_CreateRow();
		for (umint iField = 0; iField < _Mapping.m_Fields.f_GetLen(); ++iField)
		{
			auto const &Field = _Mapping.m_Fields[iField];
			auto *pMember = reinterpret_cast<uint8 *>(pRow.f_Get()) + Field.m_Offset;
			auto &Value = _Row.m_Values[iField];
			auto WrappedSqlValue = fg_PostgresSqlValue(fg_Move(Value), Field);
			if (!WrappedSqlValue)
				return fg_Move(WrappedSqlValue).f_GetException();

			if (auto pException = Field.m_fSetValue(pMember, fg_Move(*WrappedSqlValue), Field.m_ColumnName))
				return pException;
		}

		return fg_Move(pRow);
	}
}
