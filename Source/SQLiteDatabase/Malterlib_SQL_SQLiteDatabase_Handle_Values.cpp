// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_SQLiteDatabase_Internal.h"

#include "../Malterlib_SQL_SQLite_Init.h"

namespace NMib::NSQL::NPrivate
{
	// Use YYYY-MM-DD HH:MM:SS with up to nine fractional digits. Omit the fraction for whole seconds so they match CURRENT_TIMESTAMP.
	// Years need four digits for text comparisons to preserve time order.
	static bool fsg_SqliteFormatTime(NTime::CTime const &_Time, NStr::CStr &o_Text)
	{
		using namespace NStr;

		// Formatting an invalid default-constructed time would store a valid time.
		if (!_Time.f_IsValid())
			return false;

		NTime::CTimeConvert::CDateTime DateTime;
		NTime::CTimeConvert(NTime::CTime::fs_Create(_Time.f_GetSeconds())).f_ExtractDateTime(DateTime);
		if (DateTime.m_Year < 0 || DateTime.m_Year > 9999)
			return false;

		o_Text
			= "{sj4,sf0}-{sj2,sf0}-{sj2,sf0} {sj2,sf0}:{sj2,sf0}:{sj2,sf0}"_f
			<< DateTime.m_Year
			<< DateTime.m_Month
			<< DateTime.m_DayOfMonth
			<< DateTime.m_Hour
			<< DateTime.m_Minute
			<< DateTime.m_Second
		;

		int32 Nanoseconds = (_Time.f_GetFraction() * 1000000000.0).f_ToIntRound();
		if (Nanoseconds > 999999999)
			Nanoseconds = 999999999;

		if (Nanoseconds == 0)
			return true;

		ch8 Digits[10];
		for (umint iDigit = 9; iDigit-- > 0;)
		{
			Digits[iDigit] = ch8('0' + Nanoseconds % 10);
			Nanoseconds /= 10;
		}

		umint nDigits = 9;
		while (Digits[nDigits - 1] == '0')
			--nDigits;
		Digits[nDigits] = 0;

		o_Text += ".";
		o_Text += Digits;

		return true;
	}

	// Parse YYYY-MM-DD HH:MM:SS and validate its fields because defaults and raw SQL can store arbitrary text.
	static bool fsg_SqliteParseTimeSeconds(NTime::CTime &o_Time, NStr::CStr const &_Text)
	{
		ch8 const *pChar = _Text.f_GetStr();
		auto fParseNumber = [&](umint _nDigits, int32 &o_Value)
			{
				o_Value = 0;
				for (umint iDigit = 0; iDigit < _nDigits; ++iDigit)
				{
					if (*pChar < '0' || *pChar > '9')
						return false;

					o_Value = o_Value * 10 + (*pChar++ - '0');
				}

				return true;
			}
		;
		auto fParseSeparator = [&](ch8 _Separator)
			{
				if (*pChar != _Separator)
					return false;

				++pChar;
				return true;
			}
		;

		int32 Year;
		int32 Month;
		int32 Day;
		int32 Hour;
		int32 Minute;
		int32 Second;
		if
		(
			!fParseNumber(4, Year)
			|| !fParseSeparator('-')
			|| !fParseNumber(2, Month)
			|| !fParseSeparator('-')
			|| !fParseNumber(2, Day)
			|| !fParseSeparator(' ')
			|| !fParseNumber(2, Hour)
			|| !fParseSeparator(':')
			|| !fParseNumber(2, Minute)
			|| !fParseSeparator(':')
			|| !fParseNumber(2, Second)
			|| *pChar
		)
		{
			return false;
		}

		constexpr int32 c_DaysInMonth[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
		if (Month < 1 || Month > 12 || Hour > 23 || Minute > 59 || Second > 59)
			return false;

		bool bLeapYear = (Year % 4 == 0 && Year % 100 != 0) || Year % 400 == 0;
		int32 nDays = c_DaysInMonth[Month - 1] + (Month == 2 && bLeapYear ? 1 : 0);
		if (Day < 1 || Day > nDays)
			return false;

		o_Time = NTime::CTimeConvert::fs_CreateTime(Year, Month, Day, Hour, Minute, Second, 0.0);

		return true;
	}

	// SQL compares the stored text. Values written by defaults or raw SQL must follow fsg_SqliteFormatTime to compare equal to bound times.
	static bool fsg_SqliteParseTime(NTime::CTime &o_Time, NStr::CStr const &_Text)
	{
		aint iFraction = _Text.f_FindChar('.');
		if (!fsg_SqliteParseTimeSeconds(o_Time, iFraction >= 0 ? _Text.f_Left(umint(iFraction)) : _Text))
			return false;

		if (iFraction < 0)
			return true;

		ch8 const *pFraction = _Text.f_GetStr() + iFraction;
		if (!pFraction[1])
			return false;

		int64 Nanoseconds = 0;
		umint nDigits = 0;
		for (ch8 const *pChar = pFraction + 1; *pChar; ++pChar)
		{
			if (*pChar < '0' || *pChar > '9')
				return false;

			if (nDigits < 9)
			{
				Nanoseconds = Nanoseconds * 10 + (*pChar - '0');
				++nDigits;
			}
		}

		for (; nDigits < 9; ++nDigits)
			Nanoseconds *= 10;

		o_Time.f_SetFraction(fp64(Nanoseconds) / 1000000000.0);

		return true;
	}

	NConcurrency::TCWrapped<void> CSQLiteDatabaseHandle::fp_BindValues(sqlite3_stmt &_Statement, NContainer::TCVector<CSqlValue> const &_Values)
	{
		// SQLite binds NULL to missing values, so require a value for every index, including those skipped by numbered placeholders.
		if (umint(sqlite3_bind_parameter_count(&_Statement)) != _Values.f_GetLen())
		{
			co_return DMibErrorDatabaseInstance
				(
					NStr::CStr::CFormat("SQLite statement expects {} bound parameter(s) but {} were provided") << umint(sqlite3_bind_parameter_count(&_Statement)) << _Values.f_GetLen()
				)
			;
		}

		for (umint iValue = 0; iValue < _Values.f_GetLen(); ++iValue)
			co_await fp_BindValue(_Statement, iValue + 1, _Values[iValue]);

		co_return {};
	}

	NConcurrency::TCWrapped<void> CSQLiteDatabaseHandle::fp_BindValues(sqlite3_stmt &_Statement, NContainer::TCVector<CSqlColumnValue> const &_Values)
	{
		if (umint(sqlite3_bind_parameter_count(&_Statement)) != _Values.f_GetLen())
		{
			co_return DMibErrorDatabaseInstance
				(
					NStr::CStr::CFormat("SQLite statement expects {} bound parameter(s) but {} were provided") << umint(sqlite3_bind_parameter_count(&_Statement)) << _Values.f_GetLen()
				)
			;
		}

		for (umint iValue = 0; iValue < _Values.f_GetLen(); ++iValue)
			co_await fp_BindValue(_Statement, iValue + 1, _Values[iValue].m_Value);

		co_return {};
	}

	NConcurrency::TCWrapped<void> CSQLiteDatabaseHandle::fp_BindValue(sqlite3_stmt &_Statement, umint _iParam, CSqlValue const &_Value)
	{
		auto Result = SQLITE_OK;
		switch (_Value.f_GetTypeID())
		{
		case ESqlValueType::mc_Null: Result = sqlite3_bind_null(&_Statement, int(_iParam)); break;
		case ESqlValueType::mc_Integer8: Result = sqlite3_bind_int64(&_Statement, int(_iParam), _Value.f_GetAsType<int8>()); break;
		case ESqlValueType::mc_Integer16: Result = sqlite3_bind_int64(&_Statement, int(_iParam), _Value.f_GetAsType<int16>()); break;
		case ESqlValueType::mc_Integer32: Result = sqlite3_bind_int64(&_Statement, int(_iParam), _Value.f_GetAsType<int32>()); break;
		case ESqlValueType::mc_Integer64: Result = sqlite3_bind_int64(&_Statement, int(_iParam), _Value.f_GetAsType<int64>()); break;
		case ESqlValueType::mc_UnsignedInteger8: Result = sqlite3_bind_int64(&_Statement, int(_iParam), _Value.f_GetAsType<uint8>()); break;
		case ESqlValueType::mc_UnsignedInteger16: Result = sqlite3_bind_int64(&_Statement, int(_iParam), _Value.f_GetAsType<uint16>()); break;
		case ESqlValueType::mc_UnsignedInteger32: Result = sqlite3_bind_int64(&_Statement, int(_iParam), _Value.f_GetAsType<uint32>()); break;
		case ESqlValueType::mc_UnsignedInteger64:
			{
				uint64 Value = _Value.f_GetAsType<uint64>();
				if (Value > uint64(TCLimitsInt<int64>::mc_Max))
					co_return DMibErrorDatabaseInstance("SQLite unsigned integer parameter exceeds signed 64-bit database range");

				Result = sqlite3_bind_int64(&_Statement, int(_iParam), int64(Value));
				break;
			}
		case ESqlValueType::mc_Float32:
		case ESqlValueType::mc_Float64:
			{
				fp64 Value = _Value.f_GetTypeID() == ESqlValueType::mc_Float32 ? fp64(_Value.f_GetAsType<fp32>()) : _Value.f_GetAsType<fp64>();
				// SQLite stores NaN as NULL, which would read back as a missing value.
				if (Value.f_IsNan())
					co_return DMibErrorDatabaseInstance("SQLite cannot store a NaN floating point value");

				Result = sqlite3_bind_double(&_Statement, int(_iParam), Value.f_Get());
				break;
			}
		case ESqlValueType::mc_Text:
			{
				auto const &Value = _Value.f_GetAsType<NStr::CStr>();
				Result = sqlite3_bind_text64(&_Statement, int(_iParam), Value.f_GetStr(), sqlite3_uint64(Value.f_GetLen()), SQLITE_TRANSIENT, SQLITE_UTF8);
				break;
			}
		case ESqlValueType::mc_Blob:
			{
				auto const &Value = _Value.f_GetAsType<NContainer::CIOByteVector>();
				// SQLite binds a null data pointer as SQL NULL even for a zero-length blob.
				if (Value.f_IsEmpty())
					Result = sqlite3_bind_zeroblob(&_Statement, int(_iParam), 0);
				else
					Result = sqlite3_bind_blob64(&_Statement, int(_iParam), Value.f_GetArray(), sqlite3_uint64(Value.f_GetLen()), SQLITE_TRANSIENT);
				break;
			}
		case ESqlValueType::mc_Boolean: Result = sqlite3_bind_int(&_Statement, int(_iParam), _Value.f_GetAsType<bool>() ? 1 : 0); break;
		case ESqlValueType::mc_Time:
			{
				NStr::CStr Value;
				if (!fsg_SqliteFormatTime(_Value.f_GetAsType<NTime::CTime>(), Value))
					co_return DMibErrorDatabaseInstance("SQLite time values must be valid and have a year between 0 and 9999");

				Result = sqlite3_bind_text(&_Statement, int(_iParam), Value.f_GetStr(), -1, SQLITE_TRANSIENT);
				break;
			}
		case ESqlValueType::mc_UUID:
		case ESqlValueType::mc_Date:
		case ESqlValueType::mc_TimeOfDay:
		case ESqlValueType::mc_Timestamp:
		case ESqlValueType::mc_TimestampTz:
		case ESqlValueType::mc_Interval:
		case ESqlValueType::mc_Json:
		case ESqlValueType::mc_Jsonb:
		case ESqlValueType::mc_UnrecognizedBackend:
		case ESqlValueType::mc_Array_Integer16:
		case ESqlValueType::mc_Array_Integer32:
		case ESqlValueType::mc_Array_Integer64:
		case ESqlValueType::mc_Array_Float32:
		case ESqlValueType::mc_Array_Float64:
		case ESqlValueType::mc_Array_Text:
		case ESqlValueType::mc_Array_Boolean:
		case ESqlValueType::mc_Array_Bytes:
		case ESqlValueType::mc_Array_Date:
		case ESqlValueType::mc_Array_TimeOfDay:
		case ESqlValueType::mc_Array_Timestamp:
		case ESqlValueType::mc_Array_TimestampTz:
		case ESqlValueType::mc_Array_UUID:
		case ESqlValueType::mc_Array_Json:
		case ESqlValueType::mc_Array_Jsonb:
		case ESqlValueType::mc_Array_Interval:
			co_return fg_SqliteUnsupportedValueTypeError(_Value.f_GetTypeID());
		}

		if (Result != SQLITE_OK)
			co_return fg_SqliteError(mp_pDatabase, "Failed to bind SQLite parameter");

		co_return {};
	}

	NConcurrency::TCWrapped<CSqlValue> fg_SqliteColumnValue(sqlite3_stmt &_Statement, int _iColumn, CSqlRowFieldMapping const &_Field)
	{
		int StorageClass = sqlite3_column_type(&_Statement, _iColumn);
		if (StorageClass == SQLITE_NULL)
			return CSqlValue();

		switch (_Field.m_ValueType)
		{
		case ESqlValueType::mc_Integer8:
		case ESqlValueType::mc_Integer16:
		case ESqlValueType::mc_Integer32:
		case ESqlValueType::mc_Integer64:
		case ESqlValueType::mc_UnsignedInteger8:
		case ESqlValueType::mc_UnsignedInteger16:
		case ESqlValueType::mc_UnsignedInteger32:
		case ESqlValueType::mc_UnsignedInteger64:
		case ESqlValueType::mc_Boolean:
			// sqlite3_column_int64 clamps a REAL, including overflowed arithmetic, and converts TEXT to its integer prefix or zero.
			if (StorageClass != SQLITE_INTEGER)
				return DMibErrorDatabaseInstance(NStr::CStr::CFormat("SQLite column '{}' contains a non-integer value for an integer field") << _Field.m_ColumnName);
			break;
		case ESqlValueType::mc_Float32:
		case ESqlValueType::mc_Float64:
			// sqlite3_column_double converts TEXT and BLOB values to a numeric prefix or zero.
			if (StorageClass != SQLITE_INTEGER && StorageClass != SQLITE_FLOAT)
				return DMibErrorDatabaseInstance(NStr::CStr::CFormat("SQLite column '{}' contains a non-numeric value for a floating point field") << _Field.m_ColumnName);
			break;
		default: break;
		}

		switch (_Field.m_ValueType)
		{
		case ESqlValueType::mc_Integer8:
			{
				int64 Value = sqlite3_column_int64(&_Statement, _iColumn);
				if (Value < fg_SqlSignedIntegerMin<int8>() || Value > fg_SqlSignedIntegerMax<int8>())
					return DMibErrorDatabaseInstance(NStr::CStr::CFormat("SQLite column '{}' contains an integer outside target signed type range") << _Field.m_ColumnName);

				return int8(Value);
			}
		case ESqlValueType::mc_Integer16:
			{
				int64 Value = sqlite3_column_int64(&_Statement, _iColumn);
				if (Value < fg_SqlSignedIntegerMin<int16>() || Value > fg_SqlSignedIntegerMax<int16>())
					return DMibErrorDatabaseInstance(NStr::CStr::CFormat("SQLite column '{}' contains an integer outside target signed type range") << _Field.m_ColumnName);

				return int16(Value);
			}
		case ESqlValueType::mc_Integer32:
			{
				int64 Value = sqlite3_column_int64(&_Statement, _iColumn);
				if (Value < fg_SqlSignedIntegerMin<int32>() || Value > fg_SqlSignedIntegerMax<int32>())
					return DMibErrorDatabaseInstance(NStr::CStr::CFormat("SQLite column '{}' contains an integer outside target signed type range") << _Field.m_ColumnName);

				return int32(Value);
			}
		case ESqlValueType::mc_Integer64: return CSqlValue(int64(sqlite3_column_int64(&_Statement, _iColumn)));
		case ESqlValueType::mc_UnsignedInteger8:
			{
				int64 Value = sqlite3_column_int64(&_Statement, _iColumn);
				if (Value < 0 || uint64(Value) > fg_SqlUnsignedIntegerMax<uint8>())
					return DMibErrorDatabaseInstance(NStr::CStr::CFormat("SQLite column '{}' contains an integer outside target unsigned type range") << _Field.m_ColumnName);

				return uint8(Value);
			}
		case ESqlValueType::mc_UnsignedInteger16:
			{
				int64 Value = sqlite3_column_int64(&_Statement, _iColumn);
				if (Value < 0 || uint64(Value) > fg_SqlUnsignedIntegerMax<uint16>())
					return DMibErrorDatabaseInstance(NStr::CStr::CFormat("SQLite column '{}' contains an integer outside target unsigned type range") << _Field.m_ColumnName);

				return uint16(Value);
			}
		case ESqlValueType::mc_UnsignedInteger32:
			{
				int64 Value = sqlite3_column_int64(&_Statement, _iColumn);
				if (Value < 0 || uint64(Value) > fg_SqlUnsignedIntegerMax<uint32>())
					return DMibErrorDatabaseInstance(NStr::CStr::CFormat("SQLite column '{}' contains an integer outside target unsigned type range") << _Field.m_ColumnName);

				return uint32(Value);
			}
		case ESqlValueType::mc_UnsignedInteger64:
			{
				int64 Value = sqlite3_column_int64(&_Statement, _iColumn);
				if (Value < 0)
					return DMibErrorDatabaseInstance(NStr::CStr::CFormat("SQLite column '{}' contains a negative value for an unsigned field") << _Field.m_ColumnName);

				return uint64(Value);
			}
		case ESqlValueType::mc_Float32:
			{
				fp64 Value = fp64(sqlite3_column_double(&_Statement, _iColumn));
				if (!Value.f_IsNan() && !Value.f_IsInfinity() && (Value < fp64(fp32::fs_LimitMin()) || Value > fp64(fp32::fs_LimitMax())))
					return DMibErrorDatabaseInstance(NStr::CStr::CFormat("SQLite column '{}' contains a floating point value outside target fp32 range") << _Field.m_ColumnName);

				return fp32(Value);
			}
		case ESqlValueType::mc_Float64: return fp64(sqlite3_column_double(&_Statement, _iColumn));
		// SQLite converts other storage classes when reading text and blobs.
		case ESqlValueType::mc_Text:
			{
				auto const *pText = sqlite3_column_text(&_Statement, _iColumn);
				if (!pText)
					return NStr::CStr();

				return NStr::CStr(reinterpret_cast<ch8 const *>(pText), umint(sqlite3_column_bytes(&_Statement, _iColumn)));
			}
		case ESqlValueType::mc_Blob:
			{
				auto const *pData = static_cast<uint8 const *>(sqlite3_column_blob(&_Statement, _iColumn));
				auto nBytes = sqlite3_column_bytes(&_Statement, _iColumn);
				return NContainer::CIOByteVector(pData, umint(nBytes));
			}
		case ESqlValueType::mc_Boolean: return sqlite3_column_int64(&_Statement, _iColumn) != 0;
		case ESqlValueType::mc_Time:
			{
				// The parser receives a NUL-terminated string. An embedded NUL hides the rest of the stored value.
				auto const *pText = sqlite3_column_text(&_Statement, _iColumn);
				NTime::CTime Time;
				if (!pText)
					return DMibErrorDatabaseInstance(NStr::CStr::CFormat("SQLite column '{}' contains an invalid time value") << _Field.m_ColumnName);

				if (!fsg_SqliteParseTime(Time, NStr::CStr(reinterpret_cast<ch8 const *>(pText))))
					return DMibErrorDatabaseInstance(NStr::CStr::CFormat("SQLite column '{}' contains an invalid time value") << _Field.m_ColumnName);

				return Time;
			}
		case ESqlValueType::mc_UUID: return DMibErrorDatabaseInstance(NStr::CStr::CFormat("SQLite column '{}' uses unsupported UUID ORM mapping") << _Field.m_ColumnName);
		case ESqlValueType::mc_Date:
		case ESqlValueType::mc_TimeOfDay:
		case ESqlValueType::mc_Timestamp:
		case ESqlValueType::mc_TimestampTz:
		case ESqlValueType::mc_Interval:
		case ESqlValueType::mc_Json:
		case ESqlValueType::mc_Jsonb:
		case ESqlValueType::mc_UnrecognizedBackend:
		case ESqlValueType::mc_Array_Integer16:
		case ESqlValueType::mc_Array_Integer32:
		case ESqlValueType::mc_Array_Integer64:
		case ESqlValueType::mc_Array_Float32:
		case ESqlValueType::mc_Array_Float64:
		case ESqlValueType::mc_Array_Text:
		case ESqlValueType::mc_Array_Boolean:
		case ESqlValueType::mc_Array_Bytes:
		case ESqlValueType::mc_Array_Date:
		case ESqlValueType::mc_Array_TimeOfDay:
		case ESqlValueType::mc_Array_Timestamp:
		case ESqlValueType::mc_Array_TimestampTz:
		case ESqlValueType::mc_Array_UUID:
		case ESqlValueType::mc_Array_Json:
		case ESqlValueType::mc_Array_Jsonb:
		case ESqlValueType::mc_Array_Interval:
			return DMibErrorDatabaseInstance(NStr::CStr::CFormat("SQLite column '{}' uses unsupported PostgreSQL-specific ORM mapping") << _Field.m_ColumnName);
		case ESqlValueType::mc_Null: return CSqlValue();
		}

		DMibNeverGetHere;
		return CSqlValue();
	}

	NException::CExceptionPointer CSQLiteDatabaseHandle::fp_MapRow(sqlite3_stmt &_Statement, CSqlRowMapping const &_Mapping, ICRowData &_Row)
	{
		for (umint iField = 0; iField < _Mapping.m_Fields.f_GetLen(); ++iField)
		{
			auto const &Field = _Mapping.m_Fields[iField];
			auto *pMember = reinterpret_cast<uint8 *>(&_Row) + Field.m_Offset;
			auto WrappedValue = fg_SqliteColumnValue(_Statement, int(iField), Field);
			if (!WrappedValue)
				return fg_Move(WrappedValue).f_GetException();

			if (auto pException = Field.m_fSetValue(pMember, fg_Move(*WrappedValue), Field.m_ColumnName))
				return pException;
		}

		return {};
	}
}
