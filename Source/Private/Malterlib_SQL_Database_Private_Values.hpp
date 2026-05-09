// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

namespace NMib::NSQL::NPrivate
{
	inline NException::CExceptionPointer fg_SqlConversionError(NStr::CStr const &_ColumnName, NStr::CStr const &_Message)
	{
		return DMibErrorDatabaseInstance(NStr::CStr::CFormat("SQL column '{}' conversion failed: {}") << _ColumnName << _Message);
	}

	template <typename tf_CValue>
	CSqlValue fg_SqlPrimitiveValue(tf_CValue &&_Value)
	{
		using CValue = NTraits::TCRemoveReferenceAndQualifiers<tf_CValue>;

		if constexpr (NTraits::cIsSame<CValue, bool>)
			return bool(_Value);
		else if constexpr (NTraits::cIsSame<CValue, int8>)
			return int8(_Value);
		else if constexpr (NTraits::cIsSame<CValue, int16>)
			return int16(_Value);
		else if constexpr (NTraits::cIsSame<CValue, int32>)
			return int32(_Value);
		else if constexpr (NTraits::cIsSame<CValue, int64>)
			return int64(_Value);
		else if constexpr (NTraits::cIsSame<CValue, uint8>)
			return uint8(_Value);
		else if constexpr (NTraits::cIsSame<CValue, uint16>)
			return uint16(_Value);
		else if constexpr (NTraits::cIsSame<CValue, uint32>)
			return uint32(_Value);
		else if constexpr (NTraits::cIsSame<CValue, uint64>)
			return uint64(_Value);
		else if constexpr (NTraits::cIsSame<CValue, fp32>)
			return fp32(_Value);
		else if constexpr (NTraits::cIsSame<CValue, fp64>)
			return fp64(_Value);
		else if constexpr (NTraits::cIsSame<CValue, NStr::CStr>)
			return fg_Forward<tf_CValue>(_Value);
		else if constexpr (NTraits::cIsSame<CValue, NContainer::CIOByteVector>)
			return fg_Forward<tf_CValue>(_Value);
		else if constexpr (NTraits::cIsSame<CValue, NTime::CTime>)
			return fg_Forward<tf_CValue>(_Value);
		else if constexpr (NTraits::cIsSame<CValue, NCryptography::CUniversallyUniqueIdentifier>)
			return fg_Forward<tf_CValue>(_Value);
		else if constexpr (NTraits::cIsSame<CValue, CSqlDate>)
			return fg_Forward<tf_CValue>(_Value);
		else if constexpr (NTraits::cIsSame<CValue, CSqlTimeOfDay>)
			return fg_Forward<tf_CValue>(_Value);
		else if constexpr (NTraits::cIsSame<CValue, CSqlTimestamp>)
			return fg_Forward<tf_CValue>(_Value);
		else if constexpr (NTraits::cIsSame<CValue, CSqlTimestampTz>)
			return fg_Forward<tf_CValue>(_Value);
		else if constexpr (NTraits::cIsSame<CValue, CSqlInterval>)
			return fg_Forward<tf_CValue>(_Value);
		else if constexpr (NTraits::cIsSame<CValue, NEncoding::CJsonOrdered>)
			return fg_Forward<tf_CValue>(_Value);
		else if constexpr (NTraits::cIsSame<CValue, NEncoding::CJsonSorted>)
			return fg_Forward<tf_CValue>(_Value);
		else
		{
			static_assert(TCSqlTypeTraits<CValue>::mc_bSupported, "Unsupported SQL value storage type");

			return fg_Forward<tf_CValue>(_Value);
		}
	}

	template <typename tf_CStoredValue, typename tf_CValue>
	CSqlValue fg_SqlValueForStoredType(tf_CValue &&_Value)
	{
		using CStoredValue = NTraits::TCRemoveReferenceAndQualifiers<tf_CStoredValue>;
		using CValue = NTraits::TCRemoveReferenceAndQualifiers<tf_CValue>;
		using CTraits = TCSqlTypeTraits<CStoredValue>;
		using CSqlType = typename CTraits::CSqlType;

		static_assert(CTraits::mc_bSupported, "Unsupported SQL value type");

		// A wider argument could wrap silently and make a query select or delete a different row.
		if constexpr (NTraits::cIsInteger<CValue> && NTraits::cIsInteger<CStoredValue> && !NTraits::cIsSame<CValue, CStoredValue>)
		{
			bool bInRange;
			if constexpr (sizeof(CValue) > sizeof(uint64))
			{
				// Converting to 64 bits before checking would discard the high bits of a wider argument.
				if constexpr (CValue(-1) < CValue(0))
					bInRange = _Value >= CValue(TCLimitsInt<CStoredValue>::mc_Min) && _Value <= CValue(TCLimitsInt<CStoredValue>::mc_Max);
				else
					bInRange = _Value <= CValue(TCLimitsInt<CStoredValue>::mc_Max);
			}
			else if (_Value < 0)
				bInRange = TCLimitsInt<CStoredValue>::mc_Min < 0 && int64(_Value) >= int64(TCLimitsInt<CStoredValue>::mc_Min);
			else
				bInRange = uint64(_Value) <= uint64(TCLimitsInt<CStoredValue>::mc_Max);

			if (!bInRange)
				DMibErrorDatabase("SQL parameter value is outside the range of the column's type");
		}

		// Converting an out-of-range floating-point value to an integer is undefined.
		static_assert
			(
				!((NTraits::cIsInteger<CStoredValue> || NTraits::cIsInteger<CSqlType>) && NTraits::cIsFloat<CValue>)
				, "A floating-point value cannot be used for an integer SQL column"
			)
		;

		// Narrowing a finite value outside the fp32 range can produce infinity.
		if constexpr (NTraits::cIsSame<CStoredValue, fp32> && NTraits::cIsFloat<CValue> && !NTraits::cIsSame<CValue, fp32>)
		{
			fp64 Value = fp64(_Value);
			if (!Value.f_IsNan() && !Value.f_IsInfinity() && (Value < fp64(fp32::fs_LimitMin()) || Value > fp64(fp32::fs_LimitMax())))
				DMibErrorDatabase("SQL parameter value is outside the range of the column's type");
		}

		// For mapped types such as enums, the integer range comes from the SQL storage type.
		if constexpr (NTraits::cIsInteger<CValue> && !NTraits::cIsInteger<CStoredValue> && NTraits::cIsInteger<CSqlType>)
			return fg_SqlValueForStoredType<CSqlType>(fg_Forward<tf_CValue>(_Value));
		else if constexpr
		(
			requires
			{
				CTraits::fs_ToSqlStorage(fg_Forward<tf_CValue>(_Value));
			}
		)
		{
			return fg_SqlPrimitiveValue(CTraits::fs_ToSqlStorage(fg_Forward<tf_CValue>(_Value)));
		}
		else if constexpr (NTraits::cIsSame<CValue, CStoredValue> && (NTraits::cIsRValueReference<tf_CValue> || !NTraits::cIsReference<tf_CValue>))
			return fg_SqlPrimitiveValue(fg_Forward<tf_CValue>(_Value));
		else if constexpr (NTraits::cIsConstructibleWith<CStoredValue, tf_CValue &&>)
			return fg_SqlValueForStoredType<CStoredValue>(CStoredValue(fg_Forward<tf_CValue>(_Value)));
		else if constexpr (NTraits::cIsConstructibleWith<CSqlType, tf_CValue &&>)
			return fg_SqlPrimitiveValue(CSqlType(fg_Forward<tf_CValue>(_Value)));
		else
			static_assert(CTraits::mc_bSupported, "SQL value cannot be converted to the column storage type");
	}

	template <typename tf_CColumnValue, typename tf_CValue>
	CSqlValue fg_SqlCoercedValue(tf_CValue &&_Value)
	{
		using CColumnValue = NTraits::TCRemoveReferenceAndQualifiers<tf_CColumnValue>;
		using CValue = NTraits::TCRemoveReferenceAndQualifiers<tf_CValue>;

		if constexpr (NStorage::cIsOptional<CColumnValue>)
		{
			using CStoredValue = NStorage::TCOptionalType<CColumnValue>;
			if constexpr (NStorage::cIsOptional<CValue>)
			{
				if (!_Value)
					return {};

				if constexpr (NTraits::cIsRValueReference<tf_CValue> || !NTraits::cIsReference<tf_CValue>)
					return fg_SqlValueForStoredType<CStoredValue>(fg_Move(*_Value));
				else
					return fg_SqlValueForStoredType<CStoredValue>(*_Value);
			}
			else if constexpr (NTraits::cIsSame<CValue, decltype(nullptr)>)
				return {};
			else
				return fg_SqlValueForStoredType<CStoredValue>(fg_Forward<tf_CValue>(_Value));
		}
		else
			return fg_SqlValueForStoredType<CColumnValue>(fg_Forward<tf_CValue>(_Value));
	}

	template <typename tf_CValue>
	CSqlValue fg_SqlValue(tf_CValue &&_Value)
	{
		return fg_SqlCoercedValue<NTraits::TCRemoveReferenceAndQualifiers<tf_CValue>>(fg_Forward<tf_CValue>(_Value));
	}

	template <typename t_CType>
	struct TCSqlValueType
	{
		static constexpr ESqlValueType mc_Type = TCSqlTypeTraits<NStorage::TCOptionalType<NTraits::TCRemoveReferenceAndQualifiers<t_CType>>>::mc_ValueType;
	};

	inline NConcurrency::TCWrapped<int64> fg_SqlSignedIntegerFromValue(CSqlValue const &_Value, NStr::CStr const &_ColumnName)
	{
		switch (_Value.f_GetTypeID())
		{
		case ESqlValueType::mc_Integer8: return int64(_Value.f_GetAsType<int8>());
		case ESqlValueType::mc_Integer16: return int64(_Value.f_GetAsType<int16>());
		case ESqlValueType::mc_Integer32: return int64(_Value.f_GetAsType<int32>());
		case ESqlValueType::mc_Integer64: return _Value.f_GetAsType<int64>();
		case ESqlValueType::mc_UnsignedInteger8: return int64(_Value.f_GetAsType<uint8>());
		case ESqlValueType::mc_UnsignedInteger16: return int64(_Value.f_GetAsType<uint16>());
		case ESqlValueType::mc_UnsignedInteger32: return int64(_Value.f_GetAsType<uint32>());
		case ESqlValueType::mc_UnsignedInteger64:
			{
				uint64 Value = _Value.f_GetAsType<uint64>();
				if (Value > uint64(TCLimitsInt<int64>::mc_Max))
					return fg_SqlConversionError(_ColumnName, "unsigned integer exceeds signed 64-bit database range");

				return int64(Value);
			}
		default: return fg_SqlConversionError(_ColumnName, "expected integer value");
		}
	}

	inline NConcurrency::TCWrapped<uint64> fg_SqlUnsignedIntegerFromValue(CSqlValue const &_Value, NStr::CStr const &_ColumnName)
	{
		switch (_Value.f_GetTypeID())
		{
		case ESqlValueType::mc_Integer8:
			{
				int8 Value = _Value.f_GetAsType<int8>();
				if (Value < 0)
					return fg_SqlConversionError(_ColumnName, "negative integer cannot be assigned to unsigned field");

				return uint64(uint8(Value));
			}
		case ESqlValueType::mc_Integer16:
			{
				int16 Value = _Value.f_GetAsType<int16>();
				if (Value < 0)
					return fg_SqlConversionError(_ColumnName, "negative integer cannot be assigned to unsigned field");

				return uint64(uint16(Value));
			}
		case ESqlValueType::mc_Integer32:
			{
				int32 Value = _Value.f_GetAsType<int32>();
				if (Value < 0)
					return fg_SqlConversionError(_ColumnName, "negative integer cannot be assigned to unsigned field");

				return uint64(uint32(Value));
			}
		case ESqlValueType::mc_Integer64:
			{
				int64 Value = _Value.f_GetAsType<int64>();
				if (Value < 0)
					return fg_SqlConversionError(_ColumnName, "negative integer cannot be assigned to unsigned field");

				return uint64(Value);
			}
		case ESqlValueType::mc_UnsignedInteger8: return uint64(_Value.f_GetAsType<uint8>());
		case ESqlValueType::mc_UnsignedInteger16: return uint64(_Value.f_GetAsType<uint16>());
		case ESqlValueType::mc_UnsignedInteger32: return uint64(_Value.f_GetAsType<uint32>());
		case ESqlValueType::mc_UnsignedInteger64: return _Value.f_GetAsType<uint64>();
		default: return fg_SqlConversionError(_ColumnName, "expected integer value");
		}
	}

	template <typename tf_CInteger>
	constexpr int64 fg_SqlSignedIntegerMin()
	{
		static_assert(NTraits::cIsSigned<tf_CInteger>);
		constexpr uint64 c_SignBit = uint64(1) << (sizeof(tf_CInteger) * 8 - 1);

		return -int64(c_SignBit - 1) - 1;
	}

	template <typename tf_CInteger>
	constexpr int64 fg_SqlSignedIntegerMax()
	{
		static_assert(NTraits::cIsSigned<tf_CInteger>);
		constexpr uint64 c_SignBit = uint64(1) << (sizeof(tf_CInteger) * 8 - 1);

		return int64(c_SignBit - 1);
	}

	template <typename tf_CInteger>
	constexpr uint64 fg_SqlUnsignedIntegerMax()
	{
		static_assert(!NTraits::cIsSigned<tf_CInteger>);
		if constexpr (sizeof(tf_CInteger) == sizeof(uint64))
			return uint64(-1);
		else
			return (uint64(1) << (sizeof(tf_CInteger) * 8)) - 1;
	}

	template <typename tf_CInteger>
	NConcurrency::TCWrapped<tf_CInteger> fg_SqlIntegerStorageFromValue(CSqlValue const &_Value, NStr::CStr const &_ColumnName)
	{
		if constexpr (NTraits::cIsSigned<tf_CInteger>)
		{
			auto WrappedValue = fg_SqlSignedIntegerFromValue(_Value, _ColumnName);
			if (!WrappedValue)
				return fg_Move(WrappedValue).f_GetException();

			int64 Value = *WrappedValue;
			if (Value < fg_SqlSignedIntegerMin<tf_CInteger>() || Value > fg_SqlSignedIntegerMax<tf_CInteger>())
				return fg_SqlConversionError(_ColumnName, "integer is outside target signed type range");

			return tf_CInteger(Value);
		}
		else
		{
			auto WrappedValue = fg_SqlUnsignedIntegerFromValue(_Value, _ColumnName);
			if (!WrappedValue)
				return fg_Move(WrappedValue).f_GetException();

			uint64 Value = *WrappedValue;
			if (Value > fg_SqlUnsignedIntegerMax<tf_CInteger>())
				return fg_SqlConversionError(_ColumnName, "integer is outside target unsigned type range");

			return tf_CInteger(Value);
		}
	}

	template <typename tf_CSqlType>
	NConcurrency::TCWrapped<tf_CSqlType> fg_SqlStorageFromValue(CSqlValue &&_Value, NStr::CStr const &_ColumnName)
	{
		if constexpr (NTraits::cIsSame<tf_CSqlType, bool>)
		{
			if (_Value.f_GetTypeID() != ESqlValueType::mc_Boolean)
				return fg_SqlConversionError(_ColumnName, "expected boolean value");

			return _Value.f_GetAsType<bool>();
		}
		else if constexpr (NTraits::cIsInteger<tf_CSqlType>)
			return fg_SqlIntegerStorageFromValue<tf_CSqlType>(_Value, _ColumnName);
		else if constexpr (NTraits::cIsFloat<tf_CSqlType>)
		{
			switch (_Value.f_GetTypeID())
			{
			case ESqlValueType::mc_Float32: return tf_CSqlType(_Value.f_GetAsType<fp32>());
			case ESqlValueType::mc_Float64:
				{
					fp64 Value = _Value.f_GetAsType<fp64>();
					if constexpr (NTraits::cIsSame<tf_CSqlType, fp32>)
					{
						if (!Value.f_IsNan() && !Value.f_IsInfinity() && (Value < fp64(fp32::fs_LimitMin()) || Value > fp64(fp32::fs_LimitMax())))
							return fg_SqlConversionError(_ColumnName, "floating point value is outside target fp32 range");
					}

					return tf_CSqlType(Value);
				}
			default: return fg_SqlConversionError(_ColumnName, "expected floating point value");
			}
		}
		else if constexpr (NTraits::cIsSame<tf_CSqlType, NStr::CStr>)
		{
			if (_Value.f_GetTypeID() != ESqlValueType::mc_Text)
				return fg_SqlConversionError(_ColumnName, "expected text value");

			return fg_Move(_Value.f_GetAsType<NStr::CStr>());
		}
		else if constexpr (NTraits::cIsSame<tf_CSqlType, NContainer::CIOByteVector>)
		{
			if (_Value.f_GetTypeID() != ESqlValueType::mc_Blob)
				return fg_SqlConversionError(_ColumnName, "expected blob value");

			return fg_Move(_Value.f_GetAsType<NContainer::CIOByteVector>());
		}
		else if constexpr (NTraits::cIsSame<tf_CSqlType, NTime::CTime>)
		{
			if (_Value.f_GetTypeID() != ESqlValueType::mc_Time)
				return fg_SqlConversionError(_ColumnName, "expected time value");

			return fg_Move(_Value.f_GetAsType<NTime::CTime>());
		}
		else if constexpr (NTraits::cIsSame<tf_CSqlType, NCryptography::CUniversallyUniqueIdentifier>)
		{
			if (_Value.f_GetTypeID() != ESqlValueType::mc_UUID)
				return fg_SqlConversionError(_ColumnName, "expected UUID value");

			return fg_Move(_Value.f_GetAsType<NCryptography::CUniversallyUniqueIdentifier>());
		}
		else if constexpr (NTraits::cIsSame<tf_CSqlType, CSqlDate>)
		{
			if (_Value.f_GetTypeID() != ESqlValueType::mc_Date)
				return fg_SqlConversionError(_ColumnName, "expected PostgreSQL date value");

			return fg_Move(_Value.f_GetAsType<CSqlDate>());
		}
		else if constexpr (NTraits::cIsSame<tf_CSqlType, CSqlTimeOfDay>)
		{
			if (_Value.f_GetTypeID() != ESqlValueType::mc_TimeOfDay)
				return fg_SqlConversionError(_ColumnName, "expected PostgreSQL time value");

			return fg_Move(_Value.f_GetAsType<CSqlTimeOfDay>());
		}
		else if constexpr (NTraits::cIsSame<tf_CSqlType, CSqlTimestamp>)
		{
			if (_Value.f_GetTypeID() != ESqlValueType::mc_Timestamp)
				return fg_SqlConversionError(_ColumnName, "expected PostgreSQL timestamp value");

			return fg_Move(_Value.f_GetAsType<CSqlTimestamp>());
		}
		else if constexpr (NTraits::cIsSame<tf_CSqlType, CSqlTimestampTz>)
		{
			if (_Value.f_GetTypeID() != ESqlValueType::mc_TimestampTz)
				return fg_SqlConversionError(_ColumnName, "expected PostgreSQL timestamptz value");

			return fg_Move(_Value.f_GetAsType<CSqlTimestampTz>());
		}
		else if constexpr (NTraits::cIsSame<tf_CSqlType, CSqlInterval>)
		{
			if (_Value.f_GetTypeID() != ESqlValueType::mc_Interval)
				return fg_SqlConversionError(_ColumnName, "expected PostgreSQL interval value");

			return fg_Move(_Value.f_GetAsType<CSqlInterval>());
		}
		else if constexpr (NTraits::cIsSame<tf_CSqlType, NEncoding::CJsonOrdered>)
		{
			if (_Value.f_GetTypeID() != ESqlValueType::mc_Json)
				return fg_SqlConversionError(_ColumnName, "expected PostgreSQL JSON value");

			return fg_Move(_Value.f_GetAsType<NEncoding::CJsonOrdered>());
		}
		else if constexpr (NTraits::cIsSame<tf_CSqlType, NEncoding::CJsonSorted>)
		{
			if (_Value.f_GetTypeID() != ESqlValueType::mc_Jsonb)
				return fg_SqlConversionError(_ColumnName, "expected PostgreSQL JSONB value");

			return fg_Move(_Value.f_GetAsType<NEncoding::CJsonSorted>());
		}
		else
		{
			using CTraits = TCSqlTypeTraits<tf_CSqlType>;
			static_assert(CTraits::mc_bSupported, "Unsupported SQL storage type");
			if (_Value.f_GetTypeID() != CTraits::mc_ValueType)
				return fg_SqlConversionError(_ColumnName, "unexpected SQL value type");

			return fg_Move(_Value.f_GetAsType<tf_CSqlType>());
		}
	}

	template <typename tf_CValue>
	NConcurrency::TCWrapped<tf_CValue> fg_SqlMappedValueFromValue(CSqlValue &&_Value, NStr::CStr const &_ColumnName)
	{
		using CValue = NTraits::TCRemoveReferenceAndQualifiers<tf_CValue>;
		using CTraits = TCSqlTypeTraits<CValue>;
		using CSqlType = typename CTraits::CSqlType;

		static_assert(CTraits::mc_bSupported, "Unsupported SQL row field type");

		auto WrappedStorage = fg_SqlStorageFromValue<CSqlType>(fg_Move(_Value), _ColumnName);
		if (!WrappedStorage)
			return fg_Move(WrappedStorage).f_GetException();

		return CTraits::fs_FromSqlStorage(fg_Move(*WrappedStorage));
	}

	template <typename tf_CMember>
	NException::CExceptionPointer fg_SqlSetRowFieldValue(void *_pMember, CSqlValue &&_Value, NStr::CStr const &_ColumnName)
	{
		using CMember = NTraits::TCRemoveReferenceAndQualifiers<tf_CMember>;

		if constexpr (NStorage::cIsOptional<CMember>)
		{
			auto &Member = *reinterpret_cast<CMember *>(_pMember);
			if (_Value.f_GetTypeID() == ESqlValueType::mc_Null)
			{
				Member.f_Clear();
				return {};
			}

			auto WrappedValue = fg_SqlMappedValueFromValue<NStorage::TCOptionalType<CMember>>(fg_Move(_Value), _ColumnName);
			if (!WrappedValue)
				return fg_Move(WrappedValue).f_GetException();

			Member = fg_Move(*WrappedValue);
			return {};
		}
		else
		{
			if (_Value.f_GetTypeID() == ESqlValueType::mc_Null)
				return fg_SqlConversionError(_ColumnName, "NULL cannot be assigned to non-nullable field");

			auto WrappedValue = fg_SqlMappedValueFromValue<CMember>(fg_Move(_Value), _ColumnName);
			if (!WrappedValue)
				return fg_Move(WrappedValue).f_GetException();

			*reinterpret_cast<CMember *>(_pMember) = fg_Move(*WrappedValue);
			return {};
		}
	}
}
