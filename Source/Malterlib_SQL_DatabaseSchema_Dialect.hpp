// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

namespace NMib::NSQL
{
	constexpr ESqlDialect fg_SqlColumnTypeSupportedDialects(ESqlColumnType _Type)
	{
		constexpr ESqlDialect c_Standard1999AndLater = ESqlDialect::mc_SQL1999 | ESqlDialect::mc_SQL2011 | ESqlDialect::mc_SQL2016 | ESqlDialect::mc_SQL2023;
		constexpr ESqlDialect c_Standard2011AndLater = ESqlDialect::mc_SQL2011 | ESqlDialect::mc_SQL2016 | ESqlDialect::mc_SQL2023;
		constexpr ESqlDialect c_Standard2016AndLater = ESqlDialect::mc_SQL2016 | ESqlDialect::mc_SQL2023;

		switch (_Type)
		{
		case ESqlColumnType::mc_Invalid: return ESqlDialect::mc_None;
		case ESqlColumnType::mc_Integer8:
		case ESqlColumnType::mc_Integer16:
		case ESqlColumnType::mc_Integer32:
		case ESqlColumnType::mc_Integer64:
		case ESqlColumnType::mc_UnsignedInteger8:
		case ESqlColumnType::mc_UnsignedInteger16:
		case ESqlColumnType::mc_UnsignedInteger32:
		case ESqlColumnType::mc_UnsignedInteger64:
		case ESqlColumnType::mc_Float32:
		case ESqlColumnType::mc_Float64:
		case ESqlColumnType::mc_Text:
		case ESqlColumnType::mc_Blob:
		case ESqlColumnType::mc_Boolean:
		case ESqlColumnType::mc_Time:
			return c_Standard1999AndLater | ESqlDialect::mc_SQLite | ESqlDialect::mc_Postgres | ESqlDialect::mc_Dynamic;
		case ESqlColumnType::mc_UUID: return ESqlDialect::mc_Postgres | ESqlDialect::mc_Dynamic;
		case ESqlColumnType::mc_Date:
		case ESqlColumnType::mc_TimeOfDay:
		case ESqlColumnType::mc_Timestamp:
		case ESqlColumnType::mc_TimestampTz:
		case ESqlColumnType::mc_Interval:
			return c_Standard2011AndLater | ESqlDialect::mc_Postgres | ESqlDialect::mc_Dynamic;
		case ESqlColumnType::mc_Json: return c_Standard2016AndLater | ESqlDialect::mc_Postgres | ESqlDialect::mc_Dynamic;
		case ESqlColumnType::mc_Jsonb: return ESqlDialect::mc_Postgres | ESqlDialect::mc_Dynamic;
		case ESqlColumnType::mc_Array_Integer16:
		case ESqlColumnType::mc_Array_Integer32:
		case ESqlColumnType::mc_Array_Integer64:
		case ESqlColumnType::mc_Array_Float32:
		case ESqlColumnType::mc_Array_Float64:
		case ESqlColumnType::mc_Array_Text:
		case ESqlColumnType::mc_Array_Boolean:
		case ESqlColumnType::mc_Array_Bytes:
			return c_Standard1999AndLater | ESqlDialect::mc_Postgres | ESqlDialect::mc_Dynamic;
		case ESqlColumnType::mc_Array_Date:
		case ESqlColumnType::mc_Array_TimeOfDay:
		case ESqlColumnType::mc_Array_Timestamp:
		case ESqlColumnType::mc_Array_TimestampTz:
		case ESqlColumnType::mc_Array_Interval:
			return c_Standard2011AndLater | ESqlDialect::mc_Postgres | ESqlDialect::mc_Dynamic;
		case ESqlColumnType::mc_Array_Json: return c_Standard2016AndLater | ESqlDialect::mc_Postgres | ESqlDialect::mc_Dynamic;
		case ESqlColumnType::mc_Array_UUID:
		case ESqlColumnType::mc_Array_Jsonb:
			return ESqlDialect::mc_Postgres | ESqlDialect::mc_Dynamic;
		}

		DMibNeverGetHere;
		return ESqlDialect::mc_None;
	}

	constexpr bool fg_SqlDialectsSupportColumnType(ESqlDialect _Dialects, ESqlColumnType _Type)
	{
		return fg_IsSet(fg_SqlColumnTypeSupportedDialects(_Type), _Dialects);
	}

	constexpr ESqlDialect fg_SqlValueTypeSupportedDialects(ESqlValueType _Type)
	{
		constexpr ESqlDialect c_Standard1999AndLater = ESqlDialect::mc_SQL1999 | ESqlDialect::mc_SQL2011 | ESqlDialect::mc_SQL2016 | ESqlDialect::mc_SQL2023;
		constexpr ESqlDialect c_Standard2011AndLater = ESqlDialect::mc_SQL2011 | ESqlDialect::mc_SQL2016 | ESqlDialect::mc_SQL2023;
		constexpr ESqlDialect c_Standard2016AndLater = ESqlDialect::mc_SQL2016 | ESqlDialect::mc_SQL2023;
		constexpr ESqlDialect c_AllStandardsAndBackends = c_Standard1999AndLater | ESqlDialect::mc_SQLite | ESqlDialect::mc_Postgres | ESqlDialect::mc_Dynamic;

		switch (_Type)
		{
		case ESqlValueType::mc_Null: return c_AllStandardsAndBackends;
		case ESqlValueType::mc_Integer8:
		case ESqlValueType::mc_Integer16:
		case ESqlValueType::mc_Integer32:
		case ESqlValueType::mc_Integer64:
		case ESqlValueType::mc_UnsignedInteger8:
		case ESqlValueType::mc_UnsignedInteger16:
		case ESqlValueType::mc_UnsignedInteger32:
		case ESqlValueType::mc_UnsignedInteger64:
		case ESqlValueType::mc_Float32:
		case ESqlValueType::mc_Float64:
		case ESqlValueType::mc_Text:
		case ESqlValueType::mc_Blob:
		case ESqlValueType::mc_Boolean:
		case ESqlValueType::mc_Time:
			return c_AllStandardsAndBackends;
		case ESqlValueType::mc_UUID: return ESqlDialect::mc_Postgres | ESqlDialect::mc_Dynamic;
		case ESqlValueType::mc_Date:
		case ESqlValueType::mc_TimeOfDay:
		case ESqlValueType::mc_Timestamp:
		case ESqlValueType::mc_TimestampTz:
		case ESqlValueType::mc_Interval:
			return c_Standard2011AndLater | ESqlDialect::mc_Postgres | ESqlDialect::mc_Dynamic;
		case ESqlValueType::mc_Json: return c_Standard2016AndLater | ESqlDialect::mc_Postgres | ESqlDialect::mc_Dynamic;
		case ESqlValueType::mc_Jsonb: return ESqlDialect::mc_Postgres | ESqlDialect::mc_Dynamic;
		case ESqlValueType::mc_UnrecognizedBackend: return ESqlDialect::mc_Postgres | ESqlDialect::mc_Dynamic;
		case ESqlValueType::mc_Array_Integer16:
		case ESqlValueType::mc_Array_Integer32:
		case ESqlValueType::mc_Array_Integer64:
		case ESqlValueType::mc_Array_Float32:
		case ESqlValueType::mc_Array_Float64:
		case ESqlValueType::mc_Array_Text:
		case ESqlValueType::mc_Array_Boolean:
		case ESqlValueType::mc_Array_Bytes:
			return c_Standard1999AndLater | ESqlDialect::mc_Postgres | ESqlDialect::mc_Dynamic;
		case ESqlValueType::mc_Array_Date:
		case ESqlValueType::mc_Array_TimeOfDay:
		case ESqlValueType::mc_Array_Timestamp:
		case ESqlValueType::mc_Array_TimestampTz:
		case ESqlValueType::mc_Array_Interval:
			return c_Standard2011AndLater | ESqlDialect::mc_Postgres | ESqlDialect::mc_Dynamic;
		case ESqlValueType::mc_Array_Json: return c_Standard2016AndLater | ESqlDialect::mc_Postgres | ESqlDialect::mc_Dynamic;
		case ESqlValueType::mc_Array_UUID:
		case ESqlValueType::mc_Array_Jsonb:
			return ESqlDialect::mc_Postgres | ESqlDialect::mc_Dynamic;
		}

		DMibNeverGetHere;
		return ESqlDialect::mc_None;
	}

	constexpr bool fg_SqlDialectsSupportValueType(ESqlDialect _Dialects, ESqlValueType _Type)
	{
		return fg_IsSet(fg_SqlValueTypeSupportedDialects(_Type), _Dialects);
	}

	constexpr bool fg_SqlColumnTypeIsInteger(ESqlColumnType _Type)
	{
		switch (_Type)
		{
		case ESqlColumnType::mc_Integer8:
		case ESqlColumnType::mc_Integer16:
		case ESqlColumnType::mc_Integer32:
		case ESqlColumnType::mc_Integer64:
		case ESqlColumnType::mc_UnsignedInteger8:
		case ESqlColumnType::mc_UnsignedInteger16:
		case ESqlColumnType::mc_UnsignedInteger32:
		case ESqlColumnType::mc_UnsignedInteger64:
			return true;
		default: return false;
		}
	}

	template <NStr::TCStrConstData tf_Prefix, NStr::TCStrConstData ...tfp_Parts>
	consteval auto fg_SqlGeneratedNameData()
	{
		using CChar = typename decltype(tf_Prefix)::CChar;
		constexpr umint c_nChars = decltype(tf_Prefix)::mc_nChars + ((decltype(tfp_Parts)::mc_nChars) + ... + 0);
		CChar Name[c_nChars] = {};
		umint iWrite = 0;

		for (umint iChar = 0; iChar < decltype(tf_Prefix)::mc_nChars - 1; ++iChar)
			Name[iWrite++] = tf_Prefix.m_Data[iChar];

		(
			[&]
			{
				Name[iWrite++] = '_';
				for (umint iChar = 0; iChar < decltype(tfp_Parts)::mc_nChars - 1; ++iChar)
					Name[iWrite++] = tfp_Parts.m_Data[iChar];
			}
			()
			, ...
		);

		return NStr::TCStrConstData<c_nChars, CChar>(Name);
	}

	template <ESqlDialect tf_Dialects, typename tf_CColumn>
	constexpr bool fg_SqlColumnMatchesDialect()
	{
		return fg_SqlDialectsSupportColumnType(tf_Dialects, tf_CColumn::mc_Type);
	}

	template <ESqlDialect t_Dialects, typename ...tp_CColumns>
	struct TCSqlColumnsMatchDialect<t_Dialects, TCSqlColumns<tp_CColumns...>>
	{
		static constexpr bool mc_bValue = (fg_SqlColumnMatchesDialect<t_Dialects, tp_CColumns>() && ...);
	};

	template <ESqlDialect tf_Dialects, typename tf_CTable>
	constexpr bool fg_SqlTableMatchesDialect()
	{
		return TCSqlColumnsMatchDialect<tf_Dialects, typename tf_CTable::CColumns>::mc_bValue;
	}
}
