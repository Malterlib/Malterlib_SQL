// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresDatabase_Migration.h"

namespace NMib::NSQL::NPrivate
{
	NConcurrency::TCFuture<bool> fg_PostgresHasRows(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _Sql, NContainer::TCVector<CPostgresValue> _Values)
	{
		auto Result = co_await _Client(&CPostgresClientActor::f_ExecuteWithParameters, fg_Move(_Sql), fg_Move(_Values));

		co_return Result.m_Rows.f_GetLen() != 0;
	}

	NConcurrency::TCFuture<CPostgresValue> fg_PostgresExecuteScalar(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _Sql, NContainer::TCVector<CPostgresValue> _Values)
	{
		auto Result = co_await _Client(&CPostgresClientActor::f_ExecuteWithParameters, fg_Move(_Sql), fg_Move(_Values));
		if (Result.m_Rows.f_GetLen() != 1 || Result.m_Rows[0].m_Values.f_GetLen() != 1)
			co_return DMibErrorDatabaseInstance("PostgreSQL scalar select did not return exactly one value");

		co_return fg_Move(Result.m_Rows[0].m_Values[0]);
	}

	NConcurrency::TCFuture<umint> fg_PostgresExecuteCount(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _Sql, NContainer::TCVector<CPostgresValue> _Values)
	{
		CPostgresValue Value = co_await fg_PostgresExecuteScalar(fg_Move(_Client), fg_Move(_Sql), fg_Move(_Values));
		if (Value.f_GetTypeID() != EPostgresValueType::mc_Integer64)
			co_return DMibErrorDatabaseInstance("PostgreSQL count select did not return a bigint value");

		int64 Count = Value.f_GetAsType<int64>();
		if (Count < 0)
			co_return DMibErrorDatabaseInstance("PostgreSQL count select returned a negative value");

		co_return umint(Count);
	}

	NConcurrency::TCFuture<bool> fg_PostgresExecuteExists(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _Sql, NContainer::TCVector<CPostgresValue> _Values)
	{
		CPostgresValue Value = co_await fg_PostgresExecuteScalar(fg_Move(_Client), fg_Move(_Sql), fg_Move(_Values));
		if (Value.f_GetTypeID() != EPostgresValueType::mc_Boolean)
			co_return DMibErrorDatabaseInstance("PostgreSQL exists select did not return a boolean value");

		co_return Value.f_GetAsType<bool>();
	}

	NException::CExceptionPointer fg_PostgresParseAffectedRows(CPostgresQueryResult const &_Result, umint &o_nRows)
	{
		o_nRows = 0;
		if (!_Result.m_CommandComplete)
			return DMibErrorDatabaseInstance("PostgreSQL mutation did not return CommandComplete");

		// DDL can succeed without a row count. For commands such as SELECT or FETCH, the tag counts rows returned or moved.
		auto const &Tag = _Result.m_CommandComplete->m_Tag;
		if (!Tag.f_StartsWith("INSERT ") && !Tag.f_StartsWith("UPDATE ") && !Tag.f_StartsWith("DELETE ") && !Tag.f_StartsWith("MERGE "))
			return {};

		umint iCount = Tag.f_GetLen();
		while (iCount != 0 && Tag[iCount - 1] >= '0' && Tag[iCount - 1] <= '9')
			--iCount;

		if (iCount == Tag.f_GetLen() || iCount == 0 || Tag[iCount - 1] != ' ')
			return {};

		for (umint iChar = iCount; iChar < Tag.f_GetLen(); ++iChar)
			o_nRows = o_nRows * 10 + umint(Tag[iChar] - '0');

		return {};
	}

	// Discard returned rows without decoding them so an unsupported value cannot fail an already-executed statement.
	NConcurrency::TCFuture<umint> fg_PostgresExecuteAffected(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _Sql, NContainer::TCVector<CPostgresValue> _Values)
	{
		auto Result = co_await _Client(&CPostgresClientActor::f_ExecuteWithParametersSkipRows, fg_Move(_Sql), fg_Move(_Values));
		umint nRows = 0;
		if (NException::CExceptionPointer pException = fg_PostgresParseAffectedRows(Result, nRows))
			co_return pException;

		co_return nRows;
	}

	NConcurrency::TCFuture<umint> fg_PostgresExecutePreparedAffected(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _Name, NContainer::TCVector<CPostgresValue> _Values)
	{
		auto Result = co_await _Client(&CPostgresClientActor::f_ExecutePrepared, fg_Move(_Name), fg_Move(_Values));
		umint nRows = 0;
		if (NException::CExceptionPointer pException = fg_PostgresParseAffectedRows(Result, nRows))
			co_return pException;

		co_return nRows;
	}

	auto fg_PostgresParameterBatchGenerator(NConcurrency::TCAsyncGenerator<CSqlBulkInsertRowBatch> _RowBatches, uint32 _nPipelineLength)
		-> NConcurrency::TCAsyncGenerator<NContainer::TCVector<NContainer::TCVector<CPostgresValue>>>
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		for (auto iBatch = co_await fg_Move(_RowBatches).f_GetPipelinedIterator(_nPipelineLength); iBatch; co_await ++iBatch)
		{
			if ((*iBatch).f_IsEmpty())
				continue;

			NContainer::TCVector<NContainer::TCVector<CPostgresValue>> Parameters;
			Parameters.f_Reserve((*iBatch).f_GetLen());
			for (auto &Row : *iBatch)
				Parameters.f_InsertLast(co_await fg_PostgresValues(fg_Move(Row)));

			co_yield fg_Move(Parameters);
		}

		co_return {};
	}

	// For UPDATE or DELETE RETURNING, make the server reject multiple matches. A standalone mutation can commit before the client decodes the
	// result. Put any checks that must prevent the change in the SQL.
	auto fg_PostgresExecuteReturningValue(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _Sql, NContainer::TCVector<CPostgresValue> _Values, CSqlRowFieldMapping _Field)
		-> NConcurrency::TCFuture<CSqlValue>
	{
		auto Result = co_await _Client(&CPostgresClientActor::f_ExecuteWithParameters, fg_Move(_Sql), fg_Move(_Values));
		if (Result.m_Rows.f_IsEmpty())
			co_return DMibErrorSqlInstance("SQL mutation expected one row but matched no rows", fg_SqlErrorData(ESqlErrorCategory::mc_MissingRow));

		if (Result.m_Rows.f_GetLen() != 1 || Result.m_Rows[0].m_Values.f_GetLen() != 1)
			co_return DMibErrorDatabaseInstance("PostgreSQL returning statement did not return exactly one value");

		co_return co_await fg_PostgresSqlValue(fg_Move(Result.m_Rows[0].m_Values[0]), _Field);
	}

	NContainer::TCVector<EPostgresValueType> fg_PostgresParameterTypes(CSqlParameterTypesDescription _ParameterTypes)
	{
		NContainer::TCVector<EPostgresValueType> ParameterTypes;
		for (umint iType = 0; iType < _ParameterTypes.m_nTypes; ++iType)
			ParameterTypes.f_InsertLast(fg_PostgresValueType(_ParameterTypes.f_GetType(iType)));

		return ParameterTypes;
	}

	// A NULL parameter has no type to send, so PostgreSQL infers its type when preparing the statement.
	bool fg_PostgresValuesHaveNull(NContainer::TCVector<CPostgresValue> const &_Values)
	{
		for (auto const &Value : _Values)
		{
			if (Value.f_GetTypeID() == EPostgresValueType::mc_Null)
				return true;
		}

		return false;
	}

	// Use the types the encoder sends. PostgreSQL might otherwise infer a different width, such as int4 for a value compared with LENGTH.
	NContainer::TCVector<EPostgresValueType> fg_PostgresParameterValueTypes(NContainer::TCVector<CPostgresValue> const &_Values)
	{
		NContainer::TCVector<EPostgresValueType> Types;
		for (auto const &Value : _Values)
			Types.f_InsertLast(Value.f_GetTypeID());

		return Types;
	}

	NContainer::TCVector<EPostgresValueType> fg_PostgresValueTypes(NContainer::TCVector<ESqlValueType> const &_ValueTypes)
	{
		NContainer::TCVector<EPostgresValueType> ValueTypes;
		for (ESqlValueType ValueType : _ValueTypes)
			ValueTypes.f_InsertLast(fg_PostgresValueType(ValueType));

		return ValueTypes;
	}

	NConcurrency::TCFuture<bool> fg_PostgresHasTable(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _TableName)
	{
		NContainer::TCVector<CPostgresValue> Values;
		Values.f_InsertLast(fg_Move(_TableName));

		co_return co_await fg_PostgresHasRows(fg_Move(_Client), fg_PostgresHasTableSql(), fg_Move(Values));
	}

	NConcurrency::TCFuture<bool> fg_PostgresHasColumn(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _TableName, NStr::CStr _ColumnName)
	{
		NContainer::TCVector<CPostgresValue> Values;
		Values.f_InsertLast(fg_Move(_TableName));
		Values.f_InsertLast(fg_Move(_ColumnName));

		co_return co_await fg_PostgresHasRows(fg_Move(_Client), fg_PostgresHasColumnSql(), fg_Move(Values));
	}

	NConcurrency::TCFuture<bool> fg_PostgresHasConstraint(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _TableName, NStr::CStr _ConstraintName)
	{
		NContainer::TCVector<CPostgresValue> Values;
		Values.f_InsertLast(fg_Move(_TableName));
		Values.f_InsertLast(fg_Move(_ConstraintName));

		co_return co_await fg_PostgresHasRows(fg_Move(_Client), fg_PostgresHasConstraintSql(), fg_Move(Values));
	}
}
