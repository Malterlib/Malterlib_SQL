// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresDatabase_Internal.h"

namespace NMib::NSQL::NPrivate
{
	void CPostgresConnectionCheckout::f_MarkReusable(bool _bReusable)
	{
		if (m_pState)
			m_pState->m_bReusable = _bReusable;
	}

	void CPostgresConnectionCheckout::f_MarkSessionStateChanged()
	{
		if (m_pState)
			m_pState->m_bSessionStateChanged = true;
	}

	NConcurrency::TCFuture<NContainer::TCVector<CPostgresAppliedSchemaVersion>> fg_PostgresReadAppliedSchemaVersions(NConcurrency::TCActor<CPostgresClientActor> _Client)
	{
		NContainer::TCVector<CPostgresAppliedSchemaVersion> Versions;
		auto Result = co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresReadSchemaVersionsSql());

		for (auto const &Row : Result.m_Rows)
		{
			// CREATE TABLE IF NOT EXISTS leaves the existing column types in place.
			if (Row.m_Values[0].f_GetTypeID() != EPostgresValueType::mc_Text || Row.m_Values[1].f_GetTypeID() != EPostgresValueType::mc_Text)
				co_return DMibErrorDatabaseInstance("PostgreSQL table schema_migrations has an id or checksum that is not text");

			CPostgresAppliedSchemaVersion Version;
			Version.m_ID = Row.m_Values[0].f_GetAsType<NStr::CStr>();
			Version.m_Checksum = Row.m_Values[1].f_GetAsType<NStr::CStr>();

			Versions.f_InsertLast(fg_Move(Version));
		}

		co_return Versions;
	}

	auto fg_PostgresValidateAppliedSchemaVersions
		(
			NContainer::TCVector<CPostgresAppliedSchemaVersion> const &_AppliedVersions
			, NContainer::TCVector<CSqlSchemaVersionDescription> const &_ExpectedVersions
		)
		-> NException::CExceptionPointer
	{
		for (auto const &AppliedVersion : _AppliedVersions)
		{
			CSqlSchemaVersionDescription const *pExpectedVersion = nullptr;
			for (auto const &ExpectedVersion : _ExpectedVersions)
			{
				if (ExpectedVersion.f_ID() == AppliedVersion.m_ID)
				{
					pExpectedVersion = &ExpectedVersion;

					break;
				}
			}

			if (!pExpectedVersion)
				return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL database has unknown applied schema version '{}'") << AppliedVersion.m_ID);

			if (pExpectedVersion->m_Checksum != AppliedVersion.m_Checksum)
				return DMibErrorDatabaseInstance(NStr::CStr::CFormat("PostgreSQL schema version '{}' checksum mismatch") << AppliedVersion.m_ID);
		}

		return {};
	}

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

	// For UPDATE or DELETE RETURNING, _Sql must make the server reject multiple matches.
	// Checking the result after execution could report an error after a standalone mutation has committed.
	// The returned value is decoded after a standalone mutation commits. fg_PostgresAppendReturningColumn moves the range and finiteness checks of the
	// mapped field into the statement. Any other value the client cannot decode, such as a JSON number beyond the range of fp64 written outside the ORM, is reported
	// after the change is applied.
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

	enum class EPostgresLiveIndex : uint8
	{
		mc_NotOwned        // No index of the table holds the name, or a constraint owns the index.
		, mc_Declared
		, mc_UniqueKeyKept // Another unique index of the table holds the name, and the declared unique index enforces its key over every row.
		, mc_Unique        // Another unique index of the table holds the name.
		, mc_Other
	};

	// Reads the live index that holds the name of _Index and compares it with the declaration. A declared unique index keeps the key of a live one, which
	// can be partial, when it has the same columns, and the live index compares them with their collations and the default operator classes and treats NULLs
	// as distinct. Creating the declared index checks the rows that a partial index didn't cover. Only the key columns, the first indnkeyatts of indkey,
	// define uniqueness; INCLUDE columns follow them, and a declaration creates no INCLUDE columns. The live index is the declared one only when it is also
	// a B-tree with the ascending, NULLS LAST keys that declarations create; the sort options don't change what a unique index enforces.
	auto fg_PostgresLiveIndexOfDeclaration(NConcurrency::TCActor<CPostgresClientActor> _Client, CSqlTableDescription _Table, CSqlIndexDescription _Index)
		-> NConcurrency::TCFuture<EPostgresLiveIndex>
	{
		using namespace NStr;

		NContainer::TCVector<CPostgresValue> Values;
		Values.f_InsertLast(_Index.f_Name());
		// Read indnullsnotdistinct through to_jsonb for compatibility with PostgreSQL versions before 15.
		// Compare the stored schema name directly because a regnamespace cast parses it as an identifier and folds its case.
		auto Result = co_await _Client
			(
				&CPostgresClientActor::f_ExecuteWithParameters
				, NStr::CStr
				(
					"SELECT tbl.relname::text, idx.indisunique, EXISTS (SELECT 1 FROM pg_constraint con WHERE con.contype IN ('p', 'u', 'x') AND con.conindid = idx.indexrelid), "
					"array_to_string(ARRAY(SELECT octet_length(att.attname)::text || ':' || att.attname::text FROM unnest(idx.indkey::int2[]) WITH ORDINALITY AS key(attnum, ord) "
					"JOIN pg_attribute att ON att.attrelid = idx.indrelid AND att.attnum = key.attnum WHERE key.ord <= idx.indnkeyatts ORDER BY key.ord), ','), "
					"idx.indpred IS NULL, "
					"idx.indisvalid AND idx.indisready, "
					"ARRAY(SELECT unnest(idx.indcollation::oid[])) = ARRAY(SELECT att.attcollation FROM unnest(idx.indkey::int2[]) WITH ORDINALITY AS key(attnum, ord) "
					"JOIN pg_attribute att ON att.attrelid = idx.indrelid AND att.attnum = key.attnum WHERE key.ord <= idx.indnkeyatts ORDER BY key.ord), "
					"NOT COALESCE((to_jsonb(idx)->>'indnullsnotdistinct')::boolean, false), "
					"idx.indexprs IS NULL, "
					"NOT EXISTS (SELECT 1 FROM unnest(idx.indclass::oid[]) AS cls(oid) JOIN pg_opclass opc ON opc.oid = cls.oid WHERE NOT opc.opcdefault), "
					"idx.indnatts = idx.indnkeyatts, "
					"ic.relam = (SELECT am.oid FROM pg_am am WHERE am.amname = 'btree') "
					"AND NOT EXISTS (SELECT 1 FROM unnest(idx.indoption::int2[]) WITH ORDINALITY AS opt(flags, ord) WHERE opt.ord <= idx.indnkeyatts AND opt.flags <> 0) "
					"FROM pg_index idx JOIN pg_class ic ON ic.oid = idx.indexrelid JOIN pg_namespace ns ON ns.oid = ic.relnamespace JOIN pg_class tbl ON tbl.oid = idx.indrelid "
					"WHERE ic.relname = $1 AND ns.nspname = current_schema()"
				)
				, fg_Move(Values)
			)
		;

		// Length prefixes keep a column name containing a separator from matching a different list.
		NStr::CStr Columns;
		for (auto const *pColumn : _Index.m_Columns)
		{
			if (!Columns.f_IsEmpty())
				Columns += ",";
			Columns += "{}:{}"_f << pColumn->f_GetLen() << *pColumn;
		}

		if (Result.m_Rows.f_GetLen() != 1 || Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() != _Table.f_Name() || Result.m_Rows[0].m_Values[2].f_GetAsType<bool>())
			co_return EPostgresLiveIndex::mc_NotOwned;

		auto const &Live = Result.m_Rows[0].m_Values;
		bool bLiveUnique = Live[1].f_GetAsType<bool>();
		bool bSameKey
			= Live[3].f_GetAsType<NStr::CStr>() == Columns && Live[6].f_GetAsType<bool>() && Live[7].f_GetAsType<bool>() && Live[8].f_GetAsType<bool>() && Live[9].f_GetAsType<bool>()
		;

		if (bSameKey && bLiveUnique == _Index.f_IsUnique() && Live[4].f_GetAsType<bool>() && Live[5].f_GetAsType<bool>() && Live[10].f_GetAsType<bool>() && Live[11].f_GetAsType<bool>())
			co_return EPostgresLiveIndex::mc_Declared;

		if (bSameKey && bLiveUnique && _Index.f_IsUnique())
			co_return EPostgresLiveIndex::mc_UniqueKeyKept;

		co_return bLiveUnique ? EPostgresLiveIndex::mc_Unique : EPostgresLiveIndex::mc_Other;
	}

	// Replacing a unique index that the schema doesn't own would silently allow the duplicates it rejects.
	NException::CExceptionPointer fg_PostgresUntrackedUniqueIndexReplacedError(CSqlTableDescription const &_Table, CSqlIndexDescription const &_Index)
	{
		using namespace NStr;

		return DMibErrorDatabaseInstance
			(
				"PostgreSQL table '{}' has unique index '{}' that the schema has not declared; replacing it with the declared index would drop its uniqueness"_f
				<< _Table.f_Name()
				<< _Index.f_Name()
			)
		;
	}

	// IF NOT EXISTS can silently skip a declared index when another relation owns the name, including a PRIMARY KEY or UNIQUE index.
	// _bUntracked tells that the prior schema didn't declare the index, so a live unique index of that name is a rule the schema doesn't own.
	NConcurrency::TCFuture<void> fg_PostgresEnsureIndex(NConcurrency::TCActor<CPostgresClientActor> _Client, CSqlTableDescription _Table, CSqlIndexDescription _Index, bool _bUntracked)
	{
		using namespace NStr;

		co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresCreateIndex(_Table, _Index, true));

		auto LiveIndex = co_await fg_PostgresLiveIndexOfDeclaration(_Client, _Table, _Index);
		if (LiveIndex == EPostgresLiveIndex::mc_NotOwned)
			co_return DMibErrorDatabaseInstance("PostgreSQL index name '{}' of table '{}' is already used by another index"_f << _Index.f_Name() << _Table.f_Name());

		if (LiveIndex == EPostgresLiveIndex::mc_Declared)
			co_return {};

		if (_bUntracked && LiveIndex == EPostgresLiveIndex::mc_Unique)
			co_return fg_PostgresUntrackedUniqueIndexReplacedError(_Table, _Index);

		NStr::CStr DropSql;
		{
			NStr::CStr::CAppender Appender(DropSql);
			Appender += "DROP INDEX ";
			fg_PostgresAppendQuotedIdentifier(Appender, _Index.f_Name());
		}
		co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(DropSql));
		co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresCreateIndex(_Table, _Index, false));

		co_return {};
	}

	// PostgreSQL truncates identifiers past 63 bytes, so later catalog lookups by the full name would miss them.
	NException::CExceptionPointer fg_PostgresValidateSchemaVersions(NContainer::TCVector<CSqlSchemaVersionDescription> const &_Versions)
	{
		using namespace NStr;

		constexpr umint c_MaxIdentifierBytes = 63;
		NStr::CStr const *pTooLong = nullptr;
		auto fCheck = [&](NStr::CStr const &_Identifier)
			{
				if (!pTooLong && umint(_Identifier.f_GetLen()) > c_MaxIdentifierBytes)
					pTooLong = &_Identifier;
			}
		;

		for (umint iVersion = 0; iVersion < _Versions.f_GetLen(); ++iVersion)
		{
			auto const &Version = _Versions[iVersion];

			// An empty ID means there is no applied version.
			if (Version.f_ID().f_IsEmpty())
				return DMibErrorDatabaseInstance("SQL schema version ID cannot be empty");

			// A repeated ID would hide the later applied version in lookups.
			for (umint iOther = 0; iOther < iVersion; ++iOther)
			{
				if (_Versions[iOther].f_ID() == Version.f_ID())
					return DMibErrorDatabaseInstance("SQL schema version ID '{}' is used more than once"_f << Version.f_ID());
			}

			for (auto const &Table : Version.m_Database.m_Tables)
			{
				fCheck(Table.f_Name());
				for (auto const &Column : Table.m_Columns)
				{
					fCheck(Column.f_Name());
					if (Column.f_IsGeneratedOnAnyBackend() && !fg_PostgresColumnIsGenerated(Column))
					{
						return DMibErrorDatabaseInstance
							(
								"SQL column '{}.{}' is generated on another backend but has no PostgreSQL generated expression"_f << Table.f_Name() << Column.f_Name()
							)
						;
					}
				}
				for (auto const &Index : Table.m_Indexes)
					fCheck(Index.f_Name());
				for (umint iConstraint = 0; iConstraint < Table.m_Constraints.f_GetLen(); ++iConstraint)
				{
					auto const &Constraint = Table.m_Constraints[iConstraint];
					fCheck(Constraint.f_Name());
					for (umint iOther = 0; iOther < iConstraint; ++iOther)
					{
						if (Table.m_Constraints[iOther].f_Name() == Constraint.f_Name())
							return DMibErrorDatabaseInstance("SQL table '{}' declares constraint '{}' more than once"_f << Table.f_Name() << Constraint.f_Name());
					}
				}
			}
		}

		if (pTooLong)
			return DMibErrorDatabaseInstance("PostgreSQL identifier '{}' is longer than {} bytes"_f << *pTooLong << c_MaxIdentifierBytes);

		return {};
	}

	CSqlTableDescription const *fg_PostgresFindTable(CSqlSchemaVersionDescription const &_Schema, NStr::CStr const &_TableName)
	{
		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			if (Table.f_Name() == _TableName)
				return &Table;
		}

		return nullptr;
	}

	CSqlTableDescription *fg_PostgresFindTable(CSqlSchemaVersionDescription &_Schema, NStr::CStr const &_TableName)
	{
		for (auto &Table : _Schema.m_Database.m_Tables)
		{
			if (Table.f_Name() == _TableName)
				return &Table;
		}

		return nullptr;
	}

	void fg_PostgresRenameColumnReference(NContainer::TCVector<NStr::CStr const *> &_Columns, NStr::CStr const *_pOldName, NStr::CStr const *_pNewName)
	{
		for (auto &pColumn : _Columns)
		{
			if (*pColumn == *_pOldName)
				pColumn = _pNewName;
		}
	}

	void fg_PostgresRemoveForeignKeyConstraints(CSqlTableDescription &_Table)
	{
		for (umint iConstraint = _Table.m_Constraints.f_GetLen(); iConstraint-- > 0;)
		{
			if (_Table.m_Constraints[iConstraint].m_Type == ESqlConstraintType::mc_ForeignKey)
				_Table.m_Constraints.f_Remove(iConstraint);
		}
	}

	NStr::CStr fg_PostgresDropConstraintIfExistsSql(CSqlTableDescription const &_Table, CSqlConstraintDescription const &_Constraint)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "ALTER TABLE ";
			fg_PostgresAppendQuotedIdentifier(Appender, _Table.f_Name());
			Appender += " DROP CONSTRAINT IF EXISTS ";
			fg_PostgresAppendQuotedIdentifier(Appender, _Constraint.f_Name());
		}

		return Sql;
	}

	NStr::CStr fg_PostgresRenameConstraintSql(CSqlTableDescription const &_Table, NStr::CStr const &_OldName, NStr::CStr const &_NewName)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "ALTER TABLE ";
			fg_PostgresAppendQuotedIdentifier(Appender, _Table.f_Name());
			Appender += " RENAME CONSTRAINT ";
			fg_PostgresAppendQuotedIdentifier(Appender, _OldName);
			Appender += " TO ";
			fg_PostgresAppendQuotedIdentifier(Appender, _NewName);
		}

		return Sql;
	}

	// A CHECK of a table that a migration's column drop stopped tracking.
	struct CPostgresStoppedCheck
	{
		NStr::CStr m_TableName; // The name that the migration's operations so far give the table.
		NStr::CStr m_Name;
	};

	// Owns rewritten strings and column options borrowed by the planned schema.
	struct CPostgresPlannedSchemaStorage
	{
		NContainer::TCVector<NStorage::TCUniquePointer<NStr::CStr>> m_Strings;
		NContainer::TCVector<NStorage::TCUniquePointer<NContainer::TCVector<CNonPortableColumnOptions>>> m_Options;
		NContainer::TCVector<CPostgresStoppedCheck> m_StoppedChecks; // The text scan can stop tracking a CHECK that the column drop keeps.
	};

	// PostgreSQL drops a CHECK whose expression mentions the dropped column and keeps enforcing the others, so those stay tracked. _pLiveDroppedChecks names
	// the CHECKs that the catalog says the drop removed; without it, as in a plan, a text scan decides, which can read a column named like a keyword, such as
	// between, as syntax.
	void fg_PostgresRemoveConstraintsForColumn
		(
			CSqlTableDescription &_Table
			, NStr::CStr const &_ColumnName
			, NContainer::TCVector<NStr::CStr> const *_pLiveDroppedChecks
			, CPostgresPlannedSchemaStorage &o_Storage
		)
	{
		for (umint iConstraint = _Table.m_Constraints.f_GetLen(); iConstraint-- > 0;)
		{
			auto const &Constraint = _Table.m_Constraints[iConstraint];
			bool bReferencesColumn = false;
			if (Constraint.m_Type == ESqlConstraintType::mc_Check && _pLiveDroppedChecks)
			{
				for (auto const &DroppedCheck : *_pLiveDroppedChecks)
					bReferencesColumn = bReferencesColumn || DroppedCheck == Constraint.f_Name();
			}
			else if (Constraint.m_Type == ESqlConstraintType::mc_Check)
				bReferencesColumn = NPrivate::fg_SqlTextMentionsPostgresColumn(Constraint.f_CheckSql(), _ColumnName);

			for (NStr::CStr const *pColumn : Constraint.m_Columns)
			{
				if (pColumn && *pColumn == _ColumnName)
				{
					bReferencesColumn = true;
					break;
				}
			}

			if (!bReferencesColumn)
				continue;

			if (Constraint.m_Type == ESqlConstraintType::mc_Check)
				o_Storage.m_StoppedChecks.f_InsertLast({.m_TableName = _Table.f_Name(), .m_Name = Constraint.f_Name()});

			_Table.m_Constraints.f_Remove(iConstraint);
		}
	}

	// Keep columns that a later operation drops so intervening operations can still read them.
	// _Operation belongs to _Migration, and _pPlannedTable describes the table immediately before that operation.
	auto fg_PostgresRebuildTableKeepingLaterDrops
		(
			CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaMigrationOperationDescription const &_Operation
			, CSqlTableDescription const &_TargetTable
			, CSqlTableDescription const *_pPlannedTable
		)
		-> CSqlTableDescription
	{
		CSqlTableDescription Table = _TargetTable;
		Table.m_pName = _Operation.m_pTableName;
		if (!_pPlannedTable)
			return Table;

		// Later drops name the table by the name that the table renames between them and the rebuild give it.
		NStr::CStr const *pTableName = _Operation.m_pTableName;
		umint iOperation = umint(&_Operation - _Migration.m_Operations.f_GetArray());
		for (umint iLater = iOperation + 1; iLater < _Migration.m_Operations.f_GetLen(); ++iLater)
		{
			auto const &Later = _Migration.m_Operations[iLater];
			if (Later.m_Type == ESqlSchemaMigrationOperationType::mc_RenameTable && *Later.m_pOldName == *pTableName)
				pTableName = Later.m_pNewName;
			else if (Later.m_Type == ESqlSchemaMigrationOperationType::mc_DropTable && *Later.m_pTableName == *pTableName)
				break;

			if (Later.m_Type != ESqlSchemaMigrationOperationType::mc_DropColumn || *Later.m_pTableName != *pTableName)
				continue;

			CSqlColumnDescription const *pPlannedColumn = nullptr;
			for (auto const &Column : _pPlannedTable->m_Columns)
			{
				if (Column.f_Name() == *Later.m_pOldName)
				{
					pPlannedColumn = &Column;
					break;
				}
			}

			if (!pPlannedColumn)
				continue;

			bool bDeclaredAgain = false;
			for (auto &Column : Table.m_Columns)
			{
				if (Column.f_Name() == *Later.m_pOldName)
				{
					Column = *pPlannedColumn;
					bDeclaredAgain = true;
					break;
				}
			}

			if (!bDeclaredAgain)
			{
				Table.m_Columns.f_InsertLast(*pPlannedColumn);
				continue;
			}

			// The target's definition of the name and its constraints and indexes belong to the column that replaces the dropped one, and the additive
			// pass adds them after the drop. Before it, the stored values can violate them.
			for (umint iConstraint = Table.m_Constraints.f_GetLen(); iConstraint-- > 0;)
			{
				auto const &Constraint = Table.m_Constraints[iConstraint];
				bool bUsesColumn = Constraint.m_Type == ESqlConstraintType::mc_Check && NPrivate::fg_SqlTextMentionsPostgresColumn(Constraint.f_CheckSql(), *Later.m_pOldName);
				for (NStr::CStr const *pColumn : Constraint.m_Columns)
					bUsesColumn = bUsesColumn || (pColumn && *pColumn == *Later.m_pOldName);

				if (bUsesColumn)
					Table.m_Constraints.f_Remove(iConstraint);
			}

			for (umint iIndex = Table.m_Indexes.f_GetLen(); iIndex-- > 0;)
			{
				bool bUsesColumn = false;
				for (NStr::CStr const *pColumn : Table.m_Indexes[iIndex].m_Columns)
					bUsesColumn = bUsesColumn || (pColumn && *pColumn == *Later.m_pOldName);

				if (bUsesColumn)
					Table.m_Indexes.f_Remove(iIndex);
			}
		}

		return Table;
	}

	// Constraint names are unique per table. A declaration using the child's foreign key name replaces that key regardless of type or target.
	bool fg_PostgresSchemaDeclaresConstraint(CSqlSchemaVersionDescription const &_Schema, NStr::CStr const &_ChildTable, NStr::CStr const &_ConstraintName)
	{
		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			if (Table.f_Name() != _ChildTable)
				continue;

			for (auto const &Constraint : Table.m_Constraints)
			{
				if (Constraint.f_Name() == _ConstraintName)
					return true;
			}
		}

		return false;
	}

	// Returns the name that the operations after _Operation give the table, or an empty string when one of them drops it. _Operation belongs to _Migration.
	NStr::CStr fg_PostgresTableNameAfterMigration(CSqlSchemaMigrationDescription const &_Migration, CSqlSchemaMigrationOperationDescription const &_Operation, NStr::CStr const &_TableName)
	{
		NStr::CStr TableName = _TableName;
		umint iOperation = umint(&_Operation - _Migration.m_Operations.f_GetArray());
		for (umint iLater = iOperation + 1; iLater < _Migration.m_Operations.f_GetLen(); ++iLater)
		{
			auto const &Later = _Migration.m_Operations[iLater];
			if (Later.m_Type == ESqlSchemaMigrationOperationType::mc_RenameTable && *Later.m_pOldName == TableName)
				TableName = *Later.m_pNewName;
			else if (Later.m_Type == ESqlSchemaMigrationOperationType::mc_DropTable && *Later.m_pTableName == TableName)
				return {};
		}

		return TableName;
	}

	// A rebuilt table takes the target definition of the name that later renames give it, since the target can declare another table under its current name.
	// _Operation belongs to _Migration.
	auto fg_PostgresFindRebuildTarget
		(
			CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaMigrationOperationDescription const &_Operation
			, CSqlSchemaVersionDescription const &_TargetSchema
		)
		-> CSqlTableDescription const *
	{
		NStr::CStr FinalTableName = fg_PostgresTableNameAfterMigration(_Migration, _Operation, *_Operation.m_pTableName);
		return fg_PostgresFindTable(_TargetSchema, FinalTableName.f_IsEmpty() ? *_Operation.m_pTableName : FinalTableName);
	}

	// _pLiveDroppedChecks names the CHECKs that a column drop of _Operation removed from the live table, or is null when the catalog wasn't read.
	void fg_PostgresApplyMigrationOperationToPlannedSchema
		(
			CSqlSchemaVersionDescription &_Schema
			, CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaMigrationOperationDescription const &_Operation
			, CSqlSchemaVersionDescription const &_TargetSchema
			, NContainer::TCVector<NStr::CStr> const *_pLiveDroppedChecks
			, CPostgresPlannedSchemaStorage &o_Storage
		)
	{
		switch (_Operation.m_Type)
		{
		case ESqlSchemaMigrationOperationType::mc_RenameTable:
			if (CSqlTableDescription *pTable = fg_PostgresFindTable(_Schema, *_Operation.m_pOldName))
				pTable->m_pName = _Operation.m_pNewName;

			for (auto &StoppedCheck : o_Storage.m_StoppedChecks)
			{
				if (StoppedCheck.m_TableName == *_Operation.m_pOldName)
					StoppedCheck.m_TableName = *_Operation.m_pNewName;
			}

			for (auto &Table : _Schema.m_Database.m_Tables)
			{
				for (auto &Constraint : Table.m_Constraints)
				{
					if (Constraint.m_Type == ESqlConstraintType::mc_ForeignKey && Constraint.f_ReferencedTable() == *_Operation.m_pOldName)
						Constraint.m_pReferencedTable = _Operation.m_pNewName;
				}
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_RenameColumn:
			if (CSqlTableDescription *pTable = fg_PostgresFindTable(_Schema, *_Operation.m_pTableName))
			{
				for (auto &Column : pTable->m_Columns)
				{
					if (Column.f_Name() == *_Operation.m_pOldName)
					{
						Column.m_pName = _Operation.m_pNewName;
						break;
					}
				}

				for (auto &Index : pTable->m_Indexes)
					fg_PostgresRenameColumnReference(Index.m_Columns, _Operation.m_pOldName, _Operation.m_pNewName);

				for (auto &Constraint : pTable->m_Constraints)
					fg_PostgresRenameColumnReference(Constraint.m_Columns, _Operation.m_pOldName, _Operation.m_pNewName);

				// PostgreSQL rewrites generated expressions when it renames a referenced column.
				for (auto &Column : pTable->m_Columns)
				{
					CNonPortableColumnOptions const *pOptions = Column.f_NonPortableOptions(NStr::gc_Str<"postgres">.m_Str);
					if (!pOptions || pOptions->m_pGeneratedSql->f_IsEmpty())
						continue;

					NStr::CStr Renamed = NPrivate::fg_SqlTextRenameIdentifier(*pOptions->m_pGeneratedSql, *_Operation.m_pOldName, *_Operation.m_pNewName);
					if (Renamed == *pOptions->m_pGeneratedSql)
						continue;

					auto &pGeneratedSql = o_Storage.m_Strings.f_InsertLast(NStorage::TCUniquePointer<NStr::CStr>(fg_Construct(fg_Move(Renamed))));
					auto &pOptionsCopy = o_Storage.m_Options.f_InsertLast(NStorage::TCUniquePointer<NContainer::TCVector<CNonPortableColumnOptions>>(fg_Construct()));
					for (umint iOption = 0; iOption < Column.m_nNonPortableOptions; ++iOption)
					{
						CNonPortableColumnOptions Option = Column.m_pNonPortableOptions[iOption];
						if (&Column.m_pNonPortableOptions[iOption] == pOptions)
							Option.m_pGeneratedSql = pGeneratedSql.f_Get();
						pOptionsCopy->f_InsertLast(Option);
					}

					Column.m_pNonPortableOptions = pOptionsCopy->f_GetArray();
				}

				// PostgreSQL rewrites CHECK expressions when a column is renamed and keeps enforcing them. The tracked text needs the same rename.
				for (auto &Constraint : pTable->m_Constraints)
				{
					if (Constraint.m_Type != ESqlConstraintType::mc_Check)
						continue;

					NStr::CStr Renamed = NPrivate::fg_SqlTextRenameIdentifier(Constraint.f_CheckSql(), *_Operation.m_pOldName, *_Operation.m_pNewName);
					if (Renamed == Constraint.f_CheckSql())
						continue;

					Constraint.m_pCheckSql = o_Storage.m_Strings.f_InsertLast(NStorage::TCUniquePointer<NStr::CStr>(fg_Construct(fg_Move(Renamed)))).f_Get();
				}
			}

			for (auto &Table : _Schema.m_Database.m_Tables)
			{
				for (auto &Constraint : Table.m_Constraints)
				{
					if (Constraint.m_Type == ESqlConstraintType::mc_ForeignKey && Constraint.f_ReferencedTable() == *_Operation.m_pTableName)
						fg_PostgresRenameColumnReference(Constraint.m_ReferencedColumns, _Operation.m_pOldName, _Operation.m_pNewName);
				}
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_DropTable:
			for (umint iTable = 0; iTable < _Schema.m_Database.m_Tables.f_GetLen(); ++iTable)
			{
				if (_Schema.m_Database.m_Tables[iTable].f_Name() == *_Operation.m_pTableName)
				{
					_Schema.m_Database.m_Tables.f_Remove(iTable);
					break;
				}
			}

			for (umint iCheck = o_Storage.m_StoppedChecks.f_GetLen(); iCheck-- > 0;)
			{
				if (o_Storage.m_StoppedChecks[iCheck].m_TableName == *_Operation.m_pTableName)
					o_Storage.m_StoppedChecks.f_Remove(iCheck);
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_DropColumn:
			if (CSqlTableDescription *pTable = fg_PostgresFindTable(_Schema, *_Operation.m_pTableName))
			{
				for (umint iColumn = 0; iColumn < pTable->m_Columns.f_GetLen(); ++iColumn)
				{
					if (pTable->m_Columns[iColumn].f_Name() == *_Operation.m_pOldName)
					{
						pTable->m_Columns.f_Remove(iColumn);
						break;
					}
				}

				// PostgreSQL can drop constraints with the column. Stop tracking those constraints so the additive pass can reuse their names.
				fg_PostgresRemoveConstraintsForColumn(*pTable, *_Operation.m_pOldName, _pLiveDroppedChecks, o_Storage);
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_RebuildTable:
			// The additive pass restores foreign keys once all referenced tables exist.
			if (CSqlTableDescription const *pTarget = fg_PostgresFindRebuildTarget(_Migration, _Operation, _TargetSchema))
			{
				if (CSqlTableDescription *pPlanned = fg_PostgresFindTable(_Schema, *_Operation.m_pTableName))
				{
					*pPlanned = fg_PostgresRebuildTableKeepingLaterDrops(_Migration, _Operation, *pTarget, pPlanned);
					fg_PostgresRemoveForeignKeyConstraints(*pPlanned);
				}
			}

			// Rebuilding drops child foreign keys. After all migration operations, the additive pass installs a key that the child's final table declares
			// under the key's name, and the restore replays the other keys. The planned schema keeps the replayed keys, so the additive pass refuses a
			// key that the target leaves out as no longer declared, as it does without the rebuild, and renames a key that the target declares under
			// another name.
			for (auto &Table : _Schema.m_Database.m_Tables)
			{
				NStr::CStr FinalTableName = fg_PostgresTableNameAfterMigration(_Migration, _Operation, Table.f_Name());
				for (umint iConstraint = Table.m_Constraints.f_GetLen(); iConstraint-- > 0;)
				{
					auto const &Constraint = Table.m_Constraints[iConstraint];
					if (Constraint.m_Type != ESqlConstraintType::mc_ForeignKey || Constraint.f_ReferencedTable() != *_Operation.m_pTableName)
						continue;

					if (!FinalTableName.f_IsEmpty() && fg_PostgresSchemaDeclaresConstraint(_TargetSchema, FinalTableName, Constraint.f_Name()))
						Table.m_Constraints.f_Remove(iConstraint);
				}
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_UpdateColumnSql: break;
		}
	}

	// Returns umint(-1) when no migration goes from _FromVersionID to _ToVersionID.
	umint fg_PostgresFindMigration(NContainer::TCVector<CSqlSchemaMigrationDescription> const &_Migrations, NStr::CStr const &_FromVersionID, NStr::CStr const &_ToVersionID)
	{
		for (auto const &Migration : _Migrations)
		{
			if (*Migration.m_pFromVersionID == _FromVersionID && *Migration.m_pToVersionID == _ToVersionID)
				return umint(&Migration - _Migrations.f_GetArray());
		}

		return umint(-1);
	}

	bool fg_PostgresTableHasConstraint(CSqlTableDescription const *_pTable, NStr::CStr const &_ConstraintName)
	{
		if (!_pTable)
			return false;

		for (auto const &Constraint : _pTable->m_Constraints)
		{
			if (Constraint.f_Name() == _ConstraintName)
				return true;
		}

		return false;
	}

	// A version that only renames a constraint must rename the live constraint. A second primary key fails, and a second copy of another constraint
	// leaves the old one holding the old name, with the backing index of a UNIQUE constraint, so a later version that declares that name again fails.
	// A table declares each rule once, so at most one declared constraint matches a tracked one missing by name. A UNIQUE constraint on the primary key
	// columns repeats the key, and CREATE TABLE leaves it out.
	auto fg_PostgresRenamedConstraint(CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable, CSqlConstraintDescription const &_Constraint)
		-> CSqlConstraintDescription const *
	{
		if (!_pPreviousTable)
			return nullptr;

		for (auto const &PreviousConstraint : _pPreviousTable->m_Constraints)
		{
			if (PreviousConstraint.m_Type != _Constraint.m_Type || fg_PostgresTableHasConstraint(&_Table, PreviousConstraint.f_Name()))
				continue;

			CSqlConstraintDescription NamedPreviousConstraint = PreviousConstraint;
			NamedPreviousConstraint.m_pName = _Constraint.m_pName;
			if (fg_PostgresConstraintDefinitionSql(NamedPreviousConstraint) == fg_PostgresConstraintDefinitionSql(_Constraint))
				return &PreviousConstraint;
		}

		return nullptr;
	}

	NContainer::TCVector<NStr::CStr const *> fg_PostgresCommonColumns(CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable)
	{
		NContainer::TCVector<NStr::CStr const *> ExistingColumns;
		if (!_pPreviousTable)
			return ExistingColumns;

		for (auto const &Column : _Table.m_Columns)
		{
			// The database recomputes generated columns. Including one in the copy's INSERT list would fail.
			if (fg_PostgresColumnIsGenerated(Column))
				continue;

			for (auto const &PreviousColumn : _pPreviousTable->m_Columns)
			{
				if (Column.f_Name() == PreviousColumn.f_Name())
				{
					ExistingColumns.f_InsertLast(&Column.f_Name());
					break;
				}
			}
		}

		return ExistingColumns;
	}

	NStr::CStr fg_PostgresResetSerialSequenceSql(NStr::CStr const &_TableName, NStr::CStr const &_ColumnName, NStr::CStr const *_pPreviousTableName = nullptr);

	// PostgreSQL truncates identifiers past 63 bytes. Hash a long name so catalog lookups can still find the scratch table.
	NStr::CStr fg_PostgresScratchTableName(NStr::CStr const &_Prefix, NStr::CStr const &_TableName)
	{
		if (_Prefix.f_GetLen() + _TableName.f_GetLen() <= 63)
			return _Prefix + _TableName;

		uint64 Hash = 14695981039346656037ull;
		for (aint iChar = 0; iChar < _TableName.f_GetLen(); ++iChar)
			Hash = (Hash ^ uint64(uint8(_TableName.f_GetAt(iChar)))) * 1099511628211ull;

		return NStr::CStr::CFormat("{}{nfh,sj16,sf0}") << _Prefix << Hash;
	}

	NStr::CStr fg_PostgresRebuildScratchTableName(NStr::CStr const &_TableName)
	{
		return fg_PostgresScratchTableName("__mib_rebuild_old_", _TableName);
	}

	// Renaming a table leaves its backing index names in the schema-wide namespace. RENAME CONSTRAINT also renames the backing index,
	// freeing its name for the replacement table.
	// Read the constraint names from the catalog because a column constraint can have a name absent from the schema declaration.
	NStr::CStr fg_PostgresRenameRebuildConstraintsSql(NStr::CStr const &_OldTableName)
	{
		// The dollar-quote delimiter must be absent from the table name inserted into the body.
		NStr::CStr Tag = "$mib_rebuild$";
		for (umint iTag = 0; _OldTableName.f_Find(Tag) >= 0; ++iTag)
			Tag = NStr::CStr::CFormat("$mib_rebuild_{}$") << iTag;

		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "DO ";
			Appender += Tag;
			Appender += " DECLARE Constraint_ record; iConstraint integer := 0; BEGIN "
				"FOR Constraint_ IN SELECT conname::text AS name FROM pg_constraint WHERE contype IN ('p', 'u', 'x') AND conrelid = quote_ident("
			;
			fg_PostgresAppendStringLiteral(Appender, _OldTableName);
			Appender += ")::regclass ORDER BY oid LOOP EXECUTE format('ALTER TABLE %I RENAME CONSTRAINT %I TO %I', ";
			fg_PostgresAppendStringLiteral(Appender, _OldTableName);
			Appender += ", Constraint_.name, '__mib_rebuild_old_constraint_' || iConstraint); iConstraint := iConstraint + 1; END LOOP; END ";
			Appender += Tag;
		}

		return Sql;
	}

	NStr::CStr fg_PostgresRebuildCopyRowsSql(CSqlTableDescription const &_Table, NStr::CStr const &_OldTableName, NContainer::TCVector<NStr::CStr const *> const &_ExistingColumns)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "INSERT INTO ";
			fg_PostgresAppendQuotedIdentifier(Appender, _Table.f_Name());
			if (_ExistingColumns.f_IsEmpty())
			{
				// Without shared columns, insert a row of defaults for each source row.
				Appender += " SELECT FROM ";
				fg_PostgresAppendQuotedIdentifier(Appender, _OldTableName);
			}
			else
			{
				Appender += " (";
				for (umint iExistingColumn = 0; iExistingColumn < _ExistingColumns.f_GetLen(); ++iExistingColumn)
				{
					if (iExistingColumn != 0)
						Appender += ", ";

					fg_PostgresAppendQuotedIdentifier(Appender, *_ExistingColumns[iExistingColumn]);
				}
				Appender += ") SELECT ";
				for (umint iExistingColumn = 0; iExistingColumn < _ExistingColumns.f_GetLen(); ++iExistingColumn)
				{
					if (iExistingColumn != 0)
						Appender += ", ";

					fg_PostgresAppendQuotedIdentifier(Appender, *_ExistingColumns[iExistingColumn]);
				}
				Appender += " FROM ";
				fg_PostgresAppendQuotedIdentifier(Appender, _OldTableName);
			}
		}

		return Sql;
	}

	bool fg_PostgresRebuildColumnIsShared(NContainer::TCVector<NStr::CStr const *> const &_ExistingColumns, NStr::CStr const &_ColumnName)
	{
		for (auto const *pColumnName : _ExistingColumns)
		{
			if (*pColumnName == _ColumnName)
				return true;
		}

		return false;
	}

	auto fg_PostgresRebuildTableStatements
		(
			CSqlTableDescription const &_Table
			, NContainer::TCVector<NStr::CStr const *> const &_ExistingColumns
			, CSqlSchemaVersionDescription const *_pPreviousSchema
			, NContainer::TCVector<CPostgresPlannedForeignKey> &o_ForeignKeys
		)
		-> NContainer::TCVector<NStr::CStr>
	{
		using namespace NStr;

		NContainer::TCVector<NStr::CStr> Statements;
		NStr::CStr OldTableName = fg_PostgresRebuildScratchTableName(_Table.f_Name());

		// Child foreign keys follow the renamed table and block its drop. Retarget those keys to the replacement table and leave self-references to the additive pass.
		struct CPlannedChildForeignKey
		{
			CSqlTableDescription const *m_pTable = nullptr;
			CSqlConstraintDescription const *m_pConstraint = nullptr;
		};

		NContainer::TCVector<CPlannedChildForeignKey> ChildForeignKeys;
		if (_pPreviousSchema)
		{
			for (auto const &ChildTable : _pPreviousSchema->m_Database.m_Tables)
			{
				if (ChildTable.f_Name() == _Table.f_Name())
					continue;

				for (auto const &Constraint : ChildTable.m_Constraints)
				{
					if (Constraint.m_Type == ESqlConstraintType::mc_ForeignKey && Constraint.f_ReferencedTable() == _Table.f_Name())
						ChildForeignKeys.f_InsertLast(CPlannedChildForeignKey{&ChildTable, &Constraint});
				}
			}
		}

		for (auto const &ChildForeignKey : ChildForeignKeys)
		{
			NStr::CStr Sql;
			{
				NStr::CStr::CAppender Appender(Sql);
				Appender += "ALTER TABLE ";
				fg_PostgresAppendQuotedIdentifier(Appender, ChildForeignKey.m_pTable->f_Name());
				Appender += " DROP CONSTRAINT ";
				fg_PostgresAppendQuotedIdentifier(Appender, ChildForeignKey.m_pConstraint->f_Name());
			}
			Statements.f_InsertLast(fg_Move(Sql));
		}

		{
			NStr::CStr Sql;
			{
				NStr::CStr::CAppender Appender(Sql);
				Appender += "ALTER TABLE ";
				fg_PostgresAppendQuotedIdentifier(Appender, _Table.f_Name());
				Appender += " RENAME TO ";
				fg_PostgresAppendQuotedIdentifier(Appender, OldTableName);
			}
			Statements.f_InsertLast(fg_Move(Sql));
		}

		Statements.f_InsertLast(fg_PostgresRenameRebuildConstraintsSql(OldTableName));

		// Referenced tables may be missing until the additive pass creates them.
		Statements.f_InsertLast(fg_PostgresCreateTable(_Table, false, false));
		Statements.f_InsertLast(fg_PostgresRebuildCopyRowsSql(_Table, OldTableName, _ExistingColumns));

		// Copying explicit IDs does not advance owned sequences, so a later default insert could reuse an ID.
		for (auto const &Column : _Table.m_Columns)
		{
			if (!fg_IsSet(Column.m_Flags, ESqlColumnFlag::mc_AutoIncrement))
				continue;

			bool bShared = fg_PostgresRebuildColumnIsShared(_ExistingColumns, Column.f_Name());
			Statements.f_InsertLast(fg_PostgresResetSerialSequenceSql(_Table.f_Name(), Column.f_Name(), bShared ? &OldTableName : nullptr));
		}

		Statements.f_InsertLast(fg_PostgresDropTable(OldTableName));

		// A child foreign key can depend on a unique index, so restore indexes before the keys.
		for (auto const &Index : _Table.m_Indexes)
			Statements.f_InsertLast(fg_PostgresCreateIndex(_Table, Index, true));

		for (auto const &ChildForeignKey : ChildForeignKeys)
			o_ForeignKeys.f_InsertLast({.m_Table = *ChildForeignKey.m_pTable, .m_Constraint = *ChildForeignKey.m_pConstraint});

		return Statements;
	}

	auto fg_PostgresMigrationOperationStatements
		(
			CSqlSchemaMigrationDescription const &_Migration
			, CSqlSchemaMigrationOperationDescription const &_Operation
			, CSqlSchemaVersionDescription const &_TargetSchema
			, CSqlSchemaVersionDescription const *_pPreviousSchema
			, NContainer::TCVector<CPostgresPlannedForeignKey> &o_ForeignKeys
		)
		-> NConcurrency::TCWrapped<NContainer::TCVector<NStr::CStr>>
	{
		using namespace NStr;

		NContainer::TCVector<NStr::CStr> Statements;
		switch (_Operation.m_Type)
		{
		case ESqlSchemaMigrationOperationType::mc_RenameTable: Statements.f_InsertLast(fg_PostgresRenameTable(_Operation)); break;
		case ESqlSchemaMigrationOperationType::mc_RenameColumn: Statements.f_InsertLast(fg_PostgresRenameColumn(_Operation)); break;
		case ESqlSchemaMigrationOperationType::mc_RebuildTable:
			{
				auto pTable = fg_PostgresFindRebuildTarget(_Migration, _Operation, _TargetSchema);
				if (!pTable)
					return DMibErrorDatabaseInstance("Cannot rebuild PostgreSQL table that is not present in target schema: {}"_f << *_Operation.m_pTableName);

				CSqlTableDescription const *pPreviousTable = _pPreviousSchema ? fg_PostgresFindTable(*_pPreviousSchema, *_Operation.m_pTableName) : nullptr;
				CSqlTableDescription Table = fg_PostgresRebuildTableKeepingLaterDrops(_Migration, _Operation, *pTable, pPreviousTable);
				Statements = fg_PostgresRebuildTableStatements(Table, fg_PostgresCommonColumns(Table, pPreviousTable), _pPreviousSchema, o_ForeignKeys);

				break;
			}
		case ESqlSchemaMigrationOperationType::mc_DropTable: Statements.f_InsertLast(fg_PostgresDropTable(*_Operation.m_pTableName)); break;
		case ESqlSchemaMigrationOperationType::mc_DropColumn: Statements.f_InsertLast(fg_PostgresDropColumn(_Operation)); break;
		case ESqlSchemaMigrationOperationType::mc_UpdateColumnSql: Statements.f_InsertLast(fg_PostgresUpdateColumnSql(_Operation)); break;
		}

		return Statements;
	}

	bool fg_PostgresIndexDefinitionChanged(CSqlTableDescription const *_pPreviousTable, CSqlIndexDescription const &_Index)
	{
		if (!_pPreviousTable)
			return false;

		for (auto const &PreviousIndex : _pPreviousTable->m_Indexes)
		{
			if (PreviousIndex.f_Name() != _Index.f_Name())
				continue;

			if (PreviousIndex.f_IsUnique() != _Index.f_IsUnique() || PreviousIndex.m_Columns.f_GetLen() != _Index.m_Columns.f_GetLen())
				return true;

			for (umint iColumn = 0; iColumn < _Index.m_Columns.f_GetLen(); ++iColumn)
			{
				if (*PreviousIndex.m_Columns[iColumn] != *_Index.m_Columns[iColumn])
					return true;
			}

			return false;
		}

		return false;
	}

	NContainer::TCVector<NStr::CStr> fg_PostgresRemovedIndexes(CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable)
	{
		NContainer::TCVector<NStr::CStr> RemovedIndexes;
		if (!_pPreviousTable)
			return RemovedIndexes;

		for (auto const &PreviousIndex : _pPreviousTable->m_Indexes)
		{
			bool bKept = false;
			for (auto const &Index : _Table.m_Indexes)
				bKept = bKept || Index.f_Name() == PreviousIndex.f_Name();

			if (!bKept)
				RemovedIndexes.f_InsertLast(PreviousIndex.f_Name());
		}

		return RemovedIndexes;
	}

	// Returns the names of the indexes of _Table that _pPreviousTable doesn't declare.
	NContainer::TCVector<NStr::CStr> fg_PostgresAddedIndexes(CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable)
	{
		NContainer::TCVector<NStr::CStr> AddedIndexes;
		for (auto const &Index : _Table.m_Indexes)
		{
			bool bDeclared = false;
			if (_pPreviousTable)
			{
				for (auto const &PreviousIndex : _pPreviousTable->m_Indexes)
					bDeclared = bDeclared || PreviousIndex.f_Name() == Index.f_Name();
			}

			if (!bDeclared)
				AddedIndexes.f_InsertLast(Index.f_Name());
		}

		return AddedIndexes;
	}

	// Additive sync leaves tracked columns and constraints in place. A migration must drop or rebuild them to change their definitions.
	NException::CExceptionPointer fg_PostgresCheckExistingDefinitionsUnchanged(CSqlTableDescription const &_Table, CSqlTableDescription const *_pPreviousTable)
	{
		using namespace NStr;

		if (!_pPreviousTable)
			return {};

		for (auto const &Column : _Table.m_Columns)
		{
			for (auto const &PreviousColumn : _pPreviousTable->m_Columns)
			{
				if (PreviousColumn.f_Name() == Column.f_Name() && fg_PostgresColumnDefinitionSql(PreviousColumn) != fg_PostgresColumnDefinitionSql(Column))
				{
					return DMibErrorDatabaseInstance
						(
							"PostgreSQL column '{}.{}' changes its definition, which needs a migration that rebuilds the table"_f << _Table.f_Name() << Column.f_Name()
						)
					;
				}
			}
		}

		for (auto const &Constraint : _Table.m_Constraints)
		{
			for (auto const &PreviousConstraint : _pPreviousTable->m_Constraints)
			{
				if (PreviousConstraint.f_Name() == Constraint.f_Name() && fg_PostgresConstraintDefinitionSql(PreviousConstraint) != fg_PostgresConstraintDefinitionSql(Constraint))
				{
					return DMibErrorDatabaseInstance
						(
							"PostgreSQL constraint '{}' of table '{}' changes its definition, which needs a migration that rebuilds the table"_f << Constraint.f_Name() << _Table.f_Name()
						)
					;
				}
			}
		}

		// The server keeps enforcing a constraint that the table no longer declares.
		// A constraint declared under another name with the same definition enforces the same rule.
		for (auto const &PreviousConstraint : _pPreviousTable->m_Constraints)
		{
			bool bDeclared = false;
			for (auto const &Constraint : _Table.m_Constraints)
			{
				CSqlConstraintDescription NamedPreviousConstraint = PreviousConstraint;
				NamedPreviousConstraint.m_pName = Constraint.m_pName;
				if (Constraint.f_Name() == PreviousConstraint.f_Name() || fg_PostgresConstraintDefinitionSql(NamedPreviousConstraint) == fg_PostgresConstraintDefinitionSql(Constraint))
				{
					bDeclared = true;
					break;
				}
			}

			if (!bDeclared)
			{
				return DMibErrorDatabaseInstance
					(
						"PostgreSQL constraint '{}' of table '{}' is no longer declared, which needs a migration that rebuilds the table"_f << PreviousConstraint.f_Name() << _Table.f_Name()
					)
				;
			}
		}

		// The server keeps a column that the table no longer declares, and a required one would make every insert of the declared columns fail.
		// Only a serial key fills itself. A unique column with a constant default takes only one row that leaves it out, so a schema that leaves out
		// such a column drops it with a migration.
		for (auto const &PreviousColumn : _pPreviousTable->m_Columns)
		{
			bool bRequired
				= !PreviousColumn.f_IsNullable()
				&& fg_PostgresColumnDefaultSql(PreviousColumn).f_IsEmpty()
				&& !fg_IsSet(PreviousColumn.m_Flags, ESqlColumnFlag::mc_AutoIncrement)
				&& !fg_PostgresColumnIsGenerated(PreviousColumn)
			;
			if (!bRequired)
				continue;

			bool bDeclared = false;
			for (auto const &Column : _Table.m_Columns)
				bDeclared = bDeclared || Column.f_Name() == PreviousColumn.f_Name();

			if (!bDeclared)
			{
				return DMibErrorDatabaseInstance
					(
						"PostgreSQL column '{}.{}' requires a value and is no longer declared, which needs a migration that drops it"_f << _Table.f_Name() << PreviousColumn.f_Name()
					)
				;
			}
		}

		return {};
	}

	auto fg_PostgresSyncAdditiveSchemaStatements(CSqlSchemaVersionDescription const &_Schema, CSqlSchemaVersionDescription const *_pPreviousSchema)
		-> NConcurrency::TCWrapped<NContainer::TCVector<NStr::CStr>>
	{
		using namespace NStr;

		NContainer::TCVector<NStr::CStr> Statements;

		// Drop removed indexes first so another table can reuse their names. A rebuild or column drop may already have removed them.
		if (_pPreviousSchema)
		{
			for (auto const &Table : _Schema.m_Database.m_Tables)
			{
				for (auto const &IndexName : fg_PostgresRemovedIndexes(Table, fg_PostgresFindTable(*_pPreviousSchema, Table.f_Name())))
				{
					NStr::CStr DropSql;
					{
						NStr::CStr::CAppender Appender(DropSql);
						Appender += "DROP INDEX IF EXISTS ";
						fg_PostgresAppendQuotedIdentifier(Appender, IndexName);
					}
					Statements.f_InsertLast(fg_Move(DropSql));
				}
			}
		}

		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			CSqlTableDescription const *pPreviousTable = _pPreviousSchema ? fg_PostgresFindTable(*_pPreviousSchema, Table.f_Name()) : nullptr;
			if (!pPreviousTable)
			{
				Statements.f_InsertLast(fg_PostgresCreateTable(Table, true, false));
				for (auto const &Index : Table.m_Indexes)
					Statements.f_InsertLast(fg_PostgresCreateIndex(Table, Index, true));

				continue;
			}

			if (auto pException = fg_PostgresCheckExistingDefinitionsUnchanged(Table, pPreviousTable))
				return fg_Move(pException);

			for (auto const &Column : Table.m_Columns)
			{
				bool bColumnExists = false;
				for (auto const &PreviousColumn : pPreviousTable->m_Columns)
				{
					if (PreviousColumn.f_Name() == Column.f_Name())
					{
						bColumnExists = true;
						break;
					}
				}

				if (!bColumnExists)
				{
					if (!Column.f_IsNullable() && fg_PostgresColumnDefaultSql(Column).f_IsEmpty() && !Column.f_IsPrimaryKey() && !fg_PostgresColumnIsGenerated(Column))
						return DMibErrorDatabaseInstance("Cannot add required PostgreSQL column '{}.{}' without a default value"_f << Table.f_Name() << Column.f_Name());

					Statements.f_InsertLast(fg_PostgresAlterTableAddColumn(Table, Column));
				}
			}

			for (auto const &Index : Table.m_Indexes)
			{
				if (fg_PostgresIndexDefinitionChanged(pPreviousTable, Index))
				{
					NStr::CStr DropSql;
					{
						NStr::CStr::CAppender Appender(DropSql);
						Appender += "DROP INDEX IF EXISTS ";
						fg_PostgresAppendQuotedIdentifier(Appender, Index.f_Name());
					}
					Statements.f_InsertLast(fg_Move(DropSql));
					Statements.f_InsertLast(fg_PostgresCreateIndex(Table, Index, false));
				}
				else
					Statements.f_InsertLast(fg_PostgresCreateIndex(Table, Index, true));
			}

			for (auto const &Constraint : Table.m_Constraints)
			{
				if (Constraint.m_Type == ESqlConstraintType::mc_ForeignKey || fg_PostgresTableHasConstraint(pPreviousTable, Constraint.f_Name()))
					continue;

				// A CHECK that a column drop stopped tracking can still exist. Replace it with the declared definition.
				if (Constraint.m_Type == ESqlConstraintType::mc_Check)
					Statements.f_InsertLast(fg_PostgresDropConstraintIfExistsSql(Table, Constraint));

				if (auto pRenamedConstraint = fg_PostgresRenamedConstraint(Table, pPreviousTable, Constraint))
				{
					Statements.f_InsertLast(fg_PostgresRenameConstraintSql(Table, pRenamedConstraint->f_Name(), Constraint.f_Name()));
					continue;
				}

				Statements.f_InsertLast(fg_PostgresAlterTableAddConstraint(Table, Constraint));
			}
		}

		// Foreign keys require their target tables to exist. Adding keys after all tables supports forward references and cycles.
		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			CSqlTableDescription const *pPreviousTable = _pPreviousSchema ? fg_PostgresFindTable(*_pPreviousSchema, Table.f_Name()) : nullptr;
			for (auto const &Constraint : Table.m_Constraints)
			{
				if (Constraint.m_Type != ESqlConstraintType::mc_ForeignKey)
					continue;

				if (fg_PostgresTableHasConstraint(pPreviousTable, Constraint.f_Name()))
					continue;

				if (auto pRenamedConstraint = fg_PostgresRenamedConstraint(Table, pPreviousTable, Constraint))
					Statements.f_InsertLast(fg_PostgresRenameConstraintSql(Table, pRenamedConstraint->f_Name(), Constraint.f_Name()));
				else
					Statements.f_InsertLast(fg_PostgresAlterTableAddConstraint(Table, Constraint));
			}
		}

		return Statements;
	}

	void fg_PostgresAppendStringLiteral(NStr::CStr::CAppender &_Appender, NStr::CStr const &_Value)
	{
		_Appender += "'";
		for (aint iChar = 0; iChar < _Value.f_GetLen(); ++iChar)
		{
			auto Character = _Value.f_GetAt(iChar);
			_Appender += Character;
			if (Character == '\'')
				_Appender += "'";
		}
		_Appender += "'";
	}

	NStr::CStr fg_PostgresResetSerialSequenceSql(NStr::CStr const &_TableName, NStr::CStr const &_ColumnName, NStr::CStr const *_pPreviousTableName)
	{
		// The old sequence can exceed the maximum copied ID if higher IDs were deleted.
		// The rebuild keeps the last allocated value. A restart set by hand and not yet allocated from is not preserved.
		// With no positive value, is_called=false makes nextval() return 1. Otherwise keep is_called true so pg_sequence_last_value can read it on the next rebuild.
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "SELECT setval(pg_get_serial_sequence(quote_ident(";
			fg_PostgresAppendStringLiteral(Appender, _TableName);
			Appender += "), ";
			fg_PostgresAppendStringLiteral(Appender, _ColumnName);
			Appender += "), GREATEST(1, \"malterlib_last_id\"), \"malterlib_last_id\" > 0) FROM (SELECT GREATEST((SELECT COALESCE(MAX(";
			fg_PostgresAppendQuotedIdentifier(Appender, _ColumnName);
			Appender += "), 0) FROM ";
			fg_PostgresAppendQuotedIdentifier(Appender, _TableName);
			Appender += ")";
			if (_pPreviousTableName)
			{
				Appender += ", COALESCE(pg_sequence_last_value(pg_get_serial_sequence(quote_ident(";
				fg_PostgresAppendStringLiteral(Appender, *_pPreviousTableName);
				Appender += "), ";
				fg_PostgresAppendStringLiteral(Appender, _ColumnName);
				Appender += ")::regclass), 0)";
			}
			Appender += ") AS \"malterlib_last_id\") AS \"malterlib_sequence\"";
		}

		return Sql;
	}

	struct CPostgresChildForeignKey
	{
		NStr::CStr m_ChildSchema;                             // The child can reside outside the schema resolved by the search path.
		NStr::CStr m_ChildTable;
		NStr::CStr m_ParentTable;                             // The table that the key references, in the current schema, which a replayed key's rebuild rebuilt.
		NStr::CStr m_Name;
		NStr::CStr m_Definition;                              // Contains every property of the key but its name and comment.
		NContainer::TCVector<NStr::CStr> m_ReferencedColumns; // The columns of the parent table that the key references, in key order.
		NStorage::TCOptional<NStr::CStr> m_Comment;
		bool m_bUpdateActs = false;                           // The key has an ON UPDATE action other than NO ACTION.
		bool m_bCreatedByDeclaration = false;                 // A rebuild of the child replaced the key with the child's declarations, so it isn't replayed.
		bool m_bReferencedValuesChanged = false;              // A backfill changed a referenced column while the key was detached.
		bool m_bChildUpdated = false;                         // A backfill changed a column of the key in the child while the key was detached.
	};

	// A detached key doesn't act on a backfill that changes the values it references, so when the key exists again the child rows can reference other
	// parent rows. As on SQLite, such a migration must update the children itself, and the target must declare the key, so that it isn't replayed from
	// what the previous rows meant. A NO ACTION key that exists during the backfill checks only that every child still finds a parent, which the creation
	// of the detached key checks too, so only keys with another ON UPDATE action count.
	NException::CExceptionPointer fg_PostgresDetachedKeyValuesChangedError(CPostgresChildForeignKey const &_ChildForeignKey, bool _bDeclared)
	{
		using namespace NStr;

		if (!_ChildForeignKey.m_bReferencedValuesChanged || (_bDeclared && _ChildForeignKey.m_bChildUpdated))
			return {};

		return DMibErrorDatabaseInstance
			(
				"PostgreSQL table '{}.{}' has foreign key '{}' ({}) to table '{}', whose referenced values the migration changes while a rebuild has detached the "
				"key, so the key can't update or check the child rows; declare the key in the schema and update the child rows in the migration"_f
				<< _ChildForeignKey.m_ChildSchema
				<< _ChildForeignKey.m_ChildTable
				<< _ChildForeignKey.m_Name
				<< _ChildForeignKey.m_Definition
				<< _ChildForeignKey.m_ParentTable
			)
		;
	}

	// Encodes the actions, MATCH type, deferral and validation of a foreign key, and whether ON DELETE SET NULL or SET DEFAULT names columns, which
	// declarations can't. _Constraint is the alias of pg_constraint.
	NStr::CStr fg_PostgresForeignKeyBehaviorSql(NStr::CStr const &_Constraint)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			for (ch8 const *pPart : {".confupdtype::text || ", ".confdeltype::text || ", ".confmatchtype::text || CASE WHEN ", ".condeferred THEN 'D' WHEN "})
			{
				Appender += _Constraint;
				Appender += pPart;
			}
			Appender += _Constraint;
			Appender += ".condeferrable THEN 'd' ELSE '' END || CASE WHEN NOT ";
			Appender += _Constraint;
			Appender += ".convalidated THEN 'v' ELSE '' END || CASE WHEN jsonb_typeof(to_jsonb(";
			Appender += _Constraint;
			Appender += ")->'confdelsetcols') = 'array' AND to_jsonb(";
			Appender += _Constraint;
			Appender += ")->'confdelsetcols' <> '[]'::jsonb THEN 'l' ELSE '' END";
		}

		return Sql;
	}

	NStr::CStr fg_PostgresDeclaredForeignKeyBehavior(CSqlConstraintDescription const &_Constraint)
	{
		// Declarations use MATCH SIMPLE and are nondeferrable and validated.
		auto fAction = [](ESqlForeignKeyAction _Action) -> ch8 const *
			{
				switch (_Action)
				{
				case ESqlForeignKeyAction::mc_Default: return "a";
				case ESqlForeignKeyAction::mc_NoAction: return "a";
				case ESqlForeignKeyAction::mc_Restrict: return "r";
				case ESqlForeignKeyAction::mc_Cascade: return "c";
				case ESqlForeignKeyAction::mc_SetNull: return "n";
				case ESqlForeignKeyAction::mc_SetDefault: return "d";
				}

				return "a";
			}
		;

		NStr::CStr Behavior = fAction(_Constraint.m_OnUpdate);
		Behavior += fAction(_Constraint.m_OnDelete);
		Behavior += "s";

		return Behavior;
	}

	NContainer::TCVector<NStr::CStr> fg_PostgresArrayValues(TCPostgresArray<NStr::CStr> const &_Array)
	{
		NContainer::TCVector<NStr::CStr> Values;
		for (auto const &Value : _Array.m_Values)
			Values.f_InsertLast(Value ? *Value : NStr::CStr());

		return Values;
	}

	// Whether _Declared creates the foreign key whose pg_get_constraintdef definition is _Definition: the columns, referenced columns, MATCH type, actions,
	// deferral, validation and every other property that the definition shows. The referenced table is compared by the caller, since names resolve through
	// the search path. PostgreSQL quotes the column names, so the expected definition is built by the server.
	auto fg_PostgresForeignKeyMatchesDeclaration(NConcurrency::TCActor<CPostgresClientActor> _Client, CSqlConstraintDescription _Declared, NStr::CStr _Definition)
		-> NConcurrency::TCFuture<bool>
	{
		if (_Declared.m_Type != ESqlConstraintType::mc_ForeignKey)
			co_return false;

		auto fAction = [](ESqlForeignKeyAction _Action) -> ch8 const *
			{
				switch (_Action)
				{
				case ESqlForeignKeyAction::mc_Default: return nullptr;
				case ESqlForeignKeyAction::mc_NoAction: return nullptr;
				case ESqlForeignKeyAction::mc_Restrict: return "RESTRICT";
				case ESqlForeignKeyAction::mc_Cascade: return "CASCADE";
				case ESqlForeignKeyAction::mc_SetNull: return "SET NULL";
				case ESqlForeignKeyAction::mc_SetDefault: return "SET DEFAULT";
				}

				return nullptr;
			}
		;

		NStr::CStr ExpectedSql;
		{
			NStr::CStr::CAppender Appender(ExpectedSql);
			auto fAppendColumns = [&](NContainer::TCVector<NStr::CStr const *> const &_Columns)
				{
					for (umint iColumn = 0; iColumn < _Columns.f_GetLen(); ++iColumn)
					{
						Appender += iColumn == 0 ? " || quote_ident(" : " || ', ' || quote_ident(";
						fg_PostgresAppendStringLiteral(Appender, *_Columns[iColumn]);
						Appender += ")";
					}
				}
			;

			// Declarations use MATCH SIMPLE, which the definition leaves out, and create keys that are immediate and validated.
			Appender += "SELECT ('FOREIGN KEY ('";
			fAppendColumns(_Declared.m_Columns);
			Appender += " || ') REFERENCES ('";
			fAppendColumns(_Declared.m_ReferencedColumns);
			Appender += " || ')";
			if (ch8 const *pAction = fAction(_Declared.m_OnUpdate))
			{
				Appender += " ON UPDATE ";
				Appender += pAction;
			}
			if (ch8 const *pAction = fAction(_Declared.m_OnDelete))
			{
				Appender += " ON DELETE ";
				Appender += pAction;
			}
			Appender += "')::text";
		}

		auto Result = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(ExpectedSql));
		if (Result.m_Rows.f_GetLen() != 1)
			co_return false;

		co_return Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() == NPrivate::fg_PostgresForeignKeyRemoveReferencedTable(_Definition);
	}

	enum class EPostgresLiveForeignKey : uint8
	{
		mc_Missing // The table has no constraint of the name.
		, mc_Declared
		, mc_Other
	};

	// Whether the constraint of _TableName that has the name of _Declared is the foreign key that _Declared creates, referencing the relation that its
	// referenced table name resolves to.
	auto fg_PostgresLiveForeignKey(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _TableName, CSqlConstraintDescription _Declared)
		-> NConcurrency::TCFuture<EPostgresLiveForeignKey>
	{
		NContainer::TCVector<CPostgresValue> Values;
		Values.f_InsertLast(_TableName);
		Values.f_InsertLast(_Declared.f_Name());
		Values.f_InsertLast(_Declared.f_ReferencedTable());
		auto Result = co_await _Client
			(
				&CPostgresClientActor::f_ExecuteWithParameters
				, NStr::CStr
				(
					"SELECT Constraint_.contype::text, pg_get_constraintdef(Constraint_.oid), COALESCE(Constraint_.confrelid = to_regclass(quote_ident($3))::oid, false) "
					"FROM pg_constraint Constraint_ WHERE Constraint_.conrelid = to_regclass(quote_ident($1)) AND Constraint_.conname = $2"
				)
				, fg_Move(Values)
			)
		;

		if (Result.m_Rows.f_IsEmpty())
			co_return EPostgresLiveForeignKey::mc_Missing;

		for (auto const &Row : Result.m_Rows)
		{
			if
			(
				Row.m_Values[0].f_GetAsType<NStr::CStr>() != "f"
				|| !Row.m_Values[2].f_GetAsType<bool>()
				|| !co_await fg_PostgresForeignKeyMatchesDeclaration(_Client, _Declared, Row.m_Values[1].f_GetAsType<NStr::CStr>())
			)
			{
				co_return EPostgresLiveForeignKey::mc_Other;
			}
		}

		co_return EPostgresLiveForeignKey::mc_Declared;
	}

	// Whether the constraint of _TableName that has the name of _Declared, a primary key or unique constraint, has its type and its columns in order.
	auto fg_PostgresLiveKeyConstraintMatches(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _TableName, CSqlConstraintDescription _Declared) -> NConcurrency::TCFuture<bool>
	{
		using namespace NStr;

		NContainer::TCVector<CPostgresValue> Values;
		Values.f_InsertLast(_TableName);
		Values.f_InsertLast(_Declared.f_Name());
		auto Result = co_await _Client
			(
				&CPostgresClientActor::f_ExecuteWithParameters
				, NStr::CStr
				(
					"SELECT con.contype::text, array_to_string(ARRAY(SELECT octet_length(att.attname)::text || ':' || att.attname::text "
					"FROM unnest(con.conkey) WITH ORDINALITY AS key(attnum, ord) JOIN pg_attribute att ON att.attrelid = con.conrelid AND att.attnum = key.attnum "
					"ORDER BY key.ord), ',') "
					"FROM pg_constraint con WHERE con.conrelid = to_regclass(quote_ident($1)) AND con.conname = $2"
				)
				, fg_Move(Values)
			)
		;

		if (Result.m_Rows.f_GetLen() != 1)
			co_return false;

		// Length prefixes keep a column name containing a separator from matching a different list.
		NStr::CStr Columns;
		for (auto const *pColumn : _Declared.m_Columns)
		{
			if (!Columns.f_IsEmpty())
				Columns += ",";
			Columns += "{}:{}"_f << pColumn->f_GetLen() << *pColumn;
		}

		auto const &Live = Result.m_Rows[0].m_Values;
		NStr::CStr ExpectedType = _Declared.m_Type == ESqlConstraintType::mc_PrimaryKey ? "p" : "u";
		co_return Live[0].f_GetAsType<NStr::CStr>() == ExpectedType && Live[1].f_GetAsType<NStr::CStr>() == Columns;
	}

	CSqlConstraintDescription const *fg_PostgresFindConstraint(CSqlTableDescription const *_pTable, NStr::CStr const &_ConstraintName)
	{
		if (!_pTable)
			return nullptr;

		for (auto const &Constraint : _pTable->m_Constraints)
		{
			if (Constraint.f_Name() == _ConstraintName)
				return &Constraint;
		}

		return nullptr;
	}

	NStr::CStr fg_PostgresReferencingForeignKeysSql(NStr::CStr const &_TableName)
	{
		// Cast names to text (OID 25) for the value decoder.
		// A dropped foreign key cannot follow a later child-column rename, so rewrite its captured definition before replay.
		// The additive pass handles self-references.
		// Foreign keys inherited by partitions cannot be dropped separately from their partitioned parent's key.
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender +=
				"SELECT nsp.nspname::text, rel.relname::text, con.conname::text, pg_get_constraintdef(con.oid), "
				"ARRAY(SELECT att.attname::text FROM unnest(con.confkey) WITH ORDINALITY AS key(attnum, ord) "
				"JOIN pg_attribute att ON att.attrelid = con.confrelid AND att.attnum = key.attnum ORDER BY key.ord), "
				"obj_description(con.oid, 'pg_constraint')::text, con.confupdtype <> 'a' "
				"FROM pg_constraint con "
				"JOIN pg_class rel ON rel.oid = con.conrelid JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace "
				"WHERE con.contype = 'f' AND con.conparentid = 0 AND con.conrelid != con.confrelid AND con.confrelid = quote_ident("
			;
			fg_PostgresAppendStringLiteral(Appender, _TableName);
			Appender += ")::regclass";
		}

		return Sql;
	}

	struct CPostgresSequenceGrant
	{
		NStr::CStr m_Privilege;
		NStr::CStr m_GranteeSql; // Contains PUBLIC or a role identifier quoted as needed, with WITH GRANT OPTION when granted.
	};

	struct CPostgresKeptUniqueIndex
	{
		NStr::CStr m_Name;
		TCPostgresArray<NStr::CStr> m_Columns; // The columns of its key, expressions and WHERE clause.
		bool m_bUsesWholeRow = false;          // An expression or the WHERE clause of the replayed index reads the whole row, whose value every column is part of.
	};

	constexpr ch8 const *gc_pPostgresGranteeSql = "CASE WHEN Grant_.grantee = 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(Grant_.grantee)) END";
	constexpr ch8 const *gc_pPostgresGrantOptionSql = "CASE WHEN Grant_.is_grantable THEN ' WITH GRANT OPTION' ELSE '' END";

	// Executes the SQL from the first column of every returned row.
	NConcurrency::TCFuture<void> fg_PostgresExecuteGeneratedStatements(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _Sql)
	{
		auto Result = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(_Sql));
		for (auto const &Row : Result.m_Rows)
			co_await _Client(&CPostgresClientActor::f_Execute, Row.m_Values[0].f_GetAsType<NStr::CStr>());

		co_return {};
	}

	NStr::CStr fg_PostgresConstraintsOfTableSql(NStr::CStr const &_TableReference);
	NConcurrency::TCFuture<void> fg_PostgresCheckNoUndeclaredConstraints(NConcurrency::TCActor<CPostgresClientActor> _Client, CSqlTableDescription _Table);

	// What fg_PostgresRebuildTable captures from the live table before renaming it.
	struct CPostgresRebuildUntrackedObjects
	{
		NContainer::TCVector<CPostgresKeptUniqueIndex> m_KeptUniqueIndexes;
		NContainer::TCVector<NStr::CStr> m_Triggers;
		NContainer::TCVector<CPostgresChildForeignKey> m_ChildForeignKeys;
		NStorage::TCOptional<CPostgresQueryResult> m_LiveConstraints; // The rows of fg_PostgresConstraintsOfTableSql, when the previous version declares the table.
		NContainer::TCVector<NStr::CStr> m_DetachedForeignKeys;       // Keys of the table that a rebuild of their parent earlier in the migration dropped.
	};

	NStr::CStr fg_PostgresTableReference(NStr::CStr const &_TableName)
	{
		NStr::CStr Reference;
		{
			NStr::CStr::CAppender Appender(Reference);
			Appender += "quote_ident(";
			fg_PostgresAppendStringLiteral(Appender, _TableName);
			Appender += ")";
		}

		return Reference;
	}

	// The column name and constraint name of each NOT NULL constraint that a rebuild creates again, the ones fg_PostgresCheckRebuildCatalogEntries classifies as
	// constraints. Only PostgreSQL 18 and later record NOT NULL constraints in pg_constraint, so earlier versions return no rows.
	NStr::CStr fg_PostgresNotNullConstraintNamesSql(NStr::CStr const &_TableReference)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "SELECT Column_.attname::text, Constraint_.conname::text FROM pg_constraint AS Constraint_ "
				"JOIN pg_attribute AS Column_ ON Column_.attrelid = Constraint_.conrelid AND Column_.attnum = Constraint_.conkey[1] "
				"WHERE Constraint_.contype = 'n' AND pg_get_constraintdef(Constraint_.oid) = 'NOT NULL ' || quote_ident(Column_.attname) AND Constraint_.conrelid = "
			;
			Appender += _TableReference;
			Appender += "::regclass";
		}

		return Sql;
	}

	// Returns SQL for the default of Column_, which joins pg_attrdef as Default_, of the table _TableReference names. A default that is exactly the next
	// value of the sequence that its column owns reads as such, since each table names its own sequence. Any other default, also one that computes with
	// that value, reads as PostgreSQL deparses it.
	NStr::CStr fg_PostgresLiveDefaultSql(NStr::CStr const &_TableReference)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "CASE WHEN pg_get_expr(Default_.adbin, Default_.adrelid) = format('nextval(%L::regclass)', pg_get_serial_sequence(";
			Appender += _TableReference;
			Appender += ", Column_.attname::text)::regclass) THEN 'the next value of its sequence' ELSE pg_get_expr(Default_.adbin, Default_.adrelid) END";
		}

		return Sql;
	}

	// Returns SQL for the name and definition of each standalone index of the table _TableReference names. The definition leaves out the names of the index
	// and its table, which differ between a scratch table and the live one, and keeps whether the index is unique and the rest of pg_get_indexdef.
	NStr::CStr fg_PostgresIndexDefinitionsSql(NStr::CStr const &_TableReference)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "SELECT IndexClass_.relname::text, (CASE WHEN left(Text_.Definition_, length(Text_.Prefix_)) = Text_.Prefix_ "
				"THEN (CASE WHEN Index_.indisunique THEN 'UNIQUE ' ELSE '' END) || substr(Text_.Definition_, length(Text_.Prefix_) + 1) ELSE Text_.Definition_ END)::text "
				"FROM pg_index AS Index_ JOIN pg_class AS IndexClass_ ON IndexClass_.oid = Index_.indexrelid JOIN pg_class AS Table_ ON Table_.oid = Index_.indrelid "
				"CROSS JOIN LATERAL (SELECT pg_get_indexdef(Index_.indexrelid) AS Definition_, format('CREATE %sINDEX %s ON %s.%s USING ', "
				"CASE WHEN Index_.indisunique THEN 'UNIQUE ' ELSE '' END, quote_ident(IndexClass_.relname), "
				"CASE WHEN Table_.relnamespace = pg_my_temp_schema() THEN 'pg_temp' ELSE Table_.relnamespace::regnamespace::text END, quote_ident(Table_.relname)) AS Prefix_) AS Text_ "
				"WHERE NOT EXISTS (SELECT 1 FROM pg_constraint WHERE contype IN ('p', 'u', 'x') AND conindid = Index_.indexrelid) AND Index_.indrelid = "
			;
			Appender += _TableReference;
			Appender += "::regclass";
		}

		return Sql;
	}

	// The name that _Operations give table _Name, or an empty string when one of them drops it.
	NStr::CStr fg_PostgresTableNameAfterOperations(NContainer::TCVector<CSqlSchemaMigrationOperationDescription> const &_Operations, NStr::CStr const &_Name)
	{
		NStr::CStr Name = _Name;
		for (auto const &Operation : _Operations)
		{
			if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_RenameTable && *Operation.m_pOldName == Name)
				Name = *Operation.m_pNewName;
			else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_DropTable && *Operation.m_pTableName == Name)
				return {};
		}

		return Name;
	}

	// The columns that _Operations drop from table _Name, which they name by the name that the table renames among them give it, up to an operation
	// that drops the table.
	NContainer::TCVector<NStr::CStr> fg_PostgresColumnsDroppedByOperations(NContainer::TCVector<CSqlSchemaMigrationOperationDescription> const &_Operations, NStr::CStr const &_Name)
	{
		NContainer::TCVector<NStr::CStr> DroppedColumns;
		NStr::CStr Name = _Name;
		for (auto const &Operation : _Operations)
		{
			if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_RenameTable && *Operation.m_pOldName == Name)
				Name = *Operation.m_pNewName;
			else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_DropTable && *Operation.m_pTableName == Name)
				break;
			else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_DropColumn && *Operation.m_pTableName == Name)
				DroppedColumns.f_InsertLast(*Operation.m_pOldName);
		}

		return DroppedColumns;
	}

	// Tells whether one of _Operations rebuilds table _Name, which they name by the name that the table renames among them give it, before an operation
	// that drops the table.
	bool fg_PostgresOperationsRebuildTable(NContainer::TCVector<CSqlSchemaMigrationOperationDescription> const &_Operations, NStr::CStr const &_Name)
	{
		NStr::CStr Name = _Name;
		for (auto const &Operation : _Operations)
		{
			if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_RenameTable && *Operation.m_pOldName == Name)
				Name = *Operation.m_pNewName;
			else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_DropTable && *Operation.m_pTableName == Name)
				return false;
			else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_RebuildTable && *Operation.m_pTableName == Name)
				return true;
		}

		return false;
	}

	// Checks the conditions under which the catalog entries that fg_PostgresCheckRebuildCatalogEntries classifies keep their meaning, and refuses the
	// rebuild otherwise. It runs after the replacement is created and before rows are copied into it; _OldTableName names the renamed live table,
	// _PlannedSchema describes the tables before the rebuild and _LaterOperations are the operations of the migration after the rebuild.
	// * A table that _PlannedTable declares has the definition that the declaration created: its columns with their types, collations, NOT NULL,
	//   identity, generation and defaults, its constraints and the indexes that _Table declares too. Adoption checks a table that no previous version
	//   declares before rebuilding it.
	// * An index that _Table doesn't declare is created again from its definition, or goes with a column that it uses and the rebuild drops. A unique index
	//   that _PlannedTable doesn't declare, also one that a declared index of its name replaces, keeps every column it uses with the same type, collation
	//   and generation, and so do the columns that a generated column among them uses.
	// * A trigger is created again only when the rebuild keeps every column with the same name, position, type, collation and generated expression, since
	//   its function can depend on any of them.
	// * A foreign key of another table is created again with its name, definition and comment, and references only columns that the rebuild keeps with
	//   the same type, collation and generation. One that _TargetSchema declares under its name, on the table that the child is named after the
	//   migration, is created from the declaration instead, which must reference the same table, have every property of the key and the key no comment.
	// * A column that the declaration fills from a sequence keeps a sequence that it owns, with the options of a new one and no restart that nothing has
	//   allocated from. Another column has no sequence.
	auto fg_PostgresCheckRebuildKeepsUntrackedObjects
		(
			NConcurrency::TCActor<CPostgresClientActor> _Client
			, CSqlTableDescription _Table
			, NStr::CStr _OldTableName
			, NStorage::TCOptional<CSqlTableDescription> _PlannedTable
			, CSqlSchemaVersionDescription _PlannedSchema
			, CSqlSchemaVersionDescription _TargetSchema
			, NContainer::TCVector<CSqlSchemaMigrationOperationDescription> _LaterOperations
			, CPostgresRebuildUntrackedObjects _Objects
		)
		-> NConcurrency::TCFuture<void>
	{
		using namespace NStr;

		NStr::CStr OldTable = fg_PostgresTableReference(_OldTableName);
		NStr::CStr NewTable = fg_PostgresTableReference(_Table.f_Name());

		// PostgreSQL deparses both generated expressions, so equal expressions compare equal whatever their spelling. The last value lists the columns that
		// a generated expression uses, which PostgreSQL records as dependencies of the generated column or of its default.
		auto fColumnsSql = [](NStr::CStr const &_TableReference)
			{
				NStr::CStr Sql;
				{
					NStr::CStr::CAppender Appender(Sql);
					Appender += "SELECT Column_.attname::text, format_type(Column_.atttypid, Column_.atttypmod)::text, Column_.attcollation::oid::text, Column_.attgenerated::text, "
						"COALESCE(CASE WHEN Column_.attgenerated <> '' THEN pg_get_expr(Default_.adbin, Default_.adrelid) END, '')::text, "
						"ARRAY(SELECT Used_.attname::text FROM pg_depend AS Depend_ JOIN pg_attribute AS Used_ ON Used_.attrelid = Depend_.refobjid "
						"AND Used_.attnum = Depend_.refobjsubid WHERE Column_.attgenerated <> '' AND Depend_.refclassid = 'pg_class'::regclass "
						"AND Depend_.refobjid = Column_.attrelid AND Depend_.refobjsubid > 0 AND Depend_.refobjsubid <> Column_.attnum "
						"AND ((Depend_.classid = 'pg_attrdef'::regclass AND Depend_.objid = Default_.oid) OR (Depend_.classid = 'pg_class'::regclass "
						"AND Depend_.objid = Column_.attrelid AND Depend_.objsubid = Column_.attnum))) FROM pg_attribute AS Column_ "
						"LEFT JOIN pg_attrdef AS Default_ ON Default_.adrelid = Column_.attrelid AND Default_.adnum = Column_.attnum "
						"WHERE Column_.attnum > 0 AND NOT Column_.attisdropped AND Column_.attrelid = "
					;
					Appender += _TableReference;
					Appender += "::regclass ORDER BY Column_.attnum";
				}

				return Sql;
			}
		;

		auto OldColumns = co_await _Client(&CPostgresClientActor::f_Execute, fColumnsSql(OldTable));
		auto NewColumns = co_await _Client(&CPostgresClientActor::f_Execute, fColumnsSql(NewTable));

		auto fSameColumn = [](CPostgresDataRow const &_Old, CPostgresDataRow const &_New)
			{
				for (umint iValue = 0; iValue < 5; ++iValue)
				{
					if (_Old.m_Values[iValue].f_GetAsType<NStr::CStr>() != _New.m_Values[iValue].f_GetAsType<NStr::CStr>())
						return false;
				}

				return true;
			}
		;

		bool bColumnsChanged = OldColumns.m_Rows.f_GetLen() != NewColumns.m_Rows.f_GetLen();
		NContainer::TCVector<NStr::CStr> KeptColumns;
		NContainer::TCVector<NStr::CStr> ChangedColumns; // Kept columns whose type, collation or generation changes.
		for (umint iOld = 0; iOld < OldColumns.m_Rows.f_GetLen(); ++iOld)
		{
			auto const &Old = OldColumns.m_Rows[iOld];
			if (iOld < NewColumns.m_Rows.f_GetLen() && !fSameColumn(Old, NewColumns.m_Rows[iOld]))
				bColumnsChanged = true;

			NStr::CStr const &ColumnName = Old.m_Values[0].f_GetAsType<NStr::CStr>();
			for (auto const &New : NewColumns.m_Rows)
			{
				if (New.m_Values[0].f_GetAsType<NStr::CStr>() != ColumnName)
					continue;

				KeptColumns.f_InsertLast(ColumnName);

				// A column that stops being generated keeps its values but no longer follows the expression, so later writes can store values that it
				// never computed.
				bool bChanged = false;
				for (umint iValue = 1; iValue < 5; ++iValue)
					bChanged = bChanged || Old.m_Values[iValue].f_GetAsType<NStr::CStr>() != New.m_Values[iValue].f_GetAsType<NStr::CStr>();

				if (bChanged)
					ChangedColumns.f_InsertLast(ColumnName);
			}
		}

		auto fContains = [](NContainer::TCVector<NStr::CStr> const &_Names, NStr::CStr const &_Name)
			{
				for (auto const &Name : _Names)
				{
					if (Name == _Name)
						return true;
				}

				return false;
			}
		;

		// A generated column computes other values when a column that its expression uses changes type or collation, although its own definition
		// stays the same. Generated expressions can't use other generated columns, so one pass finds them all.
		for (auto const &Old : OldColumns.m_Rows)
		{
			NStr::CStr const &ColumnName = Old.m_Values[0].f_GetAsType<NStr::CStr>();
			if (!fContains(KeptColumns, ColumnName) || fContains(ChangedColumns, ColumnName))
				continue;

			for (auto const &UsedColumn : Old.m_Values[5].f_GetAsType<TCPostgresArray<NStr::CStr>>().m_Values)
			{
				if (UsedColumn && fContains(ChangedColumns, *UsedColumn))
				{
					ChangedColumns.f_InsertLast(ColumnName);
					break;
				}
			}
		}

		// A unique index the schema doesn't own must keep rejecting what it rejects. The rebuild replays its definition against the replacement's columns,
		// where another type can select other functions or operators, another collation compares other values as equal, and a generated column computes its
		// values with the declared expression.
		for (auto const &KeptUniqueIndex : _Objects.m_KeptUniqueIndexes)
		{
			for (auto const &IndexColumn : KeptUniqueIndex.m_Columns.m_Values)
			{
				if (!IndexColumn || !fContains(ChangedColumns, *IndexColumn))
					continue;

				co_return DMibErrorDatabaseInstance
					(
						"PostgreSQL unique index '{}' uses column '{}.{}' whose type or collation the schema changes, that it generates with another expression or "
						"stops generating, or that is generated from such a column; the rebuild would change what the index enforces"_f
						<< KeptUniqueIndex.m_Name
						<< _Table.f_Name()
						<< *IndexColumn
					)
				;
			}
		}

		// The stored expression trees of the index mark a whole-row reference with attribute number 0; pg_depend records it like the dependency on the
		// whole table that every index without plain key columns gets. The value of a whole row takes in every column, so after a change of the columns
		// the index compares and filters rows by other values.
		for (auto const &KeptUniqueIndex : _Objects.m_KeptUniqueIndexes)
		{
			if (!bColumnsChanged || !KeptUniqueIndex.m_bUsesWholeRow)
				continue;

			co_return DMibErrorDatabaseInstance
				(
					"PostgreSQL unique index '{}' uses the whole row of table '{}', whose columns the rebuild changes; the rebuild would change what the index enforces, "
					"so drop the index before applying the schema"_f
					<< KeptUniqueIndex.m_Name
					<< _Table.f_Name()
				)
			;
		}

		if (bColumnsChanged && !_Objects.m_Triggers.f_IsEmpty())
		{
			co_return DMibErrorDatabaseInstance
				(
					"PostgreSQL table '{}' has trigger '{}' that the schema does not declare, and the rebuild changes the table's columns, which its function can depend on; "
					"drop the trigger before applying the schema and create it again after"_f
					<< _Table.f_Name()
					<< _Objects.m_Triggers[0]
				)
			;
		}

		if (!_Objects.m_ChildForeignKeys.f_IsEmpty())
		{
			auto Result = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT current_schema()::text"));
			NStr::CStr CurrentSchema = Result.m_Rows.f_GetLen() == 1 ? Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() : NStr::CStr();

			for (auto const &ChildForeignKey : _Objects.m_ChildForeignKeys)
			{
				bool bCurrentSchema = ChildForeignKey.m_ChildSchema == CurrentSchema;

				// Replay looks the key up under the names that the migration's later operations give the tables, and a child that one of them drops
				// takes the key with it.
				NStr::CStr FinalChildTable = bCurrentSchema ? fg_PostgresTableNameAfterOperations(_LaterOperations, ChildForeignKey.m_ChildTable) : ChildForeignKey.m_ChildTable;
				if (FinalChildTable.f_IsEmpty())
					continue;

				// A key that the target declares is added by the additive pass from its declaration: the one that created the key, or the target's when
				// the previous version doesn't declare it.
				if (bCurrentSchema && fg_PostgresSchemaDeclaresConstraint(_TargetSchema, FinalChildTable, ChildForeignKey.m_Name))
				{
					bool bKept = false;
					if (!ChildForeignKey.m_Comment)
					{
						CSqlConstraintDescription const *pDeclared = fg_PostgresFindConstraint(fg_PostgresFindTable(_PlannedSchema, ChildForeignKey.m_ChildTable), ChildForeignKey.m_Name);
						NStr::CStr ParentTable = ChildForeignKey.m_ParentTable;
						if (!pDeclared)
						{
							pDeclared = fg_PostgresFindConstraint(fg_PostgresFindTable(_TargetSchema, FinalChildTable), ChildForeignKey.m_Name);
							ParentTable = fg_PostgresTableNameAfterOperations(_LaterOperations, ChildForeignKey.m_ParentTable);
						}

						bKept
							= pDeclared
							&& pDeclared->m_Type == ESqlConstraintType::mc_ForeignKey
							&& pDeclared->f_ReferencedTable() == ParentTable
							&& co_await fg_PostgresForeignKeyMatchesDeclaration(_Client, *pDeclared, ChildForeignKey.m_Definition)
						;
					}

					if (bKept)
						continue;

					co_return DMibErrorDatabaseInstance
						(
							"PostgreSQL table '{}.{}' has foreign key '{}' ({}) that the rebuild of '{}' replaces with its declaration, which doesn't create it with all its "
							"properties and comment or references another table; drop or change the foreign key before applying the schema"_f
							<< ChildForeignKey.m_ChildSchema
							<< ChildForeignKey.m_ChildTable
							<< ChildForeignKey.m_Name
							<< ChildForeignKey.m_Definition
							<< _Table.f_Name()
						)
					;
				}

				// A rebuild of the child later in the migration replaces its keys with the declared ones, so a key that the previous version declares on
				// the child and the target leaves out is gone before the replay. That rebuild compares the key with the previous declaration and refuses
				// any other key.
				if
				(
					bCurrentSchema
					&& fg_PostgresFindConstraint(fg_PostgresFindTable(_PlannedSchema, ChildForeignKey.m_ChildTable), ChildForeignKey.m_Name)
					&& fg_PostgresOperationsRebuildTable(_LaterOperations, ChildForeignKey.m_ChildTable)
				)
				{
					continue;
				}

				for (auto const &ReferencedColumn : ChildForeignKey.m_ReferencedColumns)
				{
					if (fContains(KeptColumns, ReferencedColumn) && !fContains(ChangedColumns, ReferencedColumn))
						continue;

					co_return DMibErrorDatabaseInstance
						(
							"PostgreSQL table '{}.{}', which the schema does not declare, has foreign key '{}' to column '{}.{}' that the rebuild removes or whose type or "
							"collation it changes; drop or change the foreign key before applying the schema"_f
							<< ChildForeignKey.m_ChildSchema
							<< ChildForeignKey.m_ChildTable
							<< ChildForeignKey.m_Name
							<< _Table.f_Name()
							<< ReferencedColumn
						)
					;
				}
			}
		}

		// A table that the previous version declares must have the definition that the declaration created, since the rebuild recreates it from declarations
		// and would drop or change what SQL outside the schema added or altered. A live column that the previous version doesn't declare, which an earlier
		// version declared and a later one left out, must have the definition that _Table declares, unless the rebuild drops it. A scratch table shows
		// the definition, including the constraints that column declarations create under generated names. A temporary table can't reference a permanent
		// one, so foreign keys are compared with the declaration.
		if (_PlannedTable && _Objects.m_LiveConstraints)
		{
			auto fChanged = [&](NStr::CStr const &_Difference) -> NException::CExceptionPointer
				{
					return DMibErrorDatabaseInstance
						(
							"PostgreSQL table '{}' {}; rebuilding a table that SQL outside the schema changed is not supported, so undo the change before applying the schema"_f
							<< _Table.f_Name()
							<< _Difference
						)
					;
				}
			;

			auto fFindColumn = [](CSqlTableDescription const &_Declaration, NStr::CStr const &_Name) -> CSqlColumnDescription const *
				{
					for (auto const &Column : _Declaration.m_Columns)
					{
						if (Column.f_Name() == _Name)
							return &Column;
					}

					return nullptr;
				}
			;

			CSqlTableDescription Expected = *_PlannedTable;
			for (auto const &Old : OldColumns.m_Rows)
			{
				NStr::CStr const &ColumnName = Old.m_Values[0].f_GetAsType<NStr::CStr>();
				if (fFindColumn(*_PlannedTable, ColumnName))
					continue;

				if (auto pColumn = fFindColumn(_Table, ColumnName))
					Expected.m_Columns.f_InsertLast(*pColumn);
			}

			NStr::CStr ScratchName = fg_PostgresScratchTableName("__mib_rebuild_check_", _Table.f_Name());
			CSqlTableDescription ScratchTable = Expected;
			ScratchTable.m_pName = &ScratchName;

			NStr::CStr CreateScratchSql = fg_PostgresCreateTable(ScratchTable, false, false);
			CreateScratchSql = "CREATE TEMPORARY TABLE " + CreateScratchSql.f_Extract(NStr::CStr("CREATE TABLE ").f_GetLen());
			co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(CreateScratchSql));

			NStr::CStr ScratchReference;
			{
				NStr::CStr::CAppender Appender(ScratchReference);
				Appender += "('pg_temp.' || quote_ident(";
				fg_PostgresAppendStringLiteral(Appender, ScratchName);
				Appender += "))";
			}

			auto fDefinitionColumnsSql = [](NStr::CStr const &_TableReference)
				{
					NStr::CStr Sql;
					{
						NStr::CStr::CAppender Appender(Sql);
						Appender += "SELECT Column_.attname::text, format_type(Column_.atttypid, Column_.atttypmod)::text, Column_.attcollation::oid::text, "
							"Column_.attnotnull::text, Column_.attidentity::text, Column_.attgenerated::text, COALESCE("
						;
						Appender += fg_PostgresLiveDefaultSql(_TableReference);
						Appender += ", '')::text FROM pg_attribute AS Column_ LEFT JOIN pg_attrdef AS Default_ ON Default_.adrelid = Column_.attrelid "
							"AND Default_.adnum = Column_.attnum WHERE Column_.attnum > 0 AND NOT Column_.attisdropped AND Column_.attrelid = "
						;
						Appender += _TableReference;
						Appender += "::regclass ORDER BY Column_.attnum";
					}

					return Sql;
				}
			;

			// The indexes that both versions declare must have the definition that the previous declaration created, since the rebuild creates them
			// again from the target's declaration. The early pass of a migration drops the indexes whose names move to another table, so a live table can
			// lack a declared index.
			NContainer::TCVector<NStr::CStr> ComparedIndexes;
			for (auto const &Index : _PlannedTable->m_Indexes)
			{
				bool bTargetDeclares = false;
				for (auto const &TargetIndex : _Table.m_Indexes)
					bTargetDeclares = bTargetDeclares || TargetIndex.f_Name() == Index.f_Name();

				if (!bTargetDeclares)
					continue;

				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresCreateIndex(ScratchTable, Index, false));
				ComparedIndexes.f_InsertLast(Index.f_Name());
			}

			auto LiveDefinitionColumns = co_await _Client(&CPostgresClientActor::f_Execute, fDefinitionColumnsSql(OldTable));
			auto ScratchDefinitionColumns = co_await _Client(&CPostgresClientActor::f_Execute, fDefinitionColumnsSql(ScratchReference));
			auto ScratchConstraints = co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresConstraintsOfTableSql(ScratchReference));
			auto LiveIndexes = co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresIndexDefinitionsSql(OldTable));
			auto ScratchIndexes = co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresIndexDefinitionsSql(ScratchReference));

			{
				NStr::CStr DropScratchSql;
				{
					NStr::CStr::CAppender Appender(DropScratchSql);
					Appender += "DROP TABLE pg_temp.";
					fg_PostgresAppendQuotedIdentifier(Appender, ScratchName);
				}
				co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(DropScratchSql));
			}

			auto fDescribeColumn = [](CPostgresDataRow const &_Row) -> NStr::CStr
				{
					return "{} (type {}, collation {}, NOT NULL {}, identity '{}', generated '{}', default '{}')"_f
						<< _Row.m_Values[0].f_GetAsType<NStr::CStr>()
						<< _Row.m_Values[1].f_GetAsType<NStr::CStr>()
						<< _Row.m_Values[2].f_GetAsType<NStr::CStr>()
						<< _Row.m_Values[3].f_GetAsType<NStr::CStr>()
						<< _Row.m_Values[4].f_GetAsType<NStr::CStr>()
						<< _Row.m_Values[5].f_GetAsType<NStr::CStr>()
						<< _Row.m_Values[6].f_GetAsType<NStr::CStr>()
					;
				}
			;

			for (auto const &Live : LiveDefinitionColumns.m_Rows)
			{
				NStr::CStr const &ColumnName = Live.m_Values[0].f_GetAsType<NStr::CStr>();
				if (!fFindColumn(Expected, ColumnName))
					continue;

				bool bSame = false;
				for (auto const &Scratch : ScratchDefinitionColumns.m_Rows)
				{
					if (Scratch.m_Values[0].f_GetAsType<NStr::CStr>() != ColumnName)
						continue;

					bSame = true;
					for (umint iValue = 1; iValue < 7; ++iValue)
						bSame = bSame && Live.m_Values[iValue].f_GetAsType<NStr::CStr>() == Scratch.m_Values[iValue].f_GetAsType<NStr::CStr>();
				}

				if (!bSame)
					co_return fChanged("has column {}, which differs from what its declaration in the previous schema version creates"_f << fDescribeColumn(Live));
			}

			for (auto const &Scratch : ScratchDefinitionColumns.m_Rows)
			{
				bool bLive = false;
				for (auto const &Live : LiveDefinitionColumns.m_Rows)
					bLive = bLive || Live.m_Values[0].f_GetAsType<NStr::CStr>() == Scratch.m_Values[0].f_GetAsType<NStr::CStr>();

				if (!bLive)
					co_return fChanged("lacks column {}, which its declaration in the previous schema version creates"_f << fDescribeColumn(Scratch));
			}

			for (auto const &IndexName : ComparedIndexes)
			{
				CPostgresDataRow const *pLive = nullptr;
				for (auto const &Live : LiveIndexes.m_Rows)
				{
					if (Live.m_Values[0].f_GetAsType<NStr::CStr>() == IndexName)
						pLive = &Live;
				}

				if (!pLive)
					continue;

				bool bSame = false;
				for (auto const &Scratch : ScratchIndexes.m_Rows)
				{
					bSame
						= bSame
						|| (Scratch.m_Values[0].f_GetAsType<NStr::CStr>() == IndexName && Scratch.m_Values[1].f_GetAsType<NStr::CStr>() == pLive->m_Values[1].f_GetAsType<NStr::CStr>())
					;
				}

				if (!bSame)
				{
					co_return fChanged
						(
							"has index '{}' ({}), which differs from what its declaration in the previous schema version creates"_f
							<< IndexName
							<< pLive->m_Values[1].f_GetAsType<NStr::CStr>()
						)
					;
				}
			}

			NContainer::TCVector<bool> ScratchUsed;
			ScratchUsed.f_SetLen(ScratchConstraints.m_Rows.f_GetLen());
			for (auto &bUsed : ScratchUsed)
				bUsed = false;

			// A constraint that the declaration names keeps its name. Constraints that column definitions create take names from the table.
			auto fDeclaresConstraintName = [&](NStr::CStr const &_Name)
				{
					return fg_PostgresFindConstraint(&Expected, _Name) != nullptr;
				}
			;

			NContainer::TCVector<bool> ForeignKeyUsed;
			ForeignKeyUsed.f_SetLen(_PlannedTable->m_Constraints.f_GetLen());
			for (auto &bUsed : ForeignKeyUsed)
				bUsed = false;

			for (auto const &Live : _Objects.m_LiveConstraints->m_Rows)
			{
				NStr::CStr const &Name = Live.m_Values[0].f_GetAsType<NStr::CStr>();
				NStr::CStr const &Type = Live.m_Values[1].f_GetAsType<NStr::CStr>();
				NStr::CStr const &Definition = Live.m_Values[2].f_GetAsType<NStr::CStr>();

				bool bDeclared = false;
				if (Type == "f")
				{
					for (umint iConstraint = 0; iConstraint < _PlannedTable->m_Constraints.f_GetLen() && !bDeclared; ++iConstraint)
					{
						auto const &Constraint = _PlannedTable->m_Constraints[iConstraint];
						if (ForeignKeyUsed[iConstraint] || Constraint.f_Name() != Name || !co_await fg_PostgresForeignKeyMatchesDeclaration(_Client, Constraint, Definition))
							continue;

						// The replacement is already created, so a key that references the rebuilt table referenced the old one.
						NStr::CStr ReferencedTable = Constraint.f_ReferencedTable() == _Table.f_Name() ? OldTable : fg_PostgresTableReference(Constraint.f_ReferencedTable());
						auto Referenced = co_await _Client(&CPostgresClientActor::f_Execute, "SELECT COALESCE(to_regclass(" + ReferencedTable + ")::oid::text, '')");
						if (Referenced.m_Rows.f_GetLen() != 1 || Referenced.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() != Live.m_Values[4].f_GetAsType<NStr::CStr>())
							continue;

						ForeignKeyUsed[iConstraint] = true;
						bDeclared = true;
					}
				}
				else
				{
					for (umint iScratch = 0; iScratch < ScratchConstraints.m_Rows.f_GetLen() && !bDeclared; ++iScratch)
					{
						auto const &Scratch = ScratchConstraints.m_Rows[iScratch];
						NStr::CStr const &ScratchConstraintName = Scratch.m_Values[0].f_GetAsType<NStr::CStr>();
						if
						(
							ScratchUsed[iScratch]
							|| Scratch.m_Values[1].f_GetAsType<NStr::CStr>() != Type
							|| Scratch.m_Values[2].f_GetAsType<NStr::CStr>() != Definition
							|| (fDeclaresConstraintName(ScratchConstraintName) && ScratchConstraintName != Name)
						)
						{
							continue;
						}

						ScratchUsed[iScratch] = true;
						bDeclared = true;
					}
				}

				if (!bDeclared)
					co_return fChanged("has constraint '{}' ({}), which its declaration in the previous schema version does not create"_f << Name << Definition);
			}

			for (umint iScratch = 0; iScratch < ScratchConstraints.m_Rows.f_GetLen(); ++iScratch)
			{
				if (!ScratchUsed[iScratch])
				{
					co_return fChanged
						(
							"lacks constraint ({}), which its declaration in the previous schema version creates"_f
							<< ScratchConstraints.m_Rows[iScratch].m_Values[2].f_GetAsType<NStr::CStr>()
						)
					;
				}
			}

			// A key that a rebuild of its parent earlier in the migration dropped was checked then and is restored after the migration's operations.
			for (umint iConstraint = 0; iConstraint < _PlannedTable->m_Constraints.f_GetLen(); ++iConstraint)
			{
				auto const &Constraint = _PlannedTable->m_Constraints[iConstraint];
				if (Constraint.m_Type != ESqlConstraintType::mc_ForeignKey || ForeignKeyUsed[iConstraint])
					continue;

				bool bDetached = false;
				for (auto const &DetachedForeignKey : _Objects.m_DetachedForeignKeys)
					bDetached = bDetached || DetachedForeignKey == Constraint.f_Name();

				if (!bDetached)
					co_return fChanged("lacks foreign key '{}', which its declaration in the previous schema version creates"_f << Constraint.f_Name());
			}
		}

		// The old table's sequences are dropped with it. The replacement realigns a new sequence of a column that it fills from a sequence to the old one's last
		// allocated value, which needs the old one to be owned by the column and to have the options of a new one.
		NStr::CStr SequenceColumnsSql;
		{
			NStr::CStr::CAppender Appender(SequenceColumnsSql);
			Appender += "SELECT Column_.attname::text, Column_.attidentity::text, (pg_get_serial_sequence(";
			Appender += OldTable;
			Appender += ", Column_.attname::text) IS NOT NULL)::text, "
				"EXISTS (SELECT 1 FROM pg_attrdef AS Default_ WHERE Default_.adrelid = Column_.attrelid AND Default_.adnum = Column_.attnum)::text "
				"FROM pg_attribute AS Column_ WHERE Column_.attnum > 0 AND NOT Column_.attisdropped AND Column_.attrelid = "
			;
			Appender += OldTable;
			Appender += "::regclass";
		}

		auto SequenceColumns = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(SequenceColumnsSql));
		for (auto const &SequenceColumn : SequenceColumns.m_Rows)
		{
			NStr::CStr const &ColumnName = SequenceColumn.m_Values[0].f_GetAsType<NStr::CStr>();
			CSqlColumnDescription const *pColumn = nullptr;
			for (auto const &Column : _Table.m_Columns)
			{
				if (Column.f_Name() == ColumnName)
					pColumn = &Column;
			}

			if (!pColumn)
				continue;

			bool bIdentity = !SequenceColumn.m_Values[1].f_GetAsType<NStr::CStr>().f_IsEmpty();
			bool bOwnedSequence = SequenceColumn.m_Values[2].f_GetAsType<NStr::CStr>() == "true";
			bool bDefault = SequenceColumn.m_Values[3].f_GetAsType<NStr::CStr>() == "true";

			if (!fg_IsSet(pColumn->m_Flags, ESqlColumnFlag::mc_AutoIncrement))
			{
				if (!bOwnedSequence)
					continue;

				co_return DMibErrorDatabaseInstance
					(
						"PostgreSQL table '{}' fills column '{}' from a sequence that the schema does not declare; the rebuild would drop it"_f << _Table.f_Name() << ColumnName
					)
				;
			}

			// An identity column lets a role with INSERT on the table fill it without privileges on its sequence, and GENERATED ALWAYS rejects explicit
			// values. The rebuild creates a serial column, which allows neither difference.
			if (bIdentity)
			{
				co_return DMibErrorDatabaseInstance
					(
						"PostgreSQL table '{}' has identity column '{}' that the schema declares as a serial column; the rebuild would change who can insert and which values "
						"it accepts"_f
						<< _Table.f_Name()
						<< ColumnName
					)
				;
			}

			if (!bOwnedSequence)
			{
				if (!bDefault)
					continue;

				co_return DMibErrorDatabaseInstance
					(
						"PostgreSQL table '{}' fills column '{}' with a default that the schema does not declare; the rebuild would replace it with a new sequence that "
						"doesn't know the values it handed out"_f
						<< _Table.f_Name()
						<< ColumnName
					)
				;
			}

			// The maximum of a new sequence follows its type, so a changed column type changes it too.
			NStr::CStr SequenceSql;
			{
				auto fAppendTypeMaximum = [](NStr::CStr::CAppender &_Appender, ch8 const *_pSequence)
					{
						_Appender += "CASE ";
						_Appender += _pSequence;
						_Appender += ".seqtypid WHEN 'smallint'::regtype::oid THEN 32767 WHEN 'integer'::regtype::oid THEN 2147483647 ELSE 9223372036854775807 END";
					}
				;

				NStr::CStr::CAppender Appender(SequenceSql);
				Appender += "SELECT (Old_.seqincrement = New_.seqincrement AND Old_.seqstart = New_.seqstart AND Old_.seqmin = New_.seqmin AND Old_.seqcache = New_.seqcache "
					"AND Old_.seqcycle = New_.seqcycle AND (Old_.seqmax = New_.seqmax OR (Old_.seqmax = "
				;
				fAppendTypeMaximum(Appender, "Old_");
				Appender += " AND New_.seqmax = ";
				fAppendTypeMaximum(Appender, "New_");
				Appender += ")))::text, format('SELECT (NOT is_called AND last_value <> %s)::text FROM %s', Old_.seqstart, Old_.seqrelid::regclass) "
					"FROM pg_sequence AS Old_, pg_sequence AS New_ WHERE Old_.seqrelid = pg_get_serial_sequence("
				;
				Appender += OldTable;
				Appender += ", ";
				fg_PostgresAppendStringLiteral(Appender, ColumnName);
				Appender += ")::regclass AND New_.seqrelid = pg_get_serial_sequence(";
				Appender += NewTable;
				Appender += ", ";
				fg_PostgresAppendStringLiteral(Appender, ColumnName);
				Appender += ")::regclass";
			}

			auto Sequence = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(SequenceSql));
			if (Sequence.m_Rows.f_GetLen() != 1)
				continue;

			if (Sequence.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() != "true")
			{
				co_return DMibErrorDatabaseInstance
					(
						"PostgreSQL table '{}' fills column '{}' from a sequence with options that a new sequence doesn't have; the rebuild would lose them"_f
						<< _Table.f_Name()
						<< ColumnName
					)
				;
			}

			auto Restart = co_await _Client(&CPostgresClientActor::f_Execute, Sequence.m_Rows[0].m_Values[1].f_GetAsType<NStr::CStr>());
			if (Restart.m_Rows.f_GetLen() == 1 && Restart.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() == "true")
			{
				co_return DMibErrorDatabaseInstance
					(
						"PostgreSQL table '{}' fills column '{}' from a sequence restarted at a value that nothing has allocated yet; the rebuild keeps only the last "
						"allocated value"_f
						<< _Table.f_Name()
						<< ColumnName
					)
				;
			}
		}

		co_return {};
	}

	// Returns SQL that lists the catalog entries that a rebuild of table _TableName affects: every entry that depends on the table, its columns, its row type, its
	// indexes, constraints and owned sequences, and the properties of the table and those entries that the catalogs keep outside pg_depend, like comments,
	// security labels, privileges, dependencies on roles and settings. Each row has the kind of an entry that fg_PostgresCheckRebuildCatalogEntries
	// classifies, or a null kind, and the category and description of the entry.
	NStr::CStr fg_PostgresRebuildCatalogEntriesSql(NStr::CStr const &_TableName)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "WITH RECURSIVE Table_ AS (SELECT Class_.oid, Class_.reltype, Class_.relowner, Class_.reltoastrelid FROM pg_class AS Class_ WHERE Class_.oid = ";
			Appender += fg_PostgresTableReference(_TableName);
			Appender +=
				"::regclass), "
				"Depend_(classid, objid, objsubid, depth) AS (SELECT Row_.classid, Row_.objid, Row_.objsubid, 1 FROM pg_depend AS Row_, Table_ "
				"WHERE Row_.refclassid = 'pg_class'::regclass AND Row_.refobjid = Table_.oid UNION SELECT Row_.classid, Row_.objid, Row_.objsubid, Depend_.depth + 1 "
				"FROM pg_depend AS Row_ JOIN Depend_ ON Row_.refclassid = Depend_.classid AND Row_.refobjid = Depend_.objid WHERE Depend_.depth < 8), "
				"Object_ AS (SELECT classid, objid, objsubid, min(depth) AS depth FROM Depend_ GROUP BY classid, objid, objsubid), "
				"Owned_ AS (SELECT 'pg_class'::regclass::oid AS classid, Table_.oid AS objid FROM Table_ UNION SELECT classid, objid FROM Object_), "
				"Sequence_ AS (SELECT Row_.objid AS oid FROM pg_depend AS Row_ JOIN pg_class AS Class_ ON Class_.oid = Row_.objid "
				"JOIN pg_attribute AS Column_ ON Column_.attrelid = Row_.refobjid AND Column_.attnum = Row_.refobjsubid, Table_ WHERE Row_.classid = 'pg_class'::regclass "
				"AND Row_.refclassid = 'pg_class'::regclass AND Row_.refobjid = Table_.oid AND Row_.refobjsubid > 0 AND Row_.deptype IN ('a', 'i') AND Class_.relkind = 'S' "
				"AND Row_.objid = pg_get_serial_sequence(Table_.oid::regclass::text, Column_.attname::text)::regclass), "
				"Entry_(kind, category, description, depth) AS ("
				"SELECT CASE Object_.classid "
				"WHEN 'pg_type'::regclass THEN (SELECT 'row type' FROM pg_type AS Type_ WHERE Type_.oid = Object_.objid AND (Type_.typrelid = Table_.oid OR Type_.typelem = Table_.reltype)) "
				"WHEN 'pg_attrdef'::regclass THEN (SELECT 'default' FROM pg_attrdef AS Default_ WHERE Default_.oid = Object_.objid AND Default_.adrelid = Table_.oid) "
				"WHEN 'pg_constraint'::regclass THEN (SELECT CASE WHEN Constraint_.conrelid = Table_.oid AND Constraint_.contype IN ('p', 'u', 'c', 'x', 'f') THEN 'constraint' "
				"WHEN Constraint_.conrelid = Table_.oid AND Constraint_.contype = 'n' AND pg_get_constraintdef(Constraint_.oid) = 'NOT NULL ' || (SELECT quote_ident(attname) "
				"FROM pg_attribute WHERE attrelid = Table_.oid AND attnum = Constraint_.conkey[1]) THEN 'constraint' "
				"WHEN Constraint_.contype = 'f' AND Constraint_.confrelid = Table_.oid AND Constraint_.conparentid = 0 THEN 'foreign key of another table' "
				"WHEN Constraint_.contype = 'f' AND Constraint_.confrelid = Table_.oid THEN 'foreign key of a partition' END FROM pg_constraint AS Constraint_ WHERE Constraint_.oid = "
				"Object_.objid) "
				"WHEN 'pg_class'::regclass THEN (SELECT CASE WHEN Class_.oid = Table_.reltoastrelid OR Index_.indrelid = Table_.reltoastrelid THEN 'TOAST storage' "
				"WHEN Index_.indrelid = Table_.oid AND EXISTS (SELECT 1 FROM pg_constraint WHERE conindid = Class_.oid AND conrelid = Table_.oid AND contype IN ('p', 'u', 'x')) "
				"THEN 'constraint index' WHEN Index_.indrelid = Table_.oid THEN 'index' WHEN Class_.oid IN (SELECT oid FROM Sequence_) THEN 'owned sequence' END "
				"FROM pg_class AS Class_ LEFT JOIN pg_index AS Index_ ON Index_.indexrelid = Class_.oid WHERE Class_.oid = Object_.objid) "
				"WHEN 'pg_trigger'::regclass THEN (SELECT CASE WHEN Trigger_.tgisinternal AND Trigger_.tgenabled = 'O' AND EXISTS (SELECT 1 FROM pg_constraint "
				"WHERE oid = Trigger_.tgconstraint AND contype = 'f' AND (conrelid = Table_.oid OR confrelid = Table_.oid)) THEN 'foreign key trigger' "
				"WHEN Trigger_.tgrelid = Table_.oid AND NOT Trigger_.tgisinternal AND Trigger_.tgconstraint = 0 THEN 'trigger' END FROM pg_trigger AS Trigger_ WHERE Trigger_.oid = "
				"Object_.objid) END, "
				"CASE Object_.classid WHEN 'pg_rewrite'::regclass THEN CASE WHEN (SELECT ev_class FROM pg_rewrite WHERE oid = Object_.objid) = Table_.oid THEN 'rewrite rules' ELSE "
				"'views' END "
				"WHEN 'pg_trigger'::regclass THEN CASE WHEN (SELECT tgisinternal AND tgenabled <> 'O' FROM pg_trigger WHERE oid = Object_.objid) "
				"THEN 'internal triggers that fire in another mode than the default' ELSE 'objects that depend on it' END "
				"WHEN 'pg_policy'::regclass THEN 'row-level security' WHEN 'pg_statistic_ext'::regclass THEN 'extended statistics' WHEN 'pg_publication_rel'::regclass THEN 'publications' "
				"WHEN 'pg_class'::regclass THEN CASE WHEN EXISTS (SELECT 1 FROM pg_inherits WHERE inhrelid = Object_.objid) THEN 'partitions, a partition parent or inheritance' "
				"ELSE 'objects that depend on it' END ELSE 'objects that depend on it' END, pg_describe_object(Object_.classid, Object_.objid, Object_.objsubid), Object_.depth FROM "
				"Object_, Table_ "
				"UNION ALL SELECT CASE WHEN Description_.classoid = 'pg_constraint'::regclass AND EXISTS (SELECT 1 FROM pg_constraint WHERE oid = Description_.objoid AND contype = 'f' "
				"AND conrelid <> Table_.oid AND confrelid = Table_.oid AND conparentid = 0) THEN 'comment of a foreign key of another table' END, 'comments', "
				"'comment on ' || pg_describe_object(Description_.classoid, Description_.objoid, Description_.objsubid), 0 FROM pg_description AS Description_, Table_ "
				"WHERE (Description_.classoid, Description_.objoid) IN (SELECT classid, objid FROM Owned_) "
				"UNION ALL SELECT NULL, 'security labels', 'security label of ' || Label_.provider || ' on ' || pg_describe_object(Label_.classoid, Label_.objoid, Label_.objsubid), 0 "
				"FROM pg_seclabel AS Label_ WHERE (Label_.classoid, Label_.objoid) IN (SELECT classid, objid FROM Owned_) "
				"UNION ALL SELECT NULL, 'dependencies on extensions', pg_describe_object(Extension_.classid, Extension_.objid, Extension_.objsubid) || ' depends on ' "
				"|| pg_describe_object(Extension_.refclassid, Extension_.refobjid, 0) || ' (' || Extension_.deptype::text || ')', Object_.depth FROM pg_depend AS Extension_ "
				"JOIN Object_ ON Object_.classid = Extension_.classid AND Object_.objid = Extension_.objid WHERE Extension_.deptype IN ('e', 'x') "
				"UNION ALL SELECT NULL, 'dependencies on shared objects', pg_describe_object(Shared_.classid, Shared_.objid, Shared_.objsubid) || ' depends on ' "
				"|| pg_describe_object(Shared_.refclassid, Shared_.refobjid, 0) || ' (' || Shared_.deptype::text || ')', 0 FROM pg_shdepend AS Shared_ "
				"WHERE Shared_.dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) AND Shared_.deptype NOT IN ('o', 'a') "
				"AND (Shared_.classid, Shared_.objid) IN (SELECT classid, objid FROM Owned_) "
				"UNION ALL SELECT NULL, 'privileges that another role than the owner granted', Grant_.privilege_type || ' on ' || pg_describe_object('pg_class'::regclass, Acl_.oid, "
				"Acl_.attnum) "
				"|| ' granted to ' || CASE WHEN Grant_.grantee = 0 THEN 'PUBLIC' ELSE pg_get_userbyid(Grant_.grantee)::text END || ' by ' || pg_get_userbyid(Grant_.grantor)::text, 0 "
				"FROM (SELECT Class_.oid, 0 AS attnum, Class_.relowner AS owner, Class_.relacl AS acl FROM pg_class AS Class_ WHERE Class_.oid IN (SELECT oid FROM Table_ UNION SELECT "
				"oid FROM Sequence_) "
				"UNION ALL SELECT Column_.attrelid, Column_.attnum::integer, Table_.relowner, Column_.attacl FROM pg_attribute AS Column_, Table_ WHERE Column_.attrelid = Table_.oid "
				"AND NOT Column_.attisdropped) AS Acl_ CROSS JOIN LATERAL aclexplode(Acl_.acl) AS Grant_ WHERE Grant_.grantor <> Acl_.owner "
				"UNION ALL SELECT NULL, Setting_.category, Setting_.description, 0 FROM Table_ JOIN pg_class AS Class_ ON Class_.oid = Table_.oid "
				"JOIN pg_namespace AS Namespace_ ON Namespace_.oid = Class_.relnamespace CROSS JOIN LATERAL (VALUES "
				"(Class_.reloptions IS NOT NULL, 'storage parameters', 'storage parameters (' || array_to_string(Class_.reloptions, ', ') || ')'), "
				"(EXISTS (SELECT 1 FROM pg_class WHERE oid = Class_.reltoastrelid AND reloptions IS NOT NULL), 'storage parameters', 'storage parameters of its TOAST table'), "
				"(Class_.reltablespace <> 0, 'a tablespace', 'tablespace ' || COALESCE((SELECT quote_ident(spcname) FROM pg_tablespace WHERE oid = Class_.reltablespace), '')), "
				"(Class_.relpersistence <> 'p', 'UNLOGGED', 'persistence ' || Class_.relpersistence::text), "
				"(Class_.relreplident <> 'd', 'a replica identity', 'replica identity ' || Class_.relreplident::text), "
				"(Class_.relrowsecurity OR Class_.relforcerowsecurity, 'row-level security', 'row-level security of the table'), "
				"(Class_.relkind <> 'r' OR Class_.relispartition OR EXISTS (SELECT 1 FROM pg_inherits WHERE inhrelid = Class_.oid OR inhparent = Class_.oid), "
				"'partitions, a partition parent or inheritance', 'a partition, partitioned or inheritance relationship'), "
				// The replacement is an ordinary table, so ALTER TYPE ... CASCADE on the composite type of a typed table would stop changing it.
				"(Class_.reloftype <> 0, 'the composite type of a typed table', 'typed table of type ' || format_type(Class_.reloftype, NULL)), "
				"(Class_.relam IS DISTINCT FROM (SELECT oid FROM pg_am WHERE amname = current_setting('default_table_access_method')), 'a table access method', "
				"'access method ' || COALESCE((SELECT amname::text FROM pg_am WHERE oid = Class_.relam), '')), "
				"(EXISTS (SELECT 1 FROM pg_depend WHERE classid = 'pg_class'::regclass AND objid = Class_.oid AND deptype IN ('e', 'x')), 'extension membership', 'membership of an "
				"extension'), "
				"(EXISTS (SELECT 1 FROM pg_publication_tables WHERE schemaname = Namespace_.nspname AND tablename = Class_.relname), 'publications', 'membership of a publication')"
				") AS Setting_(bSet, category, description) WHERE Setting_.bSet "
				"UNION ALL SELECT NULL, 'column storage or statistics settings', 'settings of column ' || quote_ident(Column_.attname), 0 FROM pg_attribute AS Column_ "
				"JOIN pg_type AS Type_ ON Type_.oid = Column_.atttypid, Table_ WHERE Column_.attrelid = Table_.oid AND Column_.attnum > 0 AND NOT Column_.attisdropped "
				// attoptions also holds internal options prefixed with pg_ that DDL can't set, like the pg_attver that PostgreSQL 18.7 records for every column.
				"AND (COALESCE(Column_.attstattarget, -1) >= 0 OR EXISTS (SELECT 1 FROM unnest(Column_.attoptions) AS Option_(value) WHERE NOT starts_with(Option_.value, 'pg_')) "
				"OR Column_.attfdwoptions IS NOT NULL OR Column_.attstorage <> Type_.typstorage OR COALESCE(to_jsonb(Column_)->>'attcompression', '') <> '') "
				"UNION ALL SELECT NULL, 'index settings', 'settings of index ' || quote_ident(IndexClass_.relname), 0 FROM pg_index AS Index_ "
				"JOIN pg_class AS IndexClass_ ON IndexClass_.oid = Index_.indexrelid, Table_ WHERE Index_.indrelid = Table_.oid AND (IndexClass_.reltablespace <> 0 OR Index_.indisclustered "
				"OR NOT Index_.indisvalid OR NOT Index_.indisready OR (IndexClass_.reloptions IS NOT NULL AND EXISTS (SELECT 1 FROM pg_constraint WHERE conindid = IndexClass_.oid "
				"AND conrelid = Table_.oid)) OR EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = IndexClass_.oid AND COALESCE(attstattarget, -1) >= 0)) "
				"UNION ALL SELECT NULL, 'UNLOGGED', 'persistence of ' || pg_describe_object('pg_class'::regclass, Class_.oid, 0), 0 FROM pg_class AS Class_ "
				"WHERE Class_.oid IN (SELECT oid FROM Sequence_) AND Class_.relpersistence <> 'p') "
				"SELECT kind::text, COALESCE(category, '')::text, COALESCE(description, '')::text FROM Entry_ ORDER BY depth"
			;
		}

		return Sql;
	}

	// Classifies every catalog entry that fg_PostgresRebuildCatalogEntriesSql lists for a rebuild or adoption of _TableName, before the rebuild changes
	// anything, and refuses the rebuild at the first entry that it neither creates again from the declarations nor keeps. Supported:
	// * Created again from the declarations: the row type and TOAST storage of the table, the defaults and constraints of its columns and the table's
	//   constraints with their indexes and triggers, which fg_PostgresCheckRebuildKeepsUntrackedObjects compares with the previous declaration of a table
	//   that a previous version declares and fg_PostgresCheckNoUndeclaredConstraints with the declaration of an adopted table, and the indexes that the
	//   schema declares.
	// * Kept with every property, under the conditions that fg_PostgresCheckRebuildKeepsUntrackedObjects checks: the indexes that the schema doesn't
	//   declare, triggers, foreign keys of other tables with their comments, internal triggers and the keys of their partitions, the sequence that
	//   pg_get_serial_sequence names for a column, the owner and the privileges that the owner granted. The rebuild keeps one sequence per column, so
	//   another sequence that a column owns refuses.
	// Every other entry refuses, also one of a kind that a later PostgreSQL version adds. The internal triggers of foreign keys are created again in the
	// default firing mode, so one that fires in another mode, such as a disabled one, refuses. The definitions that the rebuild replays create the
	// dependencies of the kept entries again, apart from dependencies on extensions (DEPENDS ON EXTENSION or membership), so those refuse.
	auto fg_PostgresCheckRebuildCatalogEntries(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _TableName) -> NConcurrency::TCFuture<void>
	{
		using namespace NStr;

		static constexpr ch8 const *c_SupportedKinds[] =
			{
				"row type"
				, "TOAST storage"
				, "default"
				, "constraint"
				, "constraint index"
				, "foreign key trigger"
				, "index"
				, "trigger"
				, "foreign key of another table"
				, "comment of a foreign key of another table"
				, "foreign key of a partition"
				, "owned sequence"
			}
		;

		// The replacement table and its indexes go to the session's default_tablespace, and fg_PostgresRebuildCatalogEntriesSql accepts the table and its
		// indexes only in the database's default tablespace, so a default_tablespace that names another tablespace would move the data there.
		{
			auto Tablespace = co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, NStr::CStr
					(
						"SELECT quote_ident(spcname)::text FROM pg_tablespace WHERE spcname = current_setting('default_tablespace') "
						"AND oid <> (SELECT dattablespace FROM pg_database WHERE datname = current_database())"
					)
				)
			;
			if (!Tablespace.m_Rows.f_IsEmpty())
			{
				co_return DMibErrorDatabaseInstance
					(
						"Cannot rebuild PostgreSQL table '{}' while default_tablespace is {}, which would move it out of the database's default tablespace; reset "
						"default_tablespace for the session that applies the schema"_f
						<< _TableName
						<< Tablespace.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>()
					)
				;
			}
		}

		auto Result = co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresRebuildCatalogEntriesSql(_TableName));
		for (auto const &Row : Result.m_Rows)
		{
			bool bSupported = false;
			if (Row.m_Values[0].f_GetTypeID() != EPostgresValueType::mc_Null)
			{
				NStr::CStr const &Kind = Row.m_Values[0].f_GetAsType<NStr::CStr>();
				for (ch8 const *pKind : c_SupportedKinds)
					bSupported = bSupported || Kind == pKind;
			}

			if (bSupported)
				continue;

			co_return DMibErrorDatabaseInstance
				(
					"Cannot rebuild PostgreSQL table '{}' that has {}, which the rebuild does not keep: {}; remove them before applying the schema and create them again "
					"after"_f
					<< _TableName
					<< Row.m_Values[1].f_GetAsType<NStr::CStr>()
					<< Row.m_Values[2].f_GetAsType<NStr::CStr>()
				)
			;
		}

		co_return {};
	}

	// An explicit migration restores the returned foreign keys after its remaining operations; adopting a table restores them right after the rebuild.
	// Restore keys that still apply to surviving child tables unless the target schema declares a same-named constraint on the child table.
	// _RemovedIndexes lists indexes the previous version declared and the replacement omits. _PlannedTable is the previous declaration of the table, which
	// adoption leaves out, _PlannedSchema describes the tables before the rebuild, and _TargetSchema is the schema version being applied.
	// _DetachedForeignKeys names the keys of the table that a rebuild of their parent earlier in the migration dropped, and _LaterOperations are the
	// migration's operations after the rebuild. _KeptColumns names live columns that _Table doesn't describe and the replacement keeps.
	auto fg_PostgresRebuildTable
		(
			NConcurrency::TCActor<CPostgresClientActor> _Client
			, CSqlTableDescription _Table
			, NContainer::TCVector<NStr::CStr> _RemovedIndexes
			, NStorage::TCOptional<CSqlTableDescription> _PlannedTable
			, CSqlSchemaVersionDescription _PlannedSchema
			, CSqlSchemaVersionDescription _TargetSchema
			, NContainer::TCVector<NStr::CStr> _DetachedForeignKeys
			, NContainer::TCVector<CSqlSchemaMigrationOperationDescription> _LaterOperations
			, NContainer::TCVector<NStr::CStr> _KeptColumns
		)
		-> NConcurrency::TCFuture<NContainer::TCVector<CPostgresChildForeignKey>>
	{
		if (!co_await fg_PostgresHasTable(_Client, _Table.f_Name()))
			co_return NContainer::TCVector<CPostgresChildForeignKey>();

		// The catalog entries that the rebuild classifies and replays are read under locks that last until the schema transaction ends. The lock on the
		// table keeps other sessions from adding or dropping foreign keys that reference it, and the locks on the tables of those keys keep them from
		// altering, commenting, renaming or disabling the keys, which ALTER TABLE ... ALTER CONSTRAINT does without locking the referenced table.
		{
			NStr::CStr LockSql;
			{
				NStr::CStr::CAppender Appender(LockSql);
				Appender += "LOCK TABLE ";
				fg_PostgresAppendQuotedIdentifier(Appender, _Table.f_Name());
				Appender += " IN ACCESS EXCLUSIVE MODE";
			}
			co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(LockSql));

			NStr::CStr ChildLocksSql;
			{
				NStr::CStr::CAppender Appender(ChildLocksSql);
				Appender +=
					"SELECT 'LOCK TABLE ' || quote_ident(nsp.nspname) || '.' || quote_ident(rel.relname) || ' IN SHARE ROW EXCLUSIVE MODE' "
					"FROM pg_constraint con JOIN pg_class rel ON rel.oid = con.conrelid JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace "
					"WHERE con.contype = 'f' AND con.conrelid != con.confrelid AND con.confrelid = quote_ident("
				;
				fg_PostgresAppendStringLiteral(Appender, _Table.f_Name());
				Appender += ")::regclass GROUP BY rel.oid, nsp.nspname, rel.relname ORDER BY rel.oid";
			}
			co_await fg_PostgresExecuteGeneratedStatements(_Client, fg_Move(ChildLocksSql));

			// The table lock doesn't cover the table's sequences, whose privileges the rebuild copies to the replacement's sequences: nextval, GRANT and
			// REVOKE lock only the sequence, and before PostgreSQL 18 GRANT and REVOKE lock nothing. LOCK TABLE refuses sequences, so each sequence is
			// renamed and renamed back, which takes its ACCESS EXCLUSIVE lock and updates its catalog row until the schema transaction ends. A GRANT or
			// REVOKE that waits for the lock then applies to the replacement's sequence, which takes the name, and one that only finds the row updated
			// fails, as does the rebuild when such a change is uncommitted, instead of committing a change that the copy of the privileges leaves out.
			NStr::CStr SequenceLocksSql;
			{
				NStr::CStr::CAppender Appender(SequenceLocksSql);
				Appender +=
					"SELECT Step_.Sql FROM (SELECT DISTINCT Sequence_.oid, Namespace_.nspname, Sequence_.relname FROM pg_depend AS Depend_ "
					"JOIN pg_class AS Sequence_ ON Sequence_.oid = Depend_.objid AND Sequence_.relkind = 'S' "
					"JOIN pg_namespace AS Namespace_ ON Namespace_.oid = Sequence_.relnamespace "
					"WHERE Depend_.classid = 'pg_class'::regclass AND Depend_.refclassid = 'pg_class'::regclass AND Depend_.deptype IN ('a', 'i') "
					"AND Depend_.refobjid = quote_ident("
				;
				fg_PostgresAppendStringLiteral(Appender, _Table.f_Name());
				Appender +=
					")::regclass) AS Owned_ CROSS JOIN LATERAL (VALUES "
					"(1, format('ALTER SEQUENCE %I.%I RENAME TO %I', Owned_.nspname, Owned_.relname, '__mib_rebuild_sequence_' || Owned_.oid)), "
					"(2, format('ALTER SEQUENCE %I.%I RENAME TO %I', Owned_.nspname, '__mib_rebuild_sequence_' || Owned_.oid, Owned_.relname))"
					") AS Step_(Number, Sql) ORDER BY Owned_.oid, Step_.Number"
				;
			}
			co_await fg_PostgresExecuteGeneratedStatements(_Client, fg_Move(SequenceLocksSql));
		}

		co_await fg_PostgresCheckRebuildCatalogEntries(_Client, _Table.f_Name());

		// Child keys follow the renamed table and block its drop. The captured definitions still name the original table, so replay binds to its replacement.
		NContainer::TCVector<CPostgresChildForeignKey> ChildForeignKeys;
		{
			auto Result = co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresReferencingForeignKeysSql(_Table.f_Name()));
			for (auto const &Row : Result.m_Rows)
			{
				CPostgresChildForeignKey ChildForeignKey;
				ChildForeignKey.m_ChildSchema = Row.m_Values[0].f_GetAsType<NStr::CStr>();
				ChildForeignKey.m_ChildTable = Row.m_Values[1].f_GetAsType<NStr::CStr>();
				ChildForeignKey.m_ParentTable = _Table.f_Name();
				ChildForeignKey.m_Name = Row.m_Values[2].f_GetAsType<NStr::CStr>();
				ChildForeignKey.m_Definition = Row.m_Values[3].f_GetAsType<NStr::CStr>();
				ChildForeignKey.m_ReferencedColumns = fg_PostgresArrayValues(Row.m_Values[4].f_GetAsType<TCPostgresArray<NStr::CStr>>());
				if (Row.m_Values[5].f_GetTypeID() != EPostgresValueType::mc_Null)
					ChildForeignKey.m_Comment = Row.m_Values[5].f_GetAsType<NStr::CStr>();
				ChildForeignKey.m_bUpdateActs = Row.m_Values[6].f_GetAsType<bool>();

				ChildForeignKeys.f_InsertLast(fg_Move(ChildForeignKey));
			}
		}

		for (auto const &ChildForeignKey : ChildForeignKeys)
		{
			NStr::CStr DropSql;
			{
				NStr::CStr::CAppender Appender(DropSql);
				Appender += "ALTER TABLE ";
				fg_PostgresAppendQuotedIdentifier(Appender, ChildForeignKey.m_ChildSchema);
				Appender += ".";
				fg_PostgresAppendQuotedIdentifier(Appender, ChildForeignKey.m_ChildTable);
				Appender += " DROP CONSTRAINT ";
				fg_PostgresAppendQuotedIdentifier(Appender, ChildForeignKey.m_Name);
			}

			co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(DropSql));
		}

		// Transactional DDL restores the original table under its original name on rollback. A collision must abort the rename because the scratch name can belong to a user table.
		NStr::CStr OldTableName = fg_PostgresRebuildScratchTableName(_Table.f_Name());

		NStr::CStr TableLiteral = fg_PostgresTableReference(_Table.f_Name());

		// Dropping the original table drops its indexes, triggers and privileges. Capture them while they still refer to that table.
		// Recreate the declared indexes and constraints from the schema.
		NContainer::TCVector<NStr::CStr> RestoreStatements;
		CPostgresRebuildUntrackedObjects UntrackedObjects;
		UntrackedObjects.m_ChildForeignKeys = ChildForeignKeys;
		UntrackedObjects.m_DetachedForeignKeys = fg_Move(_DetachedForeignKeys);

		// The rebuild renames the constraints of the old table, so their names are read first.
		if (_PlannedTable)
			UntrackedObjects.m_LiveConstraints = co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresConstraintsOfTableSql(TableLiteral));
		{
			NStr::CStr IndexesSql;
			{
				NStr::CStr::CAppender Appender(IndexesSql);
				Appender += "SELECT pg_get_indexdef(Index_.indexrelid)::text, IndexClass_.relname::text, "
					"ARRAY(SELECT attname::text FROM pg_attribute WHERE attrelid = Index_.indrelid AND attnum > 0 AND (attnum = ANY(Index_.indkey::int2[]) "
					"OR attnum IN (SELECT refobjsubid FROM pg_depend WHERE classid = 'pg_class'::regclass AND objid = Index_.indexrelid "
					"AND refclassid = 'pg_class'::regclass AND refobjid = Index_.indrelid))), "
					"Index_.indisunique, "
					"COALESCE(Index_.indexprs::text, '') || ' ' || COALESCE(Index_.indpred::text, '') LIKE '%:varattno 0 %' "
					"FROM pg_index AS Index_ "
					"JOIN pg_class AS IndexClass_ ON IndexClass_.oid = Index_.indexrelid "
					"WHERE NOT EXISTS (SELECT 1 FROM pg_constraint WHERE contype IN ('p', 'u', 'x') AND conindid = Index_.indexrelid) "
					"AND Index_.indrelid = quote_ident("
				;
				fg_PostgresAppendStringLiteral(Appender, _Table.f_Name());
				Appender += ")::regclass ORDER BY Index_.indexrelid";
			}

			auto Result = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(IndexesSql));
			for (auto const &Row : Result.m_Rows)
			{
				NStr::CStr const &IndexName = Row.m_Values[1].f_GetAsType<NStr::CStr>();
				bool bUnique = Row.m_Values[3].f_GetAsType<bool>();
				bool bPreviouslyDeclared = false;
				if (_PlannedTable)
				{
					for (auto const &Index : _PlannedTable->m_Indexes)
						bPreviouslyDeclared = bPreviouslyDeclared || Index.f_Name() == IndexName;
				}

				// The rebuild recreates target indexes and leaves out indexes declared only in the previous version. A declared index that replaces a
				// unique index that the previous version doesn't declare keeps the rule that the live index enforces only when its columns keep how they
				// compare.
				bool bSkip = false;
				for (auto const &Index : _Table.m_Indexes)
				{
					if (Index.f_Name() == IndexName)
						bSkip = true;
				}

				if (bSkip && bUnique && !bPreviouslyDeclared)
					UntrackedObjects.m_KeptUniqueIndexes.f_InsertLast(CPostgresKeptUniqueIndex{.m_Name = IndexName, .m_Columns = Row.m_Values[2].f_GetAsType<TCPostgresArray<NStr::CStr>>()});

				for (auto const &RemovedIndex : _RemovedIndexes)
					bSkip = bSkip || RemovedIndex == Row.m_Values[1].f_GetAsType<NStr::CStr>();

				// A dropped column can appear only in an index expression or WHERE clause. Such an index still goes with the column.
				for (auto const &IndexColumn : Row.m_Values[2].f_GetAsType<TCPostgresArray<NStr::CStr>>().m_Values)
				{
					bool bFound = false;
					for (auto const &Column : _Table.m_Columns)
					{
						if (IndexColumn && Column.f_Name() == *IndexColumn)
							bFound = true;
					}

					bSkip = bSkip || !bFound;
				}

				if (bSkip)
					continue;

				RestoreStatements.f_InsertLast(Row.m_Values[0].f_GetAsType<NStr::CStr>());
				if (bUnique)
				{
					UntrackedObjects.m_KeptUniqueIndexes.f_InsertLast
						(
							CPostgresKeptUniqueIndex
							{
								.m_Name = IndexName
								, .m_Columns = Row.m_Values[2].f_GetAsType<TCPostgresArray<NStr::CStr>>()
								, .m_bUsesWholeRow = Row.m_Values[4].f_GetAsType<bool>()
							}
						)
					;
				}
			}
		}
		{
			NStr::CStr TriggersSql;
			{
				NStr::CStr::CAppender Appender(TriggersSql);
				Appender += "SELECT pg_get_triggerdef(oid)::text, tgname::text, tgenabled::text FROM pg_trigger WHERE NOT tgisinternal AND tgrelid = quote_ident(";
				fg_PostgresAppendStringLiteral(Appender, _Table.f_Name());
				Appender += ")::regclass ORDER BY oid";
			}

			auto Result = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(TriggersSql));
			for (auto const &Row : Result.m_Rows)
			{
				RestoreStatements.f_InsertLast(Row.m_Values[0].f_GetAsType<NStr::CStr>());
				UntrackedObjects.m_Triggers.f_InsertLast(Row.m_Values[1].f_GetAsType<NStr::CStr>());

				// pg_get_triggerdef omits the trigger firing mode.
				NStr::CStr Enabled = Row.m_Values[2].f_GetAsType<NStr::CStr>();
				ch8 const *pMode = nullptr;
				if (Enabled == "D")
					pMode = " DISABLE TRIGGER ";
				else if (Enabled == "R")
					pMode = " ENABLE REPLICA TRIGGER ";
				else if (Enabled == "A")
					pMode = " ENABLE ALWAYS TRIGGER ";

				if (pMode)
				{
					NStr::CStr ModeSql;
					{
						NStr::CStr::CAppender Appender(ModeSql);
						Appender += "ALTER TABLE ";
						fg_PostgresAppendQuotedIdentifier(Appender, _Table.f_Name());
						Appender += pMode;
						fg_PostgresAppendQuotedIdentifier(Appender, Row.m_Values[1].f_GetAsType<NStr::CStr>());
					}
					RestoreStatements.f_InsertLast(fg_Move(ModeSql));
				}
			}
		}
		// The new table inherits the migration role's ownership and default privileges. Restore the original owner and table, column and sequence grants, which
		// fg_PostgresCheckRebuildCatalogEntries allows only from the owner, so their grantor is the owner again. GRANT and REVOKE on the table or its
		// columns wait for the table lock from PostgreSQL 18 on; before 18 they lock nothing, so there a change of them that another session commits
		// during the rebuild can be lost.
		NContainer::TCVector<NStr::CStr> PrivilegeStatements;
		{
			auto Result = co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, NStr::CStr::CFormat
					(
						"SELECT format('GRANT %s ON TABLE %I TO %s%s', Grant_.privilege_type, Table_.relname, {}, {}) FROM pg_class AS Table_ "
						"CROSS JOIN LATERAL aclexplode(COALESCE(Table_.relacl, acldefault('r', Table_.relowner))) AS Grant_ WHERE Table_.oid = {}::regclass"
					)
					<< gc_pPostgresGranteeSql
					<< gc_pPostgresGrantOptionSql
					<< TableLiteral
				)
			;
			for (auto const &Row : Result.m_Rows)
				PrivilegeStatements.f_InsertLast(Row.m_Values[0].f_GetAsType<NStr::CStr>());
		}
		{
			auto Result = co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, NStr::CStr::CFormat
					(
						"SELECT Column_.attname::text, format('GRANT %s (%I) ON TABLE %I TO %s%s', Grant_.privilege_type, Column_.attname, Table_.relname, {}, {}), "
						"(Column_.attnum < 0)::text FROM pg_class AS Table_ JOIN pg_attribute AS Column_ ON Column_.attrelid = Table_.oid AND NOT Column_.attisdropped "
						"CROSS JOIN LATERAL aclexplode(Column_.attacl) AS Grant_ WHERE Table_.oid = {}::regclass"
					)
					<< gc_pPostgresGranteeSql
					<< gc_pPostgresGrantOptionSql
					<< TableLiteral
				)
			;
			// The replacement is an ordinary table like the one it replaces, so it has the same system columns, such as ctid and xmin.
			for (auto const &Row : Result.m_Rows)
			{
				NStr::CStr ColumnName = Row.m_Values[0].f_GetAsType<NStr::CStr>();
				bool bKept = Row.m_Values[2].f_GetAsType<NStr::CStr>() == "true";
				for (auto const &Column : _Table.m_Columns)
					bKept = bKept || Column.f_Name() == ColumnName;

				if (bKept)
					PrivilegeStatements.f_InsertLast(Row.m_Values[1].f_GetAsType<NStr::CStr>());
			}
		}

		NContainer::TCMap<NStr::CStr, NContainer::TCVector<CPostgresSequenceGrant>> SequenceGrantsByColumn;
		for (auto const &Column : _Table.m_Columns)
		{
			if (!fg_IsSet(Column.m_Flags, ESqlColumnFlag::mc_AutoIncrement))
				continue;

			NStr::CStr SequenceSql;
			{
				NStr::CStr::CAppender Appender(SequenceSql);
				Appender += NStr::CStr::CFormat
					(
						"SELECT Grant_.privilege_type::text, format('%s%s', {}, {}) FROM pg_attribute AS Column_ "
						"JOIN pg_class AS Sequence_ ON Sequence_.oid = pg_get_serial_sequence({}, Column_.attname)::regclass "
						"LEFT JOIN LATERAL aclexplode(COALESCE(Sequence_.relacl, acldefault('s', Sequence_.relowner))) AS Grant_ ON true "
						"WHERE Column_.attrelid = {}::regclass AND NOT Column_.attisdropped AND Column_.attname = "
					)
					<< gc_pPostgresGranteeSql
					<< gc_pPostgresGrantOptionSql
					<< TableLiteral
					<< TableLiteral
				;
				fg_PostgresAppendStringLiteral(Appender, Column.f_Name());
			}

			// Keep the default privileges of a sequence introduced by the rebuild. An existing sequence with an empty ACL yields one row without a privilege.
			auto Result = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(SequenceSql));
			if (Result.m_Rows.f_IsEmpty())
				continue;

			auto &Grants = SequenceGrantsByColumn[Column.f_Name()];
			for (auto const &Row : Result.m_Rows)
			{
				if (Row.m_Values[0].f_GetTypeID() == EPostgresValueType::mc_Null)
					continue;

				Grants.f_InsertLast({.m_Privilege = Row.m_Values[0].f_GetAsType<NStr::CStr>(), .m_GranteeSql = Row.m_Values[1].f_GetAsType<NStr::CStr>()});
			}
		}

		NStr::CStr OwnerStatement;
		{
			auto Result = co_await _Client
				(
					&CPostgresClientActor::f_Execute
					, NStr::CStr::CFormat
					(
						"SELECT format('ALTER TABLE %I OWNER TO %I', relname, pg_get_userbyid(relowner)) FROM pg_class "
						"WHERE oid = {}::regclass AND pg_get_userbyid(relowner) <> current_user"
					)
					<< TableLiteral
				)
			;
			if (Result.m_Rows.f_GetLen() == 1)
				OwnerStatement = Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>();
		}

		// Applications can use a sequence by name. The old table's sequences hold the default names until it is dropped, so the replacement's sequences
		// take other names and then the names of the sequences they replace.
		auto fSequenceNameSql = [](NStr::CStr const &_TableReference, NStr::CStr const &_ColumnName)
			{
				NStr::CStr Sql;
				{
					NStr::CStr::CAppender Appender(Sql);
					// pg_get_serial_sequence fails for a column that doesn't exist.
					Appender += "SELECT Namespace_.nspname::text, Sequence_.relname::text, (Sequence_.relnamespace = (SELECT relnamespace FROM pg_class WHERE oid = ";
					Appender += _TableReference;
					Appender += "::regclass))::text FROM pg_class AS Sequence_ "
						"JOIN pg_namespace AS Namespace_ ON Namespace_.oid = Sequence_.relnamespace WHERE Sequence_.oid = (SELECT pg_get_serial_sequence("
					;
					Appender += _TableReference;
					Appender += ", Column_.attname::text)::regclass FROM pg_attribute AS Column_ WHERE Column_.attnum > 0 AND NOT Column_.attisdropped AND Column_.attrelid = ";
					Appender += _TableReference;
					Appender += "::regclass AND Column_.attname = ";
					fg_PostgresAppendStringLiteral(Appender, _ColumnName);
					Appender += ")";
				}

				return Sql;
			}
		;

		NContainer::TCMap<NStr::CStr, CPostgresDataRow> SequenceNamesByColumn;
		for (auto const &Column : _Table.m_Columns)
		{
			if (!fg_IsSet(Column.m_Flags, ESqlColumnFlag::mc_AutoIncrement))
				continue;

			auto Result = co_await _Client(&CPostgresClientActor::f_Execute, fSequenceNameSql(TableLiteral, Column.f_Name()));
			if (Result.m_Rows.f_GetLen() != 1)
				continue;

			NStr::CStr const &OldSchema = Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>();
			NStr::CStr const &OldName = Result.m_Rows[0].m_Values[1].f_GetAsType<NStr::CStr>();
			if (Result.m_Rows[0].m_Values[2].f_GetAsType<NStr::CStr>() != "true")
			{
				co_return DMibErrorDatabaseInstance
					(
						NStr::CStr::CFormat("PostgreSQL table '{}' fills column '{}' from sequence '{}.{}' of another schema, which the rebuild can't keep")
						<< _Table.f_Name()
						<< Column.f_Name()
						<< OldSchema
						<< OldName
					)
				;
			}

			// The lock that the rebuild took on the old sequence blocks nextval of other sessions until the schema application ends, so none allocates from
			// it after the replacement's sequence takes its last value.
			SequenceNamesByColumn[Column.f_Name()] = Result.m_Rows[0];
		}

		// Applications can use a NOT NULL constraint by name. The replacement's constraints get default names that the old table doesn't hold, and raw SQL
		// or a rename of the table can have given the old constraints other names, so after the copy the replacement's constraints take the names of the
		// constraints they replace.
		NContainer::TCMap<NStr::CStr, NStr::CStr> NotNullNamesByColumn;
		{
			auto Result = co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresNotNullConstraintNamesSql(TableLiteral));
			for (auto const &Row : Result.m_Rows)
				NotNullNamesByColumn[Row.m_Values[0].f_GetAsType<NStr::CStr>()] = Row.m_Values[1].f_GetAsType<NStr::CStr>();
		}

		NStr::CStr RenameSql;
		{
			NStr::CStr::CAppender Appender(RenameSql);
			Appender += "ALTER TABLE ";
			fg_PostgresAppendQuotedIdentifier(Appender, _Table.f_Name());
			Appender += " RENAME TO ";
			fg_PostgresAppendQuotedIdentifier(Appender, OldTableName);
		}

		co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(RenameSql));

		co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresRenameRebuildConstraintsSql(OldTableName));

		// A referenced table may be missing until the additive pass. A declared PRIMARY KEY or UNIQUE constraint named like a standalone index of the old
		// table fails here, which rolls the schema application back; a table made outside the schema renames or drops such an index first.
		co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresCreateTable(_Table, false, false));

		co_await fg_PostgresCheckRebuildKeepsUntrackedObjects
			(
				_Client
				, _Table
				, OldTableName
				, fg_Move(_PlannedTable)
				, fg_Move(_PlannedSchema)
				, fg_Move(_TargetSchema)
				, fg_Move(_LaterOperations)
				, fg_Move(UntrackedObjects)
			)
		;

		NContainer::TCVector<NStr::CStr const *> ExistingColumns;
		for (auto const &Column : _Table.m_Columns)
		{
			// The database recomputes generated columns and rejects them in the copy's INSERT list.
			if (fg_PostgresColumnIsGenerated(Column))
				continue;

			if (co_await fg_PostgresHasColumn(_Client, OldTableName, Column.f_Name()))
				ExistingColumns.f_InsertLast(&Column.f_Name());
		}

		// A column of _KeptColumns keeps its live type and collation, and the values of a generated one, so that the migration's operations can read it
		// until they drop it.
		for (auto const &KeptColumn : _KeptColumns)
		{
			NContainer::TCVector<CPostgresValue> Values;
			Values.f_InsertLast(_Table.f_Name());
			Values.f_InsertLast(OldTableName);
			Values.f_InsertLast(KeptColumn);
			auto Result = co_await _Client
				(
					&CPostgresClientActor::f_ExecuteWithParameters
					, NStr::CStr
					(
						"SELECT format('ALTER TABLE %I ADD COLUMN %I %s', $1::text, Column_.attname, format_type(Column_.atttypid, Column_.atttypmod)) "
						"|| CASE WHEN Column_.attcollation <> 0 THEN ' COLLATE ' || Column_.attcollation::regcollation::text ELSE '' END FROM pg_attribute AS Column_ "
						"WHERE Column_.attrelid = to_regclass(quote_ident($2)) AND Column_.attname = $3 AND Column_.attnum > 0 AND NOT Column_.attisdropped"
					)
					, fg_Move(Values)
				)
			;
			if (Result.m_Rows.f_GetLen() != 1)
				continue;

			co_await _Client(&CPostgresClientActor::f_Execute, Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>());
			ExistingColumns.f_InsertLast(&KeptColumn);
		}

		co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresRebuildCopyRowsSql(_Table, OldTableName, ExistingColumns));

		if (!NotNullNamesByColumn.f_IsEmpty())
		{
			struct CNotNullRename
			{
				NStr::CStr m_Name;
				NStr::CStr m_LiveName;
			};

			NContainer::TCVector<CNotNullRename> NotNullRenames;
			{
				auto Result = co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresNotNullConstraintNamesSql(TableLiteral));
				for (auto const &Row : Result.m_Rows)
				{
					NStr::CStr const &Name = Row.m_Values[1].f_GetAsType<NStr::CStr>();
					auto *pLiveName = NotNullNamesByColumn.f_FindEqual(Row.m_Values[0].f_GetAsType<NStr::CStr>());
					if (pLiveName && *pLiveName != Name)
						NotNullRenames.f_InsertLast(CNotNullRename{.m_Name = Name, .m_LiveName = *pLiveName});
				}
			}

			// A live name can be the name that the replacement gave another of its NOT NULL constraints, so they take temporary names first. A live name
			// that another kind of constraint of the replacement has fails the rename, which rolls the schema application back.
			for (umint iRename = 0; iRename < NotNullRenames.f_GetLen(); ++iRename)
			{
				NStr::CStr TemporaryName = NStr::CStr::CFormat("__mib_rebuild_not_null_{}") << iRename;
				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresRenameConstraintSql(_Table, NotNullRenames[iRename].m_Name, TemporaryName));
				NotNullRenames[iRename].m_Name = fg_Move(TemporaryName);
			}

			for (auto const &Rename : NotNullRenames)
				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresRenameConstraintSql(_Table, Rename.m_Name, Rename.m_LiveName));
		}

		// Explicit IDs do not advance owned sequences. Realign the sequences so later default inserts cannot reuse copied IDs.
		for (auto const &Column : _Table.m_Columns)
		{
			if (!fg_IsSet(Column.m_Flags, ESqlColumnFlag::mc_AutoIncrement))
				continue;

			bool bShared = fg_PostgresRebuildColumnIsShared(ExistingColumns, Column.f_Name());
			co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresResetSerialSequenceSql(_Table.f_Name(), Column.f_Name(), bShared ? &OldTableName : nullptr));
		}

		// fg_PostgresCheckRebuildCatalogEntries refuses a view that reads the table, which would follow the renamed table and block this drop. A view over a
		// table that a schema application rebuilds or adopts is dropped before f_ApplySchema and created again after it.
		co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresDropTable(OldTableName));

		for (auto iSequenceName = SequenceNamesByColumn.f_GetIterator(); iSequenceName; ++iSequenceName)
		{
			auto Result = co_await _Client(&CPostgresClientActor::f_Execute, fSequenceNameSql(TableLiteral, iSequenceName.f_GetKey()));
			if (Result.m_Rows.f_GetLen() != 1)
				continue;

			NStr::CStr const &OldName = iSequenceName->m_Values[1].f_GetAsType<NStr::CStr>();
			NStr::CStr const &NewSchema = Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>();
			NStr::CStr const &NewName = Result.m_Rows[0].m_Values[1].f_GetAsType<NStr::CStr>();
			if (NewName == OldName)
				continue;

			NStr::CStr SequenceRenameSql;
			{
				NStr::CStr::CAppender Appender(SequenceRenameSql);
				Appender += "ALTER SEQUENCE ";
				fg_PostgresAppendQuotedIdentifier(Appender, NewSchema);
				Appender += ".";
				fg_PostgresAppendQuotedIdentifier(Appender, NewName);
				Appender += " RENAME TO ";
				fg_PostgresAppendQuotedIdentifier(Appender, OldName);
			}
			co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(SequenceRenameSql));
		}

		// A child foreign key can depend on a unique index, so restore indexes before the keys.
		for (auto const &Index : _Table.m_Indexes)
			co_await fg_PostgresEnsureIndex(_Client, _Table, Index, false);

		for (auto const &RestoreStatement : RestoreStatements)
			co_await _Client(&CPostgresClientActor::f_Execute, RestoreStatement);

		// Set the owner before restoring grants. Changing it remaps the current owner's ACL entries to the new owner, which could absorb grants to the migration role.
		if (!OwnerStatement.f_IsEmpty())
			co_await _Client(&CPostgresClientActor::f_Execute, OwnerStatement);

		co_await fg_PostgresExecuteGeneratedStatements
			(
				_Client
				, NStr::CStr::CFormat
				(
					"SELECT DISTINCT format('REVOKE ALL ON TABLE %I FROM %s', Table_.relname, {}) FROM pg_class AS Table_ "
					"CROSS JOIN LATERAL aclexplode(COALESCE(Table_.relacl, acldefault('r', Table_.relowner))) AS Grant_ WHERE Table_.oid = {}::regclass"
				)
				<< gc_pPostgresGranteeSql
				<< TableLiteral
			)
		;
		for (auto const &PrivilegeStatement : PrivilegeStatements)
			co_await _Client(&CPostgresClientActor::f_Execute, PrivilegeStatement);

		for (auto iSequenceGrants = SequenceGrantsByColumn.f_GetIterator(); iSequenceGrants; ++iSequenceGrants)
		{
			NStr::CStr SequenceNameSql;
			{
				NStr::CStr::CAppender Appender(SequenceNameSql);
				Appender += NStr::CStr::CFormat("SELECT pg_get_serial_sequence({}, ") << TableLiteral;
				fg_PostgresAppendStringLiteral(Appender, iSequenceGrants.f_GetKey());
				Appender += ")";
			}

			auto SequenceName = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(SequenceNameSql));
			if (SequenceName.m_Rows.f_GetLen() != 1 || SequenceName.m_Rows[0].m_Values[0].f_GetTypeID() == EPostgresValueType::mc_Null)
				continue;

			NStr::CStr Sequence = SequenceName.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>();
			NStr::CStr SequenceLiteral;
			{
				NStr::CStr::CAppender Appender(SequenceLiteral);
				fg_PostgresAppendStringLiteral(Appender, Sequence);
			}

			co_await fg_PostgresExecuteGeneratedStatements
				(
					_Client
					, NStr::CStr::CFormat
					(
						"SELECT DISTINCT format('REVOKE ALL ON SEQUENCE %s FROM %s', Sequence_.oid::regclass, {}) FROM pg_class AS Sequence_ "
						"CROSS JOIN LATERAL aclexplode(COALESCE(Sequence_.relacl, acldefault('s', Sequence_.relowner))) AS Grant_ WHERE Sequence_.oid = {}::regclass"
					)
					<< gc_pPostgresGranteeSql
					<< SequenceLiteral
				)
			;

			for (auto const &Grant : *iSequenceGrants)
				co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr::CFormat("GRANT {} ON SEQUENCE {} TO {}") << Grant.m_Privilege << Sequence << Grant.m_GranteeSql);
		}

		co_return fg_Move(ChildForeignKeys);
	}

	// Replay captured child foreign keys only for surviving tables. If the target declares a constraint under the same name, the additive pass installs that definition.
	auto fg_PostgresRestoreChildForeignKeys
		(
			NConcurrency::TCActor<CPostgresClientActor> _Client
			, NContainer::TCVector<CPostgresChildForeignKey> _ChildForeignKeys
			, NStorage::TCOptional<CSqlSchemaVersionDescription> _TargetSchema
		)
		-> NConcurrency::TCFuture<void>
	{
		NStr::CStr CurrentSchema;
		if (_TargetSchema && !_ChildForeignKeys.f_IsEmpty())
		{
			auto Result = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT current_schema()::text"));
			if (Result.m_Rows.f_GetLen() == 1 && Result.m_Rows[0].m_Values[0].f_GetTypeID() != EPostgresValueType::mc_Null)
				CurrentSchema = Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>();
		}

		for (auto const &ChildForeignKey : _ChildForeignKeys)
		{
			bool bDeclared = ChildForeignKey.m_bCreatedByDeclaration;
			if (!bDeclared && _TargetSchema && ChildForeignKey.m_ChildSchema == CurrentSchema)
				bDeclared = fg_PostgresSchemaDeclaresConstraint(*_TargetSchema, ChildForeignKey.m_ChildTable, ChildForeignKey.m_Name);

			if (auto pException = fg_PostgresDetachedKeyValuesChangedError(ChildForeignKey, bDeclared))
				co_return fg_Move(pException);

			if (bDeclared)
				continue;

			NContainer::TCVector<CPostgresValue> Values;
			Values.f_InsertLast(ChildForeignKey.m_ChildSchema);
			Values.f_InsertLast(ChildForeignKey.m_ChildTable);
			if (!co_await fg_PostgresHasRows(_Client, NStr::CStr("SELECT 1 WHERE to_regclass(quote_ident($1) || '.' || quote_ident($2)) IS NOT NULL"), fg_Move(Values)))
				continue;

			NStr::CStr AddSql;
			{
				NStr::CStr::CAppender Appender(AddSql);
				Appender += "ALTER TABLE ";
				fg_PostgresAppendQuotedIdentifier(Appender, ChildForeignKey.m_ChildSchema);
				Appender += ".";
				fg_PostgresAppendQuotedIdentifier(Appender, ChildForeignKey.m_ChildTable);
				Appender += " ADD CONSTRAINT ";
				fg_PostgresAppendQuotedIdentifier(Appender, ChildForeignKey.m_Name);
				Appender += " ";
				Appender += ChildForeignKey.m_Definition;
			}

			co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(AddSql));

			if (!ChildForeignKey.m_Comment)
				continue;

			NStr::CStr CommentSql;
			{
				NStr::CStr::CAppender Appender(CommentSql);
				Appender += "COMMENT ON CONSTRAINT ";
				fg_PostgresAppendQuotedIdentifier(Appender, ChildForeignKey.m_Name);
				Appender += " ON ";
				fg_PostgresAppendQuotedIdentifier(Appender, ChildForeignKey.m_ChildSchema);
				Appender += ".";
				fg_PostgresAppendQuotedIdentifier(Appender, ChildForeignKey.m_ChildTable);
				Appender += " IS ";
				fg_PostgresAppendStringLiteral(Appender, *ChildForeignKey.m_Comment);
			}

			co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(CommentSql));
		}

		co_return {};
	}

	// A captured child key follows later column renames. An empty _NewName means the column and its key were dropped.
	auto fg_PostgresUpdateDeferredForeignKeys
		(
			NConcurrency::TCActor<CPostgresClientActor> _Client
			, NStorage::TCSharedPointer<NContainer::TCVector<CPostgresChildForeignKey>> _pChildForeignKeys
			, NStr::CStr _TableName
			, NStr::CStr _OldName
			, NStr::CStr _NewName
		)
		-> NConcurrency::TCFuture<void>
	{
		if (_pChildForeignKeys->f_IsEmpty())
			co_return {};

		auto Result = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT current_schema()::text"));
		NStr::CStr CurrentSchema = Result.m_Rows.f_GetLen() == 1 ? Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() : NStr::CStr();

		for (umint iForeignKey = _pChildForeignKeys->f_GetLen(); iForeignKey-- > 0;)
		{
			auto &ChildForeignKey = (*_pChildForeignKeys)[iForeignKey];

			// Only a key that the child's declarations create can have a parent whose columns a later operation renames, since a rename after the rebuild
			// of its table is refused. The referenced columns tell which backfills change the values that the key references.
			if (!_NewName.f_IsEmpty() && ChildForeignKey.m_ParentTable == _TableName)
			{
				for (auto &ReferencedColumn : ChildForeignKey.m_ReferencedColumns)
				{
					if (ReferencedColumn == _OldName)
						ReferencedColumn = _NewName;
				}
			}

			if (ChildForeignKey.m_ChildSchema != CurrentSchema || ChildForeignKey.m_ChildTable != _TableName)
				continue;

			// The ON DELETE action can name only a subset of the FOREIGN KEY columns, so checking the first list suffices for a drop.
			if (_NewName.f_IsEmpty())
			{
				aint iReferences = NPrivate::fg_PostgresForeignKeyFindReferences(ChildForeignKey.m_Definition);
				if (iReferences >= 0 && NPrivate::fg_SqlTextMentionsPostgresColumn(ChildForeignKey.m_Definition.f_Left(umint(iReferences)), _OldName))
					_pChildForeignKeys->f_Remove(iForeignKey);
			}
			else
				ChildForeignKey.m_Definition = NPrivate::fg_PostgresForeignKeyRenameColumn(ChildForeignKey.m_Definition, _OldName, _NewName);
		}

		co_return {};
	}

	auto fg_PostgresForgetDeferredForeignKeys
		(
			NConcurrency::TCActor<CPostgresClientActor> _Client
			, NStorage::TCSharedPointer<NContainer::TCVector<CPostgresChildForeignKey>> _pChildForeignKeys
			, NStr::CStr _ChildTable
		)
		-> NConcurrency::TCFuture<void>
	{
		if (_pChildForeignKeys->f_IsEmpty())
			co_return {};

		auto Result = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT current_schema()::text"));
		NStr::CStr CurrentSchema = Result.m_Rows.f_GetLen() == 1 ? Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() : NStr::CStr();
		for (umint iForeignKey = _pChildForeignKeys->f_GetLen(); iForeignKey-- > 0;)
		{
			auto const &ChildForeignKey = (*_pChildForeignKeys)[iForeignKey];
			if (ChildForeignKey.m_ChildSchema == CurrentSchema && ChildForeignKey.m_ChildTable == _ChildTable)
				_pChildForeignKeys->f_Remove(iForeignKey);
		}

		co_return {};
	}

	// A rebuild would discard data in live columns absent from the replacement. _RemovableColumns permits dropping columns tracked just before the rebuild
	// and columns the migration explicitly drops.
	auto fg_PostgresCheckNoUndeclaredColumns(NConcurrency::TCActor<CPostgresClientActor> _Client, CSqlTableDescription _Table, NContainer::TCVector<NStr::CStr> _RemovableColumns)
		-> NConcurrency::TCFuture<void>
	{
		using namespace NStr;

		// The lock lasts until the schema transaction ends, so another session cannot add a column between this check and the rebuild that would drop it.
		NStr::CStr LockSql;
		{
			NStr::CStr::CAppender Appender(LockSql);
			Appender += "LOCK TABLE ";
			fg_PostgresAppendQuotedIdentifier(Appender, _Table.f_Name());
			Appender += " IN ACCESS EXCLUSIVE MODE";
		}
		co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(LockSql));

		NContainer::TCVector<CPostgresValue> Values;
		Values.f_InsertLast(_Table.f_Name());
		auto Result = co_await _Client
			(
				&CPostgresClientActor::f_ExecuteWithParameters
				, NStr::CStr("SELECT column_name::text FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1")
				, fg_Move(Values)
			)
		;

		for (auto const &Row : Result.m_Rows)
		{
			NStr::CStr LiveColumn = Row.m_Values[0].f_GetAsType<NStr::CStr>();
			bool bDeclared = false;
			for (auto const &Column : _Table.m_Columns)
			{
				if (Column.f_Name() == LiveColumn)
				{
					bDeclared = true;
					break;
				}
			}

			for (auto const &RemovableColumn : _RemovableColumns)
				bDeclared = bDeclared || RemovableColumn == LiveColumn;

			if (!bDeclared)
			{
				co_return DMibErrorDatabaseInstance
					(
						"PostgreSQL table '{}' has column '{}' that the schema does not declare; rebuilding the table would drop it"_f << _Table.f_Name() << LiveColumn
					)
				;
			}
		}

		co_return {};
	}

	// _RebuildTable defines the replacement. _RemovableColumns allows additional columns to be discarded, and _RemovedIndexes lists indexes to omit.
	// _AddedIndexes lists the replacement's indexes that the planned table doesn't declare. _PlannedTable describes the rebuilt table immediately before
	// the operation, _PlannedSchema all tables, and _TargetSchema is the schema version that the migration upgrades to. _LaterOperations are the
	// migration's operations after _Operation.
	auto fg_PostgresApplyMigrationOperation
		(
			NConcurrency::TCActor<CPostgresClientActor> _Client
			, CSqlSchemaMigrationOperationDescription _Operation
			, NStorage::TCSharedPointer<NContainer::TCVector<CPostgresChildForeignKey>> _pChildForeignKeys
			, NStorage::TCOptional<CSqlTableDescription> _RebuildTable
			, NContainer::TCVector<NStr::CStr> _RemovableColumns
			, NContainer::TCVector<NStr::CStr> _RemovedIndexes
			, NContainer::TCVector<NStr::CStr> _AddedIndexes
			, NStorage::TCOptional<CSqlTableDescription> _PlannedTable
			, CSqlSchemaVersionDescription _PlannedSchema
			, CSqlSchemaVersionDescription _TargetSchema
			, NContainer::TCVector<CSqlSchemaMigrationOperationDescription> _LaterOperations
		)
		-> NConcurrency::TCFuture<void>
	{
		switch (_Operation.m_Type)
		{
		case ESqlSchemaMigrationOperationType::mc_RenameTable:
			if (co_await fg_PostgresHasTable(_Client, *_Operation.m_pOldName))
			{
				if (co_await fg_PostgresHasTable(_Client, *_Operation.m_pNewName))
				{
					co_return DMibErrorDatabaseInstance
						(
							NStr::CStr::CFormat("Cannot rename PostgreSQL table '{}' to '{}': both tables exist") << *_Operation.m_pOldName << *_Operation.m_pNewName
						)
					;
				}

				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresRenameTable(_Operation));

				// Captured child keys must follow later table renames so replay finds the child, and references the renamed parent rather than a table
				// that a later rename gives the parent's old name.
				if (!_pChildForeignKeys->f_IsEmpty())
				{
					auto Result = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT current_schema()::text"));
					NStr::CStr CurrentSchema = Result.m_Rows.f_GetLen() == 1 ? Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() : NStr::CStr();
					for (auto &ChildForeignKey : *_pChildForeignKeys)
					{
						if (ChildForeignKey.m_ChildSchema == CurrentSchema && ChildForeignKey.m_ChildTable == *_Operation.m_pOldName)
							ChildForeignKey.m_ChildTable = *_Operation.m_pNewName;

						if (ChildForeignKey.m_ParentTable == *_Operation.m_pOldName)
						{
							ChildForeignKey.m_ParentTable = *_Operation.m_pNewName;
							ChildForeignKey.m_Definition = NPrivate::fg_PostgresForeignKeyRenameReferencedTable(ChildForeignKey.m_Definition, *_Operation.m_pNewName);
						}
					}
				}
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_RenameColumn:
			if (co_await fg_PostgresHasColumn(_Client, *_Operation.m_pTableName, *_Operation.m_pOldName))
			{
				if (co_await fg_PostgresHasColumn(_Client, *_Operation.m_pTableName, *_Operation.m_pNewName))
				{
					co_return DMibErrorDatabaseInstance
						(
							NStr::CStr::CFormat("Cannot rename PostgreSQL column '{}.{}' to '{}': both columns exist")
							<< *_Operation.m_pTableName
							<< *_Operation.m_pOldName
							<< *_Operation.m_pNewName
						)
					;
				}

				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresRenameColumn(_Operation));
				co_await fg_PostgresUpdateDeferredForeignKeys(_Client, _pChildForeignKeys, *_Operation.m_pTableName, *_Operation.m_pOldName, *_Operation.m_pNewName);
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_RebuildTable:
			{
				if (!_RebuildTable)
					co_return DMibErrorDatabaseInstance(NStr::CStr::CFormat("Cannot rebuild PostgreSQL table that is not present in target schema: {}") << *_Operation.m_pTableName);

				CSqlTableDescription const *pTable = &*_RebuildTable;

				// A rebuild of the table's parent earlier in the migration dropped these keys to restore them after the operations. The rebuild replaces
				// the table's keys with the declared ones, so each key must be one that the target declares under its name, which the parent's rebuild
				// checked, one that the previous version declares and the target leaves out, or for an adopted table one that the target declares
				// under another name.
				NContainer::TCVector<NStr::CStr> DetachedForeignKeys;
				if (!_pChildForeignKeys->f_IsEmpty())
				{
					auto Result = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT current_schema()::text"));
					NStr::CStr CurrentSchema = Result.m_Rows.f_GetLen() == 1 ? Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() : NStr::CStr();
					for (auto const &ChildForeignKey : *_pChildForeignKeys)
					{
						if (ChildForeignKey.m_ChildSchema != CurrentSchema || ChildForeignKey.m_ChildTable != pTable->f_Name() || ChildForeignKey.m_bCreatedByDeclaration)
							continue;

						DetachedForeignKeys.f_InsertLast(ChildForeignKey.m_Name);

						// The target declares the key under the name that the later operations give the table, which the parent's rebuild checked too.
						NStr::CStr FinalChildTable = fg_PostgresTableNameAfterOperations(_LaterOperations, ChildForeignKey.m_ChildTable);
						if (!FinalChildTable.f_IsEmpty() && fg_PostgresSchemaDeclaresConstraint(_TargetSchema, FinalChildTable, ChildForeignKey.m_Name))
							continue;

						bool bDeclared = false;
						if (_PlannedTable)
						{
							auto pDeclared = fg_PostgresFindConstraint(&*_PlannedTable, ChildForeignKey.m_Name);
							bDeclared
								= pDeclared
								&& pDeclared->m_Type == ESqlConstraintType::mc_ForeignKey
								&& pDeclared->f_ReferencedTable() == ChildForeignKey.m_ParentTable
								&& co_await fg_PostgresForeignKeyMatchesDeclaration(_Client, *pDeclared, ChildForeignKey.m_Definition)
							;
						}
						else if (!ChildForeignKey.m_Comment)
						{
							for (auto const &Constraint : pTable->m_Constraints)
							{
								if (bDeclared || Constraint.m_Type != ESqlConstraintType::mc_ForeignKey || Constraint.f_ReferencedTable() != ChildForeignKey.m_ParentTable)
									continue;

								bDeclared = co_await fg_PostgresForeignKeyMatchesDeclaration(_Client, Constraint, ChildForeignKey.m_Definition);
							}
						}

						if (bDeclared)
							continue;

						co_return DMibErrorDatabaseInstance
							(
								NStr::CStr::CFormat
								(
									"PostgreSQL table '{}' has foreign key '{}' ({}) that the schema does not declare; the migration rebuilds the table after rebuilding "
									"the table it references, which would drop the key"
								)
								<< pTable->f_Name()
								<< ChildForeignKey.m_Name
								<< ChildForeignKey.m_Definition
							)
						;
					}

					// The target definition replaces this table's foreign keys. Replaying a captured key on it could restore a removed constraint, so the
					// key stays captured only to check the backfills of the values it references until the additive pass creates the declared keys.
					for (auto &ChildForeignKey : *_pChildForeignKeys)
					{
						if (ChildForeignKey.m_ChildSchema == CurrentSchema && ChildForeignKey.m_ChildTable == pTable->f_Name())
							ChildForeignKey.m_bCreatedByDeclaration = true;
					}
				}

				// The rebuild creates the table without its foreign keys, which the additive pass creates from the declarations, so the backfills of the
				// values that they reference until then are checked like those of a key that a rebuild of its parent detached. A key that the target leaves
				// out is checked too.
				NContainer::TCVector<CPostgresChildForeignKey> OwnForeignKeys;
				if (co_await fg_PostgresHasTable(_Client, pTable->f_Name()))
				{
					co_await fg_PostgresCheckNoUndeclaredColumns(_Client, *pTable, fg_Move(_RemovableColumns));

					{
						NStr::CStr OwnForeignKeysSql;
						{
							NStr::CStr::CAppender Appender(OwnForeignKeysSql);
							Appender +=
								"SELECT nsp.nspname::text, rel.relname::text, con.conname::text, pg_get_constraintdef(con.oid), "
								"ARRAY(SELECT att.attname::text FROM unnest(con.confkey) WITH ORDINALITY AS key(attnum, ord) "
								"JOIN pg_attribute att ON att.attrelid = con.confrelid AND att.attnum = key.attnum ORDER BY key.ord), Parent_.relname::text "
								"FROM pg_constraint con JOIN pg_class rel ON rel.oid = con.conrelid JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace "
								"JOIN pg_class AS Parent_ ON Parent_.oid = con.confrelid "
								"WHERE con.contype = 'f' AND con.conparentid = 0 AND con.confupdtype <> 'a' AND Parent_.relnamespace = rel.relnamespace "
								"AND con.conrelid = quote_ident("
							;
							fg_PostgresAppendStringLiteral(Appender, pTable->f_Name());
							Appender += ")::regclass ORDER BY con.oid";
						}

						auto Result = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(OwnForeignKeysSql));
						for (auto const &Row : Result.m_Rows)
						{
							CPostgresChildForeignKey OwnForeignKey;
							OwnForeignKey.m_ChildSchema = Row.m_Values[0].f_GetAsType<NStr::CStr>();
							OwnForeignKey.m_ChildTable = Row.m_Values[1].f_GetAsType<NStr::CStr>();
							OwnForeignKey.m_Name = Row.m_Values[2].f_GetAsType<NStr::CStr>();
							OwnForeignKey.m_Definition = Row.m_Values[3].f_GetAsType<NStr::CStr>();
							OwnForeignKey.m_ReferencedColumns = fg_PostgresArrayValues(Row.m_Values[4].f_GetAsType<TCPostgresArray<NStr::CStr>>());
							OwnForeignKey.m_ParentTable = Row.m_Values[5].f_GetAsType<NStr::CStr>();
							OwnForeignKey.m_bUpdateActs = true;
							OwnForeignKey.m_bCreatedByDeclaration = true;
							OwnForeignKeys.f_InsertLast(fg_Move(OwnForeignKey));
						}
					}

					// A live table that the previous version doesn't declare is adopted by the rebuild.
					if (!_PlannedTable)
						co_await fg_PostgresCheckNoUndeclaredConstraints(_Client, *pTable);

					// The rebuild leaves out a live index that a declared index replaces by name. A unique index that the planned table doesn't declare is
					// a rule the schema doesn't own, so the replacement must keep enforcing it.
					for (auto const &Index : pTable->m_Indexes)
					{
						bool bAdded = false;
						for (auto const &AddedIndex : _AddedIndexes)
							bAdded = bAdded || AddedIndex == Index.f_Name();

						if (bAdded && co_await fg_PostgresLiveIndexOfDeclaration(_Client, *pTable, Index) == EPostgresLiveIndex::mc_Unique)
							co_return fg_PostgresUntrackedUniqueIndexReplacedError(*pTable, Index);
					}
				}

				// A column that the previous version leaves out stays on disk, so an operation between the rebuild and a later drop of the column in the
				// migration can still read it. _RemovableColumns lists the same later drops.
				NContainer::TCVector<NStr::CStr> KeptColumns;
				for (auto const &DroppedColumn : fg_PostgresColumnsDroppedByOperations(_LaterOperations, pTable->f_Name()))
				{
					bool bDescribed = false;
					for (auto const &Column : pTable->m_Columns)
						bDescribed = bDescribed || Column.f_Name() == DroppedColumn;
					for (auto const &KeptColumn : KeptColumns)
						bDescribed = bDescribed || KeptColumn == DroppedColumn;

					if (!bDescribed)
						KeptColumns.f_InsertLast(DroppedColumn);
				}

				auto ChildForeignKeys = co_await fg_PostgresRebuildTable
					(
						_Client
						, *pTable
						, fg_Move(_RemovedIndexes)
						, fg_Move(_PlannedTable)
						, fg_Move(_PlannedSchema)
						, fg_Move(_TargetSchema)
						, fg_Move(DetachedForeignKeys)
						, fg_Move(_LaterOperations)
						, fg_Move(KeptColumns)
					)
				;
				for (auto &ChildForeignKey : ChildForeignKeys)
					_pChildForeignKeys->f_InsertLast(fg_Move(ChildForeignKey));
				for (auto &OwnForeignKey : OwnForeignKeys)
					_pChildForeignKeys->f_InsertLast(fg_Move(OwnForeignKey));

				break;
			}
		case ESqlSchemaMigrationOperationType::mc_DropTable:
			if (co_await fg_PostgresHasTable(_Client, *_Operation.m_pTableName))
			{
				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresDropTable(*_Operation.m_pTableName));

				// A captured key of the dropped child would otherwise be replayed on a table that later takes its name.
				co_await fg_PostgresForgetDeferredForeignKeys(_Client, _pChildForeignKeys, *_Operation.m_pTableName);

				// A key that a rebuild of the dropped table captured would be replayed on a table that later takes its name, and bind its rows to other
				// records. Only a key that the target declares on the child is created from that declaration instead, and a later operation that drops or
				// rebuilds the child removes or checks the key.
				if (!_pChildForeignKeys->f_IsEmpty())
				{
					auto Result = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT current_schema()::text"));
					NStr::CStr CurrentSchema = Result.m_Rows.f_GetLen() == 1 ? Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() : NStr::CStr();
					for (auto const &ChildForeignKey : *_pChildForeignKeys)
					{
						if (ChildForeignKey.m_ParentTable != *_Operation.m_pTableName || ChildForeignKey.m_bCreatedByDeclaration)
							continue;

						if (ChildForeignKey.m_ChildSchema == CurrentSchema)
						{
							NStr::CStr FinalChildTable = fg_PostgresTableNameAfterOperations(_LaterOperations, ChildForeignKey.m_ChildTable);
							if
							(
								FinalChildTable.f_IsEmpty()
								|| fg_PostgresSchemaDeclaresConstraint(_TargetSchema, FinalChildTable, ChildForeignKey.m_Name)
								|| fg_PostgresOperationsRebuildTable(_LaterOperations, ChildForeignKey.m_ChildTable)
							)
							{
								continue;
							}
						}

						co_return DMibErrorDatabaseInstance
							(
								NStr::CStr::CFormat
								(
									"PostgreSQL table '{}.{}' has foreign key '{}' ({}) to table '{}', which the migration rebuilds and then drops, and the schema does not "
									"declare the key; drop or change the foreign key before applying the schema"
								)
								<< ChildForeignKey.m_ChildSchema
								<< ChildForeignKey.m_ChildTable
								<< ChildForeignKey.m_Name
								<< ChildForeignKey.m_Definition
								<< *_Operation.m_pTableName
							)
						;
					}
				}
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_DropColumn:
			if (co_await fg_PostgresHasColumn(_Client, *_Operation.m_pTableName, *_Operation.m_pOldName))
			{
				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresDropColumn(_Operation));
				co_await fg_PostgresUpdateDeferredForeignKeys(_Client, _pChildForeignKeys, *_Operation.m_pTableName, *_Operation.m_pOldName, NStr::CStr());
			}

			break;
		case ESqlSchemaMigrationOperationType::mc_UpdateColumnSql:
			if (co_await fg_PostgresHasTable(_Client, *_Operation.m_pTableName))
			{
				// The additive pass runs after migration operations, so a backfill can use only a column that already exists.
				if (!co_await fg_PostgresHasColumn(_Client, *_Operation.m_pTableName, *_Operation.m_pNewName))
				{
					co_return DMibErrorDatabaseInstance
						(
							NStr::CStr::CFormat("Cannot update column '{}.{}' before it exists; add the column in an earlier schema version")
							<< *_Operation.m_pTableName
							<< *_Operation.m_pNewName
						)
					;
				}

				// A key that a rebuild detached doesn't act on the backfill, so fg_PostgresDetachedKeyValuesChangedError checks the key when it exists again.
				// The backfill also changes the stored generated columns computed from the column, which PostgreSQL records as dependencies of the generated
				// column or of its default.
				if (!_pChildForeignKeys->f_IsEmpty())
				{
					auto Result = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT current_schema()::text"));
					NStr::CStr CurrentSchema = Result.m_Rows.f_GetLen() == 1 ? Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>() : NStr::CStr();

					NContainer::TCVector<NStr::CStr> ChangedColumns;
					ChangedColumns.f_InsertLast(*_Operation.m_pNewName);
					{
						NStr::CStr GeneratedSql;
						{
							NStr::CStr::CAppender Appender(GeneratedSql);
							Appender += "SELECT DISTINCT Column_.attname::text FROM pg_attribute AS Column_ "
								"LEFT JOIN pg_attrdef AS Default_ ON Default_.adrelid = Column_.attrelid AND Default_.adnum = Column_.attnum "
								"JOIN pg_depend AS Depend_ ON Depend_.refclassid = 'pg_class'::regclass AND Depend_.refobjid = Column_.attrelid "
								"AND ((Depend_.classid = 'pg_attrdef'::regclass AND Depend_.objid = Default_.oid) OR (Depend_.classid = 'pg_class'::regclass "
								"AND Depend_.objid = Column_.attrelid AND Depend_.objsubid = Column_.attnum)) "
								"JOIN pg_attribute AS Used_ ON Used_.attrelid = Depend_.refobjid AND Used_.attnum = Depend_.refobjsubid "
								"WHERE Column_.attgenerated <> '' AND Column_.attnum > 0 AND NOT Column_.attisdropped AND Used_.attnum <> Column_.attnum AND Column_.attrelid = "
							;
							Appender += fg_PostgresTableReference(*_Operation.m_pTableName);
							Appender += "::regclass AND Used_.attname = ";
							fg_PostgresAppendStringLiteral(Appender, *_Operation.m_pNewName);
						}

						auto GeneratedResult = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(GeneratedSql));
						for (auto const &Row : GeneratedResult.m_Rows)
							ChangedColumns.f_InsertLast(Row.m_Values[0].f_GetAsType<NStr::CStr>());
					}

					for (auto &ChildForeignKey : *_pChildForeignKeys)
					{
						if (ChildForeignKey.m_bUpdateActs && ChildForeignKey.m_ParentTable == *_Operation.m_pTableName)
						{
							for (auto const &ReferencedColumn : ChildForeignKey.m_ReferencedColumns)
								ChildForeignKey.m_bReferencedValuesChanged = ChildForeignKey.m_bReferencedValuesChanged || ChangedColumns.f_Contains(ReferencedColumn) >= 0;
						}

						if (ChildForeignKey.m_ChildSchema != CurrentSchema || ChildForeignKey.m_ChildTable != *_Operation.m_pTableName)
							continue;

						aint iReferences = NPrivate::fg_PostgresForeignKeyFindReferences(ChildForeignKey.m_Definition);
						if (iReferences < 0)
							continue;

						for (auto const &ChangedColumn : ChangedColumns)
						{
							if (NPrivate::fg_SqlTextMentionsPostgresColumn(ChildForeignKey.m_Definition.f_Left(umint(iReferences)), ChangedColumn))
								ChildForeignKey.m_bChildUpdated = true;
						}
					}
				}

				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresUpdateColumnSql(_Operation));
			}

			break;
		}

		co_return {};
	}

	// A rebuild before a column rename can remove the old name before its data is copied. The rebuild takes the definition of the name that later table
	// renames give it, so the rename of a column is checked under the name the rebuilt table has when the rename runs.
	NException::CExceptionPointer fg_PostgresValidateRenameAfterRebuild(CSqlSchemaMigrationDescription const &_Migration)
	{
		using namespace NStr;

		for (umint iRebuild = 0; iRebuild < _Migration.m_Operations.f_GetLen(); ++iRebuild)
		{
			auto const &Rebuild = _Migration.m_Operations[iRebuild];
			if (Rebuild.m_Type != ESqlSchemaMigrationOperationType::mc_RebuildTable)
				continue;

			NStr::CStr const *pTableName = Rebuild.m_pTableName;
			for (umint iRename = iRebuild + 1; iRename < _Migration.m_Operations.f_GetLen(); ++iRename)
			{
				auto const &Rename = _Migration.m_Operations[iRename];
				if (Rename.m_Type == ESqlSchemaMigrationOperationType::mc_RenameTable && *Rename.m_pOldName == *pTableName)
					pTableName = Rename.m_pNewName;
				else if (Rename.m_Type == ESqlSchemaMigrationOperationType::mc_DropTable && *Rename.m_pTableName == *pTableName)
					break;
				else if (Rename.m_Type == ESqlSchemaMigrationOperationType::mc_RenameColumn && *Rename.m_pTableName == *pTableName)
					return DMibErrorDatabaseInstance("Migration renames column '{}.{}' after rebuilding its table; order the rename first"_f << *Rename.m_pTableName << *Rename.m_pOldName);
			}
		}

		return {};
	}

	// The prior schema owns standalone indexes by name on the declared table in the current schema, even when live definitions differ.
	// A constraint owns its backing index.
	auto fg_PostgresDropRemovedIndexes(NConcurrency::TCActor<CPostgresClientActor> _Client, CSqlTableDescription _Table, NContainer::TCVector<NStr::CStr> _IndexNames)
		-> NConcurrency::TCFuture<void>
	{
		for (auto const &IndexName : _IndexNames)
		{
			NContainer::TCVector<CPostgresValue> Values;
			Values.f_InsertLast(IndexName);
			Values.f_InsertLast(_Table.f_Name());
			auto Result = co_await _Client
				(
					&CPostgresClientActor::f_ExecuteWithParameters
					, NStr::CStr
					(
						"SELECT 1 FROM pg_index idx JOIN pg_class ic ON ic.oid = idx.indexrelid JOIN pg_namespace ns ON ns.oid = ic.relnamespace "
						"JOIN pg_class tbl ON tbl.oid = idx.indrelid WHERE ic.relname = $1 AND ns.nspname = current_schema() AND tbl.relname = $2 "
						"AND NOT EXISTS (SELECT 1 FROM pg_constraint con WHERE con.contype IN ('p', 'u', 'x') AND con.conindid = idx.indexrelid)"
					)
					, fg_Move(Values)
				)
			;
			if (Result.m_Rows.f_IsEmpty())
				continue;

			NStr::CStr DropSql;
			{
				NStr::CStr::CAppender Appender(DropSql);
				Appender += "DROP INDEX ";
				fg_PostgresAppendQuotedIdentifier(Appender, IndexName);
			}
			co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(DropSql));
		}

		co_return {};
	}

	// The previous table that the migration's renames turn into the target table. Its name is the live table's name before the migration's operations run.
	// A table that the migration drops turns into no target table, also when a later rename reuses its name.
	auto fg_PostgresFindPreviousTableOfTarget(CSqlSchemaVersionDescription const &_PreviousSchema, CSqlSchemaMigrationDescription const &_Migration, NStr::CStr const &_TargetTableName)
		-> CSqlTableDescription const *
	{
		for (auto const &PreviousTable : _PreviousSchema.m_Database.m_Tables)
		{
			NStr::CStr TableName = PreviousTable.f_Name();
			bool bDropped = false;
			for (auto const &Operation : _Migration.m_Operations)
			{
				if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_RenameTable && *Operation.m_pOldName == TableName)
					TableName = *Operation.m_pNewName;
				else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_DropTable && *Operation.m_pTableName == TableName)
				{
					bDropped = true;
					break;
				}
			}

			if (!bDropped && TableName == _TargetTableName)
				return &PreviousTable;
		}

		return nullptr;
	}

	// The index of a primary key or unique constraint takes the constraint's name.
	bool fg_PostgresSchemaDeclaresIndexName(CSqlSchemaVersionDescription const &_Schema, NStr::CStr const &_Name)
	{
		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			for (auto const &Index : Table.m_Indexes)
			{
				if (Index.f_Name() == _Name)
					return true;
			}

			for (auto const &Constraint : Table.m_Constraints)
			{
				if ((Constraint.m_Type == ESqlConstraintType::mc_PrimaryKey || Constraint.m_Type == ESqlConstraintType::mc_Unique) && Constraint.f_Name() == _Name)
					return true;
			}
		}

		return false;
	}

	// The CHECKs of _TableName that PostgreSQL drops with column _ColumnName, which are those whose expression uses the column.
	auto fg_PostgresChecksUsingColumn(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _TableName, NStr::CStr _ColumnName)
		-> NConcurrency::TCFuture<NContainer::TCVector<NStr::CStr>>
	{
		NContainer::TCVector<CPostgresValue> Values;
		Values.f_InsertLast(fg_Move(_TableName));
		Values.f_InsertLast(fg_Move(_ColumnName));
		auto Result = co_await _Client
			(
				&CPostgresClientActor::f_ExecuteWithParameters
				, NStr::CStr
				(
					"SELECT Constraint_.conname::text FROM pg_constraint Constraint_ JOIN pg_attribute Attribute_ ON Attribute_.attrelid = Constraint_.conrelid "
					"WHERE Constraint_.conrelid = to_regclass(quote_ident($1)) AND Constraint_.contype = 'c' AND Attribute_.attname = $2 "
					"AND Attribute_.attnum = ANY (Constraint_.conkey)"
				)
				, fg_Move(Values)
			)
		;

		NContainer::TCVector<NStr::CStr> Checks;
		for (auto const &Row : Result.m_Rows)
			Checks.f_InsertLast(Row.m_Values[0].f_GetAsType<NStr::CStr>());

		co_return fg_Move(Checks);
	}

	// Returns, for each operation, the CHECKs that its column drop removed from the live table, which the planned schema stops tracking.
	auto fg_PostgresApplyMigrationOperations
		(
			NConcurrency::TCActor<CPostgresClientActor> _Client
			, CSqlSchemaMigrationDescription _Migration
			, CSqlSchemaVersionDescription _PreviousSchema
			, CSqlSchemaVersionDescription _TargetSchema
		)
		-> NConcurrency::TCFuture<NContainer::TCVector<NContainer::TCVector<NStr::CStr>>>
	{
		if (auto pException = fg_PostgresValidateRenameAfterRebuild(_Migration))
			co_return fg_Move(pException);

		// Each rebuild needs the planned table as it stands at that operation, including earlier changes and the constraint renames of the early pass,
		// since a rebuild compares the live constraints with it.
		CSqlSchemaVersionDescription PlannedSchema = _PreviousSchema;
		CPostgresPlannedSchemaStorage PlannedSchemaStorage;

		// A rebuild creates its indexes before the additive pass, so an index name that moves to a rebuilt table must be free first. Other removed
		// indexes stay until the additive pass, since a child foreign key can depend on one until the rebuild of its parent detaches the key.
		// Only tables that persist are covered: a migration that moves an index name off a table it drops must drop that table before rebuilding.
		// A moved index must not back a child foreign key, since the drop fails while the key depends on it.
		for (auto const &Table : _TargetSchema.m_Database.m_Tables)
		{
			CSqlTableDescription const *pPreviousTable = fg_PostgresFindPreviousTableOfTarget(_PreviousSchema, _Migration, Table.f_Name());
			if (!pPreviousTable)
				continue;

			NContainer::TCVector<NStr::CStr> MovedIndexes;
			for (auto const &IndexName : fg_PostgresRemovedIndexes(Table, pPreviousTable))
			{
				if (fg_PostgresSchemaDeclaresIndexName(_TargetSchema, IndexName))
					MovedIndexes.f_InsertLast(IndexName);
			}

			co_await fg_PostgresDropRemovedIndexes(_Client, *pPreviousTable, fg_Move(MovedIndexes));

			// The index of a primary key or unique constraint takes the constraint's name, so a constraint name that moves to a rebuilt table is renamed
			// away first. Other renames wait for the additive pass, since a table that the migration rebuilds holds its old names until its rebuild.
			for (auto const &Constraint : Table.m_Constraints)
			{
				if (Constraint.m_Type != ESqlConstraintType::mc_PrimaryKey && Constraint.m_Type != ESqlConstraintType::mc_Unique)
					continue;

				if (fg_PostgresTableHasConstraint(pPreviousTable, Constraint.f_Name()))
					continue;

				auto pRenamedConstraint = fg_PostgresRenamedConstraint(Table, pPreviousTable, Constraint);
				if (!pRenamedConstraint || !fg_PostgresSchemaDeclaresIndexName(_TargetSchema, pRenamedConstraint->f_Name()))
					continue;

				if (!co_await fg_PostgresHasConstraint(_Client, pPreviousTable->f_Name(), pRenamedConstraint->f_Name()))
					continue;

				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresRenameConstraintSql(*pPreviousTable, pRenamedConstraint->f_Name(), Constraint.f_Name()));

				if (CSqlTableDescription *pPlannedTable = fg_PostgresFindTable(PlannedSchema, pPreviousTable->f_Name()))
				{
					for (auto &PlannedConstraint : pPlannedTable->m_Constraints)
					{
						if (PlannedConstraint.f_Name() == pRenamedConstraint->f_Name())
							PlannedConstraint.m_pName = Constraint.m_pName;
					}
				}
			}
		}

		// Later rebuilds can change referenced keys, so restore the captured foreign keys after all migration operations.
		NStorage::TCSharedPointer<NContainer::TCVector<CPostgresChildForeignKey>> pChildForeignKeys = fg_Construct();
		NContainer::TCVector<NContainer::TCVector<NStr::CStr>> LiveDroppedChecks;
		LiveDroppedChecks.f_SetLen(_Migration.m_Operations.f_GetLen());
		for (umint iOperation = 0; iOperation < _Migration.m_Operations.f_GetLen(); ++iOperation)
		{
			auto const &Operation = _Migration.m_Operations[iOperation];
			if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_DropColumn)
				LiveDroppedChecks[iOperation] = co_await fg_PostgresChecksUsingColumn(_Client, *Operation.m_pTableName, *Operation.m_pOldName);

			NContainer::TCVector<CSqlSchemaMigrationOperationDescription> LaterOperations;
			for (umint iLater = iOperation + 1; iLater < _Migration.m_Operations.f_GetLen(); ++iLater)
				LaterOperations.f_InsertLast(_Migration.m_Operations[iLater]);

			NStorage::TCOptional<CSqlTableDescription> RebuildTable;
			NStorage::TCOptional<CSqlTableDescription> PlannedTable;
			NContainer::TCVector<NStr::CStr> RemovableColumns;
			NContainer::TCVector<NStr::CStr> RemovedIndexes;
			NContainer::TCVector<NStr::CStr> AddedIndexes;
			if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_RebuildTable)
			{
				CSqlTableDescription const *pPlannedTable = fg_PostgresFindTable(PlannedSchema, *Operation.m_pTableName);
				if (pPlannedTable)
					PlannedTable = *pPlannedTable;

				if (CSqlTableDescription const *pTargetTable = fg_PostgresFindRebuildTarget(_Migration, Operation, _TargetSchema))
				{
					RebuildTable = fg_PostgresRebuildTableKeepingLaterDrops(_Migration, Operation, *pTargetTable, pPlannedTable);
					RemovedIndexes = fg_PostgresRemovedIndexes(*RebuildTable, pPlannedTable);
					AddedIndexes = fg_PostgresAddedIndexes(*RebuildTable, pPlannedTable);
				}

				if (pPlannedTable)
				{
					for (auto const &Column : pPlannedTable->m_Columns)
						RemovableColumns.f_InsertLast(Column.f_Name());
				}

				// The rebuild keeps the columns that later operations drop until their drop, also under a name that a table rename gives the table.
				for (auto &DroppedColumn : fg_PostgresColumnsDroppedByOperations(LaterOperations, *Operation.m_pTableName))
					RemovableColumns.f_InsertLast(fg_Move(DroppedColumn));
			}

			co_await fg_PostgresApplyMigrationOperation
				(
					_Client
					, Operation
					, pChildForeignKeys
					, fg_Move(RebuildTable)
					, fg_Move(RemovableColumns)
					, fg_Move(RemovedIndexes)
					, fg_Move(AddedIndexes)
					, fg_Move(PlannedTable)
					, PlannedSchema
					, _TargetSchema
					, fg_Move(LaterOperations)
				)
			;
			fg_PostgresApplyMigrationOperationToPlannedSchema(PlannedSchema, _Migration, Operation, _TargetSchema, &LiveDroppedChecks[iOperation], PlannedSchemaStorage);
		}

		co_await fg_PostgresRestoreChildForeignKeys(_Client, fg_Move(*pChildForeignKeys), _TargetSchema);

		co_return fg_Move(LiveDroppedChecks);
	}

	NConcurrency::TCFuture<void> fg_PostgresMarkSchemaVersionApplied(NConcurrency::TCActor<CPostgresClientActor> _Client, CSqlSchemaVersionDescription _SchemaVersion)
	{
		NContainer::TCVector<CPostgresValue> Values;
		Values.f_InsertLast(_SchemaVersion.f_ID());
		Values.f_InsertLast(_SchemaVersion.f_DatabaseName());
		Values.f_InsertLast(_SchemaVersion.m_Checksum);
		Values.f_InsertLast(NStr::CStr("Malterlib"));

		co_await _Client(&CPostgresClientActor::f_ExecuteWithParameters, fg_PostgresInsertSchemaVersionSql(), fg_Move(Values));

		co_return {};
	}

	bool fg_PostgresColumnListsEqual(NContainer::TCVector<NStr::CStr const *> const &_Declared, TCPostgresArray<NStr::CStr> const &_Live)
	{
		if (_Declared.f_GetLen() != _Live.m_Values.f_GetLen())
			return false;

		for (umint iColumn = 0; iColumn < _Declared.f_GetLen(); ++iColumn)
		{
			if (!_Live.m_Values[iColumn] || *_Declared[iColumn] != *_Live.m_Values[iColumn])
				return false;
		}

		return true;
	}

	bool fg_PostgresColumnListsEqual(TCPostgresArray<NStr::CStr> const &_Left, TCPostgresArray<NStr::CStr> const &_Right)
	{
		if (_Left.m_Values.f_GetLen() != _Right.m_Values.f_GetLen())
			return false;

		for (umint iColumn = 0; iColumn < _Left.m_Values.f_GetLen(); ++iColumn)
		{
			if (!_Left.m_Values[iColumn] || !_Right.m_Values[iColumn] || *_Left.m_Values[iColumn] != *_Right.m_Values[iColumn])
				return false;
		}

		return true;
	}

	// Returns a nondeterministic collation's OID as text because distinct strings can compare equal. An empty string represents a deterministic collation.
	NStr::CStr fg_PostgresNondeterministicCollationSql(ch8 const *_pCollationOid)
	{
		NStr::CStr Sql = "COALESCE((SELECT CASE WHEN collisdeterministic THEN '' ELSE oid::text END FROM pg_collation WHERE oid = ";
		Sql += _pCollationOid;
		Sql += "), '')";

		return Sql;
	}

	NStr::CStr fg_PostgresConstraintsOfTableSql(NStr::CStr const &_TableReference)
	{
		NStr::CStr Sql;
		{
			NStr::CStr::CAppender Appender(Sql);
			Appender += "SELECT Constraint_.conname::text, Constraint_.contype::text, pg_get_constraintdef(Constraint_.oid)::text, "
				"ARRAY(SELECT Attribute_.attname::text FROM unnest(Constraint_.conkey) WITH ORDINALITY AS Key_(attnum, ord) "
				"JOIN pg_attribute AS Attribute_ ON Attribute_.attrelid = Constraint_.conrelid AND Attribute_.attnum = Key_.attnum ORDER BY Key_.ord), "
				"Constraint_.confrelid::oid::text, "
				"ARRAY(SELECT Attribute_.attname::text FROM unnest(Constraint_.confkey) WITH ORDINALITY AS Key_(attnum, ord) "
				"JOIN pg_attribute AS Attribute_ ON Attribute_.attrelid = Constraint_.confrelid AND Attribute_.attnum = Key_.attnum ORDER BY Key_.ord), "
				"COALESCE((SELECT (to_jsonb(Index_)->>'indnullsnotdistinct')::boolean FROM pg_index AS Index_ "
				"WHERE Index_.indexrelid = Constraint_.conindid AND Constraint_.contype IN ('p', 'u')), false), "
				"ARRAY(SELECT "
			;
			Appender += fg_PostgresNondeterministicCollationSql("Key_.colloid");
			Appender += " FROM pg_index AS Index_, unnest(Index_.indcollation::oid[]) WITH ORDINALITY AS Key_(colloid, ord) "
				"WHERE Index_.indexrelid = Constraint_.conindid AND Constraint_.contype IN ('p', 'u') ORDER BY Key_.ord), "
			;
			Appender += fg_PostgresForeignKeyBehaviorSql(NStr::CStr("Constraint_"));
			Appender += " FROM pg_constraint AS Constraint_ WHERE Constraint_.contype IN ('p', 'u', 'c', 'x', 'f') AND Constraint_.conrelid = ";
			Appender += _TableReference;
			Appender += "::regclass ORDER BY Constraint_.oid";
		}

		return Sql;
	}

	// Takes types as format_type reports them with their modifiers. The rebuild copies values with assignment casts, which can round or truncate them.
	// Only a wider integer and text for a character varying keep every value.
	bool fg_PostgresTypeChangeKeepsValues(NStr::CStr const &_Live, NStr::CStr const &_Declared)
	{
		if (_Live == _Declared)
			return true;

		auto fIntegerWidth = [](NStr::CStr const &_Type) -> umint
			{
				if (_Type == "smallint")
					return 2;
				if (_Type == "integer")
					return 4;
				if (_Type == "bigint")
					return 8;

				return 0;
			}
		;

		umint LiveWidth = fIntegerWidth(_Live);
		umint DeclaredWidth = fIntegerWidth(_Declared);
		if (LiveWidth && DeclaredWidth && LiveWidth <= DeclaredWidth)
			return true;

		return _Declared == "text" && (_Live == "character varying" || _Live.f_StartsWith("character varying("));
	}

	// Adopting a live table would drop constraints absent from the declaration. Compare against PostgreSQL's deparsed definitions from a temporary table.
	// Compare foreign keys against the declaration directly because a temporary table cannot reference a permanent one.
	// Standalone indexes survive unless a declaration replaces them by name.
	NConcurrency::TCFuture<void> fg_PostgresCheckNoUndeclaredConstraints(NConcurrency::TCActor<CPostgresClientActor> _Client, CSqlTableDescription _Table)
	{
		using namespace NStr;

		NStr::CStr TableReference;
		{
			NStr::CStr::CAppender Appender(TableReference);
			Appender += "quote_ident(";
			fg_PostgresAppendStringLiteral(Appender, _Table.f_Name());
			Appender += ")";
		}

		// The rebuild computes a generated column instead of copying it, so it would replace the values of a column the live table stores.
		{
			NStr::CStr StoredColumnsSql;
			{
				NStr::CStr::CAppender Appender(StoredColumnsSql);
				Appender += "SELECT attname::text FROM pg_attribute WHERE attnum > 0 AND NOT attisdropped AND attgenerated = '' AND attrelid = ";
				Appender += TableReference;
				Appender += "::regclass";
			}

			auto StoredColumns = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(StoredColumnsSql));
			for (auto const &Row : StoredColumns.m_Rows)
			{
				NStr::CStr const &ColumnName = Row.m_Values[0].f_GetAsType<NStr::CStr>();
				for (auto const &Column : _Table.m_Columns)
				{
					if (fg_PostgresColumnIsGenerated(Column) && Column.f_Name() == ColumnName)
					{
						co_return DMibErrorDatabaseInstance
							(
								"PostgreSQL table '{}' stores column '{}' that the schema declares as generated; adopting the table would replace its values"_f
								<< _Table.f_Name()
								<< ColumnName
							)
						;
					}
				}
			}
		}

		auto LiveConstraints = co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresConstraintsOfTableSql(TableReference));

		NStr::CStr ScratchName = fg_PostgresScratchTableName("__mib_adopt_check_", _Table.f_Name());
		CSqlTableDescription ScratchTable = _Table;
		ScratchTable.m_pName = &ScratchName;

		NStr::CStr CreateScratchSql = fg_PostgresCreateTable(ScratchTable, false, false);
		CreateScratchSql = "CREATE TEMPORARY TABLE " + CreateScratchSql.f_Extract(NStr::CStr("CREATE TABLE ").f_GetLen());
		co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(CreateScratchSql));

		NStr::CStr ScratchReference;
		{
			NStr::CStr::CAppender Appender(ScratchReference);
			Appender += "('pg_temp.' || quote_ident(";
			fg_PostgresAppendStringLiteral(Appender, ScratchName);
			Appender += "))";
		}

		auto ScratchConstraints = co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresConstraintsOfTableSql(ScratchReference));

		// The replacement's column nullability and collation determine which values its keys and indexes consider equal.
		NStr::CStr ScratchColumnsSql;
		{
			NStr::CStr::CAppender Appender(ScratchColumnsSql);
			Appender += "SELECT attname::text, attnotnull, ";
			Appender += fg_PostgresNondeterministicCollationSql("attcollation");
			Appender += ", format_type(atttypid, atttypmod)::text, attcollation::oid::text, COALESCE((SELECT collname::text FROM pg_collation WHERE oid = attcollation), '') "
				"FROM pg_attribute WHERE attnum > 0 AND NOT attisdropped AND attrelid = "
			;
			Appender += ScratchReference;
			Appender += "::regclass";
		}
		auto ScratchColumns = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(ScratchColumnsSql));

		auto fGeneratedExpressionsSql = [](NStr::CStr const &_Reference)
			{
				NStr::CStr Sql;
				{
					NStr::CStr::CAppender Appender(Sql);
					Appender += "SELECT Attribute_.attname::text, pg_get_expr(Default_.adbin, Default_.adrelid)::text, Attribute_.attgenerated::text FROM pg_attribute AS Attribute_ "
						"JOIN pg_attrdef AS Default_ ON Default_.adrelid = Attribute_.attrelid AND Default_.adnum = Attribute_.attnum "
						"WHERE Attribute_.attnum > 0 AND NOT Attribute_.attisdropped AND Attribute_.attgenerated <> '' AND Attribute_.attrelid = "
					;
					Appender += _Reference;
					Appender += "::regclass";
				}

				return Sql;
			}
		;
		auto ScratchGenerated = co_await _Client(&CPostgresClientActor::f_Execute, fGeneratedExpressionsSql(ScratchReference));

		auto fDefaultsSql = [](NStr::CStr const &_Reference)
			{
				NStr::CStr Sql;
				{
					NStr::CStr::CAppender Appender(Sql);
					Appender += "SELECT Column_.attname::text, (";
					Appender += fg_PostgresLiveDefaultSql(_Reference);
					Appender += ")::text FROM pg_attribute AS Column_ JOIN pg_attrdef AS Default_ ON Default_.adrelid = Column_.attrelid AND Default_.adnum = Column_.attnum "
						"WHERE Column_.attnum > 0 AND NOT Column_.attisdropped AND Column_.attgenerated = '' AND Column_.attrelid = "
					;
					Appender += _Reference;
					Appender += "::regclass";
				}

				return Sql;
			}
		;
		auto ScratchDefaults = co_await _Client(&CPostgresClientActor::f_Execute, fDefaultsSql(ScratchReference));

		{
			NStr::CStr DropScratchSql;
			{
				NStr::CStr::CAppender Appender(DropScratchSql);
				Appender += "DROP TABLE pg_temp.";
				fg_PostgresAppendQuotedIdentifier(Appender, ScratchName);
			}
			co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(DropScratchSql));
		}

		// The rebuild computes generated columns with the declared expressions, so a different expression would replace every value of the column.
		// PostgreSQL deparses both expressions, so equal expressions compare equal whatever their spelling. The rebuild copies a column that the schema declares
		// as ordinary, so a live generated column would stop following its expression.
		{
			auto LiveGenerated = co_await _Client(&CPostgresClientActor::f_Execute, fGeneratedExpressionsSql(TableReference));
			for (auto const &Live : LiveGenerated.m_Rows)
			{
				NStr::CStr const &ColumnName = Live.m_Values[0].f_GetAsType<NStr::CStr>();
				bool bDeclaredGenerated = false;
				for (auto const &Scratch : ScratchGenerated.m_Rows)
				{
					NStr::CStr const &LiveExpression = Live.m_Values[1].f_GetAsType<NStr::CStr>();
					NStr::CStr const &DeclaredExpression = Scratch.m_Values[1].f_GetAsType<NStr::CStr>();
					if (Scratch.m_Values[0].f_GetAsType<NStr::CStr>() != ColumnName)
						continue;

					bDeclaredGenerated = true;

					// Declarations create STORED generated columns, so the rebuild would store the values of a VIRTUAL one (PostgreSQL 18) in every row.
					if (Live.m_Values[2].f_GetAsType<NStr::CStr>() != Scratch.m_Values[2].f_GetAsType<NStr::CStr>())
					{
						co_return DMibErrorDatabaseInstance
							(
								"PostgreSQL table '{}' computes generated column '{}' when it is read (VIRTUAL), and the schema declares it STORED; adopting the table would "
								"store its values in every row"_f
								<< _Table.f_Name()
								<< ColumnName
							)
						;
					}

					if (DeclaredExpression == LiveExpression)
						continue;

					co_return DMibErrorDatabaseInstance
						(
							"PostgreSQL table '{}' generates column '{}' as ({}) but the schema declares ({}); adopting the table would replace its values"_f
							<< _Table.f_Name()
							<< ColumnName
							<< LiveExpression
							<< DeclaredExpression
						)
					;
				}

				if (bDeclaredGenerated)
					continue;

				for (auto const &Column : _Table.m_Columns)
				{
					if (Column.f_Name() != ColumnName)
						continue;

					co_return DMibErrorDatabaseInstance
						(
							"PostgreSQL table '{}' generates column '{}' that the schema declares as ordinary; adopting the table would stop computing its values"_f
							<< _Table.f_Name()
							<< ColumnName
						)
					;
				}
			}
		}

		// The rebuild computes a generated column with the declared type, and the deparsed expressions above leave out the cast to the column type, so a
		// generated column must keep its values under the declared type as a copied one does.
		{
			NStr::CStr LiveTypesSql;
			{
				NStr::CStr::CAppender Appender(LiveTypesSql);
				Appender += "SELECT attname::text, format_type(atttypid, atttypmod)::text, pg_get_serial_sequence(";
				Appender += TableReference;
				Appender += ", attname::text) IS NOT NULL, attidentity::text FROM pg_attribute WHERE attnum > 0 AND NOT attisdropped AND attrelid = ";
				Appender += TableReference;
				Appender += "::regclass";
			}

			auto LiveTypes = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(LiveTypesSql));
			for (auto const &Live : LiveTypes.m_Rows)
			{
				NStr::CStr const &ColumnName = Live.m_Values[0].f_GetAsType<NStr::CStr>();
				NStr::CStr const &LiveType = Live.m_Values[1].f_GetAsType<NStr::CStr>();

				// An identity column lets a role with INSERT on the table fill it without privileges on its sequence, and GENERATED ALWAYS rejects explicit
				// values. The rebuild creates a declared mc_AutoIncrement column as a serial column, which allows neither difference.
				if (!Live.m_Values[3].f_GetAsType<NStr::CStr>().f_IsEmpty())
				{
					for (auto const &Column : _Table.m_Columns)
					{
						if (Column.f_Name() != ColumnName || !fg_IsSet(Column.m_Flags, ESqlColumnFlag::mc_AutoIncrement))
							continue;

						co_return DMibErrorDatabaseInstance
							(
								"PostgreSQL table '{}' has identity column '{}' that the schema declares as a serial column; adopting the table would change who can insert "
								"and which values it accepts"_f
								<< _Table.f_Name()
								<< ColumnName
							)
						;
					}
				}

				// The sequence that fills a serial or identity column is dropped with the old table, and the declared column only gets one with mc_AutoIncrement.
				if (Live.m_Values[2].f_GetAsType<bool>())
				{
					for (auto const &Column : _Table.m_Columns)
					{
						if (Column.f_Name() != ColumnName || fg_IsSet(Column.m_Flags, ESqlColumnFlag::mc_AutoIncrement))
							continue;

						co_return DMibErrorDatabaseInstance
							(
								"PostgreSQL table '{}' fills column '{}' from a sequence that the schema does not declare; adopting the table would drop it"_f
								<< _Table.f_Name()
								<< ColumnName
							)
						;
					}
				}

				for (auto const &Scratch : ScratchColumns.m_Rows)
				{
					if (Scratch.m_Values[0].f_GetAsType<NStr::CStr>() != ColumnName)
						continue;

					NStr::CStr const &DeclaredType = Scratch.m_Values[3].f_GetAsType<NStr::CStr>();
					if (fg_PostgresTypeChangeKeepsValues(LiveType, DeclaredType))
						continue;

					co_return DMibErrorDatabaseInstance
						(
							"PostgreSQL table '{}' has column '{}' of type '{}' that the schema declares as {}; adopting the table would convert its values"_f
							<< _Table.f_Name()
							<< ColumnName
							<< LiveType
							<< DeclaredType
						)
					;
				}
			}
		}

		// The rebuild gives a column its declared default, so a live default that the declaration leaves out or changes would stop filling the rows that
		// inserts leave it out of. PostgreSQL deparses both defaults.
		{
			auto LiveDefaults = co_await _Client(&CPostgresClientActor::f_Execute, fDefaultsSql(TableReference));
			for (auto const &Live : LiveDefaults.m_Rows)
			{
				NStr::CStr const &ColumnName = Live.m_Values[0].f_GetAsType<NStr::CStr>();
				NStr::CStr const &LiveDefault = Live.m_Values[1].f_GetAsType<NStr::CStr>();
				bool bDeclared = false;
				for (auto const &Column : _Table.m_Columns)
					bDeclared = bDeclared || Column.f_Name() == ColumnName;

				// fg_PostgresCheckNoUndeclaredColumns refuses a column that the schema doesn't declare.
				if (!bDeclared)
					continue;

				NStr::CStr DeclaredDefault;
				for (auto const &Scratch : ScratchDefaults.m_Rows)
				{
					if (Scratch.m_Values[0].f_GetAsType<NStr::CStr>() == ColumnName)
						DeclaredDefault = Scratch.m_Values[1].f_GetAsType<NStr::CStr>();
				}

				if (DeclaredDefault == LiveDefault)
					continue;

				co_return DMibErrorDatabaseInstance
					(
						"PostgreSQL table '{}' fills column '{}' with a default that the schema does not declare ({}), and the schema declares '{}'; adopting the table "
						"would change it"_f
						<< _Table.f_Name()
						<< ColumnName
						<< LiveDefault
						<< DeclaredDefault
					)
				;
			}
		}

		// The rebuild gives a column its declared type and collation. A generated column or CHECK that uses the column evaluates its expression with them: a
		// wider type can select another function overload and another collation compares other values as equal, so the rebuild would recompute generated
		// values and the CHECK could accept other values. fg_PostgresRebuildTable refuses such changes for a unique index that the table keeps.
		{
			NStr::CStr LiveCollationsSql;
			{
				NStr::CStr::CAppender Appender(LiveCollationsSql);
				Appender += "SELECT Column_.attname::text, Column_.attcollation::oid::text, "
					"EXISTS (SELECT 1 FROM pg_constraint AS Check_ WHERE Check_.contype = 'c' AND Check_.conrelid = Column_.attrelid AND Column_.attnum = ANY(Check_.conkey)) "
					"OR EXISTS (SELECT 1 FROM pg_attribute AS Generated_ "
					"JOIN pg_attrdef AS Default_ ON Default_.adrelid = Generated_.attrelid AND Default_.adnum = Generated_.attnum "
					"JOIN pg_depend AS Depend_ ON (Depend_.classid = 'pg_attrdef'::regclass AND Depend_.objid = Default_.oid) "
					"OR (Depend_.classid = 'pg_class'::regclass AND Depend_.objid = Generated_.attrelid AND Depend_.objsubid = Generated_.attnum) "
					"WHERE Generated_.attrelid = Column_.attrelid AND Generated_.attgenerated <> '' AND NOT Generated_.attisdropped "
					"AND Depend_.refclassid = 'pg_class'::regclass AND Depend_.refobjid = Column_.attrelid AND Depend_.refobjsubid = Column_.attnum), "
					"format_type(Column_.atttypid, Column_.atttypmod)::text "
					"FROM pg_attribute AS Column_ WHERE Column_.attnum > 0 AND NOT Column_.attisdropped AND Column_.attrelid = "
				;
				Appender += TableReference;
				Appender += "::regclass";
			}

			auto LiveCollations = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(LiveCollationsSql));
			for (auto const &Live : LiveCollations.m_Rows)
			{
				if (!Live.m_Values[2].f_GetAsType<bool>())
					continue;

				NStr::CStr const &ColumnName = Live.m_Values[0].f_GetAsType<NStr::CStr>();
				for (auto const &Scratch : ScratchColumns.m_Rows)
				{
					if
					(
						Scratch.m_Values[0].f_GetAsType<NStr::CStr>() != ColumnName
						||
						(
							Scratch.m_Values[4].f_GetAsType<NStr::CStr>() == Live.m_Values[1].f_GetAsType<NStr::CStr>()
							&& Scratch.m_Values[3].f_GetAsType<NStr::CStr>() == Live.m_Values[3].f_GetAsType<NStr::CStr>()
						)
					)
					{
						continue;
					}

					co_return DMibErrorDatabaseInstance
						(
							"PostgreSQL table '{}' uses column '{}' of type {} in a generated column or CHECK, and the schema changes it to type {} with collation '{}'; "
							"adopting the table would change their results"_f
							<< _Table.f_Name()
							<< ColumnName
							<< Live.m_Values[3].f_GetAsType<NStr::CStr>()
							<< Scratch.m_Values[3].f_GetAsType<NStr::CStr>()
							<< Scratch.m_Values[5].f_GetAsType<NStr::CStr>()
						)
					;
				}
			}
		}

		auto fUndeclared = [&](NStr::CStr const &_Name, NStr::CStr const &_Definition) -> NException::CExceptionPointer
			{
				return DMibErrorDatabaseInstance
					(
						"PostgreSQL table '{}' has constraint '{}' ({}) that the schema does not declare; adopting the table would drop it"_f << _Table.f_Name() << _Name << _Definition
					)
				;
			}
		;

		// A replacement key must cover the same columns and equate every value the live collations equate.
		// If the live key treats NULLs as equal, every declared key column must reject NULL.
		auto fDeclaredKeyEnforces = [&](TCPostgresArray<NStr::CStr> const &_LiveColumns, TCPostgresArray<NStr::CStr> const &_LiveCollations, bool _bLiveNullsNotDistinct)
			{
				for (umint iColumn = 0; iColumn < _LiveColumns.m_Values.f_GetLen(); ++iColumn)
				{
					if (!_LiveColumns.m_Values[iColumn])
						return false;

					NStr::CStr const *pLiveCollation = iColumn < _LiveCollations.m_Values.f_GetLen() && _LiveCollations.m_Values[iColumn] ? &*_LiveCollations.m_Values[iColumn] : nullptr;

					bool bFound = false;
					for (auto const &Column : ScratchColumns.m_Rows)
					{
						if (Column.m_Values[0].f_GetAsType<NStr::CStr>() != *_LiveColumns.m_Values[iColumn])
							continue;

						bFound = true;
						if (_bLiveNullsNotDistinct && !Column.m_Values[1].f_GetAsType<bool>())
							return false;

						if (pLiveCollation && !pLiveCollation->f_IsEmpty() && Column.m_Values[2].f_GetAsType<NStr::CStr>() != *pLiveCollation)
							return false;
					}

					if (!bFound)
						return false;
				}

				return true;
			}
		;

		{
			NStr::CStr LiveNotNullSql;
			{
				NStr::CStr::CAppender Appender(LiveNotNullSql);
				Appender += "SELECT attname::text FROM pg_attribute WHERE attnum > 0 AND NOT attisdropped AND attnotnull AND attrelid = ";
				Appender += TableReference;
				Appender += "::regclass";
			}

			auto LiveNotNullColumns = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(LiveNotNullSql));
			for (auto const &Live : LiveNotNullColumns.m_Rows)
			{
				NStr::CStr const &ColumnName = Live.m_Values[0].f_GetAsType<NStr::CStr>();
				bool bDeclared = false;
				for (auto const &Column : ScratchColumns.m_Rows)
					bDeclared = bDeclared || (Column.m_Values[0].f_GetAsType<NStr::CStr>() == ColumnName && Column.m_Values[1].f_GetAsType<bool>());

				if (!bDeclared)
				{
					co_return DMibErrorDatabaseInstance
						(
							"PostgreSQL table '{}' has NOT NULL on column '{}' that the schema does not declare; adopting the table would drop it"_f << _Table.f_Name() << ColumnName
						)
					;
				}
			}
		}

		NContainer::TCVector<bool> ScratchUsed;
		ScratchUsed.f_SetLen(ScratchConstraints.m_Rows.f_GetLen());
		for (auto &bUsed : ScratchUsed)
			bUsed = false;

		// Compare referenced relations because the same table name can resolve to different schemas.
		NContainer::TCVector<NStr::CStr> DeclaredReferencedOids;
		for (auto const &Constraint : _Table.m_Constraints)
		{
			NStr::CStr ReferencedOid;
			if (Constraint.m_Type == ESqlConstraintType::mc_ForeignKey)
			{
				NContainer::TCVector<CPostgresValue> Values;
				Values.f_InsertLast(Constraint.f_ReferencedTable());
				auto Result = co_await _Client(&CPostgresClientActor::f_ExecuteWithParameters, NStr::CStr("SELECT COALESCE(to_regclass(quote_ident($1))::oid::text, '')"), fg_Move(Values));
				if (Result.m_Rows.f_GetLen() == 1)
					ReferencedOid = Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>();
			}

			DeclaredReferencedOids.f_InsertLast(fg_Move(ReferencedOid));
		}

		for (auto const &Live : LiveConstraints.m_Rows)
		{
			NStr::CStr const &Name = Live.m_Values[0].f_GetAsType<NStr::CStr>();
			NStr::CStr const &Type = Live.m_Values[1].f_GetAsType<NStr::CStr>();
			NStr::CStr const &Definition = Live.m_Values[2].f_GetAsType<NStr::CStr>();
			auto const &Columns = Live.m_Values[3].f_GetAsType<TCPostgresArray<NStr::CStr>>();

			bool bDeclared = false;
			if (Type == "f")
			{
				NStr::CStr const &ReferencedOid = Live.m_Values[4].f_GetAsType<NStr::CStr>();
				auto const &ReferencedColumns = Live.m_Values[5].f_GetAsType<TCPostgresArray<NStr::CStr>>();
				NStr::CStr const &Behavior = Live.m_Values[8].f_GetAsType<NStr::CStr>();
				for (umint iConstraint = 0; iConstraint < _Table.m_Constraints.f_GetLen(); ++iConstraint)
				{
					auto const &Constraint = _Table.m_Constraints[iConstraint];
					// Different actions, deferral or validation can change what parent updates or deletes do and which rows or transactions the key accepts.
					if
					(
						Constraint.m_Type == ESqlConstraintType::mc_ForeignKey
						&& !DeclaredReferencedOids[iConstraint].f_IsEmpty()
						&& DeclaredReferencedOids[iConstraint] == ReferencedOid
						&& fg_PostgresColumnListsEqual(Constraint.m_Columns, Columns)
						&& fg_PostgresColumnListsEqual(Constraint.m_ReferencedColumns, ReferencedColumns)
						&& fg_PostgresDeclaredForeignKeyBehavior(Constraint) == Behavior
					)
					{
						bDeclared = true;
					}
				}
			}
			else
			{
				bool bLiveNullsNotDistinct = Live.m_Values[6].f_GetAsType<bool>();
				auto const &LiveCollations = Live.m_Values[7].f_GetAsType<TCPostgresArray<NStr::CStr>>();
				// An immediate replacement would reject a transaction that temporarily duplicates a value before resolving the conflict at commit.
				NStr::CStr const &Deferral = Live.m_Values[8].f_GetAsType<NStr::CStr>();
				for (umint iScratch = 0; iScratch < ScratchConstraints.m_Rows.f_GetLen() && !bDeclared; ++iScratch)
				{
					if (ScratchUsed[iScratch])
						continue;

					auto const &Scratch = ScratchConstraints.m_Rows[iScratch];
					NStr::CStr const &ScratchType = Scratch.m_Values[1].f_GetAsType<NStr::CStr>();
					bool bMatches = false;
					if (Type == "p" || Type == "u")
					{
						// A primary key also preserves uniqueness on the same columns.
						bMatches
							= (ScratchType == Type || (Type == "u" && ScratchType == "p"))
							&& fg_PostgresColumnListsEqual(Columns, Scratch.m_Values[3].f_GetAsType<TCPostgresArray<NStr::CStr>>())
							&& Scratch.m_Values[8].f_GetAsType<NStr::CStr>() == Deferral
							&& fDeclaredKeyEnforces(Columns, LiveCollations, bLiveNullsNotDistinct)
						;
					}
					else
						bMatches = ScratchType == Type && Scratch.m_Values[2].f_GetAsType<NStr::CStr>() == Definition;

					if (bMatches)
					{
						ScratchUsed[iScratch] = true;
						bDeclared = true;
					}
				}

				// A unique index can replace a nondeferrable unique constraint. A constraint with no deferral reports spaces in the deferral field.
				if (!bDeclared && Type == "u" && Deferral.f_Find("d") < 0 && Deferral.f_Find("D") < 0)
				{
					for (auto const &Index : _Table.m_Indexes)
					{
						if (Index.f_IsUnique() && fg_PostgresColumnListsEqual(Index.m_Columns, Columns) && fDeclaredKeyEnforces(Columns, LiveCollations, bLiveNullsNotDistinct))
							bDeclared = true;
					}
				}
			}

			if (!bDeclared)
				co_return fUndeclared(Name, Definition);
		}

		NStr::CStr IndexesSql;
		{
			NStr::CStr::CAppender Appender(IndexesSql);
			// INCLUDE columns do not participate in uniqueness.
			Appender += "SELECT IndexClass_.relname::text, Index_.indisunique::text, "
				"ARRAY(SELECT Attribute_.attname::text FROM unnest(Index_.indkey::int2[]) WITH ORDINALITY AS Key_(attnum, ord) "
				"JOIN pg_attribute AS Attribute_ ON Attribute_.attrelid = Index_.indrelid AND Attribute_.attnum = Key_.attnum WHERE Key_.ord <= Index_.indnkeyatts "
				"ORDER BY Key_.ord), "
				"pg_get_indexdef(Index_.indexrelid)::text, "
				"COALESCE((to_jsonb(Index_)->>'indnullsnotdistinct')::boolean, false), "
				"ARRAY(SELECT "
			;
			Appender += fg_PostgresNondeterministicCollationSql("Collation_.colloid");
			Appender += " FROM unnest(Index_.indkey::int2[]) WITH ORDINALITY AS Key_(attnum, ord) "
				"JOIN unnest(Index_.indcollation::oid[]) WITH ORDINALITY AS Collation_(colloid, ord) ON Collation_.ord = Key_.ord "
				"JOIN pg_attribute AS Attribute_ ON Attribute_.attrelid = Index_.indrelid AND Attribute_.attnum = Key_.attnum ORDER BY Key_.ord), "
				"NOT EXISTS (SELECT 1 FROM unnest(Index_.indclass::oid[]) AS Class_(oid) JOIN pg_opclass AS OpClass_ ON OpClass_.oid = Class_.oid WHERE NOT OpClass_.opcdefault) "
				"FROM pg_index AS Index_ JOIN pg_class AS IndexClass_ ON IndexClass_.oid = Index_.indexrelid "
				"WHERE NOT EXISTS (SELECT 1 FROM pg_constraint WHERE contype IN ('p', 'u', 'x') AND conindid = Index_.indexrelid) AND Index_.indrelid = "
			;
			Appender += TableReference;
			Appender += "::regclass";
		}

		auto LiveIndexes = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(IndexesSql));
		for (auto const &Live : LiveIndexes.m_Rows)
		{
			if (Live.m_Values[1].f_GetAsType<NStr::CStr>() != "true")
				continue;

			NStr::CStr const &Name = Live.m_Values[0].f_GetAsType<NStr::CStr>();
			for (auto const &Index : _Table.m_Indexes)
			{
				if (Index.f_Name() != Name)
					continue;

				// The replacement must enforce uniqueness for all values the live key considers equal under its collations, operator classes and NULL rules.
				// A full index can enforce the same key over the rows covered by a partial index.
				auto const &LiveColumns = Live.m_Values[2].f_GetAsType<TCPostgresArray<NStr::CStr>>();
				if
				(
					!Index.f_IsUnique()
					|| !Live.m_Values[6].f_GetAsType<bool>()
					|| !fg_PostgresColumnListsEqual(Index.m_Columns, LiveColumns)
					|| !fDeclaredKeyEnforces(LiveColumns, Live.m_Values[5].f_GetAsType<TCPostgresArray<NStr::CStr>>(), Live.m_Values[4].f_GetAsType<bool>())
				)
				{
					co_return fUndeclared(Name, Live.m_Values[3].f_GetAsType<NStr::CStr>());
				}
			}
		}

		// The rebuild gives a column its declared collation, which decides which values compare as equal and how they sort. As for keys, the declaration can
		// replace the database's default collation unless a generated column or CHECK uses the column, which the check above refuses, but another live
		// collation is a rule of the column that the declaration must keep.
		{
			NStr::CStr LiveCollationsSql;
			{
				NStr::CStr::CAppender Appender(LiveCollationsSql);
				Appender += "SELECT attname::text, attcollation::oid::text, COALESCE((SELECT collname::text FROM pg_collation WHERE oid = attcollation), '') "
					"FROM pg_attribute WHERE attnum > 0 AND NOT attisdropped AND attcollation <> 0 "
					"AND attcollation <> (SELECT oid FROM pg_collation WHERE collname = 'default' AND collnamespace = 'pg_catalog'::regnamespace) AND attrelid = "
				;
				Appender += TableReference;
				Appender += "::regclass";
			}

			auto LiveCollations = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(LiveCollationsSql));
			for (auto const &Live : LiveCollations.m_Rows)
			{
				NStr::CStr const &ColumnName = Live.m_Values[0].f_GetAsType<NStr::CStr>();
				for (auto const &Scratch : ScratchColumns.m_Rows)
				{
					if (Scratch.m_Values[0].f_GetAsType<NStr::CStr>() != ColumnName || Scratch.m_Values[4].f_GetAsType<NStr::CStr>() == Live.m_Values[1].f_GetAsType<NStr::CStr>())
						continue;

					co_return DMibErrorDatabaseInstance
						(
							"PostgreSQL table '{}' has column '{}' in collation '{}' that the schema does not declare, and the schema declares collation '{}'; adopting the "
							"table would change how its values compare"_f
							<< _Table.f_Name()
							<< ColumnName
							<< Live.m_Values[2].f_GetAsType<NStr::CStr>()
							<< Scratch.m_Values[5].f_GetAsType<NStr::CStr>()
						)
					;
				}
			}
		}

		co_return {};
	}

	// _StoppedChecks are the CHECKs that the migration's column drops stopped tracking in _pPreviousSchema.
	auto fg_PostgresSyncAdditiveSchema
		(
			NConcurrency::TCActor<CPostgresClientActor> _Client
			, CSqlSchemaVersionDescription _Schema
			, CSqlSchemaVersionDescription const *_pPreviousSchema = nullptr
			, NContainer::TCVector<CPostgresStoppedCheck> _StoppedChecks = {}
		)
		-> NConcurrency::TCFuture<void>
	{
		using namespace NStr;

		// Drop removed indexes first so another table can reuse their names. A child foreign key that depends on a removed standalone unique index
		// makes its drop fail the upgrade, so a version that renames such an index must rebuild its table in a migration, which detaches the key.
		if (_pPreviousSchema)
		{
			for (auto const &Table : _Schema.m_Database.m_Tables)
				co_await fg_PostgresDropRemovedIndexes(_Client, Table, fg_PostgresRemovedIndexes(Table, fg_PostgresFindTable(*_pPreviousSchema, Table.f_Name())));
		}

		// Adopting a parent can drop declared child keys for later recreation, so check every adopted table before the first rebuild.
		// Schema applications hold the migration lock, so only a writer outside them could create a declared table between this check and its rebuild,
		// and such writers must not create the tables a schema declares.
		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			if (_pPreviousSchema && fg_PostgresFindTable(*_pPreviousSchema, Table.f_Name()))
				continue;

			if (!co_await fg_PostgresHasTable(_Client, Table.f_Name()))
				continue;

			co_await fg_PostgresCheckNoUndeclaredColumns(_Client, Table, {});
			co_await fg_PostgresCheckNoUndeclaredConstraints(_Client, Table);
		}

		// The index of a primary key or unique constraint takes the constraint's name, and a table created below can reuse a name that a retained
		// table renames away, so those renames come first.
		// These renames and the early ones in fg_PostgresApplyMigrationOperations run in declaration order and don't follow column renames, so a
		// version that gives a constraint or index a name another table still holds when the rename runs, in a chain, a cycle or after a column
		// rename, fails the upgrade and rolls back. Such a version splits the renames over two migrations.
		if (_pPreviousSchema)
		{
			for (auto const &Table : _Schema.m_Database.m_Tables)
			{
				CSqlTableDescription const *pPreviousTable = fg_PostgresFindTable(*_pPreviousSchema, Table.f_Name());
				if (!pPreviousTable || !co_await fg_PostgresHasTable(_Client, Table.f_Name()))
					continue;

				for (auto const &Constraint : Table.m_Constraints)
				{
					if (Constraint.m_Type != ESqlConstraintType::mc_PrimaryKey && Constraint.m_Type != ESqlConstraintType::mc_Unique)
						continue;

					if (fg_PostgresTableHasConstraint(pPreviousTable, Constraint.f_Name()))
						continue;

					auto pRenamedConstraint = fg_PostgresRenamedConstraint(Table, pPreviousTable, Constraint);
					if (!pRenamedConstraint)
						continue;

					if (!co_await fg_PostgresHasConstraint(_Client, Table.f_Name(), Constraint.f_Name()))
					{
						co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresRenameConstraintSql(Table, pRenamedConstraint->f_Name(), Constraint.f_Name()));
						continue;
					}

					// A migration renames the constraint before its rebuilds when another table declares the old name. Another constraint can hold the new
					// name, such as one that PostgreSQL named after the table's name before a table rename, so the rename is done only when the old name is
					// gone and the constraint of the new name has the declared type and columns.
					if
					(
						co_await fg_PostgresHasConstraint(_Client, Table.f_Name(), pRenamedConstraint->f_Name())
						|| !co_await fg_PostgresLiveKeyConstraintMatches(_Client, Table.f_Name(), Constraint)
					)
					{
						co_return DMibErrorDatabaseInstance
							(
								"PostgreSQL table '{}' has constraint '{}', which is not the constraint '{}' that the schema version renames to that name; drop or rename the "
								"constraint before applying the schema"_f
								<< Table.f_Name()
								<< Constraint.f_Name()
								<< pRenamedConstraint->f_Name()
							)
						;
					}
				}
			}
		}

		// A table dropped outside migrations can still be recorded, although the drop took its referencing keys with it. Adopting a table rebuilds it,
		// which drops its referencing keys as well.
		NContainer::TCSet<NStr::CStr> CreatedTables;

		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			CSqlTableDescription const *pPreviousTable = _pPreviousSchema ? fg_PostgresFindTable(*_pPreviousSchema, Table.f_Name()) : nullptr;
			if (!co_await fg_PostgresHasTable(_Client, Table.f_Name()))
			{
				// A materialized view or sequence can hold the name without appearing in information_schema.tables. Let that collision fail the creation.
				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresCreateTable(Table, false, false));
				CreatedTables[Table.f_Name()];

				for (auto const &Index : Table.m_Indexes)
					co_await fg_PostgresEnsureIndex(_Client, Table, Index, false);

				continue;
			}

			// An untracked table can lack declared constraints. Rebuilding enforces them and aborts if an existing row violates them.
			if (!pPreviousTable)
			{
				auto ChildForeignKeys = co_await fg_PostgresRebuildTable(_Client, Table, {}, {}, _pPreviousSchema ? *_pPreviousSchema : CSqlSchemaVersionDescription(), _Schema, {}, {}, {});
				co_await fg_PostgresRestoreChildForeignKeys(_Client, fg_Move(ChildForeignKeys), _Schema);
				CreatedTables[Table.f_Name()];
				continue;
			}

			if (auto pException = fg_PostgresCheckExistingDefinitionsUnchanged(Table, pPreviousTable))
				co_return fg_Move(pException);

			// A column that an earlier version left out keeps its definition and values, so a version that declares it again with another definition
			// needs a migration that drops it. A rebuild refuses such a column.
			for (auto const &Column : Table.m_Columns)
			{
				if (!co_await fg_PostgresHasColumn(_Client, Table.f_Name(), Column.f_Name()))
				{
					// A required column needs a default even on an empty table, so whether a version upgrades a database doesn't depend on the rows it holds.
					if (!Column.f_IsNullable() && fg_PostgresColumnDefaultSql(Column).f_IsEmpty() && !Column.f_IsPrimaryKey() && !fg_PostgresColumnIsGenerated(Column))
					{
						co_return DMibErrorDatabaseInstance
							(
								NStr::CStr::CFormat("Cannot add required PostgreSQL column '{}.{}' without a default value") << Table.f_Name() << Column.f_Name()
							)
						;
					}

					co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresAlterTableAddColumn(Table, Column));
				}
			}

			// A unique index that the prior schema didn't declare, such as one an adopted table kept, is a rule the schema doesn't own.
			for (auto const &Index : Table.m_Indexes)
			{
				bool bUntracked = true;
				for (auto const &PreviousIndex : pPreviousTable->m_Indexes)
					bUntracked = bUntracked && PreviousIndex.f_Name() != Index.f_Name();

				co_await fg_PostgresEnsureIndex(_Client, Table, Index, bUntracked);
			}

			for (auto const &Constraint : Table.m_Constraints)
			{
				if (Constraint.m_Type == ESqlConstraintType::mc_ForeignKey)
					continue;

				if (fg_PostgresTableHasConstraint(pPreviousTable, Constraint.f_Name()))
					continue;

				// A CHECK that a column drop stopped tracking can still exist, and takes the declared definition. Any other live CHECK of the name is a rule
				// that SQL outside the schema added, which the declaration would replace.
				if (Constraint.m_Type == ESqlConstraintType::mc_Check && co_await fg_PostgresHasConstraint(_Client, Table.f_Name(), Constraint.f_Name()))
				{
					bool bStopped = false;
					for (auto const &StoppedCheck : _StoppedChecks)
						bStopped = bStopped || (StoppedCheck.m_TableName == Table.f_Name() && StoppedCheck.m_Name == Constraint.f_Name());

					if (!bStopped)
					{
						co_return DMibErrorDatabaseInstance
							(
								"PostgreSQL table '{}' has constraint '{}' that the schema does not declare, and the schema version adds a CHECK of that name; drop the "
								"constraint before applying the schema"_f
								<< Table.f_Name()
								<< Constraint.f_Name()
							)
						;
					}

					co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresDropConstraintIfExistsSql(Table, Constraint));
				}

				if (auto pRenamedConstraint = fg_PostgresRenamedConstraint(Table, pPreviousTable, Constraint))
				{
					// Primary key and unique constraints were renamed before the tables were created.
					if (Constraint.m_Type == ESqlConstraintType::mc_Check)
						co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresRenameConstraintSql(Table, pRenamedConstraint->f_Name(), Constraint.f_Name()));

					continue;
				}

				co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresAlterTableAddConstraint(Table, Constraint));
			}
		}

		// Foreign keys require their target tables to exist. Adding keys after all tables supports forward references and cycles.
		for (auto const &Table : _Schema.m_Database.m_Tables)
		{
			CSqlTableDescription const *pPreviousTable = _pPreviousSchema ? fg_PostgresFindTable(*_pPreviousSchema, Table.f_Name()) : nullptr;
			for (auto const &Constraint : Table.m_Constraints)
			{
				if (Constraint.m_Type != ESqlConstraintType::mc_ForeignKey)
					continue;

				// A recorded foreign key can disappear when either table is dropped, so recreating a table makes the live catalog authoritative.
				bool bCheckLive = !_pPreviousSchema || CreatedTables.f_FindEqual(Table.f_Name()) || CreatedTables.f_FindEqual(Constraint.f_ReferencedTable());
				bool bAlreadyPresent = false;
				if (bCheckLive)
				{
					// A live constraint of the name can be another rule that SQL outside the schema added, which skipping the creation would keep instead.
					EPostgresLiveForeignKey LiveForeignKey = co_await fg_PostgresLiveForeignKey(_Client, Table.f_Name(), Constraint);
					if (LiveForeignKey == EPostgresLiveForeignKey::mc_Other)
					{
						co_return DMibErrorDatabaseInstance
							(
								"PostgreSQL table '{}' has constraint '{}', which differs from the foreign key that the schema version declares under that name; drop "
								"the constraint before applying the schema"_f
								<< Table.f_Name()
								<< Constraint.f_Name()
							)
						;
					}

					bAlreadyPresent = LiveForeignKey == EPostgresLiveForeignKey::mc_Declared;
				}
				else
					bAlreadyPresent = fg_PostgresTableHasConstraint(pPreviousTable, Constraint.f_Name());

				if (bAlreadyPresent)
					continue;

				// Recreating either table drops the key under its previous name, so the key is added instead.
				auto pRenamedConstraint = bCheckLive ? nullptr : fg_PostgresRenamedConstraint(Table, pPreviousTable, Constraint);
				if (pRenamedConstraint)
					co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresRenameConstraintSql(Table, pRenamedConstraint->f_Name(), Constraint.f_Name()));
				else
					co_await _Client(&CPostgresClientActor::f_Execute, fg_PostgresAlterTableAddConstraint(Table, Constraint));
			}
		}

		co_return {};
	}

	CPostgresDatabaseBackendActor::CPostgresDatabaseBackendActor(ICSqlSchemaVersions const *_pSchemaVersions, CPostgresDatabaseBackendSettings _Settings)
		: mp_pSchemaVersions(_pSchemaVersions)
		, mp_Schema(_pSchemaVersions->f_Describe())
		, mp_SchemaVersions(_pSchemaVersions->f_DescribeVersions())
		, mp_SchemaMigrations(_pSchemaVersions->f_DescribeMigrations())
		, mp_Settings(fg_Move(_Settings))
		, mp_pPreparedSelectCache(fg_Construct<CPostgresPreparedSelectCache>())
		, mp_pPreparedInsertCache(fg_Construct<CPostgresPreparedInsertCache>())
		, mp_pPreparedUpdateCache(fg_Construct<CPostgresPreparedUpdateCache>())
		, mp_pPreparedDeleteCache(fg_Construct<CPostgresPreparedDeleteCache>())
		, mp_pPreparedUpsertCache(fg_Construct<CPostgresPreparedUpsertCache>())
	{
	}

	CSqlDatabaseBackendCapabilities CPostgresDatabaseBackendActor::f_Capabilities() const
	{
		return
			{
				.m_Dialect = ESqlDialect::mc_SQL1999 | ESqlDialect::mc_SQL2011 | ESqlDialect::mc_SQL2016 | ESqlDialect::mc_SQL2023 | ESqlDialect::mc_Postgres
				, .m_bReadTransactions = true
				, .m_bTransactionalDDL = true
				, .m_bTableRename = true
				, .m_bColumnRename = true
				, .m_bTableRebuild = true
				, .m_bDropColumn = true
				, .m_bForeignKeyEnforcement = true
				, .m_bNumberedPlaceholders = true
				, .m_bMutationReturning = true
				, .m_bUUID = true
				, .m_bDate = true
				, .m_bTimeOfDay = true
				, .m_bTimestamp = true
				, .m_bTimestampTz = true
				, .m_bInterval = true
				, .m_bJSON = true
				, .m_bJSONB = true
				, .m_bArrays = true
				, .m_bUnrecognizedBackend = true
				, .m_bIsolationReadCommitted = true
				, .m_bIsolationRepeatableRead = true
				, .m_bIsolationSerializable = true
			}
		;
	}

	bool fg_PostgresSelectHasModifiers(CSqlPreparedSelectStatementDescription const &_Statement)
	{
		return !_Statement.m_OrderBy.f_IsEmpty() || _Statement.m_LimitOffset.m_bHasLimit || _Statement.m_LimitOffset.m_bHasOffset;
	}

	bool fg_PostgresSelectHasSetOperandModifiers(CSqlPreparedSelectStatementDescription const &_Statement)
	{
		if (_Statement.m_SetOperations.f_IsEmpty())
			return false;

		// The top-level modifiers belong to the left operand, and m_SetOperations describes only the right operands.
		if (fg_PostgresSelectHasModifiers(_Statement))
			return true;

		for (auto const &SetOperation : _Statement.m_SetOperations)
		{
			CSqlPreparedSelectStatementDescription OperandDescription = SetOperation.m_pStatement->f_Describe();
			if (fg_PostgresSelectHasModifiers(OperandDescription))
				return true;
			if (fg_PostgresSelectHasSetOperandModifiers(OperandDescription))
				return true;
		}

		return false;
	}

	NException::CExceptionPointer fg_PostgresValidateSelectStatement(CSqlPreparedSelectStatementDescription const &_Statement)
	{
		if (fg_PostgresSelectHasSetOperandModifiers(_Statement))
			return DMibErrorDatabaseInstance("PostgreSQL set operation operands cannot have ORDER BY, LIMIT, or OFFSET modifiers");

		return {};
	}

	NConcurrency::TCFuture<void> CPostgresDatabaseBackendActor::f_Open()
	{
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();
		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		ConnectionCheckout.f_MarkReusable();

		co_return {};
	}

	NConcurrency::TCFuture<void> CPostgresDatabaseBackendActor::f_ApplySchema()
	{
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		if (auto pException = fg_PostgresValidateSchemaVersions(mp_SchemaVersions))
			co_return fg_Move(pException);
		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		auto Client = ConnectionCheckout.m_Client;

		// A snapshot taken before acquiring the advisory lock would miss a concurrent migration's commit. Read committed lets the reads after the lock see it.
		co_await Client(&CPostgresClientActor::f_BeginTransaction, false, CSqlTransactionSettings{.m_Isolation = ESqlTransactionIsolation::mc_ReadCommitted});

		bool bCommitted = false;
		auto RollbackOnExit = co_await NConcurrency::fg_AsyncDestroy
			(
				[&ConnectionCheckout, &bCommitted]() -> NConcurrency::TCFuture<void>
				{
					// The checkout returns the connection to the pool when it is destroyed, so it has to stay alive until the rollback finishes.
					auto LocalCheckout = fg_Move(ConnectionCheckout);
					bool bCommittedLocal = bCommitted;

					if (!bCommittedLocal && LocalCheckout.m_Client)
					{
						auto RollbackResult = co_await LocalCheckout.m_Client(&CPostgresClientActor::f_RollbackTransaction).f_Wrap();
						if (RollbackResult)
							LocalCheckout.f_MarkReusable();
						else
							NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to roll back schema transaction")(fg_Move(RollbackResult));
					}
					else
						LocalCheckout.f_MarkReusable();

					co_return {};
				}
			)
		;

		// Without the lock, concurrent appliers could read the same version and run the same migration. The lock is scoped to the database and lasts until the transaction ends.
		co_await Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT pg_advisory_xact_lock(hashtext('malterlib_schema_migrations'))"));
		co_await Client(&CPostgresClientActor::f_Execute, fg_PostgresCreateSchemaVersionTableSql());

		auto AppliedVersions = co_await fg_PostgresReadAppliedSchemaVersions(Client);

		if (NException::CExceptionPointer pValidationException = fg_PostgresValidateAppliedSchemaVersions(AppliedVersions, mp_SchemaVersions))
			co_return pValidationException;

		NStr::CStr CurrentSchemaVersionID;
		umint iCurrentSchemaVersion = umint(-1);
		NStr::CStr const *pFirstMissingVersionID = nullptr;
		for (umint iSchemaVersion = 0; iSchemaVersion < mp_SchemaVersions.f_GetLen(); ++iSchemaVersion)
		{
			auto const &SchemaVersion = mp_SchemaVersions[iSchemaVersion];

			bool bApplied = false;
			for (auto const &AppliedVersion : AppliedVersions)
			{
				if (AppliedVersion.m_ID == SchemaVersion.f_ID())
				{
					bApplied = true;
					break;
				}
			}

			if (!bApplied)
			{
				if (!pFirstMissingVersionID)
					pFirstMissingVersionID = &SchemaVersion.f_ID();

				continue;
			}

			// An upgrade resumes from the latest applied version, so an inserted earlier version would never run.
			if (pFirstMissingVersionID)
			{
				co_return DMibErrorDatabaseInstance
					(
						NStr::CStr::CFormat("PostgreSQL schema version '{}' is not applied, but the later version '{}' is") << *pFirstMissingVersionID << SchemaVersion.f_ID()
					)
				;
			}

			CurrentSchemaVersionID = SchemaVersion.f_ID();
			iCurrentSchemaVersion = iSchemaVersion;
		}

		bool bSchemaChanged = CurrentSchemaVersionID != mp_Schema.f_ID();
		if (bSchemaChanged)
		{
			if (CurrentSchemaVersionID.f_IsEmpty())
			{
				co_await fg_PostgresSyncAdditiveSchema(Client, mp_Schema);

				for (umint iSchemaVersion = 0; iSchemaVersion < mp_SchemaVersions.f_GetLen(); ++iSchemaVersion)
					co_await fg_PostgresMarkSchemaVersionApplied(Client, mp_SchemaVersions[iSchemaVersion]);
			}
			else
			{
				for (umint iSchemaVersion = iCurrentSchemaVersion + 1; iSchemaVersion < mp_SchemaVersions.f_GetLen(); ++iSchemaVersion)
				{
					auto const &PreviousSchema = mp_SchemaVersions[iSchemaVersion - 1];
					auto const &NextSchema = mp_SchemaVersions[iSchemaVersion];
					CSqlSchemaVersionDescription PlannedPreviousSchema = PreviousSchema;
					CPostgresPlannedSchemaStorage PlannedSchemaStorage;

					umint iMigration = fg_PostgresFindMigration(mp_SchemaMigrations, PreviousSchema.f_ID(), NextSchema.f_ID());
					if (iMigration != umint(-1))
					{
						auto LiveDroppedChecks = co_await fg_PostgresApplyMigrationOperations(Client, mp_SchemaMigrations[iMigration], PreviousSchema, NextSchema);

						auto const &TargetSchema = mp_SchemaVersions[iSchemaVersion];
						auto const &Operations = mp_SchemaMigrations[iMigration].m_Operations;
						for (umint iOperation = 0; iOperation < Operations.f_GetLen(); ++iOperation)
						{
							fg_PostgresApplyMigrationOperationToPlannedSchema
								(
									PlannedPreviousSchema
									, mp_SchemaMigrations[iMigration]
									, Operations[iOperation]
									, TargetSchema
									, &LiveDroppedChecks[iOperation]
									, PlannedSchemaStorage
								)
							;
						}
					}

					co_await fg_PostgresSyncAdditiveSchema(Client, mp_SchemaVersions[iSchemaVersion], &PlannedPreviousSchema, fg_Move(PlannedSchemaStorage.m_StoppedChecks));
					co_await fg_PostgresMarkSchemaVersionApplied(Client, mp_SchemaVersions[iSchemaVersion]);
				}
			}
		}

		co_await Client(&CPostgresClientActor::f_CommitTransaction);

		bCommitted = true;
		ConnectionCheckout.f_MarkReusable();

		// Checkouts after this see the new generation. A transaction that stays open across f_ApplySchema keeps the statements its connection prepared
		// before, which fail once the schema changes their result type; f_ApplySchema runs before the application starts transactions on the tables it changes.
		if (bSchemaChanged)
			++mp_SchemaGeneration;

		co_return {};
	}

	NConcurrency::TCFuture<void> CPostgresDatabaseBackendActor::f_Insert(CSqlInsertOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		if (_Operation.m_pDescription)
		{
			auto const &Description = *_Operation.m_pDescription;
			auto StatementEntry = fp_EnsurePreparedInsert(&Description);
			auto PostgresValues = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
			if (ConnectionCheckout.m_pPreparedInsertCache->f_Find(&Description))
				co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_ExecutePrepared, StatementEntry.m_Name, fg_Move(PostgresValues));
			else
			{
				co_await ConnectionCheckout.m_Client
					(
						&CPostgresClientActor::f_PrepareStatement
						, StatementEntry.m_Name
						, StatementEntry.m_Sql
						, fg_PostgresValueTypes(StatementEntry.m_Description.m_InsertColumnTypes)
					)
				;
				ConnectionCheckout.m_pPreparedInsertCache->f_Insert(&Description, StatementEntry);
				co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_ExecutePrepared, StatementEntry.m_Name, fg_Move(PostgresValues));
			}
		}
		else
		{
			auto Sql = fg_PostgresInsertSql(_Operation);
			auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
			co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_ExecuteWithParameters, fg_Move(Sql), fg_Move(Values));
		}

		ConnectionCheckout.f_MarkReusable();

		co_return {};
	}

	NConcurrency::TCFuture<umint> CPostgresDatabaseBackendActor::f_InsertMany(CSqlBulkInsertOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		if (!_Operation.m_pDescription)
			co_return DMibErrorDatabaseInstance("PostgreSQL bulk insert requires a prepared insert description");

		auto const &Description = *_Operation.m_pDescription;
		auto StatementEntry = fp_EnsurePreparedInsert(&Description);

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		if (!ConnectionCheckout.m_pPreparedInsertCache->f_Find(&Description))
		{
			co_await ConnectionCheckout.m_Client
				(
					&CPostgresClientActor::f_PrepareStatement
					, StatementEntry.m_Name
					, StatementEntry.m_Sql
					, fg_PostgresValueTypes(StatementEntry.m_Description.m_InsertColumnTypes)
				)
			;
			ConnectionCheckout.m_pPreparedInsertCache->f_Insert(&Description, StatementEntry);
		}

		umint nTotalAffected = co_await ConnectionCheckout.m_Client
			(
				&CPostgresClientActor::f_ExecutePreparedBulk
				, StatementEntry.m_Name
				, fg_PostgresParameterBatchGenerator(fg_Move(_Operation.m_RowBatches), mp_Settings.m_nPipelineLength)
			)
		;

		ConnectionCheckout.f_MarkReusable();

		co_return nTotalAffected;
	}

	NConcurrency::TCFuture<CSqlValue> CPostgresDatabaseBackendActor::f_InsertReturning(CSqlInsertOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		auto Sql = fg_PostgresInsertSql(_Operation);
		auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
		CSqlRowFieldMapping Field;
		Field.m_ColumnName = fg_Move(_Operation.m_ReturningColumnName);
		Field.m_ValueType = _Operation.m_ReturningValueType;

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		CSqlValue Value = co_await fg_PostgresExecuteReturningValue(ConnectionCheckout.m_Client, fg_Move(Sql), fg_Move(Values), fg_Move(Field));

		ConnectionCheckout.f_MarkReusable();

		co_return Value;
	}

	NConcurrency::TCFuture<CSqlValue> CPostgresDatabaseBackendActor::f_UpsertReturning(CSqlUpsertOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		auto Sql = fg_PostgresUpsertSql(_Operation);
		auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
		CSqlRowFieldMapping Field;
		Field.m_ColumnName = fg_Move(_Operation.m_ReturningColumnName);
		Field.m_ValueType = _Operation.m_ReturningValueType;

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		CSqlValue Value = co_await fg_PostgresExecuteReturningValue(ConnectionCheckout.m_Client, fg_Move(Sql), fg_Move(Values), fg_Move(Field));

		ConnectionCheckout.f_MarkReusable();

		co_return Value;
	}

	NConcurrency::TCFuture<umint> CPostgresDatabaseBackendActor::f_Upsert(CSqlUpsertOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		umint nAffected = 0;
		if (_Operation.m_pDescription)
		{
			auto const &Description = *_Operation.m_pDescription;
			auto StatementEntry = fp_EnsurePreparedUpsert(&Description);
			auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
			if (!ConnectionCheckout.m_pPreparedUpsertCache->f_Find(&Description))
			{
				co_await ConnectionCheckout.m_Client
					(
						&CPostgresClientActor::f_PrepareStatement
						, StatementEntry.m_Name
						, StatementEntry.m_Sql
						, fg_PostgresValueTypes(StatementEntry.m_Description.m_InsertColumnTypes)
					)
				;
				ConnectionCheckout.m_pPreparedUpsertCache->f_Insert(&Description, StatementEntry);
			}

			nAffected = co_await fg_PostgresExecutePreparedAffected(ConnectionCheckout.m_Client, StatementEntry.m_Name, fg_Move(Values));
		}
		else
		{
			auto Sql = fg_PostgresUpsertSql(_Operation);
			auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
			nAffected = co_await fg_PostgresExecuteAffected(ConnectionCheckout.m_Client, fg_Move(Sql), fg_Move(Values));
		}

		ConnectionCheckout.f_MarkReusable();

		co_return nAffected;
	}

	NConcurrency::TCFuture<umint> CPostgresDatabaseBackendActor::f_Update(CSqlUpdateOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		umint nAffected = 0;
		if (_Operation.m_pDescription)
		{
			auto const &Description = *_Operation.m_pDescription;
			auto StatementEntry = fp_EnsurePreparedUpdate(&Description);
			auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
			bool bPrepared = ConnectionCheckout.m_pPreparedUpdateCache->f_Find(&Description) != nullptr;
			if (!bPrepared && !fg_PostgresValuesHaveNull(Values))
			{
				co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_PrepareStatement, StatementEntry.m_Name, StatementEntry.m_Sql, fg_PostgresParameterValueTypes(Values));
				ConnectionCheckout.m_pPreparedUpdateCache->f_Insert(&Description, StatementEntry);
				bPrepared = true;
			}

			if (bPrepared)
				nAffected = co_await fg_PostgresExecutePreparedAffected(ConnectionCheckout.m_Client, StatementEntry.m_Name, fg_Move(Values));
			else
				nAffected = co_await fg_PostgresExecuteAffected(ConnectionCheckout.m_Client, StatementEntry.m_Sql, fg_Move(Values));
		}
		else
		{
			auto Sql = fg_PostgresUpdateSql(_Operation);
			auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
			nAffected = co_await fg_PostgresExecuteAffected(ConnectionCheckout.m_Client, fg_Move(Sql), fg_Move(Values));
		}

		ConnectionCheckout.f_MarkReusable();

		co_return nAffected;
	}

	NConcurrency::TCFuture<CSqlValue> CPostgresDatabaseBackendActor::f_UpdateReturning(CSqlUpdateOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		auto Sql = fg_PostgresUpdateSql(_Operation);
		auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
		CSqlRowFieldMapping Field;
		Field.m_ColumnName = fg_Move(_Operation.m_ReturningColumnName);
		Field.m_ValueType = _Operation.m_ReturningValueType;

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		CSqlValue Value = co_await fg_PostgresExecuteReturningValue(ConnectionCheckout.m_Client, fg_Move(Sql), fg_Move(Values), fg_Move(Field));

		ConnectionCheckout.f_MarkReusable();

		co_return Value;
	}

	NConcurrency::TCFuture<umint> CPostgresDatabaseBackendActor::f_Delete(CSqlDeleteOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		umint nAffected = 0;
		if (_Operation.m_pDescription)
		{
			auto const &Description = *_Operation.m_pDescription;
			auto StatementEntry = fp_EnsurePreparedDelete(&Description);
			auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
			bool bPrepared = ConnectionCheckout.m_pPreparedDeleteCache->f_Find(&Description) != nullptr;
			if (!bPrepared && !fg_PostgresValuesHaveNull(Values))
			{
				co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_PrepareStatement, StatementEntry.m_Name, StatementEntry.m_Sql, fg_PostgresParameterValueTypes(Values));
				ConnectionCheckout.m_pPreparedDeleteCache->f_Insert(&Description, StatementEntry);
				bPrepared = true;
			}

			if (bPrepared)
				nAffected = co_await fg_PostgresExecutePreparedAffected(ConnectionCheckout.m_Client, StatementEntry.m_Name, fg_Move(Values));
			else
				nAffected = co_await fg_PostgresExecuteAffected(ConnectionCheckout.m_Client, StatementEntry.m_Sql, fg_Move(Values));
		}
		else
		{
			auto Sql = fg_PostgresDeleteSql(_Operation);
			auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
			nAffected = co_await fg_PostgresExecuteAffected(ConnectionCheckout.m_Client, fg_Move(Sql), fg_Move(Values));
		}

		ConnectionCheckout.f_MarkReusable();

		co_return nAffected;
	}

	NConcurrency::TCFuture<CSqlValue> CPostgresDatabaseBackendActor::f_DeleteReturning(CSqlDeleteOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		auto Sql = fg_PostgresDeleteSql(_Operation);
		auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Values));
		CSqlRowFieldMapping Field;
		Field.m_ColumnName = fg_Move(_Operation.m_ReturningColumnName);
		Field.m_ValueType = _Operation.m_ReturningValueType;

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		CSqlValue Value = co_await fg_PostgresExecuteReturningValue(ConnectionCheckout.m_Client, fg_Move(Sql), fg_Move(Values), fg_Move(Field));

		ConnectionCheckout.f_MarkReusable();

		co_return Value;
	}

	NConcurrency::TCAsyncGenerator<CSqlRowDataBatch> CPostgresDatabaseBackendActor::fs_Select(CPostgresDatabaseBackendActor *_pBackend, CSqlSelectOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await _pBackend->f_CheckDestroyedOnResume();

		auto const &Description = *_Operation.m_pDescription;
		auto StatementEntry = _pBackend->fp_EnsurePreparedSelect(&Description);
		CSqlPreparedSelectStatementDescription const *pStatementDescription = &StatementEntry.m_Description;
		if (auto pException = fg_PostgresValidateSelectStatement(*pStatementDescription))
			co_return pException;

		if (_Operation.m_nResultRowLimit != 0 && !pStatementDescription->m_LimitOffset.m_bHasLimit)
			co_return DMibErrorDatabaseInstance("SELECT specifies a result-row limit but the prepared statement does not declare f_WithLimit()");
		if (_Operation.m_nResultRowOffset != 0 && !pStatementDescription->m_LimitOffset.m_bHasOffset)
			co_return DMibErrorDatabaseInstance("SELECT specifies a result-row offset but the prepared statement does not declare f_WithOffset()");
		auto Sql = StatementEntry.m_Sql;
		auto Mapping = pStatementDescription->m_RowMapping;
		auto Parameters = fg_Move(_Operation.m_Parameters);
		if (pStatementDescription->m_LimitOffset.m_bHasLimit)
			Parameters.f_InsertLast(_Operation.m_nResultRowLimit != 0 ? NPrivate::fg_SqlRowCountParameter(_Operation.m_nResultRowLimit) : TCLimitsInt<int64>::mc_Max);
		if (pStatementDescription->m_LimitOffset.m_bHasOffset)
			Parameters.f_InsertLast(NPrivate::fg_SqlRowCountParameter(_Operation.m_nResultRowOffset));
		auto nRowsPerBatch = _Operation.m_nRowsPerBatch ? _Operation.m_nRowsPerBatch : _pBackend->mp_Settings.m_nSelectRowsPerBatch;
		auto nPipelineLength = _pBackend->mp_Settings.m_nPipelineLength;
		auto ConnectionCheckout = co_await _pBackend->fp_CheckoutConnection();

		auto Values = co_await fg_PostgresValues(fg_Move(Parameters));
		auto Rows = co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_ExecuteRows, fg_Move(Sql), fg_Move(Values), nRowsPerBatch);

		for (auto iBatch = co_await fg_Move(Rows).f_GetPipelinedIterator(nPipelineLength); iBatch; co_await ++iBatch)
		{
			CSqlRowDataBatch Batch;
			for (auto &Row : *iBatch)
				Batch.f_InsertLast(co_await fg_PostgresMapRow(fg_Move(Row), Mapping));

			co_yield fg_Move(Batch);
		}

		ConnectionCheckout.f_MarkReusable();

		co_return {};
	}

	NConcurrency::TCFuture<umint> CPostgresDatabaseBackendActor::fs_Count(CPostgresDatabaseBackendActor *_pBackend, CSqlSelectOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await _pBackend->f_CheckDestroyedOnResume();

		auto const &Description = *_Operation.m_pDescription;
		auto StatementEntry = _pBackend->fp_EnsurePreparedSelect(&Description);
		if (auto pException = fg_PostgresValidateSelectStatement(StatementEntry.m_Description))
			co_return pException;

		auto Sql = StatementEntry.m_CountSql;
		auto Parameters = fg_Move(_Operation.m_Parameters);
		auto ConnectionCheckout = co_await _pBackend->fp_CheckoutConnection();

		auto Values = co_await fg_PostgresValues(fg_Move(Parameters));
		umint Count = co_await fg_PostgresExecuteCount(ConnectionCheckout.m_Client, fg_Move(Sql), fg_Move(Values));
		ConnectionCheckout.f_MarkReusable();

		co_return Count;
	}

	NConcurrency::TCFuture<bool> CPostgresDatabaseBackendActor::fs_Exists(CPostgresDatabaseBackendActor *_pBackend, CSqlSelectOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await _pBackend->f_CheckDestroyedOnResume();

		auto const &Description = *_Operation.m_pDescription;
		auto StatementEntry = _pBackend->fp_EnsurePreparedSelect(&Description);
		if (auto pException = fg_PostgresValidateSelectStatement(StatementEntry.m_Description))
			co_return pException;

		auto Sql = StatementEntry.m_ExistsSql;
		auto Parameters = fg_Move(_Operation.m_Parameters);
		auto ConnectionCheckout = co_await _pBackend->fp_CheckoutConnection();

		auto Values = co_await fg_PostgresValues(fg_Move(Parameters));
		bool bExists = co_await fg_PostgresExecuteExists(ConnectionCheckout.m_Client, fg_Move(Sql), fg_Move(Values));
		ConnectionCheckout.f_MarkReusable();

		co_return bExists;
	}

	NConcurrency::TCAsyncGenerator<CSqlRowDataBatch> CPostgresDatabaseBackendActor::f_Select(CSqlSelectOperation _Operation)
	{
		return fs_Select(this, fg_Move(_Operation));
	}

	NConcurrency::TCFuture<umint> CPostgresDatabaseBackendActor::f_Count(CSqlSelectOperation _Operation)
	{
		return fs_Count(this, fg_Move(_Operation));
	}

	NConcurrency::TCFuture<bool> CPostgresDatabaseBackendActor::f_Exists(CSqlSelectOperation _Operation)
	{
		return fs_Exists(this, fg_Move(_Operation));
	}

	CPostgresPreparedSelectCacheEntry CPostgresDatabaseBackendActor::fp_EnsurePreparedSelect(CSqlSelectOperationDescription const *_pDescription)
	{
		// Identical SQL can decode into different result members, so the description address identifies the row mapping.
		if (CPostgresPreparedSelectCacheEntry const *pEntry = mp_pPreparedSelectCache->f_FindByPointer(_pDescription))
			return *pEntry;

		CPostgresPreparedSelectCacheEntry Entry = fp_GetPreparedSelect(_pDescription);

		if (mp_pPreparedSelectCache.f_GetRefCount() != 1)
			mp_pPreparedSelectCache = fg_Construct<CPostgresPreparedSelectCache>(*mp_pPreparedSelectCache);

		mp_pPreparedSelectCache->f_Insert(_pDescription, Entry);

		return Entry;
	}

	CPostgresPreparedInsertCacheEntry CPostgresDatabaseBackendActor::fp_EnsurePreparedInsert(CSqlInsertOperationDescription const *_pDescription)
	{
		if (CPostgresPreparedInsertCacheEntry const *pEntry = mp_pPreparedInsertCache->f_Find(_pDescription))
			return *pEntry;

		CPostgresPreparedInsertCacheEntry Entry = fp_GetPreparedInsert(_pDescription);

		if (mp_pPreparedInsertCache.f_GetRefCount() != 1)
			mp_pPreparedInsertCache = fg_Construct<CPostgresPreparedInsertCache>(*mp_pPreparedInsertCache);

		mp_pPreparedInsertCache->f_Insert(_pDescription, Entry);

		return Entry;
	}

	// Raw SQL can leave objects or settings that redirect the ORM's unqualified names. Reset the session while preserving cached prepared statements.
	// A SQL PREPARE can keep a name allocated, and closing it with named DEALLOCATE invalidates the client's cache, so the release discards the session state instead.
	NConcurrency::TCFuture<bool> fg_PostgresResetSession(NConcurrency::TCActor<CPostgresClientActor> _Client)
	{
		{
			auto Result = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr("SELECT EXISTS (SELECT 1 FROM pg_prepared_statements WHERE from_sql)")).f_Wrap();
			if (!Result)
			{
				NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to check for SQL prepared statements after raw SQL")(fg_Move(Result));
				co_return false;
			}

			if (Result->m_Rows.f_GetLen() != 1 || Result->m_Rows[0].m_Values[0].f_GetAsType<bool>())
				co_return false;
		}

		for
		(
			ch8 const *pSql :
			{
				"CLOSE ALL"
				, "SET SESSION AUTHORIZATION DEFAULT"
				, "RESET ALL"
				, "UNLISTEN *"
				, "SELECT pg_advisory_unlock_all()"
				, "DISCARD PLANS"
				, "DISCARD TEMP"
				, "DISCARD SEQUENCES"
			}
		)
		{
			auto Result = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr(pSql)).f_Wrap();
			if (!Result)
			{
				NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to reset session after raw SQL")(fg_Move(Result));
				co_return false;
			}
		}

		co_return true;
	}

	NConcurrency::TCFuture<bool> fg_PostgresRawConnectionReusable(NConcurrency::TCActor<CPostgresClientActor> _Client, uint64 _nStatementDropsBefore)
	{
		if (co_await _Client(&CPostgresClientActor::f_IsInTransaction))
			co_return false;

		if (co_await _Client(&CPostgresClientActor::f_GetStatementDropCount) != _nStatementDropsBefore)
			co_return false;

		co_return co_await fg_PostgresResetSession(_Client);
	}

	NConcurrency::TCFuture<umint> CPostgresDatabaseBackendActor::f_ExecuteRaw(CSqlRawOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		if (_Operation.m_BackendRequirement == ESqlRawBackend::mc_SQLite)
			co_return DMibErrorDatabaseInstance("SQLite-specific raw SQL operation cannot run on the PostgreSQL backend");

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		auto Sql = fg_Move(_Operation.m_Sql);
		auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Parameters));
		uint64 nStatementDropsBefore = co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_GetStatementDropCount);
		ConnectionCheckout.f_MarkSessionStateChanged();
		// Discard the rows without decoding so an unsupported value cannot fail a statement that has already committed.
		auto Result = co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_ExecuteWithParametersSkipRows, fg_Move(Sql), fg_Move(Values));
		umint nAffected = 0;
		if (NException::CExceptionPointer pException = fg_PostgresParseAffectedRows(Result, nAffected))
			co_return pException;

		if (co_await fg_PostgresRawConnectionReusable(ConnectionCheckout.m_Client, nStatementDropsBefore))
			ConnectionCheckout.f_MarkReusable();

		co_return nAffected;
	}

	NConcurrency::TCFuture<CSqlRawResult> CPostgresDatabaseBackendActor::f_QueryRaw(CSqlRawOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		if (_Operation.m_BackendRequirement == ESqlRawBackend::mc_SQLite)
			co_return DMibErrorDatabaseInstance("SQLite-specific raw SQL operation cannot run on the PostgreSQL backend");

		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		auto Sql = fg_Move(_Operation.m_Sql);
		auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Parameters));
		uint64 nStatementDropsBefore = co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_GetStatementDropCount);
		ConnectionCheckout.f_MarkSessionStateChanged();
		auto QueryResult = co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_ExecuteWithParameters, fg_Move(Sql), fg_Move(Values));

		if (co_await fg_PostgresRawConnectionReusable(ConnectionCheckout.m_Client, nStatementDropsBefore))
			ConnectionCheckout.f_MarkReusable();

		co_return fg_PostgresRawResult(fg_Move(QueryResult));
	}

	auto fg_PostgresEmptyRawRowStream() -> NConcurrency::TCAsyncGenerator<CSqlRawRowBatch>
	{
		co_return {};
	}

	static auto fg_PostgresRawRowStreamFromIterator
		(
			NConcurrency::TCAsyncGenerator<CPostgresRowStreamItem>::CPipelinedIterator _iItems
			, CPostgresConnectionCheckout _ConnectionCheckout
			, uint64 _nStatementDropsBefore
		)
		-> NConcurrency::TCAsyncGenerator<CSqlRawRowBatch>
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;

		for (; _iItems; co_await ++_iItems)
		{
			CPostgresRowStreamItem Item = fg_Move(*_iItems);
			if (Item.m_Description)
				continue;

			if (Item.m_Rows.f_IsEmpty())
				continue;

			CSqlRawRowBatch Batch;
			Batch.f_Reserve(Item.m_Rows.f_GetLen());
			for (auto &Row : Item.m_Rows)
				Batch.f_InsertLast(fg_PostgresRawRow(fg_Move(Row)));

			co_yield fg_Move(Batch);
		}

		if (co_await fg_PostgresRawConnectionReusable(_ConnectionCheckout.m_Client, _nStatementDropsBefore))
			_ConnectionCheckout.f_MarkReusable();

		co_return {};
	}

	NConcurrency::TCFuture<CSqlRawStream> CPostgresDatabaseBackendActor::f_QueryRawStream(CSqlRawOperation _Operation)
	{
		auto CaptureScope = co_await NConcurrency::g_CaptureExceptions;
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();

		if (_Operation.m_BackendRequirement == ESqlRawBackend::mc_SQLite)
			co_return DMibErrorDatabaseInstance("SQLite-specific raw SQL operation cannot run on the PostgreSQL backend");

		auto nRowsPerBatch = _Operation.m_nRowsPerBatch ? _Operation.m_nRowsPerBatch : mp_Settings.m_nSelectRowsPerBatch;
		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		auto Sql = fg_Move(_Operation.m_Sql);
		auto Values = co_await fg_PostgresValues(fg_Move(_Operation.m_Parameters));

		uint64 nStatementDropsBefore = co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_GetStatementDropCount);
		ConnectionCheckout.f_MarkSessionStateChanged();
		auto Items = co_await ConnectionCheckout.m_Client(&CPostgresClientActor::f_ExecuteRowsStream, fg_Move(Sql), fg_Move(Values), nRowsPerBatch);
		auto iItems = co_await fg_Move(Items).f_GetPipelinedIterator(mp_Settings.m_nPipelineLength);
		if (!iItems)
		{
			// A command without a row description, such as BEGIN, can still leave a transaction open after ReadyForQuery.
			if (co_await fg_PostgresRawConnectionReusable(ConnectionCheckout.m_Client, nStatementDropsBefore))
				ConnectionCheckout.f_MarkReusable();

			co_return CSqlRawStream{.m_Rows = fg_PostgresEmptyRawRowStream()};
		}

		CPostgresRowStreamItem FirstItem = fg_Move(*iItems);
		if (!FirstItem.m_Description)
			co_return DMibErrorDatabaseInstance("PostgreSQL raw stream did not produce a row description before rows");

		co_await ++iItems;

		CSqlRawStream Stream;
		Stream.m_Columns = fg_PostgresRawColumns(*FirstItem.m_Description);
		Stream.m_Rows = fg_PostgresRawRowStreamFromIterator(fg_Move(iItems), fg_Move(ConnectionCheckout), nStatementDropsBefore);

		co_return Stream;
	}

	NConcurrency::TCFuture<CSqlTransactionInterface> CPostgresDatabaseBackendActor::f_BeginTransaction(CSqlTransactionSettings _Settings)
	{
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();
		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		auto Transaction = NConcurrency::fg_ConstructActor<CPostgresTransactionActor>
			(
				false
				, _Settings
				, fg_Move(ConnectionCheckout)
				, mp_Settings.m_nSelectRowsPerBatch
				, mp_Settings.m_nPipelineLength
				, NConcurrency::fg_ThisActor(this)
				, mp_pPreparedSelectCache
				, mp_pPreparedInsertCache
				, mp_pPreparedUpdateCache
				, mp_pPreparedDeleteCache
				, mp_pPreparedUpsertCache
			)
		;
		co_await Transaction(&CPostgresTransactionActor::f_OpenBegin);

		co_return Transaction;
	}

	NConcurrency::TCFuture<CSqlTransactionInterface> CPostgresDatabaseBackendActor::f_BeginReadTransaction(CSqlTransactionSettings _Settings)
	{
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();
		auto ConnectionCheckout = co_await fp_CheckoutConnection();
		auto Transaction = NConcurrency::fg_ConstructActor<CPostgresTransactionActor>
			(
				true
				, _Settings
				, fg_Move(ConnectionCheckout)
				, mp_Settings.m_nSelectRowsPerBatch
				, mp_Settings.m_nPipelineLength
				, NConcurrency::fg_ThisActor(this)
				, mp_pPreparedSelectCache
				, mp_pPreparedInsertCache
				, mp_pPreparedUpdateCache
				, mp_pPreparedDeleteCache
				, mp_pPreparedUpsertCache
			)
		;
		co_await Transaction(&CPostgresTransactionActor::f_OpenBegin);

		co_return Transaction;
	}

	NConcurrency::TCFuture<void> CPostgresDatabaseBackendActor::fp_Destroy()
	{
		auto pDestroyedException = DMibErrorDatabaseInstance("PostgreSQL database backend destroyed while waiting for connection").f_ExceptionPointer();
		for (NConcurrency::TCPromise<void> &Promise : mp_ConnectionPoolWaiters)
			Promise.f_SetException(pDestroyedException);

		mp_ConnectionPoolWaiters.f_Clear();

		NConcurrency::TCFutureVector<void> DestroyFutures;
		for (CPostgresConnectionPoolEntry &Entry : mp_ConnectionPool)
		{
			if (Entry.m_Client)
				fg_Move(Entry.m_Client).f_Destroy() > DestroyFutures;
		}

		co_await NConcurrency::fg_AllDone(DestroyFutures);

		co_return {};
	}

	namespace
	{
		void fg_PostgresClearPreparedCaches(CPostgresConnectionPoolEntry &o_Entry)
		{
			o_Entry.m_PreparedSelectCache.f_Clear();
			o_Entry.m_PreparedInsertCache.f_Clear();
			o_Entry.m_PreparedUpdateCache.f_Clear();
			o_Entry.m_PreparedDeleteCache.f_Clear();
			o_Entry.m_PreparedUpsertCache.f_Clear();
		}

		struct CPostgresSessionRecovery
		{
			uint64 m_nStatementMismatches = 0;
			bool m_bRecovered = false;
			bool m_bStatementsDropped = false; // The server no longer has the statements that the pool entry caches.
		};

		// Returns the session to the state of a new connection, or reports that it can't.
		auto fg_PostgresRecoverSession(NConcurrency::TCActor<CPostgresClientActor> _Client, bool _bSessionStateChanged, uint64 _nStatementMismatchesHandled, fp64 _Timeout)
			-> NConcurrency::TCFuture<CPostgresSessionRecovery>
		{
			CPostgresSessionRecovery Recovery;

			// A socket timeout of zero turns the socket's timeout off, so the command in progress can wait without a limit, and so does this wait.
			NConcurrency::TCAsyncResult<CPostgresSessionState> StateResult;
			if (_Timeout == 0.0)
				StateResult = co_await _Client(&CPostgresClientActor::f_GetSessionState).f_Wrap();
			else
			{
				StateResult = co_await _Client(&CPostgresClientActor::f_GetSessionState)
					.f_Timeout(_Timeout, "Timed out waiting for the PostgreSQL connection to finish its command")
					.f_Wrap()
				;
			}

			if (!StateResult)
			{
				DMibLogWithCategory(PostgreSQL, Info, "Connecting again because the state of a released connection is unknown: {}", StateResult.f_GetExceptionStr());
				co_return Recovery;
			}

			if (!StateResult->m_bConnected)
				co_return Recovery;

			if (StateResult->m_ReadyStatus != EPostgresReadyForQueryStatus::mc_Idle)
			{
				auto RollbackResult = co_await _Client(&CPostgresClientActor::f_RollbackTransaction).f_Wrap();
				if (!RollbackResult)
				{
					DMibLogWithCategory(PostgreSQL, Info, "Connecting again because rolling back a released connection failed: {}", RollbackResult.f_GetExceptionStr());
					co_return Recovery;
				}
			}

			// DISCARD ALL resets the settings to the session defaults, drops temporary tables, closes cursors, releases advisory locks, stops listening
			// and deallocates every statement, which also drops a stale one. It can't run in a transaction block, so it follows the rollback.
			if (_bSessionStateChanged || StateResult->m_nStatementMismatches != _nStatementMismatchesHandled)
			{
				auto DiscardResult = co_await _Client(&CPostgresClientActor::f_Execute, NStr::CStr(_bSessionStateChanged ? "DISCARD ALL" : "DEALLOCATE ALL")).f_Wrap();
				if (!DiscardResult)
				{
					DMibLogWithCategory(PostgreSQL, Info, "Connecting again because resetting a released connection failed: {}", DiscardResult.f_GetExceptionStr());
					co_return Recovery;
				}

				Recovery.m_bStatementsDropped = true;
			}

			Recovery.m_nStatementMismatches = StateResult->m_nStatementMismatches;
			Recovery.m_bRecovered = true;

			co_return Recovery;
		}
	}

	NConcurrency::TCFuture<CPostgresConnectionCheckout> CPostgresDatabaseBackendActor::fp_CheckoutConnection()
	{
		auto CheckDestroy = co_await f_CheckDestroyedOnResume();
		if (mp_Settings.m_ConnectionPoolSize == 0)
			co_return DMibErrorDatabaseInstance("PostgreSQL connection pool size must be at least 1");

		if (mp_Settings.m_nSelectRowsPerBatch == 0)
			co_return DMibErrorDatabaseInstance("PostgreSQL select rows per batch must be at least 1");

		if (mp_Settings.m_nPipelineLength == 0)
			co_return DMibErrorDatabaseInstance("PostgreSQL pipeline length must be at least 1");

		CPostgresConnectionPoolEntry *pEntry = nullptr;

		for (;;)
		{
			pEntry = mp_FreeConnectionPoolEntries.f_Pop();
			if (!pEntry)
			{
				if (mp_ConnectionPool.f_GetLen() >= mp_Settings.m_ConnectionPoolSize)
				{
					co_await mp_ConnectionPoolWaiters.f_InsertLast().f_Future();

					continue;
				}

				pEntry = &mp_ConnectionPool.f_InsertLast();
			}

			// A schema change can invalidate the result type of a cached statement until it is prepared again.
			if (pEntry->m_bConnected && pEntry->m_SchemaGeneration != mp_SchemaGeneration)
			{
				uint64 SchemaGeneration = mp_SchemaGeneration;
				fg_PostgresClearPreparedCaches(*pEntry);
				auto DeallocateResult = co_await pEntry->m_Client(&CPostgresClientActor::f_Execute, NStr::CStr("DEALLOCATE ALL")).f_Wrap();
				if (DeallocateResult)
				{
					// NOLINTNEXTLINE(malterlib-coroutine-actor-reference): The entry is off the free list, and CheckDestroy prevents resumption after the pool actor is destroyed.
					pEntry->m_SchemaGeneration = SchemaGeneration;
				}
				else
				{
					NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to drop prepared statements after a schema change")(fg_Move(DeallocateResult));
					// NOLINTNEXTLINE(malterlib-coroutine-actor-reference): The entry is off the free list, and CheckDestroy prevents resumption after the pool actor is destroyed.
					pEntry->m_bConnected = false;
				}
			}

			if (!pEntry->m_bConnected)
			{
				// If an idle connection closed, its cached statements do not exist on the new session.
				fg_PostgresClearPreparedCaches(*pEntry);
				if (pEntry->m_Client)
					co_await fg_Move(pEntry->m_Client).f_Destroy().f_Wrap() > NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to destroy closed PostgreSQL connection");
				// NOLINTNEXTLINE(malterlib-coroutine-actor-reference): The entry is off the free list, and CheckDestroy prevents resumption after the pool actor is destroyed.
				pEntry->m_Client = fg_CreatePostgresClient();
				pEntry->m_nStatementMismatches = 0;

				uint64 SchemaGeneration = mp_SchemaGeneration;
				auto ConnectResult = co_await pEntry->m_Client(&CPostgresClientActor::f_Connect, mp_Settings.m_ConnectionSettings).f_Wrap();
				if (!ConnectResult)
				{
					// NOLINTNEXTLINE(malterlib-coroutine-actor-reference): The entry is off the free list, and CheckDestroy prevents resumption after the pool actor is destroyed.
					pEntry->m_bConnected = false;
					fg_PostgresClearPreparedCaches(*pEntry);
					co_await fg_Move(pEntry->m_Client).f_Destroy().f_Wrap()
						> NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to destroy PostgreSQL connection after connect failure")
					;
					mp_FreeConnectionPoolEntries.f_InsertLast(pEntry);
					fp_NotifyConnectionAvailable();

					NConcurrency::TCAsyncResult<CPostgresConnectionCheckout> CheckoutResult;
					CheckoutResult.f_SetException(fg_Move(ConnectResult));

					co_return fg_Move(CheckoutResult);
				}

				pEntry->m_bConnected = true;
				pEntry->m_SchemaGeneration = SchemaGeneration;
				co_await fp_WatchConnection(pEntry).f_Wrap() > NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to watch PostgreSQL connection");
			}

			break;
		}

		CPostgresConnectionCheckout Checkout;
		Checkout.m_Client = pEntry->m_Client;
		Checkout.m_pPreparedSelectCache = &pEntry->m_PreparedSelectCache;
		Checkout.m_pPreparedInsertCache = &pEntry->m_PreparedInsertCache;
		Checkout.m_pPreparedUpdateCache = &pEntry->m_PreparedUpdateCache;
		Checkout.m_pPreparedDeleteCache = &pEntry->m_PreparedDeleteCache;
		Checkout.m_pPreparedUpsertCache = &pEntry->m_PreparedUpsertCache;
		Checkout.m_pState = fg_Construct<CPostgresConnectionCheckoutState>();
		Checkout.m_ReleaseSubscription = fp_MakeReleaseSubscription(pEntry, Checkout.m_pState);

		co_return fg_Move(Checkout);
	}

	auto CPostgresDatabaseBackendActor::fp_MakeReleaseSubscription(CPostgresConnectionPoolEntry *_pEntry, NStorage::TCSharedPointer<CPostgresConnectionCheckoutState> const &_pState)
		-> NConcurrency::CActorSubscription
	{
		return NConcurrency::g_ActorSubscription / [this, pEntry = _pEntry, pState = _pState]() -> NConcurrency::TCFuture<void>
			{
				if (pState && pState->m_bReusable && pEntry->m_bConnected)
				{
					mp_FreeConnectionPoolEntries.f_InsertFirst(pEntry);
					fp_NotifyConnectionAvailable();

					co_return {};
				}

				// A checkout not marked reusable, such as one whose operation failed, returns its session to the pool when the session can be made like
				// a new connection. The client reads every response to ReadyForQuery, also what an abandoned command left, and closes the connection
				// when it can't, so a connected session is between commands. The recovery rolls back an open or failed transaction, discards the
				// session state that raw SQL can have left, and drops the cached statements when the server reported a statement that no longer
				// matches (0A000, 26000, 42P05). A closed connection, or a recovery step that fails, connects again.
				if (pEntry->m_bConnected && pEntry->m_Client)
				{
					uint64 SchemaGeneration = mp_SchemaGeneration;
					auto Recovery = co_await fg_PostgresRecoverSession
						(
							pEntry->m_Client
							, pState && pState->m_bSessionStateChanged
							, pEntry->m_nStatementMismatches
							, mp_Settings.m_ConnectionSettings.m_SocketTimeout
						)
					;
					if (Recovery.m_bRecovered && pEntry->m_bConnected)
					{
						if (Recovery.m_bStatementsDropped)
						{
							fg_PostgresClearPreparedCaches(*pEntry);
							pEntry->m_SchemaGeneration = SchemaGeneration;
						}

						pEntry->m_nStatementMismatches = Recovery.m_nStatementMismatches;
						mp_FreeConnectionPoolEntries.f_InsertFirst(pEntry);
						fp_NotifyConnectionAvailable();

						co_return {};
					}
				}

				if (pEntry->m_Client)
					co_await fg_Move(pEntry->m_Client).f_Destroy();

				pEntry->m_bConnected = false;
				fg_PostgresClearPreparedCaches(*pEntry);
				pEntry->m_Client = fg_CreatePostgresClient();
				pEntry->m_nStatementMismatches = 0;
				uint64 SchemaGeneration = mp_SchemaGeneration;
				auto ConnectResult = co_await pEntry->m_Client(&CPostgresClientActor::f_Connect, mp_Settings.m_ConnectionSettings).f_Wrap();
				if (ConnectResult)
				{
					pEntry->m_bConnected = true;
					pEntry->m_SchemaGeneration = SchemaGeneration;
					co_await fp_WatchConnection(pEntry).f_Wrap() > NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to watch PostgreSQL connection");
				}
				else
				{
					co_await fg_Move(pEntry->m_Client).f_Destroy().f_Wrap()
						> NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to destroy PostgreSQL connection after reconnect failure")
					;
					NConcurrency::fg_LogError("PostgreSQL database backend", "Failed to reconnect PostgreSQL connection during release")(fg_Move(ConnectResult));
				}

				mp_FreeConnectionPoolEntries.f_InsertLast(pEntry);
				fp_NotifyConnectionAvailable();

				co_return {};
			}
		;
	}

	// Marks the entry disconnected when its current session closes. The pool reconnects on release or at the next checkout.
	NConcurrency::TCFuture<void> CPostgresDatabaseBackendActor::fp_WatchConnection(CPostgresConnectionPoolEntry *_pEntry)
	{
		uint64 Generation = ++_pEntry->m_ConnectionGeneration;

		return _pEntry->m_Client
			(
				&CPostgresClientActor::f_SetOnConnectionLost
				, NConcurrency::g_ActorFunctorWeak / [pEntry = _pEntry, Generation]() -> NConcurrency::TCFuture<void>
				{
					if (pEntry->m_ConnectionGeneration == Generation)
						pEntry->m_bConnected = false;

					co_return {};
				}
			)
			.f_Call()
		;
	}

	void CPostgresDatabaseBackendActor::fp_NotifyConnectionAvailable()
	{
		if (mp_ConnectionPoolWaiters.f_IsEmpty())
			return;

		mp_ConnectionPoolWaiters.f_PopFirst().f_SetResult();
	}

	CPostgresPreparedSelectCacheEntry CPostgresDatabaseBackendActor::fp_GetPreparedSelect(CSqlSelectOperationDescription const *_pDescription)
	{
		if (CPostgresPreparedSelectCacheEntry const *pEntry = mp_pPreparedSelectCache->f_FindByPointer(_pDescription))
			return *pEntry;

		CPostgresPreparedSelectCacheEntry Entry;
		Entry.m_QueryID = _pDescription->m_QueryID;
		Entry.m_Description = _pDescription->m_pStatement->f_Describe();
		Entry.m_Sql = fg_PostgresSelectSql(Entry.m_Description, _pDescription->m_ParameterTypes.m_nTypes);
		Entry.m_CountSql = fg_PostgresSelectCountSql(Entry.m_Description);
		Entry.m_ExistsSql = fg_PostgresSelectExistsSql(Entry.m_Description);
		Entry.m_Name = fg_PostgresPreparedSelectName(_pDescription->m_QueryID);

		return Entry;
	}

	CPostgresPreparedInsertCacheEntry CPostgresDatabaseBackendActor::fp_GetPreparedInsert(CSqlInsertOperationDescription const *_pDescription)
	{
		if (CPostgresPreparedInsertCacheEntry const *pEntry = mp_pPreparedInsertCache->f_Find(_pDescription))
			return *pEntry;

		CPostgresPreparedInsertCacheEntry Entry;
		Entry.m_QueryID = _pDescription->m_QueryID;
		Entry.m_Description = _pDescription->m_pStatement->f_Describe();
		CSqlInsertOperation Operation;
		Operation.m_TableName = Entry.m_Description.m_TableName;
		Operation.m_pDescription = _pDescription;
		Entry.m_Sql = fg_PostgresInsertSql(Operation);
		Entry.m_Name = fg_PostgresPreparedInsertName(_pDescription->m_QueryID);

		return Entry;
	}

	CPostgresPreparedUpdateCacheEntry CPostgresDatabaseBackendActor::fp_EnsurePreparedUpdate(CSqlUpdateOperationDescription const *_pDescription)
	{
		if (CPostgresPreparedUpdateCacheEntry const *pEntry = mp_pPreparedUpdateCache->f_Find(_pDescription))
			return *pEntry;

		CPostgresPreparedUpdateCacheEntry Entry = fp_GetPreparedUpdate(_pDescription);

		if (mp_pPreparedUpdateCache.f_GetRefCount() != 1)
			mp_pPreparedUpdateCache = fg_Construct<CPostgresPreparedUpdateCache>(*mp_pPreparedUpdateCache);

		mp_pPreparedUpdateCache->f_Insert(_pDescription, Entry);

		return Entry;
	}

	CPostgresPreparedUpdateCacheEntry CPostgresDatabaseBackendActor::fp_GetPreparedUpdate(CSqlUpdateOperationDescription const *_pDescription)
	{
		if (CPostgresPreparedUpdateCacheEntry const *pEntry = mp_pPreparedUpdateCache->f_Find(_pDescription))
			return *pEntry;

		CPostgresPreparedUpdateCacheEntry Entry;
		Entry.m_QueryID = _pDescription->m_QueryID;
		Entry.m_Description = _pDescription->m_pStatement->f_Describe();
		Entry.m_Sql = fg_PostgresUpdateSql(Entry.m_Description);
		Entry.m_Name = fg_PostgresPreparedUpdateName(_pDescription->m_QueryID);

		return Entry;
	}

	CPostgresPreparedDeleteCacheEntry CPostgresDatabaseBackendActor::fp_EnsurePreparedDelete(CSqlDeleteOperationDescription const *_pDescription)
	{
		if (CPostgresPreparedDeleteCacheEntry const *pEntry = mp_pPreparedDeleteCache->f_Find(_pDescription))
			return *pEntry;

		CPostgresPreparedDeleteCacheEntry Entry = fp_GetPreparedDelete(_pDescription);

		if (mp_pPreparedDeleteCache.f_GetRefCount() != 1)
			mp_pPreparedDeleteCache = fg_Construct<CPostgresPreparedDeleteCache>(*mp_pPreparedDeleteCache);

		mp_pPreparedDeleteCache->f_Insert(_pDescription, Entry);

		return Entry;
	}

	CPostgresPreparedDeleteCacheEntry CPostgresDatabaseBackendActor::fp_GetPreparedDelete(CSqlDeleteOperationDescription const *_pDescription)
	{
		if (CPostgresPreparedDeleteCacheEntry const *pEntry = mp_pPreparedDeleteCache->f_Find(_pDescription))
			return *pEntry;

		CPostgresPreparedDeleteCacheEntry Entry;
		Entry.m_QueryID = _pDescription->m_QueryID;
		Entry.m_Description = _pDescription->m_pStatement->f_Describe();
		Entry.m_Sql = fg_PostgresDeleteSql(Entry.m_Description);
		Entry.m_Name = fg_PostgresPreparedDeleteName(_pDescription->m_QueryID);

		return Entry;
	}

	CPostgresPreparedUpsertCacheEntry CPostgresDatabaseBackendActor::fp_EnsurePreparedUpsert(CSqlUpsertOperationDescription const *_pDescription)
	{
		if (CPostgresPreparedUpsertCacheEntry const *pEntry = mp_pPreparedUpsertCache->f_Find(_pDescription))
			return *pEntry;

		CPostgresPreparedUpsertCacheEntry Entry = fp_GetPreparedUpsert(_pDescription);

		if (mp_pPreparedUpsertCache.f_GetRefCount() != 1)
			mp_pPreparedUpsertCache = fg_Construct<CPostgresPreparedUpsertCache>(*mp_pPreparedUpsertCache);

		mp_pPreparedUpsertCache->f_Insert(_pDescription, Entry);

		return Entry;
	}

	CPostgresPreparedUpsertCacheEntry CPostgresDatabaseBackendActor::fp_GetPreparedUpsert(CSqlUpsertOperationDescription const *_pDescription)
	{
		if (CPostgresPreparedUpsertCacheEntry const *pEntry = mp_pPreparedUpsertCache->f_Find(_pDescription))
			return *pEntry;

		CPostgresPreparedUpsertCacheEntry Entry;
		Entry.m_QueryID = _pDescription->m_QueryID;
		Entry.m_Description = _pDescription->m_pStatement->f_Describe();
		Entry.m_Sql = fg_PostgresUpsertSql(Entry.m_Description);
		Entry.m_Name = fg_PostgresPreparedUpsertName(_pDescription->m_QueryID);

		return Entry;
	}
}

namespace NMib::NSQL
{
	// The plan lists the statements of a migration for review and is not runnable as it is: the statements that record versions have unbound
	// parameters, and the plan has no transaction. f_ApplySchema applies migrations.
	NConcurrency::TCWrapped<CSqlSchemaMigrationPlan> fg_PostgresPlanSchemaMigration(ICSqlSchemaVersions const &_SchemaVersions, NStr::CStr const *_pCurrentVersionID)
	{
		using namespace NStr;
		using namespace NPrivate;

		CSqlSchemaMigrationPlan Plan;
		NContainer::TCVector<CSqlSchemaVersionDescription> Versions = _SchemaVersions.f_DescribeVersions();
		NContainer::TCVector<CSqlSchemaMigrationDescription> Migrations = _SchemaVersions.f_DescribeMigrations();
		if (Versions.f_IsEmpty())
			co_return fg_Move(Plan);

		if (auto pException = fg_PostgresValidateSchemaVersions(Versions))
			co_return fg_Move(pException);

		NStr::CStr CurrentVersionID = _pCurrentVersionID ? *_pCurrentVersionID : NStr::CStr();
		umint iCurrentVersion = umint(-1);
		if (!CurrentVersionID.f_IsEmpty())
		{
			for (umint iVersion = 0; iVersion < Versions.f_GetLen(); ++iVersion)
			{
				if (Versions[iVersion].f_ID() == CurrentVersionID)
				{
					iCurrentVersion = iVersion;
					break;
				}
			}

			if (iCurrentVersion == umint(-1))
			{
				Plan.m_Warnings.f_InsertLast("Current schema version '{}' is not present in the compiled schema versions"_f << CurrentVersionID);
				co_return fg_Move(Plan);
			}
		}

		Plan.m_Statements.f_InsertLast(fg_PostgresCreateSchemaVersionTableSql());
		if (CurrentVersionID.f_IsEmpty())
		{
			Plan.m_Statements.f_InsertLast(co_await fg_PostgresSyncAdditiveSchemaStatements(Versions[Versions.f_GetLen() - 1], nullptr));
			for (umint iVersion = 0; iVersion < Versions.f_GetLen(); ++iVersion)
				Plan.m_Statements.f_InsertLast(fg_PostgresInsertSchemaVersionSql());

			co_return fg_Move(Plan);
		}

		if (iCurrentVersion == Versions.f_GetLen() - 1)
			co_return fg_Move(Plan);

		for (umint iVersion = iCurrentVersion + 1; iVersion < Versions.f_GetLen(); ++iVersion)
		{
			auto const &PreviousVersion = Versions[iVersion - 1];
			auto const &NextVersion = Versions[iVersion];
			CSqlSchemaVersionDescription PlannedPreviousVersion = PreviousVersion;
			CPostgresPlannedSchemaStorage PlannedSchemaStorage;
			if (umint iMigration = fg_PostgresFindMigration(Migrations, PreviousVersion.f_ID(), NextVersion.f_ID()); iMigration != umint(-1))
			{
				auto const &Migration = Migrations[iMigration];
				if (auto pException = fg_PostgresValidateRenameAfterRebuild(Migration))
					co_return fg_Move(pException);

				// Later rebuilds can change referenced keys, so restore the captured foreign keys after all migration operations.
				NContainer::TCVector<CPostgresPlannedForeignKey> ForeignKeys;
				for (auto const &Operation : Migration.m_Operations)
				{
					Plan.m_Statements.f_InsertLast(co_await fg_PostgresMigrationOperationStatements(Migration, Operation, NextVersion, &PlannedPreviousVersion, ForeignKeys));
					fg_PostgresApplyMigrationOperationToPlannedSchema(PlannedPreviousVersion, Migration, Operation, NextVersion, nullptr, PlannedSchemaStorage);

					if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_RenameTable)
					{
						for (auto &ForeignKey : ForeignKeys)
						{
							if (ForeignKey.m_Table.f_Name() == *Operation.m_pOldName)
								ForeignKey.m_Table.m_pName = Operation.m_pNewName;
						}
					}
					else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_RenameColumn)
					{
						for (auto &ForeignKey : ForeignKeys)
						{
							if (ForeignKey.m_Table.f_Name() == *Operation.m_pTableName)
								fg_PostgresRenameColumnReference(ForeignKey.m_Constraint.m_Columns, Operation.m_pOldName, Operation.m_pNewName);
						}
					}
					else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_DropColumn)
					{
						// PostgreSQL drops a foreign key with its column.
						for (umint iForeignKey = ForeignKeys.f_GetLen(); iForeignKey-- > 0;)
						{
							auto const &ForeignKey = ForeignKeys[iForeignKey];
							if (ForeignKey.m_Table.f_Name() != *Operation.m_pTableName)
								continue;

							bool bUsesColumn = false;
							for (NStr::CStr const *pColumn : ForeignKey.m_Constraint.m_Columns)
							{
								if (*pColumn == *Operation.m_pOldName)
									bUsesColumn = true;
							}

							if (bUsesColumn)
								ForeignKeys.f_Remove(iForeignKey);
						}
					}
					else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_DropTable)
					{
						for (umint iForeignKey = ForeignKeys.f_GetLen(); iForeignKey-- > 0;)
						{
							if (ForeignKeys[iForeignKey].m_Table.f_Name() == *Operation.m_pTableName)
								ForeignKeys.f_Remove(iForeignKey);
						}
					}
					else if (Operation.m_Type == ESqlSchemaMigrationOperationType::mc_RebuildTable)
					{
						// The additive pass installs the rebuilt table's target foreign keys in place of its captured keys.
						for (umint iForeignKey = ForeignKeys.f_GetLen(); iForeignKey-- > 0;)
						{
							if (ForeignKeys[iForeignKey].m_Table.f_Name() == *Operation.m_pTableName)
								ForeignKeys.f_Remove(iForeignKey);
						}
					}
				}

				// Replay captured keys with intervening renames applied. If the final table declares a constraint with the same name, the additive pass supplies that definition.
				for (auto const &ForeignKey : ForeignKeys)
				{
					if (!fg_PostgresSchemaDeclaresConstraint(NextVersion, ForeignKey.m_Table.f_Name(), ForeignKey.m_Constraint.f_Name()))
						Plan.m_Statements.f_InsertLast(fg_PostgresAlterTableAddConstraint(ForeignKey.m_Table, ForeignKey.m_Constraint));
				}
			}

			Plan.m_Statements.f_InsertLast(co_await fg_PostgresSyncAdditiveSchemaStatements(NextVersion, &PlannedPreviousVersion));
			Plan.m_Statements.f_InsertLast(fg_PostgresInsertSchemaVersionSql());
		}

		co_return fg_Move(Plan);
	}
}
