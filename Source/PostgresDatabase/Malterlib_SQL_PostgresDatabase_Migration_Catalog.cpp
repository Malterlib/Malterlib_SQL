// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresDatabase_Migration.h"

namespace NMib::NSQL::NPrivate
{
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
		// A partition's inherited foreign key cannot be dropped separately.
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

	NConcurrency::TCFuture<void> fg_PostgresExecuteGeneratedStatements(NConcurrency::TCActor<CPostgresClientActor> _Client, NStr::CStr _Sql)
	{
		auto Result = co_await _Client(&CPostgresClientActor::f_Execute, fg_Move(_Sql));
		for (auto const &Row : Result.m_Rows)
			co_await _Client(&CPostgresClientActor::f_Execute, Row.m_Values[0].f_GetAsType<NStr::CStr>());

		co_return {};
	}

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

	// A scratch table has its own sequence. Normalize only a direct call to nextval on the column's own sequence so differences in more complex
	// defaults remain visible.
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

	// Return the index name separately to pair live and scratch indexes. Strip the CREATE INDEX prefix for the definition comparison
	// because the scratch table has a different qualified name. Before PostgreSQL 15, pg_get_indexdef names the temporary schema of the session itself
	// instead of pg_temp.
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
				"CASE WHEN Table_.relnamespace = pg_my_temp_schema() AND current_setting('server_version_num')::integer >= 150000 THEN 'pg_temp' "
				"ELSE Table_.relnamespace::regnamespace::text END, quote_ident(Table_.relname)) AS Prefix_) AS Text_ "
				"WHERE NOT EXISTS (SELECT 1 FROM pg_constraint WHERE contype IN ('p', 'u', 'x') AND conindid = Index_.indexrelid) AND Index_.indrelid = "
			;
			Appender += _TableReference;
			Appender += "::regclass";
		}

		return Sql;
	}

	// An empty name means the operations drop the table.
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

	// Record the OID for nondeterministic collations because they can equate distinct strings. An empty string denotes a deterministic
	// collation.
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

	// Compare types as format_type reports them, including modifiers. Assignment casts during the copy can round or truncate values.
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
}
