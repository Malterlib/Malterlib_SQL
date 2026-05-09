// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresDatabase_Migration.h"

namespace NMib::NSQL::NPrivate
{
	// A detached foreign key cannot apply its ON UPDATE action during a backfill. Recreating the key only checks that a parent exists. The
	// child could now match a different row, so require a declared key and a corresponding child update.
	NException::CExceptionPointer fg_PostgresDetachedKeyValuesChangedError(CPostgresChildForeignKey const &_ChildForeignKey, bool _bDeclared)
	{
		using namespace NStr;

		if (!_ChildForeignKey.m_bReferencedValuesChanged || (_bDeclared && _ChildForeignKey.m_bChildUpdated))
			return {};

		return DMibErrorDatabaseInstance
			(
				"PostgreSQL table '{}.{}' has foreign key '{}' ({}) to table '{}'. The migration updates the parent key "
				"while the foreign key is detached. Declare the foreign key and update the child rows in the migration"_f
				<< _ChildForeignKey.m_ChildSchema
				<< _ChildForeignKey.m_ChildTable
				<< _ChildForeignKey.m_Name
				<< _ChildForeignKey.m_Definition
				<< _ChildForeignKey.m_ParentTable
			)
		;
	}

	// _Constraint is the alias for pg_constraint.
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

	// Ask PostgreSQL to quote the column names as it does in pg_get_constraintdef. The caller compares the referenced table separately because
	// its name depends on the search path.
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

	// Resolve the referenced relation before comparing the declared key. The same spelling can identify tables in different schemas.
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

	// An empty _NewName means the migration dropped the column.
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

			// Keep the referenced column names current so later backfills can be checked against the detached key.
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
}
