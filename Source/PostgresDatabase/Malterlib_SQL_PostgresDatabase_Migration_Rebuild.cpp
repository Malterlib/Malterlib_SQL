// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresDatabase_Migration.h"

namespace NMib::NSQL::NPrivate
{
	// _PlannedTable is null for adoption.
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

		// Lock the referenced table and its children before reading their definitions. A lock on the parent alone cannot prevent a concurrent
		// change to a child's foreign key.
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

			// Lock each sequence before copying its state and grants. LOCK TABLE cannot lock a sequence. Renaming it and renaming it back holds
			// an exclusive lock and updates the catalog row, which can expose a concurrent grant or revocation.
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

		// A scratch name may belong to a user table. Let a collision abort the rename and the transaction restore the original table.
		NStr::CStr OldTableName = fg_PostgresRebuildScratchTableName(_Table.f_Name());

		NStr::CStr TableLiteral = fg_PostgresTableReference(_Table.f_Name());

		// Dropping the original table drops its indexes, triggers and privileges. Capture them while they still refer to that table.
		// Recreate the declared indexes and constraints from the schema.
		NContainer::TCVector<NStr::CStr> RestoreStatements;
		CPostgresRebuildUntrackedObjects UntrackedObjects;
		UntrackedObjects.m_ChildForeignKeys = ChildForeignKeys;
		UntrackedObjects.m_DetachedForeignKeys = fg_Move(_DetachedForeignKeys);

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

				// A dropped column can occur only in the predicate or an expression. The index still depends on it.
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
		// Restore ownership and grants because the new table inherits the migration role's defaults. Avoid concurrent changes to table or
		// column grants on servers where GRANT and REVOKE do not take the table lock.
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

		// Applications can refer to sequences by name. Restore the original names after dropping the old table frees them.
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
						NStr::CStr::CFormat("PostgreSQL table '{}' fills column '{}' from sequence '{}.{}' in another schema. The rebuild cannot preserve that sequence")
						<< _Table.f_Name()
						<< Column.f_Name()
						<< OldSchema
						<< OldName
					)
				;
			}

			SequenceNamesByColumn[Column.f_Name()] = Result.m_Rows[0];
		}

		// Applications can refer to NOT NULL constraints by name. A generated name on the replacement may differ from the live name.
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

		// Referenced tables may be missing until the backend creates the remaining tables. Defer foreign keys until then.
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
			if (fg_PostgresColumnIsGenerated(Column))
				continue;

			if (co_await fg_PostgresHasColumn(_Client, OldTableName, Column.f_Name()))
				ExistingColumns.f_InsertLast(&Column.f_Name());
		}

		// Later operations can read these columns before dropping them. Preserve their live types, collations and current values, including the
		// values of generated columns.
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

			// Use temporary names because another NOT NULL constraint on the replacement can already have the desired name.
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

		// A dependent view would follow the renamed table and block its removal. Drop such views before f_ApplySchema and recreate them
		// afterward.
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
}
