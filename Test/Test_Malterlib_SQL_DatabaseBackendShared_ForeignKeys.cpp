// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Test_Malterlib_SQL_DatabaseBackendShared.h"
#include "Test_Malterlib_SQL_DatabaseBackendShared_MigrationSchemas.h"

namespace NMib::NSQL::NTest::NDatabaseBackend
{
	constexpr auto gc_FkForwardReferenceDatabase = fg_SqlDatabase(NStr::gc_Str<"fk_forward_database">, gc_FkChildTable, gc_FkParentTable);
	constexpr auto gc_FkForwardReferenceSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"fk_forward_0001">, gc_FkForwardReferenceDatabase);
	constexpr auto gc_FkForwardReferenceSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_FkForwardReferenceSchemaVersion));

	constexpr auto gc_FkParentDroppedDatabase = fg_SqlDatabase(NStr::gc_Str<"fk_database">, gc_FkChildWithoutForeignKeyTable);
	constexpr auto gc_FkParentDroppedSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"fk_0002">, gc_FkParentDroppedDatabase);
	constexpr auto gc_FkParentDropSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_FkVersion1SchemaVersion)
			, fg_SqlSchemaMigration(gc_FkParentDroppedSchemaVersion, fg_SqlDropTable(NStr::gc_Str<"fk_parent">))
		)
	;

	// A self-reference belongs to the rebuilt table and must be restored only once.
	struct CSelfRefRow
	{
		int64 m_ID = 0;
		NStorage::TCOptional<int64> m_ParentID;
	};

	constexpr auto gc_SelfRefTable = fg_SqlTable<CSelfRefRow>
		(
			NStr::gc_Str<"self_ref">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CSelfRefRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"parent_id">, &CSelfRefRow::m_ParentID)
			)
			, fg_SqlIndexes(fg_SqlIndex<&CSelfRefRow::m_ParentID>(NStr::gc_Str<"self_ref_parent_id">))
			, fg_SqlConstraints
			(
				fg_SqlForeignKey<&CSelfRefRow::m_ParentID>
				(
					NStr::gc_Str<"self_ref_parent_fk">
					, fg_SqlReferences(NStr::gc_Str<"self_ref">, NStr::gc_Str<"id">)
					, ESqlForeignKeyAction::mc_Cascade
				)
			)
		)
	;

	constexpr auto gc_InsertSelfRef = fg_SqlPreparedInsert(gc_SelfRefTable);
	constexpr auto gc_SelectSelfRefByParent = fg_SqlPreparedSelect(gc_SelfRefTable).f_Where(fg_SqlParamEq<&CSelfRefRow::m_ParentID>());

	constexpr auto gc_SelfRefDatabase = fg_SqlDatabase(NStr::gc_Str<"self_ref_database">, gc_SelfRefTable);
	constexpr auto gc_SelfRefVersion1SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"self_ref_0001">, gc_SelfRefDatabase);
	constexpr auto gc_SelfRefVersion2SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"self_ref_0002">, gc_SelfRefDatabase);
	constexpr auto gc_SelfRefVersion1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_SelfRefVersion1SchemaVersion));
	constexpr auto gc_SelfRefRebuildSchemaVersions = fg_SqlSchemaVersions
		(
			fg_SqlSchemaMigration(gc_SelfRefVersion1SchemaVersion)
			, fg_SqlSchemaMigration(gc_SelfRefVersion2SchemaVersion, fg_SqlRebuildTable(NStr::gc_Str<"self_ref">))
		)
	;

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseForeignKeyRebuildMigration(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_FkVersion1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.template f_Insert<gc_InsertFkParent>(NStr::CStr("parent"));
			co_await Version1Database.template f_Insert<gc_InsertFkChild>(int64(1));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_FkParentRebuildSchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("Child foreign key bound to rebuilt parent") -> NConcurrency::TCFuture<void>
		{
			umint nChildren = co_await Version2Database.template f_Count<gc_SelectFkChildByParent>(int64(1));
			DMibExpect(nChildren, ==, umint(1))(ETestFlag_Aggregated);

			co_await Version2Database.template f_Insert<gc_InsertFkChild>(int64(1));

			auto OrphanResult = co_await Version2Database.template f_Insert<gc_InsertFkChild>(int64(999999)).f_Wrap();
			DMibExpect(bool(OrphanResult), ==, false)(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	// The upgraded and freshly created databases should have the same child foreign keys.
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseParentRebuildChildForeignKeyChanges(FCreateBackend _fCreateBackend)
	{
		{
			DMibTestPath("Child foreign key the target leaves out");

			{
				CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_FkVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();

				co_await Version1Database.template f_Insert<gc_InsertFkParent>(NStr::CStr("parent"));
				co_await Version1Database.template f_Insert<gc_InsertFkChild>(int64(1));
			}

			CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_FkChildKeyOmittedAfterParentRebuildSchemaVersions));
			co_await Version2Database.f_Open();

			auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
			DMibExpect(bool(ApplyResult), ==, false);
			if (!ApplyResult)
			{
				NStr::CStr Error = ApplyResult.f_GetExceptionStr();
				DMibExpect(Error.f_Find("fk_child_parent_fk") >= aint(0), ==, true);
				DMibExpect(Error.f_Find("no longer declared") >= aint(0), ==, true);
			}

			co_await Version2Database.f_ExecuteRaw(NStr::CStr("DROP TABLE fk_child"));
			co_await Version2Database.f_ExecuteRaw(NStr::CStr("DROP TABLE fk_parent"));
			co_await Version2Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
		}

		{
			DMibTestPath("Child foreign key the target renames");

			{
				CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_FkVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();

				co_await Version1Database.template f_Insert<gc_InsertFkParent>(NStr::CStr("parent"));
				co_await Version1Database.template f_Insert<gc_InsertFkChild>(int64(1));
			}

			CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_FkChildKeyRenamedAfterParentRebuildSchemaVersions));
			co_await Version2Database.f_Open();
			co_await Version2Database.f_ApplySchema();

			umint nChildren = co_await Version2Database.template f_Count<gc_SelectFkChildByParent>(int64(1));
			DMibExpect(nChildren, ==, umint(1));

			auto OrphanResult = co_await Version2Database.template f_Insert<gc_InsertFkChild>(int64(999999)).f_Wrap();
			DMibExpect(bool(OrphanResult), ==, false);
		}

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRecreatedTableForeignKeys(FCreateBackend _fCreateBackend, NStr::CStr _DropParentSql)
	{
		struct CDropCase
		{
			ch8 const *m_pName;
			NStr::CStr m_DropSql;
			bool m_bInsertChild;
		};

		CDropCase const Cases[] =
			{
				{"Dropped child", NStr::CStr("DROP TABLE fk_child"), true}
				, {"Dropped parent", _DropParentSql, false}
			}
		;

		for (auto const &Case : Cases)
		{
			DMibTestPath(NStr::CStr(Case.m_pName));

			{
				CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_FkVersion1SchemaVersions));
				co_await Version1Database.f_Open();
				co_await Version1Database.f_ApplySchema();

				if (Case.m_bInsertChild)
				{
					co_await Version1Database.template f_Insert<gc_InsertFkParent>(NStr::CStr("parent"));
					co_await Version1Database.template f_Insert<gc_InsertFkChild>(int64(1));
				}

				co_await Version1Database.f_ExecuteRaw(fg_TempCopy(Case.m_DropSql));
			}

			CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_FkUnchangedUpgradeSchemaVersions));
			co_await Version2Database.f_Open();
			co_await Version2Database.f_ApplySchema();

			if (!Case.m_bInsertChild)
				co_await Version2Database.template f_Insert<gc_InsertFkParent>(NStr::CStr("parent"));

			co_await Version2Database.template f_Insert<gc_InsertFkChild>(int64(1));

			auto OrphanResult = co_await Version2Database.template f_Insert<gc_InsertFkChild>(int64(999999)).f_Wrap();
			DMibExpect(bool(OrphanResult), ==, false);

			co_await Version2Database.f_ExecuteRaw(NStr::CStr("DROP TABLE fk_child"));
			co_await Version2Database.f_ExecuteRaw(NStr::CStr("DROP TABLE fk_parent"));
			co_await Version2Database.f_ExecuteRaw(NStr::CStr("DELETE FROM schema_migrations"));
		}

		co_return {};
	}

	// An empty child can pass the foreign key check even when its parent is missing.
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropReferencedTable(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_FkVersion1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_FkParentDropSchemaVersions));
		co_await Version2Database.f_Open();

		// SQLite still tracks the child's key after the parent disappears. PostgreSQL rejects the drop while the child references the parent.
		auto ApplyResult = co_await Version2Database.f_ApplySchema().f_Wrap();
		DMibExpect(bool(ApplyResult), ==, false);
		if (!ApplyResult)
		{
			NStr::CStr Error = ApplyResult.f_GetExceptionStr();
			DMibExpect(Error.f_Find("fk_parent") >= aint(0) || Error.f_Find("fk_child_parent_fk") >= aint(0), ==, true);
		}

		co_await Version2Database.f_ExecuteRaw(NStr::CStr("INSERT INTO fk_parent (name) VALUES ('parent')"));
		co_await Version2Database.f_ExecuteRaw(NStr::CStr("INSERT INTO fk_child (parent_id) VALUES (1)"));

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseForeignKeyOrderingSchema(FCreateBackend _fCreateBackend)
	{
		// PostgreSQL resolves the parent when creating the foreign key, but the declaration lists the child first.
		CSqlDatabaseClient Database(_fCreateBackend(&gc_FkForwardReferenceSchemaVersions));
		co_await Database.f_Open();
		co_await Database.f_ApplySchema();

		DMibTestCategory("Forward foreign-key reference schema applies and enforces") -> NConcurrency::TCFuture<void>
		{
			co_await Database.template f_Insert<gc_InsertFkParent>(NStr::CStr("parent"));
			co_await Database.template f_Insert<gc_InsertFkChild>(int64(1));

			umint nChildren = co_await Database.template f_Count<gc_SelectFkChildByParent>(int64(1));
			DMibExpect(nChildren, ==, umint(1))(ETestFlag_Aggregated);

			auto OrphanResult = co_await Database.template f_Insert<gc_InsertFkChild>(int64(999999)).f_Wrap();
			DMibExpect(bool(OrphanResult), ==, false)(ETestFlag_Aggregated);

			co_return {};
		};

		DMibTestCategory("Schema tracking records the database name") -> NConcurrency::TCFuture<void>
		{
			CSqlRawResult Result = co_await Database.f_QueryRaw(NStr::CStr("SELECT name FROM schema_migrations WHERE id = 'fk_forward_0001'"));
			DMibExpect(Result.m_Rows.f_GetLen(), ==, umint(1))(ETestFlag_Aggregated);
			if (Result.m_Rows.f_GetLen() == 1 && Result.m_Rows[0].m_Values.f_GetLen() == 1)
				DMibExpect(Result.m_Rows[0].m_Values[0].f_GetAsType<NStr::CStr>(), ==, NStr::CStr("fk_forward_database"))(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseSelfReferentialForeignKeyRebuildMigration(FCreateBackend _fCreateBackend)
	{
		{
			CSqlDatabaseClient Version1Database(_fCreateBackend(&gc_SelfRefVersion1SchemaVersions));
			co_await Version1Database.f_Open();
			co_await Version1Database.f_ApplySchema();

			co_await Version1Database.template f_Insert<gc_InsertSelfRef>(NStorage::TCOptional<int64>());
			co_await Version1Database.template f_Insert<gc_InsertSelfRef>(NStorage::TCOptional<int64>(int64(1)));
		}

		CSqlDatabaseClient Version2Database(_fCreateBackend(&gc_SelfRefRebuildSchemaVersions));
		co_await Version2Database.f_Open();
		co_await Version2Database.f_ApplySchema();

		DMibTestCategory("Self foreign key preserved across rebuild") -> NConcurrency::TCFuture<void>
		{
			umint nChildren = co_await Version2Database.template f_Count<gc_SelectSelfRefByParent>(int64(1));
			DMibExpect(nChildren, ==, umint(1))(ETestFlag_Aggregated);

			co_await Version2Database.template f_Insert<gc_InsertSelfRef>(NStorage::TCOptional<int64>(int64(1)));

			auto OrphanResult = co_await Version2Database.template f_Insert<gc_InsertSelfRef>(NStorage::TCOptional<int64>(int64(999999))).f_Wrap();
			DMibExpect(bool(OrphanResult), ==, false)(ETestFlag_Aggregated);

			co_return {};
		};

		co_return {};
	}
}
