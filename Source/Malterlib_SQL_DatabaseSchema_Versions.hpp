// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

namespace NMib::NSQL
{
	inline constexpr CSqlSchemaRenameTable::CSqlSchemaRenameTable(NStr::CStr const *_pOldName, NStr::CStr const *_pNewName)
		: m_pOldName(_pOldName)
		, m_pNewName(_pNewName)
	{
	}

	inline CSqlSchemaMigrationOperationDescription CSqlSchemaRenameTable::f_Describe() const
	{
		return
			{
				.m_Type = ESqlSchemaMigrationOperationType::mc_RenameTable
				, .m_pOldName = m_pOldName
				, .m_pNewName = m_pNewName
			}
		;
	}

	inline constexpr CSqlSchemaRenameColumn::CSqlSchemaRenameColumn(NStr::CStr const *_pTableName, NStr::CStr const *_pOldName, NStr::CStr const *_pNewName)
		: m_pTableName(_pTableName)
		, m_pOldName(_pOldName)
		, m_pNewName(_pNewName)
	{
	}

	inline CSqlSchemaMigrationOperationDescription CSqlSchemaRenameColumn::f_Describe() const
	{
		return
			{
				.m_Type = ESqlSchemaMigrationOperationType::mc_RenameColumn
				, .m_pTableName = m_pTableName
				, .m_pOldName = m_pOldName
				, .m_pNewName = m_pNewName
			}
		;
	}

	inline constexpr CSqlSchemaRebuildTable::CSqlSchemaRebuildTable(NStr::CStr const *_pTableName)
		: m_pTableName(_pTableName)
	{
	}

	inline CSqlSchemaMigrationOperationDescription CSqlSchemaRebuildTable::f_Describe() const
	{
		return
			{
				.m_Type = ESqlSchemaMigrationOperationType::mc_RebuildTable
				, .m_pTableName = m_pTableName
			}
		;
	}

	inline constexpr CSqlSchemaDropTable::CSqlSchemaDropTable(NStr::CStr const *_pTableName)
		: m_pTableName(_pTableName)
	{
	}

	inline CSqlSchemaMigrationOperationDescription CSqlSchemaDropTable::f_Describe() const
	{
		return
			{
				.m_Type = ESqlSchemaMigrationOperationType::mc_DropTable
				, .m_pTableName = m_pTableName
			}
		;
	}

	inline constexpr CSqlSchemaDropColumn::CSqlSchemaDropColumn(NStr::CStr const *_pTableName, NStr::CStr const *_pColumnName)
		: m_pTableName(_pTableName)
		, m_pColumnName(_pColumnName)
	{
	}

	inline CSqlSchemaMigrationOperationDescription CSqlSchemaDropColumn::f_Describe() const
	{
		return
			{
				.m_Type = ESqlSchemaMigrationOperationType::mc_DropColumn
				, .m_pTableName = m_pTableName
				, .m_pOldName = m_pColumnName
			}
		;
	}

	inline constexpr CSqlSchemaUpdateColumnSql::CSqlSchemaUpdateColumnSql(NStr::CStr const *_pTableName, NStr::CStr const *_pColumnName, NStr::CStr const *_pSql)
		: m_pTableName(_pTableName)
		, m_pColumnName(_pColumnName)
		, m_pSql(_pSql)
	{
	}

	inline CSqlSchemaMigrationOperationDescription CSqlSchemaUpdateColumnSql::f_Describe() const
	{
		return
			{
				.m_Type = ESqlSchemaMigrationOperationType::mc_UpdateColumnSql
				, .m_pTableName = m_pTableName
				, .m_pNewName = m_pColumnName
				, .m_pSql = m_pSql
			}
		;
	}

	template <ESqlDialect t_Dialect, typename ...tp_CTables>
	constexpr TCSqlDatabase<t_Dialect, tp_CTables...>::TCSqlDatabase(NStr::CStr const *_pName, CTables _Tables)
		: m_pName(_pName)
		, m_Tables(_Tables)
	{
	}

	template <ESqlDialect t_Dialect, typename ...tp_CTables>
	constexpr NStr::CStr const &TCSqlDatabase<t_Dialect, tp_CTables...>::f_Name() const
	{
		return *m_pName;
	}

	template <ESqlDialect t_Dialect, typename ...tp_CTables>
	CSqlDatabaseDescription TCSqlDatabase<t_Dialect, tp_CTables...>::f_Describe() const
	{
		CSqlDatabaseDescription Description;
		Description.m_pDatabase = this;
		Description.m_pName = m_pName;
		Description.m_nTables = mc_nTables;
		Description.m_Tables = f_DescribeTables();

		return Description;
	}

	template <ESqlDialect t_Dialect, typename ...tp_CTables>
	template <typename tf_FFunctor>
	constexpr decltype(auto) TCSqlDatabase<t_Dialect, tp_CTables...>::f_ForEachTable(tf_FFunctor &&_fFunctor) const
	{
		return NStorage::fg_TupleApply
			(
				[&](auto const & ...p_Tables) -> decltype(auto)
				{
					return fg_Forward<tf_FFunctor>(_fFunctor)(p_Tables...);
				}
				, m_Tables
			)
		;
	}

	template <ESqlDialect t_Dialect, typename ...tp_CTables>
	NContainer::TCVector<CSqlTableDescription> TCSqlDatabase<t_Dialect, tp_CTables...>::f_DescribeTables() const
	{
		NContainer::TCVector<CSqlTableDescription> Descriptions;
		f_ForEachTable
			(
				[&](tp_CTables const & ...p_Tables)
				{
					(
						[&]
						{
							Descriptions.f_InsertLast(p_Tables.f_Describe());
						}
						()
						, ...
					);
				}
			)
		;

		return Descriptions;
	}

	template <typename t_CDatabase>
	constexpr TCSqlSchemaVersion<t_CDatabase>::TCSqlSchemaVersion(NStr::CStr const *_pID, CDatabase _Database)
		: m_pID(_pID)
		, m_Database(_Database)
	{
	}

	template <typename t_CDatabase>
	constexpr NStr::CStr const &TCSqlSchemaVersion<t_CDatabase>::f_ID() const
	{
		return *m_pID;
	}

	template <typename t_CDatabase>
	constexpr t_CDatabase const &TCSqlSchemaVersion<t_CDatabase>::f_Database() const
	{
		return m_Database;
	}

	template <typename t_CDatabase>
	CSqlSchemaVersionDescription TCSqlSchemaVersion<t_CDatabase>::f_Describe() const
	{
		CSqlDatabaseDescription DatabaseDescription = m_Database.f_Describe();
		NStr::CStr Checksum = fg_SqlSchemaVersionChecksum(*m_pID, DatabaseDescription);

		return
			{
				.m_pSchema = this
				, .m_pID = m_pID
				, .m_pDatabaseName = &m_Database.f_Name()
				, .m_Checksum = fg_Move(Checksum)
				, .m_nTables = t_CDatabase::mc_nTables
				, .m_Database = fg_Move(DatabaseDescription)
			}
		;
	}

	template <typename t_CSchemaVersion, typename ...tp_COperations>
	constexpr TCSqlSchemaMigration<t_CSchemaVersion, tp_COperations...>::TCSqlSchemaMigration(CSchemaVersion _SchemaVersion, COperations _Operations)
		: m_SchemaVersion(_SchemaVersion)
		, m_Operations(_Operations)
	{
	}

	template <typename t_CSchemaVersion, typename ...tp_COperations>
	template <typename tf_FFunctor>
	constexpr decltype(auto) TCSqlSchemaMigration<t_CSchemaVersion, tp_COperations...>::f_ForEachOperation(tf_FFunctor &&_fFunctor) const
	{
		return NStorage::fg_TupleApply
			(
				[&](auto const & ...p_Operations) -> decltype(auto)
				{
					return fg_Forward<tf_FFunctor>(_fFunctor)(p_Operations...);
				}
				, m_Operations
			)
		;
	}

	// Include migration operations so that changing an applied migration is detectable even when the resulting schema stays the same.
	template <typename t_CSchemaVersion, typename ...tp_COperations>
	CSqlSchemaVersionDescription TCSqlSchemaMigration<t_CSchemaVersion, tp_COperations...>::f_DescribeVersion() const
	{
		using namespace NStr;

		CSqlSchemaVersionDescription Description = m_SchemaVersion.f_Describe();
		if constexpr (sizeof...(tp_COperations) > 0)
		{
			Description.m_Checksum += "ops:{};"_f << sizeof...(tp_COperations);
			auto fAppendName = [&](NStr::CStr const *_pName)
				{
					fg_SqlAppendChecksumString(Description.m_Checksum, _pName ? *_pName : NStr::gc_Str<"">.m_Str);
				}
			;
			f_ForEachOperation
				(
					[&](tp_COperations const & ...p_Operations)
					{
						(
							[&]
							{
								CSqlSchemaMigrationOperationDescription Operation = p_Operations.f_Describe();
								Description.m_Checksum += "op:{};"_f << uint8(Operation.m_Type);
								fAppendName(Operation.m_pTableName);
								fAppendName(Operation.m_pOldName);
								fAppendName(Operation.m_pNewName);
								fAppendName(Operation.m_pSql);
							}
							()
							, ...
						);
					}
				)
			;
		}

		return Description;
	}

	template <typename t_CSchemaVersion, typename ...tp_COperations>
	CSqlSchemaMigrationDescription TCSqlSchemaMigration<t_CSchemaVersion, tp_COperations...>::f_DescribeMigration(NStr::CStr const *_pFromVersionID) const
	{
		CSqlSchemaMigrationDescription Description;
		Description.m_pFromVersionID = _pFromVersionID;
		Description.m_pToVersionID = &m_SchemaVersion.f_ID();

		f_ForEachOperation
			(
				[&](tp_COperations const & ...p_Operations)
				{
					(
						[&]
						{
							Description.m_Operations.f_InsertLast(p_Operations.f_Describe());
						}
						()
						, ...
					);
				}
			)
		;

		return Description;
	}

	template <typename ...tp_CMigrations>
	constexpr TCSqlSchemaMigrations<tp_CMigrations...>::TCSqlSchemaMigrations(CMigrations _Migrations)
		: m_Migrations(_Migrations)
	{
	}

	template <typename ...tp_CMigrations>
	template <typename tf_FFunctor>
	constexpr decltype(auto) TCSqlSchemaMigrations<tp_CMigrations...>::f_ForEachMigration(tf_FFunctor &&_fFunctor) const
	{
		return NStorage::fg_TupleApply
			(
				[&](auto const & ...p_Migrations) -> decltype(auto)
				{
					return fg_Forward<tf_FFunctor>(_fFunctor)(p_Migrations...);
				}
				, m_Migrations
			)
		;
	}

	template <typename ...tp_CMigrations>
	template <typename tf_FFunctor>
	constexpr decltype(auto) TCSqlSchemaMigrations<tp_CMigrations...>::f_ForEachVersion(tf_FFunctor &&_fFunctor) const
	{
		return f_ForEachMigration
			(
				[&](tp_CMigrations const & ...p_Migrations) -> decltype(auto)
				{
					return fg_Forward<tf_FFunctor>(_fFunctor)(p_Migrations.m_SchemaVersion...);
				}
			)
		;
	}

	template <typename ...tp_CMigrations>
	NContainer::TCVector<CSqlSchemaVersionDescription> TCSqlSchemaMigrations<tp_CMigrations...>::f_DescribeVersions() const
	{
		NContainer::TCVector<CSqlSchemaVersionDescription> Descriptions;
		NStr::CStr const *pPreviousVersionID = nullptr;
		f_ForEachMigration
			(
				[&](tp_CMigrations const & ...p_Migrations)
				{
					(
						[&]
						{
							// Matching versions by ID alone would miss a change in their order.
							CSqlSchemaVersionDescription Description = p_Migrations.f_DescribeVersion();
							Description.m_Checksum += "previous:";
							fg_SqlAppendChecksumStringPointer(Description.m_Checksum, pPreviousVersionID);
							pPreviousVersionID = &p_Migrations.m_SchemaVersion.f_ID();

							Descriptions.f_InsertLast(fg_Move(Description));
						}
						()
						, ...
					);
				}
			)
		;

		return Descriptions;
	}

	template <typename ...tp_CMigrations>
	NContainer::TCVector<CSqlSchemaMigrationDescription> TCSqlSchemaMigrations<tp_CMigrations...>::f_DescribeMigrations() const
	{
		NContainer::TCVector<CSqlSchemaMigrationDescription> Descriptions;
		NStr::CStr const *pPreviousVersionID = nullptr;
		f_ForEachMigration
			(
				[&](tp_CMigrations const & ...p_Migrations)
				{
					(
						[&]
						{
							if (pPreviousVersionID)
								Descriptions.f_InsertLast(p_Migrations.f_DescribeMigration(pPreviousVersionID));
							pPreviousVersionID = &p_Migrations.m_SchemaVersion.f_ID();
						}
						()
						, ...
					);
				}
			)
		;

		return Descriptions;
	}

	template <typename t_CSchemaMigrations>
	constexpr TCSqlSchemaVersions<t_CSchemaMigrations>::TCSqlSchemaVersions(CSchemaMigrations _Migrations)
		: m_Migrations(_Migrations)
	{
	}

	template <typename t_CSchemaMigrations>
	template <typename tf_FFunctor>
	constexpr decltype(auto) TCSqlSchemaVersions<t_CSchemaMigrations>::f_ForEachVersion(tf_FFunctor &&_fFunctor) const
	{
		return m_Migrations.f_ForEachVersion(fg_Forward<tf_FFunctor>(_fFunctor));
	}

	template <typename t_CSchemaMigrations>
	CSqlSchemaVersionDescription TCSqlSchemaVersions<t_CSchemaMigrations>::f_Describe() const
	{
		CSqlSchemaVersionDescription Description;
		NContainer::TCVector<CSqlSchemaVersionDescription> Descriptions = m_Migrations.f_DescribeVersions();
		if (Descriptions.f_GetLen() != 0)
			Description = Descriptions[Descriptions.f_GetLen() - 1];

		return Description;
	}

	template <typename t_CSchemaMigrations>
	NContainer::TCVector<CSqlSchemaVersionDescription> TCSqlSchemaVersions<t_CSchemaMigrations>::f_DescribeVersions() const
	{
		return m_Migrations.f_DescribeVersions();
	}

	template <typename t_CSchemaMigrations>
	NContainer::TCVector<CSqlSchemaMigrationDescription> TCSqlSchemaVersions<t_CSchemaMigrations>::f_DescribeMigrations() const
	{
		return m_Migrations.f_DescribeMigrations();
	}
}
