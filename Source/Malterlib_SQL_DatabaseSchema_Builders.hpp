// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

namespace NMib::NSQL
{
	consteval CSqlColumnOptions fg_SqlColumnOptions(ESqlColumnFlag _Flags, NStr::TCStrConst<NStr::CStr> _Comment)
	{
		CSqlColumnOptions Options;
		Options.m_Flags = _Flags;
		Options.m_pComment = &_Comment.m_Str;

		return Options;
	}

	template <umint tf_nNonPortableOptions>
	consteval auto fg_SqlColumnOptions(ESqlColumnFlag _Flags, NStr::TCStrConst<NStr::CStr> _Comment, CNonPortableColumnOptions const (&_NonPortableOptions)[tf_nNonPortableOptions])
		-> CSqlColumnOptions
	{
		static_assert(tf_nNonPortableOptions <= CSqlColumnOptions::mc_MaxNonPortableOptions, "Too many non-portable SQL column option entries");

		CSqlColumnOptions Options;
		Options.m_Flags = _Flags;
		Options.m_pComment = &_Comment.m_Str;
		Options.m_nNonPortableOptions = tf_nNonPortableOptions;

		for (umint iOption = 0; iOption < tf_nNonPortableOptions; ++iOption)
			Options.m_NonPortableOptions[iOption] = _NonPortableOptions[iOption];

		return Options;
	}

	template <typename tf_CRow, typename tf_CMember>
	consteval auto fg_SqlColumn(NStr::TCStrConst<NStr::CStr> _Name, tf_CMember tf_CRow:: *_pMember, ESqlColumnFlag _Flags, NStr::TCStrConst<NStr::CStr> _DefaultSql)
		requires (TCSqlTypeTraits<NStorage::TCOptionalType<tf_CMember>>::mc_bSupported)
	{
		CSqlColumnOptions Options = fg_SqlColumnOptions(_Flags);
		Options.m_pDefaultSql = &_DefaultSql.m_Str;

		return fg_SqlColumn(_Name, _pMember, Options);
	}

	template <typename tf_CRow, typename tf_CMember>
	consteval auto fg_SqlColumn(NStr::TCStrConst<NStr::CStr> _Name, tf_CMember tf_CRow:: *_pMember, CSqlColumnOptions _Options)
		requires (TCSqlTypeTraits<NStorage::TCOptionalType<tf_CMember>>::mc_bSupported)
	{
		auto Column = TCSqlColumn<tf_CRow, tf_CMember>(&_Name.m_Str, _pMember, TCSqlColumnType<tf_CMember>::mc_Type, _Options);
		Column.m_NameHash = fg_SqlHashMixString(gc_SqlHashSeed, _Name);

		return Column;
	}

	template <typename tf_CRow, typename tf_CMember>
	consteval auto fg_SqlColumn(NStr::TCStrConst<NStr::CStr> _Name, tf_CMember tf_CRow:: *_pMember, ESqlColumnType _Type, ESqlColumnFlag _Flags, NStr::TCStrConst<NStr::CStr> _DefaultSql)
		requires (TCSqlTypeTraits<NStorage::TCOptionalType<tf_CMember>>::mc_bSupported)
	{
		CSqlColumnOptions Options = fg_SqlColumnOptions(_Flags);
		Options.m_pDefaultSql = &_DefaultSql.m_Str;

		return fg_SqlColumn(_Name, _pMember, _Type, Options);
	}

	template <typename tf_CRow, typename tf_CMember>
	consteval auto fg_SqlColumn(NStr::TCStrConst<NStr::CStr> _Name, tf_CMember tf_CRow:: *_pMember, ESqlColumnType _Type, CSqlColumnOptions _Options)
		requires (TCSqlTypeTraits<NStorage::TCOptionalType<tf_CMember>>::mc_bSupported)
	{
		auto Column = TCSqlColumn<tf_CRow, tf_CMember>(&_Name.m_Str, _pMember, _Type, _Options);
		Column.m_NameHash = fg_SqlHashMixString(gc_SqlHashSeed, _Name);

		return Column;
	}

	template <typename ...tfp_CColumns>
	consteval auto fg_SqlColumns(tfp_CColumns && ...p_Columns)
	{
		return TCSqlColumns<NTraits::TCRemoveReferenceAndQualifiers<tfp_CColumns>...>
			{
				.m_Columns = NStorage::fg_Tuple(fg_Forward<tfp_CColumns>(p_Columns)...)
			}
		;
	}

	template <typename ...tfp_CColumnNames>
	consteval auto fg_SqlIndex(NStr::TCStrConst<NStr::CStr> _Name, ESqlIndexFlag _Flags, tfp_CColumnNames && ...p_ColumnNames)
	{
		NStr::CStr const *ColumnNames[] = {&p_ColumnNames.m_Str...};

		return TCSqlIndex<sizeof...(tfp_CColumnNames)>(&_Name.m_Str, _Flags, ColumnNames);
	}

	template <typename ...tfp_CColumnNames>
	consteval auto fg_SqlIndex(NStr::TCStrConst<NStr::CStr> _Name, tfp_CColumnNames && ...p_ColumnNames)
	{
		return fg_SqlIndex(_Name, ESqlIndexFlag::mc_None, fg_Forward<tfp_CColumnNames>(p_ColumnNames)...);
	}

	template <auto ...tfp_pMembers>
	consteval auto fg_SqlIndex(NStr::TCStrConst<NStr::CStr> _Name, ESqlIndexFlag _Flags)
		requires (sizeof...(tfp_pMembers) > 0)
	{
		return TCSqlMemberIndex<tfp_pMembers...>(&_Name.m_Str, _Flags);
	}

	template <auto ...tfp_pMembers>
	consteval auto fg_SqlIndex(NStr::TCStrConst<NStr::CStr> _Name)
		requires (sizeof...(tfp_pMembers) > 0)
	{
		return fg_SqlIndex<tfp_pMembers...>(_Name, ESqlIndexFlag::mc_None);
	}

	template <typename ...tfp_CIndexes>
	consteval auto fg_SqlIndexes(tfp_CIndexes && ...p_Indexes)
	{
		return TCSqlIndexes<NTraits::TCRemoveReferenceAndQualifiers<tfp_CIndexes>...>
			{
				.m_Indexes = NStorage::fg_Tuple(fg_Forward<tfp_CIndexes>(p_Indexes)...)
			}
		;
	}

	template <typename ...tfp_CColumnNames>
	consteval auto fg_SqlColumnNames(tfp_CColumnNames && ...p_ColumnNames)
	{
		return TCSqlColumnNames<sizeof...(tfp_CColumnNames)>
			{
				.m_ColumnNames = {&p_ColumnNames.m_Str...}
			}
		;
	}

	template <typename tf_CColumns, typename tf_CRow, typename tf_CMember>
	constexpr NStr::CStr const *fg_SqlColumnNamePointerForMember(tf_CColumns const &_Columns, tf_CMember tf_CRow:: *_pMember)
	{
		NStr::CStr const *pColumnName = nullptr;
		_Columns.f_ForEachColumn
			(
				[&](auto const & ...p_Columns)
				{
					(
						[&]
						{
							if constexpr (requires { p_Columns.m_pMember == _pMember; })
							{
								if (p_Columns.m_pMember == _pMember)
									pColumnName = p_Columns.m_pName;
							}
						}
						()
						, ...
					);
				}
			)
		;

		return pColumnName;
	}

	template <typename tf_CColumns, typename tf_CRow, typename tf_CMember>
	constexpr NStr::CStr const *fg_SqlColumnNamePointerForMemberChecked(tf_CColumns const &_Columns, tf_CMember tf_CRow:: *_pMember)
	{
		NStr::CStr const *pColumnName = fg_SqlColumnNamePointerForMember(_Columns, _pMember);
		if (!pColumnName)
			throw "SQL member pointer does not match any column in this column set";

		return pColumnName;
	}

	template <auto ...tp_pMembers>
	template <typename tf_CColumns, typename tf_FFunctor>
	constexpr decltype(auto) TCSqlMemberIndex<tp_pMembers...>::f_ForEachColumnName(tf_CColumns const &_Columns, tf_FFunctor &&_fFunctor) const
	{
		return fg_Forward<tf_FFunctor>(_fFunctor)(*fg_SqlColumnNamePointerForMemberChecked(_Columns, tp_pMembers)...);
	}

	template <ESqlConstraintType t_Type, auto ...tp_pMembers>
	template <typename tf_CColumns, typename tf_FFunctor>
	constexpr decltype(auto) TCSqlMemberColumnConstraint<t_Type, tp_pMembers...>::f_ForEachColumnName(tf_CColumns const &_Columns, tf_FFunctor &&_fFunctor) const
	{
		return fg_Forward<tf_FFunctor>(_fFunctor)(*fg_SqlColumnNamePointerForMemberChecked(_Columns, tp_pMembers)...);
	}

	template <umint t_nReferencedColumns, auto ...tp_pMembers>
	template <typename tf_CColumns, typename tf_FFunctor>
	constexpr decltype(auto) TCSqlMemberForeignKeyConstraint<t_nReferencedColumns, tp_pMembers...>::f_ForEachColumnName(tf_CColumns const &_Columns, tf_FFunctor &&_fFunctor) const
	{
		return fg_Forward<tf_FFunctor>(_fFunctor)(*fg_SqlColumnNamePointerForMemberChecked(_Columns, tp_pMembers)...);
	}

	template <auto ...tfp_pMembers, typename tf_CTable>
	consteval auto fg_SqlColumnNames(tf_CTable const &_Table)
		requires (sizeof...(tfp_pMembers) > 0)
	{
		return TCSqlColumnNames<sizeof...(tfp_pMembers)>
			{
				.m_ColumnNames = {fg_SqlColumnNamePointerForMemberChecked(_Table, tfp_pMembers)...}
			}
		;
	}

	template <typename ...tfp_CColumnNames>
	consteval auto fg_SqlPrimaryKey(NStr::TCStrConst<NStr::CStr> _Name, tfp_CColumnNames && ...p_ColumnNames)
	{
		NStr::CStr const *ColumnNames[] = {&p_ColumnNames.m_Str...};

		return TCSqlColumnConstraint<ESqlConstraintType::mc_PrimaryKey, sizeof...(tfp_CColumnNames)>(&_Name.m_Str, ColumnNames);
	}

	template <auto ...tfp_pMembers>
	consteval auto fg_SqlPrimaryKey(NStr::TCStrConst<NStr::CStr> _Name)
		requires (sizeof...(tfp_pMembers) > 0)
	{
		return TCSqlMemberColumnConstraint<ESqlConstraintType::mc_PrimaryKey, tfp_pMembers...>(&_Name.m_Str);
	}

	template <typename ...tfp_CColumnNames>
	consteval auto fg_SqlUnique(NStr::TCStrConst<NStr::CStr> _Name, tfp_CColumnNames && ...p_ColumnNames)
	{
		NStr::CStr const *ColumnNames[] = {&p_ColumnNames.m_Str...};

		return TCSqlColumnConstraint<ESqlConstraintType::mc_Unique, sizeof...(tfp_CColumnNames)>(&_Name.m_Str, ColumnNames);
	}

	template <auto ...tfp_pMembers>
	consteval auto fg_SqlUnique(NStr::TCStrConst<NStr::CStr> _Name)
		requires (sizeof...(tfp_pMembers) > 0)
	{
		return TCSqlMemberColumnConstraint<ESqlConstraintType::mc_Unique, tfp_pMembers...>(&_Name.m_Str);
	}

	consteval auto fg_SqlCheck(NStr::TCStrConst<NStr::CStr> _Name, NStr::TCStrConst<NStr::CStr> _CheckSql)
	{
		return CSqlCheckConstraint(&_Name.m_Str, &_CheckSql.m_Str);
	}

	template <typename ...tfp_CColumnNames>
	consteval auto fg_SqlReferences(NStr::TCStrConst<NStr::CStr> _TableName, tfp_CColumnNames && ...p_ColumnNames)
	{
		return TCSqlForeignKeyReference<sizeof...(tfp_CColumnNames)>
			{
				.m_pTableName = &_TableName.m_Str
				, .m_ColumnNames = {&p_ColumnNames.m_Str...}
			}
		;
	}

	template <auto ...tfp_pMembers, typename tf_CTable>
	consteval auto fg_SqlReferences(tf_CTable const &_Table)
		requires (sizeof...(tfp_pMembers) > 0)
	{
		return TCSqlForeignKeyReference<sizeof...(tfp_pMembers)>
			{
				.m_pTableName = _Table.m_pName
				, .m_ColumnNames = {fg_SqlColumnNamePointerForMember(_Table, tfp_pMembers)...}
			}
		;
	}

	template <umint tf_nColumns, umint tf_nReferencedColumns>
	consteval auto fg_SqlForeignKey
		(
			NStr::TCStrConst<NStr::CStr> _Name
			, TCSqlColumnNames<tf_nColumns> _Columns
			, TCSqlForeignKeyReference<tf_nReferencedColumns> _Reference
			, ESqlForeignKeyAction _OnDelete
			, ESqlForeignKeyAction _OnUpdate
		)
	{
		return TCSqlForeignKeyConstraint<tf_nColumns, tf_nReferencedColumns>(&_Name.m_Str, _Columns, _Reference, _OnDelete, _OnUpdate);
	}

	template <auto ...tfp_pMembers, umint tf_nReferencedColumns>
	consteval auto fg_SqlForeignKey
		(
			NStr::TCStrConst<NStr::CStr> _Name
			, TCSqlForeignKeyReference<tf_nReferencedColumns> _Reference
			, ESqlForeignKeyAction _OnDelete
			, ESqlForeignKeyAction _OnUpdate
		)
		requires (sizeof...(tfp_pMembers) > 0)
	{
		return TCSqlMemberForeignKeyConstraint<tf_nReferencedColumns, tfp_pMembers...>(&_Name.m_Str, _Reference, _OnDelete, _OnUpdate);
	}

	template <typename ...tfp_CConstraints>
	consteval auto fg_SqlConstraints(tfp_CConstraints && ...p_Constraints)
	{
		return TCSqlConstraints<NTraits::TCRemoveReferenceAndQualifiers<tfp_CConstraints>...>
			{
				.m_Constraints = NStorage::fg_Tuple(fg_Forward<tfp_CConstraints>(p_Constraints)...)
			}
		;
	}

	template <typename tf_CRow, typename ...tfp_CColumns>
	consteval auto fg_SqlTable(NStr::TCStrConst<NStr::CStr> _Name, TCSqlColumns<tfp_CColumns...> _Columns)
	{
		return fg_SqlTable<tf_CRow>(_Name, _Columns, fg_SqlIndexes(), fg_SqlConstraints());
	}

	template <typename tf_CRow, typename ...tfp_CColumns, typename ...tfp_CIndexes>
	consteval auto fg_SqlTable(NStr::TCStrConst<NStr::CStr> _Name, TCSqlColumns<tfp_CColumns...> _Columns, TCSqlIndexes<tfp_CIndexes...> _Indexes)
	{
		return fg_SqlTable<tf_CRow>(_Name, _Columns, _Indexes, fg_SqlConstraints());
	}

	template <typename tf_CRow, typename ...tfp_CColumns, typename ...tfp_CIndexes, typename ...tfp_CConstraints>
	consteval auto fg_SqlTable
		(
			NStr::TCStrConst<NStr::CStr> _Name
			, TCSqlColumns<tfp_CColumns...> _Columns
			, TCSqlIndexes<tfp_CIndexes...> _Indexes
			, TCSqlConstraints<tfp_CConstraints...> _Constraints
		)
	{
		auto Table = TCSqlTable<tf_CRow, TCSqlColumns<tfp_CColumns...>, TCSqlIndexes<tfp_CIndexes...>, TCSqlConstraints<tfp_CConstraints...>>(&_Name.m_Str, _Columns, _Indexes, _Constraints);
		Table.m_NameHash = fg_SqlHashMixString(gc_SqlHashSeed, _Name);

		return Table;
	}

	template <ESqlDialect tf_Dialect, typename ...tfp_CTables>
	consteval auto fg_SqlDatabase(NStr::TCStrConst<NStr::CStr> _Name, tfp_CTables && ...p_Tables)
	{
		return TCSqlDatabase<tf_Dialect, NTraits::TCRemoveReferenceAndQualifiers<tfp_CTables>...>(&_Name.m_Str, NStorage::fg_Tuple(fg_Forward<tfp_CTables>(p_Tables)...));
	}

	template <typename ...tfp_CTables>
	consteval auto fg_SqlDatabase(NStr::TCStrConst<NStr::CStr> _Name, tfp_CTables && ...p_Tables)
	{
		return fg_SqlDatabase<ESqlDialect::mc_SQL1999>(_Name, fg_Forward<tfp_CTables>(p_Tables)...);
	}

	template <auto tf_pIDMember, auto tf_pVersionMember, auto ...tfp_pSaveMembers, typename tf_CTable>
	consteval auto fg_SqlRepository(tf_CTable const &_Table)
	{
		return TCSqlRepository<tf_CTable, tf_pIDMember, tf_pVersionMember, tfp_pSaveMembers...>(_Table);
	}

	template <typename tf_CDatabase>
	consteval auto fg_SqlSchemaVersion(NStr::TCStrConst<NStr::CStr> _ID, tf_CDatabase &&_Database)
	{
		return TCSqlSchemaVersion<NTraits::TCRemoveReferenceAndQualifiers<tf_CDatabase>>(&_ID.m_Str, fg_Forward<tf_CDatabase>(_Database));
	}

	consteval auto fg_SqlRenameTable(NStr::TCStrConst<NStr::CStr> _OldName, NStr::TCStrConst<NStr::CStr> _NewName)
	{
		return CSqlSchemaRenameTable(&_OldName.m_Str, &_NewName.m_Str);
	}

	consteval auto fg_SqlRenameColumn(NStr::TCStrConst<NStr::CStr> _TableName, NStr::TCStrConst<NStr::CStr> _OldName, NStr::TCStrConst<NStr::CStr> _NewName)
	{
		return CSqlSchemaRenameColumn(&_TableName.m_Str, &_OldName.m_Str, &_NewName.m_Str);
	}

	consteval auto fg_SqlRebuildTable(NStr::TCStrConst<NStr::CStr> _TableName)
	{
		return CSqlSchemaRebuildTable(&_TableName.m_Str);
	}

	consteval auto fg_SqlDropTable(NStr::TCStrConst<NStr::CStr> _TableName)
	{
		return CSqlSchemaDropTable(&_TableName.m_Str);
	}

	consteval auto fg_SqlDropColumn(NStr::TCStrConst<NStr::CStr> _TableName, NStr::TCStrConst<NStr::CStr> _ColumnName)
	{
		return CSqlSchemaDropColumn(&_TableName.m_Str, &_ColumnName.m_Str);
	}

	consteval auto fg_SqlUpdateColumnSql(NStr::TCStrConst<NStr::CStr> _TableName, NStr::TCStrConst<NStr::CStr> _ColumnName, NStr::TCStrConst<NStr::CStr> _Sql)
	{
		return CSqlSchemaUpdateColumnSql(&_TableName.m_Str, &_ColumnName.m_Str, &_Sql.m_Str);
	}

	template <typename tf_CSchemaVersion, typename ...tfp_COperations>
	consteval auto fg_SqlSchemaMigration(tf_CSchemaVersion &&_SchemaVersion, tfp_COperations && ...p_Operations)
	{
		return TCSqlSchemaMigration<NTraits::TCRemoveReferenceAndQualifiers<tf_CSchemaVersion>, NTraits::TCRemoveReferenceAndQualifiers<tfp_COperations>...>
			(
				fg_Forward<tf_CSchemaVersion>(_SchemaVersion)
				, NStorage::fg_Tuple(fg_Forward<tfp_COperations>(p_Operations)...)
			)
		;
	}

	template <typename ...tfp_CMigrations>
	consteval auto fg_SqlSchemaMigrations(tfp_CMigrations && ...p_Migrations)
	{
		return TCSqlSchemaMigrations<NTraits::TCRemoveReferenceAndQualifiers<tfp_CMigrations>...>(NStorage::fg_Tuple(fg_Forward<tfp_CMigrations>(p_Migrations)...));
	}

	template <typename ...tfp_CMigrations>
	consteval auto fg_SqlSchemaVersions(tfp_CMigrations && ...p_Migrations)
	{
		static_assert(sizeof...(tfp_CMigrations) > 0, "SQL schema versions need at least one schema version");
		static_assert
			(
				NMeta::TCTypeList_Get<0, NMeta::TCTypeList<NTraits::TCRemoveReferenceAndQualifiers<tfp_CMigrations>...>>::mc_nOperations == 0
				, "The first SQL schema version cannot have migration operations because it has no predecessor"
			)
		;

		return TCSqlSchemaVersions<TCSqlSchemaMigrations<NTraits::TCRemoveReferenceAndQualifiers<tfp_CMigrations>...>>(fg_SqlSchemaMigrations(fg_Forward<tfp_CMigrations>(p_Migrations)...));
	}
}
