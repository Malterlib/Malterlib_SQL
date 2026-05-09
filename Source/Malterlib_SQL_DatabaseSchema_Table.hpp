// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

namespace NMib::NSQL
{
	template <typename t_CType, ESqlColumnType t_ColumnType, ESqlValueType t_ValueType>
	auto TCSqlPrimitiveTypeTraits<t_CType, t_ColumnType, t_ValueType>::fs_ToSqlStorage(CSqlType const &_Value) -> CSqlType const &
	{
		return _Value;
	}

	template <typename t_CType, ESqlColumnType t_ColumnType, ESqlValueType t_ValueType>
	auto TCSqlPrimitiveTypeTraits<t_CType, t_ColumnType, t_ValueType>::fs_ToSqlStorage(CSqlType &&_Value) -> CSqlType &&
	{
		return fg_Move(_Value);
	}

	template <typename t_CType, ESqlColumnType t_ColumnType, ESqlValueType t_ValueType>
	auto TCSqlPrimitiveTypeTraits<t_CType, t_ColumnType, t_ValueType>::fs_FromSqlStorage(CSqlType const &_Value) -> CSqlType const &
	{
		return _Value;
	}

	template <typename t_CType, ESqlColumnType t_ColumnType, ESqlValueType t_ValueType>
	auto TCSqlPrimitiveTypeTraits<t_CType, t_ColumnType, t_ValueType>::fs_FromSqlStorage(CSqlType &&_Value) -> CSqlType &&
	{
		return fg_Move(_Value);
	}

	template <typename t_CType, typename t_CSqlType>
	auto TCSqlMappedTypeTraits<t_CType, t_CSqlType>::fs_ToSqlStorage(t_CType const &_Value) -> CSqlType
	{
		return CSqlType(_Value);
	}

	template <typename t_CType, typename t_CSqlType>
	auto TCSqlMappedTypeTraits<t_CType, t_CSqlType>::fs_ToSqlStorage(t_CType &&_Value) -> CSqlType
	{
		return CSqlType(fg_Move(_Value));
	}

	template <typename t_CType, typename t_CSqlType>
	auto TCSqlMappedTypeTraits<t_CType, t_CSqlType>::fs_FromSqlStorage(CSqlType const &_Value) -> t_CType
	{
		return t_CType(_Value);
	}

	template <typename t_CType, typename t_CSqlType>
	auto TCSqlMappedTypeTraits<t_CType, t_CSqlType>::fs_FromSqlStorage(CSqlType &&_Value) -> t_CType
	{
		return t_CType(fg_Move(_Value));
	}

	constexpr NStr::CStr const &CSqlDatabaseDescription::f_Name() const
	{
		return *m_pName;
	}

	constexpr NStr::CStr const &CSqlIndexDescription::f_Name() const
	{
		return *m_pName;
	}

	constexpr bool CSqlIndexDescription::f_IsUnique() const
	{
		return fg_IsSet(m_Flags, ESqlIndexFlag::mc_Unique);
	}

	constexpr NStr::CStr const &CSqlConstraintDescription::f_Name() const
	{
		return *m_pName;
	}

	constexpr NStr::CStr const &CSqlConstraintDescription::f_ReferencedTable() const
	{
		return *m_pReferencedTable;
	}

	constexpr NStr::CStr const &CSqlConstraintDescription::f_CheckSql() const
	{
		return *m_pCheckSql;
	}

	template <typename t_CRow, typename t_CMember>
	constexpr TCSqlColumn<t_CRow, t_CMember>::TCSqlColumn(NStr::CStr const *_pName, t_CMember t_CRow:: *_pMember, ESqlColumnType _Type, CSqlColumnOptions _Options)
		: m_pName(_pName)
		, m_pMember(_pMember)
		, m_Type(_Type)
		, m_Flags(_Options.m_Flags)
		, m_pDefaultSql(_Options.m_pDefaultSql)
		, m_Options(_Options)
	{
		if (_Type != TCSqlColumnType<CMember>::mc_Type)
			throw "SQL column type override does not match member type";
	}

	template <typename t_CRow, typename t_CMember>
	constexpr NStr::CStr const &TCSqlColumn<t_CRow, t_CMember>::f_Name() const
	{
		return *m_pName;
	}

	template <typename t_CRow, typename t_CMember>
	constexpr NStr::CStr const &TCSqlColumn<t_CRow, t_CMember>::f_DefaultSql() const
	{
		return *m_Options.m_pDefaultSql;
	}

	template <typename t_CRow, typename t_CMember>
	CSqlColumnDescription TCSqlColumn<t_CRow, t_CMember>::f_Describe() const
	{
		return
			{
				.m_pColumn = this
				, .m_pName = m_pName
				, .m_Type = m_Type
				, .m_Flags = f_IsNullable() ? m_Options.m_Flags | ESqlColumnFlag::mc_Nullable : m_Options.m_Flags
				, .m_pDefaultSql = m_Options.m_pDefaultSql
				, .m_pComment = m_Options.m_pComment
				, .m_pNonPortableOptions = m_Options.m_NonPortableOptions
				, .m_nNonPortableOptions = m_Options.m_nNonPortableOptions
			}
		;
	}

	template <typename t_CRow, typename t_CMember>
	constexpr t_CMember &TCSqlColumn<t_CRow, t_CMember>::f_Value(t_CRow &_Row) const
	{
		return _Row.*m_pMember;
	}

	template <typename t_CRow, typename t_CMember>
	constexpr t_CMember const &TCSqlColumn<t_CRow, t_CMember>::f_Value(t_CRow const &_Row) const
	{
		return _Row.*m_pMember;
	}

	template <typename t_CRow, typename t_CMember>
	constexpr bool TCSqlColumn<t_CRow, t_CMember>::f_IsNullable() const
	{
		return fg_IsSet(m_Options.m_Flags, ESqlColumnFlag::mc_Nullable) || NStorage::cIsOptional<CMember>;
	}

	template <typename ...tp_CColumns>
	template <typename tf_FFunctor>
	constexpr decltype(auto) TCSqlColumns<tp_CColumns...>::f_ForEachColumn(tf_FFunctor &&_fFunctor) const
	{
		return NStorage::fg_TupleApply
			(
				[&](auto const & ...p_Columns) -> decltype(auto)
				{
					return fg_Forward<tf_FFunctor>(_fFunctor)(p_Columns...);
				}
				, m_Columns
			)
		;
	}

	template <umint t_nColumns>
	constexpr TCSqlIndex<t_nColumns>::TCSqlIndex(NStr::CStr const *_pName, ESqlIndexFlag _Flags, NStr::CStr const * const (&_ColumnNames)[t_nColumns])
		: m_pName(_pName)
		, m_Flags(_Flags)
	{
		for (umint iColumn = 0; iColumn < t_nColumns; ++iColumn)
			m_ColumnNames[iColumn] = _ColumnNames[iColumn];
	}

	template <umint t_nColumns>
	constexpr NStr::CStr const &TCSqlIndex<t_nColumns>::f_Name() const
	{
		return *m_pName;
	}

	template <umint t_nColumns>
	constexpr bool TCSqlIndex<t_nColumns>::f_IsUnique() const
	{
		return fg_IsSet(m_Flags, ESqlIndexFlag::mc_Unique);
	}

	template <umint t_nColumns>
	template <typename tf_FFunctor>
	constexpr decltype(auto) TCSqlIndex<t_nColumns>::f_ForEachColumnName(tf_FFunctor &&_fFunctor) const
	{
		return [&]<umint ...tfp_Indices>(NMeta::TCIndices<tfp_Indices...> _Indices) -> decltype(auto)
			{
				return fg_Forward<tf_FFunctor>(_fFunctor)(*m_ColumnNames[tfp_Indices]...);
			}
			(NMeta::TCConsecutiveIndices<t_nColumns>())
		;
	}

	template <umint t_nColumns>
	CSqlIndexDescription TCSqlIndex<t_nColumns>::f_Describe() const
	{
		CSqlIndexDescription Description;
		Description.m_pIndex = this;
		Description.m_pName = m_pName;
		Description.m_Flags = m_Flags;

		f_ForEachColumnName
			(
				[&](auto const & ...p_ColumnNames)
				{
					(
						[&]
						{
							Description.m_Columns.f_InsertLast(&p_ColumnNames);
						}
						()
						, ...
					);
				}
			)
		;

		return Description;
	}

	template <auto ...tp_pMembers>
	constexpr TCSqlMemberIndex<tp_pMembers...>::TCSqlMemberIndex(NStr::CStr const *_pName, ESqlIndexFlag _Flags)
		: m_pName(_pName)
		, m_Flags(_Flags)
	{
	}

	template <auto ...tp_pMembers>
	constexpr NStr::CStr const &TCSqlMemberIndex<tp_pMembers...>::f_Name() const
	{
		return *m_pName;
	}

	template <auto ...tp_pMembers>
	constexpr bool TCSqlMemberIndex<tp_pMembers...>::f_IsUnique() const
	{
		return fg_IsSet(m_Flags, ESqlIndexFlag::mc_Unique);
	}

	template <auto ...tp_pMembers>
	template <typename tf_CColumns>
	CSqlIndexDescription TCSqlMemberIndex<tp_pMembers...>::f_Describe(tf_CColumns const &_Columns) const
	{
		CSqlIndexDescription Description;
		Description.m_pName = m_pName;
		Description.m_Flags = m_Flags;

		(
			[&]
			{
				Description.m_Columns.f_InsertLast(fg_SqlColumnNamePointerForMemberChecked(_Columns, tp_pMembers));
			}
			()
			, ...
		);

		return Description;
	}

	template <typename ...tp_CIndexes>
	template <typename tf_FFunctor>
	constexpr decltype(auto) TCSqlIndexes<tp_CIndexes...>::f_ForEachIndex(tf_FFunctor &&_fFunctor) const
	{
		return NStorage::fg_TupleApply
			(
				[&](auto const & ...p_Indexes) -> decltype(auto)
				{
					return fg_Forward<tf_FFunctor>(_fFunctor)(p_Indexes...);
				}
				, m_Indexes
			)
		;
	}

	template <umint t_nColumns>
	template <typename tf_FFunctor>
	constexpr decltype(auto) TCSqlColumnNames<t_nColumns>::f_ForEachColumnName(tf_FFunctor &&_fFunctor) const
	{
		return [&]<umint ...tfp_Indices>(NMeta::TCIndices<tfp_Indices...> _Indices) -> decltype(auto)
			{
				return fg_Forward<tf_FFunctor>(_fFunctor)(*m_ColumnNames[tfp_Indices]...);
			}
			(NMeta::TCConsecutiveIndices<t_nColumns>())
		;
	}

	template <umint t_nColumns>
	constexpr NStr::CStr const &TCSqlForeignKeyReference<t_nColumns>::f_TableName() const
	{
		return *m_pTableName;
	}

	template <umint t_nColumns>
	template <typename tf_FFunctor>
	constexpr decltype(auto) TCSqlForeignKeyReference<t_nColumns>::f_ForEachColumnName(tf_FFunctor &&_fFunctor) const
	{
		return [&]<umint ...tfp_Indices>(NMeta::TCIndices<tfp_Indices...> _Indices) -> decltype(auto)
			{
				return fg_Forward<tf_FFunctor>(_fFunctor)(*m_ColumnNames[tfp_Indices]...);
			}
			(NMeta::TCConsecutiveIndices<t_nColumns>())
		;
	}

	template <ESqlConstraintType t_Type, umint t_nColumns>
	constexpr TCSqlColumnConstraint<t_Type, t_nColumns>::TCSqlColumnConstraint(NStr::CStr const *_pName, NStr::CStr const * const (&_ColumnNames)[t_nColumns])
		: m_pName(_pName)
	{
		for (umint iColumn = 0; iColumn < t_nColumns; ++iColumn)
			m_ColumnNames[iColumn] = _ColumnNames[iColumn];
	}

	template <ESqlConstraintType t_Type, umint t_nColumns>
	constexpr NStr::CStr const &TCSqlColumnConstraint<t_Type, t_nColumns>::f_Name() const
	{
		return *m_pName;
	}

	template <ESqlConstraintType t_Type, umint t_nColumns>
	template <typename tf_FFunctor>
	constexpr decltype(auto) TCSqlColumnConstraint<t_Type, t_nColumns>::f_ForEachColumnName(tf_FFunctor &&_fFunctor) const
	{
		return [&]<umint ...tfp_Indices>(NMeta::TCIndices<tfp_Indices...> _Indices) -> decltype(auto)
			{
				return fg_Forward<tf_FFunctor>(_fFunctor)(*m_ColumnNames[tfp_Indices]...);
			}
			(NMeta::TCConsecutiveIndices<t_nColumns>())
		;
	}

	template <ESqlConstraintType t_Type, umint t_nColumns>
	CSqlConstraintDescription TCSqlColumnConstraint<t_Type, t_nColumns>::f_Describe() const
	{
		CSqlConstraintDescription Description;
		Description.m_pConstraint = this;
		Description.m_pName = m_pName;
		Description.m_Type = t_Type;

		f_ForEachColumnName
			(
				[&](auto const & ...p_ColumnNames)
				{
					(
						[&]
						{
							Description.m_Columns.f_InsertLast(&p_ColumnNames);
						}
						()
						, ...
					);
				}
			)
		;

		return Description;
	}

	template <ESqlConstraintType t_Type, auto ...tp_pMembers>
	constexpr TCSqlMemberColumnConstraint<t_Type, tp_pMembers...>::TCSqlMemberColumnConstraint(NStr::CStr const *_pName)
		: m_pName(_pName)
	{
	}

	template <ESqlConstraintType t_Type, auto ...tp_pMembers>
	constexpr NStr::CStr const &TCSqlMemberColumnConstraint<t_Type, tp_pMembers...>::f_Name() const
	{
		return *m_pName;
	}

	template <ESqlConstraintType t_Type, auto ...tp_pMembers>
	template <typename tf_CColumns>
	CSqlConstraintDescription TCSqlMemberColumnConstraint<t_Type, tp_pMembers...>::f_Describe(tf_CColumns const &_Columns) const
	{
		CSqlConstraintDescription Description;
		Description.m_pName = m_pName;
		Description.m_Type = t_Type;

		(
			[&]
			{
				Description.m_Columns.f_InsertLast(fg_SqlColumnNamePointerForMemberChecked(_Columns, tp_pMembers));
			}
			()
			, ...
		);

		return Description;
	}

	template <ESqlConstraintType t_Type, auto ...tp_pMembers>
	template <typename tf_CMember>
	constexpr bool TCSqlMemberColumnConstraint<t_Type, tp_pMembers...>::f_MemberIsInConstraint(tf_CMember _pMember) const
	{
		bool bFound = false;
		(
			[&]
			{
				if constexpr (requires { _pMember == tp_pMembers; })
					bFound = bFound || (_pMember == tp_pMembers);
			}
			()
			, ...
		);

		return bFound;
	}

	constexpr CSqlCheckConstraint::CSqlCheckConstraint(NStr::CStr const *_pName, NStr::CStr const *_pCheckSql)
		: m_pName(_pName)
		, m_pCheckSql(_pCheckSql)
	{
	}

	constexpr NStr::CStr const &CSqlCheckConstraint::f_Name() const
	{
		return *m_pName;
	}

	constexpr NStr::CStr const &CSqlCheckConstraint::f_CheckSql() const
	{
		return *m_pCheckSql;
	}

	inline CSqlConstraintDescription CSqlCheckConstraint::f_Describe() const
	{
		return
			{
				.m_pConstraint = this
				, .m_pName = m_pName
				, .m_Type = ESqlConstraintType::mc_Check
				, .m_pCheckSql = m_pCheckSql
			}
		;
	}

	template <umint t_nColumns, umint t_nReferencedColumns>
	constexpr TCSqlForeignKeyConstraint<t_nColumns, t_nReferencedColumns>::TCSqlForeignKeyConstraint
		(
			NStr::CStr const *_pName
			, TCSqlColumnNames<t_nColumns> _Columns
			, TCSqlForeignKeyReference<t_nReferencedColumns> _Reference
			, ESqlForeignKeyAction _OnDelete
			, ESqlForeignKeyAction _OnUpdate
		)
		: m_pName(_pName)
		, m_Columns(_Columns)
		, m_Reference(_Reference)
		, m_OnDelete(_OnDelete)
		, m_OnUpdate(_OnUpdate)
	{
	}

	template <umint t_nColumns, umint t_nReferencedColumns>
	constexpr NStr::CStr const &TCSqlForeignKeyConstraint<t_nColumns, t_nReferencedColumns>::f_Name() const
	{
		return *m_pName;
	}

	template <umint t_nColumns, umint t_nReferencedColumns>
	constexpr NStr::CStr const &TCSqlForeignKeyConstraint<t_nColumns, t_nReferencedColumns>::f_ReferencedTable() const
	{
		return m_Reference.f_TableName();
	}

	template <umint t_nColumns, umint t_nReferencedColumns>
	template <typename tf_FFunctor>
	constexpr decltype(auto) TCSqlForeignKeyConstraint<t_nColumns, t_nReferencedColumns>::f_ForEachColumnName(tf_FFunctor &&_fFunctor) const
	{
		return m_Columns.f_ForEachColumnName(fg_Forward<tf_FFunctor>(_fFunctor));
	}

	template <umint t_nColumns, umint t_nReferencedColumns>
	template <typename tf_FFunctor>
	constexpr decltype(auto) TCSqlForeignKeyConstraint<t_nColumns, t_nReferencedColumns>::f_ForEachReferencedColumnName(tf_FFunctor &&_fFunctor) const
	{
		return m_Reference.f_ForEachColumnName(fg_Forward<tf_FFunctor>(_fFunctor));
	}

	template <umint t_nColumns, umint t_nReferencedColumns>
	CSqlConstraintDescription TCSqlForeignKeyConstraint<t_nColumns, t_nReferencedColumns>::f_Describe() const
	{
		CSqlConstraintDescription Description;
		Description.m_pConstraint = this;
		Description.m_pName = m_pName;
		Description.m_Type = ESqlConstraintType::mc_ForeignKey;
		Description.m_pReferencedTable = m_Reference.m_pTableName;
		Description.m_OnDelete = m_OnDelete;
		Description.m_OnUpdate = m_OnUpdate;

		f_ForEachColumnName
			(
				[&](auto const & ...p_ColumnNames)
				{
					(
						[&]
						{
							Description.m_Columns.f_InsertLast(&p_ColumnNames);
						}
						()
						, ...
					);
				}
			)
		;

		f_ForEachReferencedColumnName
			(
				[&](auto const & ...p_ColumnNames)
				{
					(
						[&]
						{
							Description.m_ReferencedColumns.f_InsertLast(&p_ColumnNames);
						}
						()
						, ...
					);
				}
			)
		;

		return Description;
	}

	template <umint t_nReferencedColumns, auto ...tp_pMembers>
	constexpr TCSqlMemberForeignKeyConstraint<t_nReferencedColumns, tp_pMembers...>::TCSqlMemberForeignKeyConstraint
		(
			NStr::CStr const *_pName
			, TCSqlForeignKeyReference<t_nReferencedColumns> _Reference
			, ESqlForeignKeyAction _OnDelete
			, ESqlForeignKeyAction _OnUpdate
		)
		: m_pName(_pName)
		, m_Reference(_Reference)
		, m_OnDelete(_OnDelete)
		, m_OnUpdate(_OnUpdate)
	{
	}

	template <umint t_nReferencedColumns, auto ...tp_pMembers>
	constexpr NStr::CStr const &TCSqlMemberForeignKeyConstraint<t_nReferencedColumns, tp_pMembers...>::f_Name() const
	{
		return *m_pName;
	}

	template <umint t_nReferencedColumns, auto ...tp_pMembers>
	constexpr NStr::CStr const &TCSqlMemberForeignKeyConstraint<t_nReferencedColumns, tp_pMembers...>::f_ReferencedTable() const
	{
		return m_Reference.f_TableName();
	}

	template <umint t_nReferencedColumns, auto ...tp_pMembers>
	template <typename tf_FFunctor>
	constexpr decltype(auto) TCSqlMemberForeignKeyConstraint<t_nReferencedColumns, tp_pMembers...>::f_ForEachReferencedColumnName(tf_FFunctor &&_fFunctor) const
	{
		return m_Reference.f_ForEachColumnName(fg_Forward<tf_FFunctor>(_fFunctor));
	}

	template <umint t_nReferencedColumns, auto ...tp_pMembers>
	template <typename tf_CColumns>
	CSqlConstraintDescription TCSqlMemberForeignKeyConstraint<t_nReferencedColumns, tp_pMembers...>::f_Describe(tf_CColumns const &_Columns) const
	{
		CSqlConstraintDescription Description;
		Description.m_pName = m_pName;
		Description.m_Type = ESqlConstraintType::mc_ForeignKey;
		Description.m_pReferencedTable = m_Reference.m_pTableName;
		Description.m_OnDelete = m_OnDelete;
		Description.m_OnUpdate = m_OnUpdate;

		(
			[&]
			{
				Description.m_Columns.f_InsertLast(fg_SqlColumnNamePointerForMemberChecked(_Columns, tp_pMembers));
			}
			()
			, ...
		);

		f_ForEachReferencedColumnName
			(
				[&](auto const & ...p_ColumnNames)
				{
					(
						[&]
						{
							Description.m_ReferencedColumns.f_InsertLast(&p_ColumnNames);
						}
						()
						, ...
					);
				}
			)
		;

		return Description;
	}

	template <typename ...tp_CConstraints>
	template <typename tf_FFunctor>
	constexpr decltype(auto) TCSqlConstraints<tp_CConstraints...>::f_ForEachConstraint(tf_FFunctor &&_fFunctor) const
	{
		return NStorage::fg_TupleApply
			(
				[&](auto const & ...p_Constraints) -> decltype(auto)
				{
					return fg_Forward<tf_FFunctor>(_fFunctor)(p_Constraints...);
				}
				, m_Constraints
			)
		;
	}

	template <typename t_CRow, typename t_CColumns, typename t_CIndexes, typename t_CConstraints>
	constexpr TCSqlTable<t_CRow, t_CColumns, t_CIndexes, t_CConstraints>::TCSqlTable(NStr::CStr const *_pName, CColumns _Columns, CIndexes _Indexes, CConstraints _Constraints)
		: m_pName(_pName)
		, m_Columns(_Columns)
		, m_Indexes(_Indexes)
		, m_Constraints(_Constraints)
	{
	}

	template <typename t_CRow, typename t_CColumns, typename t_CIndexes, typename t_CConstraints>
	constexpr NStr::CStr const &TCSqlTable<t_CRow, t_CColumns, t_CIndexes, t_CConstraints>::f_Name() const
	{
		return *m_pName;
	}

	template <typename t_CRow, typename t_CColumns, typename t_CIndexes, typename t_CConstraints>
	CSqlTableDescription TCSqlTable<t_CRow, t_CColumns, t_CIndexes, t_CConstraints>::f_Describe() const
	{
		CSqlTableDescription Description;
		Description.m_pTable = this;
		Description.m_pName = m_pName;
		Description.m_nColumns = mc_nColumns;
		Description.m_nIndexes = mc_nIndexes;
		Description.m_nConstraints = mc_nConstraints;
		Description.m_Columns = f_DescribeColumns();
		Description.m_Indexes = f_DescribeIndexes();
		Description.m_Constraints = f_DescribeConstraints();

		return Description;
	}

	template <typename t_CRow, typename t_CColumns, typename t_CIndexes, typename t_CConstraints>
	template <typename tf_FFunctor>
	constexpr decltype(auto) TCSqlTable<t_CRow, t_CColumns, t_CIndexes, t_CConstraints>::f_ForEachColumn(tf_FFunctor &&_fFunctor) const
	{
		return m_Columns.f_ForEachColumn(fg_Forward<tf_FFunctor>(_fFunctor));
	}

	template <typename t_CRow, typename t_CColumns, typename t_CIndexes, typename t_CConstraints>
	template <typename tf_FFunctor>
	constexpr decltype(auto) TCSqlTable<t_CRow, t_CColumns, t_CIndexes, t_CConstraints>::f_ForEachIndex(tf_FFunctor &&_fFunctor) const
	{
		return m_Indexes.f_ForEachIndex(fg_Forward<tf_FFunctor>(_fFunctor));
	}

	template <typename t_CRow, typename t_CColumns, typename t_CIndexes, typename t_CConstraints>
	template <typename tf_FFunctor>
	constexpr decltype(auto) TCSqlTable<t_CRow, t_CColumns, t_CIndexes, t_CConstraints>::f_ForEachConstraint(tf_FFunctor &&_fFunctor) const
	{
		return m_Constraints.f_ForEachConstraint(fg_Forward<tf_FFunctor>(_fFunctor));
	}

	template <typename t_CRow, typename t_CColumns, typename t_CIndexes, typename t_CConstraints>
	NContainer::TCVector<CSqlColumnDescription> TCSqlTable<t_CRow, t_CColumns, t_CIndexes, t_CConstraints>::f_DescribeColumns() const
	{
		NContainer::TCVector<CSqlColumnDescription> Descriptions;
		f_ForEachColumn
			(
				[&](auto const & ...p_Columns)
				{
					(
						[&]
						{
							Descriptions.f_InsertLast(p_Columns.f_Describe());
						}
						()
						, ...
					);
				}
			)
		;

		return Descriptions;
	}

	template <typename t_CTable, auto t_pIDMember, auto t_pVersionMember, auto ...tp_pSaveMembers>
	constexpr TCSqlRepository<t_CTable, t_pIDMember, t_pVersionMember, tp_pSaveMembers...>::TCSqlRepository(CTable const &_Table)
		: m_Table(_Table)
	{
	}

	template <typename t_CRow, typename t_CColumns, typename t_CIndexes, typename t_CConstraints>
	NContainer::TCVector<CSqlIndexDescription> TCSqlTable<t_CRow, t_CColumns, t_CIndexes, t_CConstraints>::f_DescribeIndexes() const
	{
		NContainer::TCVector<CSqlIndexDescription> Descriptions;
		f_ForEachIndex
			(
				[&](auto const & ...p_Indexes)
				{
					(
						[&]
						{
							if constexpr (requires { p_Indexes.f_Describe(m_Columns); })
								Descriptions.f_InsertLast(p_Indexes.f_Describe(m_Columns));
							else
								Descriptions.f_InsertLast(p_Indexes.f_Describe());
						}
						()
						, ...
					);
				}
			)
		;

		return Descriptions;
	}

	template <typename t_CRow, typename t_CColumns, typename t_CIndexes, typename t_CConstraints>
	NContainer::TCVector<CSqlConstraintDescription> TCSqlTable<t_CRow, t_CColumns, t_CIndexes, t_CConstraints>::f_DescribeConstraints() const
	{
		NContainer::TCVector<CSqlConstraintDescription> Descriptions;
		f_ForEachConstraint
			(
				[&](auto const & ...p_Constraints)
				{
					(
						[&]
						{
							if constexpr (requires { p_Constraints.f_Describe(m_Columns); })
								Descriptions.f_InsertLast(p_Constraints.f_Describe(m_Columns));
							else
								Descriptions.f_InsertLast(p_Constraints.f_Describe());
						}
						()
						, ...
					);
				}
			)
		;

		return Descriptions;
	}
}
