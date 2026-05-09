// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

namespace NMib::NSQL::NPrivate
{
	template <typename tf_CMember, typename tf_CValue>
	constexpr bool fg_SqlInsertValueMatchesMember()
	{
		using CMember = NTraits::TCRemoveReferenceAndQualifiers<tf_CMember>;
		using CValue = NTraits::TCRemoveReferenceAndQualifiers<tf_CValue>;
		using CStoredMember = NStorage::TCOptionalType<CMember>;
		using CSqlType = typename TCSqlTypeTraits<CStoredMember>::CSqlType;

		return NTraits::cIsConstructibleWith<CMember, tf_CValue &&>
			|| NTraits::cIsConstructibleWith<CSqlType, tf_CValue &&>
			|| NTraits::cIsConvertible<CValue, CMember>
			|| NTraits::cIsConvertible<CValue, CSqlType>
		;
	}

	template <auto tf_pMember, typename tf_CValue>
	constexpr bool fg_SqlPreparedInsertValueMatchesMember()
	{
		using CMember = typename TCSqlMemberPointerTraits<tf_pMember>::CMember;

		return fg_SqlInsertValueMatchesMember<CMember, tf_CValue>();
	}

	template <auto &tf_Table, typename tf_CColumn>
	constexpr bool fg_SqlTableColumnIsInPrimaryKeyConstraint(tf_CColumn const &_Column)
	{
		bool bPrimaryKey = false;
		tf_Table.f_ForEachConstraint
			(
				[&](auto const & ...p_Constraints)
				{
					(
						[&]
						{
							if constexpr (requires { p_Constraints.mc_Type; })
							{
								if constexpr (p_Constraints.mc_Type == ESqlConstraintType::mc_PrimaryKey)
								{
									if constexpr (requires { p_Constraints.f_MemberIsInConstraint(_Column.m_pMember); })
										bPrimaryKey = bPrimaryKey || p_Constraints.f_MemberIsInConstraint(_Column.m_pMember);
									else
									{
										p_Constraints.f_ForEachColumnName
											(
												[&](auto const & ...p_ColumnNames)
												{
													bPrimaryKey = bPrimaryKey || ((&_Column.f_Name() == &p_ColumnNames) || ...);
												}
											)
										;
									}
								}
							}
						}
						()
						, ...
					);
				}
			)
		;

		return bPrimaryKey;
	}

	template <auto &tf_Table, typename tf_CColumn>
	constexpr bool fg_SqlTableColumnIsPrimaryKey(tf_CColumn const &_Column)
	{
		return fg_IsSet(_Column.m_Flags, ESqlColumnFlag::mc_PrimaryKey) || fg_SqlTableColumnIsInPrimaryKeyConstraint<tf_Table>(_Column);
	}

	template <auto &tf_Table, auto tf_pMember>
	constexpr bool fg_SqlTableMemberIsPrimaryKey()
	{
		bool bPrimaryKey = false;
		tf_Table.f_ForEachColumn
			(
				[&](auto const & ...p_Columns)
				{
					(
						[&]
						{
							if constexpr (requires { p_Columns.m_pMember == tf_pMember; })
							{
								if (p_Columns.m_pMember == tf_pMember)
									bPrimaryKey = fg_SqlTableColumnIsPrimaryKey<tf_Table>(p_Columns);
							}
						}
						()
						, ...
					);
				}
			)
		;

		return bPrimaryKey;
	}

	template <auto &tf_Table, auto ...tfp_pMembers>
	constexpr bool fg_SqlTableMembersArePrimaryKey()
	{
		return (fg_SqlTableMemberIsPrimaryKey<tf_Table, tfp_pMembers>() && ...);
	}

	template <auto ...tfp_pMembers>
	constexpr bool fg_SqlMembersAreDistinct()
	{
		// Each member equals itself, so any duplicate makes the number of matches exceed the number of members.
		umint nEqualPairs = 0;
		(
			[&]<auto tf_pMember>()
			{
				(
					[&]
					{
						if constexpr (requires { tf_pMember == tfp_pMembers; })
						{
							if (tf_pMember == tfp_pMembers)
								++nEqualPairs;
						}
					}
					()
					, ...
				);
			}
			.template operator ()<tfp_pMembers>()
			, ...
		);

		return nEqualPairs == sizeof...(tfp_pMembers);
	}

	template <auto &t_Table, auto ...tp_pMembers>
	constexpr bool TCSqlCompositeIDMatchesTable<t_Table, TCSqlCompositeID<tp_pMembers...>>::fs_Matches()
	{
		return sizeof...(tp_pMembers) > 1
			&& fg_SqlTablePrimaryKeyColumnCount<t_Table>() == sizeof...(tp_pMembers)
			&& fg_SqlTableMembersArePrimaryKey<t_Table, tp_pMembers...>()
			&& fg_SqlMembersAreDistinct<tp_pMembers...>()
		;
	}

	template <auto &tf_Table, typename tf_CCompositeID>
	constexpr bool fg_SqlCompositeIDMatchesTable()
	{
		return TCSqlCompositeIDMatchesTable<tf_Table, tf_CCompositeID>::fs_Matches();
	}

	template <auto &tf_Table, auto tf_pMember>
	constexpr bool fg_SqlTableMemberIsGeneratedPrimaryKey()
	{
		bool bGeneratedPrimaryKey = false;
		tf_Table.f_ForEachColumn
			(
				[&](auto const & ...p_Columns)
				{
					(
						[&]
						{
							if constexpr (requires { p_Columns.m_pMember == tf_pMember; })
							{
								if (p_Columns.m_pMember == tf_pMember)
								{
									bGeneratedPrimaryKey =
										fg_IsSet(p_Columns.m_Flags, ESqlColumnFlag::mc_PrimaryKey)
										&& fg_IsSet(p_Columns.m_Flags, ESqlColumnFlag::mc_AutoIncrement)
									;
								}
							}
						}
						()
						, ...
					);
				}
			)
		;

		return bGeneratedPrimaryKey;
	}

	template <auto &tf_Table>
	constexpr umint fg_SqlTablePrimaryKeyColumnCount()
	{
		umint nPrimaryKeys = 0;
		tf_Table.f_ForEachColumn
			(
				[&](auto const & ...p_Columns)
				{
					(
						[&]
						{
							if (fg_SqlTableColumnIsPrimaryKey<tf_Table>(p_Columns))
								++nPrimaryKeys;
						}
						()
						, ...
					);
				}
			)
		;

		return nPrimaryKeys;
	}

	template <auto &tf_Table>
	constexpr umint fg_SqlTableGeneratedPrimaryKeyColumnCount()
	{
		umint nGeneratedPrimaryKeys = 0;
		tf_Table.f_ForEachColumn
			(
				[&](auto const & ...p_Columns)
				{
					(
						[&]
						{
							if
							(
								fg_IsSet(p_Columns.m_Flags, ESqlColumnFlag::mc_PrimaryKey)
								&& fg_IsSet(p_Columns.m_Flags, ESqlColumnFlag::mc_AutoIncrement)
							)
							{
								++nGeneratedPrimaryKeys;
							}
						}
						()
						, ...
					);
				}
			)
		;

		return nGeneratedPrimaryKeys;
	}

	template <auto &tf_PreparedInsert>
	constexpr umint fg_SqlPreparedInsertGeneratedPrimaryKeyColumnCount()
	{
		return fg_SqlTableGeneratedPrimaryKeyColumnCount<tf_PreparedInsert.m_Table>();
	}

	template <auto tf_pMember>
	constexpr auto fg_SqlPrimaryKeyPredicate()
	{
		return fg_SqlParamEq<tf_pMember>();
	}

	template <auto tf_pMember0, auto tf_pMember1, auto ...tfp_pMembers>
	constexpr auto fg_SqlPrimaryKeyPredicate()
	{
		return fg_SqlAnd(fg_SqlParamEq<tf_pMember0>(), fg_SqlPrimaryKeyPredicate<tf_pMember1, tfp_pMembers...>());
	}

	template <auto &t_Table, auto ...tp_pMembers, typename ...tp_CValues>
	constexpr bool TCSqlCompositeIDSelectParametersMatch<t_Table, TCSqlCompositeID<tp_pMembers...>, tp_CValues...>::fs_Matches()
	{
		return fg_SqlPreparedSelectParametersMatch<gc_SqlSelectByID<t_Table, tp_pMembers...>, tp_CValues...>();
	}

	template <auto &tf_Table, typename tf_CCompositeID, typename ...tfp_CValues>
	constexpr bool fg_SqlCompositeIDSelectParametersMatch()
	{
		return TCSqlCompositeIDSelectParametersMatch<tf_Table, tf_CCompositeID, tfp_CValues...>::fs_Matches();
	}

	template <auto &t_Table, auto ...tp_pMembers, typename ...tp_CValues>
	constexpr bool TCSqlCompositeIDDeleteValuesMatch<t_Table, TCSqlCompositeID<tp_pMembers...>, tp_CValues...>::fs_Matches()
	{
		return fg_SqlPreparedDeleteValuesMatch<gc_SqlDeleteByID<t_Table, tp_pMembers...>, tp_CValues...>();
	}

	template <auto &tf_Table, typename tf_CCompositeID, typename ...tfp_CValues>
	constexpr bool fg_SqlCompositeIDDeleteValuesMatch()
	{
		return TCSqlCompositeIDDeleteValuesMatch<tf_Table, tf_CCompositeID, tfp_CValues...>::fs_Matches();
	}

	constexpr bool TCSqlParameterMembersMatch<TCSqlMemberList<>>::fs_Match()
	{
		return true;
	}

	template <auto t_pMember, auto ...tp_pMembers, typename t_CParam, typename ...tp_CParams>
	constexpr bool TCSqlParameterMembersMatch<TCSqlMemberList<t_pMember, tp_pMembers...>, t_CParam, tp_CParams...>::fs_Match()
	{
		return fg_SqlPreparedInsertValueMatchesMember<t_pMember, t_CParam>() && TCSqlParameterMembersMatch<TCSqlMemberList<tp_pMembers...>, tp_CParams...>::fs_Match();
	}

	constexpr bool TCSqlParameterTypesMatch<TCSqlTypeList<>>::fs_Match()
	{
		return true;
	}

	template <typename t_CType, typename ...tp_CTypes, typename t_CParam, typename ...tp_CParams>
	constexpr bool TCSqlParameterTypesMatch<TCSqlTypeList<t_CType, tp_CTypes...>, t_CParam, tp_CParams...>::fs_Match()
	{
		return fg_SqlInsertValueMatchesMember<t_CType, t_CParam>() && TCSqlParameterTypesMatch<TCSqlTypeList<tp_CTypes...>, tp_CParams...>::fs_Match();
	}

	template <auto &tf_PreparedSelect, typename ...tfp_CParams>
	constexpr bool fg_SqlPreparedSelectParametersMatch()
	{
		using CPreparedSelect = NTraits::TCDecay<decltype(tf_PreparedSelect)>;
		using CParameterTypes = typename TCSqlPreparedSelectParameterTypesList<CPreparedSelect>::CType;
		if constexpr (CParameterTypes::mc_nTypes != sizeof...(tfp_CParams))
			return false;
		else
			return TCSqlParameterTypesMatch<CParameterTypes, tfp_CParams...>::fs_Match();
	}

	template <auto &tf_PreparedSelect, typename tf_CParam>
	constexpr bool fg_SqlPreparedSelectParameterMatches()
	{
		return fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect, tf_CParam>();
	}

	template <auto &tf_PreparedSelect>
	constexpr bool fg_SqlPreparedSelectHasNoParameters()
	{
		return fg_SqlPreparedSelectParametersMatch<tf_PreparedSelect>();
	}

	template <typename tf_CColumn>
	constexpr bool fg_SqlColumnIsGenerated(tf_CColumn const &_Column)
	{
		constexpr NStr::CStr const *c_pEmptyStr = &NStr::gc_Str<"">.m_Str;
		for (umint iOption = 0; iOption < _Column.m_Options.m_nNonPortableOptions; ++iOption)
		{
			if (_Column.m_Options.m_NonPortableOptions[iOption].m_pGeneratedSql != c_pEmptyStr)
				return true;
		}

		return false;
	}

	template <typename tf_CColumn>
	constexpr bool fg_SqlPreparedInsertColumnIsImplicitlySelected(tf_CColumn const &_Column)
	{
		// The database assigns autoincrement keys and computes generated columns, so implicit inserts and upserts omit both.
		if (fg_SqlColumnIsGenerated(_Column))
			return false;

		return !(fg_IsSet(_Column.m_Flags, ESqlColumnFlag::mc_PrimaryKey) && fg_IsSet(_Column.m_Flags, ESqlColumnFlag::mc_AutoIncrement));
	}

	template <typename ...tfp_CValues>
	constexpr bool TCSqlPreparedInsertValueMatcher<>::fs_Matches()
	{
		return sizeof...(tfp_CValues) == 0;
	}

	template <auto t_pMember, auto ...tp_pMembers>
	constexpr bool TCSqlPreparedInsertValueMatcher<t_pMember, tp_pMembers...>::fs_Matches()
	{
		return false;
	}

	template <auto t_pMember, auto ...tp_pMembers>
	template <typename tf_CValue, typename ...tfp_CValues>
	constexpr bool TCSqlPreparedInsertValueMatcher<t_pMember, tp_pMembers...>::fs_Matches()
	{
		if constexpr (sizeof...(tp_pMembers) != sizeof...(tfp_CValues))
			return false;
		else
			return fg_SqlPreparedInsertValueMatchesMember<t_pMember, tf_CValue>() && TCSqlPreparedInsertValueMatcher<tp_pMembers...>::template fs_Matches<tfp_CValues...>();
	}

	template <auto &tf_PreparedInsert, umint tf_iColumn, umint tf_iValue, typename ...tfp_CValues>
	constexpr bool fg_SqlPreparedInsertImplicitValuesMatch()
	{
		using CPreparedInsert = NTraits::TCDecay<decltype(tf_PreparedInsert)>;
		if constexpr (tf_iColumn == CPreparedInsert::CTable::mc_nColumns)
			return tf_iValue == sizeof...(tfp_CValues);
		else
		{
			constexpr auto const &c_Column = fg_Get<tf_iColumn>(tf_PreparedInsert.m_Table.m_Columns.m_Columns);
			if constexpr (fg_SqlPreparedInsertColumnIsImplicitlySelected(c_Column))
			{
				if constexpr (tf_iValue == sizeof...(tfp_CValues))
					return false;
				else
				{
					using CMember = typename NTraits::TCRemoveReferenceAndQualifiers<decltype(c_Column)>::CMember;
					using CValue = NStorage::TCTuple_Get<tf_iValue, NStorage::TCTuple<tfp_CValues...>>;

					return fg_SqlInsertValueMatchesMember<CMember, CValue>() && fg_SqlPreparedInsertImplicitValuesMatch<tf_PreparedInsert, tf_iColumn + 1, tf_iValue + 1, tfp_CValues...>();
				}
			}
			else
				return fg_SqlPreparedInsertImplicitValuesMatch<tf_PreparedInsert, tf_iColumn + 1, tf_iValue, tfp_CValues...>();
		}
	}

	template <auto &tf_PreparedInsert, typename ...tfp_CValues>
	constexpr bool fg_SqlPreparedInsertImplicitRowValueMatches()
	{
		if constexpr (sizeof...(tfp_CValues) != 1)
			return false;
		else
		{
			using CPreparedInsert = NTraits::TCDecay<decltype(tf_PreparedInsert)>;
			using CValue = NStorage::TCTuple_Get<0, NStorage::TCTuple<tfp_CValues...>>;
			return !NTraits::cIsReference<CValue> && NTraits::cIsSame<NTraits::TCRemoveReferenceAndQualifiers<CValue>, typename CPreparedInsert::CRow>;
		}
	}

	template <auto &tf_PreparedInsert, typename ...tfp_CValues>
	constexpr bool fg_SqlPreparedInsertValuesMatch()
	{
		using CPreparedInsert = NTraits::TCDecay<decltype(tf_PreparedInsert)>;
		return []<auto ...tfp_pMembers>(TCSqlPreparedInsert<typename CPreparedInsert::CTable, tfp_pMembers...> const *_pPreparedInsert)
			{
				if constexpr (sizeof...(tfp_pMembers) == 0)
				{
					return fg_SqlPreparedInsertImplicitRowValueMatches<tf_PreparedInsert, tfp_CValues...>()
						|| fg_SqlPreparedInsertImplicitValuesMatch<tf_PreparedInsert, 0, 0, tfp_CValues...>()
					;
				}
				else
					return TCSqlPreparedInsertValueMatcher<tfp_pMembers...>::template fs_Matches<tfp_CValues...>();
			}
			(static_cast<CPreparedInsert const *>(nullptr))
		;
	}

	template <auto &tf_PreparedUpdate, typename ...tfp_CValues>
	constexpr bool fg_SqlPreparedUpdateValuesMatch()
	{
		// Subqueries can bind parameters that do not name table members, such as a LIMIT or HAVING value.
		using CPreparedUpdate = NTraits::TCDecay<decltype(tf_PreparedUpdate)>;
		using CSetTypes = typename TCSqlTypeListForMemberList<typename TCSqlSetParameterMembers<typename CPreparedUpdate::CSet>::CType>::CType;
		using CPredicateTypes = typename TCSqlPredicateParameterTypes<typename CPreparedUpdate::CPredicate>::CType;
		using CParameterTypes = typename TCSqlTypeListConcat<CSetTypes, CPredicateTypes>::CType;
		if constexpr (CParameterTypes::mc_nTypes != sizeof...(tfp_CValues))
			return false;
		else
			return TCSqlParameterTypesMatch<CParameterTypes, tfp_CValues...>::fs_Match();
	}

	template <auto &tf_PreparedDelete, typename ...tfp_CValues>
	constexpr bool fg_SqlPreparedDeleteValuesMatch()
	{
		using CPreparedDelete = NTraits::TCDecay<decltype(tf_PreparedDelete)>;
		using CParameterTypes = typename TCSqlPredicateParameterTypes<typename CPreparedDelete::CPredicate>::CType;
		if constexpr (CParameterTypes::mc_nTypes != sizeof...(tfp_CValues))
			return false;
		else
			return TCSqlParameterTypesMatch<CParameterTypes, tfp_CValues...>::fs_Match();
	}

	// An implicit insert omits autoincrement keys. Using one as the conflict target would leave the upsert without the caller's key to match.
	template <auto &tf_Table, auto ...tfp_pMembers>
	constexpr bool fg_SqlUpsertConflictColumnsAreInserted(TCSqlSelectedColumns<tfp_pMembers...> const &_Conflict)
	{
		return (!fg_SqlTableMemberIsGeneratedPrimaryKey<tf_Table, tfp_pMembers>() && ...);
	}

	template <auto &tf_PreparedUpsert, typename ...tfp_CValues>
	constexpr bool fg_SqlPreparedUpsertValuesMatch()
	{
		return fg_SqlUpsertConflictColumnsAreInserted<tf_PreparedUpsert.m_Table>(tf_PreparedUpsert.m_Conflict)
			&& fg_SqlTableImplicitInsertValuesMatch<tf_PreparedUpsert.m_Table, tfp_CValues...>()
		;
	}

	template <typename tf_CTable, umint tf_iColumn, typename ...tfp_CValues>
	constexpr bool fg_SqlTableInsertValuesMatchFrom()
	{
		if constexpr (sizeof...(tfp_CValues) + tf_iColumn != tf_CTable::mc_nColumns)
			return false;
		else
		{
			return []<umint ...tfp_iValues>(NMeta::TCIndices<tfp_iValues...> _ValueIndices)
				{
					return
						(
							[]<umint tf_iValue>()
							{
								using CColumn = NStorage::TCTuple_Get<tf_iColumn + tf_iValue, typename tf_CTable::CColumns::CColumns>;
								using CMember = typename CColumn::CMember;
								using CValue = NStorage::TCTuple_Get<tf_iValue, NStorage::TCTuple<tfp_CValues...>>;

								return fg_SqlInsertValueMatchesMember<CMember, CValue>();
							}.template operator ()<tfp_iValues>() && ...
						)
					;
				}
				(NMeta::TCConsecutiveIndices<sizeof...(tfp_CValues)>())
			;
		}
	}

	template <typename tf_CTable, typename ...tfp_CValues>
	constexpr bool fg_SqlTableInsertValuesMatch()
	{
		if constexpr (sizeof...(tfp_CValues) == 0)
			return false;
		else
			return fg_SqlTableInsertValuesMatchFrom<tf_CTable, 0, tfp_CValues...>();
	}

	// An unmatched LEFT JOIN row has NULL in every right-hand column. The row mapper rejects NULL for non-nullable members.
	template <typename tf_CTable>
	consteval bool fg_SqlTableMembersAllNullable()
	{
		return []<umint ...tfp_iColumns>(NMeta::TCIndices<tfp_iColumns...> _ColumnIndices)
			{
				return (NStorage::cIsOptional<typename NStorage::TCTuple_Get<tfp_iColumns, typename tf_CTable::CColumns::CColumns>::CMember> && ...);
			}
			(NMeta::TCConsecutiveIndices<tf_CTable::mc_nColumns>())
		;
	}

	template <auto &tf_Table, umint tf_iColumn, umint tf_iValue, typename ...tfp_CValues>
	constexpr bool fg_SqlTableImplicitInsertValuesMatchFrom()
	{
		using CTable = NTraits::TCDecay<decltype(tf_Table)>;
		if constexpr (tf_iColumn == CTable::mc_nColumns)
			return tf_iValue == sizeof...(tfp_CValues);
		else
		{
			constexpr auto const &c_Column = fg_Get<tf_iColumn>(tf_Table.m_Columns.m_Columns);
			if constexpr (!fg_SqlPreparedInsertColumnIsImplicitlySelected(c_Column))
				return fg_SqlTableImplicitInsertValuesMatchFrom<tf_Table, tf_iColumn + 1, tf_iValue, tfp_CValues...>();
			else if constexpr (tf_iValue == sizeof...(tfp_CValues))
				return false;
			else
			{
				using CMember = typename NTraits::TCRemoveReferenceAndQualifiers<decltype(c_Column)>::CMember;
				using CValue = NStorage::TCTuple_Get<tf_iValue, NStorage::TCTuple<tfp_CValues...>>;
				return fg_SqlInsertValueMatchesMember<CMember, CValue>() && fg_SqlTableImplicitInsertValuesMatchFrom<tf_Table, tf_iColumn + 1, tf_iValue + 1, tfp_CValues...>();
			}
		}
	}

	template <auto &tf_Table, typename ...tfp_CValues>
	constexpr bool fg_SqlTableImplicitInsertValuesMatch()
	{
		if constexpr (sizeof...(tfp_CValues) == 0)
			return false;
		else
		{
			// Accepting the full row would bind extra values whenever the implicit insert omits an autoincrement key or generated column.
			return fg_SqlTableImplicitInsertValuesMatchFrom<tf_Table, 0, 0, tfp_CValues...>();
		}
	}
}
