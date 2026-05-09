// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

namespace NMib::NSQL
{
	template <typename tf_CColumn>
	constexpr ch8 const *fg_SqlValidateColumn(tf_CColumn const &_Column)
	{
		constexpr NStr::CStr const *c_pEmptyStr = &NStr::gc_Str<"">.m_Str;

		if (_Column.m_Type == ESqlColumnType::mc_Invalid)
			return "SQL column has invalid type";

		if (fg_IsSet(_Column.m_Options.m_Flags, ESqlColumnFlag::mc_PrimaryKey) && _Column.f_IsNullable())
			return "SQL primary-key column cannot be nullable";

		for (umint iOption = 0; iOption < _Column.m_Options.m_nNonPortableOptions; ++iOption)
		{
			CNonPortableColumnOptions const &Option = _Column.m_Options.m_NonPortableOptions[iOption];
			if (Option.m_pGeneratedSql != c_pEmptyStr && (_Column.m_Options.m_pDefaultSql != c_pEmptyStr || Option.m_pDefaultSql != c_pEmptyStr))
				return "SQL generated column cannot have a default expression";

			if (Option.m_pGeneratedSql != c_pEmptyStr && fg_IsSet(_Column.m_Options.m_Flags, ESqlColumnFlag::mc_PrimaryKey))
				return "SQL generated column cannot be a primary key";
		}

		if (fg_IsSet(_Column.m_Options.m_Flags, ESqlColumnFlag::mc_AutoIncrement))
		{
			if (!fg_IsSet(_Column.m_Options.m_Flags, ESqlColumnFlag::mc_PrimaryKey))
				return "SQL autoincrement column must be a primary key";

			if (!fg_SqlColumnTypeIsInteger(_Column.m_Type))
				return "SQL autoincrement column must use an integer type";

			if
			(
				_Column.m_Type != ESqlColumnType::mc_Integer16
				&& _Column.m_Type != ESqlColumnType::mc_Integer32
				&& _Column.m_Type != ESqlColumnType::mc_Integer64
				&& _Column.m_Type != ESqlColumnType::mc_UnsignedInteger64
			)
			{
				return "SQL autoincrement column must use int16, int32, int64 or uint64";
			}

			if (_Column.m_Options.m_pDefaultSql != c_pEmptyStr)
				return "SQL autoincrement column cannot have a default expression";

			for (umint iOption = 0; iOption < _Column.m_Options.m_nNonPortableOptions; ++iOption)
			{
				if (_Column.m_Options.m_NonPortableOptions[iOption].m_pDefaultSql != c_pEmptyStr)
					return "SQL autoincrement column cannot have a default expression";
			}
		}

		return nullptr;
	}

	template <typename tf_CColumns>
	constexpr bool fg_SqlColumnsContainName(tf_CColumns const &_Columns, NStr::CStr const *_pName)
	{
		bool bContains = false;
		_Columns.f_ForEachColumn
			(
				[&](auto const & ...p_Columns)
				{
					(
						[&]
						{
							bContains = bContains || p_Columns.m_pName == _pName;
						}
						()
						, ...
					);
				}
			)
		;

		return bContains;
	}

	template <typename tf_CColumns>
	constexpr bool fg_SqlColumnsNameIsNullable(tf_CColumns const &_Columns, NStr::CStr const *_pName)
	{
		bool bNullable = false;
		_Columns.f_ForEachColumn
			(
				[&](auto const & ...p_Columns)
				{
					(
						[&]
						{
							bNullable = bNullable || (p_Columns.m_pName == _pName && p_Columns.f_IsNullable());
						}
						()
						, ...
					);
				}
			)
		;

		return bNullable;
	}

	template <typename tf_CColumns>
	constexpr ch8 const *fg_SqlValidateColumns(tf_CColumns const &_Columns)
	{
		ch8 const *pReturn = nullptr;
		_Columns.f_ForEachColumn
			(
				[&](auto const & ...p_Columns)
				{
					(
						[&]
						{
							if (!pReturn)
								pReturn = fg_SqlValidateColumn(p_Columns);
						}
						()
						, ...
					);

					if (pReturn)
						return;

					(
						[&]
						{
							NStr::CStr const *pColumnName = p_Columns.m_pName;
							umint nMatchingColumns = 0;
							(
								[&]
								{
									if (p_Columns.m_pName == pColumnName)
										++nMatchingColumns;
								}
								()
								, ...
							);

							if (nMatchingColumns > 1)
								pReturn = "SQL table has duplicate column names";
						}
						()
						, ...
					);
				}
			)
		;

		return pReturn;
	}

	template <typename tf_CColumns, typename tf_CIndexes>
	constexpr ch8 const *fg_SqlValidateIndexes(tf_CColumns const &_Columns, tf_CIndexes const &_Indexes)
	{
		ch8 const *pError = nullptr;
		_Indexes.f_ForEachIndex
			(
				[&](auto const & ...p_Indexes)
				{
					(
						[&]
						{
							if (pError)
								return;

							using CIndex = NTraits::TCRemoveReferenceAndQualifiers<decltype(p_Indexes)>;
							if constexpr (CIndex::mc_nColumns == 0)
							{
								pError = "SQL index must reference at least one column";
								return;
							}

							if constexpr (requires { p_Indexes.f_ForEachColumnName(_Columns, [](auto const & ...p_Names) {}); })
							{
								p_Indexes.f_ForEachColumnName
									(
										_Columns
										, [&](auto const & ...p_ColumnNames)
										{
											(
												[&]
												{
													if (!fg_SqlColumnsContainName(_Columns, &p_ColumnNames))
														pError = "SQL index references a missing column";
												}
												()
												, ...
											);
										}
									)
								;
							}
							else
							{
								p_Indexes.f_ForEachColumnName
									(
										[&](auto const & ...p_ColumnNames)
										{
											(
												[&]
												{
													if (!fg_SqlColumnsContainName(_Columns, &p_ColumnNames))
														pError = "SQL index references a missing column";
												}
												()
												, ...
											);
										}
									)
								;
							}
						}
						()
						, ...
					);
				}
			)
		;

		return pError;
	}

	template <typename tf_CColumns, typename tf_CConstraints>
	constexpr ch8 const *fg_SqlValidateLocalConstraints(tf_CColumns const &_Columns, tf_CConstraints const &_Constraints)
	{
		ch8 const *pError = nullptr;
		_Constraints.f_ForEachConstraint
			(
				[&](auto const & ...p_Constraints)
				{
					(
						[&]
						{
							if (pError)
								return;

							using CConstraint = NTraits::TCRemoveReferenceAndQualifiers<decltype(p_Constraints)>;
							if constexpr (CConstraint::mc_Type != ESqlConstraintType::mc_Check && CConstraint::mc_nColumns == 0)
							{
								pError = "SQL constraint must reference at least one column";
								return;
							}

							if constexpr (CConstraint::mc_Type != ESqlConstraintType::mc_Check)
							{
								if constexpr (requires { p_Constraints.f_ForEachColumnName(_Columns, [](auto const & ...p_Names) {}); })
								{
									p_Constraints.f_ForEachColumnName
										(
											_Columns
											, [&](auto const & ...p_ColumnNames)
											{
												(
													[&]
													{
														if (!fg_SqlColumnsContainName(_Columns, &p_ColumnNames))
															pError = "SQL constraint references a missing local column";
														else if constexpr (CConstraint::mc_Type == ESqlConstraintType::mc_PrimaryKey)
														{
															if (fg_SqlColumnsNameIsNullable(_Columns, &p_ColumnNames))
																pError = "SQL primary-key column cannot be nullable";
														}
													}
													()
													, ...
												);
											}
										)
									;
								}
								else
								{
									p_Constraints.f_ForEachColumnName
										(
											[&](auto const & ...p_ColumnNames)
											{
												(
													[&]
													{
														if (!fg_SqlColumnsContainName(_Columns, &p_ColumnNames))
															pError = "SQL constraint references a missing local column";
														else if constexpr (CConstraint::mc_Type == ESqlConstraintType::mc_PrimaryKey)
														{
															if (fg_SqlColumnsNameIsNullable(_Columns, &p_ColumnNames))
																pError = "SQL primary-key column cannot be nullable";
														}
													}
													()
													, ...
												);
											}
										)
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

		return pError;
	}

	template <typename tf_CTable>
	constexpr ch8 const *fg_SqlValidateTable(tf_CTable const &_Table)
	{
		if (auto *pError = fg_SqlValidateColumns(_Table.m_Columns))
			return pError;

		if (auto *pError = fg_SqlValidateIndexes(_Table.m_Columns, _Table.m_Indexes))
			return pError;

		if (auto *pError = fg_SqlValidateLocalConstraints(_Table.m_Columns, _Table.m_Constraints))
			return pError;

		return nullptr;
	}

	template <typename tf_CDatabase>
	constexpr ch8 const *fg_SqlValidateReferencedColumn(tf_CDatabase const &_Database, NStr::CStr const *_pTableName, NStr::CStr const *_pColumnName)
	{
		bool bTableFound = false;
		bool bColumnFound = false;
		_Database.f_ForEachTable
			(
				[&](auto const & ...p_Tables)
				{
					(
						[&]
						{
							if (p_Tables.m_pName == _pTableName)
							{
								bTableFound = true;
								bColumnFound = bColumnFound || fg_SqlColumnsContainName(p_Tables.m_Columns, _pColumnName);
							}
						}
						()
						, ...
					);
				}
			)
		;

		if (!bTableFound)
			return "SQL foreign key references a missing table";

		if (!bColumnFound)
			return "SQL foreign key references a missing column";

		return nullptr;
	}

	template <typename tf_CDatabase, typename tf_CConstraint>
	constexpr ch8 const *fg_SqlValidateForeignKeyConstraint(tf_CDatabase const &_Database, tf_CConstraint const &_Constraint)
	{
		ch8 const *pError = nullptr;
		using CConstraint = NTraits::TCRemoveReferenceAndQualifiers<tf_CConstraint>;
		if constexpr (CConstraint::mc_Type == ESqlConstraintType::mc_ForeignKey)
		{
			if constexpr (CConstraint::mc_nReferencedColumns != CConstraint::mc_nColumns)
				return "SQL foreign key column count does not match referenced column count";

			_Constraint.f_ForEachReferencedColumnName
				(
					[&](auto const & ...p_ColumnNames)
					{
						(
							[&]
							{
								if (!pError)
									pError = fg_SqlValidateReferencedColumn(_Database, _Constraint.m_Reference.m_pTableName, &p_ColumnNames);
							}
							()
							, ...
						);
					}
				)
			;
		}

		return pError;
	}

	template <typename tf_CDatabase>
	constexpr umint fg_SqlCountDatabaseIndexName(tf_CDatabase const &_Database, NStr::CStr const *_pIndexName)
	{
		umint nMatching = 0;
		_Database.f_ForEachTable
			(
				[&](auto const & ...p_Tables)
				{
					(
						[&]
						{
							p_Tables.f_ForEachIndex
								(
									[&](auto const & ...p_Indexes)
									{
										(
											[&]
											{
												if (p_Indexes.m_pName == _pIndexName)
													++nMatching;
											}
											()
											, ...
										);
									}
								)
							;
						}
						()
						, ...
					);
				}
			)
		;
		return nMatching;
	}

	template <typename tf_CDatabase>
	constexpr ch8 const *fg_SqlValidateDatabase(tf_CDatabase const &_Database)
	{
		ch8 const *pError = nullptr;
		_Database.f_ForEachTable
			(
				[&](auto const & ...p_Tables)
				{
					(
						[&]
						{
							auto const &Table = p_Tables;
							umint nMatchingTables = 0;
							(
								[&]
								{
									if (Table.m_pName == p_Tables.m_pName)
										++nMatchingTables;
								}
								()
								, ...
							);

							if (nMatchingTables > 1)
							{
								if (!pError)
								{
									pError = "SQL database has duplicate table names";
									return;
								}
							}

							if (!pError && (pError = fg_SqlValidateTable(Table)))
								return;

							Table.f_ForEachConstraint
								(
									[&](auto const & ...p_Constraints)
									{
										(
											[&]
											{
												if (!pError)
													pError = fg_SqlValidateForeignKeyConstraint(_Database, p_Constraints);
											}
											()
											, ...
										);
									}
								)
							;

							// Index names are schema-wide, and CREATE INDEX IF NOT EXISTS silently skips a name another table's index already uses.
							Table.f_ForEachIndex
								(
									[&](auto const & ...p_Indexes)
									{
										(
											[&]
											{
												if (!pError && fg_SqlCountDatabaseIndexName(_Database, p_Indexes.m_pName) > 1)
													pError = "SQL database has duplicate index names";
											}
											()
											, ...
										);
									}
								)
							;
						}
						()
						, ...
					);
				}
			)
		;
		return pError;
	}
}
