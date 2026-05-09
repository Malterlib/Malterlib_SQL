// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

#include <Mib/SQL/Database>
#include <Mib/Test/Exception>

#include "Test_Malterlib_SQL_DatabaseSchemaMigrations.h"

namespace NMib::NSQL::NTest::NDatabaseBackend
{
	using FCreateBackend = NFunction::TCFunctionMovable<NConcurrency::TCActor<ICSqlDatabaseBackendActor> (ICSqlSchemaVersions const *_pSchemaVersions)>;

	struct CPersonRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Email;
	};

	struct CProfileRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Email;
		NStr::CStr m_DisplayName;
	};

	struct CProfileProjection
	{
		NStr::CStr m_Email;
		NStr::CStr m_DisplayName;
	};

	struct CPersonProfileJoin
	{
		CPersonRow m_Person;
		CProfileRow m_Profile;
	};

	struct CFullMutationRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Label;
	};

	struct CUpsertRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Email;
		NStr::CStr m_DisplayName;
	};

	struct CPersonProfileUpsertJoin
	{
		CPersonRow m_Person;
		CProfileRow m_Profile;
		CUpsertRow m_Upsert;
	};

	struct CLeftJoinParentRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Key;
	};

	struct CLeftJoinChildRow
	{
		NStorage::TCOptional<NStr::CStr> m_Key;
		NStorage::TCOptional<NStr::CStr> m_Value;
	};

	struct CMappedAmount
	{
		fp64 m_Value = 0.0;
	};

	struct CMappedAmountRow
	{
		int64 m_ID = 0;
		CMappedAmount m_Amount;
	};

	struct CAccountID
	{
		constexpr CAccountID() = default;
		constexpr CAccountID(uint64 _Value);

		constexpr operator uint64 () const;

		constexpr auto operator <=> (CAccountID const &_Other) const noexcept = default;
		constexpr bool operator == (CAccountID const &_Other) const noexcept = default;

		uint64 m_Value = 0;
	};

	struct CStorageOnlyID
	{
		constexpr CStorageOnlyID() = default;
		constexpr CStorageOnlyID(uint64 _Value) = delete;

		constexpr auto operator <=> (CStorageOnlyID const &_Other) const noexcept = default;
		constexpr bool operator == (CStorageOnlyID const &_Other) const noexcept = default;

		uint64 m_Value = 0;
	};

	struct CInvalidMappedBackendWrapper
	{
		void *m_pValue = nullptr;
	};

	enum class EAccountState : uint8
	{
		mc_Disabled  = 1
		, mc_Enabled = 2
	};

	// Conversion in either direction throws for values outside 0 through 1,000,000.
	struct CCheckedValue
	{
		auto operator <=> (CCheckedValue const &_Other) const noexcept = default;
		bool operator == (CCheckedValue const &_Other) const noexcept = default;

		int64 m_Value = 0;
	};
}

namespace NMib::NSQL
{
	template <>
	struct TCSqlTypeTraits<NTest::NDatabaseBackend::CAccountID> : public TCSqlMappedTypeTraits<NTest::NDatabaseBackend::CAccountID, uint64>
	{
	};

	template <>
	struct TCSqlTypeTraits<NTest::NDatabaseBackend::CMappedAmount> : public TCSqlMappedTypeTraits<NTest::NDatabaseBackend::CMappedAmount, fp64>
	{
	};

	// The SQL floating-point storage type determines how this member sums.
	static_assert
		(
			NTraits::cIsSame
			<
				typename TCSqlExpressionResultType<TCSqlAggregateExpression<ESqlSelectExpressionType::mc_Sum, &NTest::NDatabaseBackend::CMappedAmountRow::m_Amount>>::CType
				, NStorage::TCOptional<fp64>
			>
		)
	;

	template <>
	struct TCSqlTypeTraits<NTest::NDatabaseBackend::CStorageOnlyID>
	{
		using CSqlType = uint64;

		static constexpr CSqlType fs_ToSqlStorage(NTest::NDatabaseBackend::CStorageOnlyID const &_Value);
		static constexpr NTest::NDatabaseBackend::CStorageOnlyID fs_FromSqlStorage(CSqlType _Value);

		static constexpr bool mc_bSupported = true;
		static constexpr ESqlColumnType mc_ColumnType = ESqlColumnType::mc_UnsignedInteger64;
		static constexpr ESqlValueType mc_ValueType = ESqlValueType::mc_UnsignedInteger64;
	};

	template <>
	struct TCSqlTypeTraits<NTest::NDatabaseBackend::CInvalidMappedBackendWrapper> : public TCSqlMappedTypeTraits<NTest::NDatabaseBackend::CInvalidMappedBackendWrapper, void *>
	{
	};

	template <>
	struct TCSqlTypeTraits<NTest::NDatabaseBackend::CCheckedValue>
	{
		using CSqlType = int64;

		static CSqlType fs_ToSqlStorage(NTest::NDatabaseBackend::CCheckedValue const &_Value);
		static NTest::NDatabaseBackend::CCheckedValue fs_FromSqlStorage(CSqlType _Value);

		static constexpr bool mc_bSupported = true;
		static constexpr ESqlColumnType mc_ColumnType = ESqlColumnType::mc_Integer64;
		static constexpr ESqlValueType mc_ValueType = ESqlValueType::mc_Integer64;
	};
}

namespace NMib::NSQL::NTest::NDatabaseBackend
{
	struct CCheckedRow
	{
		CCheckedValue m_ID;
		int64 m_Version = 0;
		CCheckedValue m_Value;
	};

	struct CStorageOnlyInsertRow
	{
		CStorageOnlyID m_ID;
	};

	struct CValueTypesRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Key;
		int8 m_Int8 = 0;
		int16 m_Int16 = 0;
		int32 m_Int32 = 0;
		int64 m_Int64 = 0;
		uint8 m_UInt8 = 0;
		uint16 m_UInt16 = 0;
		uint32 m_UInt32 = 0;
		uint64 m_UInt64 = 0;
		bool m_bFlag = false;
		fp32 m_Float32 = 0;
		fp64 m_Float64 = 0;
		NContainer::CIOByteVector m_Blob;
		NTime::CTime m_Time;
		EAccountState m_State = EAccountState::mc_Disabled;
		CAccountID m_AccountID;
	};

	struct CValueExpressionProjectionRow
	{
		NStr::CStr m_UpperKey;
		int64 m_KeyLength = 0;
		int64 m_Sum = 0;
		fp64 m_FloatValue = 0;
	};

	// Aliasing the same expression into either member produces identical SQL and query IDs but different row mappings.
	// The -1 sentinels expose decoding into the wrong member.
	struct CAliasReuseRow
	{
		int64 m_First = -1;
		int64 m_Second = -1;
	};

	struct CNullableTypesRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Key;
		NStorage::TCOptional<int32> m_Integer;
		NStorage::TCOptional<NStr::CStr> m_Text;
		NStorage::TCOptional<bool> m_Boolean;
		NStorage::TCOptional<NContainer::CIOByteVector> m_Blob;
		NStorage::TCOptional<NTime::CTime> m_Time;
	};

	struct CDefaultValuesRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Key;
		bool m_bEnabled = false;
		uint16 m_RetryCount = 0;
		NStr::CStr m_Label;
	};

	struct CConversionFailureRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Key;
		uint8 m_Tiny = 0;
	};

	struct CSaveRow
	{
		int64 m_ID = 0;
		int64 m_Version = 0;
		NStr::CStr m_Email;
		NStr::CStr m_DisplayName;
	};

	struct CCompositeThreeRow
	{
		uint64 m_TenantID = 0;
		NStr::CStr m_Category;
		NStr::CStr m_Key;
		NStr::CStr m_Value;
	};

	constexpr auto gc_PersonTable = fg_SqlTable<CPersonRow>
		(
			NStr::gc_Str<"people">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CPersonRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"email">, &CPersonRow::m_Email)
			)
		)
	;

	constexpr auto gc_ProfileTable = fg_SqlTable<CProfileRow>
		(
			NStr::gc_Str<"profiles">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CProfileRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"email">, &CProfileRow::m_Email)
				, fg_SqlColumn(NStr::gc_Str<"display_name">, &CProfileRow::m_DisplayName)
			)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"idx_profiles_email">, NStr::gc_Str<"email">))
		)
	;

	constexpr auto gc_FullMutationTable = fg_SqlTable<CFullMutationRow>
		(
			NStr::gc_Str<"full_mutation_rows">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CFullMutationRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"label">, &CFullMutationRow::m_Label)
			)
		)
	;

	constexpr auto gc_UpsertTable = fg_SqlTable<CUpsertRow>
		(
			NStr::gc_Str<"upsert_people">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CUpsertRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"email">, &CUpsertRow::m_Email)
				, fg_SqlColumn(NStr::gc_Str<"display_name">, &CUpsertRow::m_DisplayName)
			)
			, fg_SqlIndexes(fg_SqlIndex(NStr::gc_Str<"idx_upsert_people_email">, ESqlIndexFlag::mc_Unique, NStr::gc_Str<"email">))
		)
	;

	constexpr auto gc_LeftJoinParentTable = fg_SqlTable<CLeftJoinParentRow>
		(
			NStr::gc_Str<"left_join_parents">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CLeftJoinParentRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"key_value">, &CLeftJoinParentRow::m_Key)
			)
		)
	;

	constexpr auto gc_LeftJoinChildTable = fg_SqlTable<CLeftJoinChildRow>
		(
			NStr::gc_Str<"left_join_children">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"key_value">, &CLeftJoinChildRow::m_Key), fg_SqlColumn(NStr::gc_Str<"child_value">, &CLeftJoinChildRow::m_Value))
		)
	;

	constexpr auto gc_ValueTypesTable = fg_SqlTable<CValueTypesRow>
		(
			NStr::gc_Str<"value_types">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CValueTypesRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"key">, &CValueTypesRow::m_Key)
				, fg_SqlColumn(NStr::gc_Str<"int8_value">, &CValueTypesRow::m_Int8)
				, fg_SqlColumn(NStr::gc_Str<"int16_value">, &CValueTypesRow::m_Int16)
				, fg_SqlColumn(NStr::gc_Str<"int32_value">, &CValueTypesRow::m_Int32)
				, fg_SqlColumn(NStr::gc_Str<"int64_value">, &CValueTypesRow::m_Int64)
				, fg_SqlColumn(NStr::gc_Str<"uint8_value">, &CValueTypesRow::m_UInt8)
				, fg_SqlColumn(NStr::gc_Str<"uint16_value">, &CValueTypesRow::m_UInt16)
				, fg_SqlColumn(NStr::gc_Str<"uint32_value">, &CValueTypesRow::m_UInt32)
				, fg_SqlColumn(NStr::gc_Str<"uint64_value">, &CValueTypesRow::m_UInt64)
				, fg_SqlColumn(NStr::gc_Str<"flag">, &CValueTypesRow::m_bFlag)
				, fg_SqlColumn(NStr::gc_Str<"float32_value">, &CValueTypesRow::m_Float32)
				, fg_SqlColumn(NStr::gc_Str<"float64_value">, &CValueTypesRow::m_Float64)
				, fg_SqlColumn(NStr::gc_Str<"blob_value">, &CValueTypesRow::m_Blob)
				, fg_SqlColumn(NStr::gc_Str<"time_value">, &CValueTypesRow::m_Time)
				, fg_SqlColumn(NStr::gc_Str<"state">, &CValueTypesRow::m_State)
				, fg_SqlColumn(NStr::gc_Str<"account_id">, &CValueTypesRow::m_AccountID)
			)
		)
	;

	struct CIdOnlyRow
	{
		int64 m_ID = 0;
	};

	constexpr auto gc_IdOnlyTable = fg_SqlTable<CIdOnlyRow>
		(
			NStr::gc_Str<"id_only_default">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CIdOnlyRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement))
		)
	;

	struct CUniqueColumnRow
	{
		int64 m_ID = 0;
		NStr::CStr m_Code;
	};

	constexpr auto gc_UniqueColumnTable = fg_SqlTable<CUniqueColumnRow>
		(
			NStr::gc_Str<"unique_column_test">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CUniqueColumnRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"code">, &CUniqueColumnRow::m_Code, ESqlColumnFlag::mc_Unique)
			)
		)
	;

	constexpr auto gc_NullableTypesTable = fg_SqlTable<CNullableTypesRow>
		(
			NStr::gc_Str<"nullable_types">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CNullableTypesRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"key">, &CNullableTypesRow::m_Key)
				, fg_SqlColumn(NStr::gc_Str<"integer_value">, &CNullableTypesRow::m_Integer)
				, fg_SqlColumn(NStr::gc_Str<"text_value">, &CNullableTypesRow::m_Text)
				, fg_SqlColumn(NStr::gc_Str<"boolean_value">, &CNullableTypesRow::m_Boolean)
				, fg_SqlColumn(NStr::gc_Str<"blob_value">, &CNullableTypesRow::m_Blob)
				, fg_SqlColumn(NStr::gc_Str<"time_value">, &CNullableTypesRow::m_Time)
			)
		)
	;

	constexpr auto gc_DefaultValuesTable = fg_SqlTable<CDefaultValuesRow>
		(
			NStr::gc_Str<"default_values">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CDefaultValuesRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"key">, &CDefaultValuesRow::m_Key)
				, fg_SqlColumn(NStr::gc_Str<"enabled">, &CDefaultValuesRow::m_bEnabled, ESqlColumnFlag::mc_None, NStr::gc_Str<"1">)
				, fg_SqlColumn(NStr::gc_Str<"retry_count">, &CDefaultValuesRow::m_RetryCount, ESqlColumnFlag::mc_None, NStr::gc_Str<"7">)
				, fg_SqlColumn(NStr::gc_Str<"label">, &CDefaultValuesRow::m_Label, ESqlColumnFlag::mc_None, NStr::gc_Str<"'default label'">)
			)
		)
	;

	constexpr auto gc_ConversionFailureTable = fg_SqlTable<CConversionFailureRow>
		(
			NStr::gc_Str<"conversion_failures">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CConversionFailureRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"key">, &CConversionFailureRow::m_Key)
				, fg_SqlColumn(NStr::gc_Str<"tiny_value">, &CConversionFailureRow::m_Tiny, ESqlColumnFlag::mc_None, NStr::gc_Str<"300">)
			)
		)
	;

	constexpr auto gc_SaveTable = fg_SqlTable<CSaveRow>
		(
			NStr::gc_Str<"save_people">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CSaveRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"version">, &CSaveRow::m_Version)
				, fg_SqlColumn(NStr::gc_Str<"email">, &CSaveRow::m_Email)
				, fg_SqlColumn(NStr::gc_Str<"display_name">, &CSaveRow::m_DisplayName)
			)
		)
	;
	constexpr auto gc_SaveRepository = fg_SqlRepository<&CSaveRow::m_ID, &CSaveRow::m_Version, &CSaveRow::m_Email, &CSaveRow::m_DisplayName>(gc_SaveTable);
	constexpr auto gc_CheckedTable = fg_SqlTable<CCheckedRow>
		(
			NStr::gc_Str<"checked_values">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CCheckedRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"version">, &CCheckedRow::m_Version)
				, fg_SqlColumn(NStr::gc_Str<"value">, &CCheckedRow::m_Value)
			)
		)
	;
	constexpr auto gc_CheckedDatabase = fg_SqlDatabase(NStr::gc_Str<"checked_database">, gc_CheckedTable);
	constexpr auto gc_CheckedSchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"checked_0001">, gc_CheckedDatabase);
	constexpr auto gc_CheckedSchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_CheckedSchemaVersion));
	constexpr auto gc_CheckedRepository = fg_SqlRepository<&CCheckedRow::m_ID, &CCheckedRow::m_Version, &CCheckedRow::m_Value>(gc_CheckedTable);
	constexpr auto gc_InsertCheckedRow = fg_SqlPreparedInsert(gc_CheckedTable);
	constexpr auto gc_UpdateCheckedVersionByID = fg_SqlPreparedUpdate(gc_CheckedTable).f_Where(fg_SqlParamEq<&CCheckedRow::m_ID>()).f_Set<&CCheckedRow::m_Version>();
	constexpr auto gc_CompositeThreeTable = fg_SqlTable<CCompositeThreeRow>
		(
			NStr::gc_Str<"composite_three">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"tenant_id">, &CCompositeThreeRow::m_TenantID)
				, fg_SqlColumn(NStr::gc_Str<"category">, &CCompositeThreeRow::m_Category)
				, fg_SqlColumn(NStr::gc_Str<"key_value">, &CCompositeThreeRow::m_Key)
				, fg_SqlColumn(NStr::gc_Str<"stored_value">, &CCompositeThreeRow::m_Value)
			)
			, fg_SqlIndexes()
			, fg_SqlConstraints(fg_SqlPrimaryKey(NStr::gc_Str<"composite_three_pk">, NStr::gc_Str<"tenant_id">, NStr::gc_Str<"category">, NStr::gc_Str<"key_value">))
		)
	;

	constexpr auto gc_Database = fg_SqlDatabase
		(
			NStr::gc_Str<"database_backend_test">
			, gc_PersonTable
			, gc_ProfileTable
			, gc_FullMutationTable
			, gc_UpsertTable
			, gc_LeftJoinParentTable
			, gc_LeftJoinChildTable
			, gc_ValueTypesTable
			, gc_NullableTypesTable
			, gc_DefaultValuesTable
			, gc_ConversionFailureTable
			, gc_SaveTable
			, NMib::NSQL::NTest::gc_UserTable
			, NMib::NSQL::NTest::gc_UserRoleTable
			, gc_CompositeThreeTable
		)
	;

	constexpr auto gc_SchemaVersion = fg_SqlSchemaVersion(NStr::gc_Str<"0001">, gc_Database);
	constexpr auto gc_SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(gc_SchemaVersion));
	constexpr auto gc_Version1SchemaVersions = fg_SqlSchemaVersions(fg_SqlSchemaMigration(NMib::NSQL::NTest::NVersion1::gc_SchemaVersion));
	constexpr auto gc_StorageOnlyInsertTable = fg_SqlTable<CStorageOnlyInsertRow>
		(
			NStr::gc_Str<"storage_only_insert">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CStorageOnlyInsertRow::m_ID))
		)
	;
	constexpr auto gc_StorageOnlyPreparedInsert = fg_SqlPreparedInsert(gc_StorageOnlyInsertTable);
	constexpr auto gc_SelectStorageOnlyByID = fg_SqlPreparedSelect(gc_StorageOnlyInsertTable).f_Where(fg_SqlParamEq<&CStorageOnlyInsertRow::m_ID>());

	static_assert(!NTraits::cIsConstructibleWith<CStorageOnlyID, uint64>);
	static_assert(NPrivate::fg_SqlTableInsertValuesMatch<decltype(gc_StorageOnlyInsertTable), uint64>());
	static_assert(NPrivate::fg_SqlPreparedInsertValuesMatch<gc_StorageOnlyPreparedInsert, uint64>());
	static_assert(NPrivate::fg_SqlPreparedSelectParameterMatches<gc_SelectStorageOnlyByID, uint64>());
	static_assert(!NPrivate::fg_SqlPreparedSelectParameterMatches<gc_SelectStorageOnlyByID, NStr::CStr>());

	constexpr auto gc_SelectPersonByEmail = fg_SqlPreparedSelect(gc_PersonTable).f_Where(fg_SqlParamEq<&CPersonRow::m_Email>());
	// An ungrouped aggregate returns a row even if the filter matches nothing.
	constexpr auto gc_SelectPersonCountByEmailLike = fg_SqlPreparedSelect(gc_PersonTable).f_Where(fg_SqlParamLike<&CPersonRow::m_Email>()).f_Select(fg_SqlCount());
	constexpr auto gc_SelectPersonBackendMaxIDByEmailLike = fg_SqlPreparedSelect(gc_PersonTable)
		.f_Where(fg_SqlParamLike<&CPersonRow::m_Email>())
		.f_Select(fg_SqlBackendFunction<NStr::gc_Str<"MAX">, &CPersonRow::m_ID>())
	;
	constexpr auto gc_UpdatePersonEmailByEmail = fg_SqlPreparedUpdate(gc_PersonTable).f_Where(fg_SqlParamEq<&CPersonRow::m_Email>()).f_Set<&CPersonRow::m_Email>();
	constexpr auto gc_DeletePersonByEmail = fg_SqlPreparedDelete(gc_PersonTable).f_Where(fg_SqlParamEq<&CPersonRow::m_Email>());
	static_assert(NPrivate::fg_SqlPreparedUpdateValuesMatch<gc_UpdatePersonEmailByEmail, NStr::CStr, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedUpdateValuesMatch<gc_UpdatePersonEmailByEmail, int64, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedUpdateValuesMatch<gc_UpdatePersonEmailByEmail, NStr::CStr>());

	static_assert(NPrivate::fg_SqlPreparedDeleteValuesMatch<gc_DeletePersonByEmail, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedDeleteValuesMatch<gc_DeletePersonByEmail, int64>());
	static_assert(!NPrivate::fg_SqlPreparedDeleteValuesMatch<gc_DeletePersonByEmail>());
	constexpr auto gc_SelectPersonEmailOnlyByEmail = fg_SqlPreparedSelect(gc_PersonTable).f_Where(fg_SqlParamEq<&CPersonRow::m_Email>()).f_Select<&CPersonRow::m_Email>();
	constexpr auto gc_SelectPersonRepeatedSelectByEmail = fg_SqlPreparedSelect(gc_PersonTable)
		.f_Where(fg_SqlParamEq<&CPersonRow::m_Email>())
		.f_Select<&CPersonRow::m_ID>()
		.f_Select<&CPersonRow::m_Email>()
	;
	static_assert(NTraits::cIsSame<typename NTraits::TCDecay<decltype(gc_SelectPersonEmailOnlyByEmail)>::CRow, NStorage::TCTuple<NStr::CStr>>);
	static_assert(NTraits::cIsSame<typename NTraits::TCDecay<decltype(gc_SelectPersonRepeatedSelectByEmail)>::CRow, NStorage::TCTuple<NStr::CStr>>);
	constexpr auto gc_SelectPersonByEmailGeAndLike = fg_SqlPreparedSelect(gc_PersonTable).f_Where(fg_SqlAnd(fg_SqlParamGe<&CPersonRow::m_Email>(), fg_SqlParamLike<&CPersonRow::m_Email>()));
	constexpr auto gc_SelectPersonByEmailEqOrEq = fg_SqlPreparedSelect(gc_PersonTable)
		.f_Where(fg_SqlOr(fg_SqlParamEq<&CPersonRow::m_Email>(), fg_SqlParamEq<&CPersonRow::m_Email>()))
		.f_OrderByAscending<&CPersonRow::m_Email>()
	;
	constexpr auto gc_SelectPersonByEmailIn = fg_SqlPreparedSelect(gc_PersonTable).f_Where(fg_SqlParamIn<&CPersonRow::m_Email, 2>());
	constexpr auto gc_SelectPersonByNestedAndOr = fg_SqlPreparedSelect(gc_PersonTable).f_Where
		(
			fg_SqlAnd(fg_SqlParamGe<&CPersonRow::m_Email>(), fg_SqlOr(fg_SqlParamEq<&CPersonRow::m_Email>(), fg_SqlParamEq<&CPersonRow::m_Email>()))
		)
	;
	constexpr auto gc_SelectPersonByNotComposite = fg_SqlPreparedSelect(gc_PersonTable).f_Where
		(
			fg_SqlAnd(fg_SqlParamGe<&CPersonRow::m_Email>(), fg_SqlNot(fg_SqlOr(fg_SqlParamEq<&CPersonRow::m_Email>(), fg_SqlParamEq<&CPersonRow::m_Email>())))
		)
	;
	constexpr auto gc_SelectPersonByEmailGe = fg_SqlPreparedSelect(gc_PersonTable).f_Where(fg_SqlParamGe<&CPersonRow::m_Email>());
	constexpr auto gc_SelectPersonByEmailGeDescending = fg_SqlPreparedSelect(gc_PersonTable).f_Where(fg_SqlParamGe<&CPersonRow::m_Email>()).f_OrderByDescending<&CPersonRow::m_Email>();
	constexpr auto gc_SelectPersonByEmailGeDescendingLimitOffset = fg_SqlPreparedSelect(gc_PersonTable)
		.f_Where(fg_SqlParamGe<&CPersonRow::m_Email>())
		.f_OrderByDescending<&CPersonRow::m_Email>()
		.f_WithLimit()
		.f_WithOffset()
	;
	constexpr auto gc_SelectPersonByEmailGeAscendingOffsetOnly = fg_SqlPreparedSelect(gc_PersonTable)
		.f_Where(fg_SqlParamGe<&CPersonRow::m_Email>())
		.f_OrderByAscending<&CPersonRow::m_Email>()
		.f_WithOffset()
	;
	constexpr auto gc_SelectPersonByEmailGeDescendingRepeatedLimitOffset = fg_SqlPreparedSelect(gc_PersonTable)
		.f_Where(fg_SqlParamGe<&CPersonRow::m_Email>())
		.f_OrderByDescending<&CPersonRow::m_Email>()
		.f_WithLimit()
		.f_WithLimit()
		.f_WithOffset()
		.f_WithOffset()
	;
	static_assert(gc_SelectPersonByEmail.m_QueryID != gc_SelectPersonEmailOnlyByEmail.m_QueryID);
	static_assert(gc_SelectPersonByEmail.m_QueryID != gc_SelectPersonByEmailGe.m_QueryID);
	static_assert(gc_SelectPersonByEmailGe.m_QueryID != gc_SelectPersonByEmailGeDescending.m_QueryID);
	static_assert(gc_SelectPersonByEmailGeDescending.m_QueryID != gc_SelectPersonByEmailGeDescendingLimitOffset.m_QueryID);
	static_assert(gc_SelectPersonByEmailGeDescendingLimitOffset.m_QueryID == gc_SelectPersonByEmailGeDescendingRepeatedLimitOffset.m_QueryID);
	static_assert(gc_SelectPersonByEmailEqOrEq.m_QueryID != gc_SelectPersonByEmailIn.m_QueryID);
	static_assert(gc_SelectPersonByEmailEqOrEq.m_QueryID != gc_SelectPersonByNestedAndOr.m_QueryID);
	constexpr auto gc_SelectDistinctPersonByEmailGeDescendingFirst = fg_SqlPreparedSelect(gc_PersonTable)
		.f_Where(fg_SqlParamGe<&CPersonRow::m_Email>())
		.f_Distinct()
		.f_OrderByDescending<&CPersonRow::m_Email>()
		.f_WithLimit()
	;
	constexpr auto gc_SelectDistinctPersonEmailOnlyByEmailLike = fg_SqlPreparedSelect(gc_PersonTable)
		.f_Where(fg_SqlParamLike<&CPersonRow::m_Email>())
		.f_Distinct()
		.f_Select<&CPersonRow::m_Email>()
		.f_OrderByAscending<&CPersonRow::m_Email>()
	;
	static_assert(gc_SelectDistinctPersonByEmailGeDescendingFirst.m_QueryID != gc_SelectDistinctPersonEmailOnlyByEmailLike.m_QueryID);
	constexpr auto gc_SelectPersonByEmailLike = fg_SqlPreparedSelect(gc_PersonTable).f_Where(fg_SqlParamLike<&CPersonRow::m_Email>());
	constexpr auto gc_InsertPerson = fg_SqlPreparedInsert(gc_PersonTable);
	constexpr auto gc_InsertPersonEmail = fg_SqlPreparedInsert(gc_PersonTable).f_Columns<&CPersonRow::m_Email>();
	constexpr auto gc_InsertSchemaUser = fg_SqlPreparedInsert(NMib::NSQL::NTest::gc_UserTable);
	constexpr auto gc_InsertUserRole = fg_SqlPreparedInsert(NMib::NSQL::NTest::gc_UserRoleTable);
	constexpr auto gc_InsertCompositeThree = fg_SqlPreparedInsert(gc_CompositeThreeTable);
	static_assert(NPrivate::fg_SqlPreparedInsertGeneratedPrimaryKeyColumnCount<gc_InsertPerson>() == 1);
	static_assert(NPrivate::fg_SqlTableMemberIsGeneratedPrimaryKey<gc_InsertPerson.m_Table, &CPersonRow::m_ID>());
	static_assert(NPrivate::fg_SqlTablePrimaryKeyColumnCount<NMib::NSQL::NTest::gc_UserRoleTable>() == 2);
	static_assert(NPrivate::fg_SqlTableMembersArePrimaryKey<NMib::NSQL::NTest::gc_UserRoleTable, &NMib::NSQL::NTest::CUserRoleRow::m_UserID, &NMib::NSQL::NTest::CUserRoleRow::m_Role>());
	static_assert
		(
			NPrivate::fg_SqlCompositeIDSelectParametersMatch
			<
				NMib::NSQL::NTest::gc_UserRoleTable
				, TCSqlCompositeID<&NMib::NSQL::NTest::CUserRoleRow::m_UserID, &NMib::NSQL::NTest::CUserRoleRow::m_Role>
				, uint64
				, NStr::CStr
			>
			()
		)
	;
	static_assert
		(
			NPrivate::fg_SqlCompositeIDDeleteValuesMatch
			<
				NMib::NSQL::NTest::gc_UserRoleTable
				, TCSqlCompositeID<&NMib::NSQL::NTest::CUserRoleRow::m_UserID, &NMib::NSQL::NTest::CUserRoleRow::m_Role>
				, uint64
				, NStr::CStr
			>
			()
		)
	;
	static_assert(NPrivate::fg_SqlTablePrimaryKeyColumnCount<gc_CompositeThreeTable>() == 3);
	static_assert
		(
			NPrivate::fg_SqlCompositeIDMatchesTable<gc_CompositeThreeTable, TCSqlCompositeID<&CCompositeThreeRow::m_TenantID, &CCompositeThreeRow::m_Category, &CCompositeThreeRow::m_Key>>()
		)
	;
	static_assert
		(
			!NPrivate::fg_SqlCompositeIDMatchesTable<gc_CompositeThreeTable, TCSqlCompositeID<&CCompositeThreeRow::m_TenantID, &CCompositeThreeRow::m_TenantID, &CCompositeThreeRow::m_Key>>()
		)
	;
	static_assert
		(
			NPrivate::fg_SqlCompositeIDSelectParametersMatch
			<
				gc_CompositeThreeTable
				, TCSqlCompositeID<&CCompositeThreeRow::m_TenantID, &CCompositeThreeRow::m_Category, &CCompositeThreeRow::m_Key>
				, uint64
				, NStr::CStr
				, NStr::CStr
			>
			()
		)
	;
	constexpr auto gc_UpdateAllFullMutationLabels = fg_SqlPreparedUpdate(gc_FullMutationTable).f_AllRows().f_Set<&CFullMutationRow::m_Label>();
	constexpr auto gc_DeleteAllFullMutationRows = fg_SqlPreparedDelete(gc_FullMutationTable).f_AllRows();
	constexpr auto gc_UpsertPersonDisplayNameByEmail = fg_SqlPreparedUpsert(gc_UpsertTable).f_OnConflict<&CUpsertRow::m_Email>().f_Update<&CUpsertRow::m_DisplayName>();
	constexpr auto gc_SelectUpsertPersonByEmail = fg_SqlPreparedSelect(gc_UpsertTable).f_Where(fg_SqlParamEq<&CUpsertRow::m_Email>());
	constexpr auto gc_UpdateUpsertPersonDisplayNameByEmail = fg_SqlPreparedUpdate(gc_UpsertTable).f_Where(fg_SqlParamEq<&CUpsertRow::m_Email>()).f_Set<&CUpsertRow::m_DisplayName>();
	constexpr auto gc_DeleteUpsertPersonByEmail = fg_SqlPreparedDelete(gc_UpsertTable).f_Where(fg_SqlParamEq<&CUpsertRow::m_Email>());
	static_assert(NPrivate::fg_SqlPreparedUpdateValuesMatch<gc_UpdateAllFullMutationLabels, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedUpdateValuesMatch<gc_UpdateAllFullMutationLabels>());
	static_assert(NPrivate::fg_SqlPreparedDeleteValuesMatch<gc_DeleteAllFullMutationRows>());
	static_assert(!NPrivate::fg_SqlPreparedDeleteValuesMatch<gc_DeleteAllFullMutationRows, NStr::CStr>());
	static_assert(NPrivate::fg_SqlPreparedUpsertValuesMatch<gc_UpsertPersonDisplayNameByEmail, NStr::CStr, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedUpsertValuesMatch<gc_UpsertPersonDisplayNameByEmail, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedUpsertValuesMatch<gc_UpsertPersonDisplayNameByEmail, int64, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedUpsertValuesMatch<gc_UpsertPersonDisplayNameByEmail, int64, NStr::CStr, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlTableInsertValuesMatch<NTraits::TCDecay<decltype(gc_UserRoleTable)>, NStr::CStr>());
	constexpr auto gc_InsertProfile = fg_SqlPreparedInsert(gc_ProfileTable);
	constexpr auto gc_InsertProfileEmailAndDisplayName = fg_SqlPreparedInsert(gc_ProfileTable).f_Columns<&CProfileRow::m_Email, &CProfileRow::m_DisplayName>();
	// Reversing the declaration order makes an incorrect positional binding visible.
	constexpr auto gc_InsertProfileDisplayNameAndEmail = fg_SqlPreparedInsert(gc_ProfileTable).f_Columns<&CProfileRow::m_DisplayName, &CProfileRow::m_Email>();
	constexpr auto gc_InsertFullMutation = fg_SqlPreparedInsert(gc_FullMutationTable);
	constexpr auto gc_SelectProfileByEmail = fg_SqlPreparedSelect(gc_ProfileTable).f_Where(fg_SqlParamEq<&CProfileRow::m_Email>());
	constexpr auto gc_SelectProfileByEmailLikeOrderEmailDisplay = fg_SqlPreparedSelect(gc_ProfileTable)
		.f_Where(fg_SqlParamLike<&CProfileRow::m_Email>())
		.f_OrderByAscending<&CProfileRow::m_Email>()
		.f_OrderByDescending<&CProfileRow::m_DisplayName>()
	;
	constexpr auto gc_SelectProfileEmailAndDisplayNameByEmail = fg_SqlPreparedSelect(gc_ProfileTable)
		.f_Where(fg_SqlParamEq<&CProfileRow::m_Email>())
		.f_Select<&CProfileRow::m_Email, &CProfileRow::m_DisplayName>()
	;
	static_assert(NTraits::cIsSame<typename NTraits::TCDecay<decltype(gc_SelectProfileEmailAndDisplayNameByEmail)>::CRow, NStorage::TCTuple<NStr::CStr, NStr::CStr>>);
	constexpr auto gc_JoinPersonProfilesByEmail = fg_SqlPreparedInnerJoin(gc_PersonTable, gc_ProfileTable, fg_SqlJoinOnEq<&CPersonRow::m_Email, &CProfileRow::m_Email>());
	constexpr auto gc_JoinPersonProfilesToUpserts = gc_JoinPersonProfilesByEmail.f_InnerJoin(gc_UpsertTable, fg_SqlJoinOnEq<&CProfileRow::m_DisplayName, &CUpsertRow::m_DisplayName>());
	constexpr auto gc_JoinPersonProfilesToUpsertsToProfiles = gc_JoinPersonProfilesToUpserts.f_InnerJoin(gc_ProfileTable, fg_SqlJoinOnEq<&CUpsertRow::m_Email, &CProfileRow::m_Email>());

	// PostgreSQL can reuse prepared statements by query ID, so different SQL needs different IDs.
	constexpr auto gc_JoinPersonProfilesToUpsertsByPersonEmail = gc_JoinPersonProfilesByEmail.f_InnerJoin(gc_UpsertTable, fg_SqlJoinOnEq<&CPersonRow::m_Email, &CUpsertRow::m_Email>());
	constexpr auto gc_JoinPersonProfilesToUpsertsByProfileEmail = gc_JoinPersonProfilesByEmail.f_InnerJoin(gc_UpsertTable, fg_SqlJoinOnEq<&CProfileRow::m_Email, &CUpsertRow::m_Email>());
	static_assert(gc_JoinPersonProfilesToUpsertsByPersonEmail.m_QueryID != gc_JoinPersonProfilesToUpsertsByProfileEmail.m_QueryID);

	constexpr auto gc_UpsertConflictIDUpdateEmailAndDisplayName = fg_SqlPreparedUpsert(gc_UpsertTable)
		.f_OnConflict<&CUpsertRow::m_ID>()
		.f_Update<&CUpsertRow::m_Email, &CUpsertRow::m_DisplayName>()
	;
	constexpr auto gc_UpsertConflictIDAndEmailUpdateDisplayName = fg_SqlPreparedUpsert(gc_UpsertTable)
		.f_OnConflict<&CUpsertRow::m_ID, &CUpsertRow::m_Email>()
		.f_Update<&CUpsertRow::m_DisplayName>()
	;
	static_assert(gc_UpsertConflictIDUpdateEmailAndDisplayName.m_QueryID != gc_UpsertConflictIDAndEmailUpdateDisplayName.m_QueryID);

	// The insert leaves out the autoincrement ID, so a conflict on it can't update a row.
	static_assert(!NPrivate::fg_SqlPreparedUpsertValuesMatch<gc_UpsertConflictIDUpdateEmailAndDisplayName, NStr::CStr, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedUpsertValuesMatch<gc_UpsertConflictIDAndEmailUpdateDisplayName, NStr::CStr, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedUpsertValuesMatch<gc_UpsertConflictIDAndEmailUpdateDisplayName, int64, NStr::CStr, NStr::CStr>());

	constexpr auto gc_PersonTableReorderedColumns = fg_SqlTable<CPersonRow>
		(
			NStr::gc_Str<"people">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"email">, &CPersonRow::m_Email)
				, fg_SqlColumn(NStr::gc_Str<"id">, &CPersonRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
			)
		)
	;
	static_assert(fg_SqlPreparedInsert(gc_PersonTable).m_QueryID != fg_SqlPreparedInsert(gc_PersonTableReorderedColumns).m_QueryID);
	static_assert(NTraits::cIsSame<NPrivate::TCSqlProjectionBackendRow<NStorage::TCTuple<int64>, &CPersonRow::m_ID>, NStorage::TCTuple<int64>>);

	struct CPersonNarrowKeyRow
	{
		int32 m_ID = 0;
		NStr::CStr m_Email;
	};

	constexpr auto gc_PersonTableNarrowKey = fg_SqlTable<CPersonNarrowKeyRow>
		(
			NStr::gc_Str<"people">
			, fg_SqlColumns
			(
				fg_SqlColumn(NStr::gc_Str<"id">, &CPersonNarrowKeyRow::m_ID, ESqlColumnFlag::mc_PrimaryKey | ESqlColumnFlag::mc_AutoIncrement)
				, fg_SqlColumn(NStr::gc_Str<"email">, &CPersonNarrowKeyRow::m_Email)
			)
		)
	;
	static_assert
		(
			fg_SqlPreparedDelete(gc_PersonTable).f_Where(fg_SqlParamEq<&CPersonRow::m_ID>()).m_QueryID
			!= fg_SqlPreparedDelete(gc_PersonTableNarrowKey).f_Where(fg_SqlParamEq<&CPersonNarrowKeyRow::m_ID>()).m_QueryID
		)
	;
	static_assert
		(
			fg_SqlPreparedSelect(gc_PersonTable).f_Where(CSqlAllRowsPredicate{}).m_QueryID != fg_SqlPreparedSelect(gc_PersonTableReorderedColumns).f_Where(CSqlAllRowsPredicate{}).m_QueryID
		)
	;
	static_assert
		(
			fg_SqlPreparedUpsert(gc_PersonTable).f_OnConflict<&CPersonRow::m_ID>().f_Update<&CPersonRow::m_Email>().m_QueryID
			!= fg_SqlPreparedUpsert(gc_PersonTableReorderedColumns).f_OnConflict<&CPersonRow::m_ID>().f_Update<&CPersonRow::m_Email>().m_QueryID
		)
	;
	static_assert
		(
			fg_SqlPreparedInnerJoin(gc_PersonTable, gc_ProfileTable, fg_SqlJoinOnEq<&CPersonRow::m_Email, &CProfileRow::m_Email>()).m_QueryID
			!= fg_SqlPreparedInnerJoin(gc_PersonTableReorderedColumns, gc_ProfileTable, fg_SqlJoinOnEq<&CPersonRow::m_Email, &CProfileRow::m_Email>()).m_QueryID
		)
	;

	// Two tables with the same row type can map a column to different members. Join IDs must distinguish the columns that actually appear in
	// the predicate.
	struct CJoinOperandRow
	{
		int64 m_ID = 0;
		int64 m_ParentID = 0;
	};

	constexpr auto gc_JoinOperandTable = fg_SqlTable<CJoinOperandRow>
		(
			NStr::gc_Str<"join_operand">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"id">, &CJoinOperandRow::m_ID), fg_SqlColumn(NStr::gc_Str<"parent_id">, &CJoinOperandRow::m_ParentID))
		)
	;
	constexpr auto gc_JoinOperandKeyIsIDTable = fg_SqlTable<CJoinOperandRow>(NStr::gc_Str<"join_operand_key">, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"key">, &CJoinOperandRow::m_ID)));
	constexpr auto gc_JoinOperandKeyIsParentIDTable = fg_SqlTable<CJoinOperandRow>
		(
			NStr::gc_Str<"join_operand_key">
			, fg_SqlColumns(fg_SqlColumn(NStr::gc_Str<"key">, &CJoinOperandRow::m_ParentID))
		)
	;
	static_assert
		(
			fg_SqlPreparedInnerJoin(gc_JoinOperandTable, gc_JoinOperandKeyIsIDTable, fg_SqlJoinOnEq<&CJoinOperandRow::m_ID, &CJoinOperandRow::m_ID>()).m_QueryID
			!= fg_SqlPreparedInnerJoin(gc_JoinOperandTable, gc_JoinOperandKeyIsParentIDTable, fg_SqlJoinOnEq<&CJoinOperandRow::m_ParentID, &CJoinOperandRow::m_ParentID>()).m_QueryID
		)
	;
	// A predicate moved from the end of one ON clause to the start of the next filters another table.
	static_assert
		(
			NPrivate::fg_SqlPreparedJoin3SelectQueryID<ESqlJoinType::mc_Inner, ESqlJoinType::mc_Inner>
			(
				gc_JoinOperandTable
				, gc_JoinOperandTable
				, gc_JoinOperandTable
				, fg_SqlJoinOnAll(fg_SqlJoinOnEq<&CJoinOperandRow::m_ID, &CJoinOperandRow::m_ID>(), fg_SqlJoinOnEq<&CJoinOperandRow::m_ParentID, &CJoinOperandRow::m_ParentID>())
				, fg_SqlJoinOnEq<&CJoinOperandRow::m_ID, &CJoinOperandRow::m_ParentID>()
			)
			!= NPrivate::fg_SqlPreparedJoin3SelectQueryID<ESqlJoinType::mc_Inner, ESqlJoinType::mc_Inner>
			(
				gc_JoinOperandTable
				, gc_JoinOperandTable
				, gc_JoinOperandTable
				, fg_SqlJoinOnEq<&CJoinOperandRow::m_ID, &CJoinOperandRow::m_ID>()
				, fg_SqlJoinOnAll(fg_SqlJoinOnEq<&CJoinOperandRow::m_ParentID, &CJoinOperandRow::m_ParentID>(), fg_SqlJoinOnEq<&CJoinOperandRow::m_ID, &CJoinOperandRow::m_ParentID>())
			)
		)
	;
	constexpr auto gc_SelectProfileEmails = fg_SqlPreparedSelect(gc_ProfileTable).f_Where(CSqlAllRowsPredicate{}).f_Select<&CProfileRow::m_Email>();
	constexpr auto gc_SelectProfileEmailsByDisplayName = fg_SqlPreparedSelect(gc_ProfileTable).f_Where(fg_SqlParamEq<&CProfileRow::m_DisplayName>()).f_Select<&CProfileRow::m_Email>();
	constexpr auto gc_SelectProfileEmailsByDisplayNameLimitOffset = fg_SqlPreparedSelect(gc_ProfileTable)
		.f_Where(fg_SqlParamEq<&CProfileRow::m_DisplayName>())
		.f_Select<&CProfileRow::m_Email>()
		.f_WithLimit()
		.f_WithOffset()
	;
	constexpr auto gc_SelectProfileEmailsByDisplayNameAndEmailLikeLimited = fg_SqlPreparedSelect(gc_ProfileTable)
		.f_Where(fg_SqlAnd(fg_SqlParamEq<&CProfileRow::m_DisplayName>(), fg_SqlParamLike<&CProfileRow::m_Email>()))
		.f_Select<&CProfileRow::m_Email>()
		.f_OrderByAscending<&CProfileRow::m_Email>()
		.f_WithLimit()
	;
	constexpr auto gc_SelectProfileEmailsByEmailLikeHavingLimitOffset = fg_SqlPreparedSelect(gc_ProfileTable)
		.f_Where(fg_SqlParamLike<&CProfileRow::m_Email>())
		.f_GroupBy<&CProfileRow::m_Email>()
		.f_Having(fg_SqlHavingGt(fg_SqlCount()))
		.f_Select(fg_SqlColumn<&CProfileRow::m_Email>())
		.f_WithLimit()
		.f_WithOffset()
	;
	constexpr auto gc_SelectPersonEmails = fg_SqlPreparedSelect(gc_PersonTable).f_Where(CSqlAllRowsPredicate{}).f_Select<&CPersonRow::m_Email>();
	constexpr auto gc_SelectPersonEmailsByEmailLike = fg_SqlPreparedSelect(gc_PersonTable).f_Where(fg_SqlParamLike<&CPersonRow::m_Email>()).f_Select<&CPersonRow::m_Email>();
	constexpr auto gc_SelectPersonEmailsOrderedLimited = fg_SqlPreparedSelect(gc_PersonTable)
		.f_Where(CSqlAllRowsPredicate{})
		.f_Select<&CPersonRow::m_Email>()
		.f_OrderByAscending<&CPersonRow::m_Email>()
		.f_WithLimit()
	;
	constexpr auto gc_SelectProfileEmailsByEmailLike = fg_SqlPreparedSelect(gc_ProfileTable).f_Where(fg_SqlParamLike<&CProfileRow::m_Email>()).f_Select<&CProfileRow::m_Email>();
	constexpr auto gc_SelectProfileEmailsOrdered = fg_SqlPreparedSelect(gc_ProfileTable)
		.f_Where(CSqlAllRowsPredicate{})
		.f_Select<&CProfileRow::m_Email>()
		.f_OrderByAscending<&CProfileRow::m_Email>()
	;
	constexpr auto gc_UnionPersonAndProfileEmails = fg_SqlUnion<gc_SelectPersonEmails, gc_SelectProfileEmails>();
	constexpr auto gc_UnionAllPersonAndProfileEmails = fg_SqlUnionAll<gc_SelectPersonEmails, gc_SelectProfileEmails>();
	constexpr auto gc_IntersectPersonAndProfileEmails = fg_SqlIntersect<gc_SelectPersonEmails, gc_SelectProfileEmails>();
	constexpr auto gc_ExceptPersonProfileEmails = fg_SqlExcept<gc_SelectPersonEmails, gc_SelectProfileEmails>();
	constexpr auto gc_UnionParameterizedPersonAndProfileEmails = fg_SqlUnion<gc_SelectPersonEmailsByEmailLike, gc_SelectProfileEmailsByEmailLike>();
	constexpr auto gc_UnionWithModifiedLeftOperand = fg_SqlUnion<gc_SelectPersonEmailsOrderedLimited, gc_SelectProfileEmails>();
	constexpr auto gc_UnionWithModifiedRightOperand = fg_SqlUnion<gc_SelectPersonEmails, gc_SelectProfileEmailsOrdered>();
	constexpr auto gc_UnionThreeParameterizedEmailSelects = fg_SqlUnion<gc_UnionParameterizedPersonAndProfileEmails, gc_SelectProfileEmailsByDisplayName>();
	constexpr auto gc_IntersectUnionedEmailsWithProfileDisplayName = fg_SqlIntersect<gc_UnionParameterizedPersonAndProfileEmails, gc_SelectProfileEmailsByDisplayName>();
	constexpr auto gc_UnionProfileEmailsLikeOrDisplayName = fg_SqlUnion<gc_SelectProfileEmailsByEmailLike, gc_SelectProfileEmailsByDisplayName>();
	constexpr auto gc_ExceptPersonEmailsFromUnionedProfileEmails = fg_SqlExcept<gc_SelectPersonEmailsByEmailLike, gc_UnionProfileEmailsLikeOrDisplayName>();
	constexpr auto gc_SelectLeftJoinChildKeys = fg_SqlPreparedSelect(gc_LeftJoinChildTable).f_Where(CSqlAllRowsPredicate{}).f_Select<&CLeftJoinChildRow::m_Key>();
	constexpr auto gc_SelectPeopleWithProfileEmailSubquery = fg_SqlPreparedSelect(gc_PersonTable).f_Where(fg_SqlInSubquery<&CPersonRow::m_Email, gc_SelectProfileEmails>());
	constexpr auto gc_SelectPeopleWithProfileDisplayNameSubquery = fg_SqlPreparedSelect(gc_PersonTable).f_Where
		(
			fg_SqlInSubquery<&CPersonRow::m_Email, gc_SelectProfileEmailsByDisplayName>()
		)
	;
	constexpr auto gc_SelectPeopleByEmailLikeWithProfileDisplayNameSubquery = fg_SqlPreparedSelect(gc_PersonTable).f_Where
		(
			fg_SqlAnd(fg_SqlParamLike<&CPersonRow::m_Email>(), fg_SqlInSubquery<&CPersonRow::m_Email, gc_SelectProfileEmailsByDisplayName>())
		)
	;
	constexpr auto gc_SelectPeopleByEmailLikeWithLimitedProfileDisplayNameSubquery = fg_SqlPreparedSelect(gc_PersonTable).f_Where
		(
			fg_SqlAnd(fg_SqlParamLike<&CPersonRow::m_Email>(), fg_SqlInSubquery<&CPersonRow::m_Email, gc_SelectProfileEmailsByDisplayNameLimitOffset>())
		)
	;
	constexpr auto gc_SelectPeopleByEmailLikeWithHavingLimitedProfileEmailSubquery = fg_SqlPreparedSelect(gc_PersonTable).f_Where
		(
			fg_SqlAnd(fg_SqlParamLike<&CPersonRow::m_Email>(), fg_SqlInSubquery<&CPersonRow::m_Email, gc_SelectProfileEmailsByEmailLikeHavingLimitOffset>())
		)
	;
	constexpr auto gc_SelectPeopleWithParameterizedUnionSubquery = fg_SqlPreparedSelect(gc_PersonTable).f_Where
		(
			fg_SqlInSubquery<&CPersonRow::m_Email, gc_UnionParameterizedPersonAndProfileEmails>()
		)
	;
	constexpr auto gc_SelectPeopleWhenProfilesExist = fg_SqlPreparedSelect(gc_PersonTable).f_Where(fg_SqlExists<gc_SelectProfileEmails>());
	constexpr auto gc_SelectPeopleWhenJoinedProfilesExist = fg_SqlPreparedSelect(gc_PersonTable).f_Where(fg_SqlExists<gc_JoinPersonProfilesByEmail>());
	constexpr auto gc_SelectPeopleWhenProfileDisplayNameExists = fg_SqlPreparedSelect(gc_PersonTable).f_Where(fg_SqlExists<gc_SelectProfileEmailsByDisplayName>());
	constexpr auto gc_SelectPeopleWhenNoLeftJoinChildrenExist = fg_SqlPreparedSelect(gc_PersonTable).f_Where(fg_SqlNotExists<gc_SelectLeftJoinChildKeys>());
	// The subquery's parameter occupies a placeholder before the outer LIMIT and OFFSET.
	constexpr auto gc_SelectPeopleInProfileSubqueryAndEmailLikeLimited = fg_SqlPreparedSelect(gc_PersonTable)
		.f_Where(fg_SqlAnd(fg_SqlInSubquery<&CPersonRow::m_Email, gc_SelectProfileEmailsByDisplayName>(), fg_SqlParamLike<&CPersonRow::m_Email>()))
		.f_WithLimit()
		.f_WithOffset()
	;
	// HAVING must number its placeholder after the WHERE subquery's parameter.
	constexpr auto gc_SelectPeopleInProfileSubqueryGroupedHaving = fg_SqlPreparedSelect(gc_PersonTable)
		.f_Where(fg_SqlInSubquery<&CPersonRow::m_Email, gc_SelectProfileEmailsByDisplayName>())
		.f_GroupBy<&CPersonRow::m_Email>()
		.f_Having(fg_SqlHavingGt(fg_SqlCount()))
	;
	constexpr auto gc_DeletePeopleInLimitedProfileSubquery = fg_SqlPreparedDelete(gc_PersonTable).f_Where
		(
			fg_SqlInSubquery<&CPersonRow::m_Email, gc_SelectProfileEmailsByDisplayNameLimitOffset>()
		)
	;
	static_assert(NPrivate::fg_SqlPreparedDeleteValuesMatch<gc_DeletePeopleInLimitedProfileSubquery, NStr::CStr, int64, int64>());
	static_assert(!NPrivate::fg_SqlPreparedDeleteValuesMatch<gc_DeletePeopleInLimitedProfileSubquery, NStr::CStr>());
	static_assert(NTraits::cIsSame<typename NTraits::TCDecay<decltype(gc_JoinPersonProfilesByEmail)>::CRow, NStorage::TCTuple<CPersonRow, CProfileRow>>);
	constexpr auto gc_LeftJoinParentsToChildren = fg_SqlPreparedLeftJoin
		(
			gc_LeftJoinParentTable
			, gc_LeftJoinChildTable
			, fg_SqlJoinOnEq<&CLeftJoinParentRow::m_Key, &CLeftJoinChildRow::m_Key>()
		)
	;
	constexpr auto gc_LeftJoinParentsToChildChain = gc_LeftJoinParentsToChildren.f_LeftJoin(gc_LeftJoinChildTable, fg_SqlJoinOnEq<&CLeftJoinChildRow::m_Key, &CLeftJoinChildRow::m_Key>());
	static_assert(NTraits::cIsSame<typename NTraits::TCDecay<decltype(gc_LeftJoinParentsToChildren)>::CRow, NStorage::TCTuple<CLeftJoinParentRow, CLeftJoinChildRow>>);
	static_assert(NTraits::cIsSame<typename NTraits::TCDecay<decltype(gc_JoinPersonProfilesToUpserts)>::CRow, NStorage::TCTuple<CPersonRow, CProfileRow, CUpsertRow>>);
	static_assert(NTraits::cIsSame<typename NTraits::TCDecay<decltype(gc_JoinPersonProfilesToUpsertsToProfiles)>::CRow, NStorage::TCTuple<CPersonRow, CProfileRow, CUpsertRow, CProfileRow>>);
	static_assert(NTraits::cIsSame<typename NTraits::TCDecay<decltype(gc_LeftJoinParentsToChildChain)>::CRow, NStorage::TCTuple<CLeftJoinParentRow, CLeftJoinChildRow, CLeftJoinChildRow>>);
	// An unmatched LEFT JOIN produces NULL in every right-hand column.
	static_assert(NPrivate::fg_SqlTableMembersAllNullable<NTraits::TCDecay<decltype(gc_LeftJoinChildTable)>>());
	static_assert(!NPrivate::fg_SqlTableMembersAllNullable<NTraits::TCDecay<decltype(gc_PersonTable)>>());
	constexpr auto gc_InsertLeftJoinParent = fg_SqlPreparedInsert(gc_LeftJoinParentTable);
	constexpr auto gc_InsertLeftJoinChild = fg_SqlPreparedInsert(gc_LeftJoinChildTable);
	constexpr auto gc_InsertValueTypes = fg_SqlPreparedInsert(gc_ValueTypesTable);
	constexpr auto gc_JoinValueTypesByKeyAndInt32Less = fg_SqlPreparedInnerJoin
		(
			gc_ValueTypesTable
			, gc_ValueTypesTable
			, fg_SqlJoinOnAll(fg_SqlJoinOnEq<&CValueTypesRow::m_Key, &CValueTypesRow::m_Key>(), fg_SqlJoinOnLt<&CValueTypesRow::m_Int32, &CValueTypesRow::m_Int32>())
		)
	;
	static_assert(NTraits::cIsSame<typename NTraits::TCDecay<decltype(gc_JoinValueTypesByKeyAndInt32Less)>::CRow, NStorage::TCTuple<CValueTypesRow, CValueTypesRow>>);
	constexpr auto gc_SelectValueTypesByKey = fg_SqlPreparedSelect(gc_ValueTypesTable).f_Where(fg_SqlParamEq<&CValueTypesRow::m_Key>());
	constexpr auto gc_SelectValueTypesByKeyIn = fg_SqlPreparedSelect(gc_ValueTypesTable).f_Where(fg_SqlParamIn<&CValueTypesRow::m_Key, 2>());
	constexpr auto gc_SelectValueTypesByKeyAndInt32 = fg_SqlPreparedSelect(gc_ValueTypesTable).f_Where
		(
			fg_SqlAnd(fg_SqlParamEq<&CValueTypesRow::m_Key>(), fg_SqlParamEq<&CValueTypesRow::m_Int32>())
		)
	;
	constexpr auto gc_SelectValueTypeAggregatesByKeyLike = fg_SqlPreparedSelect(gc_ValueTypesTable)
		.f_Where(fg_SqlParamLike<&CValueTypesRow::m_Key>())
		.f_Select(fg_SqlCount(), fg_SqlSum<&CValueTypesRow::m_Int32>(), fg_SqlAvg<&CValueTypesRow::m_Int32>(), fg_SqlMin<&CValueTypesRow::m_Int32>(), fg_SqlMax<&CValueTypesRow::m_Int32>())
	;
	// PostgreSQL has no MIN or MAX for boolean or bytea.
	constexpr auto gc_SelectValueTypeFlagAndBlobMinMaxByKeyLike = fg_SqlPreparedSelect(gc_ValueTypesTable)
		.f_Where(fg_SqlParamLike<&CValueTypesRow::m_Key>())
		.f_Select(fg_SqlMin<&CValueTypesRow::m_bFlag>(), fg_SqlMax<&CValueTypesRow::m_bFlag>(), fg_SqlMin<&CValueTypesRow::m_Blob>(), fg_SqlMax<&CValueTypesRow::m_Blob>())
	;
	// PostgreSQL returns NUMERIC for SUM(bigint) and double precision for SUM(double precision). The int64 projection requires a cast back to BIGINT.
	constexpr auto gc_SelectValueTypeInt64SumByKeyLike = fg_SqlPreparedSelect(gc_ValueTypesTable)
		.f_Where(fg_SqlParamLike<&CValueTypesRow::m_Key>())
		.f_Select(fg_SqlSum<&CValueTypesRow::m_Int64>())
	;
	constexpr auto gc_SelectValueTypeFloat64SumByKeyLike = fg_SqlPreparedSelect(gc_ValueTypesTable)
		.f_Where(fg_SqlParamLike<&CValueTypesRow::m_Key>())
		.f_Select(fg_SqlSum<&CValueTypesRow::m_Float64>())
	;
	static_assert(NTraits::cIsSame<typename NTraits::TCDecay<decltype(gc_SelectValueTypeInt64SumByKeyLike)>::CRow, NStorage::TCTuple<NStorage::TCOptional<int64>>>);
	static_assert(NTraits::cIsSame<typename NTraits::TCDecay<decltype(gc_SelectValueTypeFloat64SumByKeyLike)>::CRow, NStorage::TCTuple<NStorage::TCOptional<fp64>>>);
	constexpr auto gc_SelectValueTypeExpressionsByKey = fg_SqlPreparedSelect(gc_ValueTypesTable)
		.f_Where(fg_SqlParamEq<&CValueTypesRow::m_Key>())
		.f_Select
		(
			fg_SqlAdd<&CValueTypesRow::m_Int32, &CValueTypesRow::m_Int16>()
			, fg_SqlUpper<&CValueTypesRow::m_Key>()
			, fg_SqlLength<&CValueTypesRow::m_Key>()
			, fg_SqlCastFloat<&CValueTypesRow::m_Int32>()
			, fg_SqlBackendFunction<NStr::gc_Str<"ABS">, &CValueTypesRow::m_Int32>()
		)
	;
	constexpr auto gc_SelectValueTypeFloat32Sum = fg_SqlPreparedSelect(gc_ValueTypesTable).f_Where(CSqlAllRowsPredicate{}).f_Select(fg_SqlSum<&CValueTypesRow::m_Float32>());
	constexpr auto gc_SelectValueTypeInt64DoubledByKey = fg_SqlPreparedSelect(gc_ValueTypesTable)
		.f_Where(fg_SqlParamEq<&CValueTypesRow::m_Key>())
		.f_Select(fg_SqlAdd<&CValueTypesRow::m_Int64, &CValueTypesRow::m_Int64>())
	;
	constexpr auto gc_SelectValueTypeInt16DoubledByKey = fg_SqlPreparedSelect(gc_ValueTypesTable)
		.f_Where(fg_SqlParamEq<&CValueTypesRow::m_Key>())
		.f_Select(fg_SqlAdd<&CValueTypesRow::m_Int16, &CValueTypesRow::m_Int16>())
	;
	constexpr auto gc_SelectDistinctValueTypeExpressionsByKeyLike = fg_SqlPreparedSelect(gc_ValueTypesTable)
		.f_Where(fg_SqlParamLike<&CValueTypesRow::m_Key>())
		.f_Select(fg_SqlAdd<&CValueTypesRow::m_Int32, &CValueTypesRow::m_Int16>(), fg_SqlUpper<&CValueTypesRow::m_Key>())
		.f_Distinct()
	;
	constexpr auto gc_SelectValueTypeAliasedExpressionsByKey = fg_SqlPreparedSelect(gc_ValueTypesTable)
		.f_Where(fg_SqlParamEq<&CValueTypesRow::m_Key>())
		.f_Select
		(
			fg_SqlAlias<&CValueExpressionProjectionRow::m_Sum>(fg_SqlAdd<&CValueTypesRow::m_Int32, &CValueTypesRow::m_Int16>())
			, fg_SqlAlias<&CValueExpressionProjectionRow::m_UpperKey>(fg_SqlUpper<&CValueTypesRow::m_Key>())
			, fg_SqlAlias<&CValueExpressionProjectionRow::m_FloatValue>(fg_SqlCastFloat<&CValueTypesRow::m_Int32>())
			, fg_SqlAlias<&CValueExpressionProjectionRow::m_KeyLength>(fg_SqlLength<&CValueTypesRow::m_Key>())
		)
	;
	static_assert(NTraits::cIsSame<typename NTraits::TCDecay<decltype(gc_SelectValueTypeExpressionsByKey)>::CRow, NStorage::TCTuple<int64, NStr::CStr, int64, fp64, int32>>);
	static_assert(NTraits::cIsSame<typename NTraits::TCDecay<decltype(gc_SelectValueTypeAliasedExpressionsByKey)>::CRow, CValueExpressionProjectionRow>);
	// Aliased and unaliased expressions use different row mappings.
	constexpr auto gc_TestUnaliasedExpr = fg_SqlAdd<&CValueTypesRow::m_Int32, &CValueTypesRow::m_Int16>();
	constexpr auto gc_TestAliasedExpr = fg_SqlAlias<&CValueExpressionProjectionRow::m_Sum>(fg_SqlAdd<&CValueTypesRow::m_Int32, &CValueTypesRow::m_Int16>());
	static_assert(gc_bSqlExpressionsConsistentAliasing<decltype(gc_TestUnaliasedExpr)>);
	static_assert(gc_bSqlExpressionsConsistentAliasing<decltype(gc_TestAliasedExpr)>);
	static_assert(gc_bSqlExpressionsConsistentAliasing<decltype(gc_TestUnaliasedExpr), decltype(gc_TestUnaliasedExpr)>);
	static_assert(gc_bSqlExpressionsConsistentAliasing<decltype(gc_TestAliasedExpr), decltype(gc_TestAliasedExpr)>);
	static_assert(!gc_bSqlExpressionsConsistentAliasing<decltype(gc_TestUnaliasedExpr), decltype(gc_TestAliasedExpr)>);
	static_assert(!gc_bSqlExpressionsConsistentAliasing<decltype(gc_TestAliasedExpr), decltype(gc_TestUnaliasedExpr)>);
	// The aliases change the mapping without changing SQL, so the query ID stays the same.
	constexpr auto gc_SelectAliasReuseFirst = fg_SqlPreparedSelect(gc_ValueTypesTable)
		.f_Where(fg_SqlParamEq<&CValueTypesRow::m_Key>())
		.f_Select(fg_SqlAlias<&CAliasReuseRow::m_First>(fg_SqlAdd<&CValueTypesRow::m_Int32, &CValueTypesRow::m_Int16>()))
	;
	constexpr auto gc_SelectAliasReuseSecond = fg_SqlPreparedSelect(gc_ValueTypesTable)
		.f_Where(fg_SqlParamEq<&CValueTypesRow::m_Key>())
		.f_Select(fg_SqlAlias<&CAliasReuseRow::m_Second>(fg_SqlAdd<&CValueTypesRow::m_Int32, &CValueTypesRow::m_Int16>()))
	;
	static_assert(NTraits::cIsSame<typename NTraits::TCDecay<decltype(gc_SelectAliasReuseFirst)>::CRow, CAliasReuseRow>);
	static_assert(NTraits::cIsSame<typename NTraits::TCDecay<decltype(gc_SelectAliasReuseSecond)>::CRow, CAliasReuseRow>);
	static_assert(gc_SelectAliasReuseFirst.m_QueryID.m_Value == gc_SelectAliasReuseSecond.m_QueryID.m_Value);
	constexpr auto gc_SelectAliasReuseUnion = fg_SqlUnionAll<gc_SelectAliasReuseFirst, gc_SelectAliasReuseSecond>();
	constexpr auto gc_SelectValueTypeAbsInt32ByKey = fg_SqlPreparedSelect(gc_ValueTypesTable)
		.f_Where(fg_SqlParamEq<&CValueTypesRow::m_Key>())
		.f_Select(fg_SqlBackendFunction<NStr::gc_Str<"ABS">, &CValueTypesRow::m_Int32>())
	;
	constexpr auto gc_SelectValueTypeSignInt32ByKey = fg_SqlPreparedSelect(gc_ValueTypesTable)
		.f_Where(fg_SqlParamEq<&CValueTypesRow::m_Key>())
		.f_Select(fg_SqlBackendFunction<NStr::gc_Str<"SIGN">, &CValueTypesRow::m_Int32>())
	;
	static_assert(gc_SelectValueTypeAbsInt32ByKey.m_QueryID != gc_SelectValueTypeSignInt32ByKey.m_QueryID);

	constexpr NPrivate::TCSqlSelectProjection
		<
			gc_SelectPersonByEmail
			, NPrivate::TCSqlProjectionBackendRow<NStorage::TCTuple<int64, NStr::CStr>, &CPersonRow::m_ID, &CPersonRow::m_Email>
			, &CPersonRow::m_ID
			, &CPersonRow::m_Email
		>
		gc_PersonProjectionTuple
	;
	constexpr NPrivate::TCSqlSelectProjection
		<
			gc_SelectPersonByEmail
			, NPrivate::TCSqlProjectionBackendRow<NStorage::TCTuple<int64, NStorage::TCOptional<NStr::CStr>>, &CPersonRow::m_ID, &CPersonRow::m_Email>
			, &CPersonRow::m_ID
			, &CPersonRow::m_Email
		>
		gc_PersonProjectionTupleNullable
	;
	static_assert(gc_PersonProjectionTuple.m_QueryID != gc_PersonProjectionTupleNullable.m_QueryID);
	static_assert
		(
			NTraits::cIsSame
			<
				typename NTraits::TCDecay<decltype(gc_SelectValueTypeAggregatesByKeyLike)>::CRow
				, NStorage::TCTuple<int64, NStorage::TCOptional<int64>, NStorage::TCOptional<fp64>, NStorage::TCOptional<int32>, NStorage::TCOptional<int32>>
			>
		)
	;
	constexpr auto gc_SelectValueTypeGroupedAggregatesByKeyLike = fg_SqlPreparedSelect(gc_ValueTypesTable)
		.f_Where(fg_SqlParamLike<&CValueTypesRow::m_Key>())
		.f_GroupBy<&CValueTypesRow::m_bFlag>()
		.f_Having(fg_SqlHavingGt(fg_SqlCount()))
		.f_Select(fg_SqlColumn<&CValueTypesRow::m_bFlag>(), fg_SqlCount(), fg_SqlSum<&CValueTypesRow::m_Int32>())
		.f_OrderByAscending<&CValueTypesRow::m_bFlag>()
	;
	static_assert(NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectValueTypesByKeyAndInt32, NStr::CStr, int32>());
	static_assert(NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectPeopleWithProfileDisplayNameSubquery, NStr::CStr>());
	static_assert(NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectPeopleByEmailLikeWithProfileDisplayNameSubquery, NStr::CStr, NStr::CStr>());
	static_assert(NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectPeopleByEmailLikeWithLimitedProfileDisplayNameSubquery, NStr::CStr, NStr::CStr, int64, int64>());
	static_assert(NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectPeopleByEmailLikeWithHavingLimitedProfileEmailSubquery, NStr::CStr, NStr::CStr, int64, int64, int64>());
	static_assert(NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectPeopleWithParameterizedUnionSubquery, NStr::CStr, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectPeopleWithProfileDisplayNameSubquery>());
	static_assert(!NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectPeopleWithProfileDisplayNameSubquery, int32>());
	static_assert(!NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectPeopleByEmailLikeWithProfileDisplayNameSubquery, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectPeopleByEmailLikeWithLimitedProfileDisplayNameSubquery, NStr::CStr, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectPeopleByEmailLikeWithProfileDisplayNameSubquery, int32, NStr::CStr>());
	static_assert(NPrivate::fg_SqlPreparedSelectParametersMatch<gc_UnionParameterizedPersonAndProfileEmails, NStr::CStr, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedSelectParametersMatch<gc_UnionParameterizedPersonAndProfileEmails, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedSelectParametersMatch<gc_UnionParameterizedPersonAndProfileEmails, int32, NStr::CStr>());
	static_assert(NPrivate::fg_SqlPreparedSelectParametersMatch<gc_UnionThreeParameterizedEmailSelects, NStr::CStr, NStr::CStr, NStr::CStr>());
	static_assert(NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectValueTypeGroupedAggregatesByKeyLike, NStr::CStr, int64>());
	static_assert(!NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectValueTypeGroupedAggregatesByKeyLike, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectValueTypeGroupedAggregatesByKeyLike, NStr::CStr, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectValueTypesByKeyAndInt32, int32, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectValueTypesByKeyAndInt32, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectValueTypesByKeyAndInt32, NStr::CStr, int32, int32>());
	static_assert(NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectValueTypesByKeyIn, NStr::CStr, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectValueTypesByKeyIn, NStr::CStr>());
	static_assert(!NPrivate::fg_SqlPreparedSelectParametersMatch<gc_SelectValueTypesByKeyIn, NStr::CStr, int32>());
	constexpr auto gc_InsertNullableTypes = fg_SqlPreparedInsert(gc_NullableTypesTable);
	constexpr auto gc_InsertNullableTypesKeyAndInteger = fg_SqlPreparedInsert(gc_NullableTypesTable).f_Columns<&CNullableTypesRow::m_Key, &CNullableTypesRow::m_Integer>();
	constexpr auto gc_SelectNullableTypesByKey = fg_SqlPreparedSelect(gc_NullableTypesTable).f_Where(fg_SqlParamEq<&CNullableTypesRow::m_Key>());
	constexpr auto gc_SelectNullableTypesWithNullInteger = fg_SqlPreparedSelect(gc_NullableTypesTable).f_Where(fg_SqlIsNull<&CNullableTypesRow::m_Integer>());
	constexpr auto gc_SelectNullableTypesWithInteger = fg_SqlPreparedSelect(gc_NullableTypesTable).f_Where(fg_SqlIsNotNull<&CNullableTypesRow::m_Integer>());
	// The arithmetic expression propagates NULL, so its result needs an optional type.
	constexpr auto gc_SelectNullableIntegerDoubledByKey = fg_SqlPreparedSelect(gc_NullableTypesTable)
		.f_Where(fg_SqlParamEq<&CNullableTypesRow::m_Key>())
		.f_Select(fg_SqlAdd<&CNullableTypesRow::m_Integer, &CNullableTypesRow::m_Integer>())
	;
	static_assert(NTraits::cIsSame<typename NTraits::TCDecay<decltype(gc_SelectNullableIntegerDoubledByKey)>::CRow, NStorage::TCTuple<NStorage::TCOptional<int64>>>);
	constexpr auto gc_SelectNullableTextLengthAndIntegerFloatByKey = fg_SqlPreparedSelect(gc_NullableTypesTable)
		.f_Where(fg_SqlParamEq<&CNullableTypesRow::m_Key>())
		.f_Select(fg_SqlLength<&CNullableTypesRow::m_Text>(), fg_SqlCastFloat<&CNullableTypesRow::m_Integer>())
	;
	static_assert
		(
			NTraits::cIsSame
			<
				typename NTraits::TCDecay<decltype(gc_SelectNullableTextLengthAndIntegerFloatByKey)>::CRow
				, NStorage::TCTuple<NStorage::TCOptional<int64>, NStorage::TCOptional<fp64>>
			>
		)
	;
	// IS NULL consumes no parameter. The following HAVING placeholder must stay $1.
	constexpr auto gc_SelectNullableNullIntegerGroupedHaving = fg_SqlPreparedSelect(gc_NullableTypesTable)
		.f_Where(fg_SqlIsNull<&CNullableTypesRow::m_Integer>())
		.f_GroupBy<&CNullableTypesRow::m_Key>()
		.f_Having(fg_SqlHavingGt(fg_SqlCount()))
	;
	constexpr auto gc_DeleteNullableByKey = fg_SqlPreparedDelete(gc_NullableTypesTable).f_Where(fg_SqlParamEq<&CNullableTypesRow::m_Key>());
	constexpr auto gc_InsertDefaultValuesKey = fg_SqlPreparedInsert(gc_DefaultValuesTable).f_Columns<&CDefaultValuesRow::m_Key>();
	constexpr auto gc_SelectDefaultValuesByKey = fg_SqlPreparedSelect(gc_DefaultValuesTable).f_Where(fg_SqlParamEq<&CDefaultValuesRow::m_Key>());
	constexpr auto gc_InsertConversionFailureKey = fg_SqlPreparedInsert(gc_ConversionFailureTable).f_Columns<&CConversionFailureRow::m_Key>();
	constexpr auto gc_SelectConversionFailureByKey = fg_SqlPreparedSelect(gc_ConversionFailureTable).f_Where(fg_SqlParamEq<&CConversionFailureRow::m_Key>());

	NConcurrency::TCFuture<void> fg_TestSqlDatabase(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseMigration(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRenameMigration(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRenameConstrainedMigration(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseReusedKeyNamesMigration(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseMovedKeyNamesMigration(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropColumnKeepsFunctionIndex(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseUnknownVersionValidation(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseChecksumValidation(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRequiredColumnValidation(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildMigration(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildScratchNameCollision(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildAddsForeignKeyToNewTable(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseAddUniqueColumnMigration(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseGeneratedColumn(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseGeneratedColumnInsertPaths(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseGeneratedColumnRebuildMigration(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildKeepsTableGuarantees(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseNarrowAutoIncrementKey(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseAdoptExistingTableConstraint(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseAdoptExistingColumnConstraint(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseBackfillOfAddedColumn(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseIndexDefinitionChange(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRemovedIndexes(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseUntrackedUniqueIndex(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseAddColumnWithExpressionDefault(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropColumnWithAddedColumn(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropColumnRedeclared(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropKeyRedeclared(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildBeforeDropOfRedeclaredColumn(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildBeforeDropOfOmittedColumn(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildBeforeDropOfOmittedColumnAfterRename(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropOmittedColumnWithChangedCheck(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRenameColumnWithCheck(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseSameShapedTablePreparedCache(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseUpsertIntoTableNamedExcluded(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseAdoptUntrackedExistingTable(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseAdoptRejectsUndeclaredConstraints(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseAdoptKeepsForeignKeyBehavior(FCreateBackend _fCreateBackend, bool _bDeleteSetColumns);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseAdoptParentKeepsTrackedChildForeignKey(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRejectsViewNamedLikeTable(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropColumnReusedConstraint(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseForeignKeyRebuildMigration(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseParentRebuildChildForeignKeyChanges(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRecreatedTableForeignKeys(FCreateBackend _fCreateBackend, NStr::CStr _DropParentSql);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropReferencedTable(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseForeignKeyOrderingSchema(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseSelfReferentialForeignKeyRebuildMigration(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropColumnMigration(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropColumnKeepsUndeclaredColumn(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildKeepsUndeclaredColumn(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseDropColumnKeepsLaterDroppedColumn(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildKeepsLaterDroppedColumn(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildKeepsColumnDroppedAfterTableRename(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseRebuildOfTableRenamedAway(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseHistoryGapValidation(FCreateBackend _fCreateBackend);
	NConcurrency::TCFuture<void> fg_TestSqlDatabaseHistoryOrderValidation(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseTransformMigration(FCreateBackend _fCreateBackend);

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseIndexMigration(FCreateBackend _fCreateBackend);

	struct CSqlBenchmarkBackend
	{
		NStr::CStr m_Name;
		CSqlDatabaseClient *m_pDatabase = nullptr;
	};

	NConcurrency::TCFuture<void> fg_TestSqlDatabaseBenchmarks(NContainer::TCVector<CSqlBenchmarkBackend> _Backends, umint _nRows);

	template <typename tf_FFunction>
	auto fg_CallOnOtherActor(tf_FFunction _fFunction) -> decltype(_fFunction());
}

#include "Test_Malterlib_SQL_DatabaseBackendShared.hpp"
