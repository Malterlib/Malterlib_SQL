// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

namespace NMib::NSQL
{
	// Hash name bytes because descriptor types omit names and addresses can differ between builds.
	constexpr uint64 fg_SqlHashMixByte(uint64 _Hash, uint8 _Byte)
	{
		_Hash ^= _Byte;
		_Hash *= gc_SqlHashPrime;

		return _Hash;
	}

	constexpr uint64 fg_SqlHashMixValue(uint64 _Hash, uint64 _Value)
	{
		for (umint iByte = 0; iByte < sizeof(_Value); ++iByte)
			_Hash = fg_SqlHashMixByte(_Hash, uint8(_Value >> (iByte * 8)));

		return _Hash;
	}

	constexpr uint64 fg_SqlHashMixString(uint64 _Hash, NStr::TCStrConst<NStr::CStr> _Name)
	{
		umint nLength = _Name.m_Str.f_GetLen();
		for (umint iChar = 0; iChar < nLength; ++iChar)
			_Hash = fg_SqlHashMixByte(_Hash, uint8(_Name.m_pStr[iChar]));

		// Mix the length so the hash input distinguishes different splits of the same bytes.
		return fg_SqlHashMixValue(_Hash, nLength);
	}

	constexpr NStr::CStr const &CSqlColumnDescription::f_Name() const
	{
		return *m_pName;
	}

	constexpr NStr::CStr const &CSqlColumnDescription::f_DefaultSql() const
	{
		return *m_pDefaultSql;
	}

	constexpr NStr::CStr const &CSqlColumnDescription::f_Comment() const
	{
		return *m_pComment;
	}

	inline CNonPortableColumnOptions const *CSqlColumnDescription::f_NonPortableOptions(NStr::CStr const &_BackendID) const
	{
		for (umint iNonPortableOption = 0; iNonPortableOption < m_nNonPortableOptions; ++iNonPortableOption)
		{
			if (*m_pNonPortableOptions[iNonPortableOption].m_pBackendID == _BackendID)
				return &m_pNonPortableOptions[iNonPortableOption];
		}

		return nullptr;
	}

	constexpr bool CSqlColumnDescription::f_IsNullable() const
	{
		return fg_IsSet(m_Flags, ESqlColumnFlag::mc_Nullable);
	}

	constexpr bool CSqlColumnDescription::f_IsPrimaryKey() const
	{
		return fg_IsSet(m_Flags, ESqlColumnFlag::mc_PrimaryKey);
	}

	// An implicit insert omits the column on every backend if any backend generates it. Supply a generation expression for each backend that
	// needs one.
	constexpr bool CSqlColumnDescription::f_IsGeneratedOnAnyBackend() const
	{
		for (umint iOption = 0; iOption < m_nNonPortableOptions; ++iOption)
		{
			if (!m_pNonPortableOptions[iOption].m_pGeneratedSql->f_IsEmpty())
				return true;
		}

		return false;
	}

	constexpr NStr::CStr const &CSqlTableDescription::f_Name() const
	{
		return *m_pName;
	}

	constexpr NStr::CStr const &CSqlSchemaVersionDescription::f_ID() const
	{
		return *m_pID;
	}

	constexpr NStr::CStr const &CSqlSchemaVersionDescription::f_DatabaseName() const
	{
		return *m_pDatabaseName;
	}

	inline void fg_SqlAppendChecksumString(NStr::CStr &_Checksum, NStr::CStr const &_Value)
	{
		using namespace NStr;

		_Checksum += "{}:{};"_f << _Value.f_GetLen() << _Value;
	}

	inline void fg_SqlAppendChecksumStringPointer(NStr::CStr &_Checksum, NStr::CStr const *_pValue)
	{
		if (_pValue)
		{
			_Checksum += "present;";
			fg_SqlAppendChecksumString(_Checksum, *_pValue);
		}
		else
			_Checksum += "null;";
	}

	inline void fg_SqlAppendChecksumStringPointerList(NStr::CStr &_Checksum, NContainer::TCVector<NStr::CStr const *> const &_Values)
	{
		using namespace NStr;

		_Checksum += "{};"_f << _Values.f_GetLen();
		for (auto const *pValue : _Values)
			fg_SqlAppendChecksumStringPointer(_Checksum, pValue);
	}

	inline NStr::CStr fg_SqlSchemaVersionChecksum(NStr::CStr const &_ID, CSqlDatabaseDescription const &_Database)
	{
		using namespace NStr;

		NStr::CStr Checksum = "schema-v1;";

		fg_SqlAppendChecksumString(Checksum, _ID);
		fg_SqlAppendChecksumString(Checksum, _Database.f_Name());

		for (auto const &Table : _Database.m_Tables)
		{
			fg_SqlAppendChecksumString(Checksum, Table.f_Name());
			Checksum += "cols:{};"_f << Table.m_Columns.f_GetLen();

			for (auto const &Column : Table.m_Columns)
			{
				fg_SqlAppendChecksumString(Checksum, Column.f_Name());
				Checksum += "type:{};flags:{};"_f << uint8(Column.m_Type) << uint32(Column.m_Flags);
				fg_SqlAppendChecksumString(Checksum, Column.f_DefaultSql());
				fg_SqlAppendChecksumString(Checksum, Column.f_Comment());
				Checksum += "nonportable:{};"_f << Column.m_nNonPortableOptions;

				for (umint iOption = 0; iOption < Column.m_nNonPortableOptions; ++iOption)
				{
					auto const &Option = Column.m_pNonPortableOptions[iOption];
					fg_SqlAppendChecksumString(Checksum, *Option.m_pBackendID);
					fg_SqlAppendChecksumString(Checksum, *Option.m_pDefaultSql);
					fg_SqlAppendChecksumString(Checksum, *Option.m_pCollationSql);
					fg_SqlAppendChecksumString(Checksum, *Option.m_pGeneratedSql);
					fg_SqlAppendChecksumString(Checksum, *Option.m_pCustomSql);
				}
			}

			Checksum += "indexes:{};"_f << Table.m_Indexes.f_GetLen();
			for (auto const &Index : Table.m_Indexes)
			{
				fg_SqlAppendChecksumString(Checksum, Index.f_Name());
				Checksum += "flags:{};columns:"_f << uint32(Index.m_Flags);
				fg_SqlAppendChecksumStringPointerList(Checksum, Index.m_Columns);
			}

			Checksum += "constraints:{};"_f << Table.m_Constraints.f_GetLen();
			for (auto const &Constraint : Table.m_Constraints)
			{
				fg_SqlAppendChecksumString(Checksum, Constraint.f_Name());
				Checksum += "type:{};columns:"_f << uint8(Constraint.m_Type);
				fg_SqlAppendChecksumStringPointerList(Checksum, Constraint.m_Columns);
				Checksum += "referenced-table:";
				fg_SqlAppendChecksumStringPointer(Checksum, Constraint.m_pReferencedTable);
				Checksum += "referenced-columns:";
				fg_SqlAppendChecksumStringPointerList(Checksum, Constraint.m_ReferencedColumns);
				Checksum += "check:";
				fg_SqlAppendChecksumStringPointer(Checksum, Constraint.m_pCheckSql);
				Checksum += "delete:{};update:{};"_f << uint8(Constraint.m_OnDelete) << uint8(Constraint.m_OnUpdate);
			}
		}

		return Checksum;
	}
}
