// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_PostgresDatabase_Internal.h"

namespace NMib::NSQL::NPrivate
{
	CPostgresPreparedSelectCacheEntry CPostgresDatabaseBackendActor::fp_EnsurePreparedSelect(CSqlSelectOperationDescription const *_pDescription)
	{
		// Identical SQL can decode into different result members, so the description address identifies the row mapping.
		if (CPostgresPreparedSelectCacheEntry const *pEntry = mp_pPreparedSelectCache->f_FindByPointer(_pDescription))
			return *pEntry;

		CPostgresPreparedSelectCacheEntry Entry = fp_GetPreparedSelect(_pDescription);

		if (mp_pPreparedSelectCache.f_GetRefCount() != 1)
			mp_pPreparedSelectCache = fg_Construct<CPostgresPreparedSelectCache>(*mp_pPreparedSelectCache);

		mp_pPreparedSelectCache->f_Insert(_pDescription, Entry);

		return Entry;
	}

	CPostgresPreparedInsertCacheEntry CPostgresDatabaseBackendActor::fp_EnsurePreparedInsert(CSqlInsertOperationDescription const *_pDescription)
	{
		if (CPostgresPreparedInsertCacheEntry const *pEntry = mp_pPreparedInsertCache->f_Find(_pDescription))
			return *pEntry;

		CPostgresPreparedInsertCacheEntry Entry = fp_GetPreparedInsert(_pDescription);

		if (mp_pPreparedInsertCache.f_GetRefCount() != 1)
			mp_pPreparedInsertCache = fg_Construct<CPostgresPreparedInsertCache>(*mp_pPreparedInsertCache);

		mp_pPreparedInsertCache->f_Insert(_pDescription, Entry);

		return Entry;
	}

	CPostgresPreparedSelectCacheEntry CPostgresDatabaseBackendActor::fp_GetPreparedSelect(CSqlSelectOperationDescription const *_pDescription)
	{
		if (CPostgresPreparedSelectCacheEntry const *pEntry = mp_pPreparedSelectCache->f_FindByPointer(_pDescription))
			return *pEntry;

		CPostgresPreparedSelectCacheEntry Entry;
		Entry.m_QueryID = _pDescription->m_QueryID;
		Entry.m_Description = _pDescription->m_pStatement->f_Describe();
		Entry.m_Sql = fg_PostgresSelectSql(Entry.m_Description, _pDescription->m_ParameterTypes.m_nTypes);
		Entry.m_CountSql = fg_PostgresSelectCountSql(Entry.m_Description);
		Entry.m_ExistsSql = fg_PostgresSelectExistsSql(Entry.m_Description);
		Entry.m_Name = fg_PostgresPreparedSelectName(_pDescription->m_QueryID);

		return Entry;
	}

	CPostgresPreparedInsertCacheEntry CPostgresDatabaseBackendActor::fp_GetPreparedInsert(CSqlInsertOperationDescription const *_pDescription)
	{
		if (CPostgresPreparedInsertCacheEntry const *pEntry = mp_pPreparedInsertCache->f_Find(_pDescription))
			return *pEntry;

		CPostgresPreparedInsertCacheEntry Entry;
		Entry.m_QueryID = _pDescription->m_QueryID;
		Entry.m_Description = _pDescription->m_pStatement->f_Describe();
		CSqlInsertOperation Operation;
		Operation.m_TableName = Entry.m_Description.m_TableName;
		Operation.m_pDescription = _pDescription;
		Entry.m_Sql = fg_PostgresInsertSql(Operation);
		Entry.m_Name = fg_PostgresPreparedInsertName(_pDescription->m_QueryID);

		return Entry;
	}

	CPostgresPreparedUpdateCacheEntry CPostgresDatabaseBackendActor::fp_EnsurePreparedUpdate(CSqlUpdateOperationDescription const *_pDescription)
	{
		if (CPostgresPreparedUpdateCacheEntry const *pEntry = mp_pPreparedUpdateCache->f_Find(_pDescription))
			return *pEntry;

		CPostgresPreparedUpdateCacheEntry Entry = fp_GetPreparedUpdate(_pDescription);

		if (mp_pPreparedUpdateCache.f_GetRefCount() != 1)
			mp_pPreparedUpdateCache = fg_Construct<CPostgresPreparedUpdateCache>(*mp_pPreparedUpdateCache);

		mp_pPreparedUpdateCache->f_Insert(_pDescription, Entry);

		return Entry;
	}

	CPostgresPreparedUpdateCacheEntry CPostgresDatabaseBackendActor::fp_GetPreparedUpdate(CSqlUpdateOperationDescription const *_pDescription)
	{
		if (CPostgresPreparedUpdateCacheEntry const *pEntry = mp_pPreparedUpdateCache->f_Find(_pDescription))
			return *pEntry;

		CPostgresPreparedUpdateCacheEntry Entry;
		Entry.m_QueryID = _pDescription->m_QueryID;
		Entry.m_Description = _pDescription->m_pStatement->f_Describe();
		Entry.m_Sql = fg_PostgresUpdateSql(Entry.m_Description);
		Entry.m_Name = fg_PostgresPreparedUpdateName(_pDescription->m_QueryID);

		return Entry;
	}

	CPostgresPreparedDeleteCacheEntry CPostgresDatabaseBackendActor::fp_EnsurePreparedDelete(CSqlDeleteOperationDescription const *_pDescription)
	{
		if (CPostgresPreparedDeleteCacheEntry const *pEntry = mp_pPreparedDeleteCache->f_Find(_pDescription))
			return *pEntry;

		CPostgresPreparedDeleteCacheEntry Entry = fp_GetPreparedDelete(_pDescription);

		if (mp_pPreparedDeleteCache.f_GetRefCount() != 1)
			mp_pPreparedDeleteCache = fg_Construct<CPostgresPreparedDeleteCache>(*mp_pPreparedDeleteCache);

		mp_pPreparedDeleteCache->f_Insert(_pDescription, Entry);

		return Entry;
	}

	CPostgresPreparedDeleteCacheEntry CPostgresDatabaseBackendActor::fp_GetPreparedDelete(CSqlDeleteOperationDescription const *_pDescription)
	{
		if (CPostgresPreparedDeleteCacheEntry const *pEntry = mp_pPreparedDeleteCache->f_Find(_pDescription))
			return *pEntry;

		CPostgresPreparedDeleteCacheEntry Entry;
		Entry.m_QueryID = _pDescription->m_QueryID;
		Entry.m_Description = _pDescription->m_pStatement->f_Describe();
		Entry.m_Sql = fg_PostgresDeleteSql(Entry.m_Description);
		Entry.m_Name = fg_PostgresPreparedDeleteName(_pDescription->m_QueryID);

		return Entry;
	}

	CPostgresPreparedUpsertCacheEntry CPostgresDatabaseBackendActor::fp_EnsurePreparedUpsert(CSqlUpsertOperationDescription const *_pDescription)
	{
		if (CPostgresPreparedUpsertCacheEntry const *pEntry = mp_pPreparedUpsertCache->f_Find(_pDescription))
			return *pEntry;

		CPostgresPreparedUpsertCacheEntry Entry = fp_GetPreparedUpsert(_pDescription);

		if (mp_pPreparedUpsertCache.f_GetRefCount() != 1)
			mp_pPreparedUpsertCache = fg_Construct<CPostgresPreparedUpsertCache>(*mp_pPreparedUpsertCache);

		mp_pPreparedUpsertCache->f_Insert(_pDescription, Entry);

		return Entry;
	}

	CPostgresPreparedUpsertCacheEntry CPostgresDatabaseBackendActor::fp_GetPreparedUpsert(CSqlUpsertOperationDescription const *_pDescription)
	{
		if (CPostgresPreparedUpsertCacheEntry const *pEntry = mp_pPreparedUpsertCache->f_Find(_pDescription))
			return *pEntry;

		CPostgresPreparedUpsertCacheEntry Entry;
		Entry.m_QueryID = _pDescription->m_QueryID;
		Entry.m_Description = _pDescription->m_pStatement->f_Describe();
		Entry.m_Sql = fg_PostgresUpsertSql(Entry.m_Description);
		Entry.m_Name = fg_PostgresPreparedUpsertName(_pDescription->m_QueryID);

		return Entry;
	}
}
