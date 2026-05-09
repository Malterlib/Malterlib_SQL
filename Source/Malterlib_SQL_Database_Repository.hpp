// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

namespace NMib::NSQL
{
	template <typename t_CConnection, auto &t_Repository>
	TCSqlRepositoryConnection<t_CConnection, t_Repository>::TCSqlRepositoryConnection(CConnection *_pConnection)
		: mp_pConnection(_pConnection)
	{
	}

	template <typename t_CConnection, auto &t_Repository>
	auto TCSqlRepositoryConnection<t_CConnection, t_Repository>::f_Get(CID _ID) -> NConcurrency::TCFuture<NStorage::TCOptional<CRow>>
	{
		return mp_pConnection->template f_GetByID<t_Repository.m_Table, CRepository::mc_pIDMember>(fg_Move(_ID));
	}

	template <typename t_CConnection, auto &t_Repository>
	auto TCSqlRepositoryConnection<t_CConnection, t_Repository>::f_Save(CRow _Row) -> NConcurrency::TCFuture<TCSqlSaveResult<CRow>>
	{
		return []
			<auto ...tfp_pSaveMembers>
			(TCSqlRepository<CTable, CRepository::mc_pIDMember, CRepository::mc_pVersionMember, tfp_pSaveMembers...> const *_pRepository, CConnection *_pConnection, CRow _Row)
			{
				return _pConnection->template f_Save<t_Repository.m_Table, CRepository::mc_pIDMember, CRepository::mc_pVersionMember, tfp_pSaveMembers...>(fg_Move(_Row));
			}
			(static_cast<CRepository const *>(nullptr), mp_pConnection, fg_Move(_Row))
		;
	}

	template <typename t_CConnection, auto &t_Repository>
	auto TCSqlRepositoryConnection<t_CConnection, t_Repository>::f_Delete(CID _ID) -> NConcurrency::TCFuture<umint>
	{
		return mp_pConnection->template f_DeleteByID<t_Repository.m_Table, CRepository::mc_pIDMember>(fg_Move(_ID));
	}
}
