// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

#include "Malterlib_SQL_PostgresClient_Internal.h"

namespace NMib::NSQL
{
	umint fg_PostgresRemaining(CPostgresReadStream const &_Stream);
	NContainer::CIOByteVector fg_PostgresReadBytes(CPostgresReadStream &_Stream, umint _nBytes);
	NConcurrency::TCWrapped<NStr::CStr> fg_PostgresReadCString(CPostgresReadStream &_Stream);
	uint32 fg_PostgresGetParameterTypeOID(CPostgresValue const &_Value);
	NConcurrency::TCWrapped<void> fg_PostgresWriteParameter(CPostgresWriteStream &_Stream, CPostgresValue const &_Value);
	NConcurrency::TCWrapped<CPostgresValue> fg_PostgresReadValue(CPostgresReadStream &_Stream, CPostgresFieldDescription _Field, uint32 _Length);
}
