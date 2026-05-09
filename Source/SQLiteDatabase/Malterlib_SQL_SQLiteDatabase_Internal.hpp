// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#pragma once

namespace NMib::NSQL::NPrivate
{
	// The caller must ensure this object holds a statement. The returned reference borrows the statement.
	inline sqlite3_stmt &CSqliteStatement::f_Statement() const
	{
		return *m_pStatement;
	}
}
