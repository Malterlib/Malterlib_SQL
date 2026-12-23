// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include <Mib/SQL/SQL>

using namespace NMib;
using namespace NMib::NStr;
using namespace NMib::NStorage;
using namespace NMib::NContainer;

void fg_Malterlib_SQL_MySql_MakeActive();
void fg_Malterlib_SQL_SQLite_MakeActive();

namespace
{
	struct CDB_Tests : public NMib::NTest::CTest
	{
		enum EFlag
		{
			EFlag_None          = 0
			, EFlag_NoBinding   = DMibBit(0)
			, EFlag_MySqlSyntax = DMibBit(1)
		};

		void f_DoSQLConnectionTests(NMib::NSQL::CSQLConnection &_SQLConn, EFlag _Flags);
		void f_DoTests();
	};

	void CDB_Tests::f_DoSQLConnectionTests(NMib::NSQL::CSQLConnection &_SQLConn, EFlag _Flags)
	{
		NMib::NSQL::CSQLConnection &SQLConn = _SQLConn;

		// Test CREATE TABLE
		TCUniquePointer<NMib::NSQL::CQueryResult> pResults = SQLConn.f_ExecuteBind("CREATE TABLE TestTable (P_Id INTEGER, Name TEXT, PRIMARY KEY (P_Id) )");
		DMibTest(DMibExpr(pResults))(ETest_FailAndStop);

		TCUniquePointer<NMib::NSQL::CQueryResult> pDirectResults = SQLConn.f_ExecuteBindWithoutTransaction("SELECT * FROM TestTable");
		DMibTest(DMibExpr(pDirectResults))(ETest_FailAndStop);
		DMibTest(DMibExpr(pDirectResults->f_NumReturnedRows()) == DMibExpr(0))(ETest_FailAndStop);

		// Test INSERT
		for (int iRow = 0; iRow < 100; ++iRow)
		{
			pResults = SQLConn.f_ExecuteBind(CStr(CStr(CStr::CFormat("INSERT INTO TestTable VALUES ({}, '{}')") << iRow << iRow)));
			DMibTest(DMibExpr(pResults) && DMibExpr(2))(ETest_FailAndStop)(ETestFlag_Aggregated);
			// DMibTest(DMibExpr(pResults->f_NumAffectedRows()) == DMibExpr(1)) (ETest_FailAndStop); // SQLite is not obeying the docs here.
		}

		// Test Select
		pResults = SQLConn.f_ExecuteBind("SELECT * FROM TestTable WHERE P_Id < 50 ORDER BY P_Id ASC");
		DMibTest(DMibExpr(!pResults.f_IsEmpty()))(ETest_FailAndStop);
		DMibTest(DMibExpr(pResults->f_NumReturnedRows()) == DMibExpr(50))(ETest_FailAndStop);

		int64 Val, Req;
		for (int64 iRow = 0; iRow < 50; ++iRow)
		{
			Req = iRow;
			Val = pResults->f_GetInt64(iRow, 0);
			DMibTest(DMibExpr(Val) == DMibExpr(Req))(ETest_FailAndStop)(ETestFlag_Aggregated);
		}

		// Test DELETE
		pResults = SQLConn.f_ExecuteBind("DELETE FROM TestTable WHERE P_Id < 50");
		DMibTest(DMibExpr(!pResults.f_IsEmpty()) && DMibExpr(2))(ETest_FailAndStop);
		// DMibTest(DMibExpr(pResults->f_NumAffectedRows()) == DMibExpr(50)) (ETest_FailAndStop);

		// Test results of DELETE:
		pResults = SQLConn.f_ExecuteBind("SELECT * FROM TestTable ORDER BY P_Id ASC");
		DMibTest(DMibExpr(!pResults.f_IsEmpty()) && DMibExpr(3))(ETest_FailAndStop);
		DMibTest(DMibExpr(pResults->f_NumReturnedRows()) == DMibExpr(50) && DMibExpr(2))(ETest_FailAndStop);

		for (int64 iRow = 0; iRow < 50; ++iRow)
		{
			Req = iRow + 50;
			Val = pResults->f_GetInt64(iRow, 0);
			DMibTest(DMibExpr(Val) == DMibExpr(Req) && DMibExpr(2))(ETest_FailAndStop)(ETestFlag_Aggregated);
		}

		// Test Queries with bound params.
		if (!(_Flags & EFlag_NoBinding))
		{
			DMibTestPath("Bound params");
			TCUniquePointer<NMib::NSQL::CQuery> pParamQuery = SQLConn.f_CreateQuery("SELECT * FROM TestTable WHERE P_Id < ? ORDER BY P_Id ASC");
			DMibTest(DMibExpr(pParamQuery))(ETest_FailAndStop);

			TCUniquePointer<NMib::NSQL::CQueryInstance> pQInst = SQLConn.f_CreateQueryInstance(pParamQuery);
			DMibTest(DMibExpr(pQInst))(ETest_FailAndStop);

			DMibTest(DMibExpr(pQInst->f_BindParameter<int32>(0, 75)) == DMibExpr(true))(ETest_FailAndStop);

			pResults = SQLConn.f_ExecuteQuery(pQInst);
			DMibTest(DMibExpr(!pResults.f_IsEmpty()))(ETest_FailAndStop);
			DMibTest(DMibExpr(pResults->f_NumReturnedRows()) == DMibExpr(25))(ETest_FailAndStop);
			for (int64 iRow = 0; iRow < 25; ++iRow)
			{
				Req = iRow + 50;
				Val = pResults->f_GetInt64(iRow, 0);
				DMibTest(DMibExpr(Val) == DMibExpr(Req))(ETest_FailAndStop)(ETestFlag_Aggregated);
			}
		}

		if (!(_Flags & EFlag_NoBinding))
		{
			DMibTestPath("Bound parameter types");
			TCUniquePointer<NMib::NSQL::CQuery> pTypesQuery = SQLConn.f_CreateQuery("SELECT ?, ?, ?, ?, ?, ?, ?, ?");
			DMibAssertTrue(!!pTypesQuery);

			TCUniquePointer<NMib::NSQL::CQueryInstance> pTypes = SQLConn.f_CreateQueryInstance(pTypesQuery);
			DMibAssertTrue(!!pTypes);

			NTime::CTime Time = NTime::CTimeConvert::fs_CreateTime(2020, 2, 3, 4, 5, 6);
			DMibExpectTrue(pTypes->f_BindParameter(0, CStr("Text")));
			DMibExpectTrue(pTypes->f_BindParameter(1, CWStr("Wide")));
			DMibExpectTrue(pTypes->f_BindParameter(2, fp32(1.5)));
			DMibExpectTrue(pTypes->f_BindParameter(3, fp64(2.25)));
			DMibExpectTrue(pTypes->f_BindParameter(4, uint32(4000000000)));
			DMibExpectTrue(pTypes->f_BindParameter(5, int64(-5000000000)));
			DMibExpectTrue(pTypes->f_BindParameter(6, uint64(6000000000)));
			DMibExpectTrue(pTypes->f_BindParameter(7, Time));

			auto pRow = SQLConn.f_ExecuteQuery(pTypes);
			DMibAssertTrue(!!pRow);
			DMibAssert(pRow->f_NumReturnedRows(), ==, 1);
			DMibExpect(pRow->f_GetString(0, 0), ==, "Text");
			DMibExpect(pRow->f_GetString(0, 1), ==, "Wide");
			DMibExpect(pRow->f_GetFp64(0, 2), ==, fp64(1.5));
			DMibExpect(pRow->f_GetFp64(0, 3), ==, fp64(2.25));
			DMibExpect(pRow->f_GetInt64(0, 4), ==, int64(4000000000));
			DMibExpect(pRow->f_GetInt64(0, 5), ==, int64(-5000000000));
			DMibExpect(pRow->f_GetInt64(0, 6), ==, int64(6000000000));
			DMibExpect(pRow->f_GetString(0, 7), ==, NTime::fg_GetFullTimeStr(Time));
		}

		// Test failing transaction
		{
			DMibTestPath("Failing transaction");
			TCUniquePointer<NMib::NSQL::CTransaction> pTransaction = SQLConn.f_CreateTransaction();
			DMibTest(DMibExpr(pTransaction))(ETest_FailAndStop);

			// Transaction adding one entry and then deleting one non-existant entry.

			TCUniquePointer<NMib::NSQL::CQuery> pQueryOne = SQLConn.f_CreateQuery("INSERT INTO TestTable VALUES (500, '500')");
			DMibTest(DMibExpr(pQueryOne))(ETest_FailAndStop);

			DMibTest(DMibExpr(pTransaction->f_AddQuery(pQueryOne)))(ETest_FailAndStop);

			TCUniquePointer<NMib::NSQL::CQuery> pQueryTwo
				= (_Flags & EFlag_MySqlSyntax)
				? SQLConn.f_CreateQuery("INSERT INTO TestTable VALUES (500, 'Failure')")
				: SQLConn.f_CreateQuery("INSERT OR FAIL INTO TestTable VALUES (500, 'Failure')")
			;
			DMibTest(DMibExpr(pQueryTwo))(ETest_FailAndStop);

			DMibTest(DMibExpr(pTransaction->f_AddQuery(pQueryTwo)))(ETest_FailAndStop);

			TCUniquePointer<NMib::NSQL::CTransactionResult> pTransactionResult = SQLConn.f_CommitTransaction(fg_Move(pTransaction));
			DMibTest(DMibExpr(!pTransactionResult))(ETest_FailAndStop);

			// pTransactionResult->

			// Test results of Rolledback transaction:
			pResults = SQLConn.f_ExecuteBind("SELECT * FROM TestTable WHERE P_Id = 500");
			DMibTest(DMibExpr(!pResults.f_IsEmpty()))(ETest_FailAndStop);
			DMibTest(DMibExpr(pResults->f_NumReturnedRows()) == DMibExpr(0))(ETest_FailAndStop);
		}

		// Test successful transaction
		{
			DMibTestPath("Successful transaction");
			TCUniquePointer<NMib::NSQL::CTransaction> pTransaction = SQLConn.f_CreateTransaction();
			DMibTest(DMibExpr(pTransaction))(ETest_FailAndStop);

			// Transaction adding one entry and then deleting one non-existant entry.

			TCUniquePointer<NMib::NSQL::CQuery> pQueryOne = SQLConn.f_CreateQuery("INSERT INTO TestTable VALUES (500, '500')");
			DMibTest(DMibExpr(pQueryOne))(ETest_FailAndStop);

			DMibTest(DMibExpr(pTransaction->f_AddQuery(pQueryOne)))(ETest_FailAndStop);

			TCUniquePointer<NMib::NSQL::CQuery> pQueryTwo
				= (_Flags & EFlag_MySqlSyntax)
				? SQLConn.f_CreateQuery("REPLACE INTO TestTable VALUES (500, 'Success')")
				: SQLConn.f_CreateQuery("INSERT OR REPLACE INTO TestTable VALUES (500, 'Success')")
			;
			DMibTest(DMibExpr(pQueryTwo))(ETest_FailAndStop);

			DMibTest(DMibExpr(pTransaction->f_AddQuery(pQueryTwo)))(ETest_FailAndStop);

			TCUniquePointer<NMib::NSQL::CTransactionResult> pTransactionResult = SQLConn.f_CommitTransaction(fg_Move(pTransaction));
			DMibTest(DMibExpr(pTransactionResult))(ETest_FailAndStop);
			DMibExpectTrue(pTransaction.f_IsEmpty());

			// pTransactionResult->

			// Test results of Rolledback transaction:
			pResults = SQLConn.f_ExecuteBind("SELECT * FROM TestTable WHERE P_Id = 500");
			DMibTest(DMibExpr(!pResults.f_IsEmpty()) && DMibExpr(6))(ETest_FailAndStop);
			DMibTest(DMibExpr(pResults->f_NumReturnedRows()) == DMibExpr(1))(ETest_FailAndStop);

			int64 ID = pResults->f_GetInt64(0, 0);
			int64 ReqID = 500;
			DMibTest(DMibExpr(ID) == DMibExpr(ReqID));

			CStr MsgStr = pResults->f_GetString(0, 1);
			CStr ReqMsgStr = "Success";
			DMibTest(DMibExpr(MsgStr) == DMibExpr(ReqMsgStr));
		}
	}

	void CDB_Tests::f_DoTests()
	{
		///*
		DMibTestSuite("SQLite")
		{
			fg_Malterlib_SQL_SQLite_MakeActive();

			NMib::NSQL::CSQLConnection SQLConn;

			// Test create DB (in memory)
			CRegistry Registry;
			Registry.f_SetValue("Database", ":memory:");
			DMibTest(DMibExpr(SQLConn.f_Create("NMib::NSQL::CDatabaseImplementation_SQLite", Registry, 1)))(ETest_FailAndStop);

			f_DoSQLConnectionTests(SQLConn, EFlag_None);
		};
		//*/

#ifdef HAVE_YOU_SET_UP_A_LOCALHOST_MYSQL_SERVER
		///*
		DMibTestSuite("MySQL")
		{
			fg_Malterlib_SQL_MySql_MakeActive();
			NMib::NSQL::CSQLConnection SQLConn;

			// Connect to local db.
			CRegistry Registry;
			Registry.f_SetValue("Host", "localhost");
			Registry.f_SetValue("User", "root");
			Registry.f_SetValue("Password", "asdasd");
			DMibTest(DMibExpr(SQLConn.f_Create("NMib::NSQL::CDatabaseImplementation_MySql", Registry, 1)))(ETest_FailAndStop);

			TCUniquePointer<NMib::NSQL::CQueryResult> pResults;

			pResults = SQLConn.f_ExecuteBind("CREATE DATABASE MalterlibCertifierTestDB");
			DMibTest(DMibExpr(!pResults.f_IsEmpty()))(ETest_FailAndStop);
			DMibTest(DMibExpr(pResults->f_NumReturnedRows()) == DMibExpr(0))(ETest_FailAndStop);

			pResults = SQLConn.f_ExecuteBind("USE MalterlibCertifierTestDB");
			DMibTest(DMibExpr(!pResults.f_IsEmpty()) && DMibExpr(2))(ETest_FailAndStop);
			DMibTest(DMibExpr(pResults->f_NumReturnedRows()) == DMibExpr(0) && DMibExpr(2))(ETest_FailAndStop);

			f_DoSQLConnectionTests(SQLConn, EFlag_NoBinding | EFlag_MySqlSyntax);

			pResults = SQLConn.f_ExecuteBind("DROP DATABASE MalterlibCertifierTestDB");
			DMibTest(DMibExpr(!pResults.f_IsEmpty()) && DMibExpr(3))(ETest_FailAndStop);
			DMibTest(DMibExpr(pResults->f_NumReturnedRows()) == DMibExpr(0) && DMibExpr(3))(ETest_FailAndStop);
		};
		//*/
#endif
	}
}
DMibTestRegister(CDB_Tests, Malterlib::SQL);
