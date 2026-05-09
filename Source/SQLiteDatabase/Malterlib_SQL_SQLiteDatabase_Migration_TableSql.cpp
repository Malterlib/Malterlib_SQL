// Copyright © Unbroken AB
// SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception

#include "Malterlib_SQL_SQLiteDatabase_Migration.h"

namespace NMib::NSQL::NPrivate
{
	NStr::CStr fg_SqliteCollationName(NStr::CStr const &_CollationSql)
	{
		ch8 const *pSql = _CollationSql.f_GetStr();
		aint Length = _CollationSql.f_GetLen();
		if (Length < 2)
			return _CollationSql.f_UpperCase();

		ch8 Open = pSql[0];
		ch8 Close = Open == '[' ? ']' : Open;
		if ((Open != '"' && Open != '\'' && Open != '`' && Open != '[') || pSql[Length - 1] != Close)
			return _CollationSql.f_UpperCase();

		NStr::CStr Name(pSql + 1, Length - 2);
		if (Open != '[')
			Name = Name.f_Replace(NStr::CStr(pSql, 1) + NStr::CStr(pSql, 1), NStr::CStr(pSql, 1));

		return Name.f_UpperCase();
	}

	NContainer::TCVector<CSqliteSqlToken> fg_SqliteNormalizedTokens(NStr::CStr const &_Sql)
	{
		NContainer::TCVector<CSqliteSqlToken> Tokens;
		ch8 const *pSql = _Sql.f_GetStr();
		aint Length = _Sql.f_GetLen();
		aint iChar = 0;

		auto fLowerAscii = [](NStr::CStr &&_Text)
			{
				ch8 *pText = _Text.f_GetStrUniqueWritable();
				for (aint iText = 0; iText < _Text.f_GetLen(); ++iText)
				{
					if (pText[iText] >= 'A' && pText[iText] <= 'Z')
						pText[iText] = ch8(pText[iText] - 'A' + 'a');
				}

				return fg_Move(_Text);
			}
		;

		while (iChar < Length)
		{
			ch8 Char = pSql[iChar];
			if (Char == ' ' || Char == '\t' || Char == '\n' || Char == '\r' || Char == '\f' || Char == '\v')
			{
				++iChar;
				continue;
			}

			if (Char == '-' && iChar + 1 < Length && pSql[iChar + 1] == '-')
			{
				while (iChar < Length && pSql[iChar] != '\n')
					++iChar;

				continue;
			}

			if (Char == '/' && iChar + 1 < Length && pSql[iChar + 1] == '*')
			{
				iChar += 2;
				while (iChar < Length && !(pSql[iChar] == '*' && iChar + 1 < Length && pSql[iChar + 1] == '/'))
					++iChar;

				iChar = fg_Min(iChar + 2, Length);
				continue;
			}

			if (Char == '\'' || Char == '"' || Char == '`' || Char == '[')
			{
				ch8 Close = Char == '[' ? ']' : Char;
				aint iStart = iChar++;
				NStr::CStr Text;
				while (iChar < Length)
				{
					if (pSql[iChar] == Close)
					{
						if (Close != ']' && iChar + 1 < Length && pSql[iChar + 1] == Close)
						{
							Text += NStr::CStr(pSql + iChar, 1);
							iChar += 2;
							continue;
						}

						++iChar;
						break;
					}

					Text += NStr::CStr(pSql + iChar, 1);
					++iChar;
				}

				if (Char == '\'')
				{
					Tokens.f_InsertLast
						(
							CSqliteSqlToken{.m_Text = NStr::CStr(pSql + iStart, iChar - iStart), .m_iStart = iStart, .m_iEnd = iChar, .m_Kind = CSqliteSqlToken::EKind::mc_String}
						)
					;
				}
				else
					Tokens.f_InsertLast(CSqliteSqlToken{.m_Text = fLowerAscii(fg_Move(Text)), .m_iStart = iStart, .m_iEnd = iChar, .m_Kind = CSqliteSqlToken::EKind::mc_QuotedIdentifier});

				continue;
			}

			auto fIsWordChar = [](ch8 _Char)
				{
					return (_Char >= 'a' && _Char <= 'z') || (_Char >= 'A' && _Char <= 'Z') || (_Char >= '0' && _Char <= '9') || _Char == '_' || _Char == '$' || uint8(_Char) >= 0x80;
				}
			;

			if (fIsWordChar(Char))
			{
				aint iStart = iChar;
				while (iChar < Length && fIsWordChar(pSql[iChar]))
					++iChar;

				Tokens.f_InsertLast
					(
						CSqliteSqlToken{.m_Text = fLowerAscii(NStr::CStr(pSql + iStart, iChar - iStart)), .m_iStart = iStart, .m_iEnd = iChar, .m_Kind = CSqliteSqlToken::EKind::mc_Word}
					)
				;
				continue;
			}

			Tokens.f_InsertLast(CSqliteSqlToken{.m_Text = NStr::CStr(pSql + iChar, 1), .m_iStart = iChar, .m_iEnd = iChar + 1, .m_Kind = CSqliteSqlToken::EKind::mc_Symbol});
			++iChar;
		}

		return Tokens;
	}

	NStr::CStr fg_SqliteLowerAscii(NStr::CStr const &_Name)
	{
		NStr::CStr Name = _Name;
		ch8 *pName = Name.f_GetStrUniqueWritable();
		for (aint iChar = 0; iChar < Name.f_GetLen(); ++iChar)
		{
			if (pName[iChar] >= 'A' && pName[iChar] <= 'Z')
				pName[iChar] = ch8(pName[iChar] - 'A' + 'a');
		}

		return Name;
	}

	// SQLite reads a single-quoted string where only a name can stand, such as at the start of a column definition, as that name.
	NStr::CStr fg_SqliteDefinitionName(CSqliteSqlToken const &_Token)
	{
		if (_Token.m_Kind != CSqliteSqlToken::EKind::mc_String || _Token.m_Text.f_GetLen() < 2)
			return _Token.m_Text;

		return fg_SqliteLowerAscii(_Token.m_Text.f_Extract(1, _Token.m_Text.f_GetLen() - 2).f_Replace("''", "'"));
	}

	// Encode token boundaries so a quoted name cannot match several tokens. Quoting can change the meaning of keywords and Boolean literals.
	NStr::CStr fg_SqliteEncodeToken(CSqliteSqlToken const &_Token)
	{
		using namespace NStr;

		ch8 Kind = 'p';
		if (_Token.m_Kind == CSqliteSqlToken::EKind::mc_Word)
			Kind = 'w';
		else if (_Token.m_Kind == CSqliteSqlToken::EKind::mc_String)
			Kind = 's';
		else if (_Token.m_Kind == CSqliteSqlToken::EKind::mc_QuotedIdentifier)
		{
			bool bPlainName = !_Token.m_Text.f_IsEmpty() && !(_Token.m_Text[0] >= '0' && _Token.m_Text[0] <= '9');
			for (aint iChar = 0; iChar < _Token.m_Text.f_GetLen() && bPlainName; ++iChar)
			{
				ch8 Char = _Token.m_Text[iChar];
				bPlainName = (Char >= 'a' && Char <= 'z') || (Char >= '0' && Char <= '9') || Char == '_' || Char == '$' || uint8(Char) >= 0x80;
			}

			if (bPlainName && (sqlite3_keyword_check(_Token.m_Text.f_GetStr(), int(_Token.m_Text.f_GetLen())) != 0 || _Token.m_Text == "true" || _Token.m_Text == "false"))
				bPlainName = false;

			Kind = bPlainName ? 'w' : 'q';
		}

		return "{}{}:{};"_f << Kind << _Token.m_Text.f_GetLen() << _Token.m_Text;
	}

	CSqliteEncodedExpression fg_SqliteEncodeParenthesizedExpression(NStr::CStr const &_Sql, NContainer::TCVector<CSqliteSqlToken> const &_Tokens, umint _iOpen)
	{
		CSqliteEncodedExpression Encoded;
		umint Depth = 0;
		umint iExpression = _iOpen;
		aint iSqlStart = -1;
		aint iSqlEnd = -1;
		for (; iExpression < _Tokens.f_GetLen(); ++iExpression)
		{
			auto const &Token = _Tokens[iExpression];
			if (Token.m_Kind == CSqliteSqlToken::EKind::mc_Symbol && Token.m_Text == "(")
			{
				if (Depth++ == 0)
					continue;
			}
			else if (Token.m_Kind == CSqliteSqlToken::EKind::mc_Symbol && Token.m_Text == ")")
			{
				if (--Depth == 0)
					break;
			}

			Encoded.m_Expression += fg_SqliteEncodeToken(Token);

			if (iSqlStart < 0)
				iSqlStart = Token.m_iStart;
			iSqlEnd = Token.m_iEnd;
		}

		if (iSqlStart >= 0)
			Encoded.m_Sql = NStr::CStr(_Sql.f_GetStr() + iSqlStart, iSqlEnd - iSqlStart);

		Encoded.m_iEnd = iExpression;
		return Encoded;
	}

	// Compare defaults without enclosing parentheses. Preserve case when SQLite treats a name as a string, as it can after DEFAULT.
	NStr::CStr fg_SqliteEncodeDefault(NStr::CStr const &_Sql, NContainer::TCVector<CSqliteSqlToken> const &_Tokens, umint _iStart, umint _iEnd)
	{
		umint iStart = _iStart;
		umint iEnd = _iEnd;
		while
		(
			iEnd - iStart >= 2
			&& _Tokens[iStart].m_Kind == CSqliteSqlToken::EKind::mc_Symbol
			&& _Tokens[iStart].m_Text == "("
			&& fg_SqliteEncodeParenthesizedExpression(_Sql, _Tokens, iStart).m_iEnd == iEnd - 1
		)
		{
			++iStart;
			--iEnd;
		}

		auto fStringToken = [](CSqliteSqlToken const &_Token, NStr::CStr const &_Value)
			{
				return CSqliteSqlToken
					{
						.m_Text = "'" + _Value.f_Replace("'", "''") + "'"
						, .m_iStart = _Token.m_iStart
						, .m_iEnd = _Token.m_iEnd
						, .m_Kind = CSqliteSqlToken::EKind::mc_String
					}
				;
			}
		;

		NStr::CStr Encoded;
		for (umint iToken = iStart; iToken < iEnd; ++iToken)
		{
			auto const &Token = _Tokens[iToken];
			NStr::CStr Spelling(_Sql.f_GetStr() + Token.m_iStart, Token.m_iEnd - Token.m_iStart);
			if (Token.m_Kind == CSqliteSqlToken::EKind::mc_QuotedIdentifier && Spelling.f_GetLen() >= 2)
			{
				ch8 Close = Spelling[0] == '[' ? ']' : Spelling[0];
				NStr::CStr Value = Spelling.f_Extract(1, Spelling.f_GetLen() - 2);
				if (Close != ']')
					Value = Value.f_Replace(NStr::CStr(&Close, 1) + NStr::CStr(&Close, 1), NStr::CStr(&Close, 1));

				Encoded += fg_SqliteEncodeToken(fStringToken(Token, Value));
				continue;
			}

			bool bLoneName
				= iEnd - iStart == 1
				&& Token.m_Kind == CSqliteSqlToken::EKind::mc_Word
				&& !(Token.m_Text[0] >= '0' && Token.m_Text[0] <= '9')
				&& Token.m_Text != "null"
				&& Token.m_Text != "true"
				&& Token.m_Text != "false"
				&& Token.m_Text != "current_time"
				&& Token.m_Text != "current_date"
				&& Token.m_Text != "current_timestamp"
			;
			if (bLoneName)
			{
				Encoded += fg_SqliteEncodeToken(fStringToken(Token, Spelling));
				continue;
			}

			Encoded += fg_SqliteEncodeToken(Token);
		}

		return Encoded;
	}

	// Returns the column definitions and table constraints between the first parentheses of _Sql, a CREATE TABLE statement or a parenthesized list.
	NContainer::TCVector<CSqliteTableItem> fg_SqliteTableItems(NStr::CStr const &_Sql)
	{
		auto Tokens = fg_SqliteNormalizedTokens(_Sql);
		NContainer::TCVector<CSqliteTableItem> Items;
		CSqliteTableItem Item;
		aint iItemStart = -1;
		aint iItemEnd = -1;

		auto fFinishItem = [&]
			{
				if (iItemStart >= 0)
				{
					Item.m_Sql = NStr::CStr(_Sql.f_GetStr() + iItemStart, iItemEnd - iItemStart);
					Items.f_InsertLast(fg_Move(Item));
				}

				Item = {};
				iItemStart = -1;
			}
		;

		umint Depth = 0;
		for (umint iToken = 0; iToken < Tokens.f_GetLen(); ++iToken)
		{
			auto const &Token = Tokens[iToken];
			bool bSymbol = Token.m_Kind == CSqliteSqlToken::EKind::mc_Symbol;
			if (bSymbol && Token.m_Text == "(")
			{
				if (Depth++ == 0)
					continue;
			}
			else if (bSymbol && Token.m_Text == ")" && Depth > 0)
			{
				if (--Depth == 0)
				{
					fFinishItem();
					break;
				}
			}
			else if (bSymbol && Token.m_Text == "," && Depth == 1)
			{
				fFinishItem();
				continue;
			}

			if (Depth == 0)
				continue;

			if (iItemStart < 0)
			{
				iItemStart = Token.m_iStart;

				// A column named like the keyword that starts a table constraint must be quoted.
				bool bTableConstraint
					= Token.m_Kind == CSqliteSqlToken::EKind::mc_Word
					&& (Token.m_Text == "constraint" || Token.m_Text == "primary" || Token.m_Text == "unique" || Token.m_Text == "check" || Token.m_Text == "foreign")
				;
				if (!bTableConstraint)
					Item.m_Column = Token.m_Text;
			}
			else if (Depth == 1 && !Item.m_Column.f_IsEmpty() && Token.m_Kind == CSqliteSqlToken::EKind::mc_Word && Token.m_Text == "default" && iToken + 1 < Tokens.f_GetLen())
			{
				// The default is a parenthesized expression, or a literal that can span tokens without spaces between them, as -1.5 and x'00' do.
				umint iDefaultStart = iToken + 1;
				umint iDefaultEnd = iDefaultStart + 1;
				if (Tokens[iDefaultStart].m_Kind == CSqliteSqlToken::EKind::mc_Symbol && Tokens[iDefaultStart].m_Text == "(")
					iDefaultEnd = fg_SqliteEncodeParenthesizedExpression(_Sql, Tokens, iDefaultStart).m_iEnd + 1;
				else
				{
					while
					(
						iDefaultEnd < Tokens.f_GetLen()
						&& Tokens[iDefaultEnd].m_iStart == Tokens[iDefaultEnd - 1].m_iEnd
						&& !
						(
							Tokens[iDefaultEnd].m_Kind == CSqliteSqlToken::EKind::mc_Symbol
							&& (Tokens[iDefaultEnd].m_Text == "(" || Tokens[iDefaultEnd].m_Text == ")" || Tokens[iDefaultEnd].m_Text == ",")
						)
					)
					{
						++iDefaultEnd;
					}
				}

				if (iDefaultEnd <= Tokens.f_GetLen())
				{
					Item.m_Encoded += fg_SqliteEncodeToken(Token);
					Item.m_Encoded += fg_SqliteEncodeDefault(_Sql, Tokens, iDefaultStart, iDefaultEnd);
					iItemEnd = Tokens[iDefaultEnd - 1].m_iEnd;
					iToken = iDefaultEnd - 1;
					continue;
				}
			}

			Item.m_Encoded += fg_SqliteEncodeToken(Token);
			iItemEnd = Token.m_iEnd;
		}

		return Items;
	}

	// Returns both column and table CHECK constraints, with expressions encoded for comparison.
	NContainer::TCVector<CSqliteCheckConstraint> fg_SqliteTableChecks(NStr::CStr const &_CreateTableSql)
	{
		auto Tokens = fg_SqliteNormalizedTokens(_CreateTableSql);
		NContainer::TCVector<CSqliteCheckConstraint> Checks;
		for (umint iToken = 0; iToken + 1 < Tokens.f_GetLen(); ++iToken)
		{
			if (Tokens[iToken].m_Kind != CSqliteSqlToken::EKind::mc_Word || Tokens[iToken].m_Text != "check")
				continue;

			if (Tokens[iToken + 1].m_Kind != CSqliteSqlToken::EKind::mc_Symbol || Tokens[iToken + 1].m_Text != "(")
				continue;

			CSqliteCheckConstraint Check;
			if (iToken >= 2 && Tokens[iToken - 2].m_Kind == CSqliteSqlToken::EKind::mc_Word && Tokens[iToken - 2].m_Text == "constraint")
				Check.m_Name = Tokens[iToken - 1].m_Text;

			auto Encoded = fg_SqliteEncodeParenthesizedExpression(_CreateTableSql, Tokens, iToken + 1);
			Check.m_Expression = fg_Move(Encoded.m_Expression);
			Check.m_Sql = fg_Move(Encoded.m_Sql);

			Checks.f_InsertLast(fg_Move(Check));
			iToken = Encoded.m_iEnd;
		}

		return Checks;
	}

	// Only a top-level AS introduces a generated expression here. A CAST can contain AS inside its parentheses.
	NContainer::TCVector<CSqliteGeneratedExpression> fg_SqliteGeneratedExpressions(NStr::CStr const &_CreateTableSql)
	{
		auto Tokens = fg_SqliteNormalizedTokens(_CreateTableSql);
		NContainer::TCVector<CSqliteGeneratedExpression> Expressions;
		umint Depth = 0;
		umint iDefinitionStart = 0;
		for (umint iToken = 0; iToken < Tokens.f_GetLen(); ++iToken)
		{
			auto const &Token = Tokens[iToken];
			bool bSymbol = Token.m_Kind == CSqliteSqlToken::EKind::mc_Symbol;
			if (bSymbol && Token.m_Text == "(")
			{
				if (++Depth == 1)
					iDefinitionStart = iToken + 1;

				continue;
			}

			if (bSymbol && Token.m_Text == ")")
			{
				if (Depth > 0)
					--Depth;

				continue;
			}

			if (Depth != 1)
				continue;

			if (bSymbol && Token.m_Text == ",")
			{
				iDefinitionStart = iToken + 1;
				continue;
			}

			bool bGenerated
				= Token.m_Kind == CSqliteSqlToken::EKind::mc_Word
				&& Token.m_Text == "as"
				&& iDefinitionStart < iToken
				&& iToken + 1 < Tokens.f_GetLen()
				&& Tokens[iToken + 1].m_Kind == CSqliteSqlToken::EKind::mc_Symbol
				&& Tokens[iToken + 1].m_Text == "("
			;
			if (!bGenerated)
				continue;

			auto Encoded = fg_SqliteEncodeParenthesizedExpression(_CreateTableSql, Tokens, iToken + 1);
			umint iEnd = Encoded.m_iEnd;
			Expressions.f_InsertLast(CSqliteGeneratedExpression{.m_Column = fg_SqliteDefinitionName(Tokens[iDefinitionStart]), .m_Expression = fg_Move(Encoded)});
			iToken = iEnd;
		}

		return Expressions;
	}

	// Read deferred foreign key clauses from the SQL because pragma_foreign_key_list omits deferral.
	NContainer::TCVector<NStr::CStr> fg_SqliteDeferredForeignKeys(NStr::CStr const &_CreateTableSql)
	{
		auto Tokens = fg_SqliteNormalizedTokens(_CreateTableSql);
		auto fIsWord = [&](umint _iToken, ch8 const *_pWord)
			{
				return _iToken < Tokens.f_GetLen() && Tokens[_iToken].m_Kind == CSqliteSqlToken::EKind::mc_Word && Tokens[_iToken].m_Text == _pWord;
			}
		;

		NContainer::TCVector<NStr::CStr> DeferredForeignKeys;
		aint iReferencesStart = -1;
		umint Depth = 0;
		for (umint iToken = 0; iToken < Tokens.f_GetLen(); ++iToken)
		{
			auto const &Token = Tokens[iToken];
			if (Token.m_Kind == CSqliteSqlToken::EKind::mc_Symbol && Token.m_Text == "(")
				++Depth;
			else if (Token.m_Kind == CSqliteSqlToken::EKind::mc_Symbol && Token.m_Text == ")" && Depth > 0)
				--Depth;

			if (Depth != 1)
				continue;

			if (fIsWord(iToken, "references"))
				iReferencesStart = Token.m_iStart;
			else if (iReferencesStart >= 0 && fIsWord(iToken, "deferrable") && fIsWord(iToken + 1, "initially") && fIsWord(iToken + 2, "deferred") && !fIsWord(iToken - 1, "not"))
			{
				DeferredForeignKeys.f_InsertLast(NStr::CStr(_CreateTableSql.f_GetStr() + iReferencesStart, Tokens[iToken + 2].m_iEnd - iReferencesStart));
				iToken += 2;
			}
		}

		return DeferredForeignKeys;
	}

	// No pragma reports AUTOINCREMENT. An identifier with that name must be quoted, so an unquoted occurrence identifies the keyword.
	bool fg_SqliteHasAutoIncrement(NStr::CStr const &_CreateTableSql)
	{
		for (auto const &Token : fg_SqliteNormalizedTokens(_CreateTableSql))
		{
			if (Token.m_Kind == CSqliteSqlToken::EKind::mc_Word && Token.m_Text == "autoincrement")
				return true;
		}

		return false;
	}

	// Read conflict rules from the SQL because pragmas omit them. ABORT is the default.
	NContainer::TCVector<NStr::CStr> fg_SqliteConflictClauses(NStr::CStr const &_CreateTableSql)
	{
		auto Tokens = fg_SqliteNormalizedTokens(_CreateTableSql);
		auto fIsWord = [&](umint _iToken, ch8 const *_pWord)
			{
				return _iToken < Tokens.f_GetLen() && Tokens[_iToken].m_Kind == CSqliteSqlToken::EKind::mc_Word && Tokens[_iToken].m_Text == _pWord;
			}
		;

		NContainer::TCVector<NStr::CStr> ConflictClauses;
		umint Depth = 0;
		aint iDefinitionStart = -1;
		for (umint iToken = 0; iToken < Tokens.f_GetLen(); ++iToken)
		{
			auto const &Token = Tokens[iToken];
			bool bSymbol = Token.m_Kind == CSqliteSqlToken::EKind::mc_Symbol;
			if (bSymbol && Token.m_Text == "(")
			{
				if (++Depth == 1)
					iDefinitionStart = -1;

				continue;
			}

			if (bSymbol && Token.m_Text == ")")
			{
				if (Depth > 0)
					--Depth;

				continue;
			}

			if (Depth != 1)
				continue;

			if (bSymbol && Token.m_Text == ",")
			{
				iDefinitionStart = -1;
				continue;
			}

			if (iDefinitionStart < 0)
				iDefinitionStart = Token.m_iStart;

			if (fIsWord(iToken, "on") && fIsWord(iToken + 1, "conflict") && iToken + 2 < Tokens.f_GetLen())
			{
				if (!fIsWord(iToken + 2, "abort"))
					ConflictClauses.f_InsertLast(NStr::CStr(_CreateTableSql.f_GetStr() + iDefinitionStart, Tokens[iToken + 2].m_iEnd - iDefinitionStart));

				iToken += 2;
			}
		}

		return ConflictClauses;
	}

	// Returns the columns whose definitions declare a collation. No pragma reports the collation of a column.
	NContainer::TCVector<CSqliteKeyColumn> fg_SqliteColumnCollations(NStr::CStr const &_CreateTableSql)
	{
		auto Tokens = fg_SqliteNormalizedTokens(_CreateTableSql);

		NContainer::TCVector<CSqliteKeyColumn> Collations;
		umint Depth = 0;
		bool bDefinitionStart = false;
		bool bColumn = false;
		NStr::CStr Column;
		for (umint iToken = 0; iToken < Tokens.f_GetLen(); ++iToken)
		{
			auto const &Token = Tokens[iToken];
			bool bSymbol = Token.m_Kind == CSqliteSqlToken::EKind::mc_Symbol;
			if (bSymbol && Token.m_Text == "(")
			{
				if (++Depth == 1)
					bDefinitionStart = true;

				continue;
			}

			if (bSymbol && Token.m_Text == ")")
			{
				if (Depth > 0)
					--Depth;

				continue;
			}

			if (Depth != 1)
				continue;

			if (bSymbol && Token.m_Text == ",")
			{
				bDefinitionStart = true;
				continue;
			}

			if (bDefinitionStart)
			{
				bDefinitionStart = false;
				bool bTableConstraint
					= Token.m_Kind == CSqliteSqlToken::EKind::mc_Word
					&& (Token.m_Text == "constraint" || Token.m_Text == "primary" || Token.m_Text == "unique" || Token.m_Text == "check" || Token.m_Text == "foreign")
				;
				bColumn = !bTableConstraint;
				Column = fg_SqliteDefinitionName(Token);
				continue;
			}

			if (bColumn && Token.m_Kind == CSqliteSqlToken::EKind::mc_Word && Token.m_Text == "collate" && iToken + 1 < Tokens.f_GetLen())
			{
				auto const &NameToken = Tokens[++iToken];
				NStr::CStr CollationSql(_CreateTableSql.f_GetStr() + NameToken.m_iStart, NameToken.m_iEnd - NameToken.m_iStart);
				Collations.f_InsertLast(CSqliteKeyColumn{.m_Name = Column, .m_Collation = fg_SqliteCollationName(CollationSql)});
			}
		}

		return Collations;
	}

	NStr::CStr fg_SqliteColumnCollation(NContainer::TCVector<CSqliteKeyColumn> const &_Collations, NStr::CStr const &_Column)
	{
		NStr::CStr Collation = "BINARY";
		for (auto const &ColumnCollation : _Collations)
		{
			if (ColumnCollation.m_Name == _Column)
				Collation = ColumnCollation.m_Collation;
		}

		return Collation;
	}
}
