using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace CloudMigrationBridges.Azure.Cosmos;

internal static class CosmosSqlEngine
{
    private static readonly object Undef = new();

    private static readonly HashSet<string> CosmosReservedKeywords = new(StringComparer.OrdinalIgnoreCase)
    {
        "AND", "AS", "ASC", "BETWEEN", "BY", "DESC", "DISTINCT", "EXISTS",
        "FALSE", "FROM", "GROUP", "IN", "JOIN", "LIKE", "LIMIT", "NOT", "NULL",
        "OFFSET", "OR", "ORDER", "SELECT", "TOP", "TRUE", "UDF", "UNDEFINED",
        "VALUE", "WHERE",
    };

    private static readonly HashSet<string> SupportedFuncs = new(StringComparer.Ordinal)
    {
        "IS_DEFINED",
        "IS_NULL",
        "IS_BOOL",
        "IS_NUMBER",
        "IS_STRING",
        "IS_ARRAY",
        "IS_OBJECT",
        "ARRAY_CONTAINS",
        "ARRAY_LENGTH",
        "STARTSWITH",
        "ENDSWITH",
        "CONTAINS",
        "STRINGEQUALS",
        "LOWER",
        "UPPER",
        "TRIM",
        "LENGTH",
    };

    private enum TokKind { Eof, Id, Str, Num, Param, Op, LParen, RParen, LBracket, RBracket, Comma, Dot, Star }

    private sealed record Token(TokKind Kind, string Lit);

    private abstract record Expr;
    private sealed record LitExpr(object? Val) : Expr;
    private sealed record ParamExpr(string Name) : Expr;
    private sealed record IdentExpr(string Name) : Expr;
    private sealed record MemberExpr(Expr Obj, string Field) : Expr;
    private sealed record IndexExpr(Expr Obj, Expr Idx) : Expr;
    private sealed record UnaryExpr(string Op, Expr Inner) : Expr;
    private sealed record BinExpr(string Op, Expr Left, Expr Right) : Expr;
    private sealed record InExpr(Expr Left, List<Expr> List, bool Not) : Expr;
    private sealed record BetweenExpr(Expr Target, Expr Low, Expr High, bool Not) : Expr;
    private sealed record CallExpr(string Name, List<Expr> Args) : Expr;

    private sealed record ProjItem(Expr Expr, string Alias);
    private sealed record JoinClause(string Alias, Expr Path);
    private sealed record OrderByClause(Expr Expr, bool Desc);

    private static List<Token> Tokenize(string sql)
    {
        if (sql is null) throw new CosmosBadRequestException("SQL query cannot be null");
        var outList = new List<Token>();
        int i = 0, n = sql.Length;
        while (i < n)
        {
            char c = sql[i];
            if (char.IsWhiteSpace(c)) { i++; continue; }
            if (c == '-' && i + 1 < n && sql[i + 1] == '-')
            {
                while (i < n && sql[i] != '\n') i++;
                continue;
            }
            if (i + 1 < n)
            {
                string two = sql.Substring(i, 2);
                if (two is "!=" or "<>" or "<=" or ">=" or "||" or "??")
                {
                    outList.Add(new Token(TokKind.Op, two));
                    i += 2;
                    continue;
                }
            }
            switch (c)
            {
                case '(': outList.Add(new Token(TokKind.LParen, "(")); i++; continue;
                case ')': outList.Add(new Token(TokKind.RParen, ")")); i++; continue;
                case '[': outList.Add(new Token(TokKind.LBracket, "[")); i++; continue;
                case ']': outList.Add(new Token(TokKind.RBracket, "]")); i++; continue;
                case ',': outList.Add(new Token(TokKind.Comma, ",")); i++; continue;
                case '.': outList.Add(new Token(TokKind.Dot, ".")); i++; continue;
                case '*': outList.Add(new Token(TokKind.Star, "*")); i++; continue;
                case '+':
                case '-':
                case '/':
                case '%':
                case '=':
                case '<':
                case '>':
                    outList.Add(new Token(TokKind.Op, c.ToString()));
                    i++;
                    continue;
            }
            if (c is '\'' or '"')
            {
                char q = c;
                i++;
                var sb = new StringBuilder();
                bool closed = false;
                while (i < n)
                {
                    char ch = sql[i];
                    if (ch == '\\' && i + 1 < n)
                    {
                        char nxt = sql[i + 1];
                        sb.Append(nxt switch { 'n' => '\n', 't' => '\t', 'r' => '\r', _ => nxt });
                        i += 2;
                        continue;
                    }
                    if (ch == q)
                    {
                        i++;
                        closed = true;
                        break;
                    }
                    sb.Append(ch);
                    i++;
                }
                if (!closed) throw new CosmosBadRequestException("Unterminated string literal in SQL query");
                outList.Add(new Token(TokKind.Str, sb.ToString()));
                continue;
            }
            if (c == '@')
            {
                int start = i;
                i++;
                while (i < n && IsIdentChar(sql[i])) i++;
                if (i == start + 1) throw new CosmosBadRequestException("Invalid parameter '@'");
                outList.Add(new Token(TokKind.Param, sql[start..i]));
                continue;
            }
            if (c is >= '0' and <= '9')
            {
                int start = i;
                while (i < n && sql[i] is >= '0' and <= '9') i++;
                if (i < n && sql[i] == '.' && i + 1 < n && sql[i + 1] is >= '0' and <= '9')
                {
                    i++;
                    while (i < n && sql[i] is >= '0' and <= '9') i++;
                }
                if (i < n && sql[i] is 'e' or 'E')
                {
                    i++;
                    if (i < n && sql[i] is '+' or '-') i++;
                    if (i >= n || sql[i] is < '0' or > '9')
                        throw new CosmosBadRequestException("Malformed scientific number in SQL");
                    while (i < n && sql[i] is >= '0' and <= '9') i++;
                }
                outList.Add(new Token(TokKind.Num, sql[start..i]));
                continue;
            }
            if (IsIdentStart(c))
            {
                int start = i;
                i++;
                while (i < n && IsIdentChar(sql[i])) i++;
                outList.Add(new Token(TokKind.Id, sql[start..i]));
                continue;
            }
            throw new CosmosBadRequestException($"Unexpected character '{c}' in SQL query");
        }
        outList.Add(new Token(TokKind.Eof, ""));
        return outList;
    }

    private static bool IsIdentStart(char c) => c is (>= 'a' and <= 'z') or (>= 'A' and <= 'Z') or '_' or '$';
    private static bool IsIdentChar(char c) => IsIdentStart(c) || c is >= '0' and <= '9';

    private sealed class Parser(List<Token> toks)
    {
        private int _pos;

        public Token Peek() => _pos < toks.Count ? toks[_pos] : new Token(TokKind.Eof, "");

        public Token Next()
        {
            var t = Peek();
            if (_pos < toks.Count - 1) _pos++;
            return t;
        }

        public bool PeekKw(string kw)
        {
            var t = Peek();
            return t.Kind == TokKind.Id && string.Equals(t.Lit, kw, StringComparison.OrdinalIgnoreCase);
        }

        public bool MatchKw(string kw)
        {
            if (PeekKw(kw)) { _pos++; return true; }
            return false;
        }

        public Expr ParseExpr() => ParseOr();

        private Expr ParseOr()
        {
            var left = ParseAnd();
            while (MatchKw("OR")) left = new BinExpr("OR", left, ParseAnd());
            return left;
        }

        private Expr ParseAnd()
        {
            var left = ParseNot();
            while (MatchKw("AND")) left = new BinExpr("AND", left, ParseNot());
            return left;
        }

        private Expr ParseNot() => MatchKw("NOT") ? new UnaryExpr("NOT", ParseNot()) : ParseCmp();

        private Expr ParseCmp()
        {
            var left = ParseAdd();
            while (true)
            {
                if (PeekKw("NOT") && _pos + 1 < toks.Count)
                {
                    var nxt = toks[_pos + 1];
                    if (nxt.Kind == TokKind.Id && (nxt.Lit.Equals("IN", StringComparison.OrdinalIgnoreCase)
                        || nxt.Lit.Equals("BETWEEN", StringComparison.OrdinalIgnoreCase)
                        || nxt.Lit.Equals("LIKE", StringComparison.OrdinalIgnoreCase)))
                    {
                        Next();
                        if (MatchKw("IN")) { left = new InExpr(left, ParseInList(), true); continue; }
                        if (MatchKw("BETWEEN"))
                        {
                            var lo = ParseAdd();
                            if (!MatchKw("AND")) throw new CosmosBadRequestException("Expected AND in BETWEEN");
                            var hi = ParseAdd();
                            left = new BetweenExpr(left, lo, hi, true);
                            continue;
                        }
                        if (MatchKw("LIKE")) { left = new UnaryExpr("NOT", new BinExpr("LIKE", left, ParseAdd())); continue; }
                    }
                }
                if (MatchKw("IN")) { left = new InExpr(left, ParseInList(), false); continue; }
                if (MatchKw("BETWEEN"))
                {
                    var lo = ParseAdd();
                    if (!MatchKw("AND")) throw new CosmosBadRequestException("Expected AND in BETWEEN");
                    var hi = ParseAdd();
                    left = new BetweenExpr(left, lo, hi, false);
                    continue;
                }
                if (MatchKw("LIKE")) { left = new BinExpr("LIKE", left, ParseAdd()); continue; }

                var t = Peek();
                if (t.Kind == TokKind.Op && t.Lit is "=" or "!=" or "<>" or "<" or "<=" or ">" or ">=")
                {
                    Next();
                    string op = t.Lit == "<>" ? "!=" : t.Lit;
                    left = new BinExpr(op, left, ParseAdd());
                    continue;
                }
                break;
            }
            return left;
        }

        private List<Expr> ParseInList()
        {
            if (Next().Kind != TokKind.LParen) throw new CosmosBadRequestException("Expected '(' after IN");
            var list = new List<Expr>();
            if (Peek().Kind == TokKind.RParen) { Next(); return list; }
            while (true)
            {
                list.Add(ParseExpr());
                if (Peek().Kind == TokKind.Comma) { Next(); continue; }
                break;
            }
            if (Next().Kind != TokKind.RParen) throw new CosmosBadRequestException("Expected ')' after IN list");
            return list;
        }

        private Expr ParseAdd()
        {
            var left = ParseMul();
            while (Peek().Kind == TokKind.Op && Peek().Lit is "+" or "-" or "||" or "??")
            {
                left = new BinExpr(Next().Lit, left, ParseMul());
            }
            return left;
        }

        private Expr ParseMul()
        {
            var left = ParseUnary();
            while (Peek().Kind == TokKind.Star || (Peek().Kind == TokKind.Op && Peek().Lit is "/" or "%"))
            {
                left = new BinExpr(Next().Lit, left, ParseUnary());
            }
            return left;
        }

        private Expr ParseUnary()
        {
            if (Peek().Kind == TokKind.Op && Peek().Lit is "-" or "+")
            {
                return new UnaryExpr(Next().Lit, ParseUnary());
            }
            return ParsePrimary();
        }

        private Expr ParsePrimary()
        {
            var t = Peek();
            Expr expr;
            switch (t.Kind)
            {
                case TokKind.LParen:
                    Next();
                    expr = ParseExpr();
                    if (Next().Kind != TokKind.RParen) throw new CosmosBadRequestException("Expected ')' in SQL expression");
                    break;
                case TokKind.Str:
                    Next();
                    expr = new LitExpr(t.Lit);
                    break;
                case TokKind.Num:
                    Next();
                    expr = new LitExpr(ParseNumericLiteral(t.Lit));
                    break;
                case TokKind.Param:
                    Next();
                    expr = new ParamExpr(t.Lit);
                    break;
                case TokKind.Id:
                {
                    Next();
                    string up = t.Lit.ToUpperInvariant();
                    if (up == "TRUE") expr = new LitExpr(true);
                    else if (up == "FALSE") expr = new LitExpr(false);
                    else if (up == "NULL") expr = new LitExpr(null);
                    else if (Peek().Kind == TokKind.LParen)
                    {
                        Next();
                        var args = new List<Expr>();
                        if (Peek().Kind != TokKind.RParen)
                        {
                            while (true)
                            {
                                args.Add(ParseExpr());
                                if (Peek().Kind == TokKind.Comma) { Next(); continue; }
                                break;
                            }
                        }
                        if (Next().Kind != TokKind.RParen) throw new CosmosBadRequestException($"Expected ')' after {t.Lit}");
                        expr = new CallExpr(up, args);
                    }
                    else
                    {
                        expr = new IdentExpr(t.Lit);
                    }
                    break;
                }
                default:
                    throw new CosmosBadRequestException($"Unexpected token '{t.Lit}' in SQL expression");
            }

            while (true)
            {
                if (Peek().Kind == TokKind.Dot)
                {
                    Next();
                    var ft = Next();
                    if (ft.Kind != TokKind.Id) throw new CosmosBadRequestException("Expected field name after '.'");
                    if (CosmosReservedKeywords.Contains(ft.Lit))
                        throw new CosmosBadRequestException($"Reserved keyword '{ft.Lit}' after '.' must be bracket-quoted");
                    expr = new MemberExpr(expr, ft.Lit);
                }
                else if (Peek().Kind == TokKind.LBracket)
                {
                    Next();
                    var idx = ParseExpr();
                    if (Next().Kind != TokKind.RBracket) throw new CosmosBadRequestException("Expected ']'");
                    expr = new IndexExpr(expr, idx);
                }
                else break;
            }
            return expr;
        }
    }

    private static void ValidateAst(Expr e)
    {
        switch (e)
        {
            case CallExpr ce:
                if (!SupportedFuncs.Contains(ce.Name))
                    throw new CosmosBadRequestException($"Unsupported Cosmos SQL function: {ce.Name}");
                foreach (var a in ce.Args) ValidateAst(a);
                break;
            case BinExpr be:
                ValidateAst(be.Left);
                ValidateAst(be.Right);
                break;
            case UnaryExpr ue:
                ValidateAst(ue.Inner);
                break;
            case MemberExpr me:
                ValidateAst(me.Obj);
                break;
            case IndexExpr ie:
                ValidateAst(ie.Obj);
                ValidateAst(ie.Idx);
                break;
            case InExpr ine:
                ValidateAst(ine.Left);
                foreach (var el in ine.List) ValidateAst(el);
                break;
            case BetweenExpr bte:
                ValidateAst(bte.Target);
                ValidateAst(bte.Low);
                ValidateAst(bte.High);
                break;
        }
    }

    public static bool EvalPredicate(string exprStr, IReadOnlyDictionary<string, object?> env, IReadOnlyDictionary<string, object?>? parameters)
    {
        var p = new Parser(Tokenize(exprStr));
        var ast = p.ParseExpr();
        if (p.Peek().Kind != TokKind.Eof)
            throw new CosmosBadRequestException($"Unexpected token '{p.Peek().Lit}' in SQL WHERE clause");
        ValidateAst(ast);
        return IsTruthy(EvalExpr(ast, env, parameters ?? new Dictionary<string, object?>()));
    }

    public static List<object?> ExecuteQuery(
        string query,
        IReadOnlyList<Dictionary<string, object?>> docs,
        IReadOnlyDictionary<string, object?>? parameters)
    {
        var pmap = parameters ?? new Dictionary<string, object?>();
        var p = new Parser(Tokenize(query));
        if (!p.MatchKw("SELECT"))
            throw new CosmosBadRequestException($"Unsupported Cosmos SQL query (expected SELECT): {query}");

        int? topN = null;
        if (p.MatchKw("TOP"))
        {
            topN = ParseNonNegativeInt(p.Next(), "TOP");
        }

        bool isValue = false;
        bool selectStar = false;
        Expr? valueExpr = null;
        var projections = new List<ProjItem>();

        if (p.MatchKw("VALUE"))
        {
            isValue = true;
            valueExpr = p.ParseExpr();
            ValidateAst(valueExpr);
        }
        else if (p.Peek().Kind == TokKind.Star)
        {
            p.Next();
            selectStar = true;
        }
        else
        {
            while (true)
            {
                var pe = p.ParseExpr();
                ValidateAst(pe);
                string alias = "";
                if (p.MatchKw("AS"))
                {
                    var ak = p.Next();
                    if (ak.Kind != TokKind.Id) throw new CosmosBadRequestException("Expected alias after AS");
                    alias = ak.Lit;
                }
                else if (p.Peek().Kind == TokKind.Id
                    && !p.PeekKw("FROM") && !p.PeekKw("WHERE") && !p.PeekKw("ORDER")
                    && !p.PeekKw("GROUP") && !p.PeekKw("OFFSET") && !p.PeekKw("JOIN"))
                {
                    alias = p.Next().Lit;
                }
                projections.Add(new ProjItem(pe, alias));
                if (p.Peek().Kind == TokKind.Comma) { p.Next(); continue; }
                break;
            }
        }

        string rootAlias = "c";
        if (p.MatchKw("FROM"))
        {
            var rt = p.Next();
            if (rt.Kind != TokKind.Id) throw new CosmosBadRequestException("Expected root alias after FROM");
            rootAlias = rt.Lit;
            if (p.Peek().Kind == TokKind.Id
                && !p.PeekKw("JOIN") && !p.PeekKw("WHERE") && !p.PeekKw("ORDER")
                && !p.PeekKw("GROUP") && !p.PeekKw("OFFSET"))
            {
                rootAlias = p.Next().Lit;
            }
        }

        var joins = new List<JoinClause>();
        while (p.MatchKw("JOIN"))
        {
            var jt = p.Next();
            if (jt.Kind != TokKind.Id || !p.MatchKw("IN"))
                throw new CosmosBadRequestException("Expected JOIN <alias> IN <path>");
            var path = p.ParseExpr();
            ValidateAst(path);
            joins.Add(new JoinClause(jt.Lit, path));
        }

        Expr? whereAst = null;
        if (p.MatchKw("WHERE"))
        {
            whereAst = p.ParseExpr();
            ValidateAst(whereAst);
        }

        var orderBy = new List<OrderByClause>();
        if (p.MatchKw("ORDER"))
        {
            if (!p.MatchKw("BY")) throw new CosmosBadRequestException("Expected BY after ORDER");
            while (true)
            {
                var oe = p.ParseExpr();
                ValidateAst(oe);
                bool desc = p.MatchKw("DESC");
                if (!desc) p.MatchKw("ASC");
                orderBy.Add(new OrderByClause(oe, desc));
                if (p.Peek().Kind == TokKind.Comma) { p.Next(); continue; }
                break;
            }
        }

        int? offsetN = null, limitN = null;
        if (p.MatchKw("OFFSET"))
        {
            offsetN = ParseNonNegativeInt(p.Next(), "OFFSET");
            if (p.MatchKw("LIMIT"))
            {
                limitN = ParseNonNegativeInt(p.Next(), "LIMIT");
            }
        }

        if (p.Peek().Kind != TokKind.Eof)
            throw new CosmosBadRequestException($"Unexpected token '{p.Peek().Lit}' in SQL query");

        var envs = new List<Dictionary<string, object?>>();
        foreach (var d in docs)
        {
            var rowEnvs = new List<Dictionary<string, object?>> { new(StringComparer.Ordinal) { [rootAlias] = d } };
            foreach (var jc in joins)
            {
                var nextEnvs = new List<Dictionary<string, object?>>();
                foreach (var cur in rowEnvs)
                {
                    if (EvalExpr(jc.Path, cur, pmap) is System.Collections.IEnumerable arr && arr is not string && arr is not IDictionary<string, object?>)
                    {
                        foreach (var el in arr)
                        {
                            var nb = new Dictionary<string, object?>(cur, StringComparer.Ordinal) { [jc.Alias] = el };
                            nextEnvs.Add(nb);
                        }
                    }
                }
                rowEnvs = nextEnvs;
            }
            envs.AddRange(rowEnvs);
        }

        var filtered = new List<Dictionary<string, object?>>();
        foreach (var env in envs)
        {
            if (whereAst is null || IsTruthy(EvalExpr(whereAst, env, pmap)))
                filtered.Add(env);
        }

        if (orderBy.Count > 0)
        {
            filtered.Sort((a, b) =>
            {
                foreach (var ob in orderBy)
                {
                    int? cmp = CompareSqlValues(EvalExpr(ob.Expr, a, pmap), EvalExpr(ob.Expr, b, pmap));
                    if (cmp is not null && cmp.Value != 0)
                        return ob.Desc ? -cmp.Value : cmp.Value;
                }
                return 0;
            });
        }

        var outList = new List<object?>();
        foreach (var env in filtered)
        {
            if (isValue && valueExpr is not null)
            {
                var v = EvalExpr(valueExpr, env, pmap);
                if (!ReferenceEquals(v, Undef)) outList.Add(CosmosCodec.DeepClone(v));
            }
            else if (selectStar)
            {
                outList.Add(CosmosCodec.DeepClone(env[rootAlias]));
            }
            else
            {
                var row = new Dictionary<string, object?>(StringComparer.Ordinal);
                for (int i = 0; i < projections.Count; i++)
                {
                    var proj = projections[i];
                    var v = EvalExpr(proj.Expr, env, pmap);
                    if (!ReferenceEquals(v, Undef))
                        row[ProjectionName(proj, i)] = CosmosCodec.DeepClone(v);
                }
                outList.Add(row);
            }
        }

        if (topN.HasValue && topN.Value < outList.Count) outList = outList.Take(topN.Value).ToList();
        if (offsetN.HasValue) outList = offsetN.Value >= outList.Count ? [] : outList.Skip(offsetN.Value).ToList();
        if (limitN.HasValue && limitN.Value < outList.Count) outList = outList.Take(limitN.Value).ToList();
        return outList;
    }

    private static object ParseNumericLiteral(string lit)
    {
        if (!lit.Contains('.') && !lit.Contains('e') && !lit.Contains('E')
            && long.TryParse(lit, NumberStyles.None, CultureInfo.InvariantCulture, out long lv))
        {
            return lv;
        }
        if (double.TryParse(lit, NumberStyles.Float, CultureInfo.InvariantCulture, out double dv) && double.IsFinite(dv))
        {
            return dv;
        }
        throw new CosmosBadRequestException($"Numeric literal out of range: '{lit}'");
    }

    private static int ParseNonNegativeInt(Token t, string clause)
    {
        if (t.Kind != TokKind.Num)
            throw new CosmosBadRequestException($"Expected non-negative integer after {clause}");
        if (IsAsciiDigits(t.Lit))
        {
            if (int.TryParse(t.Lit, NumberStyles.None, CultureInfo.InvariantCulture, out int val))
                return val;
            throw new CosmosBadRequestException($"Integer out of range after {clause}");
        }
        if (double.TryParse(t.Lit, NumberStyles.Float, CultureInfo.InvariantCulture, out double dv)
            && double.IsFinite(dv) && dv >= 0 && dv <= int.MaxValue && Math.Truncate(dv) == dv)
        {
            return (int)dv;
        }
        throw new CosmosBadRequestException($"Expected non-negative integer after {clause}");
    }

    private static bool IsAsciiDigits(string s)
    {
        if (string.IsNullOrEmpty(s)) return false;
        foreach (char c in s)
        {
            if (c is < '0' or > '9') return false;
        }
        return true;
    }

    private static string ProjectionName(ProjItem proj, int idx)
    {
        if (!string.IsNullOrEmpty(proj.Alias)) return proj.Alias;
        if (proj.Expr is MemberExpr me) return me.Field;
        if (proj.Expr is IdentExpr ie) return ie.Name;
        return $"${idx + 1}";
    }

    private static object? EvalExpr(Expr expr, IReadOnlyDictionary<string, object?> env, IReadOnlyDictionary<string, object?> paramsMap)
    {
        switch (expr)
        {
            case LitExpr le: return le.Val;
            case ParamExpr pe: return paramsMap.TryGetValue(pe.Name, out var pv) ? pv : Undef;
            case IdentExpr ie: return env.TryGetValue(ie.Name, out var iv) ? iv : Undef;
            case MemberExpr me:
            {
                var obj = EvalExpr(me.Obj, env, paramsMap);
                if (obj is IReadOnlyDictionary<string, object?> ro && ro.TryGetValue(me.Field, out var v1)) return v1;
                if (obj is IDictionary<string, object?> d && d.TryGetValue(me.Field, out var v2)) return v2;
                return Undef;
            }
            case IndexExpr ie:
            {
                var obj = EvalExpr(ie.Obj, env, paramsMap);
                var idx = EvalExpr(ie.Idx, env, paramsMap);
                if (obj is IList<object?> list && IsNumeric(idx, out double dn) && Math.Truncate(dn) == dn)
                {
                    int k = (int)dn;
                    return k >= 0 && k < list.Count ? list[k] : Undef;
                }
                if (obj is IReadOnlyDictionary<string, object?> ro && idx is string s1 && ro.TryGetValue(s1, out var v1)) return v1;
                if (obj is IDictionary<string, object?> d && idx is string s2 && d.TryGetValue(s2, out var v2)) return v2;
                return Undef;
            }
            case UnaryExpr ue:
            {
                var v = EvalExpr(ue.Inner, env, paramsMap);
                if (ue.Op == "NOT") return ReferenceEquals(v, Undef) ? Undef : !IsTruthy(v);
                if (ue.Op == "-" && IsNumeric(v, out double d)) return -d;
                return ue.Op == "+" ? v : Undef;
            }
            case BinExpr be: return EvalBin(be, env, paramsMap);
            case InExpr ine:
            {
                var lv = EvalExpr(ine.Left, env, paramsMap);
                if (ReferenceEquals(lv, Undef)) return false;
                bool matched = ine.List.Any(el => SqlValuesEqual(lv, EvalExpr(el, env, paramsMap)));
                return ine.Not ? !matched : matched;
            }
            case BetweenExpr bte:
            {
                var ev = EvalExpr(bte.Target, env, paramsMap);
                var lo = EvalExpr(bte.Low, env, paramsMap);
                var hi = EvalExpr(bte.High, env, paramsMap);
                int? c1 = CompareSqlValues(ev, lo);
                int? c2 = CompareSqlValues(ev, hi);
                if (c1 is null || c2 is null) return false;
                bool inR = c1.Value >= 0 && c2.Value <= 0;
                return bte.Not ? !inR : inR;
            }
            case CallExpr ce: return EvalCall(ce, env, paramsMap);
            default: return Undef;
        }
    }

    private static object? EvalBin(BinExpr be, IReadOnlyDictionary<string, object?> env, IReadOnlyDictionary<string, object?> paramsMap)
    {
        if (be.Op == "AND") return IsTruthy(EvalExpr(be.Left, env, paramsMap)) && IsTruthy(EvalExpr(be.Right, env, paramsMap));
        if (be.Op == "OR") return IsTruthy(EvalExpr(be.Left, env, paramsMap)) || IsTruthy(EvalExpr(be.Right, env, paramsMap));
        if (be.Op == "??")
        {
            var lv0 = EvalExpr(be.Left, env, paramsMap);
            return !ReferenceEquals(lv0, Undef) ? lv0 : EvalExpr(be.Right, env, paramsMap);
        }
        var lv = EvalExpr(be.Left, env, paramsMap);
        var rv = EvalExpr(be.Right, env, paramsMap);
        if (ReferenceEquals(lv, Undef) || ReferenceEquals(rv, Undef)) return Undef;
        switch (be.Op)
        {
            case "=": return SqlValuesEqual(lv, rv);
            case "!=": return !SqlValuesEqual(lv, rv);
            case "<":
            case "<=":
            case ">":
            case ">=":
            {
                int? c = CompareSqlValues(lv, rv);
                if (c is null) return Undef;
                return be.Op switch { "<" => c < 0, "<=" => c <= 0, ">" => c > 0, _ => c >= 0 };
            }
            case "||": return $"{lv}{rv}";
            case "LIKE": return lv is string ls && rv is string rs && MatchLike(ls, rs);
            case "+":
            case "-":
            case "*":
            case "/":
            case "%":
            {
                if (!IsNumeric(lv, out double a) || !IsNumeric(rv, out double b)) return Undef;
                return be.Op switch
                {
                    "+" => a + b,
                    "-" => a - b,
                    "*" => a * b,
                    "/" => b == 0 ? Undef : a / b,
                    "%" => b == 0 ? Undef : a % b,
                    _ => Undef,
                };
            }
            default: return Undef;
        }
    }

    private static object? EvalCall(CallExpr ce, IReadOnlyDictionary<string, object?> env, IReadOnlyDictionary<string, object?> paramsMap)
    {
        object? Arg(int idx) => idx < ce.Args.Count ? EvalExpr(ce.Args[idx], env, paramsMap) : Undef;
        switch (ce.Name)
        {
            case "IS_DEFINED": return ce.Args.Count >= 1 && !ReferenceEquals(Arg(0), Undef);
            case "IS_NULL": return ce.Args.Count >= 1 && Arg(0) is null;
            case "IS_BOOL": return Arg(0) is bool;
            case "IS_NUMBER": return IsNumeric(Arg(0), out _);
            case "IS_STRING": return Arg(0) is string;
            case "IS_ARRAY": return Arg(0) is System.Collections.IEnumerable && Arg(0) is not string && Arg(0) is not System.Collections.IDictionary;
            case "IS_OBJECT": return Arg(0) is System.Collections.IDictionary || Arg(0) is IReadOnlyDictionary<string, object?>;
            case "ARRAY_CONTAINS":
            {
                if (ce.Args.Count < 2) return false;
                var arrObj = Arg(0);
                var tgt = Arg(1);
                if (ReferenceEquals(tgt, Undef) || arrObj is not System.Collections.IEnumerable en || arrObj is string || arrObj is System.Collections.IDictionary)
                    return false;
                bool partial = ce.Args.Count >= 3 && IsTruthy(Arg(2));
                foreach (var el in en)
                {
                    if (partial && tgt is IDictionary<string, object?> tm && el is IDictionary<string, object?> em)
                    {
                        if (tm.All(kv => em.TryGetValue(kv.Key, out var ev) && SqlValuesEqual(ev, kv.Value)))
                            return true;
                    }
                    else if (SqlValuesEqual(el, tgt))
                    {
                        return true;
                    }
                }
                return false;
            }
            case "ARRAY_LENGTH":
                return Arg(0) is System.Collections.ICollection col && col is not System.Collections.IDictionary ? (long)col.Count : Undef;
            case "LENGTH":
            {
                var v = Arg(0);
                if (v is string s)
                {
                    long runeCount = 0;
                    foreach (var _ in s.EnumerateRunes()) runeCount++;
                    return runeCount;
                }
                return Undef;
            }
            case "STARTSWITH":
            case "ENDSWITH":
            case "CONTAINS":
            case "STRINGEQUALS":
            {
                if (Arg(0) is not string s1 || Arg(1) is not string s2) return false;
                bool ic = ce.Args.Count >= 3 && IsTruthy(Arg(2));
                var cmp = ic ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal;
                return ce.Name switch
                {
                    "STARTSWITH" => s1.StartsWith(s2, cmp),
                    "ENDSWITH" => s1.EndsWith(s2, cmp),
                    "CONTAINS" => s1.Contains(s2, cmp),
                    _ => string.Equals(s1, s2, cmp),
                };
            }
            case "LOWER": return Arg(0) is string sl ? sl.ToLowerInvariant() : Undef;
            case "UPPER": return Arg(0) is string su ? su.ToUpperInvariant() : Undef;
            case "TRIM": return Arg(0) is string st ? st.Trim() : Undef;
            default: return Undef;
        }
    }

    private static bool MatchLike(string s, string pattern)
    {
        var sb = new StringBuilder("^");
        foreach (char c in pattern)
        {
            if (c == '%') sb.Append(".*");
            else if (c == '_') sb.Append('.');
            else sb.Append(Regex.Escape(c.ToString()));
        }
        sb.Append('$');
        return Regex.IsMatch(s, sb.ToString());
    }

    private static bool IsNumeric(object? v, out double d)
    {
        if (v is sbyte or byte or short or ushort or int or uint or long or ulong or float or double or decimal)
        {
            d = Convert.ToDouble(v, CultureInfo.InvariantCulture);
            return true;
        }
        d = 0;
        return false;
    }

    private static bool IsTruthy(object? v)
    {
        if (ReferenceEquals(v, Undef) || v is null) return false;
        if (v is bool b) return b;
        if (IsNumeric(v, out double d)) return d != 0.0;
        if (v is string s) return s.Length > 0;
        return true;
    }

    private static bool IsSignedIntegral(object? v, out long l)
    {
        switch (v)
        {
            case sbyte sb: l = sb; return true;
            case byte b: l = b; return true;
            case short s: l = s; return true;
            case ushort us: l = us; return true;
            case int i: l = i; return true;
            case uint ui: l = ui; return true;
            case long lv: l = lv; return true;
            default: l = 0; return false;
        }
    }

    private static bool SqlValuesEqual(object? a, object? b)
    {
        if (ReferenceEquals(a, Undef) || ReferenceEquals(b, Undef)) return false;
        if (a is null && b is null) return true;
        if (a is null || b is null) return false;
        if (IsSignedIntegral(a, out long la) && IsSignedIntegral(b, out long lb))
            return la == lb;
        if (IsNumeric(a, out double da) && IsNumeric(b, out double db))
            return da.Equals(db);
        if (a is string sa && b is string sb) return string.Equals(sa, sb, StringComparison.Ordinal);
        if (a is bool ba && b is bool bb) return ba == bb;
        return JsonSerializer.Serialize(a) == JsonSerializer.Serialize(b);
    }

    private static int? CompareSqlValues(object? a, object? b)
    {
        if (ReferenceEquals(a, Undef) || ReferenceEquals(b, Undef) || a is null || b is null) return null;
        if (IsSignedIntegral(a, out long la) && IsSignedIntegral(b, out long lb))
            return la.CompareTo(lb);
        if (IsNumeric(a, out double da) && IsNumeric(b, out double db)) return da.CompareTo(db);
        if (a is string sa && b is string sb) return string.CompareOrdinal(sa, sb);
        return null;
    }
}
