using System.Globalization;
using System.Numerics;

namespace CloudMigrationBridges.Aws.DynamoDb;

internal static class DynamoDbUpdateExpression
{
    internal sealed record PathSeg(string Attr, bool IsIndex, int Index, bool IsAlias);

    internal abstract record SetExpr;
    internal sealed record SetVal(DynamoAttributeValue Value) : SetExpr;
    internal sealed record SetValAlias(string Alias) : SetExpr;
    internal sealed record SetPath(IReadOnlyList<PathSeg> Path) : SetExpr;
    internal sealed record SetArith(string Op, SetExpr Left, SetExpr Right) : SetExpr;
    internal sealed record SetIfNotExists(IReadOnlyList<PathSeg> Path, SetExpr Fallback) : SetExpr;
    internal sealed record SetListAppend(SetExpr First, SetExpr Second) : SetExpr;

    internal sealed record SetAction(IReadOnlyList<PathSeg> Path, SetExpr Expr);
    internal sealed record AddDeleteAction(IReadOnlyList<PathSeg> Path, DynamoAttributeValue Value);

    internal sealed record UpdatePlan(
        IReadOnlyList<SetAction> Sets,
        IReadOnlyList<IReadOnlyList<PathSeg>> Removes,
        IReadOnlyList<AddDeleteAction> Adds,
        IReadOnlyList<AddDeleteAction> Deletes);

    internal sealed record UpdateOutcome(
        Dictionary<string, DynamoAttributeValue> NewItem,
        HashSet<string> UpdatedTopAttrs);

    private enum TokKind
    {
        Eof,
        Ident,
        NameAlias,
        ValAlias,
        Number,
        Comma,
        Dot,
        LBracket,
        RBracket,
        LParen,
        RParen,
        Eq,
        Plus,
        Minus,
        CmpOp,
    }

    private readonly record struct Tok(TokKind Kind, string Value, int Pos);

    private static readonly HashSet<string> ReservedKeywords = new(StringComparer.OrdinalIgnoreCase)
    {
        "ABORT", "ABSOLUTE", "ACTION", "ADD", "AFTER", "AGENT", "AGGREGATE",
        "ALL", "ALLOCATE", "ALTER", "ANALYZE", "AND", "ANY", "ARCHIVE", "ARE",
        "ARRAY", "AS", "ASC", "ASCII", "ASENSITIVE", "ASSERTION", "ASYMMETRIC",
        "AT", "ATOMIC", "ATTACH", "ATTRIBUTE", "AUTH", "AUTHORIZATION", "AUTHORIZE",
        "AUTO", "AVG", "BACK", "BACKUP", "BASE", "BATCH", "BEFORE", "BEGIN",
        "BETWEEN", "BIGINT", "BINARY", "BIT", "BLOB", "BLOCK", "BOOLEAN",
        "BOTH", "BREADTH", "BUCKET", "BULK", "BY", "BYTE", "CALL", "CALLED",
        "CALLING", "CAPACITY", "CASCADE", "CASCADED", "CASE", "CAST", "CATALOG",
        "CHAR", "CHARACTER", "CHECK", "CLASS", "CLOB", "CLOSE", "CLUSTER",
        "CLUSTERED", "CLUSTERING", "CLUSTERS", "COALESCE", "COLLATE", "COLLATION",
        "COLLECTION", "COLUMN", "COLUMNS", "COMBINE", "COMMENT", "COMMIT",
        "COMPACT", "COMPILE", "COMPRESS", "CONDITION", "CONFLICT", "CONNECT",
        "CONNECTION", "CONSISTENCY", "CONSISTENT", "CONSTRAINT", "CONSTRAINTS",
        "CONSTRUCTOR", "CONSUMED", "CONTINUE", "CONVERT", "COPY", "CORRESPONDING",
        "COUNT", "COUNTER", "CREATE", "CROSS", "CUBE", "CURRENT", "CURSOR",
        "CYCLE", "DATA", "DATABASE", "DATE", "DATETIME", "DAY", "DEALLOCATE",
        "DEC", "DECIMAL", "DECLARE", "DEFAULT", "DEFERRABLE", "DEFERRED",
        "DEFINE", "DEFINED", "DEFINITION", "DELETE", "DELIMITED", "DEPTH",
        "DEREF", "DESC", "DESCRIBE", "DESCRIPTOR", "DETACH", "DETERMINISTIC",
        "DIAGNOSTICS", "DIRECTORIES", "DISABLE", "DISCONNECT", "DISTINCT", "DISTRIBUTE",
        "DO", "DOMAIN", "DOUBLE", "DROP", "DUMP", "DURATION", "DYNAMIC",
        "EACH", "ELEMENT", "ELSE", "ELSEIF", "EMPTY", "ENABLE", "END",
        "EQUAL", "EQUALS", "ERROR", "ESCAPE", "ESCAPED", "EVAL", "EVALUATE",
        "EXCEEDED", "EXCEPT", "EXCEPTION", "EXCEPTIONS", "EXCLUSIVE", "EXEC",
        "EXECUTE", "EXISTS", "EXIT", "EXPLAIN", "EXPLODE", "EXPORT", "EXPRESSION",
        "EXTENDED", "EXTERNAL", "EXTRACT", "FAIL", "FALSE", "FAMILY", "FETCH",
        "FIELDS", "FILE", "FILTER", "FILTERING", "FINAL", "FINISH", "FIRST",
        "FIXED", "FLATTERN", "FLOAT", "FOR", "FORCE", "FOREIGN", "FORMAT",
        "FORWARD", "FOUND", "FREE", "FROM", "FULL", "FUNCTION", "FUNCTIONS",
        "GENERAL", "GENERATE", "GET", "GLOB", "GLOBAL", "GO", "GOTO",
        "GRANT", "GREATER", "GROUP", "GROUPING", "HANDLER", "HASH", "HAVE",
        "HAVING", "HEAP", "HIDDEN", "HOLD", "HOUR", "IDENTIFIED", "IDENTITY",
        "IF", "IGNORE", "IMMEDIATE", "IMPORT", "IN", "INCLUDING", "INCLUSIVE",
        "INCREMENT", "INCREMENTAL", "INDEX", "INDEXED", "INDEXES", "INDICATOR",
        "INFINITE", "INITIALLY", "INLINE", "INNER", "INNTER", "INOUT", "INPUT",
        "INSENSITIVE", "INSERT", "INSTEAD", "INT", "INTEGER", "INTERSECT",
        "INTERVAL", "INTO", "INVALIDATE", "IS", "ISOLATION", "ITEM", "ITEMS",
        "ITERATE", "JOIN", "KEY", "KEYS", "LAG", "LANGUAGE", "LARGE", "LAST",
        "LATERAL", "LEAD", "LEADING", "LEAVE", "LEFT", "LENGTH", "LESS",
        "LEVEL", "LIKE", "LIMIT", "LIMITED", "LINES", "LIST", "LOAD", "LOCAL",
        "LOCALTIME", "LOCALTIMESTAMP", "LOCATION", "LOCATOR", "LOCK", "LOCKS",
        "LOG", "LOGED", "LONG", "LOOP", "LOWER", "MAP", "MATCH", "MATERIALIZED",
        "MAX", "MAXLEN", "MEMBER", "MERGE", "METHOD", "METRICS", "MIN",
        "MINUS", "MINUTE", "MISSING", "MOD", "MODE", "MODIFIES", "MODIFY",
        "MODULE", "MONTH", "MULTI", "MULTISET", "NAME", "NAMES", "NATIONAL",
        "NATURAL", "NCHAR", "NCLOB", "NEW", "NEXT", "NO", "NONE", "NOT",
        "NULL", "NULLIF", "NUMBER", "NUMERIC", "OBJECT", "OF", "OFFLINE",
        "OFFSET", "OLD", "ON", "ONLINE", "ONLY", "OPAQUE", "OPEN", "OPERATOR",
        "OPTION", "OR", "ORDER", "ORDINALITY", "OTHER", "OTHERS", "OUT",
        "OUTER", "OUTPUT", "OVER", "OVERLAPS", "OVERRIDE", "OWNER", "PAD",
        "PARALLEL", "PARAMETER", "PARAMETERS", "PARTIAL", "PARTITION", "PARTITIONED",
        "PARTITIONS", "PATH", "PERCENT", "PERCENTILE", "PERMISSION", "PERMISSIONS",
        "PIPE", "PIPELINED", "PLAN", "POOL", "POSITION", "PRECISION", "PREPARE",
        "PRESERVE", "PRIMARY", "PRIOR", "PRIVATE", "PRIVILEGES", "PROCEDURE",
        "PROCESSED", "PROJECT", "PROJECTION", "PROPERTY", "PROVISIONING", "PUBLIC",
        "PUT", "QUERY", "QUIT", "QUORUM", "RAISE", "RANDOM", "RANGE",
        "RANK", "RAW", "READ", "READS", "REAL", "REBUILD", "RECORD",
        "RECURSIVE", "REDUCE", "REF", "REFERENCE", "REFERENCES", "REFERENCING",
        "REGEXP", "REGION", "REINDEX", "RELATIVE", "RELEASE", "REMAINDER",
        "RENAME", "REPEAT", "REPLACE", "REQUEST", "RESET", "RESIGNAL", "RESOURCE",
        "RESPONSE", "RESTORE", "RESTRICT", "RESULT", "RETURN", "RETURNING",
        "RETURNS", "REVERSE", "REVOKE", "RIGHT", "ROLE", "ROLES", "ROLLBACK",
        "ROLLUP", "ROUTINE", "ROW", "ROWS", "RULE", "RULES", "SAMPLE",
        "SATISFIES", "SAVE", "SAVEPOINT", "SCAN", "SCHEMA", "SCOPE", "SCROLL",
        "SEARCH", "SECOND", "SECTION", "SEGMENT", "SEGMENTS", "SELECT", "SELF",
        "SEMI", "SENSITIVE", "SEPARATE", "SEQUENCE", "SERIALIZABLE", "SESSION",
        "SET", "SETS", "SHARD", "SHARE", "SHARED", "SHORT", "SHOW", "SIGNAL",
        "SIMILAR", "SIZE", "SKEWED", "SMALLINT", "SNAPSHOT", "SOME", "SOURCE",
        "SPACE", "SPACES", "SPARSE", "SPECIFIC", "SPECIFICTYPE", "SPLIT", "SQL",
        "SQLCODE", "SQLERROR", "SQLEXCEPTION", "SQLSTATE", "SQLWARNING", "START",
        "STATE", "STATIC", "STATUS", "STORAGE", "STORE", "STORED", "STREAM",
        "STRING", "STRUCT", "STYLE", "SUB", "SUBMULTISET", "SUBPARTITION",
        "SUBSTRING", "SUBTYPE", "SUM", "SUPER", "SYMMETRIC", "SYNONYM", "SYSTEM",
        "TABLE", "TABLESAMPLE", "TEMP", "TEMPORARY", "TERMINATED", "TEXT", "THAN",
        "THEN", "THROUGHPUT", "TIME", "TIMESTAMP", "TIMEZONE", "TINYINT", "TO",
        "TOKEN", "TOTAL", "TOUCH", "TRAILING", "TRANSACTION", "TRANSFORM",
        "TRANSLATE", "TRANSLATION", "TREAT", "TRIGGER", "TRIM", "TRUE", "TRUNCATE",
        "TTL", "TUPLE", "TYPE", "UNDER", "UNDO", "UNION", "UNIQUE", "UNIT",
        "UNKNOWN", "UNLOGGED", "UNNEST", "UNPROCESSED", "UNSIGNED", "UNTIL",
        "UPDATE", "UPPER", "URL", "USAGE", "USE", "USER", "USERS", "USING",
        "UUID", "VACUUM", "VALUE", "VALUED", "VALUES", "VARCHAR", "VARIABLE",
        "VARIANCE", "VARINT", "VARYING", "VIEW", "VIEWS", "VIRTUAL", "VOID",
        "WAIT", "WHEN", "WHENEVER", "WHERE", "WHILE", "WINDOW", "WITH",
        "WITHIN", "WITHOUT", "WORK", "WRAPPED", "WRITE", "YEAR", "ZONE",
    };

    private static bool IsIdentAlpha(char c) => (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
    private static bool IsIdentCont(char c) => IsIdentAlpha(c) || (c >= '0' && c <= '9') || c == '_';

    private static List<Tok> Tokenize(string input, bool allowConditionTokens)
    {
        var toks = new List<Tok>();
        int i = 0;
        int n = input.Length;
        while (i < n)
        {
            char c = input[i];
            if (char.IsWhiteSpace(c))
            {
                i++;
                continue;
            }
            int start = i;
            switch (c)
            {
                case ',': toks.Add(new Tok(TokKind.Comma, ",", start)); i++; break;
                case '.': toks.Add(new Tok(TokKind.Dot, ".", start)); i++; break;
                case '[': toks.Add(new Tok(TokKind.LBracket, "[", start)); i++; break;
                case ']': toks.Add(new Tok(TokKind.RBracket, "]", start)); i++; break;
                case '(': toks.Add(new Tok(TokKind.LParen, "(", start)); i++; break;
                case ')': toks.Add(new Tok(TokKind.RParen, ")", start)); i++; break;
                case '=': toks.Add(new Tok(TokKind.Eq, "=", start)); i++; break;
                case '+': toks.Add(new Tok(TokKind.Plus, "+", start)); i++; break;
                case '-': toks.Add(new Tok(TokKind.Minus, "-", start)); i++; break;
                case '<' when allowConditionTokens:
                    if (i + 1 < n && input[i + 1] == '>') { toks.Add(new Tok(TokKind.CmpOp, "<>", start)); i += 2; }
                    else if (i + 1 < n && input[i + 1] == '=') { toks.Add(new Tok(TokKind.CmpOp, "<=", start)); i += 2; }
                    else { toks.Add(new Tok(TokKind.CmpOp, "<", start)); i++; }
                    break;
                case '>' when allowConditionTokens:
                    if (i + 1 < n && input[i + 1] == '=') { toks.Add(new Tok(TokKind.CmpOp, ">=", start)); i += 2; }
                    else { toks.Add(new Tok(TokKind.CmpOp, ">", start)); i++; }
                    break;
                case '#':
                    i++;
                    while (i < n && IsIdentCont(input[i])) i++;
                    if (i == start + 1)
                    {
                        throw new ValidationException($"Invalid '#' token at position {start}");
                    }
                    toks.Add(new Tok(TokKind.NameAlias, input[start..i], start));
                    break;
                case ':':
                    i++;
                    while (i < n && IsIdentCont(input[i])) i++;
                    if (i == start + 1)
                    {
                        throw new ValidationException($"Invalid ':' token at position {start}");
                    }
                    toks.Add(new Tok(TokKind.ValAlias, input[start..i], start));
                    break;
                default:
                    if (c >= '0' && c <= '9')
                    {
                        while (i < n && input[i] >= '0' && input[i] <= '9') i++;
                        toks.Add(new Tok(TokKind.Number, input[start..i], start));
                    }
                    else if (IsIdentAlpha(c))
                    {
                        while (i < n && IsIdentCont(input[i])) i++;
                        toks.Add(new Tok(TokKind.Ident, input[start..i], start));
                    }
                    else if (c == '_')
                    {
                        throw new ValidationException($"Syntax error; token: \"_\", at position {start}");
                    }
                    else
                    {
                        throw new ValidationException($"Unexpected character '{c}' at position {start} in expression");
                    }
                    break;
            }
        }
        toks.Add(new Tok(TokKind.Eof, string.Empty, n));
        return toks;
    }

    private sealed class Parser(List<Tok> toks)
    {
        private int _pos;

        public Tok Peek() => _pos < toks.Count ? toks[_pos] : new Tok(TokKind.Eof, string.Empty, 0);
        public Tok PeekNext() => _pos + 1 < toks.Count ? toks[_pos + 1] : new Tok(TokKind.Eof, string.Empty, 0);

        public Tok Next()
        {
            var t = Peek();
            if (_pos < toks.Count) _pos++;
            return t;
        }

        public IReadOnlyList<PathSeg> ParsePathTemplate()
        {
            var t = Next();
            var segs = new List<PathSeg>();
            switch (t.Kind)
            {
                case TokKind.Ident:
                    if (ReservedKeywords.Contains(t.Value))
                    {
                        throw new ValidationException(
                            $"Invalid expression: Attribute name is a reserved keyword; reserved keyword: {t.Value}");
                    }
                    segs.Add(new PathSeg(t.Value, false, 0, false));
                    break;
                case TokKind.NameAlias:
                    segs.Add(new PathSeg(t.Value, false, 0, true));
                    break;
                default:
                    throw new ValidationException($"Expected attribute name at position {t.Pos}, got '{t.Value}'");
            }

            while (true)
            {
                var p = Peek();
                if (p.Kind == TokKind.Dot)
                {
                    Next();
                    var nt = Next();
                    switch (nt.Kind)
                    {
                        case TokKind.Ident:
                            if (ReservedKeywords.Contains(nt.Value))
                            {
                                throw new ValidationException(
                                    $"Invalid expression: Attribute name is a reserved keyword; reserved keyword: {nt.Value}");
                            }
                            segs.Add(new PathSeg(nt.Value, false, 0, false));
                            break;
                        case TokKind.NameAlias:
                            segs.Add(new PathSeg(nt.Value, false, 0, true));
                            break;
                        default:
                            throw new ValidationException($"Expected attribute name after '.' at position {nt.Pos}");
                    }
                }
                else if (p.Kind == TokKind.LBracket)
                {
                    Next();
                    var idxTok = Next();
                    if (idxTok.Kind != TokKind.Number)
                    {
                        throw new ValidationException($"Expected list index number at position {idxTok.Pos}");
                    }
                    if (!int.TryParse(idxTok.Value, NumberStyles.None, CultureInfo.InvariantCulture, out int idx) || idx < 0)
                    {
                        throw new ValidationException($"Invalid list index '{idxTok.Value}'");
                    }
                    var closeTok = Next();
                    if (closeTok.Kind != TokKind.RBracket)
                    {
                        throw new ValidationException($"Expected ']' at position {closeTok.Pos}");
                    }
                    segs.Add(new PathSeg(string.Empty, true, idx, false));
                }
                else
                {
                    return segs;
                }
            }
        }

        public SetExpr ParseSetRhs()
        {
            var left = ParseSetTerm();
            while (Peek().Kind is TokKind.Plus or TokKind.Minus)
            {
                var opTok = Next();
                var right = ParseSetTerm();
                left = new SetArith(opTok.Value, left, right);
            }
            return left;
        }

        private SetExpr ParseSetTerm()
        {
            var t = Peek();
            if (t.Kind == TokKind.ValAlias)
            {
                Next();
                return new SetValAlias(t.Value);
            }
            if (t.Kind == TokKind.Ident && PeekNext().Kind == TokKind.LParen)
            {
                string fn = t.Value.ToLowerInvariant();
                if (fn == "if_not_exists")
                {
                    Next();
                    Next();
                    var path = ParsePathTemplate();
                    if (Next().Kind != TokKind.Comma)
                    {
                        throw new ValidationException("Expected ',' in if_not_exists()");
                    }
                    var fallback = ParseSetRhs();
                    if (Next().Kind != TokKind.RParen)
                    {
                        throw new ValidationException("Expected ')' after if_not_exists()");
                    }
                    return new SetIfNotExists(path, fallback);
                }
                if (fn == "list_append")
                {
                    Next();
                    Next();
                    var first = ParseSetRhs();
                    if (Next().Kind != TokKind.Comma)
                    {
                        throw new ValidationException("Expected ',' in list_append()");
                    }
                    var second = ParseSetRhs();
                    if (Next().Kind != TokKind.RParen)
                    {
                        throw new ValidationException("Expected ')' after list_append()");
                    }
                    return new SetListAppend(first, second);
                }
                throw new ValidationException($"Invalid UpdateExpression function '{t.Value}'");
            }
            return new SetPath(ParsePathTemplate());
        }
    }

    public static UpdatePlan Parse(
        string? updateExpression,
        IReadOnlyDictionary<string, string>? names,
        IReadOnlyDictionary<string, DynamoAttributeValue>? values)
    {
        if (string.IsNullOrWhiteSpace(updateExpression))
        {
            throw new ValidationException("UpdateExpression cannot be empty");
        }

        var toks = Tokenize(updateExpression, allowConditionTokens: false);
        var p = new Parser(toks);

        var rawSets = new List<SetAction>();
        var rawRemoves = new List<IReadOnlyList<PathSeg>>();
        var rawAdds = new List<(IReadOnlyList<PathSeg> Path, string Alias)>();
        var rawDeletes = new List<(IReadOnlyList<PathSeg> Path, string Alias)>();
        var seenClauses = new HashSet<string>(StringComparer.Ordinal);

        while (p.Peek().Kind != TokKind.Eof)
        {
            var kwTok = p.Next();
            if (kwTok.Kind != TokKind.Ident)
            {
                throw new ValidationException($"Expected UPDATE clause keyword at position {kwTok.Pos}, got '{kwTok.Value}'");
            }
            string kw = kwTok.Value.ToUpperInvariant();
            if (!seenClauses.Add(kw))
            {
                throw new ValidationException($"Duplicate {kw} section in UpdateExpression");
            }
            switch (kw)
            {
                case "SET":
                    while (true)
                    {
                        var path = p.ParsePathTemplate();
                        if (p.Next().Kind != TokKind.Eq)
                        {
                            throw new ValidationException("Expected '=' in SET clause");
                        }
                        var rhs = p.ParseSetRhs();
                        rawSets.Add(new SetAction(path, rhs));
                        if (p.Peek().Kind == TokKind.Comma)
                        {
                            p.Next();
                            continue;
                        }
                        break;
                    }
                    break;
                case "REMOVE":
                    while (true)
                    {
                        rawRemoves.Add(p.ParsePathTemplate());
                        if (p.Peek().Kind == TokKind.Comma)
                        {
                            p.Next();
                            continue;
                        }
                        break;
                    }
                    break;
                case "ADD":
                    while (true)
                    {
                        var path = p.ParsePathTemplate();
                        var vt = p.Next();
                        if (vt.Kind != TokKind.ValAlias)
                        {
                            throw new ValidationException("Expected value placeholder in ADD clause");
                        }
                        rawAdds.Add((path, vt.Value));
                        if (p.Peek().Kind == TokKind.Comma)
                        {
                            p.Next();
                            continue;
                        }
                        break;
                    }
                    break;
                case "DELETE":
                    while (true)
                    {
                        var path = p.ParsePathTemplate();
                        var vt = p.Next();
                        if (vt.Kind != TokKind.ValAlias)
                        {
                            throw new ValidationException("Expected value placeholder in DELETE clause");
                        }
                        rawDeletes.Add((path, vt.Value));
                        if (p.Peek().Kind == TokKind.Comma)
                        {
                            p.Next();
                            continue;
                        }
                        break;
                    }
                    break;
                default:
                    throw new ValidationException($"Invalid UpdateExpression clause keyword '{kwTok.Value}'");
            }
        }

        var boundSets = new List<SetAction>(rawSets.Count);
        foreach (var sa in rawSets)
        {
            boundSets.Add(new SetAction(BindPath(sa.Path, names), BindSetRhs(sa.Expr, names, values)));
        }
        var boundRemoves = new List<IReadOnlyList<PathSeg>>(rawRemoves.Count);
        foreach (var rp in rawRemoves)
        {
            boundRemoves.Add(BindPath(rp, names));
        }
        var boundAdds = new List<AddDeleteAction>(rawAdds.Count);
        foreach (var (path, alias) in rawAdds)
        {
            var av = ResolveAttrValue(alias, values);
            if (av.Type is not (DynamoAttributeType.N or DynamoAttributeType.Ss or DynamoAttributeType.Ns or DynamoAttributeType.Bs))
            {
                throw new ValidationException("ADD supports only Number or Set types");
            }
            boundAdds.Add(new AddDeleteAction(BindPath(path, names), av));
        }
        var boundDeletes = new List<AddDeleteAction>(rawDeletes.Count);
        foreach (var (path, alias) in rawDeletes)
        {
            var av = ResolveAttrValue(alias, values);
            if (av.Type is not (DynamoAttributeType.Ss or DynamoAttributeType.Ns or DynamoAttributeType.Bs))
            {
                throw new ValidationException("DELETE requires Set types (SS, NS, BS)");
            }
            boundDeletes.Add(new AddDeleteAction(BindPath(path, names), av));
        }

        var plan = new UpdatePlan(boundSets, boundRemoves, boundAdds, boundDeletes);
        CheckPathOverlaps(plan);
        return plan;
    }

    public static void ValidateAliasesUsed(
        IReadOnlyDictionary<string, string>? names,
        IReadOnlyDictionary<string, DynamoAttributeValue>? values,
        params string?[] expressions)
    {
        if ((names is null || names.Count == 0) && (values is null || values.Count == 0))
        {
            return;
        }
        var usedNames = new HashSet<string>(StringComparer.Ordinal);
        var usedValues = new HashSet<string>(StringComparer.Ordinal);
        foreach (var expr in expressions)
        {
            if (string.IsNullOrWhiteSpace(expr)) continue;
            var toks = Tokenize(expr, allowConditionTokens: true);
            foreach (var tok in toks)
            {
                if (tok.Kind == TokKind.NameAlias) usedNames.Add(tok.Value);
                else if (tok.Kind == TokKind.ValAlias) usedValues.Add(tok.Value);
            }
        }
        if (names is not null)
        {
            foreach (var key in names.Keys)
            {
                if (!usedNames.Contains(key))
                {
                    throw new ValidationException(
                        $"Value provided in ExpressionAttributeNames unused in expressions: keys: {{{key}}}");
                }
            }
        }
        if (values is not null)
        {
            foreach (var key in values.Keys)
            {
                if (!usedValues.Contains(key))
                {
                    throw new ValidationException(
                        $"Value provided in ExpressionAttributeValues unused in expressions: keys: {{{key}}}");
                }
            }
        }
    }

    private static IReadOnlyList<PathSeg> BindPath(
        IReadOnlyList<PathSeg> tmpl,
        IReadOnlyDictionary<string, string>? names)
    {
        var bound = new List<PathSeg>(tmpl.Count);
        foreach (var seg in tmpl)
        {
            if (seg.IsAlias)
            {
                if (names is null)
                {
                    throw new ValidationException($"ExpressionAttributeNames missing entry for '{seg.Attr}'");
                }
                if (!names.TryGetValue(seg.Attr, out var resolved) || string.IsNullOrEmpty(resolved))
                {
                    throw new ValidationException(
                        $"An expression attribute name used in the document path is not defined: '{seg.Attr}'");
                }
                bound.Add(new PathSeg(resolved, false, 0, false));
            }
            else
            {
                bound.Add(seg);
            }
        }
        return bound;
    }

    private static SetExpr BindSetRhs(
        SetExpr rhs,
        IReadOnlyDictionary<string, string>? names,
        IReadOnlyDictionary<string, DynamoAttributeValue>? values) => rhs switch
        {
            SetValAlias a => new SetVal(ResolveAttrValue(a.Alias, values)),
            SetPath p => new SetPath(BindPath(p.Path, names)),
            SetArith ar => new SetArith(ar.Op, BindSetRhs(ar.Left, names, values), BindSetRhs(ar.Right, names, values)),
            SetIfNotExists ine => new SetIfNotExists(BindPath(ine.Path, names), BindSetRhs(ine.Fallback, names, values)),
            SetListAppend la => new SetListAppend(BindSetRhs(la.First, names, values), BindSetRhs(la.Second, names, values)),
            _ => rhs,
        };

    private static DynamoAttributeValue ResolveAttrValue(
        string alias,
        IReadOnlyDictionary<string, DynamoAttributeValue>? values)
    {
        if (values is null)
        {
            throw new ValidationException($"ExpressionAttributeValues missing entry for '{alias}'");
        }
        if (!values.TryGetValue(alias, out var v) || v is null)
        {
            throw new ValidationException(
                $"An expression attribute value used in expression is not defined: '{alias}'");
        }
        return NormalizeAndValidateAv(v);
    }

    private static DynamoAttributeValue NormalizeAndValidateAv(DynamoAttributeValue av) => av.Type switch
    {
        DynamoAttributeType.S => DynamoAttributeValue.FromS(av.S ?? string.Empty),
        DynamoAttributeType.N => ValidateNumberAv(av.N),
        DynamoAttributeType.B => DynamoAttributeValue.FromB(av.B ?? []),
        DynamoAttributeType.Bool => DynamoAttributeValue.FromBool(av.Bool ?? false),
        DynamoAttributeType.Null => DynamoAttributeValue.FromNull(av.Null ?? true),
        DynamoAttributeType.L => DynamoAttributeValue.FromL((av.L ?? []).Select(NormalizeAndValidateAv)),
        DynamoAttributeType.M => DynamoAttributeValue.FromM(
            (av.M ?? new Dictionary<string, DynamoAttributeValue>())
                .ToDictionary(kv => kv.Key, kv => NormalizeAndValidateAv(kv.Value), StringComparer.Ordinal)),
        DynamoAttributeType.Ss => DynamoAttributeValue.FromSs(av.Ss ?? []),
        DynamoAttributeType.Ns => ValidateNsAv(av.Ns),
        DynamoAttributeType.Bs => DedupBsAv(av.Bs),
        _ => throw new ValidationException($"Unsupported AttributeValue type {av.Type}"),
    };

    private static DynamoAttributeValue ValidateNumberAv(string? raw)
    {
        _ = DynamoDbCodec.EncodeElen(raw ?? string.Empty);
        return DynamoAttributeValue.FromN((raw ?? string.Empty).Trim());
    }

    private static DynamoAttributeValue ValidateNsAv(IReadOnlyList<string>? rawList)
    {
        if (rawList is null || rawList.Count == 0)
        {
            throw new ValidationException("An AttributeValue of type NS cannot be empty");
        }
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var outList = new List<string>(rawList.Count);
        foreach (var raw in rawList)
        {
            string elen = DynamoDbCodec.EncodeElen(raw);
            if (seen.Add(elen))
            {
                outList.Add(raw.Trim());
            }
        }
        return DynamoAttributeValue.FromNs(outList);
    }

    private static DynamoAttributeValue DedupBsAv(IReadOnlyList<byte[]>? rawList)
    {
        if (rawList is null || rawList.Count == 0)
        {
            throw new ValidationException("An AttributeValue of type BS cannot be empty");
        }
        var outList = new List<byte[]>(rawList.Count);
        foreach (var b in rawList)
        {
            bool dup = false;
            foreach (var ex in outList)
            {
                if (ex.AsSpan().SequenceEqual(b))
                {
                    dup = true;
                    break;
                }
            }
            if (!dup) outList.Add((byte[])b.Clone());
        }
        return DynamoAttributeValue.FromBs(outList);
    }

    private static void CheckPathOverlaps(UpdatePlan plan)
    {
        var all = new List<IReadOnlyList<PathSeg>>(
            plan.Sets.Count + plan.Removes.Count + plan.Adds.Count + plan.Deletes.Count);
        foreach (var s in plan.Sets) all.Add(s.Path);
        foreach (var r in plan.Removes) all.Add(r);
        foreach (var a in plan.Adds) all.Add(a.Path);
        foreach (var d in plan.Deletes) all.Add(d.Path);

        for (int i = 0; i < all.Count; i++)
        {
            for (int j = i + 1; j < all.Count; j++)
            {
                if (PathsOverlap(all[i], all[j]))
                {
                    throw new ValidationException(
                        "Invalid UpdateExpression: Two document paths overlap with each other; must remove or rewrite one of these paths");
                }
            }
        }
    }

    private static bool PathsOverlap(IReadOnlyList<PathSeg> a, IReadOnlyList<PathSeg> b)
    {
        int n = Math.Min(a.Count, b.Count);
        for (int i = 0; i < n; i++)
        {
            if (a[i] != b[i]) return false;
        }
        return n > 0;
    }

    public static UpdateOutcome Apply(
        IReadOnlyDictionary<string, DynamoAttributeValue> origItem,
        UpdatePlan plan,
        bool strictItemLimit = true)
    {
        var item = DeepCloneItem(origItem);
        var updatedTop = new HashSet<string>(StringComparer.Ordinal);

        foreach (var sa in plan.Sets)
        {
            var val = EvalSet(sa.Expr, item);
            SetPathValue(item, sa.Path, val);
            updatedTop.Add(sa.Path[0].Attr);
        }

        foreach (var rp in plan.Removes)
        {
            RemovePathValue(item, rp);
            if (rp.Count > 0 && !rp[0].IsIndex)
            {
                updatedTop.Add(rp[0].Attr);
            }
        }

        foreach (var aa in plan.Adds)
        {
            bool exists = TryGetPath(item, aa.Path, out var cur);
            switch (aa.Value.Type)
            {
                case DynamoAttributeType.N:
                    if (!exists)
                    {
                        SetPathValue(item, aa.Path, aa.Value);
                    }
                    else
                    {
                        if (cur!.Type != DynamoAttributeType.N)
                        {
                            throw new ValidationException("ADD numeric operand requires existing numeric attribute");
                        }
                        string sum = AddDecimals(cur.N ?? "0", aa.Value.N ?? "0");
                        SetPathValue(item, aa.Path, DynamoAttributeValue.FromN(sum));
                    }
                    break;
                case DynamoAttributeType.Ss:
                    if (!exists)
                    {
                        SetPathValue(item, aa.Path, aa.Value);
                    }
                    else
                    {
                        if (cur!.Type != DynamoAttributeType.Ss)
                        {
                            throw new ValidationException("ADD SS operand requires existing SS attribute");
                        }
                        var merged = cur.Ss!.Concat(aa.Value.Ss!);
                        SetPathValue(item, aa.Path, DynamoAttributeValue.FromSs(merged));
                    }
                    break;
                case DynamoAttributeType.Ns:
                    if (!exists)
                    {
                        SetPathValue(item, aa.Path, aa.Value);
                    }
                    else
                    {
                        if (cur!.Type != DynamoAttributeType.Ns)
                        {
                            throw new ValidationException("ADD NS operand requires existing NS attribute");
                        }
                        SetPathValue(item, aa.Path, ValidateNsAv(cur.Ns!.Concat(aa.Value.Ns!).ToList()));
                    }
                    break;
                case DynamoAttributeType.Bs:
                    if (!exists)
                    {
                        SetPathValue(item, aa.Path, aa.Value);
                    }
                    else
                    {
                        if (cur!.Type != DynamoAttributeType.Bs)
                        {
                            throw new ValidationException("ADD BS operand requires existing BS attribute");
                        }
                        SetPathValue(item, aa.Path, DedupBsAv(cur.Bs!.Concat(aa.Value.Bs!).ToList()));
                    }
                    break;
                default:
                    throw new ValidationException("ADD supports only Number or Set types");
            }
            updatedTop.Add(aa.Path[0].Attr);
        }

        foreach (var da in plan.Deletes)
        {
            if (!TryGetPath(item, da.Path, out var cur) || cur is null)
            {
                continue;
            }
            if (da.Value.Type == DynamoAttributeType.Ss && cur.Type == DynamoAttributeType.Ss)
            {
                var rm = new HashSet<string>(da.Value.Ss!, StringComparer.Ordinal);
                var kept = cur.Ss!.Where(s => !rm.Contains(s)).ToList();
                if (kept.Count == 0) RemovePathValue(item, da.Path);
                else SetPathValue(item, da.Path, DynamoAttributeValue.FromSs(kept));
            }
            else if (da.Value.Type == DynamoAttributeType.Ns && cur.Type == DynamoAttributeType.Ns)
            {
                var rmElen = new HashSet<string>(da.Value.Ns!.Select(DynamoDbCodec.EncodeElen), StringComparer.Ordinal);
                var kept = cur.Ns!.Where(n => !rmElen.Contains(DynamoDbCodec.EncodeElen(n))).ToList();
                if (kept.Count == 0) RemovePathValue(item, da.Path);
                else SetPathValue(item, da.Path, ValidateNsAv(kept));
            }
            else if (da.Value.Type == DynamoAttributeType.Bs && cur.Type == DynamoAttributeType.Bs)
            {
                var kept = cur.Bs!.Where(b => !da.Value.Bs!.Any(rb => b.AsSpan().SequenceEqual(rb))).ToList();
                if (kept.Count == 0) RemovePathValue(item, da.Path);
                else SetPathValue(item, da.Path, DedupBsAv(kept));
            }
            else
            {
                throw new ValidationException("DELETE requires matching Set types");
            }
            updatedTop.Add(da.Path[0].Attr);
        }

        DynamoDbCodec.ValidateItemSize(item, strictItemLimit);
        return new UpdateOutcome(item, updatedTop);
    }

    private static DynamoAttributeValue EvalSet(SetExpr expr, Dictionary<string, DynamoAttributeValue> item)
    {
        switch (expr)
        {
            case SetVal v:
                return DeepCloneAttributeValue(v.Value);
            case SetPath p:
                if (!TryGetPath(item, p.Path, out var existing) || existing is null)
                {
                    throw new ValidationException("Path referenced in SET RHS does not exist");
                }
                return DeepCloneAttributeValue(existing);
            case SetIfNotExists ine:
                return TryGetPath(item, ine.Path, out var cur) && cur is not null
                    ? DeepCloneAttributeValue(cur)
                    : EvalSet(ine.Fallback, item);
            case SetListAppend la:
                var a = EvalSet(la.First, item);
                var b = EvalSet(la.Second, item);
                if (a.Type != DynamoAttributeType.L || b.Type != DynamoAttributeType.L)
                {
                    throw new ValidationException("list_append requires List operands");
                }
                return DynamoAttributeValue.FromL(
                    a.L!.Select(DeepCloneAttributeValue).Concat(b.L!.Select(DeepCloneAttributeValue)));
            case SetArith ar:
                var l = EvalSet(ar.Left, item);
                var r = EvalSet(ar.Right, item);
                if (l.Type != DynamoAttributeType.N || r.Type != DynamoAttributeType.N)
                {
                    throw new ValidationException("Arithmetic '+'/'-' requires Number operands");
                }
                string res = ar.Op == "+"
                    ? AddDecimals(l.N ?? "0", r.N ?? "0")
                    : SubDecimals(l.N ?? "0", r.N ?? "0");
                return DynamoAttributeValue.FromN(res);
            default:
                throw new ValidationException("Unsupported SET expression node");
        }
    }

    private static bool TryGetPath(
        IReadOnlyDictionary<string, DynamoAttributeValue> item,
        IReadOnlyList<PathSeg> path,
        out DynamoAttributeValue? value)
    {
        value = null;
        if (path.Count == 0 || path[0].IsIndex) return false;
        if (!item.TryGetValue(path[0].Attr, out var cur)) return false;

        for (int i = 1; i < path.Count; i++)
        {
            var seg = path[i];
            if (seg.IsIndex)
            {
                if (cur.Type != DynamoAttributeType.L || seg.Index < 0 || seg.Index >= cur.L!.Count)
                {
                    return false;
                }
                cur = cur.L[seg.Index];
            }
            else
            {
                if (cur.Type != DynamoAttributeType.M || !cur.M!.TryGetValue(seg.Attr, out var next))
                {
                    return false;
                }
                cur = next;
            }
        }
        value = cur;
        return true;
    }

    private static void SetPathValue(
        Dictionary<string, DynamoAttributeValue> item,
        IReadOnlyList<PathSeg> path,
        DynamoAttributeValue val)
    {
        if (path.Count == 0 || path[0].IsIndex)
        {
            throw new ValidationException("Invalid path target");
        }
        if (path.Count == 1)
        {
            item[path[0].Attr] = DeepCloneAttributeValue(val);
            return;
        }
        if (!item.TryGetValue(path[0].Attr, out var root))
        {
            throw new ValidationException($"Document path '{path[0].Attr}' does not exist");
        }
        item[path[0].Attr] = SetNestedValue(root, path, 1, val);
    }

    private static DynamoAttributeValue SetNestedValue(
        DynamoAttributeValue cur,
        IReadOnlyList<PathSeg> path,
        int offset,
        DynamoAttributeValue val)
    {
        var seg = path[offset];
        bool isLeaf = offset == path.Count - 1;
        if (isLeaf)
        {
            if (seg.IsIndex)
            {
                if (cur.Type != DynamoAttributeType.L)
                {
                    throw new ValidationException("Path element is not a list");
                }
                var list = cur.L!.Select(DeepCloneAttributeValue).ToList();
                var cloned = DeepCloneAttributeValue(val);
                if (seg.Index >= list.Count) list.Add(cloned);
                else list[seg.Index] = cloned;
                return DynamoAttributeValue.FromL(list);
            }
            if (cur.Type != DynamoAttributeType.M)
            {
                throw new ValidationException("Path element is not a map");
            }
            var map = cur.M!.ToDictionary(kv => kv.Key, kv => DeepCloneAttributeValue(kv.Value), StringComparer.Ordinal);
            map[seg.Attr] = DeepCloneAttributeValue(val);
            return DynamoAttributeValue.FromM(map);
        }

        if (seg.IsIndex)
        {
            if (cur.Type != DynamoAttributeType.L || seg.Index < 0 || seg.Index >= cur.L!.Count)
            {
                throw new ValidationException("List index out of bounds");
            }
            var list = cur.L.Select(DeepCloneAttributeValue).ToList();
            list[seg.Index] = SetNestedValue(list[seg.Index], path, offset + 1, val);
            return DynamoAttributeValue.FromL(list);
        }
        if (cur.Type != DynamoAttributeType.M)
        {
            throw new ValidationException("Path element is not a map");
        }
        var parentMap = cur.M!.ToDictionary(kv => kv.Key, kv => DeepCloneAttributeValue(kv.Value), StringComparer.Ordinal);
        if (!parentMap.TryGetValue(seg.Attr, out var child))
        {
            throw new ValidationException("Document path missing intermediate map key");
        }
        parentMap[seg.Attr] = SetNestedValue(child, path, offset + 1, val);
        return DynamoAttributeValue.FromM(parentMap);
    }

    private static void RemovePathValue(
        Dictionary<string, DynamoAttributeValue> item,
        IReadOnlyList<PathSeg> path)
    {
        if (path.Count == 0 || path[0].IsIndex) return;
        if (path.Count == 1)
        {
            item.Remove(path[0].Attr);
            return;
        }
        if (!item.TryGetValue(path[0].Attr, out var root)) return;
        var (updated, changed) = RemoveNestedValue(root, path, 1);
        if (changed)
        {
            item[path[0].Attr] = updated;
        }
    }

    private static (DynamoAttributeValue Updated, bool Changed) RemoveNestedValue(
        DynamoAttributeValue cur,
        IReadOnlyList<PathSeg> path,
        int offset)
    {
        var seg = path[offset];
        bool isLeaf = offset == path.Count - 1;
        if (isLeaf)
        {
            if (seg.IsIndex)
            {
                if (cur.Type != DynamoAttributeType.L || seg.Index < 0 || seg.Index >= cur.L!.Count)
                {
                    return (cur, false);
                }
                var list = cur.L.Select(DeepCloneAttributeValue).ToList();
                list.RemoveAt(seg.Index);
                return (DynamoAttributeValue.FromL(list), true);
            }
            if (cur.Type != DynamoAttributeType.M || !cur.M!.ContainsKey(seg.Attr))
            {
                return (cur, false);
            }
            var map = cur.M.ToDictionary(kv => kv.Key, kv => DeepCloneAttributeValue(kv.Value), StringComparer.Ordinal);
            map.Remove(seg.Attr);
            return (DynamoAttributeValue.FromM(map), true);
        }

        if (seg.IsIndex)
        {
            if (cur.Type != DynamoAttributeType.L || seg.Index < 0 || seg.Index >= cur.L!.Count)
            {
                return (cur, false);
            }
            var (next, changed) = RemoveNestedValue(cur.L[seg.Index], path, offset + 1);
            if (!changed) return (cur, false);
            var list = cur.L.Select(DeepCloneAttributeValue).ToList();
            list[seg.Index] = next;
            return (DynamoAttributeValue.FromL(list), true);
        }
        if (cur.Type != DynamoAttributeType.M || !cur.M!.TryGetValue(seg.Attr, out var child))
        {
            return (cur, false);
        }
        var (nextChild, childChanged) = RemoveNestedValue(child, path, offset + 1);
        if (!childChanged) return (cur, false);
        var parentMap = cur.M.ToDictionary(kv => kv.Key, kv => DeepCloneAttributeValue(kv.Value), StringComparer.Ordinal);
        parentMap[seg.Attr] = nextChild;
        return (DynamoAttributeValue.FromM(parentMap), true);
    }

    internal static Dictionary<string, DynamoAttributeValue> DeepCloneItem(
        IReadOnlyDictionary<string, DynamoAttributeValue> item)
    {
        var clone = new Dictionary<string, DynamoAttributeValue>(item.Count, StringComparer.Ordinal);
        foreach (var (k, v) in item)
        {
            clone[k] = DeepCloneAttributeValue(v);
        }
        return clone;
    }

    internal static DynamoAttributeValue DeepCloneAttributeValue(DynamoAttributeValue av) => av.Type switch
    {
        DynamoAttributeType.S => DynamoAttributeValue.FromS(av.S ?? string.Empty),
        DynamoAttributeType.N => DynamoAttributeValue.FromN(av.N ?? "0"),
        DynamoAttributeType.B => DynamoAttributeValue.FromB(av.B ?? []),
        DynamoAttributeType.Bool => DynamoAttributeValue.FromBool(av.Bool ?? false),
        DynamoAttributeType.Null => DynamoAttributeValue.FromNull(av.Null ?? true),
        DynamoAttributeType.L => DynamoAttributeValue.FromL((av.L ?? []).Select(DeepCloneAttributeValue)),
        DynamoAttributeType.M => DynamoAttributeValue.FromM(
            (av.M ?? new Dictionary<string, DynamoAttributeValue>())
                .ToDictionary(kv => kv.Key, kv => DeepCloneAttributeValue(kv.Value), StringComparer.Ordinal)),
        DynamoAttributeType.Ss => DynamoAttributeValue.FromSs(av.Ss ?? []),
        DynamoAttributeType.Ns => DynamoAttributeValue.FromNs(av.Ns ?? []),
        DynamoAttributeType.Bs => DynamoAttributeValue.FromBs(av.Bs ?? []),
        _ => throw new ValidationException($"Unsupported AttributeValue type {av.Type}"),
    };

    private static string AddDecimals(string a, string b) => CombineDecimals(a, b, subtract: false);
    private static string SubDecimals(string a, string b) => CombineDecimals(a, b, subtract: true);

    private static string CombineDecimals(string a, string b, bool subtract)
    {
        var (ca, sa) = ParseScaledDecimal(a);
        var (cb, sb) = ParseScaledDecimal(b);
        if (subtract) cb = -cb;

        if (!ca.IsZero && !cb.IsZero && Math.Abs((long)sa - sb) > 260)
        {
            throw new ValidationException("Numeric arithmetic result exceeds DynamoDB 38 significant digits");
        }

        int targetScale = Math.Max(sa, sb);
        if (sa < targetScale) ca *= BigInteger.Pow(10, targetScale - sa);
        if (sb < targetScale) cb *= BigInteger.Pow(10, targetScale - sb);

        var sum = ca + cb;
        string formatted = FormatScaledDecimal(sum, targetScale);
        _ = DynamoDbCodec.EncodeElen(formatted);
        return formatted;
    }

    private static (BigInteger Coeff, int Scale) ParseScaledDecimal(string raw)
    {
        _ = DynamoDbCodec.EncodeElen(raw);
        var s = raw.Trim();
        bool neg = s.StartsWith('-');
        if (s.StartsWith('-') || s.StartsWith('+')) s = s[1..];

        int expAdjust = 0;
        int eIdx = s.IndexOfAny(['e', 'E']);
        if (eIdx >= 0)
        {
            expAdjust = int.Parse(s[(eIdx + 1)..], CultureInfo.InvariantCulture);
            s = s[..eIdx];
        }

        int dotIdx = s.IndexOf('.');
        string intPart = dotIdx >= 0 ? s[..dotIdx] : s;
        string fracPart = dotIdx >= 0 ? s[(dotIdx + 1)..] : string.Empty;
        string digits = intPart + fracPart;
        var coeff = BigInteger.Parse(digits, CultureInfo.InvariantCulture);
        if (neg) coeff = -coeff;
        int scale = fracPart.Length - expAdjust;
        return (coeff, scale);
    }

    private static string FormatScaledDecimal(BigInteger coeff, int scale)
    {
        if (coeff.IsZero) return "0";
        bool neg = coeff.Sign < 0;
        string digits = BigInteger.Abs(coeff).ToString(CultureInfo.InvariantCulture);
        string sign = neg ? "-" : string.Empty;

        if (scale <= 0)
        {
            return sign + digits + new string('0', -scale);
        }

        string raw = scale >= digits.Length
            ? "0." + new string('0', scale - digits.Length) + digits
            : digits[..^scale] + "." + digits[^scale..];
        raw = raw.TrimEnd('0').TrimEnd('.');
        return raw == string.Empty ? "0" : sign + raw;
    }
}
