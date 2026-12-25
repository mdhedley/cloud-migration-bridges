package io.github.mdhedley.cloudmigrationbridges.aws.dynamodb;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Host-side DynamoDB {@code UpdateExpression} parser, validator, and evaluator
 * matching {@code ddbcore} semantics ({@code SET}, {@code REMOVE}, {@code ADD}, {@code DELETE}).
 */
final class DynamoDbUpdateExpression {
    private static final Set<String> RESERVED_KEYWORDS = Set.of(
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
            "WITHIN", "WITHOUT", "WORK", "WRAPPED", "WRITE", "YEAR", "ZONE");

    private DynamoDbUpdateExpression() {}

    record PathSeg(String attr, boolean isIndex, int index, boolean isAlias) {
        static PathSeg attr(String name) {
            return new PathSeg(name, false, 0, false);
        }

        static PathSeg alias(String alias) {
            return new PathSeg(alias, false, 0, true);
        }

        static PathSeg index(int index) {
            return new PathSeg("", true, index, false);
        }
    }

    sealed interface SetRHS permits SetVal, SetValAlias, SetPath, SetArith, SetIfNotExists, SetListAppend {}

    record SetVal(DynamoAttributeValue val) implements SetRHS {}

    record SetValAlias(String alias) implements SetRHS {}

    record SetPath(List<PathSeg> path) implements SetRHS {}

    record SetArith(String op, SetRHS left, SetRHS right) implements SetRHS {}

    record SetIfNotExists(List<PathSeg> path, SetRHS fallback) implements SetRHS {}

    record SetListAppend(SetRHS first, SetRHS second) implements SetRHS {}

    record SetAction(List<PathSeg> path, SetRHS expr) {}

    record AddDeleteAction(List<PathSeg> path, DynamoAttributeValue val) {}

    record UpdatePlan(
            List<SetAction> sets,
            List<List<PathSeg>> removes,
            List<AddDeleteAction> adds,
            List<AddDeleteAction> deletes) {}

    record UpdateOutcome(
            Map<String, DynamoAttributeValue> newItem,
            Set<String> updatedTopAttrs) {}

    private enum TokKind {
        EOF, IDENT, NAME_ALIAS, VAL_ALIAS, NUMBER,
        COMMA, DOT, LBRACKET, RBRACKET, LPAREN, RPAREN,
        EQ, NE, LT, LE, GT, GE, PLUS, MINUS
    }

    private record Tok(TokKind kind, String val, int pos) {}

    private static boolean isIdentStart(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_';
    }

    private static boolean isIdentCont(char c) {
        return isIdentStart(c) || (c >= '0' && c <= '9');
    }

    private static List<Tok> tokenize(String input) {
        List<Tok> toks = new ArrayList<>();
        int i = 0;
        int n = input.length();
        while (i < n) {
            char c = input.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
                continue;
            }
            int start = i;
            switch (c) {
                case ',' -> { toks.add(new Tok(TokKind.COMMA, ",", start)); i++; }
                case '.' -> { toks.add(new Tok(TokKind.DOT, ".", start)); i++; }
                case '[' -> { toks.add(new Tok(TokKind.LBRACKET, "[", start)); i++; }
                case ']' -> { toks.add(new Tok(TokKind.RBRACKET, "]", start)); i++; }
                case '(' -> { toks.add(new Tok(TokKind.LPAREN, "(", start)); i++; }
                case ')' -> { toks.add(new Tok(TokKind.RPAREN, ")", start)); i++; }
                case '=' -> { toks.add(new Tok(TokKind.EQ, "=", start)); i++; }
                case '+' -> { toks.add(new Tok(TokKind.PLUS, "+", start)); i++; }
                case '-' -> { toks.add(new Tok(TokKind.MINUS, "-", start)); i++; }
                case '<' -> {
                    if (i + 1 < n && input.charAt(i + 1) == '>') {
                        toks.add(new Tok(TokKind.NE, "<>", start));
                        i += 2;
                    } else if (i + 1 < n && input.charAt(i + 1) == '=') {
                        toks.add(new Tok(TokKind.LE, "<=", start));
                        i += 2;
                    } else {
                        toks.add(new Tok(TokKind.LT, "<", start));
                        i++;
                    }
                }
                case '>' -> {
                    if (i + 1 < n && input.charAt(i + 1) == '=') {
                        toks.add(new Tok(TokKind.GE, ">=", start));
                        i += 2;
                    } else {
                        toks.add(new Tok(TokKind.GT, ">", start));
                        i++;
                    }
                }
                case '#' -> {
                    i++;
                    while (i < n && isIdentCont(input.charAt(i))) {
                        i++;
                    }
                    if (i == start + 1) {
                        throw new DynamoDbBridgeException.ValidationException(
                                "Invalid '#' token at position " + start);
                    }
                    toks.add(new Tok(TokKind.NAME_ALIAS, input.substring(start, i), start));
                }
                case ':' -> {
                    i++;
                    while (i < n && isIdentCont(input.charAt(i))) {
                        i++;
                    }
                    if (i == start + 1) {
                        throw new DynamoDbBridgeException.ValidationException(
                                "Invalid ':' token at position " + start);
                    }
                    toks.add(new Tok(TokKind.VAL_ALIAS, input.substring(start, i), start));
                }
                default -> {
                    if (c >= '0' && c <= '9') {
                        while (i < n && input.charAt(i) >= '0' && input.charAt(i) <= '9') {
                            i++;
                        }
                        toks.add(new Tok(TokKind.NUMBER, input.substring(start, i), start));
                    } else if (isIdentStart(c)) {
                        while (i < n && isIdentCont(input.charAt(i))) {
                            i++;
                        }
                        toks.add(new Tok(TokKind.IDENT, input.substring(start, i), start));
                    } else {
                        throw new DynamoDbBridgeException.ValidationException(
                                "Unexpected character '" + c + "' at position " + start + " in expression");
                    }
                }
            }
        }
        toks.add(new Tok(TokKind.EOF, "", n));
        return toks;
    }

    private static final class Parser {
        private final List<Tok> toks;
        private int pos;

        Parser(List<Tok> toks) {
            this.toks = toks;
        }

        Tok peek() {
            return pos >= toks.size() ? toks.get(toks.size() - 1) : toks.get(pos);
        }

        Tok peekNext() {
            return pos + 1 >= toks.size() ? toks.get(toks.size() - 1) : toks.get(pos + 1);
        }

        Tok next() {
            Tok t = peek();
            if (pos < toks.size() - 1) {
                pos++;
            }
            return t;
        }

        List<PathSeg> parsePathTemplate() {
            Tok t = next();
            List<PathSeg> segs = new ArrayList<>();
            switch (t.kind()) {
                case IDENT -> {
                    if (RESERVED_KEYWORDS.contains(t.val().toUpperCase(Locale.ROOT))) {
                        throw new DynamoDbBridgeException.ValidationException(
                                "Invalid expression: Attribute name is a reserved keyword; reserved keyword: " + t.val());
                    }
                    segs.add(PathSeg.attr(t.val()));
                }
                case NAME_ALIAS -> segs.add(PathSeg.alias(t.val()));
                default -> throw new DynamoDbBridgeException.ValidationException(
                        "Expected attribute name at position " + t.pos() + ", got '" + t.val() + "'");
            }

            while (true) {
                Tok p = peek();
                if (p.kind() == TokKind.DOT) {
                    next();
                    Tok nt = next();
                    switch (nt.kind()) {
                        case IDENT -> {
                            if (RESERVED_KEYWORDS.contains(nt.val().toUpperCase(Locale.ROOT))) {
                                throw new DynamoDbBridgeException.ValidationException(
                                        "Invalid expression: Attribute name is a reserved keyword; reserved keyword: " + nt.val());
                            }
                            segs.add(PathSeg.attr(nt.val()));
                        }
                        case NAME_ALIAS -> segs.add(PathSeg.alias(nt.val()));
                        default -> throw new DynamoDbBridgeException.ValidationException(
                                "Expected attribute name after '.' at position " + nt.pos());
                    }
                } else if (p.kind() == TokKind.LBRACKET) {
                    next();
                    Tok idxTok = next();
                    if (idxTok.kind() != TokKind.NUMBER) {
                        throw new DynamoDbBridgeException.ValidationException(
                                "Expected list index number at position " + idxTok.pos());
                    }
                    int idx;
                    try {
                        idx = Integer.parseInt(idxTok.val());
                    } catch (NumberFormatException e) {
                        throw new DynamoDbBridgeException.ValidationException("Invalid list index '" + idxTok.val() + "'");
                    }
                    if (idx < 0) {
                        throw new DynamoDbBridgeException.ValidationException("Invalid list index '" + idxTok.val() + "'");
                    }
                    Tok closeTok = next();
                    if (closeTok.kind() != TokKind.RBRACKET) {
                        throw new DynamoDbBridgeException.ValidationException(
                                "Expected ']' at position " + closeTok.pos());
                    }
                    segs.add(PathSeg.index(idx));
                } else {
                    return List.copyOf(segs);
                }
            }
        }

        SetRHS parseSetRHS() {
            SetRHS left = parseSetTerm();
            while (peek().kind() == TokKind.PLUS || peek().kind() == TokKind.MINUS) {
                Tok opTok = next();
                SetRHS right = parseSetTerm();
                left = new SetArith(opTok.val(), left, right);
            }
            return left;
        }

        SetRHS parseSetTerm() {
            Tok t = peek();
            if (t.kind() == TokKind.VAL_ALIAS) {
                next();
                return new SetValAlias(t.val());
            }
            if (t.kind() == TokKind.IDENT && peekNext().kind() == TokKind.LPAREN) {
                String fn = t.val().toLowerCase(Locale.ROOT);
                if ("if_not_exists".equals(fn)) {
                    next();
                    next();
                    List<PathSeg> path = parsePathTemplate();
                    Tok comma = next();
                    if (comma.kind() != TokKind.COMMA) {
                        throw new DynamoDbBridgeException.ValidationException("Expected ',' in if_not_exists()");
                    }
                    SetRHS def = parseSetRHS();
                    Tok rp = next();
                    if (rp.kind() != TokKind.RPAREN) {
                        throw new DynamoDbBridgeException.ValidationException("Expected ')' after if_not_exists()");
                    }
                    return new SetIfNotExists(path, def);
                }
                if ("list_append".equals(fn)) {
                    next();
                    next();
                    SetRHS first = parseSetRHS();
                    Tok comma = next();
                    if (comma.kind() != TokKind.COMMA) {
                        throw new DynamoDbBridgeException.ValidationException("Expected ',' in list_append()");
                    }
                    SetRHS second = parseSetRHS();
                    Tok rp = next();
                    if (rp.kind() != TokKind.RPAREN) {
                        throw new DynamoDbBridgeException.ValidationException("Expected ')' after list_append()");
                    }
                    return new SetListAppend(first, second);
                }
                throw new DynamoDbBridgeException.ValidationException(
                        "Unsupported UpdateExpression function: " + t.val());
            }
            return new SetPath(parsePathTemplate());
        }
    }

    private record AddDeleteTemplate(List<PathSeg> path, String valAlias) {}

    static UpdatePlan parse(
            String expr,
            Map<String, String> names,
            Map<String, DynamoAttributeValue> values) {
        if (expr == null || expr.isBlank()) {
            throw new DynamoDbBridgeException.ValidationException("UpdateExpression cannot be empty");
        }
        List<Tok> toks = tokenize(expr);
        Parser p = new Parser(toks);

        List<SetAction> rawSets = new ArrayList<>();
        List<List<PathSeg>> rawRemoves = new ArrayList<>();
        List<AddDeleteTemplate> rawAdds = new ArrayList<>();
        List<AddDeleteTemplate> rawDeletes = new ArrayList<>();
        Set<String> seenClauses = new LinkedHashSet<>();

        while (p.peek().kind() != TokKind.EOF) {
            Tok t = p.next();
            if (t.kind() != TokKind.IDENT) {
                throw new DynamoDbBridgeException.ValidationException(
                        "Expected UPDATE clause keyword at position " + t.pos() + ", got '" + t.val() + "'");
            }
            String kw = t.val().toUpperCase(Locale.ROOT);
            if (!seenClauses.add(kw)) {
                throw new DynamoDbBridgeException.ValidationException(
                        "Duplicate " + kw + " section in UpdateExpression");
            }
            switch (kw) {
                case "SET" -> {
                    while (true) {
                        List<PathSeg> path = p.parsePathTemplate();
                        Tok eq = p.next();
                        if (eq.kind() != TokKind.EQ) {
                            throw new DynamoDbBridgeException.ValidationException("Expected '=' in SET clause");
                        }
                        SetRHS rhs = p.parseSetRHS();
                        rawSets.add(new SetAction(path, rhs));
                        if (p.peek().kind() == TokKind.COMMA) {
                            p.next();
                            continue;
                        }
                        break;
                    }
                }
                case "REMOVE" -> {
                    while (true) {
                        rawRemoves.add(p.parsePathTemplate());
                        if (p.peek().kind() == TokKind.COMMA) {
                            p.next();
                            continue;
                        }
                        break;
                    }
                }
                case "ADD" -> {
                    while (true) {
                        List<PathSeg> path = p.parsePathTemplate();
                        Tok vt = p.next();
                        if (vt.kind() != TokKind.VAL_ALIAS) {
                            throw new DynamoDbBridgeException.ValidationException(
                                    "Expected value placeholder in ADD clause");
                        }
                        rawAdds.add(new AddDeleteTemplate(path, vt.val()));
                        if (p.peek().kind() == TokKind.COMMA) {
                            p.next();
                            continue;
                        }
                        break;
                    }
                }
                case "DELETE" -> {
                    while (true) {
                        List<PathSeg> path = p.parsePathTemplate();
                        Tok vt = p.next();
                        if (vt.kind() != TokKind.VAL_ALIAS) {
                            throw new DynamoDbBridgeException.ValidationException(
                                    "Expected value placeholder in DELETE clause");
                        }
                        rawDeletes.add(new AddDeleteTemplate(path, vt.val()));
                        if (p.peek().kind() == TokKind.COMMA) {
                            p.next();
                            continue;
                        }
                        break;
                    }
                }
                default -> throw new DynamoDbBridgeException.ValidationException(
                        "Invalid UpdateExpression clause keyword '" + t.val() + "'");
            }
        }

        List<SetAction> boundSets = new ArrayList<>(rawSets.size());
        for (SetAction sa : rawSets) {
            boundSets.add(new SetAction(bindDocPath(sa.path(), names), bindSetRHS(sa.expr(), names, values)));
        }
        List<List<PathSeg>> boundRemoves = new ArrayList<>(rawRemoves.size());
        for (List<PathSeg> rp : rawRemoves) {
            boundRemoves.add(bindDocPath(rp, names));
        }
        List<AddDeleteAction> boundAdds = new ArrayList<>(rawAdds.size());
        for (AddDeleteTemplate aa : rawAdds) {
            boundAdds.add(new AddDeleteAction(bindDocPath(aa.path(), names), resolveAttrValue(aa.valAlias(), values)));
        }
        List<AddDeleteAction> boundDeletes = new ArrayList<>(rawDeletes.size());
        for (AddDeleteTemplate da : rawDeletes) {
            boundDeletes.add(new AddDeleteAction(bindDocPath(da.path(), names), resolveAttrValue(da.valAlias(), values)));
        }

        UpdatePlan plan = new UpdatePlan(
                List.copyOf(boundSets),
                List.copyOf(boundRemoves),
                List.copyOf(boundAdds),
                List.copyOf(boundDeletes));
        checkUpdatePathOverlaps(plan);
        return plan;
    }

    private static List<PathSeg> bindDocPath(List<PathSeg> tmpl, Map<String, String> names) {
        List<PathSeg> out = new ArrayList<>(tmpl.size());
        for (PathSeg seg : tmpl) {
            if (seg.isAlias()) {
                if (names == null || !names.containsKey(seg.attr())) {
                    throw new DynamoDbBridgeException.ValidationException(
                            "Invalid UpdateExpression: An expression attribute name used in the document path is not defined; attribute name: "
                                    + seg.attr());
                }
                String resolved = names.get(seg.attr());
                if (resolved == null || resolved.isEmpty()) {
                    throw new DynamoDbBridgeException.ValidationException(
                            "Attribute name for alias " + seg.attr() + " cannot be empty");
                }
                out.add(PathSeg.attr(resolved));
            } else {
                out.add(seg);
            }
        }
        return List.copyOf(out);
    }

    private static DynamoAttributeValue resolveAttrValue(String raw, Map<String, DynamoAttributeValue> values) {
        if (values == null || !values.containsKey(raw) || values.get(raw) == null) {
            throw new DynamoDbBridgeException.ValidationException(
                    "Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: "
                            + raw);
        }
        return values.get(raw);
    }

    private static SetRHS bindSetRHS(
            SetRHS rhs,
            Map<String, String> names,
            Map<String, DynamoAttributeValue> values) {
        return switch (rhs) {
            case SetVal v -> v;
            case SetValAlias va -> new SetVal(resolveAttrValue(va.alias(), values));
            case SetPath sp -> new SetPath(bindDocPath(sp.path(), names));
            case SetArith sa -> new SetArith(
                    sa.op(),
                    bindSetRHS(sa.left(), names, values),
                    bindSetRHS(sa.right(), names, values));
            case SetIfNotExists ine -> new SetIfNotExists(
                    bindDocPath(ine.path(), names),
                    bindSetRHS(ine.fallback(), names, values));
            case SetListAppend la -> new SetListAppend(
                    bindSetRHS(la.first(), names, values),
                    bindSetRHS(la.second(), names, values));
        };
    }

    private static void checkUpdatePathOverlaps(UpdatePlan plan) {
        List<List<PathSeg>> all = new ArrayList<>();
        for (SetAction sa : plan.sets()) {
            all.add(sa.path());
        }
        all.addAll(plan.removes());
        for (AddDeleteAction aa : plan.adds()) {
            all.add(aa.path());
        }
        for (AddDeleteAction da : plan.deletes()) {
            all.add(da.path());
        }
        for (int i = 0; i < all.size(); i++) {
            for (int j = i + 1; j < all.size(); j++) {
                if (docPathsOverlap(all.get(i), all.get(j))) {
                    throw new DynamoDbBridgeException.ValidationException(
                            "Invalid UpdateExpression: Two document paths overlap with each other; must remove or rewrite one of these paths");
                }
            }
        }
    }

    private static boolean docPathsOverlap(List<PathSeg> a, List<PathSeg> b) {
        int n = Math.min(a.size(), b.size());
        if (n <= 0) {
            return false;
        }
        for (int i = 0; i < n; i++) {
            if (!a.get(i).equals(b.get(i))) {
                return false;
            }
        }
        return true;
    }

    static void validateAliasesUsed(
            Map<String, String> names,
            Map<String, DynamoAttributeValue> values,
            String... exprs) {
        boolean hasNames = names != null && !names.isEmpty();
        boolean hasValues = values != null && !values.isEmpty();
        if (!hasNames && !hasValues) {
            return;
        }
        Set<String> usedNames = new LinkedHashSet<>();
        Set<String> usedValues = new LinkedHashSet<>();
        for (String expr : exprs) {
            if (expr == null || expr.isBlank()) {
                continue;
            }
            List<Tok> toks;
            try {
                toks = tokenize(expr);
            } catch (DynamoDbBridgeException.ValidationException ignored) {
                continue;
            }
            for (Tok tok : toks) {
                if (tok.kind() == TokKind.NAME_ALIAS) {
                    usedNames.add(tok.val());
                } else if (tok.kind() == TokKind.VAL_ALIAS) {
                    usedValues.add(tok.val());
                }
            }
        }
        if (hasNames) {
            for (String k : names.keySet()) {
                if (!usedNames.contains(k)) {
                    throw new DynamoDbBridgeException.ValidationException(
                            "Value provided in ExpressionAttributeNames unused in expressions: keys: {" + k + "}");
                }
            }
        }
        if (hasValues) {
            for (String k : values.keySet()) {
                if (!usedValues.contains(k)) {
                    throw new DynamoDbBridgeException.ValidationException(
                            "Value provided in ExpressionAttributeValues unused in expressions: keys: {" + k + "}");
                }
            }
        }
    }

    static UpdateOutcome apply(
            Map<String, DynamoAttributeValue> origItem,
            UpdatePlan plan,
            boolean strictItemLimit) {
        Map<String, DynamoAttributeValue> item = origItem == null
                ? new LinkedHashMap<>()
                : new LinkedHashMap<>(origItem);
        Set<String> updatedTop = new LinkedHashSet<>();

        for (SetAction sa : plan.sets()) {
            DynamoAttributeValue val = evalSetRHS(sa.expr(), item);
            setPathValue(item, sa.path(), val);
            updatedTop.add(sa.path().get(0).attr());
        }

        for (List<PathSeg> rp : plan.removes()) {
            removePathValue(item, rp);
            if (!rp.isEmpty()) {
                updatedTop.add(rp.get(0).attr());
            }
        }

        for (AddDeleteAction aa : plan.adds()) {
            DynamoAttributeValue cur = getPath(item, aa.path());
            switch (aa.val().type()) {
                case N -> {
                    if (cur == null) {
                        DynamoDbCodec.encodeElen(aa.val().n());
                        setPathValue(item, aa.path(), aa.val());
                    } else {
                        if (cur.type() != DynamoAttributeValue.Type.N) {
                            throw new DynamoDbBridgeException.ValidationException(
                                    "ADD numeric operand requires existing numeric attribute");
                        }
                        String sum = addDecimals(cur.n(), aa.val().n(), false);
                        setPathValue(item, aa.path(), DynamoAttributeValue.fromN(sum));
                    }
                }
                case SS -> {
                    if (cur == null) {
                        setPathValue(item, aa.path(), DynamoAttributeValue.fromSs(dedupSortedStrings(aa.val().ss())));
                    } else {
                        if (cur.type() != DynamoAttributeValue.Type.SS) {
                            throw new DynamoDbBridgeException.ValidationException(
                                    "ADD SS operand requires existing SS attribute");
                        }
                        List<String> merged = new ArrayList<>(cur.ss().size() + aa.val().ss().size());
                        merged.addAll(cur.ss());
                        merged.addAll(aa.val().ss());
                        setPathValue(item, aa.path(), DynamoAttributeValue.fromSs(dedupSortedStrings(merged)));
                    }
                }
                case NS -> {
                    if (cur == null) {
                        setPathValue(item, aa.path(), DynamoAttributeValue.fromNs(dedupNumericStrings(aa.val().ns())));
                    } else {
                        if (cur.type() != DynamoAttributeValue.Type.NS) {
                            throw new DynamoDbBridgeException.ValidationException(
                                    "ADD NS operand requires existing NS attribute");
                        }
                        List<String> merged = new ArrayList<>(cur.ns().size() + aa.val().ns().size());
                        merged.addAll(cur.ns());
                        merged.addAll(aa.val().ns());
                        setPathValue(item, aa.path(), DynamoAttributeValue.fromNs(dedupNumericStrings(merged)));
                    }
                }
                case BS -> {
                    if (cur == null) {
                        setPathValue(item, aa.path(), DynamoAttributeValue.fromBs(dedupByteArrays(aa.val().bs())));
                    } else {
                        if (cur.type() != DynamoAttributeValue.Type.BS) {
                            throw new DynamoDbBridgeException.ValidationException(
                                    "ADD BS operand requires existing BS attribute");
                        }
                        List<byte[]> merged = new ArrayList<>(cur.bs().size() + aa.val().bs().size());
                        merged.addAll(cur.bs());
                        merged.addAll(aa.val().bs());
                        setPathValue(item, aa.path(), DynamoAttributeValue.fromBs(dedupByteArrays(merged)));
                    }
                }
                default -> throw new DynamoDbBridgeException.ValidationException(
                        "ADD supports only Number or Set types");
            }
            updatedTop.add(aa.path().get(0).attr());
        }

        for (AddDeleteAction da : plan.deletes()) {
            DynamoAttributeValue cur = getPath(item, da.path());
            if (cur == null) {
                continue;
            }
            if (da.val().type() == DynamoAttributeValue.Type.SS && cur.type() == DynamoAttributeValue.Type.SS) {
                Set<String> rm = new LinkedHashSet<>(da.val().ss());
                List<String> kept = new ArrayList<>();
                for (String s : cur.ss()) {
                    if (!rm.contains(s)) {
                        kept.add(s);
                    }
                }
                if (kept.isEmpty()) {
                    removePathValue(item, da.path());
                } else {
                    setPathValue(item, da.path(), DynamoAttributeValue.fromSs(dedupSortedStrings(kept)));
                }
            } else if (da.val().type() == DynamoAttributeValue.Type.NS && cur.type() == DynamoAttributeValue.Type.NS) {
                Set<String> rmElen = new LinkedHashSet<>();
                for (String n : da.val().ns()) {
                    rmElen.add(DynamoDbCodec.encodeElen(n));
                }
                List<String> kept = new ArrayList<>();
                for (String n : cur.ns()) {
                    if (!rmElen.contains(DynamoDbCodec.encodeElen(n))) {
                        kept.add(n);
                    }
                }
                if (kept.isEmpty()) {
                    removePathValue(item, da.path());
                } else {
                    setPathValue(item, da.path(), DynamoAttributeValue.fromNs(dedupNumericStrings(kept)));
                }
            } else if (da.val().type() == DynamoAttributeValue.Type.BS && cur.type() == DynamoAttributeValue.Type.BS) {
                List<byte[]> rm = da.val().bs();
                List<byte[]> kept = new ArrayList<>();
                for (byte[] b : cur.bs()) {
                    boolean drop = false;
                    for (byte[] rb : rm) {
                        if (Arrays.equals(b, rb)) {
                            drop = true;
                            break;
                        }
                    }
                    if (!drop) {
                        kept.add(b);
                    }
                }
                if (kept.isEmpty()) {
                    removePathValue(item, da.path());
                } else {
                    setPathValue(item, da.path(), DynamoAttributeValue.fromBs(dedupByteArrays(kept)));
                }
            } else {
                throw new DynamoDbBridgeException.ValidationException("DELETE requires matching Set types");
            }
            updatedTop.add(da.path().get(0).attr());
        }

        DynamoDbCodec.validateItemSize(item, strictItemLimit);
        return new UpdateOutcome(item, Set.copyOf(updatedTop));
    }

    private static DynamoAttributeValue evalSetRHS(SetRHS rhs, Map<String, DynamoAttributeValue> item) {
        return switch (rhs) {
            case SetVal v -> v.val();
            case SetValAlias va -> throw new DynamoDbBridgeException.ValidationException(
                    "Unbound expression attribute value " + va.alias());
            case SetPath sp -> {
                DynamoAttributeValue v = getPath(item, sp.path());
                if (v == null) {
                    throw new DynamoDbBridgeException.ValidationException(
                            "Path referenced in SET RHS does not exist");
                }
                yield v;
            }
            case SetIfNotExists ine -> {
                DynamoAttributeValue existing = getPath(item, ine.path());
                yield existing != null ? existing : evalSetRHS(ine.fallback(), item);
            }
            case SetListAppend la -> {
                DynamoAttributeValue a = evalSetRHS(la.first(), item);
                DynamoAttributeValue b = evalSetRHS(la.second(), item);
                if (a.type() != DynamoAttributeValue.Type.L || b.type() != DynamoAttributeValue.Type.L) {
                    throw new DynamoDbBridgeException.ValidationException("list_append requires List operands");
                }
                List<DynamoAttributeValue> combined = new ArrayList<>(a.l().size() + b.l().size());
                combined.addAll(a.l());
                combined.addAll(b.l());
                yield DynamoAttributeValue.fromL(combined);
            }
            case SetArith ar -> {
                DynamoAttributeValue l = evalSetRHS(ar.left(), item);
                DynamoAttributeValue r = evalSetRHS(ar.right(), item);
                if (l.type() != DynamoAttributeValue.Type.N || r.type() != DynamoAttributeValue.Type.N) {
                    throw new DynamoDbBridgeException.ValidationException(
                            "Arithmetic '+'/'-' requires Number operands");
                }
                yield DynamoAttributeValue.fromN(addDecimals(l.n(), r.n(), "-".equals(ar.op())));
            }
        };
    }

    private static DynamoAttributeValue getPath(Map<String, DynamoAttributeValue> item, List<PathSeg> path) {
        if (path.isEmpty() || item == null || path.get(0).isIndex()) {
            return null;
        }
        DynamoAttributeValue cur = item.get(path.get(0).attr());
        if (cur == null) {
            return null;
        }
        for (int i = 1; i < path.size(); i++) {
            PathSeg seg = path.get(i);
            if (seg.isIndex()) {
                if (cur.type() != DynamoAttributeValue.Type.L || seg.index() < 0 || seg.index() >= cur.l().size()) {
                    return null;
                }
                cur = cur.l().get(seg.index());
            } else {
                if (cur.type() != DynamoAttributeValue.Type.M) {
                    return null;
                }
                cur = cur.m().get(seg.attr());
                if (cur == null) {
                    return null;
                }
            }
        }
        return cur;
    }

    private static void setPathValue(
            Map<String, DynamoAttributeValue> item,
            List<PathSeg> path,
            DynamoAttributeValue val) {
        if (path.isEmpty() || path.get(0).isIndex()) {
            throw new DynamoDbBridgeException.ValidationException("Invalid path target");
        }
        if (path.size() == 1) {
            item.put(path.get(0).attr(), val);
            return;
        }
        DynamoAttributeValue root = item.get(path.get(0).attr());
        if (root == null) {
            throw new DynamoDbBridgeException.ValidationException(
                    "Document path '" + path.get(0).attr() + "' does not exist");
        }
        item.put(path.get(0).attr(), setNestedValue(root, path, 1, val));
    }

    private static DynamoAttributeValue setNestedValue(
            DynamoAttributeValue cur,
            List<PathSeg> path,
            int depth,
            DynamoAttributeValue val) {
        PathSeg seg = path.get(depth);
        if (depth == path.size() - 1) {
            if (seg.isIndex()) {
                if (cur.type() != DynamoAttributeValue.Type.L) {
                    throw new DynamoDbBridgeException.ValidationException("Path element is not a list");
                }
                List<DynamoAttributeValue> list = new ArrayList<>(cur.l());
                if (seg.index() >= list.size()) {
                    list.add(val);
                } else {
                    list.set(seg.index(), val);
                }
                return DynamoAttributeValue.fromL(list);
            }
            if (cur.type() != DynamoAttributeValue.Type.M) {
                throw new DynamoDbBridgeException.ValidationException("Path element is not a map");
            }
            Map<String, DynamoAttributeValue> map = new LinkedHashMap<>(cur.m());
            map.put(seg.attr(), val);
            return DynamoAttributeValue.fromM(map);
        }

        if (seg.isIndex()) {
            if (cur.type() != DynamoAttributeValue.Type.L || seg.index() < 0 || seg.index() >= cur.l().size()) {
                throw new DynamoDbBridgeException.ValidationException("List index out of bounds");
            }
            List<DynamoAttributeValue> list = new ArrayList<>(cur.l());
            list.set(seg.index(), setNestedValue(list.get(seg.index()), path, depth + 1, val));
            return DynamoAttributeValue.fromL(list);
        }
        if (cur.type() != DynamoAttributeValue.Type.M) {
            throw new DynamoDbBridgeException.ValidationException("Path element is not a map");
        }
        DynamoAttributeValue child = cur.m().get(seg.attr());
        if (child == null) {
            throw new DynamoDbBridgeException.ValidationException("Document path missing intermediate map key");
        }
        Map<String, DynamoAttributeValue> map = new LinkedHashMap<>(cur.m());
        map.put(seg.attr(), setNestedValue(child, path, depth + 1, val));
        return DynamoAttributeValue.fromM(map);
    }

    private static void removePathValue(Map<String, DynamoAttributeValue> item, List<PathSeg> path) {
        if (path.isEmpty() || path.get(0).isIndex()) {
            return;
        }
        if (path.size() == 1) {
            item.remove(path.get(0).attr());
            return;
        }
        DynamoAttributeValue root = item.get(path.get(0).attr());
        if (root == null) {
            return;
        }
        DynamoAttributeValue updated = removeNestedValue(root, path, 1);
        if (updated != null) {
            item.put(path.get(0).attr(), updated);
        }
    }

    private static DynamoAttributeValue removeNestedValue(
            DynamoAttributeValue cur,
            List<PathSeg> path,
            int depth) {
        PathSeg seg = path.get(depth);
        if (depth == path.size() - 1) {
            if (seg.isIndex()) {
                if (cur.type() != DynamoAttributeValue.Type.L || seg.index() < 0 || seg.index() >= cur.l().size()) {
                    return null;
                }
                List<DynamoAttributeValue> list = new ArrayList<>(cur.l().size() - 1);
                for (int i = 0; i < cur.l().size(); i++) {
                    if (i != seg.index()) {
                        list.add(cur.l().get(i));
                    }
                }
                return DynamoAttributeValue.fromL(list);
            }
            if (cur.type() != DynamoAttributeValue.Type.M || !cur.m().containsKey(seg.attr())) {
                return null;
            }
            Map<String, DynamoAttributeValue> map = new LinkedHashMap<>(cur.m());
            map.remove(seg.attr());
            return DynamoAttributeValue.fromM(map);
        }
        if (seg.isIndex()) {
            if (cur.type() != DynamoAttributeValue.Type.L || seg.index() < 0 || seg.index() >= cur.l().size()) {
                return null;
            }
            DynamoAttributeValue next = removeNestedValue(cur.l().get(seg.index()), path, depth + 1);
            if (next == null) {
                return null;
            }
            List<DynamoAttributeValue> list = new ArrayList<>(cur.l());
            list.set(seg.index(), next);
            return DynamoAttributeValue.fromL(list);
        }
        if (cur.type() != DynamoAttributeValue.Type.M) {
            return null;
        }
        DynamoAttributeValue child = cur.m().get(seg.attr());
        if (child == null) {
            return null;
        }
        DynamoAttributeValue next = removeNestedValue(child, path, depth + 1);
        if (next == null) {
            return null;
        }
        Map<String, DynamoAttributeValue> map = new LinkedHashMap<>(cur.m());
        map.put(seg.attr(), next);
        return DynamoAttributeValue.fromM(map);
    }

    private static String addDecimals(String a, String b, boolean subtract) {
        BigDecimal da;
        BigDecimal db;
        try {
            da = new BigDecimal(a.trim());
            db = new BigDecimal(b.trim());
        } catch (NumberFormatException e) {
            throw new DynamoDbBridgeException.ValidationException("Invalid DynamoDB number in arithmetic expression");
        }
        DynamoDbCodec.encodeElen(a);
        DynamoDbCodec.encodeElen(b);
        BigDecimal res = subtract ? da.subtract(db) : da.add(db);
        String formatted = res.compareTo(BigDecimal.ZERO) == 0
                ? "0"
                : res.stripTrailingZeros().toPlainString();
        DynamoDbCodec.encodeElen(formatted);
        return formatted;
    }

    private static List<String> dedupSortedStrings(List<String> values) {
        return values.stream().distinct().sorted().toList();
    }

    private static List<String> dedupNumericStrings(List<String> values) {
        Set<String> seen = new LinkedHashSet<>();
        List<String> out = new ArrayList<>(values.size());
        for (String raw : values) {
            String key = DynamoDbCodec.encodeElen(raw);
            if (seen.add(key)) {
                out.add(raw);
            }
        }
        return out;
    }

    private static List<byte[]> dedupByteArrays(List<byte[]> values) {
        List<byte[]> out = new ArrayList<>(values.size());
        for (byte[] b : values) {
            boolean found = false;
            for (byte[] existing : out) {
                if (Arrays.equals(existing, b)) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                out.add(Arrays.copyOf(b, b.length));
            }
        }
        return out;
    }
}
