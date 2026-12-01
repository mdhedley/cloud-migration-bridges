package io.github.mdhedley.cloudmigrationbridges.azure.cosmos;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Recursive-descent Cosmos SQL parser and evaluator supporting SELECT projections,
 * SELECT VALUE, JOIN IN, ORDER BY, TOP/OFFSET/LIMIT, and fail-closed WHERE predicates.
 */
final class CosmosSqlEngine {
    private static final Object UNDEF = new Object();
    private static final Set<String> COSMOS_RESERVED_KEYWORDS = Set.of(
            "AND", "AS", "ASC", "BETWEEN", "BY", "DESC", "DISTINCT", "EXISTS",
            "FALSE", "FROM", "GROUP", "IN", "JOIN", "LIKE", "LIMIT", "NOT", "NULL",
            "OFFSET", "OR", "ORDER", "SELECT", "TOP", "TRUE", "UDF", "UNDEFINED",
            "VALUE", "WHERE");

    private static final Set<String> SUPPORTED_FUNCS = Set.of(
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
            "LENGTH");

    private CosmosSqlEngine() {}

    enum TokKind {
        EOF,
        ID,
        STR,
        NUM,
        PARAM,
        OP,
        LPAREN,
        RPAREN,
        LBRACKET,
        RBRACKET,
        COMMA,
        DOT,
        STAR
    }

    record Token(TokKind kind, String lit) {}

    sealed interface Expr {}

    record LitExpr(Object val) implements Expr {}

    record ParamExpr(String name) implements Expr {}

    record IdentExpr(String name) implements Expr {}

    record MemberExpr(Expr obj, String field) implements Expr {}

    record IndexExpr(Expr obj, Expr idx) implements Expr {}

    record UnaryExpr(String op, Expr expr) implements Expr {}

    record BinExpr(String op, Expr left, Expr right) implements Expr {}

    record InExpr(Expr left, List<Expr> list, boolean not) implements Expr {}

    record BetweenExpr(Expr expr, Expr low, Expr high, boolean not) implements Expr {}

    record CallExpr(String name, List<Expr> args) implements Expr {}

    record ProjItem(Expr expr, String alias) {}

    record JoinClause(String alias, Expr path) {}

    record OrderByClause(Expr expr, boolean desc) {}

    static List<Token> tokenize(String sql) {
        if (sql == null) {
            throw new CosmosBridgeException.BadRequestException("SQL query cannot be null");
        }
        List<Token> out = new ArrayList<>();
        int i = 0;
        int n = sql.length();
        while (i < n) {
            char c = sql.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
                continue;
            }
            if (c == '-' && i + 1 < n && sql.charAt(i + 1) == '-') {
                while (i < n && sql.charAt(i) != '\n') i++;
                continue;
            }
            if (i + 1 < n) {
                String two = sql.substring(i, i + 2);
                if (two.equals("!=")
                        || two.equals("<>")
                        || two.equals("<=")
                        || two.equals(">=")
                        || two.equals("||")
                        || two.equals("??")) {
                    out.add(new Token(TokKind.OP, two));
                    i += 2;
                    continue;
                }
            }
            switch (c) {
                case '(' -> { out.add(new Token(TokKind.LPAREN, "(")); i++; continue; }
                case ')' -> { out.add(new Token(TokKind.RPAREN, ")")); i++; continue; }
                case '[' -> { out.add(new Token(TokKind.LBRACKET, "[")); i++; continue; }
                case ']' -> { out.add(new Token(TokKind.RBRACKET, "]")); i++; continue; }
                case ',' -> { out.add(new Token(TokKind.COMMA, ",")); i++; continue; }
                case '.' -> { out.add(new Token(TokKind.DOT, ".")); i++; continue; }
                case '*' -> { out.add(new Token(TokKind.STAR, "*")); i++; continue; }
                case '+', '-', '/', '%', '=', '<', '>' -> {
                    out.add(new Token(TokKind.OP, String.valueOf(c)));
                    i++;
                    continue;
                }
                default -> {}
            }
            if (c == '\'' || c == '"') {
                char q = c;
                i++;
                StringBuilder sb = new StringBuilder();
                boolean closed = false;
                while (i < n) {
                    char ch = sql.charAt(i);
                    if (ch == '\\' && i + 1 < n) {
                        char nxt = sql.charAt(i + 1);
                        sb.append(switch (nxt) {
                            case 'n' -> '\n';
                            case 't' -> '\t';
                            case 'r' -> '\r';
                            default -> nxt;
                        });
                        i += 2;
                        continue;
                    }
                    if (ch == q) {
                        i++;
                        closed = true;
                        break;
                    }
                    sb.append(ch);
                    i++;
                }
                if (!closed) {
                    throw new CosmosBridgeException.BadRequestException("Unterminated string literal in SQL query");
                }
                out.add(new Token(TokKind.STR, sb.toString()));
                continue;
            }
            if (c == '@') {
                int start = i;
                i++;
                while (i < n && isIdentChar(sql.charAt(i))) i++;
                if (i == start + 1) {
                    throw new CosmosBridgeException.BadRequestException("Invalid parameter '@'");
                }
                out.add(new Token(TokKind.PARAM, sql.substring(start, i)));
                continue;
            }
            if (c >= '0' && c <= '9') {
                int start = i;
                while (i < n && sql.charAt(i) >= '0' && sql.charAt(i) <= '9') i++;
                if (i < n && sql.charAt(i) == '.' && i + 1 < n
                        && sql.charAt(i + 1) >= '0' && sql.charAt(i + 1) <= '9') {
                    i++;
                    while (i < n && sql.charAt(i) >= '0' && sql.charAt(i) <= '9') i++;
                }
                if (i < n && (sql.charAt(i) == 'e' || sql.charAt(i) == 'E')) {
                    i++;
                    if (i < n && (sql.charAt(i) == '+' || sql.charAt(i) == '-')) i++;
                    if (i >= n || sql.charAt(i) < '0' || sql.charAt(i) > '9') {
                        throw new CosmosBridgeException.BadRequestException("Malformed scientific number in SQL");
                    }
                    while (i < n && sql.charAt(i) >= '0' && sql.charAt(i) <= '9') i++;
                }
                out.add(new Token(TokKind.NUM, sql.substring(start, i)));
                continue;
            }
            if (isIdentStart(c)) {
                int start = i;
                i++;
                while (i < n && isIdentChar(sql.charAt(i))) i++;
                out.add(new Token(TokKind.ID, sql.substring(start, i)));
                continue;
            }
            throw new CosmosBridgeException.BadRequestException("Unexpected character '" + c + "' in SQL query");
        }
        out.add(new Token(TokKind.EOF, ""));
        return out;
    }

    private static boolean isIdentStart(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == '$';
    }

    private static boolean isIdentChar(char c) {
        return isIdentStart(c) || (c >= '0' && c <= '9');
    }

    private static final class Parser {
        private final List<Token> toks;
        private int pos;

        Parser(List<Token> toks) {
            this.toks = toks;
        }

        Token peek() {
            return pos < toks.size() ? toks.get(pos) : new Token(TokKind.EOF, "");
        }

        Token next() {
            Token t = peek();
            if (pos < toks.size() - 1) pos++;
            return t;
        }

        boolean peekKw(String kw) {
            Token t = peek();
            return t.kind() == TokKind.ID && t.lit().equalsIgnoreCase(kw);
        }

        boolean matchKw(String kw) {
            if (peekKw(kw)) {
                pos++;
                return true;
            }
            return false;
        }

        Expr parseExpr() {
            return parseOr();
        }

        private Expr parseOr() {
            Expr left = parseAnd();
            while (matchKw("OR")) {
                left = new BinExpr("OR", left, parseAnd());
            }
            return left;
        }

        private Expr parseAnd() {
            Expr left = parseNot();
            while (matchKw("AND")) {
                left = new BinExpr("AND", left, parseNot());
            }
            return left;
        }

        private Expr parseNot() {
            if (matchKw("NOT")) {
                return new UnaryExpr("NOT", parseNot());
            }
            return parseCmp();
        }

        private Expr parseCmp() {
            Expr left = parseAdd();
            while (true) {
                if (peekKw("NOT") && pos + 1 < toks.size()) {
                    Token nxt = toks.get(pos + 1);
                    if (nxt.kind() == TokKind.ID
                            && (nxt.lit().equalsIgnoreCase("IN")
                                    || nxt.lit().equalsIgnoreCase("BETWEEN")
                                    || nxt.lit().equalsIgnoreCase("LIKE"))) {
                        next();
                        if (matchKw("IN")) {
                            left = new InExpr(left, parseInList(), true);
                            continue;
                        }
                        if (matchKw("BETWEEN")) {
                            Expr lo = parseAdd();
                            if (!matchKw("AND")) {
                                throw new CosmosBridgeException.BadRequestException("Expected AND in BETWEEN");
                            }
                            Expr hi = parseAdd();
                            left = new BetweenExpr(left, lo, hi, true);
                            continue;
                        }
                        if (matchKw("LIKE")) {
                            left = new UnaryExpr("NOT", new BinExpr("LIKE", left, parseAdd()));
                            continue;
                        }
                    }
                }
                if (matchKw("IN")) {
                    left = new InExpr(left, parseInList(), false);
                    continue;
                }
                if (matchKw("BETWEEN")) {
                    Expr lo = parseAdd();
                    if (!matchKw("AND")) {
                        throw new CosmosBridgeException.BadRequestException("Expected AND in BETWEEN");
                    }
                    Expr hi = parseAdd();
                    left = new BetweenExpr(left, lo, hi, false);
                    continue;
                }
                if (matchKw("LIKE")) {
                    left = new BinExpr("LIKE", left, parseAdd());
                    continue;
                }
                Token t = peek();
                if (t.kind() == TokKind.OP
                        && (t.lit().equals("=")
                                || t.lit().equals("!=")
                                || t.lit().equals("<>")
                                || t.lit().equals("<")
                                || t.lit().equals("<=")
                                || t.lit().equals(">")
                                || t.lit().equals(">="))) {
                    next();
                    String op = t.lit().equals("<>") ? "!=" : t.lit();
                    left = new BinExpr(op, left, parseAdd());
                    continue;
                }
                break;
            }
            return left;
        }

        private List<Expr> parseInList() {
            if (next().kind() != TokKind.LPAREN) {
                throw new CosmosBridgeException.BadRequestException("Expected '(' after IN");
            }
            List<Expr> list = new ArrayList<>();
            if (peek().kind() == TokKind.RPAREN) {
                next();
                return list;
            }
            while (true) {
                list.add(parseExpr());
                if (peek().kind() == TokKind.COMMA) {
                    next();
                    continue;
                }
                break;
            }
            if (next().kind() != TokKind.RPAREN) {
                throw new CosmosBridgeException.BadRequestException("Expected ')' after IN list");
            }
            return list;
        }

        private Expr parseAdd() {
            Expr left = parseMul();
            while (peek().kind() == TokKind.OP
                    && (peek().lit().equals("+")
                            || peek().lit().equals("-")
                            || peek().lit().equals("||")
                            || peek().lit().equals("??"))) {
                String op = next().lit();
                left = new BinExpr(op, left, parseMul());
            }
            return left;
        }

        private Expr parseMul() {
            Expr left = parseUnary();
            while (peek().kind() == TokKind.STAR
                    || (peek().kind() == TokKind.OP
                            && (peek().lit().equals("/") || peek().lit().equals("%")))) {
                String op = next().lit();
                left = new BinExpr(op, left, parseUnary());
            }
            return left;
        }

        private Expr parseUnary() {
            if (peek().kind() == TokKind.OP && (peek().lit().equals("-") || peek().lit().equals("+"))) {
                String op = next().lit();
                return new UnaryExpr(op, parseUnary());
            }
            return parsePrimary();
        }

        private Expr parsePrimary() {
            Token t = peek();
            Expr expr;
            switch (t.kind()) {
                case LPAREN -> {
                    next();
                    expr = parseExpr();
                    if (next().kind() != TokKind.RPAREN) {
                        throw new CosmosBridgeException.BadRequestException("Expected ')' in SQL expression");
                    }
                }
                case STR -> {
                    next();
                    expr = new LitExpr(t.lit());
                }
                case NUM -> {
                    next();
                    expr = new LitExpr(parseNumericLiteral(t.lit()));
                }
                case PARAM -> {
                    next();
                    expr = new ParamExpr(t.lit());
                }
                case ID -> {
                    next();
                    String up = t.lit().toUpperCase();
                    if ("TRUE".equals(up)) {
                        expr = new LitExpr(Boolean.TRUE);
                    } else if ("FALSE".equals(up)) {
                        expr = new LitExpr(Boolean.FALSE);
                    } else if ("NULL".equals(up)) {
                        expr = new LitExpr(null);
                    } else if (peek().kind() == TokKind.LPAREN) {
                        next();
                        List<Expr> args = new ArrayList<>();
                        if (peek().kind() != TokKind.RPAREN) {
                            while (true) {
                                args.add(parseExpr());
                                if (peek().kind() == TokKind.COMMA) {
                                    next();
                                    continue;
                                }
                                break;
                            }
                        }
                        if (next().kind() != TokKind.RPAREN) {
                            throw new CosmosBridgeException.BadRequestException("Expected ')' after " + t.lit());
                        }
                        expr = new CallExpr(up, args);
                    } else {
                        expr = new IdentExpr(t.lit());
                    }
                }
                default -> throw new CosmosBridgeException.BadRequestException(
                        "Unexpected token '" + t.lit() + "' in SQL expression");
            }
            while (true) {
                if (peek().kind() == TokKind.DOT) {
                    next();
                    Token ft = next();
                    if (ft.kind() != TokKind.ID) {
                        throw new CosmosBridgeException.BadRequestException("Expected field name after '.'");
                    }
                    if (COSMOS_RESERVED_KEYWORDS.contains(ft.lit().toUpperCase(java.util.Locale.ROOT))) {
                        throw new CosmosBridgeException.BadRequestException(
                                "Reserved keyword '" + ft.lit() + "' after '.' must be bracket-quoted");
                    }
                    expr = new MemberExpr(expr, ft.lit());
                } else if (peek().kind() == TokKind.LBRACKET) {
                    next();
                    Expr idx = parseExpr();
                    if (next().kind() != TokKind.RBRACKET) {
                        throw new CosmosBridgeException.BadRequestException("Expected ']'");
                    }
                    expr = new IndexExpr(expr, idx);
                } else {
                    break;
                }
            }
            return expr;
        }
    }

    private static void validateAst(Expr e) {
        switch (e) {
            case CallExpr ce -> {
                if (!SUPPORTED_FUNCS.contains(ce.name())) {
                    throw new CosmosBridgeException.BadRequestException(
                            "Unsupported Cosmos SQL function: " + ce.name());
                }
                for (Expr a : ce.args()) validateAst(a);
            }
            case BinExpr be -> {
                validateAst(be.left());
                validateAst(be.right());
            }
            case UnaryExpr ue -> validateAst(ue.expr());
            case MemberExpr me -> validateAst(me.obj());
            case IndexExpr ie -> {
                validateAst(ie.obj());
                validateAst(ie.idx());
            }
            case InExpr ine -> {
                validateAst(ine.left());
                for (Expr el : ine.list()) validateAst(el);
            }
            case BetweenExpr bte -> {
                validateAst(bte.expr());
                validateAst(bte.low());
                validateAst(bte.high());
            }
            default -> {}
        }
    }

    static boolean evalPredicate(String exprStr, Map<String, Object> env, Map<String, Object> params) {
        Parser p = new Parser(tokenize(exprStr));
        Expr ast = p.parseExpr();
        if (p.peek().kind() != TokKind.EOF) {
            throw new CosmosBridgeException.BadRequestException(
                    "Unexpected token '" + p.peek().lit() + "' in SQL WHERE clause");
        }
        validateAst(ast);
        return isTruthy(evalExpr(ast, env, params));
    }

    static List<Object> executeQuery(
            String query, List<Map<String, Object>> docs, Map<String, Object> params) {
        Map<String, Object> pmap = params != null ? params : Map.of();
        Parser p = new Parser(tokenize(query));
        if (!p.matchKw("SELECT")) {
            throw new CosmosBridgeException.BadRequestException("Unsupported query (expected SELECT): " + query);
        }
        Integer topN = null;
        if (p.matchKw("TOP")) {
            topN = parseNonNegativeInt(p.next(), "TOP");
        }
        boolean isValue = false;
        boolean selectStar = false;
        Expr valueExpr = null;
        List<ProjItem> projections = new ArrayList<>();
        if (p.matchKw("VALUE")) {
            isValue = true;
            valueExpr = p.parseExpr();
            validateAst(valueExpr);
        } else if (p.peek().kind() == TokKind.STAR) {
            p.next();
            selectStar = true;
        } else {
            while (true) {
                Expr pe = p.parseExpr();
                validateAst(pe);
                String alias = "";
                if (p.matchKw("AS")) {
                    Token ak = p.next();
                    if (ak.kind() != TokKind.ID) {
                        throw new CosmosBridgeException.BadRequestException("Expected alias after AS");
                    }
                    alias = ak.lit();
                } else if (p.peek().kind() == TokKind.ID
                        && !p.peekKw("FROM")
                        && !p.peekKw("WHERE")
                        && !p.peekKw("ORDER")
                        && !p.peekKw("GROUP")
                        && !p.peekKw("OFFSET")
                        && !p.peekKw("JOIN")) {
                    alias = p.next().lit();
                }
                projections.add(new ProjItem(pe, alias));
                if (p.peek().kind() == TokKind.COMMA) {
                    p.next();
                    continue;
                }
                break;
            }
        }

        String rootAlias = "c";
        if (p.matchKw("FROM")) {
            Token rt = p.next();
            if (rt.kind() != TokKind.ID) {
                throw new CosmosBridgeException.BadRequestException("Expected root alias after FROM");
            }
            rootAlias = rt.lit();
            if (p.peek().kind() == TokKind.ID
                    && !p.peekKw("JOIN")
                    && !p.peekKw("WHERE")
                    && !p.peekKw("ORDER")
                    && !p.peekKw("GROUP")
                    && !p.peekKw("OFFSET")) {
                rootAlias = p.next().lit();
            }
        }

        List<JoinClause> joins = new ArrayList<>();
        while (p.matchKw("JOIN")) {
            Token jt = p.next();
            if (jt.kind() != TokKind.ID || !p.matchKw("IN")) {
                throw new CosmosBridgeException.BadRequestException("Expected JOIN <alias> IN <path>");
            }
            Expr path = p.parseExpr();
            validateAst(path);
            joins.add(new JoinClause(jt.lit(), path));
        }

        Expr whereAst = null;
        if (p.matchKw("WHERE")) {
            whereAst = p.parseExpr();
            validateAst(whereAst);
        }

        List<OrderByClause> orderBy = new ArrayList<>();
        if (p.matchKw("ORDER")) {
            if (!p.matchKw("BY")) {
                throw new CosmosBridgeException.BadRequestException("Expected BY after ORDER");
            }
            while (true) {
                Expr oe = p.parseExpr();
                validateAst(oe);
                boolean desc = false;
                if (p.matchKw("DESC")) desc = true;
                else p.matchKw("ASC");
                orderBy.add(new OrderByClause(oe, desc));
                if (p.peek().kind() == TokKind.COMMA) {
                    p.next();
                    continue;
                }
                break;
            }
        }

        Integer offsetN = null;
        Integer limitN = null;
        if (p.matchKw("OFFSET")) {
            offsetN = parseNonNegativeInt(p.next(), "OFFSET");
            if (p.matchKw("LIMIT")) {
                limitN = parseNonNegativeInt(p.next(), "LIMIT");
            }
        }

        if (p.peek().kind() != TokKind.EOF) {
            throw new CosmosBridgeException.BadRequestException(
                    "Unexpected token '" + p.peek().lit() + "' in SQL query");
        }

        List<Map<String, Object>> envs = new ArrayList<>();
        for (Map<String, Object> d : docs) {
            List<Map<String, Object>> rowEnvs = List.of(Map.of(rootAlias, d));
            for (JoinClause jc : joins) {
                List<Map<String, Object>> nextEnvs = new ArrayList<>();
                for (Map<String, Object> cur : rowEnvs) {
                    Object arrObj = evalExpr(jc.path(), cur, pmap);
                    if (arrObj instanceof List<?> list) {
                        for (Object el : list) {
                            Map<String, Object> nb = new LinkedHashMap<>(cur);
                            nb.put(jc.alias(), el);
                            nextEnvs.add(nb);
                        }
                    }
                }
                rowEnvs = nextEnvs;
            }
            envs.addAll(rowEnvs);
        }

        List<Map<String, Object>> filtered = new ArrayList<>();
        for (Map<String, Object> env : envs) {
            if (whereAst == null || isTruthy(evalExpr(whereAst, env, pmap))) {
                filtered.add(env);
            }
        }

        if (!orderBy.isEmpty()) {
            filtered.sort((a, b) -> {
                for (OrderByClause ob : orderBy) {
                    Integer c = compareSqlValues(evalExpr(ob.expr(), a, pmap), evalExpr(ob.expr(), b, pmap));
                    if (c != null && c != 0) {
                        return ob.desc() ? -c : c;
                    }
                }
                return 0;
            });
        }

        List<Object> out = new ArrayList<>();
        for (Map<String, Object> env : filtered) {
            if (isValue && valueExpr != null) {
                Object v = evalExpr(valueExpr, env, pmap);
                if (v != UNDEF) out.add(CosmosCodec.deepClone(v));
            } else if (selectStar) {
                out.add(CosmosCodec.deepClone(env.get(rootAlias)));
            } else {
                Map<String, Object> row = new LinkedHashMap<>();
                for (int i = 0; i < projections.size(); i++) {
                    ProjItem proj = projections.get(i);
                    Object v = evalExpr(proj.expr(), env, pmap);
                    if (v != UNDEF) {
                        row.put(projectionName(proj, i), CosmosCodec.deepClone(v));
                    }
                }
                out.add(row);
            }
        }

        if (topN != null && topN < out.size()) {
            out = new ArrayList<>(out.subList(0, topN));
        }
        if (offsetN != null) {
            if (offsetN >= out.size()) return List.of();
            out = new ArrayList<>(out.subList(offsetN, out.size()));
        }
        if (limitN != null && limitN < out.size()) {
            out = new ArrayList<>(out.subList(0, limitN));
        }
        return out;
    }

    private static Object parseNumericLiteral(String lit) {
        if (!lit.contains(".") && !lit.contains("e") && !lit.contains("E")) {
            try {
                return Long.parseLong(lit);
            } catch (NumberFormatException ignored) {
                // Fall through to finite Double parsing for >64-bit integer literals.
            }
        }
        try {
            double d = Double.parseDouble(lit);
            if (!Double.isFinite(d)) {
                throw new CosmosBridgeException.BadRequestException("Numeric literal out of range: '" + lit + "'");
            }
            return d;
        } catch (NumberFormatException ex) {
            throw new CosmosBridgeException.BadRequestException("Invalid numeric literal: '" + lit + "'");
        }
    }

    private static int parseNonNegativeInt(Token t, String clause) {
        if (t.kind() != TokKind.NUM) {
            throw new CosmosBridgeException.BadRequestException("Expected non-negative integer after " + clause);
        }
        if (isAsciiDigits(t.lit())) {
            try {
                return Integer.parseInt(t.lit());
            } catch (NumberFormatException ex) {
                throw new CosmosBridgeException.BadRequestException("Integer out of range after " + clause);
            }
        }
        try {
            double d = Double.parseDouble(t.lit());
            if (!Double.isFinite(d) || d < 0 || d > Integer.MAX_VALUE || Math.rint(d) != d) {
                throw new CosmosBridgeException.BadRequestException("Expected non-negative integer after " + clause);
            }
            return (int) d;
        } catch (NumberFormatException ex) {
            throw new CosmosBridgeException.BadRequestException("Expected non-negative integer after " + clause);
        }
    }

    private static boolean isAsciiDigits(String s) {
        if (s == null || s.isEmpty()) {
            return false;
        }
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < '0' || c > '9') {
                return false;
            }
        }
        return true;
    }

    private static String projectionName(ProjItem proj, int idx) {
        if (!proj.alias().isEmpty()) return proj.alias();
        if (proj.expr() instanceof MemberExpr me) return me.field();
        if (proj.expr() instanceof IdentExpr ie) return ie.name();
        return "$" + (idx + 1);
    }

    private static Object evalExpr(Expr expr, Map<String, Object> env, Map<String, Object> params) {
        return switch (expr) {
            case LitExpr le -> le.val();
            case ParamExpr pe -> params.containsKey(pe.name()) ? params.get(pe.name()) : UNDEF;
            case IdentExpr ie -> env.containsKey(ie.name()) ? env.get(ie.name()) : UNDEF;
            case MemberExpr me -> {
                Object obj = evalExpr(me.obj(), env, params);
                if (obj instanceof Map<?, ?> m && m.containsKey(me.field())) {
                    yield m.get(me.field());
                }
                yield UNDEF;
            }
            case IndexExpr ie -> {
                Object obj = evalExpr(ie.obj(), env, params);
                Object idx = evalExpr(ie.idx(), env, params);
                if (obj instanceof List<?> list && idx instanceof Number n && Math.rint(n.doubleValue()) == n.doubleValue()) {
                    int k = n.intValue();
                    yield (k >= 0 && k < list.size()) ? list.get(k) : UNDEF;
                }
                if (obj instanceof Map<?, ?> m && idx instanceof String s && m.containsKey(s)) {
                    yield m.get(s);
                }
                yield UNDEF;
            }
            case UnaryExpr ue -> {
                Object v = evalExpr(ue.expr(), env, params);
                if ("NOT".equals(ue.op())) {
                    yield v == UNDEF ? UNDEF : !isTruthy(v);
                }
                if ("-".equals(ue.op()) && v instanceof Number n) {
                    yield (v instanceof Long || v instanceof Integer) ? -n.longValue() : -n.doubleValue();
                }
                yield "+".equals(ue.op()) ? v : UNDEF;
            }
            case BinExpr be -> evalBin(be, env, params);
            case InExpr ine -> {
                Object lv = evalExpr(ine.left(), env, params);
                if (lv == UNDEF) yield Boolean.FALSE;
                boolean matched = false;
                for (Expr el : ine.list()) {
                    if (sqlValuesEqual(lv, evalExpr(el, env, params))) {
                        matched = true;
                        break;
                    }
                }
                yield ine.not() ? !matched : matched;
            }
            case BetweenExpr bte -> {
                Object ev = evalExpr(bte.expr(), env, params);
                Object lo = evalExpr(bte.low(), env, params);
                Object hi = evalExpr(bte.high(), env, params);
                Integer c1 = compareSqlValues(ev, lo);
                Integer c2 = compareSqlValues(ev, hi);
                if (c1 == null || c2 == null) yield Boolean.FALSE;
                boolean inR = c1 >= 0 && c2 <= 0;
                yield bte.not() ? !inR : inR;
            }
            case CallExpr ce -> evalCall(ce, env, params);
        };
    }

    private static Object evalBin(BinExpr be, Map<String, Object> env, Map<String, Object> params) {
        switch (be.op()) {
            case "AND" -> { return isTruthy(evalExpr(be.left(), env, params)) && isTruthy(evalExpr(be.right(), env, params)); }
            case "OR" -> { return isTruthy(evalExpr(be.left(), env, params)) || isTruthy(evalExpr(be.right(), env, params)); }
            case "??" -> {
                Object lv = evalExpr(be.left(), env, params);
                return lv != UNDEF ? lv : evalExpr(be.right(), env, params);
            }
            default -> {}
        }
        Object lv = evalExpr(be.left(), env, params);
        Object rv = evalExpr(be.right(), env, params);
        if (lv == UNDEF || rv == UNDEF) return UNDEF;
        return switch (be.op()) {
            case "=" -> sqlValuesEqual(lv, rv);
            case "!=" -> !sqlValuesEqual(lv, rv);
            case "<", "<=", ">", ">=" -> {
                Integer c = compareSqlValues(lv, rv);
                if (c == null) yield UNDEF;
                yield switch (be.op()) {
                    case "<" -> c < 0;
                    case "<=" -> c <= 0;
                    case ">" -> c > 0;
                    default -> c >= 0;
                };
            }
            case "||" -> String.valueOf(lv) + String.valueOf(rv);
            case "LIKE" -> (lv instanceof String ls && rv instanceof String rs) && matchLike(ls, rs);
            case "+", "-", "*", "/", "%" -> {
                if (!(lv instanceof Number ln) || !(rv instanceof Number rn)) yield UNDEF;
                double a = ln.doubleValue();
                double b = rn.doubleValue();
                yield switch (be.op()) {
                    case "+" -> a + b;
                    case "-" -> a - b;
                    case "*" -> a * b;
                    case "/" -> b == 0.0 ? UNDEF : a / b;
                    case "%" -> b == 0.0 ? UNDEF : a % b;
                    default -> UNDEF;
                };
            }
            default -> UNDEF;
        };
    }

    private static Object evalCall(CallExpr ce, Map<String, Object> env, Map<String, Object> params) {
        List<Expr> args = ce.args();
        return switch (ce.name()) {
            case "IS_DEFINED" -> !args.isEmpty() && evalExpr(args.get(0), env, params) != UNDEF;
            case "IS_NULL" -> !args.isEmpty() && evalExpr(args.get(0), env, params) == null;
            case "IS_BOOL" -> !args.isEmpty() && evalExpr(args.get(0), env, params) instanceof Boolean;
            case "IS_NUMBER" -> !args.isEmpty() && evalExpr(args.get(0), env, params) instanceof Number;
            case "IS_STRING" -> !args.isEmpty() && evalExpr(args.get(0), env, params) instanceof String;
            case "IS_ARRAY" -> !args.isEmpty() && evalExpr(args.get(0), env, params) instanceof List<?>;
            case "IS_OBJECT" -> !args.isEmpty() && evalExpr(args.get(0), env, params) instanceof Map<?, ?>;
            case "ARRAY_CONTAINS" -> {
                if (args.size() < 2) yield Boolean.FALSE;
                Object arrObj = evalExpr(args.get(0), env, params);
                Object tgt = evalExpr(args.get(1), env, params);
                if (!(arrObj instanceof List<?> list) || tgt == UNDEF) yield Boolean.FALSE;
                boolean partial = args.size() >= 3 && isTruthy(evalExpr(args.get(2), env, params));
                for (Object el : list) {
                    if (partial && tgt instanceof Map<?, ?> tm && el instanceof Map<?, ?> em) {
                        boolean allMatch = true;
                        for (Map.Entry<?, ?> e : tm.entrySet()) {
                            if (!em.containsKey(e.getKey()) || !sqlValuesEqual(em.get(e.getKey()), e.getValue())) {
                                allMatch = false;
                                break;
                            }
                        }
                        if (allMatch) yield Boolean.TRUE;
                    } else if (sqlValuesEqual(el, tgt)) {
                        yield Boolean.TRUE;
                    }
                }
                yield Boolean.FALSE;
            }
            case "ARRAY_LENGTH" -> !args.isEmpty() && evalExpr(args.get(0), env, params) instanceof List<?> l
                    ? (long) l.size() : UNDEF;
            case "LENGTH" -> {
                if (args.isEmpty()) yield UNDEF;
                Object v = evalExpr(args.get(0), env, params);
                if (v instanceof String s) yield (long) s.codePointCount(0, s.length());
                yield UNDEF;
            }
            case "STARTSWITH", "ENDSWITH", "CONTAINS", "STRINGEQUALS" -> {
                if (args.size() < 2) yield Boolean.FALSE;
                Object o1 = evalExpr(args.get(0), env, params);
                Object o2 = evalExpr(args.get(1), env, params);
                if (!(o1 instanceof String s1) || !(o2 instanceof String s2)) yield Boolean.FALSE;
                boolean ic = args.size() >= 3 && isTruthy(evalExpr(args.get(2), env, params));
                String a = ic ? s1.toLowerCase() : s1;
                String b = ic ? s2.toLowerCase() : s2;
                yield switch (ce.name()) {
                    case "STARTSWITH" -> a.startsWith(b);
                    case "ENDSWITH" -> a.endsWith(b);
                    case "CONTAINS" -> a.contains(b);
                    default -> a.equals(b);
                };
            }
            case "LOWER" -> !args.isEmpty() && evalExpr(args.get(0), env, params) instanceof String s
                    ? s.toLowerCase() : UNDEF;
            case "UPPER" -> !args.isEmpty() && evalExpr(args.get(0), env, params) instanceof String s
                    ? s.toUpperCase() : UNDEF;
            case "TRIM" -> !args.isEmpty() && evalExpr(args.get(0), env, params) instanceof String s
                    ? s.trim() : UNDEF;
            default -> UNDEF;
        };
    }

    private static boolean matchLike(String s, String pattern) {
        StringBuilder sb = new StringBuilder("^");
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (c == '%') sb.append(".*");
            else if (c == '_') sb.append('.');
            else sb.append(Pattern.quote(String.valueOf(c)));
        }
        sb.append('$');
        return Pattern.compile(sb.toString()).matcher(s).matches();
    }

    private static boolean isTruthy(Object v) {
        if (v == UNDEF || v == null) return false;
        if (v instanceof Boolean b) return b;
        if (v instanceof Number n) return n.doubleValue() != 0.0;
        if (v instanceof String s) return !s.isEmpty();
        return true;
    }

    private static boolean isIntegralNumber(Object v) {
        return v instanceof Byte || v instanceof Short || v instanceof Integer || v instanceof Long;
    }

    private static boolean sqlValuesEqual(Object a, Object b) {
        if (a == UNDEF || b == UNDEF) return false;
        if (a == null && b == null) return true;
        if (a == null || b == null) return false;
        if (isIntegralNumber(a) && isIntegralNumber(b)) {
            return ((Number) a).longValue() == ((Number) b).longValue();
        }
        if (a instanceof Number na && b instanceof Number nb) {
            return Double.compare(na.doubleValue(), nb.doubleValue()) == 0;
        }
        return a.equals(b);
    }

    private static Integer compareSqlValues(Object a, Object b) {
        if (a == UNDEF || b == UNDEF || a == null || b == null) return null;
        if (isIntegralNumber(a) && isIntegralNumber(b)) {
            return Long.compare(((Number) a).longValue(), ((Number) b).longValue());
        }
        if (a instanceof Number na && b instanceof Number nb) {
            return Double.compare(na.doubleValue(), nb.doubleValue());
        }
        if (a instanceof String sa && b instanceof String sb) {
            return sa.compareTo(sb);
        }
        return null;
    }
}
