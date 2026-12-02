package io.github.mdhedley.cloudmigrationbridges.azure.servicebus;

import io.github.mdhedley.cloudmigrationbridges.core.wasm.BatchCodec;
import io.github.mdhedley.cloudmigrationbridges.core.wasm.WasmKernelClient;
import io.github.mdhedley.cloudmigrationbridges.core.wasm.WasmKernelException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Azure Service Bus SQL-92 filter, {@code CorrelationFilter}, {@code SqlRuleAction}, and
 * Cloud Pub/Sub subscription filter compiler backed by {@code bridge-kernel.wasm} ({@code eval_sb_sql_filter}).
 */
public final class ServiceBusRuleEvaluator {
    private ServiceBusRuleEvaluator() {}

    public static Map<String, Object> messageToMap(ServiceBusMessage msg) {
        Objects.requireNonNull(msg, "msg must not be null");
        Map<String, Object> m = new LinkedHashMap<>();
        if (msg.messageId() != null) {
            m.put("messageId", msg.messageId());
        }
        if (msg.contentType() != null) {
            m.put("contentType", msg.contentType());
        }
        if (msg.subject() != null) {
            m.put("subject", msg.subject());
        }
        if (msg.correlationId() != null) {
            m.put("correlationId", msg.correlationId());
        }
        if (msg.sessionId() != null) {
            m.put("sessionId", msg.sessionId());
        }
        if (msg.replyTo() != null) {
            m.put("replyTo", msg.replyTo());
        }
        if (msg.to() != null) {
            m.put("to", msg.to());
        }
        if (msg.partitionKey() != null) {
            m.put("partitionKey", msg.partitionKey());
        }
        m.put("body", msg.body());
        if (!msg.applicationProperties().isEmpty()) {
            m.put("appProperties", msg.applicationProperties());
        }
        return m;
    }

    public static boolean matchesSqlFilter(String sqlExpression, ServiceBusMessage message) {
        return matchesSqlFilter(sqlExpression, messageToMap(message));
    }

    public static boolean matchesSqlFilter(String sqlExpression, Map<String, Object> message) {
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("op", "match");
        req.put("expr", sqlExpression == null ? "" : sqlExpression);
        req.put("message", message == null ? Map.of() : message);
        try {
            return WasmKernelClient.shared().evalSbSqlMatch(req);
        } catch (WasmKernelException ex) {
            throw mapKernelException(ex);
        }
    }

    public static boolean matchesCorrelationFilter(
            Map<String, Object> correlationFilter, ServiceBusMessage message) {
        return matchesCorrelationFilter(correlationFilter, messageToMap(message));
    }

    public static boolean matchesCorrelationFilter(
            Map<String, Object> correlationFilter, Map<String, Object> message) {
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("op", "match");
        req.put("filterType", "CorrelationFilter");
        req.put("correlationFilter", correlationFilter == null ? Map.of() : correlationFilter);
        req.put("message", message == null ? Map.of() : message);
        try {
            return WasmKernelClient.shared().evalSbSqlMatch(req);
        } catch (WasmKernelException ex) {
            throw mapKernelException(ex);
        }
    }

    public static boolean matchesRule(Map<String, Object> rule, Map<String, Object> message) {
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("op", "match");
        req.put("rule", rule == null ? Map.of() : rule);
        req.put("message", message == null ? Map.of() : message);
        try {
            return WasmKernelClient.shared().evalSbSqlMatch(req);
        } catch (WasmKernelException ex) {
            throw mapKernelException(ex);
        }
    }

    public static int[] evalSqlFilterBatch(String sqlExpression, List<Map<String, Object>> messages) {
        if (messages == null || messages.isEmpty()) {
            return new int[0];
        }
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("op", "batch");
        req.put("expr", sqlExpression == null ? "" : sqlExpression);
        req.put("messages", BatchCodec.encodeBatch(messages));
        try {
            return WasmKernelClient.shared().evalSbSqlBatch(req);
        } catch (WasmKernelException ex) {
            throw mapKernelException(ex);
        }
    }

    public static Map<String, Object> applyRuleAction(String actionExpression, ServiceBusMessage message) {
        return applyRuleAction(actionExpression, messageToMap(message));
    }

    public static Map<String, Object> applyRuleAction(String actionExpression, Map<String, Object> message) {
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("op", "action");
        req.put("action", actionExpression == null ? "" : actionExpression);
        req.put("message", message == null ? Map.of() : message);
        try {
            return WasmKernelClient.shared().evalSbSqlAction(req);
        } catch (WasmKernelException ex) {
            throw mapKernelException(ex);
        }
    }

    public static String compileSqlFilterToPubSub(String sqlExpression) {
        if (sqlExpression == null || sqlExpression.isBlank()) {
            return "";
        }
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("op", "compile");
        req.put("expr", sqlExpression);
        try {
            WasmKernelClient.CompiledFilter res = WasmKernelClient.shared().evalSbSqlCompile(req);
            return res.ok() ? res.compiled() : "";
        } catch (WasmKernelException ex) {
            throw mapKernelException(ex);
        }
    }

    public static String compileCorrelationFilterToPubSub(Map<String, Object> correlationFilter) {
        if (correlationFilter == null || correlationFilter.isEmpty()) {
            return "";
        }
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("op", "compile");
        req.put("filterType", "CorrelationFilter");
        req.put("correlationFilter", correlationFilter);
        try {
            WasmKernelClient.CompiledFilter res = WasmKernelClient.shared().evalSbSqlCompile(req);
            return res.ok() ? res.compiled() : "";
        } catch (WasmKernelException ex) {
            throw mapKernelException(ex);
        }
    }

    private static RuntimeException mapKernelException(WasmKernelException ex) {
        if (ex.httpStatus() == 400) {
            return new ServiceBusBridgeException.InvalidArgumentException(ex.getMessage(), ex);
        }
        return new ServiceBusBridgeException(ex.code(), ex.getMessage(), ex.httpStatus(), ex);
    }
}
