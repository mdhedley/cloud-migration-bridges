package io.github.mdhedley.cloudmigrationbridges.aws.sqssns;

import io.github.mdhedley.cloudmigrationbridges.core.wasm.BatchCodec;
import io.github.mdhedley.cloudmigrationbridges.core.wasm.WasmKernelClient;
import io.github.mdhedley.cloudmigrationbridges.core.wasm.WasmKernelException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * AWS SNS FilterPolicy evaluator and Cloud Pub/Sub subscription filter compiler
 * delegated to the shared {@code bridge-kernel.wasm} ({@code eval_sns_filter}).
 */
public final class SnsFilterPolicy {
    public static final int MAX_PUBSUB_FILTER_BYTES = 256;

    private SnsFilterPolicy() {}

    public static boolean matchesFilterPolicy(
            String policyJson, Map<String, MessageAttributeValue> attributes, String body, String scope) {
        if (policyJson == null || policyJson.isBlank()) {
            return true;
        }
        try {
            return WasmKernelClient.shared().evalSnsMatch(
                    BatchCodec.RawJson.of(policyJson),
                    normalizeScope(scope),
                    body == null ? "" : body,
                    convertAttributes(attributes));
        } catch (WasmKernelException | IllegalArgumentException ex) {
            return false;
        }
    }

    public static boolean matchesFilterPolicy(
            Map<String, Object> policy, Map<String, ?> attributes, String body, String scope) {
        if (policy == null || policy.isEmpty()) {
            return true;
        }
        try {
            return WasmKernelClient.shared().evalSnsMatch(
                    policy,
                    normalizeScope(scope),
                    body == null ? "" : body,
                    convertAttributes(attributes));
        } catch (WasmKernelException | IllegalArgumentException ex) {
            return false;
        }
    }

    public static int[] matchesFilterPolicyBatch(
            String policyJson, List<Map<String, Object>> messages, String scope) {
        if (messages == null || messages.isEmpty()) {
            return new int[0];
        }
        if (policyJson == null || policyJson.isBlank()) {
            int[] all = new int[messages.size()];
            for (int i = 0; i < all.length; i++) {
                all[i] = i;
            }
            return all;
        }
        return WasmKernelClient.shared().evalSnsBatch(
                BatchCodec.RawJson.of(policyJson), normalizeScope(scope), messages);
    }

    public static String compilePubSubFilter(String policyJson) {
        return compilePubSubFilter(policyJson, "MessageAttributes");
    }

    public static String compilePubSubFilter(String policyJson, String scope) {
        if (policyJson == null || policyJson.isBlank() || "MessageBody".equals(scope)) {
            return "";
        }
        try {
            WasmKernelClient.CompiledFilter res = WasmKernelClient.shared().evalSnsCompile(
                    BatchCodec.RawJson.of(policyJson), normalizeScope(scope));
            return res.ok() ? res.compiled() : "";
        } catch (WasmKernelException | IllegalArgumentException ex) {
            return "";
        }
    }

    public static String compilePubSubFilter(Map<String, Object> policy) {
        return compilePubSubFilter(policy, "MessageAttributes");
    }

    public static String compilePubSubFilter(Map<String, Object> policy, String scope) {
        if (policy == null || policy.isEmpty() || "MessageBody".equals(scope)) {
            return "";
        }
        try {
            WasmKernelClient.CompiledFilter res =
                    WasmKernelClient.shared().evalSnsCompile(policy, normalizeScope(scope));
            return res.ok() ? res.compiled() : "";
        } catch (WasmKernelException | IllegalArgumentException ex) {
            return "";
        }
    }

    public static String normalizeName(String name) {
        return name == null ? "" : name.trim().toLowerCase(Locale.ROOT);
    }

    private static String normalizeScope(String scope) {
        return (scope == null || scope.isBlank()) ? "MessageAttributes" : scope;
    }

    private static Map<String, Object> convertAttributes(Map<String, ?> attributes) {
        if (attributes == null || attributes.isEmpty()) {
            return Map.of();
        }
        Map<String, Object> out = new LinkedHashMap<>(attributes.size());
        for (Map.Entry<String, ?> e : attributes.entrySet()) {
            Object v = e.getValue();
            if (v instanceof MessageAttributeValue mav) {
                Map<String, Object> m = new LinkedHashMap<>();
                if (mav.dataType() != null) {
                    m.put("DataType", mav.dataType());
                }
                if (mav.stringValue() != null) {
                    m.put("StringValue", mav.stringValue());
                }
                if (mav.binaryValue() != null) {
                    m.put("BinaryValue", mav.binaryValue());
                }
                out.put(e.getKey(), m);
            } else {
                out.put(e.getKey(), v);
            }
        }
        return out;
    }
}
