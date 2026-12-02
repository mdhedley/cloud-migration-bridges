package io.github.mdhedley.cloudmigrationbridges.azure.servicebus;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ServiceBusRuleEvaluatorTest {

    @Test
    void sql92FiltersCorrelationFiltersActionsAndPubSubCompilation() {
        ServiceBusMessage goldOrder = ServiceBusMessage.builder("{\"total\":150}")
                .messageId("msg-1")
                .subject("order.created")
                .contentType("application/json")
                .correlationId("corr-99")
                .sessionId("sess-7")
                .applicationProperty("tier", "gold")
                .applicationProperty("amount", 150L)
                .applicationProperty("region", "us-east")
                .build();

        assertTrue(ServiceBusRuleEvaluator.matchesSqlFilter(
                "sys.Label LIKE 'order.%' AND user.tier = 'gold' AND amount >= 100 AND amount <= 200 AND region IN ('us-east', 'eu-west')",
                goldOrder));
        assertFalse(ServiceBusRuleEvaluator.matchesSqlFilter(
                "user.tier = 'silver' OR amount < 50", goldOrder));

        assertTrue(ServiceBusRuleEvaluator.matchesCorrelationFilter(
                Map.of(
                        "subject", "order.created",
                        "correlationId", "corr-99",
                        "properties", Map.of("tier", "gold")),
                goldOrder));
        assertFalse(ServiceBusRuleEvaluator.matchesCorrelationFilter(
                Map.of("subject", "order.cancelled"),
                goldOrder));

        Map<String, Object> msg2 = Map.of(
                "messageId", "msg-2",
                "subject", "order.paid",
                "appProperties", Map.of("tier", "silver", "amount", 40L));
        int[] batchMatched = ServiceBusRuleEvaluator.evalSqlFilterBatch(
                "amount >= 100",
                List.of(ServiceBusRuleEvaluator.messageToMap(goldOrder), msg2));
        assertArrayEquals(new int[] {0}, batchMatched);

        Map<String, Object> updated = ServiceBusRuleEvaluator.applyRuleAction(
                "SET processed = TRUE; SET discount = 15; REMOVE region", goldOrder);
        @SuppressWarnings("unchecked")
        Map<String, Object> appProps = (Map<String, Object>) updated.get("appProperties");
        assertNotNull(appProps);
        assertEquals(Boolean.TRUE, appProps.get("processed"));
        assertEquals(15L, ((Number) appProps.get("discount")).longValue());
        assertFalse(appProps.containsKey("region"));

        String compiledSql = ServiceBusRuleEvaluator.compileSqlFilterToPubSub(
                "user.tier = 'gold' AND sys.CorrelationId = 'corr-99'");
        assertFalse(compiledSql.isEmpty());
        assertTrue(compiledSql.contains("gold"));

        String compiledCorr = ServiceBusRuleEvaluator.compileCorrelationFilterToPubSub(
                Map.of("subject", "order.created", "properties", Map.of("tier", "gold")));
        assertFalse(compiledCorr.isEmpty());
        assertTrue(compiledCorr.contains("order.created"));
    }
}
