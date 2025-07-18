package com.connectdevkit.testkit.assertions;

import com.connectdevkit.testkit.ConnectTestCluster;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Fluent assertion helpers for validating Kafka Connect connector behaviour in tests.
 *
 * <p>Usage:</p>
 * <pre>{@code
 * ConnectorAssertions.assertConnectorRunning(cluster, "my-connector");
 * ConnectorAssertions.assertTopicHasRecords(cluster, "output-topic", 5);
 * ConnectorAssertions.assertConnectorFailed(cluster, "bad-connector", "NullPointerException");
 * }</pre>
 */
public final class ConnectorAssertions {

    private ConnectorAssertions() {
        // utility class - no instantiation
    }

    // ---- Connector state assertions ----

    /**
     * Assert that a connector is in the RUNNING state.
     * Polls for up to 30 seconds before failing.
     */
    public static void assertConnectorRunning(ConnectTestCluster cluster, String connectorName) {
        assertConnectorInState(cluster, connectorName, "RUNNING", 30_000);
    }

    /**
     * Assert that a connector is in the RUNNING state within the given timeout.
     */
    public static void assertConnectorRunning(ConnectTestCluster cluster, String connectorName,
                                               long timeoutMs) {
        assertConnectorInState(cluster, connectorName, "RUNNING", timeoutMs);
    }

    /**
     * Assert that a connector is in the FAILED state.
     */
    public static void assertConnectorFailed(ConnectTestCluster cluster, String connectorName) {
        Map<String, Object> status = cluster.getConnectorStatus(connectorName);
        assertEquals("FAILED", status.get("state"),
                "Connector " + connectorName + " should be FAILED but was: " + status.get("state"));
    }

    /**
     * Assert that a connector is in the FAILED state and the trace contains the expected message.
     */
    public static void assertConnectorFailed(ConnectTestCluster cluster, String connectorName,
                                              String expectedErrorFragment) {
        Map<String, Object> status = cluster.getConnectorStatus(connectorName);
        assertEquals("FAILED", status.get("state"),
                "Connector " + connectorName + " should be FAILED but was: " + status.get("state"));
        if (expectedErrorFragment != null) {
            String trace = String.valueOf(status.getOrDefault("trace", ""));
            assertTrue(trace.contains(expectedErrorFragment),
                    "Error trace should contain '" + expectedErrorFragment + "' but was: " + trace);
        }
    }

    /**
     * Assert that a connector is in the PAUSED state.
     */
    public static void assertConnectorPaused(ConnectTestCluster cluster, String connectorName) {
        Map<String, Object> status = cluster.getConnectorStatus(connectorName);
        assertEquals("PAUSED", status.get("state"),
                "Connector " + connectorName + " should be PAUSED but was: " + status.get("state"));
    }

    // ---- Topic record assertions ----

    /**
     * Assert that a topic has at least {@code minimumRecords} messages.
     * Polls for up to 15 seconds.
     */
    public static void assertTopicHasRecords(ConnectTestCluster cluster, String topicName,
                                              int minimumRecords) {
        assertTopicHasRecords(cluster, topicName, minimumRecords, 15_000);
    }

    /**
     * Assert that a topic has at least {@code minimumRecords} messages within the timeout.
     */
    public static void assertTopicHasRecords(ConnectTestCluster cluster, String topicName,
                                              int minimumRecords, long timeoutMs) {
        List<ConsumerRecord<String, String>> records =
                consumeAtLeast(cluster, topicName, minimumRecords, timeoutMs);
        assertTrue(records.size() >= minimumRecords,
                "Topic '" + topicName + "' should have at least " + minimumRecords
                        + " records but only found " + records.size());
    }

    /**
     * Assert that a topic is empty (no records produced within the poll window).
     */
    public static void assertTopicIsEmpty(ConnectTestCluster cluster, String topicName) {
        List<ConsumerRecord<String, String>> records =
                consumeAtLeast(cluster, topicName, 1, 5_000);
        assertTrue(records.isEmpty(),
                "Topic '" + topicName + "' should be empty but found " + records.size() + " records");
    }

    /**
     * Assert that a topic has exactly {@code expectedCount} records.
     */
    public static void assertTopicRecordCount(ConnectTestCluster cluster, String topicName,
                                               int expectedCount, long timeoutMs) {
        List<ConsumerRecord<String, String>> records =
                consumeAtLeast(cluster, topicName, expectedCount, timeoutMs);
        assertEquals(expectedCount, records.size(),
                "Topic '" + topicName + "' should have exactly " + expectedCount + " records");
    }

    // ---- Helper: poll topic ----

    /**
     * Consume up to {@code maxRecords} from a topic, waiting at most {@code timeoutMs}.
     */
    public static List<ConsumerRecord<String, String>> consumeAtLeast(
            ConnectTestCluster cluster, String topicName, int maxRecords, long timeoutMs) {

        List<ConsumerRecord<String, String>> result = new ArrayList<>();
        String groupId = "kot-assert-" + System.currentTimeMillis();

        try (KafkaConsumer<String, String> consumer = cluster.getKafka().createConsumer(groupId)) {
            consumer.subscribe(List.of(topicName));

            long deadline = System.currentTimeMillis() + timeoutMs;
            while (System.currentTimeMillis() < deadline && result.size() < maxRecords) {
                ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : polled) {
                    result.add(record);
                    if (result.size() >= maxRecords) {
                        break;
                    }
                }
            }
        }

        return result;
    }

    // ---- Private helpers ----

    private static void assertConnectorInState(ConnectTestCluster cluster, String connectorName,
                                                String expectedState, long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        String lastState = null;
        while (System.currentTimeMillis() < deadline) {
            try {
                Map<String, Object> status = cluster.getConnectorStatus(connectorName);
                lastState = String.valueOf(status.getOrDefault("state", "UNKNOWN"));
                if (expectedState.equals(lastState)) {
                    return; // success
                }
                if ("FAILED".equals(lastState) && !"FAILED".equals(expectedState)) {
                    fail("Connector '" + connectorName + "' entered FAILED state. Trace: "
                            + status.getOrDefault("trace", ""));
                }
            } catch (Exception e) {
                // connector may not be registered yet
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        fail("Connector '" + connectorName + "' did not reach " + expectedState
                + " within " + timeoutMs + "ms. Last state: " + lastState);
    }
}
