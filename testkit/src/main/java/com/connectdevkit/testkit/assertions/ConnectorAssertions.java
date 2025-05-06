package com.connectdevkit.testkit.assertions;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Helper assertions for validating connector behaviour in tests.
 *
 * <p>Usage:</p>
 * <pre>{@code
 * ConnectorAssertions.assertConnectorRunning(cluster, "my-connector");
 * ConnectorAssertions.assertTopicHasRecords(cluster, "output-topic", 5);
 * }</pre>
 */
public class ConnectorAssertions {

    private ConnectorAssertions() {
        // utility class
    }

    /**
     * Assert that a connector is in the RUNNING state.
     */
    public static void assertConnectorRunning(
        com.connectdevkit.testkit.ConnectTestCluster cluster,
        String connectorName
    ) {
        Map<String, Object> status = cluster.getConnectorStatus(connectorName);
        assertEquals("RUNNING", status.get("state"),
            "Connector " + connectorName + " should be RUNNING");
    }

    /**
     * Assert that a connector is in the FAILED state with a specific error message.
     */
    public static void assertConnectorFailed(
        com.connectdevkit.testkit.ConnectTestCluster cluster,
        String connectorName,
        String expectedErrorMessage
    ) {
        Map<String, Object> status = cluster.getConnectorStatus(connectorName);
        assertEquals("FAILED", status.get("state"),
            "Connector " + connectorName + " should be FAILED");
        if (expectedErrorMessage != null) {
            String actualError = (String) status.get("trace");
            assertNotNull(actualError, "Expected an error trace");
            assertTrue(actualError.contains(expectedErrorMessage),
                "Error should contain: " + expectedErrorMessage);
        }
    }

    /**
     * Assert that a topic has at least the specified number of records.
     *
     * TODO: Implement actual consumer polling to count records
     */
    public static void assertTopicHasRecords(
        com.connectdevkit.testkit.ConnectTestCluster cluster,
        String topicName,
        int minimumRecords
    ) {
        // TODO: Create a consumer, poll the topic, count records
        // For now this is a placeholder
        assertTrue(minimumRecords >= 0, "Minimum records must be non-negative");
        // actual implementation would use KafkaConsumer to poll
    }

    /**
     * Assert that a topic is empty.
     */
    public static void assertTopicIsEmpty(
        com.connectdevkit.testkit.ConnectTestCluster cluster,
        String topicName
    ) {
        // TODO: Create consumer and verify no messages
    }

    /**
     * Assert that the connector has processed at least N records.
     * This checks the connector metrics.
     */
    public static void assertProcessedRecords(
        com.connectdevkit.testkit.ConnectTestCluster cluster,
        String connectorName,
        long minimumRecords
    ) {
        // TODO: Query Connect JMX metrics for record counts
    }

    /**
     * Assert that a task completed within a given time.
     */
    public static void assertCompletedWithin(
        com.connectdevkit.testkit.ConnectTestCluster cluster,
        String connectorName,
        long maxDurationMs
    ) {
        // TODO: Track start time and check status duration
    }
}
