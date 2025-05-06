package com.connectdevkit.testkit;

import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * JUnit 5 extension that manages a Kafka Connect test cluster.
 *
 * <p>Use this in your tests to spin up a Connect worker with your connector
 * automatically:</p>
 *
 * <pre>{@code
 * @ExtendWith(ConnectTestExtension.class)
 * class MyConnectorTest {
 *
 *     @Test
 *     void testConnectorFlow(ConnectTestCluster cluster) {
 *         cluster.createConnector("my-connector", config);
 *         // ... assertions
 *     }
 * }
 * }</pre>
 *
 * TODO: Add support for custom SMTs and converters
 */
public class ConnectTestExtension implements BeforeAllCallback, AfterAllCallback,
                                            BeforeEachCallback, AfterEachCallback {

    private static final Logger log = LoggerFactory.getLogger(ConnectTestExtension.class);

    private ConnectTestCluster cluster;

    @Override
    public void beforeAll(ExtensionContext context) throws Exception {
        log.info("Starting Kafka Connect test cluster");
        cluster = new ConnectTestCluster();
        cluster.start();
    }

    @Override
    public void afterAll(ExtensionContext context) throws Exception {
        if (cluster != null) {
            log.info("Stopping Kafka Connect test cluster");
            cluster.stop();
        }
    }

    @Override
    public void beforeEach(ExtensionContext context) throws Exception {
        // Clean up any connectors from previous test
        if (cluster != null) {
            cluster.cleanup();
        }
    }

    @Override
    public void afterEach(ExtensionContext context) throws Exception {
        // Nothing to do here currently
    }

    public ConnectTestCluster getCluster() {
        return cluster;
    }
}
