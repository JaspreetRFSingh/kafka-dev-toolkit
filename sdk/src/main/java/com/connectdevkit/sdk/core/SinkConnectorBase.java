package com.connectdevkit.sdk.core;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.sink.SinkConnector;

import java.util.List;
import java.util.Map;

/**
 * Base class for Sink Connectors.
 *
 * <pre>{@code
 * @KafkaSinkConnector(name = "MySink", version = "1.0.0")
 * public class MySinkConnector extends SinkConnectorBase {
 *
 *     @Override
 *     public Class<? extends TaskBase> taskClass() {
 *         return MySinkTask.class;
 *     }
 * }
 * }</pre>
 */
public abstract class SinkConnectorBase extends ConnectorBase {

    private Map<String, String> config;

    @Override
    public void init(Map<String, String> config) {
        super.init(config);
        this.config = config;
    }

    /**
     * Returns the task class to be instantiated for each task.
     */
    public abstract Class<? extends TaskBase> taskClass();

    /**
     * Default implementation returns 1. Override based on topic partitions
     * or throughput requirements.
     */
    public int maxTasks() {
        return 1;
    }

    /**
     * Split configuration across tasks. For sink connectors this is usually
     * the same config for every task (load-balancing is handled by Kafka
     * partition assignment).
     */
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        return List.of(config);
    }

    @Override
    public abstract ConfigDef configDef();
}
