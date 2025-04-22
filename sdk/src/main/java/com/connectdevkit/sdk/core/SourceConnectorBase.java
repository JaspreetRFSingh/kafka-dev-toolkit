package com.connectdevkit.sdk.core;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.source.SourceConnector;

import java.util.List;
import java.util.Map;

/**
 * Base class for Source Connectors.
 *
 * Extending this class gives you a working {@link SourceConnector} with
 * sensible defaults. Override methods to customise behaviour.
 *
 * <pre>{@code
 * @KafkaSourceConnector(name = "MySource", version = "1.0.0")
 * public class MySourceConnector extends SourceConnectorBase {
 *
 *     @Override
 *     public Class<? extends TaskBase> taskClass() {
 *         return MySourceTask.class;
 *     }
 * }
 * }</pre>
 */
public abstract class SourceConnectorBase extends ConnectorBase {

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
     * Compute the maximum number of tasks this connector can run.
     * Default returns 1 - override based on your partitioning strategy.
     */
    public int maxTasks() {
        return 1;
    }

    /**
     * Split the configuration across tasks. Default creates a single task
     * with the full configuration. Override for partition-aware distribution.
     */
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        return List.of(config);
    }

    /**
     * Returns the ConfigDef for source-specific configuration.
     */
    @Override
    public abstract ConfigDef configDef();
}
