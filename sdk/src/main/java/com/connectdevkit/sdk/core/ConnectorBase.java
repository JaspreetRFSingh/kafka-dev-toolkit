package com.connectdevkit.sdk.core;

import org.apache.kafka.common.config.ConfigDef;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

/**
 * Base class for all connectors. Provides common lifecycle management
 * and delegates specifics to SourceConnectorBase / SinkConnectorBase.
 *
 * In practice you should extend one of the specialised subclasses rather
 * than this directly, but it's here if you need full control.
 */
public abstract class ConnectorBase {

    protected final Logger log = LoggerFactory.getLogger(getClass());

    // TODO: Add metrics collection hook here (probably via micrometer)

    /**
     * Connector name, typically set by the annotation processor.
     */
    private String connectorName;

    /**
     * Called once when the connector is first instantiated.
     * Subclasses should override to perform custom initialisation.
     */
    public void init(Map<String, String> config) {
        log.info("Initialising connector: {}", connectorName);
    }

    /**
     * Called during shutdown. Release resources here (close connections,
     * flush buffers, etc.).
     */
    public void shutdown() {
        log.info("Shutting down connector: {}", connectorName);
    }

    /**
     * Returns the ConfigDef for this connector. Override to define
     * custom configuration properties.
     */
    public abstract ConfigDef configDef();

    public String getConnectorName() {
        return connectorName;
    }

    public void setConnectorName(String connectorName) {
        this.connectorName = connectorName;
    }

    /**
     * Validate the current configuration. Default implementation does a
     * basic null check; subclasses should add domain-specific validation.
     */
    public void validate(Map<String, String> config) {
        if (config == null || config.isEmpty()) {
            throw new IllegalArgumentException("Connector configuration must not be empty");
        }
    }
}
