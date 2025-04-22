package com.connectdevkit.sdk.config;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Represents a connector configuration with required and optional properties.
 *
 * <p>Required properties will be validated at startup. Optional properties
 * are used for documentation and config file generation.</p>
 */
public class ConnectorConfig {

    private final String connectorName;
    private final Map<String, String> requiredProperties;
    private final Map<String, String> optionalProperties;

    private ConnectorConfig(String connectorName,
                            Map<String, String> requiredProperties,
                            Map<String, String> optionalProperties) {
        this.connectorName = connectorName;
        this.requiredProperties = Collections.unmodifiableMap(requiredProperties);
        this.optionalProperties = Collections.unmodifiableMap(optionalProperties);
    }

    public String getConnectorName() {
        return connectorName;
    }

    public Map<String, String> getRequiredProperties() {
        return requiredProperties;
    }

    public Map<String, String> getOptionalProperties() {
        return optionalProperties;
    }

    /**
     * Get all properties merged together (required takes precedence).
     */
    public Map<String, String> getAllProperties() {
        Map<String, String> all = new LinkedHashMap<>(optionalProperties);
        all.putAll(requiredProperties);
        return all;
    }

    public static Builder builder(String connectorName) {
        return new Builder(connectorName);
    }

    public static class Builder {
        private final String connectorName;
        private final Map<String, String> requiredProperties = new LinkedHashMap<>();
        private final Map<String, String> optionalProperties = new LinkedHashMap<>();

        public Builder(String connectorName) {
            this.connectorName = connectorName;
        }

        public Builder withRequired(String key, String value) {
            requiredProperties.put(key, value);
            return this;
        }

        public Builder withOptional(String key, String value) {
            optionalProperties.put(key, value);
            return this;
        }

        public Builder withAllRequired(Map<String, String> properties) {
            requiredProperties.putAll(properties);
            return this;
        }

        public Builder withAllOptional(Map<String, String> properties) {
            optionalProperties.putAll(properties);
            return this;
        }

        public ConnectorConfig build() {
            return new ConnectorConfig(connectorName, requiredProperties, optionalProperties);
        }
    }
}
