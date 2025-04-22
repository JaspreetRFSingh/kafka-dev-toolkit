package com.connectdevkit.sdk.config;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Defines the configuration schema for a connector.
 *
 * <p>Used by {@link com.connectdevkit.sdk.core.ConfigGenerator} to produce
 * configuration files and by the CLI for scaffolding.</p>
 */
public class ConfigDefinition {

    private final String name;
    private final Map<String, String> requiredProperties;
    private final Map<String, String> optionalProperties;
    private String description;

    public ConfigDefinition(String name) {
        this.name = name;
        this.requiredProperties = new LinkedHashMap<>();
        this.optionalProperties = new LinkedHashMap<>();
    }

    /**
     * Add a required property (must be set for the connector to function).
     */
    public ConfigDefinition withRequired(String key, String value) {
        requiredProperties.put(key, value);
        return this;
    }

    /**
     * Add an optional property with a default value.
     */
    public ConfigDefinition withOptional(String key, String defaultValue) {
        optionalProperties.put(key, defaultValue);
        return this;
    }

    /**
     * Set the human-readable description.
     */
    public ConfigDefinition withDescription(String description) {
        this.description = description;
        return this;
    }

    public String getName() {
        return name;
    }

    public String getDescription() {
        return description;
    }

    public Map<String, String> getRequiredProperties() {
        return Collections.unmodifiableMap(requiredProperties);
    }

    public Map<String, String> getOptionalProperties() {
        return Collections.unmodifiableMap(optionalProperties);
    }

    /**
     * Check if all required properties are present in the given config.
     */
    public boolean isValid(Map<String, String> config) {
        return requiredProperties.keySet().stream().allMatch(config::containsKey);
    }

    @Override
    public String toString() {
        return "ConfigDefinition{name='" + name + "', required=" + requiredProperties.size()
            + ", optional=" + optionalProperties.size() + "}";
    }
}
