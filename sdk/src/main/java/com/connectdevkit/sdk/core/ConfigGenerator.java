package com.connectdevkit.sdk.core;

import com.connectdevkit.sdk.config.ConfigDefinition;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.apache.kafka.common.config.ConfigDef;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.StringWriter;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Generates connector configuration files (YAML/JSON) from {@link ConfigDefinition}
 * objects.
 *
 * <p>Usage:</p>
 * <pre>{@code
 * ConfigDefinition def = new ConfigDefinition("my-connector")
 *     .withRequired("connector.class", "com.example.MyConnector")
 *     .withRequired("connector.name", "my-connector")
 *     .withOptional("batch.size", "1000");
 *
 * String yaml = ConfigGenerator.toYaml(def);
 * }</pre>
 */
public class ConfigGenerator {

    private static final Logger log = LoggerFactory.getLogger(ConfigGenerator.class);
    private static final ObjectMapper YAML_MAPPER = new ObjectMapper(new YAMLFactory());
    private static final ObjectMapper JSON_MAPPER = new ObjectMapper();

    private ConfigGenerator() {
        // utility class
    }

    /**
     * Convert a ConfigDefinition to a YAML string.
     */
    public static String toYaml(ConfigDefinition definition) {
        try {
            Map<String, Object> configMap = buildConfigMap(definition);
            StringWriter sw = new StringWriter();
            YAML_MAPPER.writeValue(sw, configMap);
            return sw.toString();
        } catch (IOException e) {
            throw new RuntimeException("Failed to generate YAML config", e);
        }
    }

    /**
     * Convert a ConfigDefinition to a JSON string.
     */
    public static String toJson(ConfigDefinition definition) {
        try {
            Map<String, Object> configMap = buildConfigMap(definition);
            return JSON_MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(configMap);
        } catch (IOException e) {
            throw new RuntimeException("Failed to generate JSON config", e);
        }
    }

    /**
     * Convert a ConfigDefinition to a flat Map suitable for the Connect REST API.
     */
    public static Map<String, String> toMap(ConfigDefinition definition) {
        Map<String, String> result = new LinkedHashMap<>();
        result.putAll(definition.getRequiredProperties());
        result.putAll(definition.getOptionalProperties());
        return result;
    }

    /**
     * Generate a connector config from a connector instance, extracting defaults
     * from its ConfigDef.
     */
    public static String fromConnector(ConnectorBase connector, Map<String, String> overrides) {
        ConfigDef configDef = connector.configDef();
        Map<String, Object> defaults = configDef.defaultValues();

        Map<String, Object> config = new LinkedHashMap<>();
        config.put("connector.class", connector.getClass().getName());
        config.put("name", connector.getConnectorName());

        // Merge defaults with any user-supplied overrides
        for (Map.Entry<String, ?> entry : defaults.entrySet()) {
            Object value = overrides != null && overrides.containsKey(entry.getKey())
                ? overrides.get(entry.getKey())
                : entry.getValue();
            config.put(entry.getKey(), value);
        }

        if (overrides != null) {
            for (Map.Entry<String, String> entry : overrides.entrySet()) {
                config.putIfAbsent(entry.getKey(), entry.getValue());
            }
        }

        try {
            return YAML_MAPPER.writeValueAsString(config);
        } catch (IOException e) {
            throw new RuntimeException("Failed to generate connector config", e);
        }
    }

    private static Map<String, Object> buildConfigMap(ConfigDefinition definition) {
        Map<String, Object> config = new LinkedHashMap<>();

        // Required properties go first
        definition.getRequiredProperties().forEach((k, v) -> config.put(k, parseValue(v)));

        // Optional properties with comments
        definition.getOptionalProperties().forEach((k, v) -> config.put(k, parseValue(v)));

        return config;
    }

    /**
     * Try to parse string values as their natural types.
     * This makes the YAML output more idiomatic.
     */
    private static Object parseValue(String value) {
        if (value == null) {
            return null;
        }
        // Try integer
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException ignored) {
            // continue
        }
        // Try boolean
        if ("true".equalsIgnoreCase(value)) return true;
        if ("false".equalsIgnoreCase(value)) return false;
        // Fall back to string
        return value;
    }

    /**
     * Validate a config map against a ConfigDef.
     * Returns a list of validation error messages (empty list = valid).
     */
    public static java.util.List<String> validate(Map<String, String> config, ConfigDef configDef) {
        return configDef.validate(config).stream()
            .filter(v -> !v.errorMessages().isEmpty())
            .flatMap(v -> v.errorMessages().stream())
            .collect(Collectors.toList());
    }
}
