package com.connectdevkit.sdk;

import com.connectdevkit.sdk.config.ConfigDefinition;
import com.connectdevkit.sdk.core.ConfigGenerator;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Basic tests for the ConfigGenerator utility.
 *
 * TODO: Add more comprehensive tests once we have example connectors set up.
 */
class ConfigGeneratorTest {

    @Test
    void toYaml_generatesValidYaml() {
        ConfigDefinition def = new ConfigDefinition("test-connector")
            .withRequired("connector.class", "com.example.TestConnector")
            .withRequired("connector.name", "test-connector")
            .withOptional("batch.size", "1000")
            .withOptional("poll.interval.ms", "5000")
            .withDescription("Test connector for unit tests");

        String yaml = ConfigGenerator.toYaml(def);

        assertNotNull(yaml);
        assertTrue(yaml.contains("connector.class"));
        assertTrue(yaml.contains("com.example.TestConnector"));
        assertTrue(yaml.contains("batch.size"));
    }

    @Test
    void toYaml_convertsNumbersAndBooleans() {
        ConfigDefinition def = new ConfigDefinition("test")
            .withRequired("name", "my-connector")
            .withOptional("max.retries", "3")
            .withOptional("enabled", "true");

        String yaml = ConfigGenerator.toYaml(def);

        assertNotNull(yaml);
        // Numbers should be unquoted in YAML
        assertTrue(yaml.contains("max.retries: 3"));
        // Booleans should be unquoted
        assertTrue(yaml.contains("enabled: true"));
    }

    @Test
    void toJson_generatesValidJson() {
        ConfigDefinition def = new ConfigDefinition("test")
            .withRequired("connector.class", "com.example.TestConnector")
            .withRequired("name", "test-connector");

        String json = ConfigGenerator.toJson(def);

        assertNotNull(json);
        assertTrue(json.contains("\"connector.class\""));
        assertTrue(json.contains("com.example.TestConnector"));
    }

    @Test
    void toMap_returnsCorrectMap() {
        ConfigDefinition def = new ConfigDefinition("test")
            .withRequired("name", "my-connector")
            .withRequired("connector.class", "com.example.Connector")
            .withOptional("batch.size", "500");

        Map<String, String> map = ConfigGenerator.toMap(def);

        assertEquals("my-connector", map.get("name"));
        assertEquals("com.example.Connector", map.get("connector.class"));
        assertEquals("500", map.get("batch.size"));
    }

    @Test
    void toYaml_withNullValue() {
        ConfigDefinition def = new ConfigDefinition("test")
            .withRequired("name", "my-connector")
            .withOptional("optional.field", null);

        String yaml = ConfigGenerator.toYaml(def);

        assertNotNull(yaml);
    }

    @Test
    void configDefinition_validationWorks() {
        ConfigDefinition def = new ConfigDefinition("test")
            .withRequired("name", "my-connector")
            .withRequired("connector.class", "com.example.Connector");

        Map<String, String> validConfig = Map.of(
            "name", "my-connector",
            "connector.class", "com.example.Connector"
        );

        Map<String, String> invalidConfig = Map.of("name", "my-connector");

        assertTrue(def.isValid(validConfig));
        assertFalse(def.isValid(invalidConfig));
    }
}
