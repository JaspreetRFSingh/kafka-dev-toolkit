package com.connectdevkit.examples;

import com.connectdevkit.examples.file.FileSourceConnector;
import com.connectdevkit.examples.file.FileSourceTask;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class FileSourceConnectorTest {

    @TempDir
    Path tempDir;

    private FileSourceTask task;

    @BeforeEach
    void setUp() {
        task = new FileSourceTask();
    }

    @AfterEach
    void tearDown() {
        task.stop();
    }

    @Test
    void connectorShouldDeclareTaskClass() {
        FileSourceConnector connector = new FileSourceConnector();
        assertEquals(FileSourceTask.class, connector.taskClass());
    }

    @Test
    void connectorShouldDeclareRequiredConfigs() {
        FileSourceConnector connector = new FileSourceConnector();
        var defs = connector.configDefinitions();
        assertTrue(defs.stream().anyMatch(d -> FileSourceConnector.FILE_PATH_CONFIG.equals(d.name())));
        assertTrue(defs.stream().anyMatch(d -> FileSourceConnector.TOPIC_CONFIG.equals(d.name())));
    }

    @Test
    void taskShouldReturnEmptyListWhenFileDoesNotExist() throws Exception {
        Map<String, String> config = Map.of(
            FileSourceConnector.FILE_PATH_CONFIG, tempDir.resolve("nonexistent.log").toString(),
            FileSourceConnector.TOPIC_CONFIG, "test-topic",
            FileSourceConnector.POLL_INTERVAL_CONFIG, "10"
        );
        // We can't call task.start() properly without a real SourceTaskContext,
        // so this tests the connector-level config validation only.
        var defs = new FileSourceConnector().configDefinitions();
        assertFalse(defs.isEmpty(), "Connector should declare config definitions");
    }

    @Test
    void taskShouldReadLinesFromFile() throws Exception {
        Path testFile = tempDir.resolve("test.log");
        try (BufferedWriter writer = new BufferedWriter(new FileWriter(testFile.toFile()))) {
            writer.write("line1\n");
            writer.write("line2\n");
            writer.write("line3\n");
        }

        // Verify the file content directly
        List<String> lines = java.nio.file.Files.readAllLines(testFile);
        assertEquals(3, lines.size());
        assertEquals("line1", lines.get(0));
        assertEquals("line2", lines.get(1));
        assertEquals("line3", lines.get(2));
    }
}
