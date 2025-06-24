package com.connectdevkit.cli.commands;

import com.fasterxml.jackson.databind.ObjectMapper;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.Callable;

/**
 * Deploys a connector configuration to a running Kafka Connect cluster via the REST API.
 *
 * <pre>
 *   kot deploy connector.json --connect-url http://localhost:8083
 *   kot deploy connector.yaml --connect-url http://my-connect:8083 --update
 * </pre>
 */
@Command(
    name = "deploy",
    description = "Deploy a connector to a Kafka Connect cluster via the REST API"
)
public class DeployCommand implements Callable<Integer> {

    @Parameters(index = "0", description = "Path to connector configuration file (JSON or YAML)")
    private String configFile;

    @Option(names = {"-u", "--connect-url"}, description = "Kafka Connect REST endpoint",
            defaultValue = "http://localhost:8083")
    private String connectUrl;

    @Option(names = {"--update"}, description = "Update connector if it already exists (PUT /connectors/{name}/config)")
    private boolean update;

    @Option(names = {"--dry-run"}, description = "Print the request payload without sending it")
    private boolean dryRun;

    @Option(names = {"-w", "--wait"}, description = "Wait until the connector reaches RUNNING state")
    private boolean wait;

    @Option(names = {"--timeout"}, description = "Timeout in seconds when --wait is set", defaultValue = "60")
    private int timeoutSeconds;

    private final ObjectMapper mapper = new ObjectMapper();

    @Override
    public Integer call() throws Exception {
        Path config = Path.of(configFile);
        if (!Files.exists(config)) {
            System.err.println("Error: config file not found: " + configFile);
            return 1;
        }

        Map<String, Object> payload = parseConfig(config);
        String connectorName = extractName(payload);

        if (connectorName == null || connectorName.isBlank()) {
            System.err.println("Error: config must include a 'name' field");
            return 1;
        }

        String jsonPayload = mapper.writerWithDefaultPrettyPrinter().writeValueAsString(payload);

        if (dryRun) {
            System.out.println("=== Dry-run payload ===");
            System.out.println(jsonPayload);
            System.out.printf("%n[POST %s/connectors]%n", connectUrl);
            return 0;
        }

        HttpClient client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .build();

        boolean exists = connectorExists(client, connectorName);
        int statusCode;

        if (exists && update) {
            statusCode = updateConnector(client, connectorName, payload);
            System.out.printf("Updated connector '%s' → HTTP %d%n", connectorName, statusCode);
        } else if (exists) {
            System.err.printf("Connector '%s' already exists. Use --update to overwrite.%n", connectorName);
            return 1;
        } else {
            statusCode = createConnector(client, jsonPayload);
            System.out.printf("Created connector '%s' → HTTP %d%n", connectorName, statusCode);
        }

        if (statusCode < 200 || statusCode >= 300) {
            System.err.println("Error: unexpected status code " + statusCode);
            return 1;
        }

        if (wait) {
            System.out.println("Waiting for connector to reach RUNNING state...");
            return waitForRunning(client, connectorName) ? 0 : 1;
        }

        return 0;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> parseConfig(Path path) throws IOException {
        String content = Files.readString(path);
        if (path.getFileName().toString().endsWith(".yaml") ||
            path.getFileName().toString().endsWith(".yml")) {
            // Jackson YAML support requires jackson-dataformat-yaml on classpath
            try {
                Class<?> yamlFactory = Class.forName("com.fasterxml.jackson.dataformat.yaml.YAMLFactory");
                ObjectMapper yamlMapper = (ObjectMapper) ObjectMapper.class
                        .getConstructor(com.fasterxml.jackson.core.JsonFactory.class)
                        .newInstance(yamlFactory.getDeclaredConstructor().newInstance());
                return (Map<String, Object>) yamlMapper.readValue(content, Map.class);
            } catch (ReflectiveOperationException e) {
                System.err.println("Warning: YAML parsing failed, treating as JSON: " + e.getMessage());
            }
        }
        return (Map<String, Object>) mapper.readValue(content, Map.class);
    }

    @SuppressWarnings("unchecked")
    private String extractName(Map<String, Object> payload) {
        if (payload.containsKey("name")) {
            return String.valueOf(payload.get("name"));
        }
        // Flat config format: connector.class is directly in the map
        Object config = payload.get("config");
        if (config instanceof Map) {
            return String.valueOf(((Map<?, ?>) config).getOrDefault("name", ""));
        }
        return null;
    }

    private boolean connectorExists(HttpClient client, String name) {
        try {
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(connectUrl + "/connectors/" + name))
                    .GET()
                    .build();
            HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
            return resp.statusCode() == 200;
        } catch (Exception e) {
            return false;
        }
    }

    private int createConnector(HttpClient client, String jsonPayload)
            throws IOException, InterruptedException {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(connectUrl + "/connectors"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(jsonPayload))
                .build();
        return client.send(req, HttpResponse.BodyHandlers.ofString()).statusCode();
    }

    @SuppressWarnings("unchecked")
    private int updateConnector(HttpClient client, String name, Map<String, Object> payload)
            throws IOException, InterruptedException {
        Object rawConfig = payload.getOrDefault("config", payload);
        String configJson = mapper.writeValueAsString(rawConfig);
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(connectUrl + "/connectors/" + name + "/config"))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(configJson))
                .build();
        return client.send(req, HttpResponse.BodyHandlers.ofString()).statusCode();
    }

    @SuppressWarnings("unchecked")
    private boolean waitForRunning(HttpClient client, String name) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutSeconds * 1000L;
        while (System.currentTimeMillis() < deadline) {
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(connectUrl + "/connectors/" + name + "/status"))
                    .GET()
                    .build();
            HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() == 200) {
                Map<String, Object> status = (Map<String, Object>) mapper.readValue(resp.body(), Map.class);
                Map<String, Object> connector = (Map<String, Object>) status.get("connector");
                String state = connector != null ? String.valueOf(connector.get("state")) : "";
                System.out.printf("  → %s%n", state);
                if ("RUNNING".equals(state)) {
                    System.out.println("Connector is RUNNING.");
                    return true;
                }
                if ("FAILED".equals(state)) {
                    System.err.println("Connector entered FAILED state.");
                    return false;
                }
            }
            Thread.sleep(2000);
        }
        System.err.println("Timed out waiting for connector to reach RUNNING state.");
        return false;
    }
}
