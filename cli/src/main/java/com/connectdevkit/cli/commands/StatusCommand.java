package com.connectdevkit.cli.commands;

import com.fasterxml.jackson.databind.ObjectMapper;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;

/**
 * Shows the status of connectors on a Kafka Connect cluster.
 *
 * <pre>
 *   kot status                         # List all connectors
 *   kot status my-connector            # Describe one connector
 *   kot status my-connector --watch    # Continuously refresh
 * </pre>
 */
@Command(
    name = "status",
    description = "Show the status of connectors on a Kafka Connect cluster"
)
public class StatusCommand implements Callable<Integer> {

    @Parameters(index = "0", description = "Connector name (omit to list all)", arity = "0..1")
    private String connectorName;

    @Option(names = {"-u", "--connect-url"}, description = "Kafka Connect REST endpoint",
            defaultValue = "http://localhost:8083")
    private String connectUrl;

    @Option(names = {"-w", "--watch"}, description = "Continuously refresh status")
    private boolean watch;

    @Option(names = {"-i", "--interval"}, description = "Refresh interval in seconds (with --watch)",
            defaultValue = "5")
    private int intervalSeconds;

    @Option(names = {"--json"}, description = "Output raw JSON")
    private boolean json;

    private final ObjectMapper mapper = new ObjectMapper();
    private HttpClient client;

    @Override
    public Integer call() throws Exception {
        client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .build();

        if (watch) {
            while (!Thread.currentThread().isInterrupted()) {
                System.out.printf("\033[2J\033[H"); // clear screen
                System.out.printf("--- %s | %s --- %n%n",
                        connectUrl, java.time.LocalTime.now().withNano(0));
                displayStatus();
                Thread.sleep(intervalSeconds * 1000L);
            }
            return 0;
        }

        return displayStatus();
    }

    private int displayStatus() throws Exception {
        if (connectorName == null || connectorName.isBlank()) {
            return listConnectors();
        }
        return describeConnector(connectorName);
    }

    @SuppressWarnings("unchecked")
    private int listConnectors() throws Exception {
        HttpResponse<String> resp = get("/connectors?expand=status");
        if (resp.statusCode() != 200) {
            System.err.printf("Error: Connect returned HTTP %d%n", resp.statusCode());
            System.err.println(resp.body());
            return 1;
        }

        if (json) {
            System.out.println(prettyJson(resp.body()));
            return 0;
        }

        Map<String, Object> data = (Map<String, Object>) mapper.readValue(resp.body(), Map.class);

        if (data.isEmpty()) {
            System.out.println("No connectors found.");
            return 0;
        }

        // Table header
        System.out.printf("%-35s %-12s %-8s %-8s  %s%n",
                "NAME", "STATE", "WORKERS", "TASKS", "CONNECTOR CLASS");
        System.out.println("-".repeat(90));

        for (Map.Entry<String, Object> entry : data.entrySet()) {
            String name = entry.getKey();
            Map<String, Object> info = (Map<String, Object>) entry.getValue();
            Map<String, Object> status = (Map<String, Object>) info.get("status");
            Map<String, Object> connector = status != null ? (Map<String, Object>) status.get("connector") : Map.of();
            String state = String.valueOf(connector.getOrDefault("state", "?"));

            List<?> tasks = (List<?>) status.get("tasks");
            long runningTasks = tasks == null ? 0 : tasks.stream()
                    .filter(t -> "RUNNING".equals(((Map<?, ?>) t).get("state")))
                    .count();
            int totalTasks = tasks == null ? 0 : tasks.size();

            Map<String, Object> connInfo = (Map<String, Object>) info.get("info");
            Map<String, Object> config = connInfo != null ? (Map<String, Object>) connInfo.get("config") : Map.of();
            String connClass = String.valueOf(config.getOrDefault("connector.class", ""));
            // Shorten class name
            int lastDot = connClass.lastIndexOf('.');
            if (lastDot > 0) {
                connClass = "..." + connClass.substring(lastDot);
            }

            String stateColored = coloredState(state);
            System.out.printf("%-35s %-12s %-8d %-8s  %s%n",
                    name, stateColored, 1, runningTasks + "/" + totalTasks, connClass);
        }

        return 0;
    }

    @SuppressWarnings("unchecked")
    private int describeConnector(String name) throws Exception {
        HttpResponse<String> statusResp = get("/connectors/" + name + "/status");
        if (statusResp.statusCode() == 404) {
            System.err.printf("Connector '%s' not found.%n", name);
            return 1;
        }
        if (statusResp.statusCode() != 200) {
            System.err.printf("Error fetching status: HTTP %d%n%s%n",
                    statusResp.statusCode(), statusResp.body());
            return 1;
        }

        if (json) {
            System.out.println(prettyJson(statusResp.body()));
            return 0;
        }

        Map<String, Object> status = (Map<String, Object>) mapper.readValue(statusResp.body(), Map.class);
        Map<String, Object> connector = (Map<String, Object>) status.get("connector");
        List<Map<String, Object>> tasks = (List<Map<String, Object>>) status.get("tasks");

        System.out.printf("Name:    %s%n", status.get("name"));
        System.out.printf("Type:    %s%n", status.get("type"));
        System.out.printf("State:   %s%n", coloredState(String.valueOf(connector.getOrDefault("state", "?"))));
        String workerId = String.valueOf(connector.getOrDefault("worker_id", "?"));
        System.out.printf("Worker:  %s%n", workerId);

        if (connector.get("trace") != null) {
            System.out.printf("Error:%n  %s%n", connector.get("trace"));
        }

        // Task status table
        if (tasks != null && !tasks.isEmpty()) {
            System.out.println();
            System.out.printf("  %-8s %-12s %s%n", "TASK ID", "STATE", "WORKER");
            System.out.println("  " + "-".repeat(50));
            for (Map<String, Object> task : tasks) {
                System.out.printf("  %-8s %-12s %s%n",
                        task.get("id"),
                        coloredState(String.valueOf(task.getOrDefault("state", "?"))),
                        task.getOrDefault("worker_id", "?"));
                if (task.get("trace") != null) {
                    System.out.printf("    Error: %s%n", task.get("trace"));
                }
            }
        }

        // Fetch config
        HttpResponse<String> configResp = get("/connectors/" + name);
        if (configResp.statusCode() == 200) {
            Map<String, Object> info = (Map<String, Object>) mapper.readValue(configResp.body(), Map.class);
            Map<String, Object> config = (Map<String, Object>) info.get("config");
            if (config != null) {
                System.out.println();
                System.out.println("Config:");
                config.forEach((k, v) -> System.out.printf("  %-40s = %s%n", k, v));
            }
        }

        return 0;
    }

    private HttpResponse<String> get(String path) throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(connectUrl + path))
                .GET()
                .build();
        return client.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private String coloredState(String state) {
        return switch (state) {
            case "RUNNING" -> "\033[32m" + state + "\033[0m"; // green
            case "FAILED"  -> "\033[31m" + state + "\033[0m"; // red
            case "PAUSED"  -> "\033[33m" + state + "\033[0m"; // yellow
            default        -> state;
        };
    }

    private String prettyJson(String raw) throws Exception {
        Object parsed = mapper.readValue(raw, Object.class);
        return mapper.writerWithDefaultPrettyPrinter().writeValueAsString(parsed);
    }
}
