package com.connectdevkit.dashboard.service;

import com.connectdevkit.dashboard.model.ClusterStatus;
import com.connectdevkit.dashboard.model.ConnectorInfo;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Service that polls Kafka Connect clusters and caches their status.
 *
 * <p>Refreshes cluster status every 15 seconds (configurable via
 * {@code dashboard.refresh.interval.ms}). All data is held in memory
 * and served via the REST controllers.
 */
@Service
public class ConnectClusterService {

    private static final Logger log = LoggerFactory.getLogger(ConnectClusterService.class);

    @Value("${dashboard.cluster.url:http://localhost:8083}")
    private String defaultClusterUrl;

    @Value("${dashboard.cluster.name:default}")
    private String defaultClusterName;

    private final HttpClient httpClient;
    private final ObjectMapper objectMapper;

    // Cache: cluster name → latest status
    private final Map<String, ClusterStatus> statusCache = new ConcurrentHashMap<>();

    public ConnectClusterService() {
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .build();
        this.objectMapper = new ObjectMapper();
    }

    /**
     * Returns the cached status for all configured clusters.
     */
    public List<ClusterStatus> getAllClusterStatuses() {
        if (statusCache.isEmpty()) {
            refreshAll();
        }
        return new ArrayList<>(statusCache.values());
    }

    /**
     * Returns the cached status for a specific cluster.
     */
    public ClusterStatus getClusterStatus(String clusterName) {
        return statusCache.get(clusterName);
    }

    /**
     * Refresh all cluster statuses every 15 seconds.
     */
    @Scheduled(fixedDelayString = "${dashboard.refresh.interval.ms:15000}")
    public void refreshAll() {
        refreshCluster(defaultClusterName, defaultClusterUrl);
    }

    /**
     * Manually trigger a refresh for a specific cluster.
     */
    public ClusterStatus refreshCluster(String name, String url) {
        log.debug("Refreshing cluster '{}' at {}", name, url);
        ClusterStatus status = new ClusterStatus(name, url);
        status.setLastRefreshed(Instant.now());

        try {
            // Fetch cluster info
            fetchClusterInfo(status, url);
            // Fetch all connectors with status
            List<ConnectorInfo> connectors = fetchConnectors(name, url);
            status.setConnectors(connectors);
            status.setReachable(true);
        } catch (Exception e) {
            log.warn("Failed to reach cluster '{}' at {}: {}", name, url, e.getMessage());
            status.setReachable(false);
            status.setErrorMessage(e.getMessage());
        }

        statusCache.put(name, status);
        return status;
    }

    @SuppressWarnings("unchecked")
    private void fetchClusterInfo(ClusterStatus status, String url) throws Exception {
        String body = get(url + "/");
        Map<String, Object> info = (Map<String, Object>) objectMapper.readValue(body, Map.class);
        status.setVersion(String.valueOf(info.getOrDefault("version", "")));
        status.setCommit(String.valueOf(info.getOrDefault("commit", "")));
    }

    @SuppressWarnings("unchecked")
    private List<ConnectorInfo> fetchConnectors(String clusterName, String url) throws Exception {
        String body = get(url + "/connectors?expand=status&expand=info");
        Map<String, Object> raw = (Map<String, Object>) objectMapper.readValue(body, Map.class);

        List<ConnectorInfo> result = new ArrayList<>();
        for (Map.Entry<String, Object> entry : raw.entrySet()) {
            String connName = entry.getKey();
            Map<String, Object> data = (Map<String, Object>) entry.getValue();

            ConnectorInfo info = new ConnectorInfo(connName, clusterName);

            Map<String, Object> statusData = (Map<String, Object>) data.get("status");
            if (statusData != null) {
                info.setType(String.valueOf(statusData.getOrDefault("type", "")));
                Map<String, Object> connStatus = (Map<String, Object>) statusData.get("connector");
                if (connStatus != null) {
                    info.setState(String.valueOf(connStatus.getOrDefault("state", "UNKNOWN")));
                    info.setWorkerID(String.valueOf(connStatus.getOrDefault("worker_id", "")));
                    info.setErrorTrace(String.valueOf(connStatus.getOrDefault("trace", "")));
                }
                List<Map<String, Object>> taskList = (List<Map<String, Object>>) statusData.get("tasks");
                if (taskList != null) {
                    List<ConnectorInfo.TaskStatus> tasks = new ArrayList<>();
                    for (Map<String, Object> t : taskList) {
                        ConnectorInfo.TaskStatus ts = new ConnectorInfo.TaskStatus();
                        ts.setId(((Number) t.getOrDefault("id", 0)).intValue());
                        ts.setState(String.valueOf(t.getOrDefault("state", "UNKNOWN")));
                        ts.setWorkerID(String.valueOf(t.getOrDefault("worker_id", "")));
                        ts.setTrace(String.valueOf(t.getOrDefault("trace", "")));
                        tasks.add(ts);
                    }
                    info.setTasks(tasks);
                }
            }

            Map<String, Object> connInfo = (Map<String, Object>) data.get("info");
            if (connInfo != null) {
                Map<String, String> config = (Map<String, String>) connInfo.get("config");
                info.setConfig(config);
            }

            result.add(info);
        }
        return result;
    }

    private String get(String url) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(Duration.ofSeconds(10))
                .GET()
                .build();
        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() >= 400) {
            throw new RuntimeException("HTTP " + response.statusCode() + " from " + url);
        }
        return response.body();
    }

    /**
     * Forward a connector operation to the target cluster.
     */
    public String forwardPost(String path, String body) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(defaultClusterUrl + path))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        return response.body();
    }

    public String forwardDelete(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(defaultClusterUrl + path))
                .DELETE()
                .build();
        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        return response.body();
    }
}
