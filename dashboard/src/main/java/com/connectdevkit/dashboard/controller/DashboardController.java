package com.connectdevkit.dashboard.controller;

import com.connectdevkit.dashboard.model.ClusterStatus;
import com.connectdevkit.dashboard.model.ConnectorInfo;
import com.connectdevkit.dashboard.service.ConnectClusterService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

/**
 * REST controller for the Kafka Connect Dashboard API.
 *
 * <p>All endpoints return JSON. The dashboard frontend (served from
 * {@code src/main/resources/static/}) calls these endpoints.
 */
@RestController
@RequestMapping("/api")
@CrossOrigin(origins = "*")
public class DashboardController {

    private final ConnectClusterService clusterService;

    public DashboardController(ConnectClusterService clusterService) {
        this.clusterService = clusterService;
    }

    /**
     * GET /api/clusters — list all configured clusters with aggregated status.
     */
    @GetMapping("/clusters")
    public List<ClusterStatus> listClusters() {
        return clusterService.getAllClusterStatuses();
    }

    /**
     * GET /api/clusters/{name} — get detailed status for a specific cluster.
     */
    @GetMapping("/clusters/{name}")
    public ResponseEntity<ClusterStatus> getCluster(@PathVariable String name) {
        ClusterStatus status = clusterService.getClusterStatus(name);
        if (status == null) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok(status);
    }

    /**
     * POST /api/clusters/{name}/refresh — manually refresh a cluster's status.
     */
    @PostMapping("/clusters/{name}/refresh")
    public ResponseEntity<ClusterStatus> refreshCluster(@PathVariable String name,
                                                         @RequestParam(required = false) String url) {
        ClusterStatus existing = clusterService.getClusterStatus(name);
        String targetUrl = url != null ? url : (existing != null ? existing.getUrl() : "http://localhost:8083");
        ClusterStatus refreshed = clusterService.refreshCluster(name, targetUrl);
        return ResponseEntity.ok(refreshed);
    }

    /**
     * GET /api/clusters/{clusterName}/connectors — list connectors in a cluster.
     */
    @GetMapping("/clusters/{clusterName}/connectors")
    public ResponseEntity<List<ConnectorInfo>> listConnectors(@PathVariable String clusterName) {
        ClusterStatus status = clusterService.getClusterStatus(clusterName);
        if (status == null) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok(status.getConnectors());
    }

    /**
     * GET /api/clusters/{clusterName}/connectors/{name} — get a specific connector.
     */
    @GetMapping("/clusters/{clusterName}/connectors/{name}")
    public ResponseEntity<ConnectorInfo> getConnector(@PathVariable String clusterName,
                                                       @PathVariable String name) {
        ClusterStatus status = clusterService.getClusterStatus(clusterName);
        if (status == null || status.getConnectors() == null) {
            return ResponseEntity.notFound().build();
        }
        return status.getConnectors().stream()
                .filter(c -> name.equals(c.getName()))
                .findFirst()
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    /**
     * POST /api/clusters/{clusterName}/connectors — deploy a new connector.
     */
    @PostMapping("/clusters/{clusterName}/connectors")
    public ResponseEntity<String> createConnector(@PathVariable String clusterName,
                                                   @RequestBody String body) {
        try {
            String response = clusterService.forwardPost("/connectors", body);
            clusterService.refreshCluster(clusterName, clusterService.getClusterStatus(clusterName).getUrl());
            return ResponseEntity.ok(response);
        } catch (Exception e) {
            return ResponseEntity.internalServerError().body("{\"error\": \"" + e.getMessage() + "\"}");
        }
    }

    /**
     * DELETE /api/clusters/{clusterName}/connectors/{name} — delete a connector.
     */
    @DeleteMapping("/clusters/{clusterName}/connectors/{name}")
    public ResponseEntity<Void> deleteConnector(@PathVariable String clusterName,
                                                 @PathVariable String name) {
        try {
            clusterService.forwardDelete("/connectors/" + name);
            return ResponseEntity.noContent().build();
        } catch (Exception e) {
            return ResponseEntity.internalServerError().build();
        }
    }

    /**
     * GET /api/health — health check endpoint for monitoring.
     */
    @GetMapping("/health")
    public Map<String, Object> health() {
        List<ClusterStatus> clusters = clusterService.getAllClusterStatuses();
        long reachable = clusters.stream().filter(ClusterStatus::isReachable).count();
        return Map.of(
                "status", reachable > 0 ? "UP" : "DOWN",
                "clusters", clusters.size(),
                "reachable", reachable
        );
    }
}
