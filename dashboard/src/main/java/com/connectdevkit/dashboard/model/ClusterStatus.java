package com.connectdevkit.dashboard.model;

import java.time.Instant;
import java.util.List;

/**
 * Aggregated status of a single Kafka Connect cluster.
 */
public class ClusterStatus {

    private String name;
    private String url;
    private boolean reachable;
    private String version;
    private String commit;
    private int totalConnectors;
    private int runningConnectors;
    private int failedConnectors;
    private int pausedConnectors;
    private List<ConnectorInfo> connectors;
    private Instant lastRefreshed;
    private String errorMessage;

    public ClusterStatus() {}

    public ClusterStatus(String name, String url) {
        this.name = name;
        this.url = url;
    }

    public String getName() { return name; }
    public void setName(String name) { this.name = name; }

    public String getUrl() { return url; }
    public void setUrl(String url) { this.url = url; }

    public boolean isReachable() { return reachable; }
    public void setReachable(boolean reachable) { this.reachable = reachable; }

    public String getVersion() { return version; }
    public void setVersion(String version) { this.version = version; }

    public String getCommit() { return commit; }
    public void setCommit(String commit) { this.commit = commit; }

    public int getTotalConnectors() { return totalConnectors; }
    public void setTotalConnectors(int totalConnectors) { this.totalConnectors = totalConnectors; }

    public int getRunningConnectors() { return runningConnectors; }
    public void setRunningConnectors(int runningConnectors) { this.runningConnectors = runningConnectors; }

    public int getFailedConnectors() { return failedConnectors; }
    public void setFailedConnectors(int failedConnectors) { this.failedConnectors = failedConnectors; }

    public int getPausedConnectors() { return pausedConnectors; }
    public void setPausedConnectors(int pausedConnectors) { this.pausedConnectors = pausedConnectors; }

    public List<ConnectorInfo> getConnectors() { return connectors; }
    public void setConnectors(List<ConnectorInfo> connectors) {
        this.connectors = connectors;
        if (connectors != null) {
            this.totalConnectors = connectors.size();
            this.runningConnectors = (int) connectors.stream().filter(ConnectorInfo::isRunning).count();
            this.failedConnectors  = (int) connectors.stream().filter(ConnectorInfo::isFailed).count();
            this.pausedConnectors  = (int) connectors.stream()
                    .filter(c -> "PAUSED".equals(c.getState())).count();
        }
    }

    public Instant getLastRefreshed() { return lastRefreshed; }
    public void setLastRefreshed(Instant lastRefreshed) { this.lastRefreshed = lastRefreshed; }

    public String getErrorMessage() { return errorMessage; }
    public void setErrorMessage(String errorMessage) { this.errorMessage = errorMessage; }
}
