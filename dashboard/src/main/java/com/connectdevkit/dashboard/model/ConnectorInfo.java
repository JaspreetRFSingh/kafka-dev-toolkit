package com.connectdevkit.dashboard.model;

import java.util.List;
import java.util.Map;

/**
 * Represents a connector and its current status from the Connect REST API.
 */
public class ConnectorInfo {

    private String name;
    private String state;
    private String type;
    private String workerID;
    private String errorTrace;
    private Map<String, String> config;
    private List<TaskStatus> tasks;
    private String clusterName;

    public ConnectorInfo() {}

    public ConnectorInfo(String name, String clusterName) {
        this.name = name;
        this.clusterName = clusterName;
    }

    // Getters and setters

    public String getName() { return name; }
    public void setName(String name) { this.name = name; }

    public String getState() { return state; }
    public void setState(String state) { this.state = state; }

    public String getType() { return type; }
    public void setType(String type) { this.type = type; }

    public String getWorkerID() { return workerID; }
    public void setWorkerID(String workerID) { this.workerID = workerID; }

    public String getErrorTrace() { return errorTrace; }
    public void setErrorTrace(String errorTrace) { this.errorTrace = errorTrace; }

    public Map<String, String> getConfig() { return config; }
    public void setConfig(Map<String, String> config) { this.config = config; }

    public List<TaskStatus> getTasks() { return tasks; }
    public void setTasks(List<TaskStatus> tasks) { this.tasks = tasks; }

    public String getClusterName() { return clusterName; }
    public void setClusterName(String clusterName) { this.clusterName = clusterName; }

    public boolean isRunning() {
        return "RUNNING".equals(state);
    }

    public boolean isFailed() {
        return "FAILED".equals(state);
    }

    /**
     * Status of a single connector task.
     */
    public static class TaskStatus {
        private int id;
        private String state;
        private String workerID;
        private String trace;

        public int getId() { return id; }
        public void setId(int id) { this.id = id; }

        public String getState() { return state; }
        public void setState(String state) { this.state = state; }

        public String getWorkerID() { return workerID; }
        public void setWorkerID(String workerID) { this.workerID = workerID; }

        public String getTrace() { return trace; }
        public void setTrace(String trace) { this.trace = trace; }
    }
}
