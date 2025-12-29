package com.kv.demo.dashboard;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.javalin.Javalin;
import io.javalin.http.staticfiles.Location;
import io.javalin.websocket.WsContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Web dashboard server for visualizing the RAFT cluster.
 */
public class DashboardServer {
    
    private static final Logger log = LoggerFactory.getLogger(DashboardServer.class);
    
    private final Javalin app;
    private final int port;
    private final Set<WsContext> wsClients = ConcurrentHashMap.newKeySet();
    private final ObjectMapper objectMapper = new ObjectMapper();
    private DashboardEventHandler eventHandler;
    
    public DashboardServer(int port) {
        this.port = port;
        this.app = Javalin.create(config -> {
            config.staticFiles.add(staticFiles -> {
                staticFiles.hostedPath = "/";
                staticFiles.directory = "/dashboard";
                staticFiles.location = Location.CLASSPATH;
            });
        });
        
        setupRoutes();
        setupWebSocket();
    }
    
    public void setEventHandler(DashboardEventHandler handler) {
        this.eventHandler = handler;
    }
    
    private void setupRoutes() {
        // API endpoints
        app.get("/api/status", ctx -> {
            if (eventHandler != null) {
                ctx.json(eventHandler.getClusterStatus());
            } else {
                ctx.json(Map.of("error", "No cluster connected"));
            }
        });
        
        app.post("/api/put", ctx -> {
            String key = ctx.queryParam("key");
            String value = ctx.queryParam("value");
            if (eventHandler != null && key != null && value != null) {
                try {
                    eventHandler.handlePut(key, value);
                    ctx.json(Map.of("success", true, "message", "OK"));
                } catch (Exception e) {
                    ctx.json(Map.of("success", false, "message", e.getMessage()));
                }
            } else {
                ctx.json(Map.of("success", false, "message", "Invalid request"));
            }
        });
        
        app.get("/api/get", ctx -> {
            String key = ctx.queryParam("key");
            if (eventHandler != null && key != null) {
                try {
                    String value = eventHandler.handleGet(key);
                    ctx.json(Map.of("success", true, "value", value != null ? value : ""));
                } catch (Exception e) {
                    ctx.json(Map.of("success", false, "message", e.getMessage()));
                }
            } else {
                ctx.json(Map.of("success", false, "message", "Invalid request"));
            }
        });
        
        app.post("/api/delete", ctx -> {
            String key = ctx.queryParam("key");
            if (eventHandler != null && key != null) {
                try {
                    eventHandler.handleDelete(key);
                    ctx.json(Map.of("success", true, "message", "Deleted"));
                } catch (Exception e) {
                    ctx.json(Map.of("success", false, "message", e.getMessage()));
                }
            } else {
                ctx.json(Map.of("success", false, "message", "Invalid request"));
            }
        });
        
        app.post("/api/kill", ctx -> {
            String nodeId = ctx.queryParam("nodeId");
            if (eventHandler != null && nodeId != null) {
                try {
                    eventHandler.killNode(nodeId);
                    ctx.json(Map.of("success", true, "message", "Node killed"));
                } catch (Exception e) {
                    ctx.json(Map.of("success", false, "message", e.getMessage()));
                }
            } else {
                ctx.json(Map.of("success", false, "message", "Invalid request"));
            }
        });
        
        app.post("/api/restart", ctx -> {
            String nodeId = ctx.queryParam("nodeId");
            if (eventHandler != null && nodeId != null) {
                try {
                    eventHandler.restartNode(nodeId);
                    ctx.json(Map.of("success", true, "message", "Node restarted"));
                } catch (Exception e) {
                    ctx.json(Map.of("success", false, "message", e.getMessage()));
                }
            } else {
                ctx.json(Map.of("success", false, "message", "Invalid request"));
            }
        });
    }
    
    private void setupWebSocket() {
        app.ws("/ws", ws -> {
            ws.onConnect(ctx -> {
                log.info("WebSocket client connected");
                wsClients.add(ctx);
                // Send initial status
                if (eventHandler != null) {
                    try {
                        String json = objectMapper.writeValueAsString(
                            Map.of("type", "status", "data", eventHandler.getClusterStatus())
                        );
                        ctx.send(json);
                    } catch (Exception e) {
                        log.error("Error sending initial status", e);
                    }
                }
            });
            
            ws.onClose(ctx -> {
                log.info("WebSocket client disconnected");
                wsClients.remove(ctx);
            });
            
            ws.onError(ctx -> {
                log.error("WebSocket error", ctx.error());
                wsClients.remove(ctx);
            });
        });
    }
    
    /**
     * Broadcast an event to all connected WebSocket clients.
     */
    public void broadcast(String eventType, Object data) {
        try {
            String json = objectMapper.writeValueAsString(Map.of("type", eventType, "data", data));
            wsClients.removeIf(ctx -> {
                try {
                    ctx.send(json);
                    return false;
                } catch (Exception e) {
                    return true; // Remove failed clients
                }
            });
        } catch (Exception e) {
            log.error("Error broadcasting event", e);
        }
    }
    
    public void start() {
        app.start(port);
        log.info("Dashboard server started at http://localhost:{}", port);
    }
    
    public void stop() {
        app.stop();
        log.info("Dashboard server stopped");
    }
    
    /**
     * Interface for handling dashboard events.
     */
    public interface DashboardEventHandler {
        Map<String, Object> getClusterStatus();
        void handlePut(String key, String value) throws Exception;
        String handleGet(String key) throws Exception;
        void handleDelete(String key) throws Exception;
        void killNode(String nodeId) throws Exception;
        void restartNode(String nodeId) throws Exception;
    }
}

