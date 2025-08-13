package icu.wwj.ai.mcp.server.zookeeper.tools;

import lombok.extern.slf4j.Slf4j;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.imps.CuratorFrameworkState;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.springframework.ai.tool.annotation.Tool;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Slf4j
@Service
public class ZooKeeperService {

    private final ConcurrentMap<String, CuratorFramework> clientMap = new ConcurrentHashMap<>();

    @Tool(description = "Connect to ZooKeeper server")
    public String connect(String zookeeperConnectString) {
        log.info("Try connecting to ZooKeeper server: {}", zookeeperConnectString);
        try {
            // Check if connection already exists
            CuratorFramework existingClient = clientMap.get(zookeeperConnectString);
            if (existingClient != null && CuratorFrameworkState.STARTED == existingClient.getState()) {
                log.info("Already connected to ZooKeeper server: {}", zookeeperConnectString);
                return "Already connected to ZooKeeper server: " + zookeeperConnectString;
            }

            CuratorFramework client = CuratorFrameworkFactory.newClient(
                    zookeeperConnectString,
                    new ExponentialBackoffRetry(250, 3, 2000)
            );
            client.start();

            // Wait for connection to be established
            client.blockUntilConnected();

            clientMap.put(zookeeperConnectString, client);
            log.info("Connected to ZooKeeper server: {}", zookeeperConnectString);
            return "Successfully connected to ZooKeeper server: " + zookeeperConnectString;
        } catch (Exception e) {
            log.error("Failed to connect to ZooKeeper server: {}", zookeeperConnectString, e);
            return "Failed to connect to ZooKeeper server: " + zookeeperConnectString + ". Error: " + e.getMessage();
        }
    }

    @Tool(description = "Disconnect from ZooKeeper server")
    public String disconnect(String zookeeperConnectString) {
        log.info("Try disconnecting from ZooKeeper server: {}", zookeeperConnectString);
        try {
            CuratorFramework client = clientMap.remove(zookeeperConnectString);
            if (client != null) {
                client.close();
                log.info("Disconnected from ZooKeeper server: {}", zookeeperConnectString);
                return "Successfully disconnected from ZooKeeper server: " + zookeeperConnectString;
            } else {
                log.info("Not connected to ZooKeeper server: {}", zookeeperConnectString);
                return "Not connected to ZooKeeper server: " + zookeeperConnectString;
            }
        } catch (Exception e) {
            log.error("Failed to disconnect from ZooKeeper server: {}", zookeeperConnectString, e);
            return "Failed to disconnect from ZooKeeper server: " + zookeeperConnectString;
        }
    }

    @Tool(description = "Get data from ZooKeeper path")
    public String get(String zookeeperConnectString, String path) {
        log.info("Try getting data from ZooKeeper path: {} on server: {}", path, zookeeperConnectString);
        CuratorFramework client = clientMap.get(zookeeperConnectString);
        if (client == null) {
            return "Not connected to ZooKeeper server: " + zookeeperConnectString;
        }
        try {
            byte[] data = client.getData().forPath(path);
            String returnValue = data != null ? new String(data) : "null";
            log.info("Return value: {}", returnValue);
            return returnValue;
        } catch (Exception e) {
            log.error("Failed to get data from path: {}", path, e);
            return "Failed to get data from path: " + path + ". Error: " + e.getMessage();
        }
    }

    @Tool(description = "Set data to ZooKeeper path")
    public String set(String zookeeperConnectString, String path, String data) {
        log.info("Try setting data to ZooKeeper path: {} on server: {}", path, zookeeperConnectString);
        CuratorFramework client = clientMap.get(zookeeperConnectString);
        if (client == null) {
            String notConnectedValue = "Not connected to ZooKeeper server: " + zookeeperConnectString;
            log.info("Return value: {}", notConnectedValue);
            return notConnectedValue;
        }
        try {
            client.setData().forPath(path, data.getBytes());
            String successValue = "Successfully set data for path: " + path;
            log.info("Return value: {}", successValue);
            return successValue;
        } catch (Exception e) {
            String errorValue = "Failed to set data for path: " + path + ". Error: " + e.getMessage();
            log.error("Failed to set data for path: {}", path, e);
            log.info("Return value: {}", errorValue);
            return errorValue;
        }
    }

    @Tool(description = "Create ZooKeeper node with data")
    public String create(String zookeeperConnectString, String path, String data) {
        log.info("Try creating ZooKeeper node: {} with data on server: {}", path, zookeeperConnectString);
        CuratorFramework client = clientMap.get(zookeeperConnectString);
        if (client == null) {
            String notConnectedValue = "Not connected to ZooKeeper server: " + zookeeperConnectString;
            log.info("Return value: {}", notConnectedValue);
            return notConnectedValue;
        }
        try {
            String actualPath = client.create()
                    .creatingParentsIfNeeded()
                    .forPath(path, data != null ? data.getBytes() : new byte[0]);
            String successValue = "Successfully created node: " + actualPath;
            log.info("Return value: {}", successValue);
            return successValue;
        } catch (Exception e) {
            String errorValue = "Failed to create node: " + path + ". Error: " + e.getMessage();
            log.error("Failed to create node: {}", path, e);
            log.info("Return value: {}", errorValue);
            return errorValue;
        }
    }

    @Tool(description = "Create ephemeral ZooKeeper node")
    public String createEphemeral(String zookeeperConnectString, String path, String data) {
        log.info("Try creating ephemeral ZooKeeper node: {} with data on server: {}", path, zookeeperConnectString);
        CuratorFramework client = clientMap.get(zookeeperConnectString);
        String result;
        if (client == null) {
            result = "Not connected to ZooKeeper server: " + zookeeperConnectString;
            log.info("Return value: {}", result);
            return result;
        }
        try {
            String actualPath = client.create()
                    .withMode(org.apache.zookeeper.CreateMode.EPHEMERAL)
                    .forPath(path, data != null ? data.getBytes() : new byte[0]);
            result = "Successfully created ephemeral node: " + actualPath;
            log.info("Return value: {}", result);
            return result;
        } catch (Exception e) {
            log.error("Failed to create ephemeral node: {}", path, e);
            result = "Failed to create ephemeral node: " + path + ". Error: " + e.getMessage();
            log.info("Return value: {}", result);
            return result;
        }
    }

    @Tool(description = "Create sequential ZooKeeper node")
    public String createSequential(String zookeeperConnectString, String path, String data) {
        log.info("Try creating sequential ZooKeeper node: {} with data on server: {}", path, zookeeperConnectString);
        CuratorFramework client = clientMap.get(zookeeperConnectString);
        String result;
        if (client == null) {
            result = "Not connected to ZooKeeper server: " + zookeeperConnectString;
            log.info("Return value: {}", result);
            return result;
        }
        try {
            String actualPath = client.create()
                    .withMode(org.apache.zookeeper.CreateMode.PERSISTENT_SEQUENTIAL)
                    .forPath(path, data != null ? data.getBytes() : new byte[0]);
            result = "Successfully created sequential node: " + actualPath;
            log.info("Return value: {}", result);
            return result;
        } catch (Exception e) {
            log.error("Failed to create sequential node: {}", path, e);
            result = "Failed to create sequential node: " + path + ". Error: " + e.getMessage();
            log.info("Return value: {}", result);
            return result;
        }
    }

    @Tool(description = "Delete ZooKeeper node")
    public String delete(String zookeeperConnectString, String path) {
        log.info("Try deleting ZooKeeper node: {} on server: {}", path, zookeeperConnectString);
        CuratorFramework client = clientMap.get(zookeeperConnectString);
        String result;
        if (client == null) {
            result = "Not connected to ZooKeeper server: " + zookeeperConnectString;
            log.info("Return value: {}", result);
            return result;
        }
        try {
            client.delete().deletingChildrenIfNeeded().forPath(path);
            result = "Successfully deleted node: " + path;
            log.info("Return value: {}", result);
            return result;
        } catch (Exception e) {
            log.error("Failed to delete node: {}", path, e);
            result = "Failed to delete node: " + path + ". Error: " + e.getMessage();
            log.info("Return value: {}", result);
            return result;
        }
    }

    @Tool(description = "Check if ZooKeeper node exists")
    public String exists(String zookeeperConnectString, String path) {
        log.info("Check if ZooKeeper node exists: {} on server: {}", path, zookeeperConnectString);
        CuratorFramework client = clientMap.get(zookeeperConnectString);
        String result;
        if (client == null) {
            result = "Not connected to ZooKeeper server: " + zookeeperConnectString;
            log.info("Return value: {}", result);
            return result;
        }
        try {
            result = client.checkExists().forPath(path) != null ? "Node exists: " + path : "Node does not exist: " + path;
            log.info("Return value: {}", result);
            return result;
        } catch (Exception e) {
            log.error("Failed to check existence of node: {}", path, e);
            result = "Failed to check existence of node: " + path + ". Error: " + e.getMessage();
            log.info("Return value: {}", result);
            return result;
        }
    }

    @Tool(description = "List children of ZooKeeper node")
    public String listChildren(String zookeeperConnectString, String path) {
        log.info("List children of ZooKeeper node: {} on server: {}", path, zookeeperConnectString);
        CuratorFramework client = clientMap.get(zookeeperConnectString);
        String result;
        if (client == null) {
            result = "Not connected to ZooKeeper server: " + zookeeperConnectString;
            log.info("Return value: {}", result);
            return result;
        }
        try {
            List<String> children = client.getChildren().forPath(path);
            if (children.isEmpty()) {
                result = "No children found for path: " + path;
                log.info("Return value: {}", result);
                return result;
            }
            result = "Children of " + path + ": " + String.join(", ", children);
            log.info("Return value: {}", result);
            return result;
        } catch (Exception e) {
            log.error("Failed to list children of node: {}", path, e);
            result = "Failed to list children of node: " + path + ". Error: " + e.getMessage();
            log.info("Return value: {}", result);
            return result;
        }
    }

    @Tool(description = "Get node statistics (metadata)")
    public String getStat(String zookeeperConnectString, String path) {
        log.info("Get statistics for ZooKeeper node: {} on server: {}", path, zookeeperConnectString);
        CuratorFramework client = clientMap.get(zookeeperConnectString);
        if (client == null) {
            return "Not connected to ZooKeeper server: " + zookeeperConnectString;
        }
        try {
            org.apache.zookeeper.data.Stat stat = client.checkExists().forPath(path);
            if (stat == null) {
                return "Node does not exist: " + path;
            }
            return String.format("""
                            Node statistics for %s:
                            Version: %d
                            Data Length: %d
                            Children Count: %d
                            Created Time: %d
                            Modified Time: %d""",
                    path, stat.getVersion(), stat.getDataLength(),
                    stat.getNumChildren(), stat.getCtime(), stat.getMtime());
        } catch (Exception e) {
            log.error("Failed to get statistics for node: {}", path, e);
            return "Failed to get statistics for node: " + path + ". Error: " + e.getMessage();
        }
    }

    @Tool(description = "List all active ZooKeeper connections")
    public String listConnections() {
        if (clientMap.isEmpty()) {
            return "No active ZooKeeper connections";
        }
        StringBuilder sb = new StringBuilder("Active ZooKeeper connections:\n");
        clientMap.forEach((connectString, client) -> {
            String state = client.getState().toString();
            sb.append("- ").append(connectString).append(" (").append(state).append(")\n");
        });
        return sb.toString();
    }
}
