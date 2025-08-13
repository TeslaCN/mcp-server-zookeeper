# ZooKeeper MCP Server

Requirements:
- Java 17 or higher

Build:
```shell
./mvnw -DskipTests clean package
```

Server configuration example:
```json
{
  "servers": {
    "zookeeper": {
      "command": "java",
      "args": [
        "-Dspring.ai.mcp.server.stdio=true",
        "-Dspring.main.web-application-type=none",
        "-Dlogging.pattern.console=",
        "-jar",
        "/path/to/mcp-server-zookeeper-0.0.1-SNAPSHOT.jar"
      ]
    }
  }
}
```