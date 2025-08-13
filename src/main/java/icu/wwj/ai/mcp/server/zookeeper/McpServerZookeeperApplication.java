package icu.wwj.ai.mcp.server.zookeeper;

import icu.wwj.ai.mcp.server.zookeeper.tools.ZooKeeperService;
import org.springframework.ai.tool.ToolCallbackProvider;
import org.springframework.ai.tool.method.MethodToolCallbackProvider;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class McpServerZookeeperApplication {

    public static void main(String[] args) {
        SpringApplication.run(McpServerZookeeperApplication.class, args);
    }

    @Bean
    public ToolCallbackProvider zooKeeperTools(ZooKeeperService zooKeeperService) {
        return MethodToolCallbackProvider.builder().toolObjects(zooKeeperService).build();
    }
}
