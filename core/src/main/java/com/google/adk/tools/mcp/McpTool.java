/*
 * Copyright 2025 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.adk.tools.mcp;

import static com.google.common.base.Preconditions.checkNotNull;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.adk.JsonBaseModel;
import com.google.adk.tools.ToolContext;
import io.modelcontextprotocol.client.McpSyncClient;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.Tool;
import io.reactivex.rxjava3.core.Single;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Initializes a MCP tool.
 *
 * <p>This wraps a MCP Tool interface and an active MCP Session. It invokes the MCP Tool through
 * executing the tool from remote MCP Session.
 */
public final class McpTool extends AbstractMcpTool<McpSyncClient> {

  private static final Logger logger = LoggerFactory.getLogger(McpTool.class);

  /**
   * Creates a new McpTool with the default ObjectMapper.
   *
   * @param mcpTool The MCP tool to wrap.
   * @param mcpSession The MCP session to use to call the tool.
   * @param mcpSessionManager The MCP session manager to use to create new sessions.
   * @throws IllegalArgumentException If mcpTool or mcpSession are null.
   */
  public McpTool(Tool mcpTool, McpSyncClient mcpSession, McpSessionManager mcpSessionManager) {
    super(mcpTool, mcpSession, mcpSessionManager, JsonBaseModel.getMapper());
  }

  /**
   * Creates a new McpTool with the default ObjectMapper.
   *
   * @param mcpTool The MCP tool to wrap.
   * @param mcpSession The MCP session to use to call the tool.
   * @param mcpSessionManager The MCP session manager to use to create new sessions.
   * @param objectMapper The ObjectMapper to use to convert JSON schemas.
   * @throws IllegalArgumentException If mcpTool or mcpSession are null.
   */
  public McpTool(
      Tool mcpTool,
      McpSyncClient mcpSession,
      McpSessionManager mcpSessionManager,
      ObjectMapper objectMapper) {
    super(mcpTool, mcpSession, mcpSessionManager, objectMapper);
  }

  /** Creates a tool that maps call results with {@code callToolResultMapper} unless it is null. */
  McpTool(
      Tool mcpTool,
      McpSyncClient mcpSession,
      McpSessionManager mcpSessionManager,
      ObjectMapper objectMapper,
      @Nullable CallToolResultMapper callToolResultMapper) {
    super(mcpTool, mcpSession, mcpSessionManager, objectMapper, callToolResultMapper);
  }

  @Override
  public Single<Map<String, Object>> runAsync(Map<String, Object> args, ToolContext toolContext) {
    return runWithSessionRetry(
        args,
        McpTool::callToolOnSession,
        failedSession -> Single.fromCallable(() -> reinitializeSession(failedSession)));
  }

  private McpSyncClient reinitializeSession(McpSyncClient failedSession) {
    McpSyncClient current = this.mcpSession;
    if (!Objects.equals(current, failedSession)) {
      return current;
    }
    McpSyncClient replacement =
        checkNotNull(
            this.mcpSessionManager.createSession(), "McpSessionManager returned a null session");
    McpSyncClient active = replaceSessionIfUnchanged(failedSession, replacement);
    if (!Objects.equals(active, replacement) && !Objects.equals(replacement, failedSession)) {
      closeQuietly(replacement);
    }
    return active;
  }

  private static Single<Optional<CallToolResult>> callToolOnSession(
      McpSyncClient session, CallToolRequest request) {
    return Single.fromCallable(() -> Optional.ofNullable(session.callTool(request)));
  }

  private static void closeQuietly(McpSyncClient client) {
    try {
      client.close();
    } catch (RuntimeException e) {
      logger.debug(
          "Failed to close replacement MCP sync client ({}).", e.getClass().getSimpleName());
    }
  }
}
