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
import io.modelcontextprotocol.client.McpAsyncClient;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.Tool;
import io.reactivex.rxjava3.core.Maybe;
import io.reactivex.rxjava3.core.Single;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Initializes a MCP tool.
 *
 * <p>This wraps a MCP Tool interface and an active MCP Session. It invokes the MCP Tool through
 * executing the tool from remote MCP Session.
 */
public final class McpAsyncTool extends AbstractMcpTool<McpAsyncClient> {

  private static final Logger logger = LoggerFactory.getLogger(McpAsyncTool.class);

  /**
   * Creates a new McpAsyncTool with the default ObjectMapper.
   *
   * @param mcpTool The MCP tool to wrap.
   * @param mcpSession The MCP session to use to call the tool.
   * @param mcpSessionManager The MCP session manager to use to create new sessions.
   * @throws IllegalArgumentException If mcpTool or mcpSession are null.
   */
  public McpAsyncTool(
      Tool mcpTool, McpAsyncClient mcpSession, McpSessionManager mcpSessionManager) {
    super(mcpTool, mcpSession, mcpSessionManager, JsonBaseModel.getMapper());
  }

  /**
   * Creates a new McpAsyncTool
   *
   * @param mcpTool The MCP tool to wrap.
   * @param mcpSession The MCP session to use to call the tool.
   * @param mcpSessionManager The MCP session manager to use to create new sessions.
   * @param objectMapper The ObjectMapper to use to convert JSON schemas.
   * @throws IllegalArgumentException If mcpTool or mcpSession are null.
   */
  public McpAsyncTool(
      Tool mcpTool,
      McpAsyncClient mcpSession,
      McpSessionManager mcpSessionManager,
      ObjectMapper objectMapper) {
    super(mcpTool, mcpSession, mcpSessionManager, objectMapper);
  }

  /** Creates a tool that maps call results with {@code callToolResultMapper} unless it is null. */
  McpAsyncTool(
      Tool mcpTool,
      McpAsyncClient mcpSession,
      McpSessionManager mcpSessionManager,
      ObjectMapper objectMapper,
      @Nullable CallToolResultMapper callToolResultMapper) {
    super(mcpTool, mcpSession, mcpSessionManager, objectMapper, callToolResultMapper);
  }

  @Override
  public Single<Map<String, Object>> runAsync(Map<String, Object> args, ToolContext toolContext) {
    return runWithSessionRetry(args, McpAsyncTool::callToolOnSession, this::reinitializeSession);
  }

  private Single<McpAsyncClient> reinitializeSession(McpAsyncClient failedSession) {
    return Single.defer(() -> createAndInitializeSession(failedSession));
  }

  private Single<McpAsyncClient> createAndInitializeSession(McpAsyncClient failedSession) {
    McpAsyncClient current = this.mcpSession;
    if (!Objects.equals(current, failedSession)) {
      return Single.just(current);
    }
    McpAsyncClient client =
        checkNotNull(
            this.mcpSessionManager.createAsyncSession(),
            "McpSessionManager returned a null session");
    AtomicBoolean claimed = new AtomicBoolean();
    Runnable closeIfUnclaimed =
        () -> {
          if (claimed.compareAndSet(false, true)
              && !Objects.equals(client, failedSession)
              && !Objects.equals(client, this.mcpSession)) {
            closeQuietly(client);
          }
        };
    try {
      return Single.fromPublisher(
          client
              .initialize()
              .doOnSuccess(initResult -> logger.debug("Initialized replacement MCP async client."))
              .thenReturn(client)
              .map(initialized ->
                  claimOrCloseReplacementSession(failedSession, initialized, claimed))
              .doOnError(e -> closeIfUnclaimed.run())
              .doOnCancel(closeIfUnclaimed));
    } catch (Throwable e) {
      closeIfUnclaimed.run();
      throw e;
    }
  }

  private McpAsyncClient claimOrCloseReplacementSession(
      McpAsyncClient failedSession, McpAsyncClient initialized, AtomicBoolean claimed) {
    if (claimed.compareAndSet(false, true)) {
      McpAsyncClient active = replaceSessionIfUnchanged(failedSession, initialized);
      if (!Objects.equals(active, initialized) && !Objects.equals(initialized, failedSession)) {
        closeQuietly(initialized);
      }
      return active;
    }
    return this.mcpSession;
  }

  private static Single<Optional<CallToolResult>> callToolOnSession(
      McpAsyncClient session, CallToolRequest request) {
    return Single.defer(() ->
        Maybe.fromCompletionStage(session.callTool(request).toFuture())
            .map(Optional::of)
            .defaultIfEmpty(Optional.empty()));
  }

  private static void closeQuietly(McpAsyncClient client) {
    try {
      client.close();
    } catch (RuntimeException e) {
      logger.debug(
          "Failed to close replacement MCP async client ({}).", e.getClass().getSimpleName());
    }
  }
}
