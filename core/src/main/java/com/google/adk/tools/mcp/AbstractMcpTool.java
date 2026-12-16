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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.adk.tools.BaseTool;
import com.google.adk.tools.mcp.McpToolException.McpToolDeclarationException;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import com.google.genai.types.FunctionDeclaration;
import io.modelcontextprotocol.spec.McpError;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.Content;
import io.modelcontextprotocol.spec.McpSchema.ErrorCodes;
import io.modelcontextprotocol.spec.McpSchema.JSONRPCResponse.JSONRPCError;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import io.modelcontextprotocol.spec.McpSchema.Tool;
import io.modelcontextprotocol.spec.McpSchema.ToolAnnotations;
import io.modelcontextprotocol.spec.McpTransportSessionNotFoundException;
import io.reactivex.rxjava3.core.Single;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Base class for MCP tools.
 *
 * @param <T> The type of the MCP session client.
 */
public abstract class AbstractMcpTool<T> extends BaseTool {

  private static final Logger logger = LoggerFactory.getLogger(AbstractMcpTool.class);

  private static final int SESSION_TERMINATED_ERROR_CODE = 32600;
  private static final String SESSION_TERMINATED_MESSAGE = "Session terminated";
  private static final String SDK_SESSION_TERMINATED_MESSAGE = "MCP session with server terminated";
  private static final String SDK_LIFECYCLE_INITIALIZER_CLASS =
      "io.modelcontextprotocol.client.LifecycleInitializer";
  private static final String SDK_HANDLE_EXCEPTION_METHOD = "handleException";

  protected final Tool mcpTool;
  protected final McpSessionManager mcpSessionManager;
  protected final ObjectMapper objectMapper;

  // Volatile ensures write visibility in the asynchronous chain for McpAsyncTool.
  protected volatile T mcpSession;

  private final Object sessionReinitLock = new Object();
  private final CallToolResultMapper callToolResultMapper;

  protected AbstractMcpTool(
      Tool mcpTool, T mcpSession, McpSessionManager mcpSessionManager, ObjectMapper objectMapper) {
    this(mcpTool, mcpSession, mcpSessionManager, objectMapper, /* callToolResultMapper= */ null);
  }

  /** Creates a tool that maps call results with {@code callToolResultMapper} unless it is null. */
  AbstractMcpTool(
      Tool mcpTool,
      T mcpSession,
      McpSessionManager mcpSessionManager,
      ObjectMapper objectMapper,
      @Nullable CallToolResultMapper callToolResultMapper) {
    super(
        mcpTool == null ? "" : mcpTool.name(),
        mcpTool == null ? "" : Strings.nullToEmpty(mcpTool.description()));

    checkArgument(mcpTool != null, "mcpTool cannot be null");
    checkArgument(mcpSession != null, "mcpSession cannot be null");
    checkArgument(mcpSessionManager != null, "mcpSessionManager cannot be null");
    checkArgument(objectMapper != null, "objectMapper cannot be null");
    this.mcpTool = mcpTool;
    this.mcpSession = mcpSession;
    this.mcpSessionManager = mcpSessionManager;
    this.objectMapper = objectMapper;
    this.callToolResultMapper =
        callToolResultMapper != null
            ? callToolResultMapper
            : CallToolResultMapper.textOutput(objectMapper);
  }

  public ToolAnnotations annotations() {
    return mcpTool.annotations();
  }

  public Map<String, Object> meta() {
    return mcpTool.meta();
  }

  public T getMcpSession() {
    return this.mcpSession;
  }

  @Override
  public Optional<FunctionDeclaration> declaration() {
    Map<String, Object> inputSchema = this.mcpTool.inputSchema();
    Map<String, Object> outputSchema = this.mcpTool.outputSchema();
    try {
      return Optional.ofNullable(inputSchema)
          .map(
              value -> {
                FunctionDeclaration.Builder builder =
                    FunctionDeclaration.builder()
                        .name(this.name())
                        .description(this.description())
                        .parametersJsonSchema(value);
                Optional.ofNullable(outputSchema).ifPresent(builder::responseJsonSchema);
                return builder.build();
              });
    } catch (RuntimeException e) {
      throw new McpToolDeclarationException(
          String.format(
              "MCP tool:%s failed to get declaration, inputSchema:%s. outputSchema:%s.",
              this.name(), inputSchema, outputSchema),
          e);
    }
  }

  /**
   * Executes a tool call, retrying once only if the server terminated the session, then maps the
   * result.
   */
  final Single<Map<String, Object>> runWithSessionRetry(
      Map<String, Object> args,
      BiFunction<T, CallToolRequest, Single<Optional<CallToolResult>>> callTool,
      Function<T, Single<T>> reinitializeSession) {
    return Single.defer(() -> {
          CallToolRequest request = createCallToolRequest(args);
          T session = this.mcpSession;
          return callTool
              .apply(session, request)
              .onErrorResumeNext(error -> {
                if (isSessionTerminatedError(error)) {
                  logger.info(
                      "MCP session was terminated server-side; retrying {} on a fresh session.",
                      this.name());
                  return reinitializeSession
                      .apply(session)
                      .onErrorResumeNext(initError -> {
                        if (!Objects.equals(initError, error)) {
                          initError.addSuppressed(error);
                        }
                        return Single.error(initError);
                      })
                      .flatMap(freshSession -> callTool.apply(freshSession, request));
                }
                if (isSdkSessionInvalidatedError(error)) {
                  logger.info(
                      "MCP session was terminated server-side; retrying {} on a fresh session.",
                      this.name());
                  // SDK invalidates on HTTP 400/404 and dismisses pending calls; retry joins
                  // re-init.
                  return callTool.apply(session, request);
                }
                return Single.error(error);
              });
        })
        // Mapped after the retry, so a failing mapper does not call the tool again.
        .map(callResult -> mapCallResult(callResult.orElse(null)));
  }

  /**
   * Installs {@code replacement} if {@code failedSession} is still current, returning the active
   * session.
   */
  final T replaceSessionIfUnchanged(T failedSession, T replacement) {
    synchronized (sessionReinitLock) {
      if (Objects.equals(this.mcpSession, failedSession)) {
        this.mcpSession = replacement;
      }
      return this.mcpSession;
    }
  }

  /** Builds a tool call request with an unmodifiable snapshot of {@code args}. */
  private CallToolRequest createCallToolRequest(Map<String, Object> args) {
    return new CallToolRequest(
        this.name(), Collections.unmodifiableMap(new LinkedHashMap<>(args)), /* meta= */ null);
  }

  /**
   * Returns whether {@code error} or its cause chain indicates the server terminated the session.
   */
  @VisibleForTesting
  static boolean isSessionTerminatedError(@Nullable Throwable error) {
    return anyCauseMatches(
        error,
        current ->
            current instanceof McpTransportSessionNotFoundException
                || (current instanceof McpError mcpError && reportsSessionTerminated(mcpError)));
  }

  /**
   * Returns whether {@code error} or its cause chain is the MCP SDK's pending-call dismissal from
   * server-side session invalidation (as opposed to local client close).
   */
  @VisibleForTesting
  static boolean isSdkSessionInvalidatedError(@Nullable Throwable error) {
    return anyCauseMatches(
        error,
        current ->
            current.getClass() == RuntimeException.class
                && Objects.equals(current.getMessage(), SDK_SESSION_TERMINATED_MESSAGE)
                && isFromSdkSessionInvalidation(current));
  }

  private static boolean isFromSdkSessionInvalidation(Throwable error) {
    for (StackTraceElement frame : error.getStackTrace()) {
      if (frame.getClassName().equals(SDK_LIFECYCLE_INITIALIZER_CLASS)
          && frame.getMethodName().equals(SDK_HANDLE_EXCEPTION_METHOD)) {
        return true;
      }
    }
    return false;
  }

  private static boolean anyCauseMatches(
      @Nullable Throwable error, Predicate<Throwable> predicate) {
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    Throwable current = error;
    while (current != null && seen.add(current)) {
      if (predicate.test(current)) {
        return true;
      }
      current = current.getCause();
    }
    return false;
  }

  private static boolean reportsSessionTerminated(McpError error) {
    JSONRPCError jsonRpcError = error.getJsonRpcError();
    if (jsonRpcError == null) {
      return false;
    }
    int code = jsonRpcError.code();
    return code == SESSION_TERMINATED_ERROR_CODE
        || (code == ErrorCodes.INVALID_REQUEST
            && Objects.equals(jsonRpcError.message(), SESSION_TERMINATED_MESSAGE));
  }

  /** Converts a call result into the tool response; a null result is reported as an error. */
  private Map<String, Object> mapCallResult(@Nullable CallToolResult callResult) {
    if (callResult == null) {
      return wrapCallResult(objectMapper, name(), null);
    }
    return checkNotNull(
        callToolResultMapper.map(mcpTool, callResult),
        "CallToolResultMapper returned null for tool %s",
        name());
  }

  @SuppressWarnings("PreferredInterfaceType") // BaseTool.runAsync() returns Map<String, Object>
  protected static Map<String, Object> wrapCallResult(
      ObjectMapper objectMapper, String mcpToolName, CallToolResult callResult) {
    if (callResult == null) {
      return ImmutableMap.of("error", "MCP framework error: CallToolResult was null");
    }
    List<Content> contents = callResult.content();
    Boolean isToolError = callResult.isError();

    if (isToolError != null && isToolError) {
      String errorMessage = "Tool execution failed.";
      if (contents != null
          && !contents.isEmpty()
          && contents.get(0) instanceof TextContent textContent) {
        if (textContent.text() != null && !textContent.text().isEmpty()) {
          errorMessage += " Details: " + textContent.text();
        }
      }
      return ImmutableMap.of("error", errorMessage);
    }

    if (contents == null || contents.isEmpty()) {
      return ImmutableMap.of();
    }

    List<String> textOutputs = new ArrayList<>();
    for (Content content : contents) {
      if (content instanceof TextContent textContent) {
        if (textContent.text() != null) {
          textOutputs.add(textContent.text());
        }
      }
    }

    if (textOutputs.isEmpty()) {
      return ImmutableMap.of(
          "error",
          "Tool '" + mcpToolName + "' returned content that is not TextContent.",
          "content_details",
          contents.toString());
    }

    List<Map<String, Object>> resultMaps = new ArrayList<>();
    for (String textOutput : textOutputs) {
      try {
        resultMaps.add(
            objectMapper.readValue(textOutput, new TypeReference<Map<String, Object>>() {}));
      } catch (JsonProcessingException e) {
        resultMaps.add(ImmutableMap.of("text", textOutput));
      }
    }
    return ImmutableMap.of("text_output", resultMaps);
  }
}
