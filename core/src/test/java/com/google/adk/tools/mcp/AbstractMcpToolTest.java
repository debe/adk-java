/*
 * Copyright 2026 Google LLC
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

import static com.google.adk.testing.TestUtils.createEvent;
import static com.google.adk.testing.TestUtils.createInvocationContext;
import static com.google.adk.testing.TestUtils.createTestAgentBuilder;
import static com.google.adk.testing.TestUtils.createTestLlm;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.truth.Truth.assertThat;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.adk.agents.InvocationContext;
import com.google.adk.events.Event;
import com.google.adk.flows.llmflows.Functions;
import com.google.adk.models.LlmResponse;
import com.google.adk.tools.BaseTool;
import com.google.adk.tools.ToolContext;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.genai.types.Content;
import com.google.genai.types.FunctionCall;
import com.google.genai.types.Part;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.modelcontextprotocol.client.McpAsyncClient;
import io.modelcontextprotocol.client.McpSyncClient;
import io.modelcontextprotocol.json.McpJsonDefaults;
import io.modelcontextprotocol.spec.McpError;
import io.modelcontextprotocol.spec.McpSchema;
import io.modelcontextprotocol.spec.McpSchema.CallToolRequest;
import io.modelcontextprotocol.spec.McpSchema.CallToolResult;
import io.modelcontextprotocol.spec.McpSchema.ImageContent;
import io.modelcontextprotocol.spec.McpSchema.JSONRPCResponse.JSONRPCError;
import io.modelcontextprotocol.spec.McpSchema.TextContent;
import io.modelcontextprotocol.spec.McpTransportSessionClosedException;
import io.modelcontextprotocol.spec.McpTransportSessionNotFoundException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.ArgumentCaptor;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

@RunWith(JUnit4.class)
public final class AbstractMcpToolTest {

  private static final McpSchema.Tool MY_TOOL =
      McpSchema.Tool.builder("my_tool", ImmutableMap.of("type", "object")).build();

  private static final McpSchema.Tool NULLABLE_TOOL =
      McpSchema.Tool.builder(
              "set_value",
              ImmutableMap.of(
                  "type",
                  "object",
                  "properties",
                  ImmutableMap.of(
                      "value", ImmutableMap.of("type", ImmutableList.of("string", "null")))))
          .build();

  private static final CallToolResult TEXT_AND_IMAGE_RESULT =
      CallToolResult.builder(
              ImmutableList.of(
                  TextContent.builder("{\"count\": 2}").build(),
                  ImageContent.builder("aW1hZ2U=", "image/png").build()))
          .structuredContent(ImmutableMap.of("count", 2))
          .build();

  private static final CallToolResultMapper THROWING_MAPPER =
      (mcpTool, callResult) -> {
        throw new IllegalStateException("mapper failed");
      };

  private ObjectMapper objectMapper;

  @Before
  public void setUp() {
    objectMapper = new ObjectMapper();
  }

  @Test
  public void testWrapCallResult_success() {
    CallToolResult result =
        CallToolResult.builder()
            .content(ImmutableList.of(TextContent.builder("success").build()))
            .isError(false)
            .build();

    Map<String, Object> map = AbstractMcpTool.wrapCallResult(objectMapper, "my_tool", result);

    assertThat(map).containsKey("text_output");
    List<?> content = (List<?>) map.get("text_output");
    assertThat(content).hasSize(1);

    Map<?, ?> contentItem = (Map<?, ?>) content.get(0);
    assertThat(contentItem).containsEntry("text", "success");
  }

  @Test
  public void instantiateWithToolBuilder_nullDescription_succeeds() {
    McpSyncClient sessionMock = mock(McpSyncClient.class);
    McpSessionManager managerMock = mock(McpSessionManager.class);
    McpSchema.Tool schemaTool =
        McpSchema.Tool.builder("realTool", ImmutableMap.of("type", "object")).build();

    McpTool tool = new McpTool(schemaTool, sessionMock, managerMock, objectMapper);

    assertEquals("", tool.description());
    assertEquals("realTool", tool.name());
  }

  @Test
  public void mcpToolRunAsync_sendsNameAndArgumentsWithoutMeta() {
    McpSyncClient sessionMock = mock(McpSyncClient.class);
    when(sessionMock.callTool(any()))
        .thenReturn(
            CallToolResult.builder(ImmutableList.of(TextContent.builder("ok").build())).build());
    McpSchema.Tool schemaTool =
        McpSchema.Tool.builder("my_tool", ImmutableMap.of("type", "object")).build();
    McpSessionManager managerMock = mock(McpSessionManager.class);
    McpTool tool = new McpTool(schemaTool, sessionMock, managerMock, objectMapper);

    Map<String, Object> result =
        tool.runAsync(ImmutableMap.of("query", "shoes"), mock(ToolContext.class)).blockingGet();

    assertThat(result).containsKey("text_output");
    ArgumentCaptor<CallToolRequest> request = ArgumentCaptor.forClass(CallToolRequest.class);
    verify(sessionMock).callTool(request.capture());
    assertThat(request.getValue().name()).isEqualTo("my_tool");
    assertThat(request.getValue().arguments()).containsExactly("query", "shoes");
    assertThat(request.getValue().meta()).isNull();
    verifyNoInteractions(managerMock);
  }

  @Test
  public void mcpAsyncToolRunAsync_sendsNameAndArgumentsWithoutMeta() {
    McpAsyncClient sessionMock = mock(McpAsyncClient.class);
    when(sessionMock.callTool(any()))
        .thenReturn(
            Mono.just(
                CallToolResult.builder(ImmutableList.of(TextContent.builder("ok").build()))
                    .build()));
    McpSchema.Tool schemaTool =
        McpSchema.Tool.builder("my_tool", ImmutableMap.of("type", "object")).build();
    McpSessionManager managerMock = mock(McpSessionManager.class);
    McpAsyncTool tool = new McpAsyncTool(schemaTool, sessionMock, managerMock, objectMapper);

    Map<String, Object> result =
        tool.runAsync(ImmutableMap.of("query", "shoes"), mock(ToolContext.class)).blockingGet();

    assertThat(result).containsKey("text_output");
    ArgumentCaptor<CallToolRequest> request = ArgumentCaptor.forClass(CallToolRequest.class);
    verify(sessionMock).callTool(request.capture());
    assertThat(request.getValue().name()).isEqualTo("my_tool");
    assertThat(request.getValue().arguments()).containsExactly("query", "shoes");
    assertThat(request.getValue().meta()).isNull();
    verifyNoInteractions(managerMock);
  }

  @Test
  public void mcpToolRunAsync_withoutMapper_returnsOnlyTextOutput() {
    McpSyncClient sessionMock = mock(McpSyncClient.class);
    when(sessionMock.callTool(any())).thenReturn(TEXT_AND_IMAGE_RESULT);
    McpTool tool = new McpTool(MY_TOOL, sessionMock, mock(McpSessionManager.class), objectMapper);

    Map<String, Object> result =
        tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).blockingGet();

    assertThat(result)
        .containsExactly("text_output", ImmutableList.of(ImmutableMap.of("count", 2)));
  }

  @Test
  public void mcpAsyncToolRunAsync_withoutMapper_returnsOnlyTextOutput() {
    McpAsyncClient sessionMock = mock(McpAsyncClient.class);
    when(sessionMock.callTool(any())).thenReturn(Mono.just(TEXT_AND_IMAGE_RESULT));
    McpAsyncTool tool =
        new McpAsyncTool(MY_TOOL, sessionMock, mock(McpSessionManager.class), objectMapper);

    Map<String, Object> result =
        tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).blockingGet();

    assertThat(result)
        .containsExactly("text_output", ImmutableList.of(ImmutableMap.of("count", 2)));
  }

  @Test
  public void mcpToolRunAsync_withCallToolResultMapper_returnsMapperResponseForRawResult() {
    McpSyncClient sessionMock = mock(McpSyncClient.class);
    when(sessionMock.callTool(any())).thenReturn(TEXT_AND_IMAGE_RESULT);
    List<CallToolResult> mappedResults = new ArrayList<>();
    McpTool tool =
        new McpTool(
            MY_TOOL,
            sessionMock,
            mock(McpSessionManager.class),
            objectMapper,
            recordingMapper(mappedResults));

    Map<String, Object> result =
        tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).blockingGet();

    assertThat(result)
        .containsExactly(
            "tool", "my_tool", "structured", ImmutableMap.of("count", 2), "contentItems", 2);
    assertThat(mappedResults).hasSize(1);
    assertThat(mappedResults.get(0)).isSameInstanceAs(TEXT_AND_IMAGE_RESULT);
  }

  @Test
  public void mcpAsyncToolRunAsync_withCallToolResultMapper_returnsMapperResponseForRawResult() {
    McpAsyncClient sessionMock = mock(McpAsyncClient.class);
    when(sessionMock.callTool(any())).thenReturn(Mono.just(TEXT_AND_IMAGE_RESULT));
    List<CallToolResult> mappedResults = new ArrayList<>();
    McpAsyncTool tool =
        new McpAsyncTool(
            MY_TOOL,
            sessionMock,
            mock(McpSessionManager.class),
            objectMapper,
            recordingMapper(mappedResults));

    Map<String, Object> result =
        tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).blockingGet();

    assertThat(result)
        .containsExactly(
            "tool", "my_tool", "structured", ImmutableMap.of("count", 2), "contentItems", 2);
    assertThat(mappedResults).hasSize(1);
    assertThat(mappedResults.get(0)).isSameInstanceAs(TEXT_AND_IMAGE_RESULT);
  }

  @Test
  public void mcpToolRunAsync_withCallToolResultMapper_mapsErrorResults() {
    CallToolResult errorResult =
        CallToolResult.builder(ImmutableList.of(TextContent.builder("quota exceeded").build()))
            .isError(true)
            .build();
    McpSyncClient sessionMock = mock(McpSyncClient.class);
    when(sessionMock.callTool(any())).thenReturn(errorResult);
    McpTool tool =
        new McpTool(
            MY_TOOL,
            sessionMock,
            mock(McpSessionManager.class),
            objectMapper,
            (mcpTool, callResult) -> ImmutableMap.of("isError", callResult.isError()));

    Map<String, Object> result =
        tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).blockingGet();

    assertThat(result).containsExactly("isError", true);
  }

  @Test
  public void mcpToolRunAsync_mapperThrows_failsWithoutCallingToolAgain() {
    McpSyncClient sessionMock = mock(McpSyncClient.class);
    when(sessionMock.callTool(any())).thenReturn(TEXT_AND_IMAGE_RESULT);
    McpSessionManager managerMock = mock(McpSessionManager.class);
    McpTool tool = new McpTool(MY_TOOL, sessionMock, managerMock, objectMapper, THROWING_MAPPER);

    tool.runAsync(ImmutableMap.of(), mock(ToolContext.class))
        .test()
        .awaitDone(5, SECONDS)
        .assertError(IllegalStateException.class);

    verify(sessionMock).callTool(any());
    verifyNoInteractions(managerMock);
  }

  @Test
  public void mcpAsyncToolRunAsync_mapperThrows_failsWithoutCallingToolAgain() {
    McpAsyncClient sessionMock = mock(McpAsyncClient.class);
    when(sessionMock.callTool(any())).thenReturn(Mono.just(TEXT_AND_IMAGE_RESULT));
    McpSessionManager managerMock = mock(McpSessionManager.class);
    McpAsyncTool tool =
        new McpAsyncTool(MY_TOOL, sessionMock, managerMock, objectMapper, THROWING_MAPPER);

    tool.runAsync(ImmutableMap.of(), mock(ToolContext.class))
        .test()
        .awaitDone(5, SECONDS)
        .assertError(IllegalStateException.class);

    verify(sessionMock).callTool(any());
    verifyNoInteractions(managerMock);
  }

  @Test
  public void mcpToolRunAsync_mapperBuildingOnTextOutput_keepsTextOutputAndAddsStructuredContent() {
    McpSyncClient sessionMock = mock(McpSyncClient.class);
    when(sessionMock.callTool(any())).thenReturn(TEXT_AND_IMAGE_RESULT);
    CallToolResultMapper textOutput = CallToolResultMapper.textOutput(objectMapper);
    McpTool tool =
        new McpTool(
            MY_TOOL,
            sessionMock,
            mock(McpSessionManager.class),
            objectMapper,
            (mcpTool, callResult) ->
                ImmutableMap.<String, Object>builder()
                    .putAll(textOutput.map(mcpTool, callResult))
                    .put("structuredContent", callResult.structuredContent())
                    .buildOrThrow());

    Map<String, Object> result =
        tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).blockingGet();

    assertThat(result)
        .containsExactly(
            "text_output",
            ImmutableList.of(ImmutableMap.of("count", 2)),
            "structuredContent",
            ImmutableMap.of("count", 2));
  }

  @Test
  public void mcpToolRunAsync_withFullResultMapper_returnsWholeResult() {
    McpSyncClient sessionMock = mock(McpSyncClient.class);
    when(sessionMock.callTool(any())).thenReturn(TEXT_AND_IMAGE_RESULT);
    McpTool tool =
        new McpTool(
            MY_TOOL,
            sessionMock,
            mock(McpSessionManager.class),
            objectMapper,
            CallToolResultMapper.fullResult());

    Map<String, Object> result =
        tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).blockingGet();

    assertThat(result)
        .containsExactly(
            "content",
            ImmutableList.of(
                ImmutableMap.of("type", "text", "text", "{\"count\": 2}"),
                ImmutableMap.of("type", "image", "data", "aW1hZ2U=", "mimeType", "image/png")),
            "isError",
            false,
            "structuredContent",
            ImmutableMap.of("count", 2));
  }

  @Test
  public void fullResultMapper_withAfterToolCallback_callbackReshapesWholeResult() {
    McpSyncClient sessionMock = mock(McpSyncClient.class);
    when(sessionMock.callTool(any())).thenReturn(TEXT_AND_IMAGE_RESULT);
    McpTool tool =
        new McpTool(
            MY_TOOL,
            sessionMock,
            mock(McpSessionManager.class),
            objectMapper,
            CallToolResultMapper.fullResult());
    InvocationContext invocationContext =
        createInvocationContext(
            createTestAgentBuilder(createTestLlm(LlmResponse.builder().build()))
                .afterToolCallbackSync(
                    (unusedInvocationContext,
                        unusedTool,
                        unusedArgs,
                        unusedToolContext,
                        response) -> {
                      Map<?, ?> result = (Map<?, ?>) response;
                      Object structured = result.get("structuredContent");
                      if (structured == null || Objects.equals(result.get("isError"), true)) {
                        return Optional.empty();
                      }
                      return Optional.of(ImmutableMap.of("result", structured));
                    })
                .build());
    Event event =
        createEvent("event").toBuilder()
            .content(
                Content.fromParts(
                    Part.builder()
                        .functionCall(
                            FunctionCall.builder()
                                .id("call_id")
                                .name("my_tool")
                                .args(ImmutableMap.of())
                                .build())
                        .build()))
            .build();

    Event functionResponseEvent =
        Functions.handleFunctionCalls(invocationContext, event, ImmutableMap.of("my_tool", tool))
            .blockingGet();

    assertThat(getOnlyElement(functionResponseEvent.functionResponses()).response())
        .hasValue(ImmutableMap.of("result", ImmutableMap.of("count", 2)));
  }

  @Test
  public void mcpToolRunAsync_mapperReturnsNull_failsWithMapperMessage() {
    McpSyncClient sessionMock = mock(McpSyncClient.class);
    when(sessionMock.callTool(any())).thenReturn(TEXT_AND_IMAGE_RESULT);
    McpTool tool =
        new McpTool(
            MY_TOOL,
            sessionMock,
            mock(McpSessionManager.class),
            objectMapper,
            (mcpTool, callResult) -> null);

    var call = tool.runAsync(ImmutableMap.of(), mock(ToolContext.class));
    NullPointerException exception = assertThrows(NullPointerException.class, call::blockingGet);

    assertThat(exception).hasMessageThat().contains("CallToolResultMapper returned null");
    verify(sessionMock).callTool(any());
  }

  @Test
  public void mcpToolRunAsync_nullResult_returnsErrorWithoutCallingMapper() {
    McpSyncClient sessionMock = mock(McpSyncClient.class);
    when(sessionMock.callTool(any())).thenReturn(null);
    McpTool tool =
        new McpTool(
            MY_TOOL, sessionMock, mock(McpSessionManager.class), objectMapper, THROWING_MAPPER);

    Map<String, Object> result =
        tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).blockingGet();

    assertThat(result).containsExactly("error", "MCP framework error: CallToolResult was null");
  }

  @Test
  public void mcpAsyncToolRunAsync_emptyResult_returnsErrorWithoutCallingMapper() {
    McpAsyncClient sessionMock = mock(McpAsyncClient.class);
    when(sessionMock.callTool(any())).thenReturn(Mono.empty());
    McpAsyncTool tool =
        new McpAsyncTool(
            MY_TOOL, sessionMock, mock(McpSessionManager.class), objectMapper, THROWING_MAPPER);

    Map<String, Object> result =
        tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).blockingGet();

    assertThat(result).containsExactly("error", "MCP framework error: CallToolResult was null");
  }

  @Test
  public void isSessionTerminatedError_recognizesServerSessionTerminationSignals() {
    assertThat(
            AbstractMcpTool.isSessionTerminatedError(
                new McpTransportSessionNotFoundException("sess-1")))
        .isTrue();
    assertThat(AbstractMcpTool.isSessionTerminatedError(sessionTerminatedMcpError(32600))).isTrue();
    assertThat(
            AbstractMcpTool.isSessionTerminatedError(
                new McpError(new JSONRPCError(32600, "any message", null))))
        .isTrue();
    assertThat(AbstractMcpTool.isSessionTerminatedError(sessionTerminatedMcpError(-32600)))
        .isTrue();
    assertThat(
            AbstractMcpTool.isSessionTerminatedError(
                new CompletionException(sessionTerminatedMcpError(-32600))))
        .isTrue();
    assertThat(
            AbstractMcpTool.isSessionTerminatedError(
                new RuntimeException(
                    "wrapper", new McpTransportSessionNotFoundException("sess-1"))))
        .isTrue();
  }

  @Test
  public void isSessionTerminatedError_rejectsNonSessionTerminationErrors() {
    assertThat(AbstractMcpTool.isSessionTerminatedError(null)).isFalse();
    assertThat(AbstractMcpTool.isSessionTerminatedError(new IllegalStateException("broken pipe")))
        .isFalse();
    assertThat(AbstractMcpTool.isSessionTerminatedError(new TimeoutException("deadline exceeded")))
        .isFalse();
    assertThat(AbstractMcpTool.isSessionTerminatedError(new McpTransportSessionClosedException()))
        .isFalse();
    assertThat(
            AbstractMcpTool.isSessionTerminatedError(
                new McpError(new JSONRPCError(-32600, "Unexpected content type", null))))
        .isFalse();
    assertThat(
            AbstractMcpTool.isSessionTerminatedError(
                new McpError(new JSONRPCError(-32603, "invalid arguments", null))))
        .isFalse();
    assertThat(AbstractMcpTool.isSessionTerminatedError(mock(McpError.class))).isFalse();

    RuntimeException withSuppressed = new RuntimeException("timeout");
    withSuppressed.addSuppressed(sessionTerminatedMcpError(32600));
    assertThat(AbstractMcpTool.isSessionTerminatedError(withSuppressed)).isFalse();

    // Cause cycle must terminate cleanly.
    Throwable[] cycle = new Throwable[2];
    cycle[0] =
        new RuntimeException("first") {
          @Override
          public synchronized Throwable getCause() {
            return cycle[1];
          }
        };
    cycle[1] =
        new RuntimeException("second") {
          @Override
          public synchronized Throwable getCause() {
            return cycle[0];
          }
        };
    assertThat(AbstractMcpTool.isSessionTerminatedError(cycle[0])).isFalse();
  }

  @Test
  public void mcpToolRunAsync_sessionTerminated_retriesOnceWithNewSessionAndMapsResult() {
    McpSyncClient failingSession = mock(McpSyncClient.class);
    when(failingSession.callTool(any())).thenThrow(sessionTerminatedMcpError(32600));
    McpSyncClient newSession = mock(McpSyncClient.class);
    when(newSession.callTool(any())).thenReturn(TEXT_AND_IMAGE_RESULT);
    McpSessionManager managerMock = mock(McpSessionManager.class);
    when(managerMock.createSession()).thenReturn(newSession);
    List<CallToolResult> mappedResults = new ArrayList<>();
    McpTool tool =
        new McpTool(
            MY_TOOL, failingSession, managerMock, objectMapper, recordingMapper(mappedResults));

    Map<String, Object> result =
        tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).blockingGet();

    assertThat(result).containsEntry("tool", "my_tool");
    assertThat(mappedResults).hasSize(1);
    assertThat(tool.getMcpSession()).isSameInstanceAs(newSession);
    verify(failingSession).callTool(any());
    verify(managerMock).createSession();
    verify(newSession).callTool(any());
  }

  @Test
  public void mcpToolRunAsync_sessionTerminatedTwice_propagatesSecondError() {
    McpSyncClient failingSession = mock(McpSyncClient.class);
    when(failingSession.callTool(any()))
        .thenThrow(new McpTransportSessionNotFoundException("sess-1"));
    McpSyncClient secondFailingSession = mock(McpSyncClient.class);
    McpError secondError = sessionTerminatedMcpError(-32600);
    when(secondFailingSession.callTool(any())).thenThrow(secondError);
    McpSessionManager managerMock = mock(McpSessionManager.class);
    when(managerMock.createSession()).thenReturn(secondFailingSession);
    McpTool tool = new McpTool(MY_TOOL, failingSession, managerMock, objectMapper);

    tool.runAsync(ImmutableMap.of(), mock(ToolContext.class))
        .test()
        .awaitDone(5, SECONDS)
        .assertError(error -> Objects.equals(error, secondError));

    verify(failingSession).callTool(any());
    verify(managerMock).createSession();
    verify(secondFailingSession).callTool(any());
  }

  @Test
  public void mcpToolRunAsync_reinitializeFails_attachesOriginalError() {
    McpSyncClient failingSession = mock(McpSyncClient.class);
    McpError originalError = sessionTerminatedMcpError(32600);
    when(failingSession.callTool(any())).thenThrow(originalError);
    McpSessionManager managerMock = mock(McpSessionManager.class);
    IllegalStateException initFailure = new IllegalStateException("handshake failed");
    when(managerMock.createSession()).thenThrow(initFailure);
    McpTool tool = new McpTool(MY_TOOL, failingSession, managerMock, objectMapper);

    tool.runAsync(ImmutableMap.of(), mock(ToolContext.class))
        .test()
        .awaitDone(5, SECONDS)
        .assertError(error -> Objects.equals(error, initFailure));

    assertThat(initFailure.getSuppressed()).asList().contains(originalError);
    assertThat(tool.getMcpSession()).isSameInstanceAs(failingSession);
  }

  @Test
  public void mcpToolRunAsync_reinitializeReturnsNull_propagatesNullPointerAndPreservesSession() {
    McpSyncClient failingSession = mock(McpSyncClient.class);
    McpError originalError = sessionTerminatedMcpError(32600);
    when(failingSession.callTool(any())).thenThrow(originalError);
    McpSessionManager managerMock = mock(McpSessionManager.class);
    when(managerMock.createSession()).thenReturn(null);
    McpTool tool = new McpTool(MY_TOOL, failingSession, managerMock, objectMapper);

    tool.runAsync(ImmutableMap.of(), mock(ToolContext.class))
        .test()
        .awaitDone(5, SECONDS)
        .assertError(error ->
            error instanceof NullPointerException
                && Objects.equals(error.getMessage(), "McpSessionManager returned a null session")
                && Arrays.asList(error.getSuppressed()).contains(originalError));

    assertThat(tool.getMcpSession()).isSameInstanceAs(failingSession);
  }

  @Test
  public void mcpToolRunAsync_concurrentSessionTermination_closesLosingReplacementClient()
      throws Exception {
    CountDownLatch bothCreating = new CountDownLatch(2);
    CountDownLatch firstInstalled = new CountDownLatch(1);
    CountDownLatch releaseSecondCreate = new CountDownLatch(1);
    AtomicInteger createCalls = new AtomicInteger();
    McpSyncClient failingSession = mock(McpSyncClient.class);
    when(failingSession.callTool(any())).thenThrow(sessionTerminatedMcpError(32600));
    McpSyncClient firstReplacement = mock(McpSyncClient.class);
    when(firstReplacement.callTool(any()))
        .thenAnswer(inv -> {
          firstInstalled.countDown();
          return TEXT_AND_IMAGE_RESULT;
        });
    McpSyncClient secondReplacement = mock(McpSyncClient.class);
    doThrow(new RuntimeException("close failed")).when(secondReplacement).close();
    McpSessionManager managerMock = mock(McpSessionManager.class);
    when(managerMock.createSession())
        .thenAnswer(inv -> {
          int call = createCalls.incrementAndGet();
          bothCreating.countDown();
          assertThat(bothCreating.await(5, SECONDS)).isTrue();
          if (call == 1) {
            return firstReplacement;
          }
          assertThat(releaseSecondCreate.await(5, SECONDS)).isTrue();
          return secondReplacement;
        });
    McpTool tool = new McpTool(MY_TOOL, failingSession, managerMock, objectMapper);
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      Future<Map<String, Object>> first =
          pool.submit(
              () -> tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).blockingGet());
      Future<Map<String, Object>> second =
          pool.submit(
              () -> tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).blockingGet());
      assertThat(firstInstalled.await(5, SECONDS)).isTrue();
      releaseSecondCreate.countDown();
      assertThat(first.get(5, SECONDS)).containsKey("text_output");
      assertThat(second.get(5, SECONDS)).containsKey("text_output");
    } finally {
      releaseSecondCreate.countDown();
      pool.shutdownNow();
    }

    assertThat(tool.getMcpSession()).isSameInstanceAs(firstReplacement);
    verify(firstReplacement, never()).close();
    verify(secondReplacement).close();
    verify(secondReplacement, never()).callTool(any());
  }

  @Test
  public void mcpToolRunAsync_concurrentReinitializeReturningSameClient_doesNotCloseActive()
      throws Exception {
    CountDownLatch bothCreating = new CountDownLatch(2);
    CountDownLatch firstInstalled = new CountDownLatch(1);
    CountDownLatch releaseSecondCreate = new CountDownLatch(1);
    AtomicInteger createCalls = new AtomicInteger();
    McpSyncClient failingSession = mock(McpSyncClient.class);
    when(failingSession.callTool(any())).thenThrow(sessionTerminatedMcpError(32600));
    McpSyncClient pooledReplacement = mock(McpSyncClient.class);
    when(pooledReplacement.callTool(any()))
        .thenAnswer(inv -> {
          firstInstalled.countDown();
          return TEXT_AND_IMAGE_RESULT;
        });
    McpSessionManager managerMock = mock(McpSessionManager.class);
    when(managerMock.createSession())
        .thenAnswer(inv -> {
          int call = createCalls.incrementAndGet();
          bothCreating.countDown();
          assertThat(bothCreating.await(5, SECONDS)).isTrue();
          if (call == 2) {
            assertThat(releaseSecondCreate.await(5, SECONDS)).isTrue();
          }
          return pooledReplacement;
        });
    McpTool tool = new McpTool(MY_TOOL, failingSession, managerMock, objectMapper);
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      Future<Map<String, Object>> first =
          pool.submit(
              () -> tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).blockingGet());
      Future<Map<String, Object>> second =
          pool.submit(
              () -> tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).blockingGet());
      assertThat(firstInstalled.await(5, SECONDS)).isTrue();
      releaseSecondCreate.countDown();
      assertThat(first.get(5, SECONDS)).containsKey("text_output");
      assertThat(second.get(5, SECONDS)).containsKey("text_output");
    } finally {
      releaseSecondCreate.countDown();
      pool.shutdownNow();
    }

    assertThat(tool.getMcpSession()).isSameInstanceAs(pooledReplacement);
    verify(pooledReplacement, never()).close();
  }

  @Test
  public void mcpToolRunAsync_sessionAlreadyReplacedBeforeError_reusesReplacementSession()
      throws Exception {
    CountDownLatch bothCalling = new CountDownLatch(2);
    CountDownLatch firstRetried = new CountDownLatch(1);
    CountDownLatch releaseSecondError = new CountDownLatch(1);
    AtomicInteger failCalls = new AtomicInteger();
    McpSyncClient failingSession = mock(McpSyncClient.class);
    when(failingSession.callTool(any()))
        .thenAnswer(inv -> {
          int call = failCalls.incrementAndGet();
          bothCalling.countDown();
          assertThat(bothCalling.await(5, SECONDS)).isTrue();
          if (call == 2) {
            assertThat(releaseSecondError.await(5, SECONDS)).isTrue();
          }
          throw sessionTerminatedMcpError(32600);
        });
    McpSyncClient replacementSession = mock(McpSyncClient.class);
    when(replacementSession.callTool(any()))
        .thenAnswer(inv -> {
          firstRetried.countDown();
          return TEXT_AND_IMAGE_RESULT;
        });
    McpSessionManager managerMock = mock(McpSessionManager.class);
    when(managerMock.createSession()).thenReturn(replacementSession);
    McpTool tool = new McpTool(MY_TOOL, failingSession, managerMock, objectMapper);
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      Future<Map<String, Object>> first =
          pool.submit(
              () -> tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).blockingGet());
      Future<Map<String, Object>> second =
          pool.submit(
              () -> tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).blockingGet());
      assertThat(firstRetried.await(5, SECONDS)).isTrue();
      releaseSecondError.countDown();
      assertThat(first.get(5, SECONDS)).containsKey("text_output");
      assertThat(second.get(5, SECONDS)).containsKey("text_output");
    } finally {
      releaseSecondError.countDown();
      pool.shutdownNow();
    }

    assertThat(tool.getMcpSession()).isSameInstanceAs(replacementSession);
    verify(failingSession, times(2)).callTool(any());
    verify(managerMock).createSession();
  }

  @Test
  public void mcpToolRunAsync_nonSessionError_propagatesWithoutRetrying() {
    McpSyncClient failingSession = mock(McpSyncClient.class);
    IllegalStateException failure = new IllegalStateException("connection lost");
    when(failingSession.callTool(any())).thenThrow(failure);
    McpSessionManager managerMock = mock(McpSessionManager.class);
    McpTool tool = new McpTool(MY_TOOL, failingSession, managerMock, objectMapper);

    tool.runAsync(ImmutableMap.of(), mock(ToolContext.class))
        .test()
        .awaitDone(5, SECONDS)
        .assertError(error -> Objects.equals(error, failure));

    verify(failingSession).callTool(any());
    verifyNoInteractions(managerMock);
  }

  @Test
  public void mcpAsyncToolRunAsync_sessionTerminated_retriesOnceWithNewSessionAndMapsResult() {
    McpAsyncClient failingSession = mock(McpAsyncClient.class);
    when(failingSession.callTool(any())).thenReturn(Mono.error(sessionTerminatedMcpError(-32600)));
    McpAsyncClient newSession = mock(McpAsyncClient.class);
    when(newSession.initialize())
        .thenReturn(
            Mono.just(
                McpSchema.InitializeResult.builder(
                        "2025-06-18",
                        McpSchema.ServerCapabilities.builder().build(),
                        McpSchema.Implementation.builder("server", "1.0").build())
                    .build()));
    when(newSession.callTool(any())).thenReturn(Mono.just(TEXT_AND_IMAGE_RESULT));
    McpSessionManager managerMock = mock(McpSessionManager.class);
    when(managerMock.createAsyncSession()).thenReturn(newSession);
    List<CallToolResult> mappedResults = new ArrayList<>();
    McpAsyncTool tool =
        new McpAsyncTool(
            MY_TOOL, failingSession, managerMock, objectMapper, recordingMapper(mappedResults));

    Map<String, Object> result =
        tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).blockingGet();

    assertThat(result).containsEntry("tool", "my_tool");
    assertThat(mappedResults).hasSize(1);
    assertThat(tool.getMcpSession()).isSameInstanceAs(newSession);
    verify(failingSession).callTool(any());
    verify(managerMock).createAsyncSession();
    verify(newSession).callTool(any());
    verify(newSession, never()).close();
  }

  @Test
  public void mcpAsyncToolRunAsync_sessionTerminatedWithEmptyInitialize_retriesOnce() {
    McpAsyncClient failingSession = mock(McpAsyncClient.class);
    when(failingSession.callTool(any()))
        .thenReturn(Mono.error(new McpTransportSessionNotFoundException("sess-1")));
    McpAsyncClient newSession = mock(McpAsyncClient.class);
    when(newSession.initialize()).thenReturn(Mono.empty());
    when(newSession.callTool(any())).thenReturn(Mono.just(TEXT_AND_IMAGE_RESULT));
    McpSessionManager managerMock = mock(McpSessionManager.class);
    when(managerMock.createAsyncSession()).thenReturn(newSession);
    McpAsyncTool tool = new McpAsyncTool(MY_TOOL, failingSession, managerMock, objectMapper);

    Map<String, Object> result =
        tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).blockingGet();

    assertThat(result)
        .containsExactly("text_output", ImmutableList.of(ImmutableMap.of("count", 2)));
    assertThat(tool.getMcpSession()).isSameInstanceAs(newSession);
    verify(managerMock).createAsyncSession();
  }

  @Test
  public void mcpAsyncToolRunAsync_sessionTerminatedTwice_propagatesSecondError() {
    McpAsyncClient failingSession = mock(McpAsyncClient.class);
    when(failingSession.callTool(any())).thenReturn(Mono.error(sessionTerminatedMcpError(32600)));
    McpAsyncClient secondFailingSession = mock(McpAsyncClient.class);
    when(secondFailingSession.initialize()).thenReturn(Mono.empty());
    McpError secondError = sessionTerminatedMcpError(-32600);
    when(secondFailingSession.callTool(any())).thenReturn(Mono.error(secondError));
    McpSessionManager managerMock = mock(McpSessionManager.class);
    when(managerMock.createAsyncSession()).thenReturn(secondFailingSession);
    McpAsyncTool tool = new McpAsyncTool(MY_TOOL, failingSession, managerMock, objectMapper);

    tool.runAsync(ImmutableMap.of(), mock(ToolContext.class))
        .test()
        .awaitDone(5, SECONDS)
        .assertError(error -> Objects.equals(error, secondError));

    verify(failingSession).callTool(any());
    verify(managerMock).createAsyncSession();
    verify(secondFailingSession).callTool(any());
  }

  @Test
  public void mcpAsyncToolRunAsync_timeoutError_propagatesWithoutRetrying() {
    McpAsyncClient failingSession = mock(McpAsyncClient.class);
    TimeoutException timeout = new TimeoutException("deadline exceeded");
    when(failingSession.callTool(any())).thenReturn(Mono.error(timeout));
    McpSessionManager managerMock = mock(McpSessionManager.class);
    McpAsyncTool tool = new McpAsyncTool(MY_TOOL, failingSession, managerMock, objectMapper);

    tool.runAsync(ImmutableMap.of(), mock(ToolContext.class))
        .test()
        .awaitDone(5, SECONDS)
        .assertError(error -> Objects.equals(error, timeout));

    verify(failingSession).callTool(any());
    verifyNoInteractions(managerMock);
  }

  @Test
  public void isSdkSessionInvalidatedError_matchesOnlySdkHandleExceptionDismissal() {
    RuntimeException sdkInvalidation = new RuntimeException("MCP session with server terminated");
    sdkInvalidation.setStackTrace(
        new StackTraceElement[] {
          new StackTraceElement(
              "io.modelcontextprotocol.spec.McpClientSession",
              "dismissPendingResponses",
              "McpClientSession.java",
              129),
          new StackTraceElement(
              "io.modelcontextprotocol.client.LifecycleInitializer",
              "handleException",
              "LifecycleInitializer.java",
              256),
        });
    assertThat(AbstractMcpTool.isSdkSessionInvalidatedError(sdkInvalidation)).isTrue();
    assertThat(
            AbstractMcpTool.isSdkSessionInvalidatedError(new CompletionException(sdkInvalidation)))
        .isTrue();

    RuntimeException localCloseDismissal =
        new RuntimeException("MCP session with server terminated");
    localCloseDismissal.setStackTrace(
        new StackTraceElement[] {
          new StackTraceElement(
              "io.modelcontextprotocol.client.LifecycleInitializer",
              "close",
              "LifecycleInitializer.java",
              342),
        });
    assertThat(AbstractMcpTool.isSdkSessionInvalidatedError(localCloseDismissal)).isFalse();
    assertThat(
            AbstractMcpTool.isSdkSessionInvalidatedError(
                new RuntimeException("MCP session with server terminated")))
        .isFalse();
    assertThat(
            AbstractMcpTool.isSdkSessionInvalidatedError(
                new IllegalStateException("MCP session with server terminated")))
        .isFalse();
    assertThat(AbstractMcpTool.isSdkSessionInvalidatedError(new RuntimeException("other error")))
        .isFalse();
    assertThat(AbstractMcpTool.isSdkSessionInvalidatedError(null)).isFalse();
  }

  @Test
  public void mcpAsyncToolRunAsync_reinitializeFails_closesNewClientAndAttachesOriginalError() {
    McpAsyncClient failingSession = mock(McpAsyncClient.class);
    McpError originalError = sessionTerminatedMcpError(32600);
    when(failingSession.callTool(any())).thenReturn(Mono.error(originalError));
    McpAsyncClient brokenNewSession = mock(McpAsyncClient.class);
    IllegalStateException initFailure = new IllegalStateException("handshake failed");
    when(brokenNewSession.initialize()).thenReturn(Mono.error(initFailure));
    doThrow(new RuntimeException("close failed")).when(brokenNewSession).close();
    McpSessionManager managerMock = mock(McpSessionManager.class);
    when(managerMock.createAsyncSession()).thenReturn(brokenNewSession);
    McpAsyncTool tool = new McpAsyncTool(MY_TOOL, failingSession, managerMock, objectMapper);

    tool.runAsync(ImmutableMap.of(), mock(ToolContext.class))
        .test()
        .awaitDone(5, SECONDS)
        .assertError(error -> Objects.equals(error, initFailure));

    assertThat(initFailure.getSuppressed()).asList().contains(originalError);
    assertThat(tool.getMcpSession()).isSameInstanceAs(failingSession);
    verify(brokenNewSession).close();
  }

  @Test
  public void mcpAsyncToolRunAsync_reinitializeThrowsSynchronously_closesNewClient() {
    McpAsyncClient failingSession = mock(McpAsyncClient.class);
    when(failingSession.callTool(any())).thenReturn(Mono.error(sessionTerminatedMcpError(32600)));
    McpAsyncClient brokenNewSession = mock(McpAsyncClient.class);
    IllegalStateException syncInitFailure = new IllegalStateException("sync init error");
    when(brokenNewSession.initialize()).thenThrow(syncInitFailure);
    McpSessionManager managerMock = mock(McpSessionManager.class);
    when(managerMock.createAsyncSession()).thenReturn(brokenNewSession);
    McpAsyncTool tool = new McpAsyncTool(MY_TOOL, failingSession, managerMock, objectMapper);

    tool.runAsync(ImmutableMap.of(), mock(ToolContext.class))
        .test()
        .awaitDone(5, SECONDS)
        .assertError(error -> Objects.equals(error, syncInitFailure));

    assertThat(tool.getMcpSession()).isSameInstanceAs(failingSession);
    verify(brokenNewSession).close();
  }

  @Test
  public void mcpAsyncToolRunAsync_concurrentSessionTermination_closesLosingReplacementClient() {
    McpAsyncClient failingSession = mock(McpAsyncClient.class);
    when(failingSession.callTool(any())).thenReturn(Mono.error(sessionTerminatedMcpError(32600)));
    McpAsyncClient firstReplacement = mock(McpAsyncClient.class);
    McpAsyncClient secondReplacement = mock(McpAsyncClient.class);
    Sinks.One<McpSchema.InitializeResult> firstInit = Sinks.one();
    Sinks.One<McpSchema.InitializeResult> secondInit = Sinks.one();
    when(firstReplacement.initialize()).thenReturn(firstInit.asMono());
    when(secondReplacement.initialize()).thenReturn(secondInit.asMono());
    when(firstReplacement.callTool(any())).thenReturn(Mono.just(TEXT_AND_IMAGE_RESULT));
    McpSessionManager managerMock = mock(McpSessionManager.class);
    when(managerMock.createAsyncSession()).thenReturn(firstReplacement, secondReplacement);
    McpAsyncTool tool = new McpAsyncTool(MY_TOOL, failingSession, managerMock, objectMapper);

    var firstCall = tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).test();
    var secondCall = tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).test();

    firstInit.tryEmitEmpty();
    secondInit.tryEmitEmpty();

    firstCall.awaitDone(5, SECONDS).assertComplete().assertNoErrors();
    secondCall.awaitDone(5, SECONDS).assertComplete().assertNoErrors();
    assertThat(tool.getMcpSession()).isSameInstanceAs(firstReplacement);
    verify(firstReplacement, never()).close();
    verify(secondReplacement).close();
    verify(secondReplacement, never()).callTool(any());
  }

  @Test
  public void mcpAsyncToolRunAsync_sessionAlreadyReplacedBeforeError_reusesReplacementSession() {
    Sinks.One<CallToolResult> firstCallSink = Sinks.one();
    Sinks.One<CallToolResult> secondCallSink = Sinks.one();
    McpAsyncClient failingSession = mock(McpAsyncClient.class);
    when(failingSession.callTool(any()))
        .thenReturn(firstCallSink.asMono())
        .thenReturn(secondCallSink.asMono());
    McpAsyncClient replacementSession = mock(McpAsyncClient.class);
    when(replacementSession.initialize()).thenReturn(Mono.empty());
    when(replacementSession.callTool(any())).thenReturn(Mono.just(TEXT_AND_IMAGE_RESULT));
    McpSessionManager managerMock = mock(McpSessionManager.class);
    when(managerMock.createAsyncSession()).thenReturn(replacementSession);
    McpAsyncTool tool = new McpAsyncTool(MY_TOOL, failingSession, managerMock, objectMapper);

    var firstCall = tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).test();
    var secondCall = tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).test();

    firstCallSink.tryEmitError(sessionTerminatedMcpError(32600));
    firstCall.awaitDone(5, SECONDS).assertComplete().assertNoErrors();

    secondCallSink.tryEmitError(sessionTerminatedMcpError(32600));
    secondCall.awaitDone(5, SECONDS).assertComplete().assertNoErrors();

    assertThat(tool.getMcpSession()).isSameInstanceAs(replacementSession);
    verify(failingSession, times(2)).callTool(any());
    verify(managerMock).createAsyncSession();
  }

  @Test
  public void
      mcpAsyncToolRunAsync_reinitializeReturnsNull_propagatesNullPointerAndPreservesSession() {
    McpAsyncClient failingSession = mock(McpAsyncClient.class);
    McpError originalError = sessionTerminatedMcpError(32600);
    when(failingSession.callTool(any())).thenReturn(Mono.error(originalError));
    McpSessionManager managerMock = mock(McpSessionManager.class);
    when(managerMock.createAsyncSession()).thenReturn(null);
    McpAsyncTool tool = new McpAsyncTool(MY_TOOL, failingSession, managerMock, objectMapper);

    tool.runAsync(ImmutableMap.of(), mock(ToolContext.class))
        .test()
        .awaitDone(5, SECONDS)
        .assertError(error ->
            error instanceof NullPointerException
                && Objects.equals(error.getMessage(), "McpSessionManager returned a null session")
                && Arrays.asList(error.getSuppressed()).contains(originalError));

    assertThat(tool.getMcpSession()).isSameInstanceAs(failingSession);
  }

  @Test
  public void mcpAsyncToolRunAsync_concurrentReinitializeReturningSameClient_doesNotCloseActive() {
    McpAsyncClient failingSession = mock(McpAsyncClient.class);
    when(failingSession.callTool(any())).thenReturn(Mono.error(sessionTerminatedMcpError(32600)));
    McpAsyncClient pooledReplacement = mock(McpAsyncClient.class);
    Sinks.One<McpSchema.InitializeResult> firstInit = Sinks.one();
    Sinks.One<McpSchema.InitializeResult> secondInit = Sinks.one();
    when(pooledReplacement.initialize())
        .thenReturn(firstInit.asMono())
        .thenReturn(secondInit.asMono());
    when(pooledReplacement.callTool(any())).thenReturn(Mono.just(TEXT_AND_IMAGE_RESULT));
    McpSessionManager managerMock = mock(McpSessionManager.class);
    when(managerMock.createAsyncSession()).thenReturn(pooledReplacement);
    McpAsyncTool tool = new McpAsyncTool(MY_TOOL, failingSession, managerMock, objectMapper);

    var firstCall = tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).test();
    var secondCall = tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).test();

    firstInit.tryEmitEmpty();
    secondInit.tryEmitEmpty();

    firstCall.awaitDone(5, SECONDS).assertComplete().assertNoErrors();
    secondCall.awaitDone(5, SECONDS).assertComplete().assertNoErrors();
    assertThat(tool.getMcpSession()).isSameInstanceAs(pooledReplacement);
    verify(pooledReplacement, never()).close();
  }

  @Test
  public void
      mcpAsyncToolRunAsync_disposedConcurrentReinitReturningSameClient_doesNotCloseActive() {
    McpAsyncClient failingSession = mock(McpAsyncClient.class);
    when(failingSession.callTool(any())).thenReturn(Mono.error(sessionTerminatedMcpError(32600)));
    McpAsyncClient pooledReplacement = mock(McpAsyncClient.class);
    Sinks.One<McpSchema.InitializeResult> firstInit = Sinks.one();
    Sinks.One<McpSchema.InitializeResult> secondInit = Sinks.one();
    when(pooledReplacement.initialize())
        .thenReturn(firstInit.asMono())
        .thenReturn(secondInit.asMono());
    when(pooledReplacement.callTool(any())).thenReturn(Mono.just(TEXT_AND_IMAGE_RESULT));
    McpSessionManager managerMock = mock(McpSessionManager.class);
    when(managerMock.createAsyncSession()).thenReturn(pooledReplacement);
    McpAsyncTool tool = new McpAsyncTool(MY_TOOL, failingSession, managerMock, objectMapper);

    var firstCall = tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).test();
    var secondCall = tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).test();

    firstInit.tryEmitEmpty();
    firstCall.awaitDone(5, SECONDS).assertComplete().assertNoErrors();
    secondCall.dispose();

    assertThat(tool.getMcpSession()).isSameInstanceAs(pooledReplacement);
    verify(pooledReplacement, never()).close();
  }

  @Test
  public void mcpAsyncToolRunAsync_disposedDuringReinitialize_closesNewClient() {
    McpAsyncClient failingSession = mock(McpAsyncClient.class);
    when(failingSession.callTool(any())).thenReturn(Mono.error(sessionTerminatedMcpError(32600)));
    McpAsyncClient hangingNewSession = mock(McpAsyncClient.class);
    when(hangingNewSession.initialize()).thenReturn(Mono.never());
    McpSessionManager managerMock = mock(McpSessionManager.class);
    when(managerMock.createAsyncSession()).thenReturn(hangingNewSession);
    McpAsyncTool tool = new McpAsyncTool(MY_TOOL, failingSession, managerMock, objectMapper);

    var observer = tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).test();
    observer.dispose();

    assertThat(tool.getMcpSession()).isSameInstanceAs(failingSession);
    verify(hangingNewSession).close();
  }

  @Test
  public void mcpAsyncToolRunAsync_streamableHttp404_recoversOnFreshSession() throws Exception {
    try (TestMcpHttpServer server =
        TestMcpHttpServer.start(
            objectMapper,
            (exchange, req, sessionId) -> {
              if (Objects.equals(sessionId, "sess-1")) {
                exchange.sendResponseHeaders(404, -1);
                return;
              }
              TestMcpHttpServer.sendToolText(objectMapper, exchange, req.get("id"), "recovered");
            })) {
      McpSessionManager manager = new McpSessionManager(server.params(Duration.ofSeconds(5)));
      McpAsyncClient session = manager.createAsyncSession();
      try {
        session.initialize().block(Duration.ofSeconds(5));
        McpAsyncTool tool = new McpAsyncTool(MY_TOOL, session, manager, objectMapper);

        Map<String, Object> result =
            tool.runAsync(ImmutableMap.of(), mock(ToolContext.class))
                .timeout(5, SECONDS)
                .blockingGet();

        assertThat(result)
            .containsExactly("text_output", ImmutableList.of(ImmutableMap.of("text", "recovered")));
        assertThat(tool.getMcpSession()).isSameInstanceAs(session);
        assertThat(server.initializeCount.get()).isEqualTo(2);
        assertThat(server.callCount.get()).isEqualTo(2);
      } finally {
        session.close();
      }
    }
  }

  @Test
  public void mcpToolRunAsync_streamableHttp404_recoversOnFreshSession() throws Exception {
    try (TestMcpHttpServer server =
        TestMcpHttpServer.start(
            objectMapper,
            (exchange, req, sessionId) -> {
              if (Objects.equals(sessionId, "sess-1")) {
                exchange.sendResponseHeaders(404, -1);
                return;
              }
              TestMcpHttpServer.sendToolText(objectMapper, exchange, req.get("id"), "recovered");
            })) {
      McpSessionManager manager = new McpSessionManager(server.params(Duration.ofSeconds(5)));
      try (McpSyncClient session = manager.createSession()) {
        McpTool tool = new McpTool(MY_TOOL, session, manager, objectMapper);

        Map<String, Object> result =
            tool.runAsync(ImmutableMap.of(), mock(ToolContext.class))
                .timeout(5, SECONDS)
                .blockingGet();

        assertThat(result)
            .containsExactly("text_output", ImmutableList.of(ImmutableMap.of("text", "recovered")));
        assertThat(tool.getMcpSession()).isSameInstanceAs(session);
        assertThat(server.initializeCount.get()).isEqualTo(2);
        assertThat(server.callCount.get()).isEqualTo(2);
      }
    }
  }

  @Test
  public void mcpAsyncToolRunAsync_streamableHttpDouble404_stopsAfterOneRetry() throws Exception {
    try (TestMcpHttpServer server =
        TestMcpHttpServer.start(
            objectMapper, (exchange, req, sessionId) -> exchange.sendResponseHeaders(404, -1))) {
      McpSessionManager manager = new McpSessionManager(server.params(Duration.ofSeconds(5)));
      McpAsyncClient session = manager.createAsyncSession();
      try {
        session.initialize().block(Duration.ofSeconds(5));
        McpAsyncTool tool = new McpAsyncTool(MY_TOOL, session, manager, objectMapper);

        tool.runAsync(ImmutableMap.of(), mock(ToolContext.class))
            .test()
            .awaitDone(5, SECONDS)
            .assertError(error ->
                error.getClass() == RuntimeException.class
                    && Objects.equals(error.getMessage(), "MCP session with server terminated"));
        assertThat(server.callCount.get()).isEqualTo(2);
      } finally {
        // Wait for the SDK's background re-init from the second 404 before closing so
        // LifecycleInitializer.close() does not race with a null mcpClientSession.
        try {
          session.initialize().block(Duration.ofSeconds(5));
        } catch (RuntimeException ignored) {
          // Best-effort wait before closing the client.
        } finally {
          session.close();
        }
      }
    }
  }

  @Test
  public void mcpAsyncToolRunAsync_streamableHttp400_recoversOnFreshSession() throws Exception {
    try (TestMcpHttpServer server =
        TestMcpHttpServer.start(
            objectMapper,
            (exchange, req, sessionId) -> {
              if (Objects.equals(sessionId, "sess-1")) {
                exchange.sendResponseHeaders(400, -1);
                return;
              }
              TestMcpHttpServer.sendToolText(objectMapper, exchange, req.get("id"), "recovered");
            })) {
      McpSessionManager manager = new McpSessionManager(server.params(Duration.ofSeconds(5)));
      McpAsyncClient session = manager.createAsyncSession();
      try {
        session.initialize().block(Duration.ofSeconds(5));
        McpAsyncTool tool = new McpAsyncTool(MY_TOOL, session, manager, objectMapper);

        Map<String, Object> result =
            tool.runAsync(ImmutableMap.of(), mock(ToolContext.class))
                .timeout(5, SECONDS)
                .blockingGet();

        assertThat(result)
            .containsExactly("text_output", ImmutableList.of(ImmutableMap.of("text", "recovered")));
        assertThat(server.initializeCount.get()).isEqualTo(2);
        assertThat(server.callCount.get()).isEqualTo(2);
      } finally {
        session.close();
      }
    }
  }

  @Test
  public void mcpAsyncToolRunAsync_streamableHttpLocalClose_doesNotReopenSession()
      throws Exception {
    CountDownLatch callReachedServer = new CountDownLatch(1);
    CountDownLatch releaseServer = new CountDownLatch(1);
    try (TestMcpHttpServer server =
        TestMcpHttpServer.start(
            objectMapper,
            (exchange, req, sessionId) -> {
              callReachedServer.countDown();
              try {
                releaseServer.await(30, SECONDS);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              exchange.sendResponseHeaders(500, -1);
            })) {
      McpSessionManager manager = new McpSessionManager(server.params(Duration.ofSeconds(5)));
      McpAsyncClient session = manager.createAsyncSession();
      try {
        session.initialize().block(Duration.ofSeconds(5));
        McpAsyncTool tool = new McpAsyncTool(MY_TOOL, session, manager, objectMapper);

        var observer = tool.runAsync(ImmutableMap.of(), mock(ToolContext.class)).test();
        assertThat(callReachedServer.await(5, SECONDS)).isTrue();
        session.close();

        observer
            .awaitDone(5, SECONDS)
            .assertError(error ->
                error.getClass() == RuntimeException.class
                    && Objects.equals(error.getMessage(), "MCP session with server terminated"));
        assertThat(server.initializeCount.get()).isEqualTo(1);
        assertThat(server.callCount.get()).isEqualTo(1);
      } finally {
        releaseServer.countDown();
        session.close();
      }
    }
  }

  @Test
  public void mcpAsyncToolRunAsync_streamableHttpTimeout_propagatesWithoutRetrying()
      throws Exception {
    CountDownLatch releaseStalledCall = new CountDownLatch(1);
    try (TestMcpHttpServer server =
        TestMcpHttpServer.start(
            objectMapper,
            (exchange, req, sessionId) -> {
              try {
                releaseStalledCall.await(30, SECONDS);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              exchange.sendResponseHeaders(500, -1);
            })) {
      McpSessionManager manager = new McpSessionManager(server.params(Duration.ofSeconds(2)));
      McpAsyncClient session = manager.createAsyncSession();
      try {
        session.initialize().block(Duration.ofSeconds(5));
        McpAsyncTool tool = new McpAsyncTool(MY_TOOL, session, manager, objectMapper);

        tool.runAsync(ImmutableMap.of(), mock(ToolContext.class))
            .test()
            .awaitDone(10, SECONDS)
            .assertError(TimeoutException.class);
        assertThat(server.initializeCount.get()).isEqualTo(1);
        assertThat(server.callCount.get()).isEqualTo(1);
      } finally {
        releaseStalledCall.countDown();
        session.close();
      }
    }
  }

  @Test
  public void mcpToolRunAsync_streamableHttpTimeout_propagatesWithoutRetrying() throws Exception {
    CountDownLatch releaseStalledCall = new CountDownLatch(1);
    try (TestMcpHttpServer server =
        TestMcpHttpServer.start(
            objectMapper,
            (exchange, req, sessionId) -> {
              try {
                releaseStalledCall.await(30, SECONDS);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              exchange.sendResponseHeaders(500, -1);
            })) {
      McpSessionManager manager = new McpSessionManager(server.params(Duration.ofSeconds(2)));
      try (McpSyncClient session = manager.createSession()) {
        McpTool tool = new McpTool(MY_TOOL, session, manager, objectMapper);

        tool.runAsync(ImmutableMap.of(), mock(ToolContext.class))
            .test()
            .awaitDone(10, SECONDS)
            .assertError(error -> error.getCause() instanceof TimeoutException);
        assertThat(server.initializeCount.get()).isEqualTo(1);
        assertThat(server.callCount.get()).isEqualTo(1);
      } finally {
        releaseStalledCall.countDown();
      }
    }
  }

  @Test
  public void mcpToolRunAsync_preservesExplicitNull() throws Exception {
    explicitNullReachesTheMcpClient(false);
  }

  @Test
  public void mcpAsyncToolRunAsync_preservesExplicitNull() throws Exception {
    explicitNullReachesTheMcpClient(true);
  }

  @Test
  public void mcpToolRunAsync_preservesOmittedArgument() {
    omittedArgumentRemainsOmitted(false);
  }

  @Test
  public void mcpAsyncToolRunAsync_preservesOmittedArgument() {
    omittedArgumentRemainsOmitted(true);
  }

  @Test
  public void mcpToolRunAsync_keepsUnmodifiableArgumentSnapshot() {
    requestArgumentsRemainAnUnmodifiableSnapshot(false);
  }

  @Test
  public void mcpAsyncToolRunAsync_keepsUnmodifiableArgumentSnapshot() {
    requestArgumentsRemainAnUnmodifiableSnapshot(true);
  }

  @Test
  public void mcpToolRunAsync_preservesNestedNull() {
    nestedNullIsAlreadyPreserved(false);
  }

  @Test
  public void mcpAsyncToolRunAsync_preservesNestedNull() {
    nestedNullIsAlreadyPreserved(true);
  }

  @Test
  public void mcpToolRunAsync_functionDispatchPreservesExplicitNull() {
    functionDispatchPreservesExplicitNull(false);
  }

  @Test
  public void mcpAsyncToolRunAsync_functionDispatchPreservesExplicitNull() {
    functionDispatchPreservesExplicitNull(true);
  }

  private void explicitNullReachesTheMcpClient(boolean async) throws Exception {
    NullableArgumentsFixture fixture = new NullableArgumentsFixture(async);
    Map<String, Object> arguments = nullableArguments();

    CallToolRequest request = fixture.invoke(arguments);

    assertThat(request.arguments()).containsExactly("value", null);
    assertThat(McpJsonDefaults.getMapper().writeValueAsString(request)).contains("\"value\":null");
    assertThat(arguments).containsExactly("value", null);
    verifyNoInteractions(fixture.manager);
  }

  private void omittedArgumentRemainsOmitted(boolean async) {
    NullableArgumentsFixture fixture = new NullableArgumentsFixture(async);
    CallToolRequest request = fixture.invoke(ImmutableMap.of());

    assertThat(request.arguments()).isEmpty();
    verifyNoInteractions(fixture.manager);
  }

  private void requestArgumentsRemainAnUnmodifiableSnapshot(boolean async) {
    NullableArgumentsFixture fixture = new NullableArgumentsFixture(async);
    Map<String, Object> arguments = nullableArguments();
    CallToolRequest request = fixture.invoke(arguments);

    arguments.put("value", "changed");
    arguments.put("extra", "added");

    assertThat(request.arguments()).containsExactly("value", null);
    Map<String, Object> requestArguments = request.arguments();
    assertThrows(
        UnsupportedOperationException.class, () -> requestArguments.put("value", "changed"));
    verifyNoInteractions(fixture.manager);
  }

  private void nestedNullIsAlreadyPreserved(boolean async) {
    NullableArgumentsFixture fixture = new NullableArgumentsFixture(async);
    CallToolRequest request = fixture.invoke(ImmutableMap.of("nested", nullableArguments()));

    assertThat((Map<?, ?>) request.arguments().get("nested")).containsExactly("value", null);
    verifyNoInteractions(fixture.manager);
  }

  private void functionDispatchPreservesExplicitNull(boolean async) {
    NullableArgumentsFixture fixture = new NullableArgumentsFixture(async);
    InvocationContext context =
        createInvocationContext(
            createTestAgentBuilder(createTestLlm(LlmResponse.builder().build())).build());
    Event call =
        createEvent("call").toBuilder()
            .content(
                Content.builder()
                    .role("model")
                    .parts(
                        ImmutableList.of(
                            Part.builder()
                                .functionCall(
                                    FunctionCall.builder()
                                        .id("call-1")
                                        .name("set_value")
                                        .args(nullableArguments())
                                        .build())
                                .build()))
                    .build())
            .build();

    Event response =
        Functions.handleFunctionCalls(
                context, call, ImmutableMap.of(fixture.tool.name(), fixture.tool))
            .timeout(5, SECONDS)
            .blockingGet();

    assertThat(response.functionResponses()).hasSize(1);
    assertThat(response.functionResponses().get(0).id()).hasValue("call-1");
    assertThat(fixture.capturedRequest().arguments()).containsExactly("value", null);
    verifyNoInteractions(fixture.manager);
  }

  private static final class NullableArgumentsFixture {
    private final boolean async;
    private final McpSyncClient syncClient = mock(McpSyncClient.class);
    private final McpAsyncClient asyncClient = mock(McpAsyncClient.class);
    private final McpSessionManager manager = mock(McpSessionManager.class);
    private final BaseTool tool;

    NullableArgumentsFixture(boolean async) {
      this.async = async;
      CallToolResult result =
          CallToolResult.builder(ImmutableList.of(TextContent.builder("ok").build())).build();
      if (async) {
        when(asyncClient.callTool(any())).thenReturn(Mono.just(result));
        when(manager.createAsyncSession()).thenReturn(asyncClient);
        when(asyncClient.initialize())
            .thenReturn(
                Mono.just(
                    McpSchema.InitializeResult.builder(
                            "2025-06-18",
                            McpSchema.ServerCapabilities.builder().build(),
                            McpSchema.Implementation.builder("server", "1.0").build())
                        .build()));
        tool = new McpAsyncTool(NULLABLE_TOOL, asyncClient, manager);
      } else {
        when(syncClient.callTool(any())).thenReturn(result);
        when(manager.createSession()).thenReturn(syncClient);
        tool = new McpTool(NULLABLE_TOOL, syncClient, manager);
      }
    }

    private CallToolRequest invoke(Map<String, Object> arguments) {
      Map<String, Object> result =
          tool.runAsync(arguments, mock(ToolContext.class)).timeout(5, SECONDS).blockingGet();
      assertThat(result).containsKey("text_output");
      return capturedRequest();
    }

    private CallToolRequest capturedRequest() {
      ArgumentCaptor<CallToolRequest> request = ArgumentCaptor.forClass(CallToolRequest.class);
      if (async) {
        verify(asyncClient).callTool(request.capture());
      } else {
        verify(syncClient).callTool(request.capture());
      }
      return request.getValue();
    }
  }

  private static Map<String, Object> nullableArguments() {
    Map<String, Object> arguments = new LinkedHashMap<>();
    arguments.put("value", null);
    return arguments;
  }

  private static McpError sessionTerminatedMcpError(int code) {
    return new McpError(new JSONRPCError(code, "Session terminated", null));
  }

  @FunctionalInterface
  private interface ToolCallHandler {
    void handle(HttpExchange exchange, JsonNode req, String sessionId) throws IOException;
  }

  private static final class TestMcpHttpServer implements AutoCloseable {
    private final HttpServer server;
    private final ExecutorService executor = Executors.newCachedThreadPool();
    final AtomicInteger initializeCount = new AtomicInteger();
    final AtomicInteger callCount = new AtomicInteger();

    private TestMcpHttpServer(
        ObjectMapper objectMapper, HttpServer server, ToolCallHandler toolCallHandler) {
      this.server = server;
      server.setExecutor(executor);
      server.createContext(
          "/mcp",
          exchange -> {
            try (exchange) {
              if (Objects.equals(exchange.getRequestMethod(), "GET")) {
                exchange.sendResponseHeaders(405, -1);
                return;
              }
              if (Objects.equals(exchange.getRequestMethod(), "DELETE")) {
                exchange.sendResponseHeaders(200, -1);
                return;
              }
              JsonNode req =
                  objectMapper.readTree(
                      new String(exchange.getRequestBody().readAllBytes(), UTF_8));
              String rpcMethod = req.path("method").asText("");
              if (Objects.equals(rpcMethod, "initialize")) {
                int n = initializeCount.incrementAndGet();
                exchange.getResponseHeaders().add("mcp-session-id", "sess-" + n);
                sendJson(
                    objectMapper,
                    exchange,
                    ImmutableMap.of(
                        "jsonrpc",
                        "2.0",
                        "id",
                        req.get("id"),
                        "result",
                        ImmutableMap.of(
                            "protocolVersion",
                            "2025-06-18",
                            "capabilities",
                            ImmutableMap.of("tools", ImmutableMap.of()),
                            "serverInfo",
                            ImmutableMap.of("name", "srv", "version", "1.0"))));
              } else if (Objects.equals(rpcMethod, "notifications/initialized")) {
                exchange.sendResponseHeaders(202, -1);
              } else if (Objects.equals(rpcMethod, "tools/call")) {
                callCount.incrementAndGet();
                toolCallHandler.handle(
                    exchange, req, exchange.getRequestHeaders().getFirst("mcp-session-id"));
              } else {
                exchange.sendResponseHeaders(404, -1);
              }
            }
          });
      server.start();
    }

    static TestMcpHttpServer start(ObjectMapper objectMapper, ToolCallHandler handler)
        throws IOException {
      HttpServer httpServer =
          HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
      return new TestMcpHttpServer(objectMapper, httpServer, handler);
    }

    StreamableHttpServerParameters params(Duration readTimeout) {
      String host = server.getAddress().getAddress().getHostAddress();
      if (host.contains(":")) {
        host = "[" + host + "]";
      }
      return StreamableHttpServerParameters.builder()
          .url("http://" + host + ":" + server.getAddress().getPort() + "/mcp")
          .timeout(Duration.ofSeconds(5))
          .readTimeout(readTimeout)
          .build();
    }

    static void sendToolText(
        ObjectMapper objectMapper, HttpExchange exchange, JsonNode id, String text)
        throws IOException {
      sendJson(
          objectMapper,
          exchange,
          ImmutableMap.of(
              "jsonrpc",
              "2.0",
              "id",
              id,
              "result",
              ImmutableMap.of(
                  "content", ImmutableList.of(ImmutableMap.of("type", "text", "text", text)))));
    }

    private static void sendJson(
        ObjectMapper objectMapper, HttpExchange exchange, Map<String, Object> body)
        throws IOException {
      byte[] bytes = objectMapper.writeValueAsBytes(body);
      exchange.getResponseHeaders().add("Content-Type", "application/json");
      exchange.sendResponseHeaders(200, bytes.length);
      exchange.getResponseBody().write(bytes);
    }

    @Override
    public void close() {
      server.stop(0);
      executor.shutdownNow();
    }
  }

  private static CallToolResultMapper recordingMapper(List<CallToolResult> mappedResults) {
    return (mcpTool, callResult) -> {
      mappedResults.add(callResult);
      return ImmutableMap.of(
          "tool",
          mcpTool.name(),
          "structured",
          callResult.structuredContent(),
          "contentItems",
          callResult.content().size());
    };
  }
}
