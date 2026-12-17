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

package com.google.adk.workflow;

import com.google.adk.agents.Context;
import com.google.auto.value.AutoValue;
import com.google.common.collect.ImmutableList;
import java.util.Optional;

/**
 * The result of {@link Context#runNodeForResult}, describing the last node to run after any agent
 * handoffs.
 */
@AutoValue
public abstract class NodeRunResult {

  /** Returns the node's output, or, if it failed, only output that an event already carried. */
  public abstract Optional<Object> output();

  /** Returns the selected routes; an empty list means the node explicitly selected no routes. */
  public abstract Optional<ImmutableList<Route>> routes();

  /** Returns the branch the node ran on, if any. */
  public abstract Optional<String> branch();

  /** Returns the ID of this run among the node's runs. */
  public abstract String runId();

  /** Returns the node's run path, such as {@code caller@1/child@2}. */
  public abstract String nodePath();

  /** Returns the error if the node failed. */
  public abstract Optional<Exception> error();

  /** Returns the run path of the node that raised {@link #error}, if any. */
  public abstract Optional<String> errorNodePath();
}
