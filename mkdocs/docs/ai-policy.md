<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# AI Policy

Apache Iceberg C++ welcomes AI-assisted contributions. If you use AI to prepare
a pull request (PR), follow the [Iceberg guidelines for AI-assisted contributions](https://iceberg.apache.org/contribute/#guidelines-for-ai-assisted-contributions).
Review the change before submission, describe how AI helped, and be ready to
explain why the change is needed and how it works.

## Autonomous Agent Pull Requests

An agent may open a PR only after a human contributor has reviewed the specific
change and approved its submission. A general request to find and fix bugs does
not meet this requirement.

Maintainers close autonomous agent PRs without a code review. This also applies
when someone forwards an agent's patch without reviewing it. A maintainer who
wants to address the underlying problem can then submit their own implementation
in a separate PR and link to the closed PR for context.

If you have reproduced a bug, you can help even if you do not have a fix. Open
an issue with a minimal reproducer and describe what you expected to happen and
what you observed.

## Review Discussion

As the PR author, answer the reviewer's question directly. For example, if a
reviewer asks whether a reference can dangle, explain what keeps the object
alive while the reference is in use. You can use AI to understand a comment or
translate a reply. Check that the reply reflects your reasoning before posting it.

As a reviewer, check each AI-generated finding against the code before posting
it. Explain when the problem can occur and what you want the author to clarify
or change. Before approving a PR, review the whole change and decide for
yourself whether it is ready to merge.
