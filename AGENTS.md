<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Apache Iceberg C++ — Agent Instructions

This file provides repository-specific guidance for automated agents working
in this repository.

## Security Model

When assessing potential vulnerabilities or calibrating automated security
findings, use [`SECURITY-THREAT-MODEL.md`](SECURITY-THREAT-MODEL.md) as the
authoritative detailed description of this repository's security boundaries,
trust assumptions, and non-boundaries.

## PR & Commit Conventions

- Use Conventional Commits for commit messages.
- Run `pre-commit` for every PR and fix any reported issues.
- Check open issues and PRs for duplicates. Keep each PR focused on one concern.
- Get explicit approval from the human contributor before opening an agent-generated PR.
- In the description, lead with the problem and why it matters. Explain the approach
  where it helps review, link the relevant issue if there is one, and report what was
  verified and what could not be verified. Avoid repeating the diff.
- For code changes, build the affected C++ targets and run the relevant tests.
- Follow the [Iceberg AI-assisted contribution guidelines](https://iceberg.apache.org/contribute/#guidelines-for-ai-assisted-contributions).
  Disclose what AI helped produce, and let the human contributor state what they reviewed.
