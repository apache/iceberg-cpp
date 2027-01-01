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

# Theta sketch fixtures from Apache Iceberg Java

Each file holds one uncompressed `apache-datasketches-theta-v1` blob written by the
Apache Iceberg Java implementation. The blob covers field ID 1 of snapshot 1.

| File | Input (`long` values) | `ndv` |
|------|-----------------------|-------|
| `empty.puffin` | none | 0 |
| `single-item.puffin` | 0 | 1 |
| `exact-mode.puffin` | 0 to 999 | 1000 |
| `estimation-mode.puffin` | 0 to 99,999 | 98042 |
| `merged-estimation-mode.puffin` | union of 0 to 39,999, 20,000 to 59,999, 40,000 to 79,999 and 60,000 to 99,999 | 98045 |

`ndv` is the blob property that Java derives by truncating the sketch estimate.

## Regenerating the files

The files were generated with JDK 21 by
[`TestThetaSketchFixtures`](https://github.com/apache/iceberg/blob/53e20d3c9adce42799057f47788749e6f3c090b3/spark/v4.2/spark/src/test/java/org/apache/iceberg/spark/actions/TestThetaSketchFixtures.java)
from [apache/iceberg#19469](https://github.com/apache/iceberg/pull/19469) at commit `53e20d3c9adce42799057f47788749e6f3c090b3`.
