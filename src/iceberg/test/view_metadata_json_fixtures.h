/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#pragma once

#include <string_view>

namespace iceberg::test {

// Pinned fixtures:
// https://github.com/apache/iceberg/tree/524fe9ef1b4aa72be19623f667738b21a02b23b2/core/src/test/resources/org/apache/iceberg/view
inline constexpr std::string_view kJavaValidViewMetadata = R"json(
{
  "view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
  "format-version": 1,
  "location": "s3://bucket/test/location",
  "properties": {"some-key": "some-value", "comment":  "some-comment"},
  "current-schema-id": 0,
  "schemas": [
    {
      "type": "struct",
      "schema-id": 0,
      "fields": [
        {
          "id": 1,
          "name": "x",
          "required": true,
          "type": "long"
        },
        {
          "id": 2,
          "name": "y",
          "required": true,
          "type": "long",
          "doc": "comment"
        },
        {
          "id": 3,
          "name": "z",
          "required": true,
          "type": "long"
        }
      ]
    }
  ],
  "current-version-id": 2,
  "versions": [
    {
      "version-id": 1,
      "timestamp-ms": 4353,
      "summary": {"user": "some-user"},
      "schema-id": 0,
      "default-catalog": "some-catalog",
      "default-namespace": [],
      "representations": [
        {
          "type": "sql",
          "sql": "select 'foo' foo",
          "dialect": "spark-sql"
        }
      ]
    },
    {
      "version-id": 2,
      "timestamp-ms": 5555,
      "summary": {"user": "some-user"},
      "schema-id": 0,
      "default-catalog": "some-catalog",
      "default-namespace": [],
      "representations": [
        {
          "type": "sql",
          "sql": "select 1 id, 'abc' data",
          "dialect": "spark-sql"
        }
      ]
    }
  ],
  "version-log": [
    {
      "timestamp-ms": 4353,
      "version-id": 1
    },
    {
      "timestamp-ms": 5555,
      "version-id": 2
    }
  ]
}
)json";

inline constexpr std::string_view kJavaViewMetadataInvalidCurrentSchema = R"json(
{
  "view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
  "format-version": 1,
  "location": "s3://bucket/test/location",
  "properties": {"some-key": "some-value"},
  "schemas": [
    {
      "type": "struct",
      "schema-id": 1,
      "fields": [
        {
          "id": 1,
          "name": "x",
          "required": true,
          "type": "long"
        },
        {
          "id": 2,
          "name": "y",
          "required": true,
          "type": "long",
          "doc": "comment"
        },
        {
          "id": 3,
          "name": "z",
          "required": true,
          "type": "long"
        }
      ]
    }
  ],
  "current-version-id": 2,
  "versions": [
    {
      "version-id": 1,
      "timestamp-ms": 4353,
      "summary": {"user": "some-user"},
      "schema-id": 1,
      "default-catalog": "some-catalog",
      "default-namespace": [],
      "representations": [
        {
          "type": "sql",
          "sql": "select 'foo' foo",
          "dialect": "spark-sql"
        }
      ]
    },
    {
      "version-id": 2,
      "timestamp-ms": 5555,
      "summary": {"user": "some-user"},
      "schema-id": 1234,
      "default-catalog": "some-catalog",
      "default-namespace": [],
      "representations": [
        {
          "type": "sql",
          "sql": "select 1 id, 'abc' data",
          "dialect": "spark-sql"
        }
      ]
    }
  ],
  "version-log": [
    {
      "timestamp-ms": 4353,
      "version-id": 1
    },
    {
      "timestamp-ms": 5555,
      "version-id": 2
    }
  ]
}
)json";

inline constexpr std::string_view kJavaViewMetadataInvalidCurrentVersion = R"json(
{
  "view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
  "format-version": 1,
  "location": "s3://bucket/test/location",
  "properties": {"some-key": "some-value"},
  "current-schema-id": 1,
  "current-version-id": 1234,
  "schemas": [
    {
      "type": "struct",
      "schema-id": 1,
      "fields": [
        {
          "id": 1,
          "name": "x",
          "required": true,
          "type": "long"
        },
        {
          "id": 2,
          "name": "y",
          "required": true,
          "type": "long",
          "doc": "comment"
        },
        {
          "id": 3,
          "name": "z",
          "required": true,
          "type": "long"
        }
      ]
    }
  ],
  "versions": [
    {
      "version-id": 1,
      "timestamp-ms": 4353,
      "summary": {"user": "some-user"},
      "schema-id": 1,
      "default-catalog": "some-catalog",
      "default-namespace": [],
      "representations": [
        {
          "type": "sql",
          "sql": "select 'foo' foo",
          "dialect": "spark-sql"
        }
      ]
    },
    {
      "version-id": 2,
      "timestamp-ms": 5555,
      "summary": {"user": "some-user"},
      "schema-id": 1,
      "default-catalog": "some-catalog",
      "default-namespace": [],
      "representations": [
        {
          "type": "sql",
          "sql": "select 1 id, 'abc' data",
          "dialect": "spark-sql"
        }
      ]
    }
  ],
  "version-log": [
    {
      "timestamp-ms": 4353,
      "version-id": 1
    },
    {
      "timestamp-ms": 5555,
      "version-id": 2
    }
  ]
}
)json";

inline constexpr std::string_view kJavaViewMetadataMissingCurrentVersion = R"json(
{
  "view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
  "format-version": 1,
  "location": "s3://bucket/test/location",
  "properties": {"some-key": "some-value"},
  "current-schema-id": 1,
  "schemas": [
    {
      "type": "struct",
      "schema-id": 1,
      "fields": [
        {
          "id": 1,
          "name": "x",
          "required": true,
          "type": "long"
        },
        {
          "id": 2,
          "name": "y",
          "required": true,
          "type": "long",
          "doc": "comment"
        },
        {
          "id": 3,
          "name": "z",
          "required": true,
          "type": "long"
        }
      ]
    }
  ],
  "versions": [
    {
      "version-id": 1,
      "timestamp-ms": 4353,
      "summary": {"user": "some-user"},
      "schema-id": 1,
      "default-catalog": "some-catalog",
      "default-namespace": [],
      "representations": [
        {
          "type": "sql",
          "sql": "select 'foo' foo",
          "dialect": "spark-sql"
        }
      ]
    },
    {
      "version-id": 2,
      "timestamp-ms": 5555,
      "summary": {"user": "some-user"},
      "schema-id": 1,
      "default-catalog": "some-catalog",
      "default-namespace": [],
      "representations": [
        {
          "type": "sql",
          "sql": "select 1 id, 'abc' data",
          "dialect": "spark-sql"
        }
      ]
    }
  ],
  "version-log": [
    {
      "timestamp-ms": 4353,
      "version-id": 1
    },
    {
      "timestamp-ms": 5555,
      "version-id": 2
    }
  ]
}
)json";

inline constexpr std::string_view kJavaViewMetadataMissingLocation = R"json(
{
  "view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
  "format-version": 1,
  "properties": {"some-key": "some-value"},
  "current-schema-id": 1,
  "current-version-id": 2,
  "schemas": [
    {
      "type": "struct",
      "schema-id": 1,
      "fields": [
        {
          "id": 1,
          "name": "x",
          "required": true,
          "type": "long"
        },
        {
          "id": 2,
          "name": "y",
          "required": true,
          "type": "long",
          "doc": "comment"
        },
        {
          "id": 3,
          "name": "z",
          "required": true,
          "type": "long"
        }
      ]
    }
  ],
  "versions": [
    {
      "version-id": 1,
      "timestamp-ms": 4353,
      "summary": {"user": "some-user"},
      "schema-id": 1,
      "default-catalog": "some-catalog",
      "default-namespace": [],
      "representations": [
        {
          "type": "sql",
          "sql": "select 'foo' foo",
          "dialect": "spark-sql"
        }
      ]
    },
    {
      "version-id": 2,
      "timestamp-ms": 5555,
      "summary": {"user": "some-user"},
      "schema-id": 1,
      "default-catalog": "some-catalog",
      "default-namespace": [],
      "representations": [
        {
          "type": "sql",
          "sql": "select 1 id, 'abc' data",
          "dialect": "spark-sql"
        }
      ]
    }
  ],
  "version-log": [
    {
      "timestamp-ms": 4353,
      "version-id": 1
    },
    {
      "timestamp-ms": 5555,
      "version-id": 2
    }
  ]
}
)json";

inline constexpr std::string_view kJavaViewMetadataMultipleSQLsForDialect = R"json(
{
  "view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
  "format-version": 1,
  "location": "s3://bucket/test/location",
  "properties": {"some-key": "some-value"},
  "current-schema-id": 0,
  "schemas": [
    {
      "type": "struct",
      "schema-id": 0,
      "fields": [
        {
          "id": 1,
          "name": "x",
          "required": true,
          "type": "long"
        },
        {
          "id": 2,
          "name": "y",
          "required": true,
          "type": "long",
          "doc": "comment"
        },
        {
          "id": 3,
          "name": "z",
          "required": true,
          "type": "long"
        }
      ]
    }
  ],
  "current-version-id": 1,
  "versions": [
    {
      "version-id": 1,
      "timestamp-ms": 4353,
      "summary": {"user": "some-user"},
      "schema-id": 0,
      "default-catalog": "some-catalog",
      "default-namespace": [],
      "representations": [
        {
          "type": "sql",
          "sql": "select 'foo' foo",
          "dialect": "spark-sql"
        },
        {
          "type": "sql",
          "sql": "select * from foo",
          "dialect": "spark-sql"
        }
      ]
    }
  ],
  "version-log": [
    {
      "timestamp-ms": 4353,
      "version-id": 1
    }
  ]
}
)json";

// Pinned fixtures:
// https://github.com/apache/iceberg-rust/tree/697abcee75b503fc106f445dae8bcfc401524dcc/crates/iceberg/testdata/view_metadata
inline constexpr std::string_view kRustViewMetadataUnsupportedVersion = R"json(
{
  "view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
  "format-version": 2,
  "location": "s3://bucket/warehouse/default.db/event_agg",
  "current-version-id": 1,
  "properties": {
    "comment": "Daily event counts"
  },
  "versions": [
    {
      "version-id": 1,
      "timestamp-ms": 1573518431292,
      "schema-id": 1,
      "default-catalog": "prod",
      "default-namespace": [
        "default"
      ],
      "summary": {
        "engine-name": "Spark",
        "engineVersion": "3.3.2"
      },
      "representations": [
        {
          "type": "sql",
          "sql": "SELECT\n    COUNT(1), CAST(event_ts AS DATE)\nFROM events\nGROUP BY 2",
          "dialect": "spark"
        }
      ]
    }
  ],
  "schemas": [
    {
      "schema-id": 1,
      "type": "struct",
      "fields": [
        {
          "id": 1,
          "name": "event_count",
          "required": false,
          "type": "int",
          "doc": "Count of events"
        },
        {
          "id": 2,
          "name": "event_date",
          "required": false,
          "type": "date"
        }
      ]
    }
  ],
  "version-log": [
    {
      "timestamp-ms": 1573518431292,
      "version-id": 1
    }
  ]
}
)json";

inline constexpr std::string_view kRustViewMetadataV1CurrentVersionNotFound = R"json(
{
  "view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
  "format-version": 1,
  "location": "s3://bucket/warehouse/default.db/event_agg",
  "current-version-id": 2,
  "properties": {
    "comment": "Daily event counts"
  },
  "versions": [
    {
      "version-id": 1,
      "timestamp-ms": 1573518431292,
      "schema-id": 1,
      "default-catalog": "prod",
      "default-namespace": [
        "default"
      ],
      "summary": {
        "engine-name": "Spark",
        "engineVersion": "3.3.2"
      },
      "representations": [
        {
          "type": "sql",
          "sql": "SELECT\n    COUNT(1), CAST(event_ts AS DATE)\nFROM events\nGROUP BY 2",
          "dialect": "spark"
        }
      ]
    }
  ],
  "schemas": [
    {
      "schema-id": 1,
      "type": "struct",
      "fields": [
        {
          "id": 1,
          "name": "event_count",
          "required": false,
          "type": "int",
          "doc": "Count of events"
        },
        {
          "id": 2,
          "name": "event_date",
          "required": false,
          "type": "date"
        }
      ]
    }
  ],
  "version-log": [
    {
      "timestamp-ms": 1573518431292,
      "version-id": 1
    }
  ]
}
)json";

inline constexpr std::string_view kRustViewMetadataV1MissingCurrentVersion = R"json(
{
  "view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
  "format-version": 1,
  "location": "s3://bucket/warehouse/default.db/event_agg",
  "properties": {
    "comment": "Daily event counts"
  },
  "versions": [
    {
      "version-id": 1,
      "timestamp-ms": 1573518431292,
      "schema-id": 1,
      "default-catalog": "prod",
      "default-namespace": [
        "default"
      ],
      "summary": {
        "engine-name": "Spark",
        "engineVersion": "3.3.2"
      },
      "representations": [
        {
          "type": "sql",
          "sql": "SELECT\n    COUNT(1), CAST(event_ts AS DATE)\nFROM events\nGROUP BY 2",
          "dialect": "spark"
        }
      ]
    }
  ],
  "schemas": [
    {
      "schema-id": 1,
      "type": "struct",
      "fields": [
        {
          "id": 1,
          "name": "event_count",
          "required": false,
          "type": "int",
          "doc": "Count of events"
        },
        {
          "id": 2,
          "name": "event_date",
          "required": false,
          "type": "date"
        }
      ]
    }
  ],
  "version-log": [
    {
      "timestamp-ms": 1573518431292,
      "version-id": 1
    }
  ]
}
)json";

inline constexpr std::string_view kRustViewMetadataV1MissingSchema = R"json(
{
  "view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
  "format-version": 1,
  "location": "s3://bucket/warehouse/default.db/event_agg",
  "properties": {
    "comment": "Daily event counts"
  },
  "versions": [
    {
      "version-id": 1,
      "timestamp-ms": 1573518431292,
      "default-catalog": "prod",
      "default-namespace": [
        "default"
      ],
      "summary": {
        "engine-name": "Spark",
        "engineVersion": "3.3.2"
      },
      "representations": [
        {
          "type": "sql",
          "sql": "SELECT\n    COUNT(1), CAST(event_ts AS DATE)\nFROM events\nGROUP BY 2",
          "dialect": "spark"
        }
      ]
    }
  ],
  "schemas": [
    {
      "schema-id": 1,
      "type": "struct",
      "fields": [
        {
          "id": 1,
          "name": "event_count",
          "required": false,
          "type": "int",
          "doc": "Count of events"
        },
        {
          "id": 2,
          "name": "event_date",
          "required": false,
          "type": "date"
        }
      ]
    }
  ],
  "version-log": [
    {
      "timestamp-ms": 1573518431292,
      "version-id": 1
    }
  ]
}
)json";

inline constexpr std::string_view kRustViewMetadataV1SchemaNotFound = R"json(
{
  "view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
  "format-version": 1,
  "location": "s3://bucket/warehouse/default.db/event_agg",
  "current-version-id": 1,
  "properties": {
    "comment": "Daily event counts"
  },
  "versions": [
    {
      "version-id": 1,
      "timestamp-ms": 1573518431292,
      "schema-id": 2,
      "default-catalog": "prod",
      "default-namespace": [
        "default"
      ],
      "summary": {
        "engine-name": "Spark",
        "engineVersion": "3.3.2"
      },
      "representations": [
        {
          "type": "sql",
          "sql": "SELECT\n    COUNT(1), CAST(event_ts AS DATE)\nFROM events\nGROUP BY 2",
          "dialect": "spark"
        }
      ]
    }
  ],
  "schemas": [
    {
      "schema-id": 1,
      "type": "struct",
      "fields": [
        {
          "id": 1,
          "name": "event_count",
          "required": false,
          "type": "int",
          "doc": "Count of events"
        },
        {
          "id": 2,
          "name": "event_date",
          "required": false,
          "type": "date"
        }
      ]
    }
  ],
  "version-log": [
    {
      "timestamp-ms": 1573518431292,
      "version-id": 1
    }
  ]
}
)json";

inline constexpr std::string_view kRustViewMetadataV1Valid = R"json(
{
  "view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
  "format-version": 1,
  "location": "s3://bucket/warehouse/default.db/event_agg",
  "current-version-id": 1,
  "properties": {
    "comment": "Daily event counts"
  },
  "versions": [
    {
      "version-id": 1,
      "timestamp-ms": 1573518431292,
      "schema-id": 1,
      "default-catalog": "prod",
      "default-namespace": [
        "default"
      ],
      "summary": {
        "engine-name": "Spark",
        "engineVersion": "3.3.2"
      },
      "representations": [
        {
          "type": "sql",
          "sql": "SELECT\n    COUNT(1), CAST(event_ts AS DATE)\nFROM events\nGROUP BY 2",
          "dialect": "spark"
        }
      ]
    }
  ],
  "schemas": [
    {
      "schema-id": 1,
      "type": "struct",
      "fields": [
        {
          "id": 1,
          "name": "event_count",
          "required": false,
          "type": "int",
          "doc": "Count of events"
        },
        {
          "id": 2,
          "name": "event_date",
          "required": false,
          "type": "date"
        }
      ]
    }
  ],
  "version-log": [
    {
      "timestamp-ms": 1573518431292,
      "version-id": 1
    }
  ]
}
)json";

}  // namespace iceberg::test
