# Person 3 → Person 4: Kafka Handoff
## Project 24 – Open Library Edits

### 1. Kafka Connection

- **Topic Name:** `openlibrary-changes`
- **Bootstrap Server:** `localhost:9092`
- **Partitions:** `1`
- **Replication Factor:** `1`

> Use `localhost:9092` if Spark runs on the host machine or outside Docker.  
> If Spark runs inside the same Docker network, use `kafka:29092`.

### 2. Data Format

Each Kafka message contains one JSON object with exactly three fields:

```json
{
  "kind": "add-book",
  "id": "177420821",
  "timestamp": "2026-12-18T01:15:19.568752"
}
```

| Field | Data Type | Description |
|---|---|---|
| `kind` | String | Type of change |
| `id` | String | Change ID |
| `timestamp` | String | Event timestamp in ISO format |

**Important:**
- Only `add-book` and `edit-book` are accepted.
- `new-account`, `add-cover`, and other types are filtered out.
- No `author`, `IP`, or user-name fields are included in published messages.

### 3. Expected Data for Testing

Test input file: `recentchanges_20.json`

| Record Type | Input Count |
|---|---:|
| `add-book` | 7 |
| `edit-book` | 8 |
| `new-account` | 4 |
| `add-cover` | 1 |
| **Total Input** | **20** |

**Expected Kafka Output:**
- Published records: **15**
- Filtered-out records: **5**
- Expected output types: `add-book` and `edit-book` only.

> These counts apply to a clean 20-record test run, not to the entire Open Library dataset.

### 4. PySpark Schema

Use the following schema to parse incoming JSON messages:

```python
from pyspark.sql.types import StructType, StructField, StringType

schema = StructType([
    StructField("kind", StringType(), True),
    StructField("id", StringType(), True),
    StructField("timestamp", StringType(), True)
])
```

**Timestamp Note:**  
The `timestamp` field is received as a String. Convert it to Spark Timestamp when needed for Event Time processing.

### 5. Spark Kafka Connector

The Kafka Connector version must be compatible with the Spark and Scala versions used in the project.

Example:

```text
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1
```

> Adjust the package version according to the actual Spark and Scala versions.

### 6. Validation Checklist

Before considering the integration successful, verify that:

- [ ] Spark connects successfully to `localhost:9092`.
- [ ] Spark reads from `openlibrary-changes`.
- [ ] Messages are parsed using the correct JSON Schema.
- [ ] Output contains only `add-book` and `edit-book`.
- [ ] `id` values are treated as Strings.
- [ ] `timestamp` is converted correctly if Event Time is required.
- [ ] The clean 20-record test produces 15 valid records.

### 7. Handoff Summary

| Item | Value |
|---|---|
| Kafka Topic | `openlibrary-changes` |
| Broker | `localhost:9092` |
| Message Format | JSON |
| Schema Fields | `id`, `kind`, `timestamp` |
| Accepted Types | `add-book`, `edit-book` |
| Test Input | 20 records |
| Expected Output | 15 records |

**Important Note:**  
If the Kafka topic already contains messages from previous runs, do not assume its current total message count should be 15. Use a clean test run or identify the offsets belonging to the test.

---

**Person 4 Responsibility:**  
Use the provided Kafka connection details, topic, and JSON schema to implement **Spark Structured Streaming**, consume Kafka messages, parse the JSON data, and validate the streaming output.
