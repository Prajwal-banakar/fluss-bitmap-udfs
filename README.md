# flink-roaringbitmap

Flink UDFs for [Roaringbitmap](https://roaringbitmap.org/) operations, used in the [Apache Fluss](https://fluss.apache.org/) Real-Time User Profile quickstart tutorial.

## Functions

| Function | Input | Output | Description |
|---|---|---|---|
| `TO_RBM(uid)` | `INT` | `BYTES` | Converts a single integer user ID into a serialized Roaring64Bitmap |
| `RB_CARDINALITY(bitmap)` | `BYTES` | `BIGINT` | Returns the count of unique elements stored in a bitmap |

Fluss's `rbm64` Aggregation Merge Engine handles OR-ing the bitmaps at the storage layer these UDFs handle serialization (before insert) and deserialization (for querying).

## Usage

### Download the JAR

```shell
curl -fL -o fluss-bitmap-udfs-1.0.0.jar \
  https://github.com/Prajwal-banakar/flink-roaringbitmap/releases/download/v1.0.0/fluss-bitmap-udfs-1.0.0.jar
```

### Register in Flink SQL

```sql
CREATE TEMPORARY FUNCTION TO_RBM
    AS 'org.apache.fluss.udfs.ToRbm';

CREATE TEMPORARY FUNCTION RB_CARDINALITY
    AS 'org.apache.fluss.udfs.RbCardinality';
```

### Example

```sql
-- Insert: convert uid to bitmap before storing in Fluss
INSERT INTO user_profiles
SELECT profile_group_id, TO_RBM(uid), CAST(click_count AS BIGINT)
FROM ...;

-- Query: read unique visitor count as a human-readable integer
SELECT profile_id, total_clicks, RB_CARDINALITY(unique_visitors) AS unique_visitor_count
FROM user_profiles;
```

## Build from Source

Requirements: Java 11+, Maven 3.6+

```shell
git clone https://github.com/Prajwal-banakar/flink-roaringbitmap.git
cd flink-roaringbitmap
mvn clean package -DskipTests
# JAR will be at target/fluss-bitmap-udfs-1.0.0.jar
```

## Compatibility

| Component | Version |
|---|---|
| Apache Flink | 1.20 |
| Apache Fluss | 0.9.0-incubating |
| Java | 11+ |
