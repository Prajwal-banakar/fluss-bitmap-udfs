# roaringbitmap-udfs for Apache Fluss

This repository contains Flink User-Defined Functions (UDFs) for [RoaringBitmap](https://roaringbitmap.org/) operations, as proposed in [FIP-37: Native RoaringBitmap Integration for Apache Fluss](https://cwiki.apache.org/confluence/display/FLUSS/FIP-37%3A+Native+RoaringBitmap+Integration+for+Apache+Fluss).

These UDFs provide a SQL function layer for building, aggregating, and querying 32-bit RoaringBitmaps within Flink SQL, designed to work with Apache Fluss.

## Functions

The following table lists the implemented UDFs, which are registered in the `FlussCatalog` to be used directly in Flink SQL.

| Function | Type | Signature | Description |
|---|---|---|---|
| `rb_build_agg` | Aggregate | `INT -> BYTES` | Builds a RoaringBitmap from a stream of integers. |
| `rb_or_agg` | Aggregate | `BYTES -> BYTES` | Unions bitmaps via bitwise OR across rows. |
| `rb_and_agg` | Aggregate | `BYTES -> BYTES` | Intersects bitmaps via bitwise AND across rows. |
| `rb_xor_agg` | Aggregate | `BYTES -> BYTES` | XOR aggregation across rows. |
| `rb_cardinality` | Scalar | `BYTES -> BIGINT` | Returns the exact unique count of elements in the bitmap. |
| `rb_build` | Scalar | `ARRAY<INT> -> BYTES` | Constructs a bitmap from an array of integers. |
| `rb_contains` | Scalar | `(BYTES, INT) -> BOOLEAN` | Checks if the bitmap contains a specific integer value. |
| `rb_to_array` | Scalar | `BYTES -> ARRAY<INT>` | Converts a bitmap back to an integer array. |
| `rb_or` | Scalar | `(BYTES, BYTES) -> BYTES` | Computes the union (OR) of two bitmaps. |
| `rb_and` | Scalar | `(BYTES, BYTES) -> BYTES` | Computes the intersection (AND) of two bitmaps. |
| `rb_xor` | Scalar | `(BYTES, BYTES) -> BYTES` | Computes the symmetric difference (XOR) of two bitmaps. |
| `rb_andnot` | Scalar | `(BYTES, BYTES) -> BYTES` | Computes the difference (AND NOT) of two bitmaps. |

## Usage

### Register in Flink SQL

Before use, the functions must be registered in your Flink session.

```sql
CREATE TEMPORARY FUNCTION RB_BUILD_AGG AS 'org.apache.fluss.udfs.RBBuildAgg';
CREATE TEMPORARY FUNCTION RB_OR_AGG AS 'org.apache.fluss.udfs.RBOrAgg';
CREATE TEMPORARY FUNCTION RB_AND_AGG AS 'org.apache.fluss.udfs.RBAndAgg';
CREATE TEMPORARY FUNCTION RB_XOR_AGG AS 'org.apache.fluss.udfs.RBXorAgg';
CREATE TEMPORARY FUNCTION RB_CARDINALITY AS 'org.apache.fluss.udfs.RBCardinality';
CREATE TEMPORARY FUNCTION RB_BUILD AS 'org.apache.fluss.udfs.RBBuild';
CREATE TEMPORARY FUNCTION RB_CONTAINS AS 'org.apache.fluss.udfs.RBContains';
CREATE TEMPORARY FUNCTION RB_TO_ARRAY AS 'org.apache.fluss.udfs.RBToArray';
CREATE TEMPORARY FUNCTION RB_OR AS 'org.apache.fluss.udfs.RBOr';
CREATE TEMPORARY FUNCTION RB_AND AS 'org.apache.fluss.udfs.RBAnd';
CREATE TEMPORARY FUNCTION RB_XOR AS 'org.apache.fluss.udfs.RBXor';
CREATE TEMPORARY FUNCTION RB_ANDNOT AS 'org.apache.fluss.udfs.RBAndNot';
```

### Example

Here is an end-to-end example of creating a table, ingesting data, and querying unique user counts with the RoaringBitmap functions.

```sql
-- Create a table with a BYTES column for the bitmap
-- and configure server-side aggregation.
CREATE TABLE user_analytics (
    page_id INT,
    event_date STRING,
    uv_bitmap BYTES,
    PRIMARY KEY (page_id, event_date) NOT ENFORCED
) WITH (
    'table.merge-engine' = 'aggregation',
    'fields.uv_bitmap.agg' = 'rbm32'
);

-- Ingest data: build a bitmap for each user ID and group by page and date.
INSERT INTO user_analytics
SELECT page_id, event_date, rb_build_agg(user_id)
FROM raw_web_logs
GROUP BY page_id, event_date;

-- Query: calculate the daily unique users per page by aggregating the bitmaps.
SELECT
    page_id,
    rb_cardinality(rb_or_agg(uv_bitmap)) AS daily_unique_users
FROM user_analytics
WHERE event_date = '2026-02-28'
GROUP BY page_id;
```

## Build from Source

Requirements: Java 11+, Maven 3.6+

```shell
git clone https://github.com/Prajwal-banakar/flink-roaringbitmap.git
cd flink-roaringbitmap
mvn clean package -DskipTests
# JAR will be at target/roaringbitmap-udfs-1.0.0-SNAPSHOT.jar
```

## Compatibility

| Component | Version |
|---|---|
| Apache Flink | 1.20 |
| Apache Fluss | 0.9.0-incubating |
| Java | 11+ |
