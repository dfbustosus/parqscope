# parqscope Launch Kit

Posts and commands for announcing `parqscope`. Every number below comes from a command on this page, so readers can check it. Post as yourself, say that you built it, and stay around to answer questions.

---

## 1. The Result to Lead With

One public file, two ordinary queries, DuckDB:

| | Original file | Same rows, new layout |
| :--- | ---: | ---: |
| Average download per query | 10.33 MiB | **2.05 MiB (-80%)** |

The recommended layout is a Z-order over both filter columns. Sorting by either column helps one query and makes the other worse, and that is the hook: you have to measure.

Quote only the recommended layout. DuckDB changes how it reads depending on timing, so some of the other layouts vary a lot between runs.

```bash
curl -O https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet

cat > queries.sql <<'SQL'
-- name: airport pickups
SELECT COUNT(*), SUM(fare_amount) FROM data WHERE "PULocationID" = 132;
-- name: one hour
SELECT COUNT(*), SUM(fare_amount) FROM data
WHERE tpep_pickup_datetime BETWEEN TIMESTAMP '2024-01-15 08:00:00' AND TIMESTAMP '2024-01-15 09:00:00';
SQL

uvx --with duckdb parqscope optimize yellow_tripdata_2024-01.parquet --workload queries.sql --engine duckdb --out better.parquet
```

`--with duckdb` installs DuckDB for this one command. Measured with DuckDB 2.0.1.

---

## 2. Show HN

**Title:** Show HN: Parqscope – See which bytes DuckDB or Polars download from a Parquet file

**Body:**

I built parqscope to answer a question I kept hitting with slow Parquet queries on S3: which bytes of this file did the engine actually download, and why?

You can point it at a public file without installing anything:

    uvx parqscope https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet

That reads 64 KiB of a 48 MiB file and tells you the NYC taxi data has no min/max statistics, so no engine can use a WHERE clause to skip row groups.

`parqscope run` executes your query with the real engine (DuckDB, Polars, DataFusion, PyArrow, ClickHouse, Spark, Trino) behind a local HTTP server, records every Range request, and maps each byte to its row group, column, and page.

`parqscope optimize` rewrites the file in several layouts, reruns your queries on each, checks that the results match, and reports what each one downloads. On that taxi file with two queries, Z-ordering by both filter columns cut the average download by 80%. Sorting by just one of them made the other query worse.

It is a single Rust binary, Apache-2.0, with no telemetry. There is a browser playground at https://dfbustosus.github.io/parqscope/studio/.

Limits: `optimize` holds the file in memory, and it does not rewrite Delta or Iceberg tables. I would like to hear where the numbers disagree with what you see in production.

---

## 3. r/dataengineering

**Title:** I measured how much DuckDB downloads from the NYC taxi Parquet file. Z-ordering cut it by 80%.

**Body:** Use the table and commands from section 1, then add:

> I wrote the tool that measures this (open source, Apache-2.0): https://github.com/dfbustosus/parqscope. It runs your own queries against your own file with your own engine, so you can check whether re-sorting is worth it before you change a pipeline. What layouts do you use for tables that serve several query patterns?

---

## 4. Engine Communities and Bug Reports

For DuckDB, Polars, DataFusion, or Arrow discussions, bring a finding and not an announcement. This makes a self-contained picture and a JSON trace for an issue:

```bash
parqscope run repro.parquet --query repro.sql --engine duckdb --card issue-repro.svg --json issue-repro.json
```

To compare engines on the same query, with results checked:

```bash
parqscope run repro.parquet --query repro.sql --engine duckdb,polars,datafusion,pyarrow --verify-results
```

---

## 5. AI Coding Tools

**Short post:** Your coding agent can now check what a query downloads before it changes your Parquet files. `claude mcp add parqscope -- uvx parqscope --mcp`, then ask: "Which layout would make these three queries cheaper on sales.parquet?"

---

## 6. Before You Post

- [ ] `uvx parqscope@latest --version` prints the newest release on a clean machine.
- [ ] The commands in section 1 still run, and the numbers still match.
- [ ] The [playground](https://dfbustosus.github.io/parqscope/studio/) loads on a phone.
- [ ] You have a few free hours to answer comments.
