# cdc-plugin: CDC Input (Debezium) for PDI

A **CDC Input (Debezium)** step (Input category) for log-based change data capture: it reads the database's
transaction log (PostgreSQL WAL, MySQL binlog, SQL Server CDC tables) through an embedded
[Debezium](https://debezium.io) 2.7 engine and emits **one row per inserted, updated or deleted row**. No triggers,
no "last updated" columns, no full-table comparisons, and deletes are captured too. No Kafka is needed.

## Install

```bash
mvn package
unzip target/cdc-plugin-*.zip -d <pdi>/data-integration/plugins/
```

About 40 MB (Debezium, the Kafka Connect runtime it embeds and the PostgreSQL, MySQL and SQL Server drivers).
PDI's own slf4j is used. Tested with PDI CE 10.1; compiles against PDI 9.4-based builds.

## Output

Your fields (source column → PDI type, from the new row; from the old row for a DELETE) plus, configurable or
removable: `cdc_op` (`SNAPSHOT`, `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`), `cdc_table` (`schema.table`), `cdc_ts`
(commit time) and `cdc_position` (WAL LSN, binlog file:position or change LSN). Decimals are exact; dates and
timestamps without time zone keep their wall-clock value; timestamps with time zone are exact instants.
**Get fields** reads the first table's columns over JDBC.

## How a run works

* **Start with** (snapshot mode): `INITIAL` existing rows first (`cdc_op = SNAPSHOT`), then changes; `NO_DATA`
  changes only; `ALWAYS` existing rows on every run; `INITIAL_ONLY` existing rows only.
* **Resume**: the source position is kept in the **offset file**; every run continues where the last one ended.
* **Stop**: after *N* seconds without changes (default 10, ideal for scheduled batch runs), after a maximum number
  of changes, or never (`0` seconds: continuous capture until the transformation is stopped).
* **Delivery (at least once)**: with an idle timeout, the position is committed only when the **whole
  transformation** finished without errors. If any later step fails (say, the target database write), nothing is
  committed and the next run delivers the same changes again, so make the target idempotent (upsert by key).
  In continuous mode the position is committed per batch as rows are passed on.

## Database setup

| Database | Needs |
|---|---|
| PostgreSQL 10+ | `wal_level=logical`; a user with `REPLICATION` (and table owner or superuser to create the publication); `REPLICA IDENTITY FULL` on tables if DELETE/UPDATE rows should carry every old column. The step creates the replication slot and a filtered publication (names configurable). |
| MySQL 8 | `binlog_format=ROW`, `binlog_row_image=FULL` (the MySQL 8 defaults); `SELECT`, `RELOAD`, `SHOW DATABASES`, `REPLICATION SLAVE`, `REPLICATION CLIENT`; a unique server ID per reader. Tables are named `database.table`. |
| SQL Server | SQL Server Agent running; CDC enabled on the database and tables (`sys.sp_cdc_enable_db`, `sys.sp_cdc_enable_table`). Don't name the reading user `cdc`: SQL Server reserves that name for CDC's own schema. Tables are named `schema.table`. The Agent's capture job copies changes a few seconds after commit, so a first run started right after rows were written can deliver some of them twice (in the snapshot and as inserts); targets should upsert by key anyway (see Delivery). |

Any other [Debezium connector property](https://debezium.io/documentation/reference/2.7/) can be set on the
Advanced tab (for example `slot.drop.on.stop`, `heartbeat.interval.ms`, `column.exclude.list`). A PostgreSQL slot
keeps WAL until it is read: drop slots you no longer use.

## Sample

`samples/capture-customer-changes.ktr` captures `public.customers` into `samples/output/customer_changes.csv`;
parameters `CDC_HOST`, `CDC_PORT`, `CDC_PASSWORD`. To try it locally:

```bash
docker run -d --name pdi-cdc-pg -e POSTGRES_USER=cdc -e POSTGRES_PASSWORD=cdcpass -e POSTGRES_DB=shop \
  -p 127.0.0.1:5433:5432 postgres:16 -c wal_level=logical
# create public.customers (see src/test/.../PostgresDescribeIT for the columns), then:
./pan.sh -file=<repo>/samples/capture-customer-changes.ktr -param:CDC_HOST=127.0.0.1 -param:CDC_PORT=5433 -param:CDC_PASSWORD=cdcpass
```

## Verified

**PostgreSQL 16, PDI CE 10.1 (Pan):** initial snapshot of 3 rows; then insert, update and delete captured once
each, in commit order; a run where a downstream step failed committed nothing and the next run re-delivered exactly
those 2 changes; an idle run captured 0 changes; values (exact decimals, naive and zoned timestamps across a DST
change) correct; the password never appears in the log.

**MySQL 8.0 and SQL Server 2022 (the step in a real transformation, `MySqlCdcIT` and `SqlServerCdcIT`):** Get fields
maps every column type; the first run snapshots the existing rows with exact decimals, booleans, dates, wall-clock
`DATETIME`/`DATETIME2` (inside a DST gap) and exact `DATETIMEOFFSET` instants; the next run captures an insert, an
update and a delete in commit order, the delete carrying the old row, with binlog `file:position` or change-LSN
positions; an idle run captures nothing.

## Tests

`mvn package` runs the parser, configuration and license tests. The database tests run against throwaway local
containers when their port is given; with the admin password they create the user, database, table and (SQL Server)
CDC capture themselves:

```bash
docker run -d --name pdi-cdc-mysql -e MYSQL_ROOT_PASSWORD=rootpass -p 127.0.0.1:13306:3306 mysql:8.0 --server-id=1
# on Apple silicon add --platform linux/amd64 (about 1.5 GB, emulated)
docker run -d --name pdi-cdc-mssql -e ACCEPT_EULA=Y -e 'MSSQL_SA_PASSWORD=<sa password>' -e MSSQL_AGENT_ENABLED=true \
  -p 127.0.0.1:11433:1433 mcr.microsoft.com/mssql/server:2022-latest

mvn test '-Dtest=*Test,*IT' -Dcdc.mysql.port=13306 -Dcdc.mysql.rootPassword=rootpass \
  -Dcdc.mssql.port=11433 '-Dcdc.mssql.saPassword=<sa password>'   # and/or -Dcdc.pg.port=5433
```

## Plugin package (.hpk)

CI also builds `cdc-plugin-<version>.hpk`, the package the Helix Plugin Manager installs (`pdi-plugins install`, Tray,
the Helix server). Its manifest is [helix-plugin.json](helix-plugin.json); the build writes the version into it. The
`kettle-lines` job checks that the plugin compiles to the same classes against every Kettle line the manifest names
(9.4, 10.1, 11.1), so one package serves them all. The package is kept with the build artifacts only; it is not
published or signed yet.

<!-- CWDI-608 probe: docs-only change, do not merge -->
