# Cube Databend Driver

Native Databend driver for Cube, backed by the official `databend-driver` Node.js package (`0.34.2`).
The SQL dialect follows Databend's machine-readable documentation index at
[`https://docs.databend.com/llms.txt`](https://docs.databend.com/llms.txt), in
particular the [SQL reference](https://docs.databend.com/llms/sql.txt) and
[date/time functions](https://docs.databend.com/llms/sql/sql-functions/datetime-functions.txt).

The dialect emits documented Databend forms such as:

```sql
NOW()
TO_UNIX_TIMESTAMP(NOW())
TO_TIMESTAMP(?)
CONVERT_TIMEZONE('UTC', column_name)
DATE_TRUNC(MONTH, column_name)
DATE_DIFF(DAY, start_timestamp, end_timestamp)
```

These forms are covered by unit tests and the opt-in real-Databend integration
suite. Review the upstream `llms.txt` indexes when adding more SQL features
rather than inheriting syntax from MySQL or another Cube adapter.

The driver passes Cube bind values to the native SDK parameter API and closes
its shared native connection through `Connection.close()` during `release()`.

## Configuration

```env
CUBEJS_DB_TYPE=databend
CUBEJS_DB_HOST=192.168.1.100
CUBEJS_DB_PORT=8000
CUBEJS_DB_USER=root
CUBEJS_DB_PASS=
CUBEJS_DB_NAME=tpch_100
CUBEJS_DB_SSL=false
```

You can alternatively provide a complete native DSN with `CUBEJS_DB_URL`:

```env
CUBEJS_DB_URL=databend://root:@192.168.1.100:8000/tpch_100?sslmode=disable
```

## Databend SQL Documentation

Use Databend's machine-readable documentation index as the source of truth for
SQL dialect work:

- `https://docs.databend.com/llms.txt`
- `https://docs.databend.com/llms/sql.txt`
- `https://docs.databend.com/llms/sql/sql-functions.txt`
- `https://docs.databend.com/llms/sql/sql-functions/datetime-functions.txt`

Before adding a Cube SQL translation, verify its exact syntax and return type in
the linked Markdown page, add a dialect unit test, and add an opt-in integration
assertion when the function is executable without fixture setup. Do not infer
Databend compatibility from MySQL or ClickHouse syntax.

## Tests

Unit tests do not require Databend:

```bash
yarn tsc
yarn test
```

Run the opt-in integration suite against an existing Databend endpoint:

```bash
TEST_DATABEND_URL='databend://root:@192.168.1.100:8000/tpch_100?sslmode=disable' \
  yarn integration
```

The integration suite is skipped when `TEST_DATABEND_URL` is not set.
