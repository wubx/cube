# Cube Databend Driver

Native Databend driver for Cube, backed by the official `databend-driver` Node.js package.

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
