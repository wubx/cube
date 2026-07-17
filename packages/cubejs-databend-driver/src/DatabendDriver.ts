import { Readable, Transform, TransformCallback } from 'node:stream';

import {
  BaseDriver,
  DownloadQueryResultsOptions,
  DownloadQueryResultsResult,
  DriverInterface,
  GenericDataBaseType,
  QueryOptions,
  StreamOptions,
  StreamTableDataWithTypes,
} from '@cubejs-backend/base-driver';
import { assertDataSource, getEnv } from '@cubejs-backend/shared';
import { Client, Connection, Field, Row } from 'databend-driver';

import { DatabendQuery } from './DatabendQuery';

export interface DatabendDriverOptions {
  url?: string;
  host?: string;
  port?: string | number;
  username?: string;
  password?: string;
  database?: string;
  ssl?: boolean;
  dataSource?: string;
  preAggregations?: boolean;
  testConnectionTimeout?: number;
}

const DATABEND_TYPE_TO_GENERIC: Record<string, GenericDataBaseType> = {
  boolean: 'boolean',
  tinyint: 'int',
  tinyintunsigned: 'int',
  smallint: 'int',
  smallintunsigned: 'int',
  int: 'int',
  intunsigned: 'bigint',
  integer: 'int',
  bigint: 'bigint',
  bigintunsigned: 'bigint',
  float: 'float',
  float32: 'float',
  double: 'double',
  float64: 'double',
  decimal: 'decimal',
  decimal128: 'decimal',
  decimal256: 'decimal',
  string: 'text',
  varchar: 'text',
  date: 'date',
  timestamp: 'timestamp',
  datetime: 'timestamp',
  binary: 'text',
  bitmap: 'text',
  variant: 'text',
  geometry: 'text',
  geography: 'text',
};

function hydrateValue(value: unknown): unknown {
  if (typeof value === 'number' || typeof value === 'bigint') {
    return value.toString();
  }
  if (
    value instanceof Date ||
    (value !== null &&
      typeof value === 'object' &&
      typeof (value as { toISOString?: unknown }).toISOString === 'function')
  ) {
    return (value as Date).toISOString();
  }
  return value;
}

function hydrateRow(row: Record<string, unknown>): Record<string, unknown> {
  return Object.fromEntries(Object.entries(row).map(([key, value]) => [key, hydrateValue(value)]));
}

class HydrationStream extends Transform {
  public constructor() {
    super({
      objectMode: true,
      transform(row: Row, _encoding: BufferEncoding, callback: TransformCallback) {
        callback(null, hydrateRow(row.data()));
      },
    });
  }
}

export class DatabendDriver extends BaseDriver implements DriverInterface {
  protected readonly client: Client;

  protected connectionPromise: Promise<Connection> | null = null;

  protected readonly database: string;

  public static getDefaultConcurrency(): number {
    return 10;
  }

  public static dialectClass() {
    return DatabendQuery;
  }

  public constructor(config: DatabendDriverOptions = {}) {
    super({ testConnectionTimeout: config.testConnectionTimeout });

    const dataSource = config.dataSource ?? assertDataSource('default');
    const preAggregations = config.preAggregations ?? false;
    const host = config.host ?? getEnv('dbHost', { dataSource, preAggregations });
    const port = config.port ?? getEnv('dbPort', { dataSource, preAggregations }) ?? 8000;
    const username = config.username ?? getEnv('dbUser', { dataSource, preAggregations });
    const password = config.password ?? getEnv('dbPass', { dataSource, preAggregations }) ?? '';
    this.database = config.database ?? getEnv('dbName', { dataSource, preAggregations }) ?? 'default';

    const ssl = config.ssl ?? getEnv('dbSsl', { dataSource, preAggregations });
    const dsn = config.url ?? getEnv('dbUrl', { dataSource, preAggregations }) ?? this.buildDsn(
      host,
      port,
      username,
      password,
      this.database,
      ssl,
    );

    this.client = new Client(dsn);
  }

  protected buildDsn(
    host: string,
    port: string | number,
    username: string,
    password: string,
    database: string,
    ssl: boolean,
  ): string {
    const credentials = `${encodeURIComponent(username)}:${encodeURIComponent(password)}`;
    const sslParameter = ssl ? '' : '?sslmode=disable';
    return `databend://${credentials}@${host}:${port}/${encodeURIComponent(database)}${sslParameter}`;
  }

  protected async closeConnection(connection: Connection): Promise<void> {
    await connection.close();
  }

  protected async getConnection(): Promise<Connection> {
    if (!this.connectionPromise) {
      this.connectionPromise = this.client.getConn().catch((error) => {
        this.connectionPromise = null;
        throw error;
      });
    }

    return this.connectionPromise;
  }

  protected async withConnection<T>(callback: (connection: Connection) => Promise<T>): Promise<T> {
    const connection = await this.getConnection();
    try {
      return await callback(connection);
    } catch (error) {
      // A failed request can leave the native connection in an unusable state.
      // Do not let it block refresh keys or subsequent business queries.
      this.connectionPromise = null;
      await this.closeConnection(connection);
      throw error;
    }
  }

  public async testConnection(): Promise<void> {
    await this.query('SELECT 1', []);
  }

  public async query<R = unknown>(
    query: string,
    values: unknown[] = [],
    _options?: QueryOptions,
  ): Promise<R[]> {
    return this.withConnection(async (connection) => {
      const rows = await connection.queryAll(
        query,
        values as Parameters<Connection['queryAll']>[1],
      );
      return rows.map(row => hydrateRow(row.data()) as R);
    });
  }

  public async stream(
    query: string,
    values: unknown[],
    _options: StreamOptions,
  ): Promise<StreamTableDataWithTypes> {
    const connection = await this.getConnection();
    let iterator;
    try {
      iterator = await connection.queryIter(
        query,
        values as Parameters<Connection['queryIter']>[1],
      );
    } catch (error) {
      this.connectionPromise = null;
      await this.closeConnection(connection);
      throw error;
    }
    const types = iterator.schema().fields().map(field => this.fieldToColumnType(field));
    const rowStream = iterator.stream().pipe(new HydrationStream());
    let released = false;
    const release = async () => {
      if (!released) {
        released = true;
        rowStream.destroy();
      }
    };
    rowStream.once('end', release);
    rowStream.once('error', release);
    rowStream.once('close', release);
    return { rowStream: rowStream as Readable, types, release };
  }

  public override async downloadQueryResults(
    query: string,
    values: unknown[],
    _options: DownloadQueryResultsOptions,
  ): Promise<DownloadQueryResultsResult> {
    return this.withConnection(async (connection) => {
      const iterator = await connection.queryIter(
        query,
        values as Parameters<Connection['queryIter']>[1],
      );
      const types = iterator.schema().fields().map(field => this.fieldToColumnType(field));
      const rows: Record<string, unknown>[] = [];
      for (;;) {
        const row = await iterator.next();
        if (row === null) {
          break;
        }
        if (row instanceof Error) {
          throw row;
        }
        rows.push(hydrateRow(row.data()));
      }
      return { rows, types };
    });
  }

  protected fieldToColumnType(field: Field) {
    return {
      name: field.name,
      type: this.toGenericType(field.dataType),
    };
  }

  protected override toGenericType(
    columnType: string,
    precision?: number | null,
    scale?: number | null,
  ): GenericDataBaseType {
    const normalized = columnType.replace(/\s+/g, '').toLowerCase();
    const unwrapped = normalized.replace(/^nullable\((.*)\)$/, '$1');
    const baseType = unwrapped.replace(/\(.*\)$/, '');
    return DATABEND_TYPE_TO_GENERIC[baseType] ?? super.toGenericType(baseType, precision, scale);
  }

  public override informationSchemaQuery(): string {
    return `
      SELECT column_name AS ${this.quoteIdentifier('column_name')},
             table_name AS ${this.quoteIdentifier('table_name')},
             table_schema AS ${this.quoteIdentifier('table_schema')},
             data_type AS ${this.quoteIdentifier('data_type')}
      FROM information_schema.columns
      WHERE table_catalog = '${this.database.replace(/'/g, '\'\'')}'
        AND table_schema NOT IN ('information_schema')
    `;
  }

  public async release(): Promise<void> {
    if (this.connectionPromise) {
      const { connectionPromise } = this;
      this.connectionPromise = null;
      await this.closeConnection(await connectionPromise);
    }
  }

  public readOnly(): boolean {
    return false;
  }
}
