import { DatabendDriver } from '../src/DatabendDriver';
import { DatabendQuery } from '../src/DatabendQuery';

const mockGetConnection = jest.fn();

jest.mock('databend-driver', () => ({
  Client: jest.fn().mockImplementation(() => ({ getConn: mockGetConnection })),
}));

describe('DatabendQuery dialect', () => {
  const query = Object.create(DatabendQuery.prototype) as DatabendQuery;
  Object.defineProperty(query, 'timezone', { value: 'UTC', configurable: true });

  it('uses documented Databend date and time functions', () => {
    expect(query.nowTimestampSql()).toBe('NOW()');
    expect(query.unixTimestampSql()).toBe('TO_UNIX_TIMESTAMP(NOW())');
    expect(query.convertTz('created_at')).toBe('created_at');
    expect(query.timeGroupedColumn('month', 'created_at')).toBe('DATE_TRUNC(MONTH, created_at)');
    expect(query.timeStampCast('?')).toBe('TO_TIMESTAMP(?)');
  });

  it('converts non-UTC query timezones', () => {
    Object.defineProperty(query, 'timezone', { value: 'Asia/Shanghai' });
    expect(query.convertTz('created_at')).toBe(
      'CONVERT_TIMEZONE(\'Asia/Shanghai\', created_at)'
    );
    Object.defineProperty(query, 'timezone', { value: 'UTC' });
  });

  it('registers documented Databend SQL templates', () => {
    const templates = query.sqlTemplates();
    expect(templates.functions.DATETRUNC).toBe('DATE_TRUNC({{ args_concat }})');
    expect(templates.functions.NOW).toBe('NOW()');
    expect(templates.functions.CHARACTERLENGTH).toBe('LENGTH({{ args[0] }})');
    expect(templates.expressions.timestamp_literal).toBe('TO_TIMESTAMP(\'{{ value }}\')');
  });
});

describe('DatabendDriver', () => {
  beforeEach(() => {
    jest.clearAllMocks();
    delete process.env.CUBEJS_DB_URL;
  });

  it('uses native Databend DSN configuration', () => {
    const { Client } = jest.requireMock('databend-driver');
    const driver = new DatabendDriver({
      host: '192.168.1.100',
      port: 8000,
      username: 'root',
      password: '',
      database: 'tpch_100',
      ssl: false,
    });

    expect(driver).toBeInstanceOf(DatabendDriver);
    expect(Client).toHaveBeenCalledWith(
      'databend://root:@192.168.1.100:8000/tpch_100?sslmode=disable'
    );
  });

  it('hydrates native query rows and reuses the connection', async () => {
    const close = jest.fn();
    mockGetConnection.mockResolvedValue({
      queryAll: jest.fn().mockResolvedValue([{
        data: () => ({ id: 1n, amount: 12.5, created_at: new Date('2024-01-01T00:00:00.000Z') }),
      }]),
      close,
    });

    const driver = new DatabendDriver({
      url: 'databend://root:@192.168.1.100:8000/tpch_100?sslmode=disable',
    });
    await expect(driver.query('SELECT * FROM numbers', [])).resolves.toEqual([{
      id: '1',
      amount: '12.5',
      created_at: '2024-01-01T00:00:00.000Z',
    }]);
    await expect(driver.query('SELECT * FROM numbers', [])).resolves.toHaveLength(1);
    expect(mockGetConnection).toHaveBeenCalledTimes(1);
    expect(close).not.toHaveBeenCalled();
    await driver.release();
    expect(close).toHaveBeenCalledTimes(1);
  });

  it('hydrates cross-realm date-like values', async () => {
    const timestamp = {
      toISOString: () => '2024-02-01T00:00:00.000Z',
    };
    mockGetConnection.mockResolvedValue({
      queryAll: jest.fn().mockResolvedValue([{
        data: () => ({ timestamp }),
      }]),
    });

    const driver = new DatabendDriver({ url: 'databend://root:@localhost:8000/default?sslmode=disable' });
    await expect(driver.query('SELECT NOW()', [])).resolves.toEqual([{
      timestamp: '2024-02-01T00:00:00.000Z',
    }]);
  });

  it('retries connection initialization after a failure', async () => {
    mockGetConnection
      .mockRejectedValueOnce(new Error('Connection failed'))
      .mockResolvedValueOnce({
        queryAll: jest.fn().mockResolvedValue([]),
      });

    const driver = new DatabendDriver({ url: 'databend://root:@localhost:8000/default?sslmode=disable' });
    await expect(driver.testConnection()).rejects.toThrow('Connection failed');
    await expect(driver.testConnection()).resolves.toBeUndefined();

    expect(mockGetConnection).toHaveBeenCalledTimes(2);
  });

  it('discards a connection after a query failure', async () => {
    const firstClose = jest.fn();
    const secondQuery = jest.fn().mockResolvedValue([]);
    mockGetConnection
      .mockResolvedValueOnce({
        queryAll: jest.fn().mockRejectedValue(new Error('Query failed')),
        close: firstClose,
      })
      .mockResolvedValueOnce({
        queryAll: secondQuery,
      });

    const driver = new DatabendDriver({ url: 'databend://root:@localhost:8000/default?sslmode=disable' });
    await expect(driver.testConnection()).rejects.toThrow('Query failed');
    await expect(driver.testConnection()).resolves.toBeUndefined();

    expect(firstClose).toHaveBeenCalledTimes(1);
    expect(mockGetConnection).toHaveBeenCalledTimes(2);
    expect(secondQuery).toHaveBeenCalledWith('SELECT 1', []);
  });

  it('discards a connection when stream initialization fails', async () => {
    const firstClose = jest.fn();
    mockGetConnection
      .mockResolvedValueOnce({
        queryIter: jest.fn().mockRejectedValue(new Error('Stream failed')),
        close: firstClose,
      })
      .mockResolvedValueOnce({
        queryAll: jest.fn().mockResolvedValue([]),
      });

    const driver = new DatabendDriver({ url: 'databend://root:@localhost:8000/default?sslmode=disable' });
    await expect(driver.stream('SELECT 1', [], {} as any)).rejects.toThrow('Stream failed');
    await expect(driver.testConnection()).resolves.toBeUndefined();

    expect(firstClose).toHaveBeenCalledTimes(1);
    expect(mockGetConnection).toHaveBeenCalledTimes(2);
  });

  it('makes release idempotent', async () => {
    const close = jest.fn();
    mockGetConnection.mockResolvedValue({
      queryAll: jest.fn().mockResolvedValue([]),
      close,
    });

    const driver = new DatabendDriver({ url: 'databend://root:@localhost:8000/default?sslmode=disable' });
    await driver.testConnection();
    await driver.release();
    await driver.release();

    expect(close).toHaveBeenCalledTimes(1);
  });
});
