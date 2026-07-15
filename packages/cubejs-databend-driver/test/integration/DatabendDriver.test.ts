import { DatabendDriver } from '../../src/DatabendDriver';

const databendUrl = process.env.TEST_DATABEND_URL;
const describeDatabend = databendUrl ? describe : describe.skip;

describeDatabend('DatabendDriver integration', () => {
  jest.setTimeout(60 * 1000);

  const withDriver = async (callback: (driver: DatabendDriver) => Promise<void>) => {
    const driver = new DatabendDriver({ url: databendUrl });
    try {
      await callback(driver);
    } finally {
      await driver.release();
    }
  };

  it('connects, substitutes parameters, and hydrates values', async () => {
    await withDriver(async (driver) => {
      await driver.testConnection();
      await expect(driver.query(
        'SELECT ? AS number_value, ? AS text_value, TO_TIMESTAMP(?) AS timestamp_value',
        [42, 'Databend', '2024-01-01 00:00:00'],
      )).resolves.toEqual([{
        number_value: '42',
        text_value: 'Databend',
        timestamp_value: '2024-01-01T00:00:00.000Z',
      }]);
    });
  });

  it('recovers after a failed query', async () => {
    await withDriver(async (driver) => {
      await expect(driver.query('SELECT * FROM cube_databend_missing_table', []))
        .rejects.toThrow();
      await expect(driver.query('SELECT 1 AS value', []))
        .resolves.toEqual([{ value: '1' }]);
    });
  });

  it('executes sequential and concurrent queries', async () => {
    await withDriver(async (driver) => {
      for (let i = 0; i < 100; i++) {
        await expect(driver.query('SELECT ? AS value', [i]))
          .resolves.toEqual([{ value: String(i) }]);
      }

      const results = await Promise.all(Array.from(
        { length: DatabendDriver.getDefaultConcurrency() },
        (_, i) => driver.query<{ value: string }>('SELECT ? AS value', [i]),
      ));
      expect(results).toEqual(Array.from(
        { length: DatabendDriver.getDefaultConcurrency() },
        (_, i) => [{ value: String(i) }],
      ));
    });
  });
});
