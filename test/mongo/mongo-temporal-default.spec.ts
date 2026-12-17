import { describe, expect, it } from 'vitest';
import { MongoService } from '../../src/engines/mongo';
import { resolveTemporalDefaultValue } from '../../src/shared/utils/temporal-write.util';

describe('Mongo temporal default resolution', () => {
  it('resolves current-timestamp expressions to Date or YYYY-MM-DD and preserves explicit timestamps', () => {
    const fixedNow = new Date('2026-12-15T12:34:56.789Z');

    const dtResult = resolveTemporalDefaultValue('now', 'datetime', fixedNow);
    expect(dtResult).toBeInstanceOf(Date);
    expect((dtResult as Date).toISOString()).toBe(fixedNow.toISOString());

    const tsResult = resolveTemporalDefaultValue(
      'CURRENT_TIMESTAMP(3)',
      'timestamp',
      fixedNow,
    );
    expect(tsResult).toBeInstanceOf(Date);
    expect((tsResult as Date).toISOString()).toBe(fixedNow.toISOString());

    expect(resolveTemporalDefaultValue('now', 'date', fixedNow)).toBe(
      '2026-12-15',
    );
    expect(
      resolveTemporalDefaultValue(
        '2026-01-01T00:00:00.000Z',
        'datetime',
        fixedNow,
      ),
    ).toBe('2026-01-01T00:00:00.000Z');
  });

  it('applies defaultValue "now" on synthetic createdAt/updatedAt and passes stripUnknownColumns', async () => {
    const service = new MongoService({
      envService: {} as any,
      databaseConfigService: {} as any,
      runtimeRegistryService: {
        lookupTableByName: () => ({
          name: 'enfyra_session',
          columns: [
            { name: 'token', type: 'string' },
            { name: 'createdAt', type: 'datetime', defaultValue: 'now' },
            { name: 'updatedAt', type: 'datetime', defaultValue: 'now' },
          ],
          relations: [],
        }),
      } as any,
      mongoRelationManagerService: {} as any,
      lazyRef: {} as any,
    });

    const withDefaults = await service.applyDefaultValues('enfyra_session', {
      token: 'abc',
    });
    expect(withDefaults.createdAt).toBeInstanceOf(Date);
    expect(withDefaults.updatedAt).toBeInstanceOf(Date);

    const stripped = await service.stripUnknownColumns(
      'enfyra_session',
      withDefaults,
    );
    expect(stripped.token).toBe('abc');
    expect(stripped.createdAt).toBeInstanceOf(Date);
    expect(stripped.updatedAt).toBeInstanceOf(Date);
  });
});
