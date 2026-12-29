import { describe, expect, it } from 'vitest';
import { fmtDuration, prettyJson, shortClass, shortType } from './format';
import { toServiceRows } from './metrics';

describe('format', () => {
  it('pretty-prints JSON and passes through anything else', () => {
    expect(prettyJson('{"a":1}')).toEqual({ text: '{\n  "a": 1\n}', valid: true });
    expect(prettyJson('not json')).toEqual({ text: 'not json', valid: false });
  });

  it('shortens class and event names', () => {
    expect(shortClass('org.example.PermanentEventException')).toBe('PermanentEventException');
    expect(shortType('InventoryReleasedEvent')).toBe('InventoryReleased');
  });

  it('formats durations', () => {
    expect(fmtDuration(450)).toBe('450 ms');
    expect(fmtDuration(2500)).toBe('2.50 s');
    expect(fmtDuration(67000)).toBe('1m 7s');
  });
});

describe('toServiceRows', () => {
  it('pivots Prometheus series by application into rows per timestamp', () => {
    const rows = toServiceRows([
      { metric: { application: 'order-service' }, values: [[100, '1'], [115, '2']] },
      { metric: { application: 'payment-service' }, values: [[100, '0.5']] },
      { metric: { application: 'other' }, values: [[100, '9']] },
    ]);
    expect(rows).toEqual([
      { t: 100000, order: 1, payment: 0.5 },
      { t: 115000, order: 2 },
    ]);
  });
});
