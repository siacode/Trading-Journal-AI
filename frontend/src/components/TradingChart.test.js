import { buildFillMarkers } from './TradingChart';

const COLORS = { up: '#66D7AC', down: '#F28B94' };
const tsOf = (date, hhmm) => Math.floor(new Date(`${date}T${hhmm}:00Z`).getTime() / 1000);

const intradayOpts = (bucketMin = 5, date = '2026-12-15') => ({
  bucketMin,
  isWide: false,
  findWideBarTs: () => null,
  firstTs: tsOf(date, '09:30'),
  lastTs: tsOf(date, '15:55'),
  colors: COLORS,
});

test('consolidates partial fills on the same candle and side into one VWAP marker', () => {
  const execs = [
    { date: '2026-12-15', time: '11:01:07', action: 'SOLD', qty: 1000, price: 84.28 },
    { date: '2026-12-15', time: '11:01:15', action: 'SOLD', qty: 90, price: 84.30 },
    { date: '2026-12-15', time: '11:01:15', action: 'SOLD', qty: 10, price: 84.30 },
    { date: '2026-12-15', time: '11:04:50', action: 'SOLD', qty: 400, price: 84.40 },
  ];
  const markers = buildFillMarkers(execs, intradayOpts(5));
  expect(markers).toHaveLength(1);
  // (1000*84.28 + 100*84.30 + 400*84.40) / 1500 = 84.31333... -> 84.31
  expect(markers[0]).toEqual({
    isBuy: false,
    time: tsOf('2026-12-15', '11:00'),
    position: 'aboveBar',
    color: COLORS.down,
    shape: 'arrowDown',
    text: '1500@84.31',
  });
});

test('keeps buys and sells separate on the same candle and preserves single-fill exact price', () => {
  const execs = [
    { date: '2026-12-15', time: '10:02:00', action: 'SOLD', qty: 100, price: 85.125 },
    { date: '2026-12-15', time: '10:03:00', action: 'BOT', qty: 100, price: 84.5 },
  ];
  const markers = buildFillMarkers(execs, intradayOpts(5));
  expect(markers).toHaveLength(2);
  expect(markers[0]).toMatchObject({ isBuy: true, position: 'belowBar', text: '100@84.5' });
  expect(markers[1]).toMatchObject({ isBuy: false, position: 'aboveBar', text: '100@85.125' });
});

test('handles sub-dollar option VWAP, fractional qty noise, out-of-range and malformed times', () => {
  const execs = [
    { date: '2026-12-15', time: '09:31:00', action: 'BOT', qty: 0.1, price: 0.05 },
    { date: '2026-12-15', time: '09:32:00', action: 'BOT', qty: 0.2, price: 0.08 },
    { date: '2026-12-15', time: '08:00:00', action: 'BOT', qty: 10, price: 1 }, // before loaded bars
    { date: '2026-12-15', time: 'bad', action: 'BOT', qty: 10, price: 1 },      // NaN timestamp
  ];
  const markers = buildFillMarkers(execs, intradayOpts(5));
  expect(markers).toHaveLength(1);
  // (0.1*0.05 + 0.2*0.08) / 0.3 = 0.07
  expect(markers[0].text).toBe('0.3@0.07');
});

test('consolidates daily/weekly markers per bar and side', () => {
  const day1 = tsOf('2026-12-15', '05:00');
  const day2 = tsOf('2026-12-16', '05:00');
  const findWideBarTs = (d) => (d === '2026-12-15' ? day1 : day2);
  const execs = [
    { date: '2026-12-15', time: '09:35:00', action: 'BOT', qty: 50, price: 100 },
    { date: '2026-12-15', time: '14:00:00', action: 'BOT', qty: 50, price: 102 },
    { date: '2026-12-16', time: '10:00:00', action: 'SOLD', qty: 100, price: 105 },
  ];
  const markers = buildFillMarkers(execs, {
    bucketMin: 5, isWide: true, findWideBarTs, firstTs: day1, lastTs: day2, colors: COLORS,
  });
  expect(markers).toEqual([
    { isBuy: true, time: day1, position: 'belowBar', color: COLORS.up, shape: 'arrowUp', text: '100@101.00' },
    { isBuy: false, time: day2, position: 'aboveBar', color: COLORS.down, shape: 'arrowDown', text: '100@105' },
  ]);
});

test('ignores missing/NaN prices in VWAP denominator while keeping genuine zero prices and skipping unmapped wide dates', () => {
  const execs = [
    { date: '2026-12-15', time: '10:01:00', action: 'SOLD', qty: 100, price: null },
    { date: '2026-12-15', time: '10:02:00', action: 'SOLD', qty: 100, price: Number.NaN },
    { date: '2026-12-15', time: '10:03:00', action: 'SOLD', qty: 100, price: 84 },
    { date: '2026-12-15', time: '10:11:00', action: 'BOT', qty: 2, price: 0 }, // expired worthless option
    { date: '2026-12-15', time: '10:12:00', action: 'BOT', qty: 2, price: 0 },
  ];
  const markers = buildFillMarkers(execs, intradayOpts(5));
  expect(markers.map(m => m.text)).toEqual(['300@84.00', '4@0']);

  const wideSkipped = buildFillMarkers(
    [{ date: '2020-01-01', time: '10:00:00', action: 'BOT', qty: 10, price: 50 }],
    { bucketMin: 5, isWide: true, findWideBarTs: () => null, firstTs: 1, lastTs: 2, colors: COLORS },
  );
  expect(wideSkipped).toEqual([]);
});
