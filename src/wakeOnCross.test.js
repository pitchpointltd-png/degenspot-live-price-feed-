import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  createWakeOnCross,
  crossWakeReason,
  isBandFresh,
  parsePmWakeBody,
} from './wakeOnCross.js';

describe('parsePmWakeBody', () => {
  it('stores wake band with up/down', () => {
    const { band, leaseBusy } = parsePmWakeBody({ wake: { up: 100, down: 90 } }, 1000);
    assert.equal(leaseBusy, false);
    assert.equal(band.up, 100);
    assert.equal(band.down, 90);
    assert.equal(band.receivedAt, 1000);
  });
  it('wake null clears band', () => {
    const { band } = parsePmWakeBody({ wake: null }, 1);
    assert.equal(band, null);
  });
  it('lease busy keeps previous', () => {
    const { band } = parsePmWakeBody({ overlapSkips: 1 }, 1);
    assert.equal(band, undefined);
  });
  it('missing wake keeps previous', () => {
    const { band } = parsePmWakeBody({ ok: true }, 1);
    assert.equal(band, undefined);
  });
});

describe('crossing with no check running', () => {
  it('pings within WAKE_MIN_GAP_MS boundary', () => {
    let t = 10_000;
    const pings = [];
    const timeouts = [];
    const w = createWakeOnCross({
      enabled: true,
      marginPct: 0.0005,
      minGapMs: 1000,
      maxAgeMs: 30_000,
      now: () => t,
      ping: (s) => pings.push({ s, t }),
      setTimeoutFn: (fn, ms) => {
        const id = { fn, ms };
        timeouts.push(id);
        return id;
      },
      clearTimeoutFn: () => {},
    });
    w._setBand({ up: 50_000, down: 40_000, receivedAt: 10_000 });
    w._setLastPingStartedAt(10_000);
    w.checkTickerPrice(49_980);
    assert.equal(pings.length, 0);
    assert.equal(timeouts.length, 1);
    assert.equal(timeouts[0].ms, 1000);
    t = 11_000;
    timeouts[0].fn();
    assert.equal(pings.length, 1);
    assert.equal(pings[0].s, 'wake');
  });
});

describe('crossing during in-flight ping', () => {
  it('one follow-up after ping ends', () => {
    const pings = [];
    const w = createWakeOnCross({
      enabled: true,
      marginPct: 0,
      minGapMs: 0,
      maxAgeMs: 30_000,
      now: () => 1,
      ping: (s) => pings.push(s),
      setTimeoutFn: (fn) => { fn(); return {}; },
      clearTimeoutFn: () => {},
    });
    w._setBand({ up: 100, down: null, receivedAt: 1 });
    w.setPmInFlight(true);
    w.checkTickerPrice(100);
    assert.equal(w._getPendingWake(), true);
    assert.equal(pings.length, 0);
    w.setPmInFlight(false);
    w.onPingFinally();
    assert.equal(pings.length, 1);
    assert.equal(pings[0], 'wake-followup');
    assert.equal(w._getPendingWake(), false);
  });
});

describe('stale band', () => {
  it('does not wake', () => {
    const pings = [];
    const w = createWakeOnCross({
      enabled: true,
      marginPct: 0,
      minGapMs: 0,
      maxAgeMs: 1000,
      now: () => 5000,
      ping: () => pings.push(1),
    });
    w._setBand({ up: 100, down: null, receivedAt: 1000 });
    assert.equal(isBandFresh(w._getBand(), 1000, 5000), false);
    w.checkTickerPrice(100);
    assert.equal(pings.length, 0);
  });
});

describe('disabled', () => {
  it('never pings on cross', () => {
    const pings = [];
    const w = createWakeOnCross({
      enabled: false,
      marginPct: 0,
      minGapMs: 0,
      maxAgeMs: 30_000,
      now: () => 1,
      ping: () => pings.push(1),
    });
    w._setBand({ up: 100, down: null, receivedAt: 1 });
    w.checkTickerPrice(100);
    assert.equal(pings.length, 0);
    assert.equal(crossWakeReason(100, { up: 100, down: null }, 0), 'up');
  });
});