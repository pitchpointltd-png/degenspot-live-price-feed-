/**
 * R1X451b — wake price-monitor when live price crosses the band from the last PM response.
 */

export function envBool(name, defaultOn = false) {
  const raw = process.env[name];
  if (raw == null || raw === '') return defaultOn;
  return raw.toLowerCase() === 'true' || raw === '1';
}

export function envNum(name, fallback) {
  const n = Number(process.env[name]);
  return Number.isFinite(n) ? n : fallback;
}

/** Parse PM JSON; band undefined = keep previous. */
export function parsePmWakeBody(json, receivedAt = Date.now()) {
  if (!json || typeof json !== 'object') return { band: undefined, leaseBusy: false };
  if (json.overlapSkips === 1) return { band: undefined, leaseBusy: true };
  if (!('wake' in json)) return { band: undefined, leaseBusy: false };
  if (json.wake === null) return { band: null, leaseBusy: false };
  const w = json.wake;
  if (w && typeof w === 'object') {
    const up = w.up != null && Number.isFinite(Number(w.up)) ? Number(w.up) : null;
    const down = w.down != null && Number.isFinite(Number(w.down)) ? Number(w.down) : null;
    return {
      band: { up, down, receivedAt },
      leaseBusy: false,
    };
  }
  return { band: undefined, leaseBusy: false };
}

export function bandAgeMs(band, now = Date.now()) {
  if (!band?.receivedAt) return Infinity;
  return now - band.receivedAt;
}

export function isBandFresh(band, maxAgeMs, now = Date.now()) {
  return band != null && bandAgeMs(band, now) < maxAgeMs;
}

/** @returns {'up'|'down'|null} */
export function crossWakeReason(last, band, marginPct) {
  if (last == null || !Number.isFinite(last) || !band) return null;
  const { up, down } = band;
  if (up != null && last >= up * (1 - marginPct)) return 'up';
  if (down != null && last <= down * (1 + marginPct)) return 'down';
  return null;
}

export function createWakeOnCross({
  enabled,
  marginPct,
  minGapMs,
  maxAgeMs,
  now = () => Date.now(),
  ping,
  setTimeoutFn = setTimeout,
  clearTimeoutFn = clearTimeout,
} = {}) {
  let band = null;
  let pendingWake = false;
  let wakeScheduledTimer = null;
  let lastPingStartedAt = 0;
  let pmInFlight = false;
  const counters = {
    wake_fired_up: 0,
    wake_fired_down: 0,
    wake_pending_runs: 0,
  };

  function clearWakeSchedule() {
    if (wakeScheduledTimer != null) {
      clearTimeoutFn(wakeScheduledTimer);
      wakeScheduledTimer = null;
    }
  }

  function applyPmResponse(json) {
    const { band: next } = parsePmWakeBody(json, now());
    if (next === undefined) return;
    band = next;
  }

  function healthBand() {
    if (!band) return null;
    return { up: band.up, down: band.down, age_ms: bandAgeMs(band, now()) };
  }

  function schedulePing(delayMs) {
    if (wakeScheduledTimer != null) return;
    wakeScheduledTimer = setTimeoutFn(() => {
      wakeScheduledTimer = null;
      ping('wake');
    }, delayMs);
  }

  function requestWake(reason, last) {
    if (!enabled) return;
    const prevBand = band;
    band = null;
    clearWakeSchedule();
    if (reason === 'up') counters.wake_fired_up += 1;
    if (reason === 'down') counters.wake_fired_down += 1;
    console.log(
      `[wake] reason=${reason} last=${last} band=${JSON.stringify({ up: prevBand?.up, down: prevBand?.down })}`,
    );

    if (pmInFlight) {
      pendingWake = true;
      counters.wake_pending_runs += 1;
      return;
    }

    const t = now();
    const since = t - lastPingStartedAt;
    if (since >= minGapMs) {
      ping('wake');
    } else {
      schedulePing(minGapMs - since);
    }
  }

  function onPingStarted() {
    lastPingStartedAt = now();
  }

  function onPingFinally() {
    if (pendingWake) {
      pendingWake = false;
      setTimeoutFn(() => ping('wake-followup'), 0);
    }
  }

  function checkTickerPrice(last) {
    if (!enabled || !isBandFresh(band, maxAgeMs, now())) return;
    const reason = crossWakeReason(last, band, marginPct);
    if (reason) requestWake(reason, last);
  }

  return {
    applyPmResponse,
    checkTickerPrice,
    onPingStarted,
    onPingFinally,
    setPmInFlight: (v) => { pmInFlight = v; },
    getPmInFlight: () => pmInFlight,
    getCounters: () => ({ ...counters }),
    healthBand,
    _getBand: () => band,
    _setBand: (b) => { band = b; },
    _getPendingWake: () => pendingWake,
    _setLastPingStartedAt: (t) => { lastPingStartedAt = t; },
    _getLastPingStartedAt: () => lastPingStartedAt,
    _hasScheduledPing: () => wakeScheduledTimer != null,
  };
}