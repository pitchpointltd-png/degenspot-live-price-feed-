/**
 * R1X451b — wake price-monitor when live price crosses the band from the last PM response.
 * R1X462 — after a wake on one side, suppress repeats for that side + level until PM sends a new level value.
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
  if (!band || band.receivedAt == null) return Infinity;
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
  /** Level values we already woke for (per side); cleared only when a new band carries a different value. */
  let lastFiredUpLevel = null;
  let lastFiredDownLevel = null;
  const counters = {
    wake_fired_up: 0,
    wake_fired_down: 0,
    wake_pending_runs: 0,
    wake_suppressed_repeat: 0,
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
    if (reason === 'up') {
      counters.wake_fired_up += 1;
      lastFiredUpLevel = prevBand?.up ?? null;
    }
    if (reason === 'down') {
      counters.wake_fired_down += 1;
      lastFiredDownLevel = prevBand?.down ?? null;
    }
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
    if (!reason) return;
    if (reason === 'up' && band.up != null && band.up === lastFiredUpLevel) {
      counters.wake_suppressed_repeat += 1;
      return;
    }
    if (reason === 'down' && band.down != null && band.down === lastFiredDownLevel) {
      counters.wake_suppressed_repeat += 1;
      return;
    }
    requestWake(reason, last);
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