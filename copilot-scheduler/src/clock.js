'use strict';

function createSystemClock() {
  return {
    now: () => new Date(),
    nowMs: () => Date.now()
  };
}

function createFixedClock(start = 0) {
  let current = typeof start === 'number' ? start : new Date(start).getTime();
  return {
    now: () => new Date(current),
    nowMs: () => current,
    advance(ms) {
      current += ms;
      return new Date(current);
    },
    set(value) {
      current = typeof value === 'number' ? value : new Date(value).getTime();
      return new Date(current);
    }
  };
}

module.exports = { createSystemClock, createFixedClock };
