'use strict';

// Claim only free slots. Settling any task immediately opens another claim,
// independently of the slowest task in the previous claim.
async function replenishWebsites({ capacity, claim, process, shouldStop, idle, onActive, acquireSlot }) {
  const active = new Set();
  let failure;
  try {
    while (!shouldStop()) {
      let slots = capacity - active.size;
      const held = [];
      if (acquireSlot && slots > 0) {
        while (held.length < slots) {
          const release = acquireSlot();
          if (!release) break;
          held.push(release);
        }
        slots = held.length;
      }
      const tasks = slots > 0 ? await claim(slots) : [];
      while (held.length > tasks.length) held.pop()();
      for (let index = 0; index < tasks.length; index += 1) {
        const task = tasks[index];
        const release = held[index];
        let work;
        work = Promise.resolve().then(() => process(task)).catch(error => { failure ||= error; })
          .finally(() => {
            release?.();
            active.delete(work);
            onActive(active.size);
          });
        active.add(work);
        onActive(active.size);
      }
      if (failure) throw failure;
      if (active.size) {
        await Promise.race(active.size < capacity
          ? [...active, new Promise(resolve => setTimeout(resolve, 200))] : active);
      } else if (!await idle()) {
        return;
      }
    }
  } finally {
    await Promise.allSettled(active);
    onActive(0);
  }
  if (failure) throw failure;
}
module.exports = { replenishWebsites };
