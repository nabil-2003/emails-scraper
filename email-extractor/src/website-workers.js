'use strict';

// Claim only free slots. Settling any task immediately opens another claim,
// independently of the slowest task in the previous claim.
async function replenishWebsites({ capacity, claim, process, shouldStop, idle, onActive, acquireSlot }) {
  const active = new Set();
  let failure;
  try {
    while (!shouldStop()) {
      // Fill available capacity one claim at a time. Each reservation is
      // immediately tied to work, so competing jobs can take the next free
      // permit without a job hoarding idle reservations.
      while (!shouldStop() && active.size < capacity) {
        const release = acquireSlot ? await acquireSlot() : null;
        if (acquireSlot && !release) break;
        let tasks;
        try {
          tasks = await claim(acquireSlot ? 1 : capacity - active.size);
        } catch (error) {
          release?.();
          throw error;
        }
        if (!tasks.length) {
          release?.();
          break;
        }
        for (const task of tasks) {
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
        if (!acquireSlot) break;
      }
      if (failure) throw failure;
      if (active.size) {
        if (active.size < capacity) {
          let timer;
          try {
            await Promise.race([...active, new Promise(resolve => { timer = setTimeout(resolve, 200); })]);
          } finally { clearTimeout(timer); }
        } else {
          await Promise.race(active);
        }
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

class FairWebsiteSlots {
  constructor(capacity) {
    this.capacity = capacity;
    this.active = 0;
    this.waiting = [];
    this.lastJob = null;
  }

  get available() { return this.capacity - this.active; }

  acquire(jobId, signal) {
    if (signal.aborted) return Promise.resolve(null);
    return new Promise(resolve => {
      const waiter = { jobId, resolve, signal };
      waiter.abort = () => {
        this.waiting = this.waiting.filter(item => item !== waiter);
        resolve(null);
      };
      signal.addEventListener('abort', waiter.abort, { once: true });
      this.waiting.push(waiter);
      this.drain();
    });
  }

  drain() {
    while (this.active < this.capacity && this.waiting.length) {
      const index = this.waiting.findIndex(item => item.jobId !== this.lastJob);
      const waiter = this.waiting.splice(index < 0 ? 0 : index, 1)[0];
      waiter.signal.removeEventListener('abort', waiter.abort);
      if (waiter.signal.aborted) { waiter.resolve(null); continue; }
      this.active += 1;
      this.lastJob = waiter.jobId;
      let released = false;
      waiter.resolve(() => {
        if (released) return;
        released = true;
        this.active -= 1;
        this.drain();
      });
    }
  }
}
// Mirrors claimWebsiteTasks. Unprocessed websites (no completed page) go first.
// Already-visited websites rotate by oldest update so a large site continues
// and is not starved. This is claim order, not a page or website cap.
const WEBSITE_CLAIM_ORDER = '(pages_completed = 0) DESC, updated_at ASC, is_social ASC, task_id ASC';

function compareWebsiteClaim(left, right) {
  const leftUnprocessed = Number(left.pages_completed || 0) === 0 ? 0 : 1;
  const rightUnprocessed = Number(right.pages_completed || 0) === 0 ? 0 : 1;
  if (leftUnprocessed !== rightUnprocessed) return leftUnprocessed - rightUnprocessed;
  const leftUpdated = new Date(left.updated_at || 0).getTime();
  const rightUpdated = new Date(right.updated_at || 0).getTime();
  if (leftUpdated !== rightUpdated) return leftUpdated - rightUpdated;
  const leftSocial = left.is_social ? 1 : 0;
  const rightSocial = right.is_social ? 1 : 0;
  if (leftSocial !== rightSocial) return leftSocial - rightSocial;
  return String(left.task_id || '').localeCompare(String(right.task_id || ''));
}

module.exports = { replenishWebsites, FairWebsiteSlots, WEBSITE_CLAIM_ORDER, compareWebsiteClaim };
