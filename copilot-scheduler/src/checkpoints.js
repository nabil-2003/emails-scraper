'use strict';

const { STAGES } = require('./constants');

function createCheckpointManager({ repository }) {
  async function getCursor(copilotId, checkpointKey) {
    const checkpoint = await repository.getCheckpoint(copilotId, checkpointKey);
    return checkpoint ? checkpoint.cursor : null;
  }

  async function setCursor(copilotId, checkpointKey, cursor, now) {
    return repository.setCheckpoint(copilotId, checkpointKey, cursor, { now });
  }

  async function updateStageCheckpoint(copilotId, stage, patch, now, extraStagePatch = {}) {
    const current = await repository.getStage(copilotId, stage);
    if (!current) return null;
    const checkpoint = { ...(current.checkpoint || {}), ...(patch || {}) };
    for (const [key, value] of Object.entries(checkpoint)) {
      if (value === undefined) delete checkpoint[key];
    }
    const updated = await repository.updateStage(copilotId, stage, {
      ...extraStagePatch,
      checkpoint
    }, { now });
    await setCursor(copilotId, `stage:${stage}`, checkpoint, now);
    return updated;
  }

  async function savePipelineCursor(copilotId, patch, now) {
    const current = (await getCursor(copilotId, 'pipeline')) || {};
    const cursor = { ...current, ...(patch || {}), updatedAt: now };
    await setCursor(copilotId, 'pipeline', cursor, now);
    return cursor;
  }

  async function listCheckpoints(copilotId) {
    return repository.getCheckpoints(copilotId);
  }

  function stageOrder() {
    return [...STAGES];
  }

  return {
    getCursor,
    setCursor,
    updateStageCheckpoint,
    savePipelineCursor,
    listCheckpoints,
    stageOrder
  };
}

module.exports = { createCheckpointManager };
