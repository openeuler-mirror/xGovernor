// Read turn traces from the same event list used by live and imported records.
(function (root) {
  "use strict";

  const replay = root.Replay || require("./replay.js");

  function readTurnTraces(record, { node_id, round, attempt, through_seq = Infinity }) {
    const bindings = new Map();
    const availability = new Map();
    const steps = new Map();
    for (const event of record?.events ?? []) {
      if (event.sequence > through_seq || event.type !== "extension") continue;
      const { namespace, name, version, data } = event.payload ?? {};
      if (version !== "1" || typeof data?.job_id !== "string") continue;
      const { job_id } = data;
      if (replay.display(namespace) && name === "turn_binding" &&
          data.node_id === node_id && (round === undefined || data.round === round) &&
          (attempt === undefined || data.attempt === attempt)) {
        if (!bindings.has(job_id)) bindings.set(job_id, { job_id, attempt: data.attempt });
      } else if (namespace === "agent" && name === "turn_trace") {
        availability.set(job_id, data.availability);
      } else if (namespace === "agent" && name === "turn_step") {
        if (!steps.has(job_id)) steps.set(job_id, new Map());
        const { job_id: _, ...step } = data;
        steps.get(job_id).set(step.seq, step);
      }
    }
    return Array.from(bindings.values(), (binding) => ({
      ...binding,
      availability: availability.get(binding.job_id) ?? "unavailable",
      steps: Array.from(steps.get(binding.job_id)?.values() ?? []).sort((a, b) => a.seq - b.seq),
    }));
  }

  const api = { readTurnTraces };
  if (typeof module === "object" && module.exports) module.exports = api;
  else root.XGTurnTraces = api;
})(globalThis);
