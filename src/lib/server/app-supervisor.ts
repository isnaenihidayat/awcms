/**
 * The in-image process supervisor (Issue #1502, ADR-0172 Decision 1, Option A).
 *
 * LOADED ONLY when `APP_PROCESS_COUNT` is above 1 (`standalone-entry.ts`
 * imports it dynamically). At the default count of 1 this module is never
 * evaluated, so the one-process boot keeps today's module graph.
 *
 * ## What the primary is
 *
 * It forks N workers that each run the entry file's normal serving path on the
 * shared port (`node:cluster`, part of the Bun runtime; no dependency). The
 * primary itself serves nothing, opens no database pool and starts no job
 * (ADR-0172 Decision 5): it forks, restarts, and forwards signals. It does NOT
 * import the Astro server entry.
 *
 * ## Fail-closed choices ADR-0172 does not spell out (recorded in the module README / PR)
 *
 * - A worker that dies is restarted, but under a BUDGET: more than
 *   `RESTART_BUDGET` deaths inside `RESTART_WINDOW_MS` and the primary stops
 *   forking, terminates the remaining workers and exits non-zero, so the
 *   container healthcheck and the orchestrator notice. A crash loop is never
 *   absorbed silently. The full drain/back-off policy is the separate
 *   "graceful shutdown" gate issue; this is the floor that stops a loop.
 * - `SIGTERM`/`SIGINT` on the primary stops restarts and asks every worker to
 *   exit; the primary exits 0 once none is left, or 1 after a hard timeout.
 *   Draining in-flight requests inside a worker is NOT added here (gate issue).
 */
import cluster from "node:cluster";

import {
  APP_WORKER_ID_ENV,
  SUPERVISOR_MESSAGE_TYPE,
  type SupervisorSnapshot,
  type WorkerSlotState
} from "./supervisor-status";

export const RESTART_BUDGET = 5;
export const RESTART_WINDOW_MS = 60_000;
export const SHUTDOWN_TIMEOUT_MS = 30_000;

export type SupervisorOptions = {
  count: number;
  /** Worker entry. Default: the process's own entry file (`process.argv[1]`). */
  exec?: string;
  log?: (
    level: "info" | "warning" | "error",
    event: string,
    fields: Record<string, unknown>
  ) => void;
  now?: () => number;
  exit?: (code: number) => void;
};

export function isPrimaryProcess(): boolean {
  return cluster.isPrimary;
}

/**
 * Pure bookkeeping so the budget is testable without forking: true when this
 * death exhausts the budget. Mutates `deaths` (timestamps, ms).
 */
export function recordWorkerDeath(
  deaths: number[],
  at: number,
  budget: number = RESTART_BUDGET,
  windowMs: number = RESTART_WINDOW_MS
): boolean {
  deaths.push(at);

  while (deaths.length > 0 && deaths[0]! <= at - windowMs) {
    deaths.shift();
  }

  return deaths.length > budget;
}

export function runSupervisor(options: SupervisorOptions): void {
  const {
    count,
    exec,
    log: rawLog = () => {},
    now = Date.now,
    exit = (code: number) => process.exit(code)
  } = options;

  if (!cluster.isPrimary) {
    throw new Error("runSupervisor must be called from the primary process");
  }

  if (!Number.isInteger(count) || count < 2) {
    throw new Error(
      `runSupervisor needs a count of at least 2, got ${String(count)}`
    );
  }

  if (exec) {
    cluster.setupPrimary({ exec });
  }

  // Issue #1506: every primary line says it is the primary, so a log reader can
  // tell it from a worker's (whose lines carry `processRole: "worker"` and `workerId`).
  const log: typeof rawLog = (level, event, fields) =>
    rawLog(level, event, { processRole: "primary", ...fields });

  const deaths: number[] = [];
  let stopping = false;

  // Issue #1506: a stable slot number (1..count) per worker, reused by the
  // replacement after a restart. It is the worker's label in logs and metric
  // series (`APP_WORKER_ID`) and the key of the status the primary broadcasts.
  const slotOfWorker = new Map<number, number>();
  const slotState = new Map<number, WorkerSlotState>();

  const snapshot = (): SupervisorSnapshot => ({
    count,
    workers: [...slotState].map(([workerId, state]) => ({ workerId, state }))
  });

  /** Tell every connected worker what the primary sees. A closed channel is not an error here. */
  const broadcast = () => {
    const message = { type: SUPERVISOR_MESSAGE_TYPE, snapshot: snapshot() };

    for (const live of Object.values(cluster.workers ?? {})) {
      try {
        if (live?.isConnected()) live.send(message);
      } catch {
        // the worker is on its way out; the next exit event re-broadcasts
      }
    }
  };

  const setState = (slot: number, state: WorkerSlotState) => {
    slotState.set(slot, state);
    broadcast();
  };

  const firstFreeSlot = (): number => {
    const taken = new Set(slotOfWorker.values());

    for (let i = 1; ; i += 1) {
      if (!taken.has(i)) return i;
    }
  };

  const forkOne = (slot: number) => {
    const worker = cluster.fork({ [APP_WORKER_ID_ENV]: String(slot) });

    slotOfWorker.set(worker.id, slot);
    slotState.set(slot, "starting");
    log("info", "server.worker_started", { workerId: slot });
  };

  cluster.on("listening", (worker) => {
    const slot = slotOfWorker.get(worker.id);

    if (slot !== undefined) setState(slot, "up");
  });

  cluster.on("exit", (worker, code, signal) => {
    const slot = slotOfWorker.get(worker.id);

    slotOfWorker.delete(worker.id);
    log(stopping ? "info" : "warning", "server.worker_exited", {
      workerId: slot ?? worker.id,
      code,
      signal
    });

    if (slot !== undefined) setState(slot, "restarting");

    if (stopping) {
      if (Object.keys(cluster.workers ?? {}).length === 0) {
        exit(0);
      }

      return;
    }

    if (recordWorkerDeath(deaths, now())) {
      log("error", "server.worker_restart_budget_spent", {
        budget: RESTART_BUDGET,
        windowMs: RESTART_WINDOW_MS
      });
      stopping = true;

      for (const live of Object.values(cluster.workers ?? {})) {
        live?.kill("SIGTERM");
      }

      // Non-zero on purpose: a spent budget is a failure the orchestrator must see.
      exit(1);

      return;
    }

    forkOne(slot ?? firstFreeSlot());
    broadcast();
  });

  const stop = (signal: NodeJS.Signals) => {
    if (stopping) return;

    stopping = true;
    log("info", "server.supervisor_stopping", { signal });

    const live = Object.values(cluster.workers ?? {});

    if (live.length === 0) {
      exit(0);

      return;
    }

    for (const worker of live) {
      worker?.kill("SIGTERM");
    }

    setTimeout(() => {
      log("error", "server.supervisor_shutdown_timeout", {
        timeoutMs: SHUTDOWN_TIMEOUT_MS
      });
      exit(1);
    }, SHUTDOWN_TIMEOUT_MS).unref();
  };

  process.on("SIGTERM", () => stop("SIGTERM"));
  process.on("SIGINT", () => stop("SIGINT"));

  for (let i = 1; i <= count; i += 1) {
    forkOne(i);
  }

  log("info", "server.supervisor_started", { count });
}
