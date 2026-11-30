/**
 * Test fixture worker (Issues #1502, #1506): answers with its cluster worker id
 * and counts requests; `/health` returns the REAL `describeProcessHealth()` the
 * health endpoint uses; `/log` writes a line through the REAL structured logger.
 */
import cluster from "node:cluster";
import http from "node:http";

import { log } from "../../../src/lib/logging/logger";
import {
  describeProcessHealth,
  installSupervisorStatusListener
} from "../../../src/lib/server/supervisor-status";

let served = 0;
const listenDelayMs = Number(process.env.FIXTURE_LISTEN_DELAY_MS ?? "0");

installSupervisorStatusListener();

const server = http.createServer((req, res) => {
  served += 1;
  res.setHeader("Connection", "close");

  if (req.url === "/health") {
    res.end(JSON.stringify(describeProcessHealth()));

    return;
  }

  if (req.url === "/log") {
    log("info", "fixture.hello", { tenantId: "must-not-matter" });
    res.end("{}");

    return;
  }

  res.end(
    JSON.stringify({ worker: cluster.worker?.id, pid: process.pid, served })
  );
});

// A delayed listen widens the window in which a restarted worker is "starting",
// so a test can observe the degraded health deterministically.
setTimeout(
  () => server.listen(Number(process.env.FIXTURE_PORT)),
  listenDelayMs
);
