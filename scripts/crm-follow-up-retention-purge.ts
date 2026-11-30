/**
 * crm-follow-up-retention-purge.ts — `bun run crm-follow-up:retention:purge`.
 *
 * Issue #1485 (ADR-0159 open question O4, owner decision K19.8: closed tasks and
 * settled notifications are deleted after 12 months). Internal worker entrypoint
 * — not exposed over HTTP, run on a schedule. Drives
 * `src/modules/crm-follow-up/application/crm-follow-up-retention-purge.ts` per
 * tenant in bounded passes until a pass deletes nothing or
 * `MAX_PASSES_PER_TENANT` is hit. Like `social-publishing:retention:purge` it
 * does NOT go through `runJob`, so it has no advisory lock — schedule it from ONE
 * cron entry.
 *
 * Runs regardless of the follow-up switches: a deployment that switched the
 * module off still holds rows from when it was on. It removes only whole CLOSED
 * tasks (with their actions and notifications) that have been closed for the
 * whole window (default and minimum 365 days: `sql/466` refuses the worker
 * anything younger). It never removes an open or escalated task, a stop signal,
 * a rule or a revision.
 */
import { getWorkerDatabaseClient } from "../src/lib/database/client";
import { logScriptFailure } from "../src/lib/logging/error-log";
import { purgeCrmFollowUp } from "../src/modules/crm-follow-up/application/crm-follow-up-retention-purge";
import { legalHoldGuardPortAdapter } from "../src/modules/data-lifecycle/application/legal-hold-guard-port-adapter";

const MAX_PASSES_PER_TENANT = 50;

type TenantRow = { id: string };

async function main() {
  const sql = getWorkerDatabaseClient();
  const correlationId = crypto.randomUUID();

  try {
    // EVERY tenant, not only active ones: a suspended tenant's history ages too.
    const tenants = (await sql`SELECT id FROM awcms_tenants`) as TenantRow[];

    let totalTasks = 0;
    let totalActions = 0;
    let totalNotifications = 0;
    let heldTenants = 0;
    let failedTenants = 0;

    for (const tenant of tenants) {
      try {
        for (let pass = 0; pass < MAX_PASSES_PER_TENANT; pass += 1) {
          const result = await purgeCrmFollowUp(
            sql,
            tenant.id,
            legalHoldGuardPortAdapter,
            { correlationId }
          );

          totalTasks += result.purgedTasks;
          totalActions += result.purgedActions;
          totalNotifications += result.purgedNotifications;

          if (result.held) {
            heldTenants += 1;
            break;
          }

          if (
            result.purgedTasks +
              result.purgedActions +
              result.purgedNotifications ===
            0
          ) {
            break;
          }
        }
      } catch (error) {
        failedTenants += 1;
        logScriptFailure(
          "crm-follow-up:retention:purge tenant pass FAILED",
          error
        );
      }
    }

    console.log(
      `crm-follow-up:retention:purge complete — correlationId=${correlationId} ` +
        `tenants=${tenants.length} tasks=${totalTasks} ` +
        `actions=${totalActions} notifications=${totalNotifications} ` +
        `heldTenants=${heldTenants} failedTenants=${failedTenants}`
    );
  } catch (error) {
    logScriptFailure("crm-follow-up:retention:purge FAILED", error);
  } finally {
    await sql.close({ timeout: 1 });
  }
}

if (import.meta.main) {
  await main();
}
