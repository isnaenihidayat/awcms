import { readFileSync } from "node:fs";

import { describe, expect, test } from "bun:test";

import { resolveCrmFollowUpRetentionCutoff } from "../src/modules/crm-follow-up/application/crm-follow-up-retention-purge";
import {
  CRM_FOLLOW_UP_DEFAULT_RETENTION_DAYS,
  CRM_FOLLOW_UP_RETENTION_MAX_DAYS,
  CRM_FOLLOW_UP_RETENTION_MIN_DAYS,
  clampCrmFollowUpRetentionDays
} from "../src/modules/crm-follow-up/domain/crm-follow-up-lifecycle";

describe("closed-task retention window (Issue #1485, K19.8)", () => {
  test("the owner's twelve months is the default AND the floor", () => {
    expect(CRM_FOLLOW_UP_DEFAULT_RETENTION_DAYS).toBe(365);
    expect(CRM_FOLLOW_UP_RETENTION_MIN_DAYS).toBe(365);
  });

  test("the window never goes below the database floor or above the maximum", () => {
    expect(clampCrmFollowUpRetentionDays(30)).toBe(365);
    expect(clampCrmFollowUpRetentionDays(-5)).toBe(365);
    expect(clampCrmFollowUpRetentionDays(Number.NaN)).toBe(365);
    expect(clampCrmFollowUpRetentionDays(730.9)).toBe(730);
    expect(clampCrmFollowUpRetentionDays(100_000)).toBe(
      CRM_FOLLOW_UP_RETENTION_MAX_DAYS
    );
  });

  test("the cutoff is a whole number of days before now, clamped", () => {
    const now = new Date("2027-12-01T00:00:00Z");

    expect(resolveCrmFollowUpRetentionCutoff(now, 1).toISOString()).toBe(
      "2026-12-01T00:00:00.000Z"
    );
  });

  test("the application floor equals the database floor in sql/466 (they must move together)", () => {
    const sql = readFileSync(
      "sql/466_awcms_crm_follow_up_retention.sql",
      "utf8"
    );
    const windows = sql.match(/interval '(\d+) days'/g) ?? [];

    expect(windows.length).toBeGreaterThanOrEqual(6);

    for (const window of windows) {
      expect(window).toBe(
        `interval '${CRM_FOLLOW_UP_RETENTION_MIN_DAYS} days'`
      );
    }
  });
});
