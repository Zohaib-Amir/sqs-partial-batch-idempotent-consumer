import type { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { compare, formatReport } from "../src/compare.js";
import { createDb } from "../src/ledger.js";

let db: PGlite;
beforeAll(async () => {
  db = await createDb();
});
afterAll(() => db.close());

describe("replay on simulated input", () => {
  it("prints the same report for the same seed", async () => {
    const first = formatReport(await compare(42, db));
    const second = formatReport(await compare(42, db));

    expect(first).toBe(second);
    expect(first).toMatch(/^SIMULATED INPUT/);
  });

  it("fixed handler applies every valid event once and dead-letters only the poison message", async () => {
    for (const seed of [1, 42, 2026]) {
      const { input, naive, fixed } = await compare(seed, db);

      expect(fixed).toMatchObject({
        applied: input.events,
        duplicatesApplied: 0,
        deadLettered: input.poison,
        eventsNeverApplied: 0,
      });
      expect(naive.duplicatesApplied).toBeGreaterThan(0);
    }
  });
});
