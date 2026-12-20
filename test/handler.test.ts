import type { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { makeHandler, type SideEffect } from "../src/handler.js";
import { appendLedgerEntry, countEntries, createDb, resetDb } from "../src/ledger.js";
import { makeNaiveHandler } from "../src/naive-handler.js";
import { invoke } from "../src/sqs-sim.js";
import { FIFO_QUEUE_ARN, makeRecord, QUEUE_ARN } from "../src/simulated-events.js";

// Simulated messages.
const event = (n: number) => ({ eventId: `evt-${n}`, account: "acct-1", amountCents: 100 * n });
const msg = (id: string, n: number, arn = QUEUE_ARN) => makeRecord(id, JSON.stringify(event(n)), arn);
const poison = (id: string, arn = QUEUE_ARN) => makeRecord(id, "{not json", arn);
const quiet = () => {};

let db: PGlite;
beforeAll(async () => {
  db = await createDb();
});
beforeEach(() => resetDb(db));
afterAll(() => db.close());

// The same checks run against both handlers. `it.fails` asserts that the naive
// handler fails them; if it ever passed, that test would turn red.
describe.each([
  { name: "fixed handler", make: makeHandler, check: it },
  { name: "naive handler", make: makeNaiveHandler, check: it.fails },
])("$name", ({ make, check }) => {
  check("applies a redelivered message once", async () => {
    const handler = make({ db, onFailure: quiet });
    const first = msg("m-1", 1);
    await invoke(handler, [first, msg("m-2", 2)]);
    await invoke(handler, [first]); // SQS delivers the same message again

    expect(await countEntries(db, "evt-1")).toBe(1);
  });

  check("applies an event the producer sent twice once", async () => {
    const handler = make({ db, onFailure: quiet });
    await invoke(handler, [msg("m-1", 1)]);
    await invoke(handler, [msg("m-1-resent", 1)]); // new messageId, same eventId

    expect(await countEntries(db, "evt-1")).toBe(1);
  });

  check("sends only the poison message back for retry", async () => {
    const handler = make({ db, onFailure: quiet });
    const retried = await invoke(handler, [msg("m-1", 1), poison("m-bad"), msg("m-3", 3)]);

    expect(retried).toEqual(["m-bad"]);
    expect(await countEntries(db)).toBe(2);
  });
});

describe("fixed handler", () => {
  it("returns the documented partial batch response shape", async () => {
    const handler = makeHandler({ db, onFailure: quiet });

    expect(await handler({ Records: [msg("m-1", 1), poison("m-bad"), msg("m-3", 3)] })).toEqual({
      batchItemFailures: [{ itemIdentifier: "m-bad" }],
    });
    expect(await handler({ Records: [msg("m-4", 4)] })).toEqual({ batchItemFailures: [] });
  });

  it("on a FIFO queue, stops at the first failure and returns it plus every later message", async () => {
    const handler = makeHandler({ db, onFailure: quiet });
    const records = [
      msg("f-1", 1, FIFO_QUEUE_ARN),
      poison("f-bad", FIFO_QUEUE_ARN),
      msg("f-3", 3, FIFO_QUEUE_ARN),
      msg("f-4", 4, FIFO_QUEUE_ARN),
    ];

    expect(await handler({ Records: records })).toEqual({
      batchItemFailures: [{ itemIdentifier: "f-bad" }, { itemIdentifier: "f-3" }, { itemIdentifier: "f-4" }],
    });
    expect(await countEntries(db)).toBe(1); // f-3 and f-4 were not applied
  });

  it("rolls back the key with a failed side effect, so the retry applies it once", async () => {
    let calls = 0;
    const crashAfterWrite: SideEffect = async (tx, ev) => {
      await appendLedgerEntry(tx, ev);
      if (++calls === 1) throw new Error("simulated crash after the write");
    };
    const handler = makeHandler({ db, sideEffect: crashAfterWrite, onFailure: quiet });
    const record = msg("m-1", 1);

    expect(await invoke(handler, [record])).toEqual(["m-1"]);
    expect(await countEntries(db, "evt-1")).toBe(0);
    const keys = await db.query("SELECT 1 FROM processed_messages WHERE idempotency_key = 'evt-1'");
    expect(keys.rows).toHaveLength(0);

    expect(await invoke(handler, [record])).toEqual([]);
    expect(await countEntries(db, "evt-1")).toBe(1);
  });
});
