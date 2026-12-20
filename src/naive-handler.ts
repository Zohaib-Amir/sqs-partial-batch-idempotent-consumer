// The straightforward version, kept for comparison. It has two problems:
// - it throws on a bad message, so Lambda sends the whole batch back, including
//   messages it already applied;
// - it has no idempotency key, so every redelivery is applied again.
import type { PGlite } from "@electric-sql/pglite";
import type { SQSEvent } from "aws-lambda";
import { appendLedgerEntry, parseEvent } from "./ledger.js";

export function makeNaiveHandler({ db }: { db: PGlite }) {
  return async function handler(event: SQSEvent): Promise<void> {
    for (const record of event.Records) {
      await appendLedgerEntry(db, parseEvent(record));
    }
  };
}
