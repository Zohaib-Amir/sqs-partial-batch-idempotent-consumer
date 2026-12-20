// Lambda handler for an SQS event source mapping that has ReportBatchItemFailures
// in its FunctionResponseTypes. Two rules make it safe to retry:
//
// 1. Partial batch response. A bad message is reported in batchItemFailures
//    instead of thrown, so Lambda deletes the messages that succeeded and only
//    the failed ones become visible again. Throwing would send back the whole batch.
//
// 2. Idempotency key in the same transaction as the side effect. SQS delivers at
//    least once, so the same event can arrive again. Each message claims its key
//    in processed_messages inside the transaction that applies it. Both commit
//    together or neither does.
import type { PGlite, Transaction } from "@electric-sql/pglite";
import type { SQSBatchItemFailure, SQSBatchResponse, SQSEvent, SQSRecord } from "aws-lambda";
import { appendLedgerEntry, parseEvent, type LedgerEvent } from "./ledger.js";

export type SideEffect = (tx: Transaction, event: LedgerEvent) => Promise<void>;

export interface HandlerOptions {
  db: PGlite;
  sideEffect?: SideEffect; // swappable so a test can fail it after it writes
  onFailure?: (record: SQSRecord, err: unknown) => void;
}

export function makeHandler({
  db,
  sideEffect = appendLedgerEntry,
  onFailure = logFailure,
}: HandlerOptions) {
  return async function handler(event: SQSEvent): Promise<SQSBatchResponse> {
    const records = event.Records;
    const batchItemFailures: SQSBatchItemFailure[] = [];

    for (let i = 0; i < records.length; i++) {
      const record = records[i];
      try {
        await processOnce(db, record, sideEffect);
      } catch (err) {
        onFailure(record, err);
        if (isFifo(record)) {
          // FIFO: stop at the first failure and return it plus every message after
          // it, so nothing later in a message group is applied ahead of it.
          return { batchItemFailures: records.slice(i).map(toFailure) };
        }
        // Standard queue: report this one and keep going with the rest.
        batchItemFailures.push(toFailure(record));
      }
    }
    return { batchItemFailures };
  };
}

/** Applies one message. Returns false if its key was already processed. */
async function processOnce(
  db: PGlite,
  record: SQSRecord,
  sideEffect: SideEffect,
): Promise<boolean> {
  const event = parseEvent(record); // a poison message throws here, before any write

  return db.transaction(async (tx) => {
    // The key is the producer's eventId, not the SQS messageId: a redelivery keeps
    // the messageId, but a producer that resends gets a new one.
    const claimed = await tx.query(
      `INSERT INTO processed_messages (idempotency_key, message_id)
       VALUES ($1, $2)
       ON CONFLICT (idempotency_key) DO NOTHING
       RETURNING idempotency_key`,
      [event.eventId, record.messageId],
    );
    if (claimed.rows.length === 0) return false; // an earlier delivery committed it

    // If this throws, the INSERT above rolls back too, so the retry starts clean.
    await sideEffect(tx, event);
    return true;
  });
}

function isFifo(record: SQSRecord): boolean {
  return record.eventSourceARN.endsWith(".fifo"); // FIFO queue names must end in .fifo
}

function toFailure(record: SQSRecord): SQSBatchItemFailure {
  return { itemIdentifier: record.messageId };
}

function logFailure(record: SQSRecord, err: unknown): void {
  console.error(JSON.stringify({ level: "error", messageId: record.messageId, error: String(err) }));
}
