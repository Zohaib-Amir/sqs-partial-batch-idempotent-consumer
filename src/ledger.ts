// The example domain: each message credits an amount to an account by appending
// a ledger row. Appending twice for the same event is the bug we want to catch,
// so ledger_entries deliberately has no unique constraint of its own.
import { PGlite, type Transaction } from "@electric-sql/pglite";
import type { SQSRecord } from "aws-lambda";

export interface LedgerEvent {
  eventId: string; // set by the producer; the same event sent twice keeps it
  account: string;
  amountCents: number;
}

export type Db = PGlite | Transaction;

export async function createDb(): Promise<PGlite> {
  const db = new PGlite(); // in-memory Postgres, no server or network
  await db.exec(`
    CREATE TABLE processed_messages (
      idempotency_key text PRIMARY KEY,
      message_id      text NOT NULL,
      processed_at    timestamptz NOT NULL DEFAULT now()
    );
    CREATE TABLE ledger_entries (
      id           serial PRIMARY KEY,
      event_id     text NOT NULL,
      account      text NOT NULL,
      amount_cents integer NOT NULL
    );
  `);
  return db;
}

// Starting PGlite is the slow part, so tests and the replay reuse one instance.
export async function resetDb(db: PGlite): Promise<void> {
  await db.exec("TRUNCATE processed_messages, ledger_entries RESTART IDENTITY");
}

// Throws on anything malformed. A message that always throws here is a poison message.
export function parseEvent(record: SQSRecord): LedgerEvent {
  const body: unknown = JSON.parse(record.body);
  const { eventId, account, amountCents } = (body ?? {}) as Partial<LedgerEvent>;
  if (typeof eventId !== "string" || eventId === "") throw new Error("missing eventId");
  if (typeof account !== "string" || account === "") throw new Error("missing account");
  if (!Number.isInteger(amountCents)) throw new Error("amountCents must be an integer");
  return { eventId, account, amountCents: amountCents as number };
}

export async function appendLedgerEntry(db: Db, event: LedgerEvent): Promise<void> {
  await db.query(
    "INSERT INTO ledger_entries (event_id, account, amount_cents) VALUES ($1, $2, $3)",
    [event.eventId, event.account, event.amountCents],
  );
}

export async function countEntries(db: Db, eventId?: string): Promise<number> {
  const { rows } = await db.query<{ n: number }>(
    "SELECT count(*)::int AS n FROM ledger_entries WHERE $1::text IS NULL OR event_id = $1",
    [eventId ?? null],
  );
  return rows[0].n;
}
