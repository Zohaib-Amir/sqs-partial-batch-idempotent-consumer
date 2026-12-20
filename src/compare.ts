// Runs the same simulated batch through both handlers and counts what happened.
import type { PGlite } from "@electric-sql/pglite";
import { makeHandler } from "./handler.js";
import { resetDb } from "./ledger.js";
import { makeNaiveHandler } from "./naive-handler.js";
import { drain, type AnyHandler, type DrainOptions } from "./sqs-sim.js";
import { simulatedBatch, type SimulatedBatch } from "./simulated-events.js";

export const QUEUE_SETTINGS: DrainOptions = { batchSize: 10, maxReceiveCount: 3 };

export interface Outcome {
  received: number;
  applied: number;
  duplicatesApplied: number;
  sentBack: number;
  deadLettered: number;
  eventsNeverApplied: number;
}

export interface Comparison {
  seed: number;
  input: SimulatedBatch;
  naive: Outcome;
  fixed: Outcome;
}

export async function compare(seed: number, db: PGlite): Promise<Comparison> {
  const input = simulatedBatch(seed);

  const run = async (handler: AnyHandler): Promise<Outcome> => {
    const stats = await drain(handler, input.records, QUEUE_SETTINGS);
    const { rows } = await db.query<{ applied: number; distinct: number }>(
      "SELECT count(*)::int AS applied, count(DISTINCT event_id)::int AS distinct FROM ledger_entries",
    );
    const { applied, distinct } = rows[0];
    await resetDb(db);
    return {
      received: stats.received,
      applied,
      duplicatesApplied: applied - distinct,
      sentBack: stats.sentBack,
      deadLettered: stats.deadLettered.length,
      eventsNeverApplied: input.events - distinct,
    };
  };

  await resetDb(db);
  const naive = await run(makeNaiveHandler({ db }));
  const fixed = await run(makeHandler({ db, onFailure: () => {} }));
  return { seed, input, naive, fixed };
}

export function formatReport({ seed, input, naive, fixed }: Comparison): string {
  const rows: [string, keyof Outcome][] = [
    ["received, incl. retries", "received"],
    ["side effects applied", "applied"],
    ["duplicates applied", "duplicatesApplied"],
    ["sent back for retry", "sentBack"],
    ["moved to DLQ", "deadLettered"],
    ["valid events never applied", "eventsNeverApplied"],
  ];
  const line = (label: string, a: string | number, b: string | number) =>
    `${label.padEnd(28)}${String(a).padStart(7)}${String(b).padStart(7)}`;
  const { batchSize, maxReceiveCount } = QUEUE_SETTINGS;

  return [
    `SIMULATED INPUT (seed ${seed}): ${input.records.length} SQS records = ${input.events} events` +
      ` + ${input.redeliveries} redeliveries + ${input.resends} producer resends + ${input.poison} poison message`,
    `Simulated standard queue: batch size ${batchSize}, maxReceiveCount ${maxReceiveCount}`,
    "",
    line("messages", "naive", "fixed"),
    ...rows.map(([label, key]) => line(label, naive[key], fixed[key])),
  ].join("\n");
}
