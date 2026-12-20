// A small stand-in for Lambda's SQS poller, so both handlers can be run without
// AWS. It models only the rules this demo depends on:
// - if the handler throws, every message in the batch goes back to the queue;
// - otherwise only the IDs in batchItemFailures go back, unless one of them is
//   empty or not in the batch, which fails the whole batch;
// - a message that has been received maxReceiveCount times moves to the DLQ.
// It models a standard queue only: failed messages rejoin at the back.
import type { SQSBatchResponse, SQSEvent, SQSRecord } from "aws-lambda";

export type AnyHandler = (event: SQSEvent) => Promise<SQSBatchResponse | void>;

/** Calls the handler once and returns the message IDs that stay on the queue. */
export async function invoke(handler: AnyHandler, records: SQSRecord[]): Promise<string[]> {
  const all = records.map((r) => r.messageId);
  let response: SQSBatchResponse | void;
  try {
    response = await handler({ Records: records });
  } catch {
    return all;
  }
  const failed = (response?.batchItemFailures ?? []).map((f) => f.itemIdentifier);
  if (failed.some((id) => !id || !all.includes(id))) return all;
  return failed;
}

export interface DrainOptions {
  batchSize: number;
  maxReceiveCount: number;
}

export interface DrainStats {
  received: number; // deliveries, counting retries
  sentBack: number; // times a message was made visible again for another try
  deadLettered: SQSRecord[];
}

/** Feeds records to the handler in batches until the queue is empty. */
export async function drain(
  handler: AnyHandler,
  records: SQSRecord[],
  { batchSize, maxReceiveCount }: DrainOptions,
): Promise<DrainStats> {
  const queue = records.map((record) => ({ record, receives: 0 }));
  const stats: DrainStats = { received: 0, sentBack: 0, deadLettered: [] };

  while (queue.length > 0) {
    const batch = queue.splice(0, batchSize);
    for (const m of batch) m.receives++;
    stats.received += batch.length;

    const delivered = batch.map(({ record, receives }) => ({
      ...record,
      attributes: { ...record.attributes, ApproximateReceiveCount: String(receives) },
    }));
    const failed = new Set(await invoke(handler, delivered));

    for (const m of batch) {
      if (!failed.has(m.record.messageId)) continue; // deleted from the queue
      if (m.receives >= maxReceiveCount) {
        stats.deadLettered.push(m.record);
      } else {
        stats.sentBack++;
        queue.push(m);
      }
    }
  }
  return stats;
}
