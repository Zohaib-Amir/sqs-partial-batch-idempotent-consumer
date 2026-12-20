// Simulated input. Nothing here was captured from AWS: message IDs, accounts and
// amounts come from a seeded random generator, so the same seed always gives the
// same records. 123456789012 is the placeholder account ID used in AWS docs.
import { createHash } from "node:crypto";
import type { SQSRecord } from "aws-lambda";

export const QUEUE_ARN = "arn:aws:sqs:us-east-1:123456789012:simulated-ledger-events";
export const FIFO_QUEUE_ARN = `${QUEUE_ARN}.fifo`;

export function makeRecord(messageId: string, body: string, queueArn = QUEUE_ARN): SQSRecord {
  return {
    messageId,
    receiptHandle: `simulated-${messageId}`,
    body,
    attributes: {
      ApproximateReceiveCount: "1",
      SentTimestamp: "1767225600000",
      SenderId: "SIMULATED",
      ApproximateFirstReceiveTimestamp: "1767225600000",
      ...(queueArn.endsWith(".fifo") ? { MessageGroupId: "group-1" } : {}),
    },
    messageAttributes: {},
    md5OfBody: createHash("md5").update(body).digest("hex"),
    eventSource: "aws:sqs",
    eventSourceARN: queueArn,
    awsRegion: "us-east-1",
  };
}

export interface SimulatedBatch {
  records: SQSRecord[];
  events: number; // distinct valid events
  redeliveries: number; // same message delivered again (same messageId)
  resends: number; // same event sent again by the producer (new messageId)
  poison: number; // messages that can never be parsed
}

export function simulatedBatch(seed: number): SimulatedBatch {
  const rand = mulberry32(seed);
  const pick = <T>(items: T[]): T => items[Math.floor(rand() * items.length)];
  const uuid = () =>
    Array.from({ length: 32 }, () => Math.floor(rand() * 16).toString(16))
      .join("")
      .replace(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/, "$1-$2-$3-$4-$5");

  const originals = Array.from({ length: 20 }, (_, i) => {
    const body = JSON.stringify({
      eventId: `evt-${String(i + 1).padStart(3, "0")}`,
      account: `acct-${1 + Math.floor(rand() * 4)}`,
      amountCents: 100 + Math.floor(rand() * 4900),
    });
    return makeRecord(uuid(), body);
  });
  const redeliveries = [pick(originals), pick(originals)];
  const resends = [pick(originals), pick(originals)].map((r) => makeRecord(uuid(), r.body));
  const poison = makeRecord(uuid(), '{"eventId":"evt-bad","account":"acct-1","amountCents":"12.50"}');

  const records = shuffle([...originals, ...redeliveries, ...resends], rand);
  records.splice(2 + Math.floor(rand() * 6), 0, poison); // somewhere inside the first batch of 10
  return { records, events: originals.length, redeliveries: 2, resends: 2, poison: 1 };
}

function shuffle<T>(items: T[], rand: () => number): T[] {
  for (let i = items.length - 1; i > 0; i--) {
    const j = Math.floor(rand() * (i + 1));
    [items[i], items[j]] = [items[j], items[i]];
  }
  return items;
}

// Small seeded PRNG (mulberry32), enough for reproducible test data.
function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
