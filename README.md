# sqs-partial-batch-idempotent-consumer

A TypeScript Lambda handler for SQS that reports only failed messages in [`batchItemFailures`](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-errorhandling.html) (stopping at the first failure on FIFO queues) and applies each event once, using a Postgres key written in the same transaction as the side effect. Postgres runs in-process via [PGlite](https://pglite.dev/): no AWS, Docker or network needed.

## Run it

Needs Node 20.19+, 22.12+ or 24+.

```sh
npm install && npm test
npm run replay
```

`npm run replay` results table (simulated input, seed 42):

```
messages                      naive  fixed
received, incl. retries          40     27
side effects applied             25     20
duplicates applied                8      0
sent back for retry              15      2
moved to DLQ                      5      1
valid events never applied        3      0
```

The naive handler throws on the poison message, so Lambda retries the whole batch: earlier messages are applied on every retry, later ones reach the DLQ unapplied, and redeliveries and producer resends are applied again.

## Why the key is written in the same transaction

`src/handler.ts` inserts the event's key into `processed_messages` and writes the ledger row in one transaction. Key first, then a crash: the retry skips an event that never happened. Write first, then a crash: the retry applies it twice. In one transaction both are saved or neither is. A test injects a crash after the write.

The loop is hand-written to show the mechanics. [Powertools](https://docs.aws.amazon.com/powertools/typescript/latest/features/batch/) `BatchProcessor` (standard queues) and `SqsFifoPartialProcessorAsync` (FIFO) do the same; you would keep only the Postgres guard.

## Not covered

- maxReceiveCount and the DLQ are simulated infra config; the visibility timeout is not modelled. The replay is standard-queue only; FIFO is unit-tested.
- Nothing was run against real AWS.
- PGlite has one connection, so racing consumers are not exercised.
- Side effects outside this database need an outbox.
- Processed keys never expire.
