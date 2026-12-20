// npm run replay [-- --seed 7]
import { parseArgs } from "node:util";
import { compare, formatReport } from "./compare.js";
import { createDb } from "./ledger.js";

const { values } = parseArgs({ options: { seed: { type: "string", default: "42" } } });
const seed = Number(values.seed);
if (!Number.isInteger(seed)) throw new Error(`--seed must be an integer, got ${values.seed}`);

const db = await createDb();
console.log(formatReport(await compare(seed, db)));
await db.close();
