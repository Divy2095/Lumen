import { inventoryTempFiles } from "../shared/storage/temp-inventory.js";

const usage = "Usage: npm run storage:temp:list -- [--limit <1-1000>]";
const args = process.argv.slice(2);
if (args.length === 1 && args[0] === "--help") {
  process.stdout.write(`${usage}\n`);
} else if (
  args.length !== 0 &&
  (args.length !== 2 || args[0] !== "--limit" || !/^\d{1,4}$/.test(args[1] ?? "") ||
    Number(args[1]) < 1 || Number(args[1]) > 1_000)
) {
  process.stderr.write(`${usage}\n`);
  process.exitCode = 1;
} else {
  try {
    const report = await inventoryTempFiles(args.length ? Number(args[1]) : undefined);
    process.stdout.write(`${JSON.stringify(report)}\n`);
  } catch {
    process.stderr.write("Unable to inspect the configured temporary directory safely.\n");
    process.exitCode = 1;
  }
}
