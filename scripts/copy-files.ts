// node scripts/copy-files.ts <from-dir> <to-dir> [extension]
// Copies the files of one folder (not sub-folders) into another, e.g. SQL next to the built code.
import { copyFileSync, mkdirSync, readdirSync } from "node:fs";
import { join } from "node:path";

const [from, to, extension = ".sql"] = process.argv.slice(2);
if (!from || !to) {
  console.error("usage: node scripts/copy-files.ts <from-dir> <to-dir> [extension]");
  process.exit(2);
}
mkdirSync(to, { recursive: true });
const files = readdirSync(from).filter((file) => file.endsWith(extension));
for (const file of files) copyFileSync(join(from, file), join(to, file));
console.log(`copied ${files.length} ${extension} files to ${to}`);
