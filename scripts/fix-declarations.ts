// node scripts/fix-declarations.ts <dist-dir>
// TypeScript rewrites relative ".ts" imports to ".js" in the JavaScript it emits, but not in .d.ts files.
// This does the same for the declarations, so packages work for TypeScript users who install them.
import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";

const dir = process.argv[2];
if (!dir) {
  console.error("usage: node scripts/fix-declarations.ts <dist-dir>");
  process.exit(2);
}
let changed = 0;
for (const entry of readdirSync(dir, { recursive: true, withFileTypes: true })) {
  if (!entry.isFile() || !entry.name.endsWith(".d.ts")) continue;
  const file = join(entry.parentPath, entry.name);
  const before = readFileSync(file, "utf8");
  const after = before.replace(/(from\s+|import\(\s*)(["'])(\.{1,2}\/[^"']+)\.ts\2/g, "$1$2$3.js$2");
  if (after !== before) {
    writeFileSync(file, after);
    changed++;
  }
}
console.log(`fixed imports in ${changed} declaration files`);
