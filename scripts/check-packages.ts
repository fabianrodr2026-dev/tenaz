// node scripts/check-packages.ts   (after pnpm build)
// Packs every publishable package the way publishing would and checks what an installer gets:
// exports point at dist, the files and SQL are there, no workspace: versions or source files leak out.
import { execFileSync } from "node:child_process";
import { mkdtempSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { gunzipSync } from "node:zlib";

/** A NUL-padded text field of a tar header. */
function field(header: Buffer, start: number, end: number): string {
  const raw = header.subarray(start, end).toString("utf8");
  const nul = raw.indexOf(String.fromCharCode(0));
  return (nul === -1 ? raw : raw.slice(0, nul)).trim();
}

/** The files of a .tgz package, by their path inside it (without the leading "package/"). */
function readTarball(file: string): Map<string, Buffer> {
  const data = gunzipSync(readFileSync(file));
  const files = new Map<string, Buffer>();
  for (let offset = 0; offset + 512 <= data.length; ) {
    const header = data.subarray(offset, offset + 512);
    const name = field(header, 0, 100);
    if (!name) break;
    const prefix = field(header, 345, 500);
    const size = parseInt(field(header, 124, 136) || "0", 8);
    const type = header[156];
    const path = (prefix ? `${prefix}/${name}` : name).replace(/^package\//, "");
    if (type === 0x30 || type === 0) files.set(path, data.subarray(offset + 512, offset + 512 + size));
    offset += 512 + Math.ceil(size / 512) * 512;
  }
  return files;
}

const root = resolve(import.meta.dirname, "..");
const expectations: Record<string, string[]> = {
  core: ["dist/index.js", "dist/index.d.ts", "dist/sql/claim.sql", "dist/sql/checkpoint.sql"],
  migrations: ["dist/index.js", "dist/index.d.ts", "sql/0001_tenaz_schema.sql"],
  sdk: ["dist/index.js", "dist/index.d.ts", "dist/worker.js"],
  console: ["dist/index.js", "dist/index.d.ts"],
  cli: ["dist/index.js", "dist/main.js"],
};

// The pnpm running this script (pnpm sets npm_execpath), called directly rather than through a shell.
const execPath = process.env["npm_execpath"];
if (!execPath) throw new Error("Run this with pnpm: pnpm check:packages");
const pnpm = /\.c?js$/.test(execPath) ? [process.execPath, execPath] : [execPath];

const out = mkdtempSync(join(tmpdir(), "tenaz-pack-"));
const problems: string[] = [];
try {
  for (const [dir, files] of Object.entries(expectations)) {
    execFileSync(pnpm[0]!, [...pnpm.slice(1), "pack", "--pack-destination", out], { cwd: join(root, "packages", dir), stdio: "pipe" });
    const tarball = readdirSync(out).find((f) => f.endsWith(".tgz") && f.includes(`-${dir}-`));
    if (!tarball) {
      problems.push(`${dir}: no tarball`);
      continue;
    }
    const contents = readTarball(join(out, tarball));
    const pkg = JSON.parse(contents.get("package.json")?.toString("utf8") ?? "{}") as {
      name: string;
      exports?: Record<string, Record<string, string>>;
      dependencies?: Record<string, string>;
      bin?: Record<string, string>;
    };
    const entry = pkg.exports?.["."];
    if (entry?.["default"] !== "./dist/index.js" || entry["types"] !== "./dist/index.d.ts") problems.push(`${pkg.name}: exports do not point at dist`);
    for (const [name, version] of Object.entries(pkg.dependencies ?? {})) {
      if (version.startsWith("workspace:")) problems.push(`${pkg.name}: dependency ${name} is still ${version}`);
    }
    for (const file of files) if (!contents.has(file)) problems.push(`${pkg.name}: ${file} is missing`);
    if ([...contents.keys()].some((path) => path.startsWith("src/"))) problems.push(`${pkg.name}: ships its src folder`);
    if (dir === "cli") {
      if (pkg.bin?.["tenaz"] !== "./dist/main.js") problems.push(`${pkg.name}: no tenaz bin`);
      else if (!(contents.get("dist/main.js")?.toString("utf8") ?? "").startsWith("#!/usr/bin/env node")) problems.push(`${pkg.name}: main.js has no shebang`);
    }
    console.log(`${pkg.name}: ${tarball}, ${contents.size} files`);
  }
} finally {
  rmSync(out, { recursive: true, force: true });
}

if (problems.length > 0) {
  console.error(problems.map((p) => `  ${p}`).join("\n"));
  process.exit(1);
}
console.log("every package looks right");
