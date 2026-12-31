// Makes the five npm packages of one release out of binaries that are built already:
//   node scripts/pack.mjs --version 1.2.3 --binaries DIR --out DIR
// DIR has burst-darwin-arm64, burst-darwin-amd64, burst-linux-arm64 and burst-linux-amd64.
import { execFileSync } from "node:child_process";
import { chmodSync, copyFileSync, cpSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

const here = fileURLToPath(new URL("..", import.meta.url));
const root = join(here, "..", "..");
const { values } = parseArgs({ options: { version: { type: "string" }, binaries: { type: "string" }, out: { type: "string" } } });
const { version, binaries, out } = values;
if (!/^\d+\.\d+\.\d+$/.test(version ?? "") || !binaries || !out) {
  console.error("want: node scripts/pack.mjs --version 1.2.3 --binaries DIR --out DIR");
  process.exit(2);
}

// The first bytes of each file say what it is, so a mixed-up name can't reach a user.
const targets = [
  { platform: "darwin-arm64", file: "burst-darwin-arm64", magic: "cffaedfe0c000001" },
  { platform: "darwin-x64", file: "burst-darwin-amd64", magic: "cffaedfe07000001" },
  { platform: "linux-arm64", file: "burst-linux-arm64", magic: "7f454c46020101", machine: 183 },
  { platform: "linux-x64", file: "burst-linux-amd64", magic: "7f454c46020101", machine: 62 },
];

const own = JSON.parse(readFileSync(join(here, "package.json"), "utf8"));
const stage = mkdtempSync(join(tmpdir(), "burst-pack-"));
mkdirSync(out, { recursive: true });
try {
  const names = targets.map(({ platform, file, magic, machine }) => {
    const raw = readFileSync(join(binaries, file));
    if (!raw.subarray(0, 8).toString("hex").startsWith(magic) || (machine !== undefined && raw.readUInt16LE(18) !== machine)) throw new Error(`${file} is no binary for ${platform}`);
    const dir = join(stage, platform);
    mkdirSync(join(dir, "bin"), { recursive: true });
    copyFileSync(join(binaries, file), join(dir, "bin", "burst"));
    chmodSync(join(dir, "bin", "burst"), 0o755);
    const [os, cpu] = platform.split("-");
    const { license, repository } = own;
    const name = `${own.name}-${platform}`;
    pack(dir, { name, version, description: `The burst binary for ${platform}.`, license, repository, os: [os], cpu: [cpu], files: ["bin"] });
    return name;
  });
  const dir = join(stage, "main");
  cpSync(join(here, "bin"), join(dir, "bin"), { recursive: true });
  copyFileSync(join(here, "README.md"), join(dir, "README.md"));
  execFileSync(process.execPath, [join(here, "node_modules", "typescript", "bin", "tsc"), "-p", join(here, "tsconfig.build.json"), "--outDir", join(dir, "dist")], { stdio: "inherit" });
  const { scripts: _, devDependencies: __, ...published } = own;
  pack(dir, { ...published, version, optionalDependencies: Object.fromEntries(names.map((name) => [name, version])) });
} finally {
  rmSync(stage, { recursive: true, force: true });
}

function pack(dir, manifest) {
  copyFileSync(join(root, "LICENSE"), join(dir, "LICENSE"));
  writeFileSync(join(dir, "package.json"), JSON.stringify(manifest, null, 2) + "\n");
  execFileSync("npm", ["pack", "--silent", "--ignore-scripts", "--pack-destination", resolve(out)], { cwd: dir, stdio: ["ignore", "inherit", "inherit"] });
}
