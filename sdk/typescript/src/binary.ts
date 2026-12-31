import { accessSync, constants, existsSync, readFileSync, statSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { BurstError } from "./errors.js";

/** The package that holds the binary of each platform. */
export const PLATFORMS = ["darwin-arm64", "darwin-x64", "linux-arm64", "linux-x64"] as const;

/**
 * Finds the binary that came with this package. It never downloads one and never looks into
 * PATH, because a burst of another version speaks another contract.
 */
export function findBinary(platform: string = `${process.platform}-${process.arch}`): string {
  if (!(PLATFORMS as readonly string[]).includes(platform)) throw new BurstError(`burst has no binary for ${platform}, only for ${PLATFORMS.join(", ")}`);
  const here = dirname(fileURLToPath(import.meta.url));
  const own = version(join(here, "..", "package.json"));
  const name = `@serhii12/burst-${platform}`;
  const manifest = installed(name, here);
  if (manifest === undefined) {
    throw new BurstError(`the package ${name} is missing. Install again without --omit=optional and on the platform that runs it, or run: npm install ${name}@${own}`);
  }
  const found = version(manifest);
  if (found !== own) throw new BurstError(`${name} is ${found}, but @serhii12/burst is ${own}. Run: npm install ${name}@${own}`);
  const binary = join(dirname(manifest), "bin", "burst");
  try {
    runnable(binary);
  } catch (cause) {
    throw new BurstError(`${binary} can't be run. Remove node_modules and install again`, {}, cause);
  }
  return binary;
}

/** Takes the path that a caller gave. A bare name would run whatever PATH has first. */
export function givenBinary(path: string): string {
  if (typeof path !== "string" || !path.includes("/")) throw new BurstError(`can't start ${JSON.stringify(path)}: want the path of a burst binary, such as /opt/burst`);
  const full = resolve(path);
  try {
    runnable(full);
  } catch (cause) {
    throw new BurstError(`can't start ${full}: want an executable file`, {}, cause);
  }
  return full;
}

/** All that burst reads from its environment. The rest may be secrets, and burst needs none. */
export const PASSED = ["HOME", "USER", "PATH", "TMPDIR", "XDG_CONFIG_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME", "SSL_CERT_FILE", "SSL_CERT_DIR"] as const;

export function environment(): Record<string, string> {
  return Object.fromEntries(PASSED.flatMap((name) => (process.env[name] === undefined ? [] : [[name, process.env[name]]])));
}

function runnable(path: string): void {
  if (!statSync(path).isFile()) throw new Error("it is no regular file");
  accessSync(path, constants.X_OK);
}

// require.resolve() would also look into NODE_PATH and the home directory.
function installed(name: string, from: string): string | undefined {
  for (let dir = from; ; dir = dirname(dir)) {
    const manifest = join(dir, "node_modules", name, "package.json");
    if (existsSync(manifest)) return manifest;
    if (dir === dirname(dir)) return undefined;
  }
}

function version(manifest: string): string {
  const parsed: unknown = JSON.parse(readFileSync(manifest, "utf8"));
  return typeof parsed === "object" && parsed !== null && "version" in parsed ? String(parsed.version) : "unknown";
}
