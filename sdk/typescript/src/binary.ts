import { accessSync, constants, readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { dirname, join } from "node:path";
import { BurstError } from "./errors.ts";

/** The package that holds the binary of each platform. */
export const PLATFORMS = ["darwin-arm64", "darwin-x64", "linux-arm64", "linux-x64"] as const;

/**
 * Finds the binary that came with this package. It never downloads one and never looks into
 * PATH, because a burst of another version speaks another contract.
 */
export function findBinary(platform: string = `${process.platform}-${process.arch}`): string {
  if (!(PLATFORMS as readonly string[]).includes(platform)) throw new BurstError(`burst has no binary for ${platform}, only for ${PLATFORMS.join(", ")}`);
  const require = createRequire(import.meta.url);
  const own = version(require.resolve("../package.json"));
  const name = `@serhii12/burst-${platform}`;
  let manifest: string;
  try {
    manifest = require.resolve(`${name}/package.json`);
  } catch (cause) {
    throw new BurstError(`the package ${name} is missing. Install again without --omit=optional and on the platform that runs it, or run: npm install ${name}@${own}`, {}, cause);
  }
  const found = version(manifest);
  if (found !== own) throw new BurstError(`${name} is ${found}, but @serhii12/burst is ${own}. Run: npm install ${name}@${own}`);
  const binary = join(dirname(manifest), "bin", "burst");
  try {
    accessSync(binary, constants.X_OK);
  } catch (cause) {
    throw new BurstError(`${binary} can't be run. Remove node_modules and install again`, {}, cause);
  }
  return binary;
}

function version(manifest: string): string {
  const parsed: unknown = JSON.parse(readFileSync(manifest, "utf8"));
  return typeof parsed === "object" && parsed !== null && "version" in parsed ? String(parsed.version) : "unknown";
}
