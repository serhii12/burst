#!/usr/bin/env node
// Runs the burst binary of this platform in place of Node, with the same arguments and streams.
import { spawn } from "node:child_process";
import { findBinary } from "../dist/binary.js";

let binary;
try {
  binary = findBinary();
} catch (err) {
  console.error(`burst: ${err.message}`);
  process.exit(4);
}
const args = process.argv.slice(2);
if (typeof process.execve === "function") {
  process.removeAllListeners("warning"); // an "experimental" note doesn't belong into the output of burst
  process.execve(binary, [binary, ...args], process.env);
}

const child = spawn(binary, args, { stdio: "inherit" });
child.on("error", (err) => {
  console.error(`burst: can't start ${binary}: ${err.message}`);
  process.exit(4);
});
// The terminal has sent its Ctrl-C to burst too. A second copy from here could abort the cleanup.
process.on("SIGINT", () => {});
for (const name of ["SIGTERM", "SIGHUP"]) process.on(name, () => child.kill(name));
child.on("close", (code, signal) => {
  if (signal === null) process.exit(code);
  process.removeAllListeners(signal);
  process.kill(process.pid, signal);
});
