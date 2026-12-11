// Loads dist/web/raftkeep.wasm in Node and drives it like the page does.
// Usage: node scripts/smoke-wasm.mjs
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import path from "node:path";

const dir = path.join(path.dirname(fileURLToPath(import.meta.url)), "..", "dist", "web");
globalThis.require ??= (await import("node:module")).createRequire(import.meta.url);
await import(path.join(dir, "wasm_exec.js"));
const go = new globalThis.Go();
const { instance } = await WebAssembly.instantiate(await readFile(path.join(dir, "raftkeep.wasm")), go.importObject);
const ready = new Promise((r) => globalThis.addEventListener ? globalThis.addEventListener("raftkeep-ready", r) : r());
globalThis.dispatchEvent ??= () => {};
globalThis.Event ??= class { constructor(t) { this.type = t; } };
go.run(instance);
await ready;

const call = (m, a) => {
  const out = JSON.parse(globalThis.raftkeep(m, JSON.stringify(a ?? null)));
  if (!out.ok) throw new Error(`${m}: ${out.error}`);
  return out.data;
};
let s = call("new", { seed: 7, nodes: 3 });
for (let i = 0; i < 60; i++) s = call("step", 50);
const leader = s.nodes.find((n) => n.state === "leader");
if (!leader) throw new Error("no leader after 3s");
call("act", { do: "put", key: "colour", value: "green" });
for (let i = 0; i < 40 && call("state").youBusy; i++) call("step", 50);
call("act", { do: "kill", node: leader.id });
for (let i = 0; i < 80; i++) s = call("step", 50);
call("act", { do: "get", key: "colour" });
for (let i = 0; i < 80 && call("state").youBusy; i++) s = call("step", 50);
const last = s.results.at(-1);
if (!last || !last.result.startsWith('"green"')) throw new Error("bad read after failover: " + JSON.stringify(last));
const c = call("check");
if (!c.ok) throw new Error("check failed: " + JSON.stringify(c));
console.log(`wasm smoke ok: leader ${leader.id} killed, read "${last.result}", ${c.kvOps} kv + ${c.lockOps} lock ops linearizable`);
process.exit(0);
