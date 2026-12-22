// Unit tests for the demo's plain-language helpers. Run: node --test web/explain.test.js
"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const E = require("./explain.js");

// node(id, overrides) builds one node as the WebAssembly side reports it.
function node(id, o) {
  return Object.assign({ id, up: true, voter: true, state: "follower", term: 2, leader: 1, commit: 5, applied: 5,
    last: 5, snap: 0, voters: [1, 2, 3], side: 0, votedFor: 1, timer: 0.2,
    log: [1, 2, 3, 4, 5].map((i) => ({ i, t: i < 3 ? 1 : 2, x: "put k=" + i })) }, o);
}
function state(nodes, o) {
  return Object.assign({ now: 1000, nodes, partition: false, yourSide: 0, results: [] }, o);
}
const healthy = () => state([node(1, { state: "leader", timer: 0 }), node(2), node(3)]);

test("leaderOf picks the running leader with the highest term", () => {
  const s = state([node(1, { state: "leader", term: 2 }), node(2, { state: "leader", term: 3 }), node(3, { up: false, state: "down" })]);
  assert.equal(E.leaderOf(s).id, 2);
  assert.equal(E.leaderOf(state([node(1, { up: false, state: "down" })])), null);
});

test("summary: healthy cluster names the leader and the majority", () => {
  const r = E.summary(healthy());
  assert.equal(r.tone, "ok");
  assert.equal(r.title, "Node 1 is the leader (term 2)");
  assert.match(r.text, /2 of 3 nodes have stored it/);
  assert.match(r.text, /5 entries committed/);
});

test("summary: a crashed follower is a warning, not a failure", () => {
  const s = healthy();
  Object.assign(s.nodes[2], { up: false, state: "down" });
  const r = E.summary(s);
  assert.equal(r.tone, "warn");
  assert.match(r.text, /^Node 3 is down, but 2 nodes are still a majority/);
});

test("summary: no majority running", () => {
  const s = healthy();
  Object.assign(s.nodes[0], { up: false, state: "down" });
  Object.assign(s.nodes[1], { up: false, state: "down" });
  const r = E.summary(s);
  assert.equal(r.tone, "bad");
  assert.equal(r.title, "Only 1 of 3 nodes are running");
});

test("summary: elections", () => {
  const s = state([node(1, { up: false, state: "down" }), node(2, { state: "candidate", term: 3, leader: 0 }), node(3, { leader: 0 })]);
  assert.equal(E.summary(s).title, "Election: node 2 is asking for votes");
  s.nodes[1].state = "pre-candidate";
  assert.equal(E.summary(s).title, "Election: node 2 is checking it could win");
  s.nodes[1].state = "follower";
  assert.equal(E.summary(s).title, "No leader yet");
  assert.equal(E.summary(state([node(1, { up: false })])).title, "Every node is down");
});

test("summary: split with a stale leader on the small side", () => {
  const s = state([node(1, { state: "leader", side: 1 }), node(2, { leader: 0 }), node(3, { leader: 0 })], { partition: true });
  let r = E.summary(s);
  assert.equal(r.title, "Split network: the majority side is electing a new leader");
  assert.match(r.text, /Node 1 still thinks it leads/);
  Object.assign(s.nodes[1], { state: "leader", term: 3 });
  r = E.summary(s);
  assert.equal(r.title, "Split network: node 2 leads the majority side");
  assert.match(r.text, /^2 nodes of 3 can still reach each other/);
});

test("summary: split with no majority side", () => {
  const ids = [1, 2, 3, 4];
  const s = state(ids.map((id) => node(id, { voters: ids, side: id <= 2 ? 0 : 1, state: id === 1 ? "leader" : "follower" })), { partition: true });
  assert.equal(E.summary(s).title, "Split network: neither side has a majority");
});

test("summary: a follower behind the snapshot gets a snapshot", () => {
  const s = healthy();
  Object.assign(s.nodes[0], { commit: 50, last: 50, snap: 40 });
  Object.assign(s.nodes[2], { last: 5, commit: 5 });
  const r = E.summary(s);
  assert.equal(r.title, "Node 2 is catching up");
  assert.match(r.text, /missing 45 committed entries/);
  assert.match(r.text, /a snapshot/);
});

test("logGrid lines logs up by index and marks each cell", () => {
  const s = healthy();
  s.nodes[0].log.push({ i: 6, t: 2, x: "put k=6", me: true });
  s.nodes[0].last = 6; // on the leader only, not committed
  Object.assign(s.nodes[1], { snap: 2, log: s.nodes[1].log.slice(2) });
  Object.assign(s.nodes[2], { up: false, state: "down" });
  s.nodes.push(node(4, { last: 6, log: s.nodes[0].log.slice(0, 5).concat([{ i: 6, t: 1, x: "stale" }]) }));
  const g = E.logGrid(s, 4);
  assert.deepEqual(g.indexes, [3, 4, 5, 6]);
  assert.equal(g.commit, 5);
  const kinds = (id) => g.rows.find((r) => r.id === id).cells.map((c) => c.kind);
  assert.deepEqual(kinds(1), ["committed", "committed", "committed", "uncommitted"]);
  assert.deepEqual(g.rows[0].cells.map((c) => c.mine), [false, false, false, true]);
  assert.deepEqual(kinds(3), ["down", "down", "down", "down"]);
  assert.deepEqual(kinds(4), ["committed", "committed", "committed", "conflict"]);
  assert.deepEqual(E.logGrid(s, 6).rows[1].cells.map((c) => c.kind), ["snapshot", "snapshot", "committed", "committed", "committed", "missing"]);
  assert.deepEqual(E.logGrid(state([node(1, { up: false })])).indexes, []);
});

test("termClass cycles six colours", () => {
  assert.equal(E.termClass(1), "t1");
  assert.equal(E.termClass(7), "t1");
  assert.equal(E.termClass(6), "t0");
});

test("tour steps: each is seen only once its effect shows", () => {
  const ids = E.TOUR.map((t) => t.id);
  assert.deepEqual(ids, ["elect", "write", "crash", "read", "rejoin", "split", "heal", "check"]);
  for (const t of E.TOUR) assert.ok(t.title && t.text && t.watch, t.id);

  const s = healthy();
  const base = E.tourBase(s);
  assert.deepEqual(base, { leader: 1, term: 2, now: 1000 });
  assert.equal(E.tourDone("elect", base, s), true);
  assert.equal(E.tourDone("rejoin", base, s), true);
  assert.equal(E.tourDone("heal", base, s), true);
  assert.equal(E.tourDone("crash", base, s), false);
  assert.equal(E.tourDone("check", base, s, {}), false);
  assert.equal(E.tourDone("check", base, s, { checked: true }), true);

  s.results = [{ at: 900, request: "put colour=green", result: "done" }];
  assert.equal(E.tourDone("write", base, s), false, "an answer from before the step doesn't count");
  s.results.push({ at: 1200, request: "put colour=green", result: "done" });
  assert.equal(E.tourDone("write", base, s), true);
  assert.equal(E.tourDone("read", base, s), false);

  Object.assign(s.nodes[0], { up: false, state: "down" });
  Object.assign(s.nodes[1], { state: "leader", term: 3 });
  Object.assign(s.nodes[2], { term: 3, leader: 2 });
  assert.equal(E.tourDone("crash", base, s), true);
  assert.equal(E.tourDone("rejoin", base, s), false, "node 1 is still down");

  const split = state([node(1, { state: "leader", side: 1 }), node(2, { state: "leader", term: 3 }), node(3, { term: 3, leader: 2 })], { partition: true });
  assert.equal(E.tourDone("split", base, split), true);
  assert.equal(E.tourDone("heal", base, split), false);
});
