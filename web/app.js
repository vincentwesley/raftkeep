// Raftkeep browser demo. The cluster itself is Go compiled to WebAssembly
// (raftkeep.wasm); this file only draws it and forwards your clicks.
"use strict";

(() => {
  const $ = (id) => document.getElementById(id);
  const SVG = "http://www.w3.org/2000/svg";
  const reduceMotion = window.matchMedia("(prefers-reduced-motion: reduce)").matches;

  let state = null;
  let playing = true;
  let speed = 0.2;
  let animate = !reduceMotion;
  let carry = 0;
  let lastFrame = 0;
  let lastCards = 0;
  let lastEventCount = -1;
  let ready = false;

  if (reduceMotion) {
    $("animate").checked = false;
    $("speed").value = "0.1";
    speed = 0.1;
  }

  // ---- talking to the Go side ----

  function call(method, arg) {
    const out = JSON.parse(window.raftkeep(method, JSON.stringify(arg === undefined ? null : arg)));
    if (!out.ok) throw new Error(out.error || "unknown error");
    return out.data;
  }

  function act(a) {
    try {
      const msg = call("act", a);
      setStatus(typeof msg === "string" && msg !== "ok" && msg !== "moved" && msg !== "sent" ? msg : "");
      state = call("state");
      render(true);
    } catch (e) {
      setStatus(e.message);
    }
  }

  function setStatus(text) { $("status").textContent = text; }

  // ---- layout ----

  function nodePos(i, n) {
    const a = -Math.PI / 2 + (2 * Math.PI * i) / n;
    const r = n <= 3 ? 135 : 160;
    return { x: Math.cos(a) * r, y: Math.sin(a) * r - 20 };
  }
  const YOU = { x: -240, y: 185 };
  const OTHERS = { x: 240, y: 185 };

  function positions() {
    const pos = {};
    state.nodes.forEach((n, i) => { pos[n.id] = nodePos(i, state.nodes.length); });
    return pos;
  }
  function endpointPos(pos, id) {
    if (pos[id]) return pos[id];
    return id === state.you ? YOU : OTHERS;
  }

  function msgClass(m) {
    if (m.dropped) return "m-drop";
    switch (m.kind) {
      case "PreVote": case "PreVoteResp": case "Vote": case "VoteResp": return "m-vote";
      case "Append": return "m-app";
      case "Snapshot": return "m-snap";
      case "Request": case "Response": return "m-cli";
      default: return "m-hb";
    }
  }

  function el(name, attrs, parent) {
    const e = document.createElementNS(SVG, name);
    for (const k in attrs) e.setAttribute(k, attrs[k]);
    if (parent) parent.appendChild(e);
    return e;
  }

  // ---- drawing the cluster ----

  function drawCluster() {
    const pos = positions();
    const sides = $("sides"), msgs = $("msgs"), nodes = $("nodes");
    sides.replaceChildren(); msgs.replaceChildren(); nodes.replaceChildren();

    if (state.partition) {
      for (const n of state.nodes) {
        if (n.side === 1) el("circle", { cx: pos[n.id].x, cy: pos[n.id].y, r: 52, class: "side-b" }, sides);
      }
      if (state.yourSide === 1) el("circle", { cx: YOU.x, cy: YOU.y, r: 36, class: "side-b" }, sides);
    }

    for (const m of state.messages) {
      const a = endpointPos(pos, m.from), b = endpointPos(pos, m.to);
      const cls = msgClass(m);
      if (!animate) {
        el("line", { x1: a.x, y1: a.y, x2: b.x, y2: b.y, class: "mline " + cls }, msgs);
        continue;
      }
      let t = (state.now - m.sent) / Math.max(1, m.due - m.sent);
      t = Math.min(1, Math.max(0, t));
      if (m.dropped && t > 0.5) continue; // lost messages vanish halfway
      el("circle", { cx: a.x + (b.x - a.x) * t, cy: a.y + (b.y - a.y) * t, r: m.kind === "Append" || m.kind === "Snapshot" ? 6 : 4, class: cls }, msgs);
    }

    state.nodes.forEach((n) => {
      const p = pos[n.id];
      const role = !n.up ? "down" : n.voter ? n.state.replace("-", "") : "learner";
      const g = el("g", { class: "node " + role, transform: `translate(${p.x},${p.y})` }, nodes);
      el("circle", { r: 34, class: "node-circle" }, g);
      el("text", { y: 2, class: "nid" }, g).textContent = n.id;
      el("text", { y: 18, class: "nrole" }, g).textContent = !n.up ? "down" : n.voter ? n.state : "not a voter";
      el("text", { y: 52, class: "nrole" }, g).textContent = n.up ? `term ${n.term} · commit ${n.commit}` : "";
    });

    const you = el("g", { class: "you" }, nodes);
    el("circle", { cx: YOU.x, cy: YOU.y, r: 10 }, you);
    el("text", { x: YOU.x, y: YOU.y + 26 }, you).textContent = "you";
    const others = el("g", { class: "you" }, nodes);
    el("circle", { cx: OTHERS.x, cy: OTHERS.y, r: 10 }, others);
    el("text", { x: OTHERS.x, y: OTHERS.y + 26 }, others).textContent = "other clients";

    $("clock").textContent = (state.now / 1000).toFixed(1) + " s";
    const leaders = state.nodes.filter((n) => n.up && n.state === "leader");
    $("leaderline").textContent = leaders.length
      ? `· leader: node ${leaders.map((n) => n.id).join(", ")} (term ${Math.max(...leaders.map((n) => n.term))})`
      : "· no leader";
  }

  // ---- node cards (kept, not rebuilt, so keyboard focus survives) ----

  const cards = new Map();

  function makeCard(id) {
    const card = document.createElement("article");
    card.className = "card nodecard";
    card.innerHTML = `
      <h3><span>Node ${id}</span><span class="badge"></span></h3>
      <p class="facts"></p>
      <p class="sub">Log, newest last</p><ol class="loglist"></ol>
      <p class="sub">Store</p><ul class="kvlist"></ul>
      <div class="row">
        <button class="btn" type="button" data-k="power"></button>
        <button class="btn" type="button" data-k="move">Move across the split</button>
        <button class="btn" type="button" data-k="remove">Remove</button>
      </div>`;
    card.querySelector('[data-k="power"]').addEventListener("click", () => {
      const n = state.nodes.find((x) => x.id === id);
      act({ do: n && n.up ? "kill" : "restart", node: id });
    });
    card.querySelector('[data-k="move"]').addEventListener("click", () => act({ do: "move", node: id }));
    card.querySelector('[data-k="remove"]').addEventListener("click", () => act({ do: "remove-node", node: id }));
    $("nodecards").appendChild(card);
    const c = {
      card, badge: card.querySelector(".badge"), facts: card.querySelector(".facts"),
      log: card.querySelector(".loglist"), kv: card.querySelector(".kvlist"),
      power: card.querySelector('[data-k="power"]'), remove: card.querySelector('[data-k="remove"]'),
    };
    cards.set(id, c);
    return c;
  }

  function li(text, cls) {
    const e = document.createElement("li");
    if (cls) e.className = cls;
    e.textContent = text;
    return e;
  }

  function drawCards() {
    const seen = new Set();
    for (const n of state.nodes) {
      seen.add(n.id);
      const c = cards.get(n.id) || makeCard(n.id);
      const role = !n.up ? "down" : n.voter ? n.state : "not a voter";
      c.badge.textContent = role;
      c.badge.className = "badge " + role.replace("-", "");
      c.power.textContent = n.up ? "Crash" : "Restart";
      c.remove.disabled = !n.voter;
      if (!n.up) {
        c.facts.textContent = "Crashed. Its disk is kept: restart it to see it catch up.";
        c.log.replaceChildren(); c.kv.replaceChildren();
        continue;
      }
      const side = state.partition ? (n.side === 1 ? " · cut-off side" : " · main side") : "";
      c.facts.textContent = `term ${n.term} · commit ${n.commit} · applied ${n.applied} · last ${n.last}` +
        (n.snap ? ` · snapshot at ${n.snap}` : "") + ` · voters ${(n.voters || []).join(",")}${side}`;
      c.log.replaceChildren(...(n.log || []).map((e) => {
        const row = li("", e.i > n.commit ? "uncommitted" : "");
        const i = document.createElement("span"); i.className = "idx"; i.textContent = e.i;
        const t = document.createElement("span"); t.className = "term"; t.textContent = "t" + e.t;
        const x = document.createElement("span"); x.textContent = e.x;
        row.append(i, t, x);
        return row;
      }));
      if (!n.log || !n.log.length) c.log.replaceChildren(li("(empty: everything is in the snapshot)"));
      const kvs = (n.kv || []).map((kv) => li(`${kv.k} = ${kv.v}`));
      for (const l of n.locks || []) kvs.push(li(`lock ${l.name}: session ${l.holder}, token ${l.tok}`));
      c.kv.replaceChildren(...(kvs.length ? kvs : [li("(empty)")]));
    }
    for (const [id, c] of cards) {
      if (!seen.has(id)) { c.card.remove(); cards.delete(id); }
    }
  }

  function drawText() {
    // Event log: only rebuild when something new happened.
    const count = state.log.length ? state.log[state.log.length - 1].at * 1000 + state.log.length : 0;
    if (count !== lastEventCount) {
      lastEventCount = count;
      const items = state.log.slice(-30).reverse().map((l) => {
        const e = li("", l.text.startsWith("VIOLATION") ? "bad" : "");
        const t = document.createElement("span"); t.className = "t"; t.textContent = (l.at / 1000).toFixed(2) + "s";
        e.append(t, " " + l.text);
        return e;
      });
      $("events").replaceChildren(...items);
    }
    $("answers").replaceChildren(...state.results.slice(-5).reverse().map((r) => {
      const e = li("");
      const q = document.createElement("span"); q.className = "req"; q.textContent = r.request;
      e.append(q, " → " + r.result);
      return e;
    }));
    document.querySelectorAll("[data-op]").forEach((b) => { b.disabled = state.youBusy; });
    $("chaos").checked = state.chaos;
    $("moveme").textContent = state.yourSide === 1 ? "Move me back" : "Move me across the split";
  }

  function render(full) {
    drawCluster();
    const now = performance.now();
    if (full || now - lastCards > 200) {
      lastCards = now;
      drawCards();
      drawText();
    }
  }

  // ---- main loop ----

  function frame(ts) {
    if (ready && playing) {
      const dt = Math.min(100, lastFrame ? ts - lastFrame : 16);
      carry += dt * speed;
      const ms = Math.floor(carry);
      if (ms > 0) {
        carry -= ms;
        try { state = call("step", ms); } catch (e) { setStatus(e.message); playing = false; }
      }
    }
    lastFrame = ts;
    if (state) render(false);
    requestAnimationFrame(frame);
  }

  function reset() {
    const seed = Math.max(1, Math.min(999999, parseInt($("seed").value, 10) || 1));
    state = call("new", { seed, nodes: parseInt($("nodecount").value, 10) });
    for (const c of cards.values()) c.card.remove();
    cards.clear();
    lastEventCount = -1;
    $("verdict").textContent = "";
    $("verdict").className = "verdict";
    setStatus("");
    render(true);
  }

  // ---- controls ----

  $("play").addEventListener("click", () => {
    playing = !playing;
    $("play").textContent = playing ? "Pause" : "Play";
    $("play").setAttribute("aria-pressed", String(playing));
  });
  $("speed").addEventListener("change", (e) => { speed = parseFloat(e.target.value); });
  $("animate").addEventListener("change", (e) => { animate = e.target.checked; });
  $("reset").addEventListener("click", reset);
  $("isolate").addEventListener("click", () => act({ do: "isolate-leader" }));
  $("heal").addEventListener("click", () => act({ do: "heal" }));
  $("addnode").addEventListener("click", () => act({ do: "add-node" }));
  $("moveme").addEventListener("click", () => act({ do: "move", node: 0 }));
  $("loss").addEventListener("input", (e) => {
    $("lossv").textContent = e.target.value + "%";
    act({ do: "drop", rate: parseInt(e.target.value, 10) / 100 });
  });
  $("chaos").addEventListener("change", (e) => act({ do: "chaos", on: e.target.checked }));
  document.querySelectorAll("[data-op]").forEach((b) => b.addEventListener("click", () => {
    act({ do: b.dataset.op, key: $("key").value.trim(), value: $("value").value, old: $("old").value });
  }));
  $("check").addEventListener("click", () => {
    $("verdict").textContent = "Checking…";
    $("verdict").className = "verdict";
    setTimeout(() => {
      try {
        const c = call("check");
        const ok = c.ok;
        $("verdict").className = "verdict " + (ok ? "ok" : "bad");
        $("verdict").textContent = ok
          ? `Linearizable: ${c.kvOps} key-value and ${c.lockOps} lock operations (${c.pending} still waiting count as maybe), checked in ${c.ms} ms.`
          : `Problem found. Key-value: ${c.kv}. Locks: ${c.locks}. ${(c.violations || []).join(" ")}`;
      } catch (e) {
        $("verdict").textContent = e.message;
      }
    }, 30);
  });

  // ---- start ----

  async function load() {
    const go = new Go();
    let result;
    try {
      result = await WebAssembly.instantiateStreaming(fetch("raftkeep.wasm"), go.importObject);
    } catch (_) {
      const bytes = await (await fetch("raftkeep.wasm")).arrayBuffer();
      result = await WebAssembly.instantiate(bytes, go.importObject);
    }
    window.addEventListener("raftkeep-ready", () => {
      ready = true;
      $("loading").hidden = true;
      reset();
    }, { once: true });
    go.run(result.instance);
  }
  load().catch((e) => { $("loading").textContent = "Could not load the cluster: " + e.message; });
  requestAnimationFrame(frame);
})();
