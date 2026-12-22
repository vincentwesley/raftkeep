// Raftkeep browser demo. The cluster itself is Go compiled to WebAssembly
// (raftkeep.wasm); this file only draws it and forwards your clicks.
"use strict";

(() => {
  const $ = (id) => document.getElementById(id);
  const E = window.RaftkeepExplain;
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
  let lastSummary = "";
  let lastGrid = "";
  const gridCaption = $("loggrid").querySelector("caption");
  const tour = { step: 0, base: null, seen: false, checked: false };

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

  // Six term colours (see explain.js); the colour only tells terms apart.
  const termCls = (t) => "tc " + E.termClass(t);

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
      if (n.up && n.voter && n.state !== "leader") {
        // The election timer: when the ring is full, this node asks for votes.
        const C = 2 * Math.PI * 41;
        const fill = animate ? n.timer : Math.round(n.timer * 4) / 4; // quarter steps when motion is reduced
        el("circle", { r: 41, class: "timer-bg" }, g);
        el("circle", { r: 41, class: "timer" + (n.timer > 0.8 ? " late" : ""), transform: "rotate(-90)",
          "stroke-dasharray": `${(C * fill).toFixed(1)} ${C.toFixed(1)}` }, g);
      }
      if (n.up && n.state === "leader") {
        el("path", { d: "M-13,-40 L-13,-49 L-6.5,-44 L0,-52 L6.5,-44 L13,-49 L13,-40 Z", class: "crown" }, g);
      }
      el("circle", { r: 34, class: "node-circle" }, g);
      el("text", { y: 2, class: "nid" }, g).textContent = n.id;
      let label = !n.up ? "down" : !n.voter ? "not a voter" : n.state;
      if (n.up && n.voter && n.state === "follower" && !n.leader && n.votedFor && n.votedFor !== n.id) label = `votes for ${n.votedFor}`;
      if (n.up && n.state === "candidate") label = "wants votes";
      if (n.up && n.state === "pre-candidate") label = "pre-vote";
      el("text", { y: 18, class: "nrole" }, g).textContent = label;
      if (n.up) {
        const info = el("text", { y: 58, class: "nrole" }, g);
        el("tspan", { class: "tterm " + E.termClass(n.term) }, info).textContent = `term ${n.term}`;
        el("tspan", {}, info).textContent = ` · commit ${n.commit}`;
      }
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
      c.log.replaceChildren(...(n.log || []).slice(-8).map((e) => {
        const row = li("", (e.i > n.commit ? "uncommitted" : "") + (e.me ? " mine" : ""));
        const i = document.createElement("span"); i.className = "idx"; i.textContent = e.i;
        const t = document.createElement("span"); t.className = "term " + E.termClass(e.t); t.textContent = "t" + e.t;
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
    $("background").checked = state.background;
    $("moveme").textContent = state.yourSide === 1 ? "Move me back" : "Move me across the split";
  }

  // ---- plain-language summary ----

  function drawSummary() {
    const r = E.summary(state);
    const key = r.tone + r.title + r.text;
    if (key === lastSummary) return;
    lastSummary = key;
    $("summary").className = "summary card " + r.tone;
    if ($("sumtitle").textContent !== r.title) $("sumtitle").textContent = r.title;
    $("sumtext").textContent = r.text;
  }

  // ---- logs side by side ----

  function gridWidth() {
    const w = $("loggrid").parentElement.clientWidth || 600; // the scroll box, not the table itself
    return Math.max(5, Math.min(16, Math.floor((w - 96) / 34)));
  }

  function drawGrid() {
    const g = E.logGrid(state, gridWidth());
    const key = JSON.stringify(g);
    if (key === lastGrid) return;
    lastGrid = key;
    const table = $("loggrid");
    if (!g.indexes.length) {
      table.replaceChildren(gridCaption);
      $("gridempty").hidden = false;
      return;
    }
    $("gridempty").hidden = true;
    const head = document.createElement("tr");
    const corner = document.createElement("th");
    corner.scope = "col";
    corner.textContent = "Entry";
    head.append(corner);
    for (const i of g.indexes) {
      const th = document.createElement("th");
      th.scope = "col";
      th.textContent = i;
      if (i === g.commit) { th.className = "commit"; th.title = "Committed up to here"; }
      head.append(th);
    }
    const thead = document.createElement("thead");
    thead.append(head);
    const tbody = document.createElement("tbody");
    for (const r of g.rows) {
      const tr = document.createElement("tr");
      const th = document.createElement("th");
      th.scope = "row";
      th.className = "who " + r.role.replace("-", "");
      th.textContent = "Node " + r.id;
      const sub = document.createElement("span");
      sub.textContent = r.role === "down" ? "down" : r.role === "learner" ? "not a voter" : r.role;
      th.append(sub);
      tr.append(th);
      for (const c of r.cells) {
        const td = document.createElement("td");
        td.className = "k-" + c.kind + (c.t ? " " + E.termClass(c.t) : "") + (c.i === g.commit ? " at-commit" : "") + (c.mine ? " mine" : "");
        if (c.t) {
          td.textContent = c.t;
          td.title = `Entry ${c.i}, term ${c.t}: ${c.x}` + (c.mine ? " (your request)" : "") +
            (c.kind === "uncommitted" ? " (not committed yet)" : c.kind === "conflict" ? " (will be replaced)" : "");
        } else if (c.kind === "snapshot") {
          td.title = `Entry ${c.i}: folded into the snapshot`;
        }
        tr.append(td);
      }
      tbody.append(tr);
    }
    table.replaceChildren(gridCaption, thead, tbody);
  }

  // ---- guided tour (runs real actions on the real cluster) ----

  function tourShow() {
    const step = E.TOUR[tour.step];
    tour.base = state ? E.tourBase(state) : null;
    tour.seen = false;
    tour.checked = false;
    $("tourcount").textContent = `Step ${tour.step + 1} of ${E.TOUR.length}`;
    $("tourtitle").textContent = step.title;
    $("tourtext").textContent = step.text;
    $("tourwatch").textContent = step.watch;
    $("tourdo").hidden = !step.act;
    $("tourdo").textContent = step.label || "";
    $("tourdo").className = "btn primary";
    $("tourback").disabled = tour.step === 0;
    $("tournext").textContent = tour.step === E.TOUR.length - 1 ? "Start again" : "Next step";
    $("tournext").className = "btn";
    $("tourseen").textContent = "";
    $("tourdots").replaceChildren(...E.TOUR.map((t, i) => {
      const d = document.createElement("li");
      d.className = i < tour.step ? "done" : i === tour.step ? "now" : "";
      return d;
    }));
  }

  function tourTick() {
    if (!state || tour.seen || !tour.base) return;
    const step = E.TOUR[tour.step];
    if (E.tourDone(step.id, tour.base, state, { checked: tour.checked })) {
      tour.seen = true;
      $("tourseen").textContent = "You saw it happen.";
      $("tourdo").className = "btn";
      $("tournext").className = "btn primary";
    }
  }

  function render(full) {
    drawCluster();
    const now = performance.now();
    if (full || now - lastCards > 200) {
      lastCards = now;
      drawSummary();
      drawGrid();
      drawCards();
      drawText();
      tourTick();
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
    lastSummary = lastGrid = "";
    tour.step = 0;
    tourShow();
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
  $("killleader").addEventListener("click", () => act({ do: "kill-leader" }));
  $("split").addEventListener("click", () => act({ do: "split-leader" }));
  $("restartall").addEventListener("click", () => act({ do: "restart-all" }));
  $("heal").addEventListener("click", () => act({ do: "heal" }));
  $("addnode").addEventListener("click", () => act({ do: "add-node" }));
  $("moveme").addEventListener("click", () => act({ do: "move", node: 0 }));
  $("loss").addEventListener("input", (e) => {
    $("lossv").textContent = e.target.value + "%";
    act({ do: "drop", rate: parseInt(e.target.value, 10) / 100 });
  });
  $("chaos").addEventListener("change", (e) => act({ do: "chaos", on: e.target.checked }));
  $("background").addEventListener("change", (e) => act({ do: "background", on: e.target.checked }));
  document.querySelectorAll("[data-op]").forEach((b) => b.addEventListener("click", () => {
    act({ do: b.dataset.op, key: $("key").value.trim(), value: $("value").value, old: $("old").value });
  }));
  function runCheck() {
    $("verdict").textContent = "Checking…";
    $("verdict").className = "verdict";
    setTimeout(() => {
      try {
        const c = call("check");
        const ok = c.ok;
        if (ok) tour.checked = true;
        $("verdict").className = "verdict " + (ok ? "ok" : "bad");
        $("verdict").textContent = ok
          ? `Linearizable: ${c.kvOps} key-value and ${c.lockOps} lock operations (${c.pending} still waiting count as maybe), checked in ${c.ms} ms.`
          : `Problem found. Key-value: ${c.kv}. Locks: ${c.locks}. ${(c.violations || []).join(" ")}`;
      } catch (e) {
        $("verdict").textContent = e.message;
      }
    }, 30);
  }
  $("check").addEventListener("click", runCheck);

  $("tourdo").addEventListener("click", () => {
    const step = E.TOUR[tour.step];
    if (step.act === "check") runCheck();
    else if (step.act) act(step.act);
  });
  $("tournext").addEventListener("click", () => {
    tour.step = (tour.step + 1) % E.TOUR.length;
    tourShow();
    tourTick();
    $("tourtitle").focus();
  });
  $("tourback").addEventListener("click", () => {
    tour.step = Math.max(0, tour.step - 1);
    tourShow();
    tourTick();
    $("tourtitle").focus();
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
