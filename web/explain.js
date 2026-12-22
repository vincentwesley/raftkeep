// Raftkeep demo: plain-language reading of the cluster state. Pure functions
// only (no DOM, no WebAssembly), so they are unit-tested in Node
// (web/explain.test.js) and shared by the page (app.js).
"use strict";

(function (root) {
  function roleOf(n) {
    if (!n.up) return "down";
    if (!n.voter) return "learner";
    return n.state; // follower, pre-candidate, candidate, leader
  }

  // The leader the cluster follows: the running leader with the highest term.
  // A cut-off old leader can still call itself leader; it has a lower term.
  function leaderOf(s) {
    let best = null;
    for (const n of s.nodes) {
      if (n.up && n.voter && n.state === "leader" && (!best || n.term > best.term)) best = n;
    }
    return best;
  }

  // Voters as the most up-to-date running node sees them, and the majority.
  function quorum(s) {
    const up = s.nodes.filter((n) => n.up);
    const ref = leaderOf(s) || up.slice().sort((a, b) => b.term - a.term || b.last - a.last)[0];
    const voters = ref && ref.voters && ref.voters.length ? ref.voters : s.nodes.map((n) => n.id);
    const isUp = (id) => s.nodes.some((n) => n.id === id && n.up);
    return { voters, need: Math.floor(voters.length / 2) + 1, upVoters: voters.filter(isUp) };
  }

  const list = (ids) => {
    const names = ids.map(String);
    if (names.length <= 1) return names.join("");
    return names.slice(0, -1).join(", ") + " and " + names[names.length - 1];
  };
  const nodes = (ids) => (ids.length === 1 ? "Node " : "Nodes ") + list(ids);
  const plural = (k, one, many) => `${k} ${k === 1 ? one : many}`;

  // summary(state) -> { tone: "ok" | "warn" | "bad", title, text }
  function summary(s) {
    const up = s.nodes.filter((n) => n.up);
    const L = leaderOf(s);
    const { voters, need, upVoters } = quorum(s);
    const of = `${need} of ${voters.length}`;

    if (!up.length) {
      return { tone: "bad", title: "Every node is down",
        text: "Nothing can be read or written. Restart a node: it reloads its log from disk and the cluster carries on." };
    }

    if (s.partition) {
      const sideOf = (id) => (s.nodes.find((n) => n.id === id) || {}).side || 0;
      const onSide = (k) => upVoters.filter((id) => sideOf(id) === k);
      const big = onSide(0).length >= need ? 0 : onSide(1).length >= need ? 1 : -1;
      if (big < 0) {
        return { tone: "bad", title: "Split network: neither side has a majority",
          text: `A leader needs votes from ${of} nodes, and a write must be stored on ${need}. Neither side can do either, so the cluster waits until you heal the network.` };
      }
      const cut = onSide(1 - big);
      const stale = up.filter((n) => n.state === "leader" && n.side !== big).map((n) => n.id);
      const real = up.find((n) => n.voter && n.state === "leader" && n.side === big);
      const staleText = stale.length
        ? `${nodes(stale)} still ${stale.length === 1 ? "thinks it leads" : "think they lead"}, but ${stale.length === 1 ? "it can't" : "they can't"} reach a majority, so nothing ${stale.length === 1 ? "it accepts" : "they accept"} can commit.`
        : cut.length ? `${nodes(cut)} ${cut.length === 1 ? "is" : "are"} cut off and can't commit anything until the network heals.` : "";
      if (real) {
        return { tone: "warn", title: `Split network: node ${real.id} leads the majority side`,
          text: `${plural(onSide(big).length, "node", "nodes")} of ${voters.length} can still reach each other, so writes keep committing there. ${staleText}`.trim() };
      }
      return { tone: "warn", title: "Split network: the majority side is electing a new leader",
        text: `The side with ${plural(onSide(big).length, "node", "nodes")} has a majority. Once a follower there stops hearing from a leader, its timer runs out and it asks for votes. ${staleText}`.trim() };
    }

    if (upVoters.length < need) {
      return { tone: "bad", title: `Only ${upVoters.length} of ${voters.length} nodes are running`,
        text: `Raft needs a majority (${of}) to elect a leader or commit a write, so the cluster waits. Restart a crashed node.` };
    }

    if (!L) {
      const asking = up.filter((n) => n.state === "candidate" || n.state === "pre-candidate");
      const c = asking.find((n) => n.state === "candidate") || asking[0];
      if (c && c.state === "candidate") {
        return { tone: "warn", title: `Election: node ${c.id} is asking for votes`,
          text: `It started term ${c.term} and voted for itself. It wins if ${of} nodes vote for it. Each node votes once per term, and only for a candidate whose log is at least as complete as its own.` };
      }
      if (c) {
        return { tone: "warn", title: `Election: node ${c.id} is checking it could win`,
          text: "Before starting a new term it asks for a pre-vote. If a majority would vote for it, it starts the real election; a node that was only cut off can't disrupt a healthy cluster this way." };
      }
      return { tone: "warn", title: "No leader yet",
        text: "Each follower waits a random time to hear from a leader: that's the ring around it. The first one whose ring fills up asks the others for votes." };
    }

    const down = s.nodes.filter((n) => !n.up).map((n) => n.id);
    const behind = up.filter((n) => n.id !== L.id && n.voter && n.last < L.commit);
    if (behind.length) {
      const b = behind[0];
      const how = b.last < L.snap ? "a snapshot of the store, because the entries it missed were already folded into one" : "the entries it missed";
      return { tone: "warn", title: `Node ${b.id} is catching up`,
        text: `It is missing ${plural(L.commit - b.last, "committed entry", "committed entries")}. The leader, node ${L.id}, is sending it ${how}.` };
    }
    const running = down.length
      ? `${nodes(down)} ${down.length === 1 ? "is" : "are"} down, but ${plural(upVoters.length, "node is", "nodes are")} still a majority, so `
      : "All nodes are running, and ";
    return { tone: down.length ? "warn" : "ok", title: `Node ${L.id} is the leader (term ${L.term})`,
      text: `${running}a write commits once ${of} nodes have stored it. ${plural(L.commit, "entry", "entries")} committed so far.` };
  }

  // logGrid(state, width) lines the nodes' logs up by index, newest last.
  // Cell kinds: committed, uncommitted, conflict (will be replaced by the
  // leader's entry), snapshot (folded into a snapshot), missing, down, hidden.
  function logGrid(s, width) {
    width = width || 14;
    const up = s.nodes.filter((n) => n.up);
    const L = leaderOf(s);
    const maxLast = up.reduce((m, n) => Math.max(m, n.last), 0);
    const indexes = [];
    for (let i = Math.max(1, maxLast - width + 1); i <= maxLast; i++) indexes.push(i);
    const leaderTerm = new Map(L ? (L.log || []).map((e) => [e.i, e.t]) : []);
    const rows = s.nodes.map((n) => {
      if (!n.up) return { id: n.id, role: "down", commit: 0, cells: indexes.map((i) => ({ i, kind: "down" })) };
      const byIdx = new Map((n.log || []).map((e) => [e.i, e]));
      const cells = indexes.map((i) => {
        if (i <= n.snap) return { i, kind: "snapshot" };
        const e = byIdx.get(i);
        if (!e) return { i, kind: i > n.last ? "missing" : "hidden" };
        let kind = i <= n.commit ? "committed" : "uncommitted";
        if (kind === "uncommitted" && L && n.id !== L.id) {
          const lt = leaderTerm.get(i);
          if ((lt !== undefined && lt !== e.t) || (i > L.last && e.t < L.term)) kind = "conflict";
        }
        return { i, t: e.t, x: e.x, kind, mine: !!e.me };
      });
      return { id: n.id, role: roleOf(n), commit: n.commit, cells };
    });
    return { indexes, rows, commit: L ? L.commit : up.reduce((m, n) => Math.max(m, n.commit), 0) };
  }

  // Six term colours, reused in turn: the colour only tells terms apart.
  function termClass(t) { return "t" + (t % 6); }

  // ---- guided tour ----
  // Each step can run one action on the real cluster and is "seen" once the
  // state shows what it describes. base is the state when the step began.

  const TOUR = [
    { id: "elect", title: "Watch the first election",
      text: "Every node starts as a follower, waiting to hear from a leader. The ring around each node is its timer; the times are random, so one usually runs out first. That node asks the others for votes, and with a majority it becomes leader.",
      watch: "A node turns green: that's the leader. Its heartbeats (grey dots) keep resetting everyone else's ring." },
    { id: "write", title: "Write a value", act: { do: "put", key: "colour", value: "green" }, label: "Put colour = green",
      text: "Your request goes to the leader, which adds it to its log and sends it to the followers. Once a majority has stored it, it is committed: from then on it can't be lost.",
      watch: "In Logs side by side, your entry (peach outline) appears on the leader first, then on the followers, and turns solid once it commits. For a quieter log, untick Background clients." },
    { id: "crash", title: "Crash the leader", act: { do: "kill-leader" }, label: "Crash the leader",
      text: "The followers stop hearing heartbeats. Their rings fill up, one of them starts a new term and asks for votes. Only a node holding every committed entry can win, so nothing committed is lost.",
      watch: "The old leader turns red, a ring fills, and a new leader appears with a higher term." },
    { id: "read", title: "Read the value back", act: { do: "get", key: "colour" }, label: "Get colour",
      text: "Reads go through the new leader too, and it confirms it still leads before answering. So you get the value you wrote, even though the node that took the write is down.",
      watch: "Your answer appears under Your client: \"green\"." },
    { id: "rejoin", title: "Bring the crashed node back", act: { do: "restart-all" }, label: "Restart crashed nodes",
      text: "It restarts from its disk, still believing in its old term. The first message it hears carries a higher term, so it becomes a follower, and the leader sends it everything it missed.",
      watch: "Its row in the logs fills in until it lines up with the others." },
    { id: "split", title: "Split the network", act: { do: "split-leader" }, label: "Split the network",
      text: "The leader ends up on the small side. It can still accept requests, but it can't get them stored on a majority, so they never commit, and soon it steps down. The bigger side elects a new leader and keeps working.",
      watch: "The shaded nodes are cut off. A new leader appears on the other side, with a higher term." },
    { id: "heal", title: "Heal the network", act: { do: "heal" }, label: "Heal the network",
      text: "The old leader hears the higher term and steps down. Anything it accepted while cut off was never committed, so the new leader's log replaces it. Every node ends up with the same log.",
      watch: "Red-edged boxes (entries about to be replaced) vanish, and all rows line up again." },
    { id: "check", title: "Check every answer", act: "check", label: "Check the history",
      text: "A checker looks at every request so far (yours and the background clients') and searches for one order they could all have happened in, one at a time. If none exists, some client saw something impossible.",
      watch: "The verdict says Linearizable. Try Random faults afterwards and check again." },
  ];

  function tourBase(s) {
    const L = leaderOf(s);
    return { leader: L ? L.id : 0, term: L ? L.term : 0, now: s.now };
  }

  // tourDone(id, base, state, extra) -> has the step's effect been seen?
  // extra.checked is true once a history check passed during this step.
  function tourDone(id, base, s, extra) {
    const L = leaderOf(s);
    const answered = (op) => s.results.some((r) => r.at >= base.now && r.request.startsWith(op + " "));
    const allFollow = () => L && s.nodes.every((n) => n.up && (n.id === L.id || (n.state === "follower" && n.term === L.term && n.leader === L.id)));
    switch (id) {
      case "elect": return !!L;
      case "write": return answered("put");
      case "crash": return !!L && L.id !== base.leader && L.term > base.term;
      case "read": return answered("get");
      case "rejoin": return !!allFollow();
      case "split": return !!s.partition && !!L && L.side === s.yourSide && L.term > base.term;
      case "heal": return !s.partition && !!allFollow();
      case "check": return !!(extra && extra.checked);
    }
    return false;
  }

  const api = { roleOf, leaderOf, quorum, summary, logGrid, termClass, TOUR, tourBase, tourDone };
  if (typeof module === "object" && module.exports) module.exports = api;
  else root.RaftkeepExplain = api;
})(typeof globalThis !== "undefined" ? globalThis : this);
