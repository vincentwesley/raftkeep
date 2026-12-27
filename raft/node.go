package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"slices"
)

// Options configures a Node.
type Options struct {
	ID NodeID
	// Peers is the initial membership, used only when Storage is empty. Leave it
	// empty for a node that joins an existing cluster through a membership change.
	Peers   []NodeID
	Storage Storage
	// ElectionTick is the base election timeout in ticks. A follower that hears
	// nothing from a leader for a random time in [ElectionTick, 2*ElectionTick)
	// starts an election. Default 10.
	ElectionTick int
	// HeartbeatTick is how often, in ticks, a leader sends heartbeats. Default 2.
	HeartbeatTick int
	// MaxEntriesPerMsg caps entries in one append message. Default 64.
	MaxEntriesPerMsg int
	// Rand drives election-timeout randomization. Required for determinism;
	// a time-seeded source is used when nil.
	Rand *rand.Rand
	// DisablePreVote and DisableCheckQuorum turn off the two liveness
	// extensions (both on by default). Safety does not depend on them.
	DisablePreVote     bool
	DisableCheckQuorum bool
}

type progressState uint8

const (
	stateProbe progressState = iota
	stateReplicate
	stateSnapshot
)

func (s progressState) String() string {
	return [...]string{"probe", "replicate", "snapshot"}[s]
}

// progress is the leader's view of one follower.
type progress struct {
	Match, Next  uint64
	State        progressState
	ProbeSent    bool // probe/snapshot: one message per heartbeat until a reply arrives
	RecentActive bool
	PendingSnap  uint64
}

// Node is one Raft peer. It is not safe for concurrent use: drive it from a
// single goroutine.
type Node struct {
	id      NodeID
	storage Storage
	rng     *rand.Rand

	// persistent
	term     uint64
	votedFor NodeID
	log      []Entry // entries after the snapshot: log[i].Index == snapIndex+1+i
	snap     Snapshot

	// membership: the latest config in the log (committed or not)
	cfg      Config
	cfgIndex uint64

	// volatile
	state   StateType
	lead    NodeID
	commit  uint64
	applied uint64
	votes   map[NodeID]bool

	electionElapsed  int
	heartbeatElapsed int
	electionTimeout  int
	heartbeatTimeout int
	randomTimeout    int
	maxEntries       int
	preVote          bool
	checkQuorum      bool

	// leader only
	prs              map[NodeID]*progress
	pendingConfIndex uint64
	noopIndex        uint64
	// leadTransferee is the voter this leader is handing leadership to
	// (None when no transfer is under way); transferElapsed counts the
	// ticks since the transfer began.
	leadTransferee  NodeID
	transferElapsed int

	msgs         []Message
	snapToApply  *Snapshot
	dirty        bool
	snapDirty    bool
	stepDownNext bool
}

// NewNode creates a node from its storage (or bootstraps it from opts.Peers).
func NewNode(opts Options) (*Node, error) {
	if opts.ID == None {
		return nil, errors.New("raft: node ID must be non-zero")
	}
	if opts.Storage == nil {
		return nil, errors.New("raft: storage is required")
	}
	if opts.ElectionTick <= 0 {
		opts.ElectionTick = 10
	}
	if opts.HeartbeatTick <= 0 {
		opts.HeartbeatTick = 2
	}
	if opts.HeartbeatTick >= opts.ElectionTick {
		return nil, errors.New("raft: HeartbeatTick must be smaller than ElectionTick")
	}
	if opts.MaxEntriesPerMsg <= 0 {
		opts.MaxEntriesPerMsg = 64
	}
	if opts.Rand == nil {
		opts.Rand = rand.New(rand.NewSource(rand.Int63()))
	}
	n := &Node{
		id:               opts.ID,
		storage:          opts.Storage,
		rng:              opts.Rand,
		electionTimeout:  opts.ElectionTick,
		heartbeatTimeout: opts.HeartbeatTick,
		maxEntries:       opts.MaxEntriesPerMsg,
		preVote:          !opts.DisablePreVote,
		checkQuorum:      !opts.DisableCheckQuorum,
	}
	ps, err := opts.Storage.Load()
	if err != nil {
		return nil, fmt.Errorf("raft: load storage: %w", err)
	}
	n.term, n.votedFor = ps.Hard.Term, ps.Hard.VotedFor
	if ps.Snapshot != nil {
		n.snap = *ps.Snapshot
	}
	n.log = ps.Entries
	if ps.Snapshot == nil && len(ps.Entries) == 0 && ps.Hard.Term == 0 && len(opts.Peers) > 0 {
		// Bootstrap: every initial member writes the same term-0 config entries,
		// one AddNode per peer. Keeping the initial membership in the log (not
		// in local state) lets nodes that join later learn it by replication.
		for i, id := range NewConfig(opts.Peers...).Voters {
			n.log = append(n.log, Entry{Term: 0, Index: uint64(i + 1), Type: EntryConfig,
				Data: EncodeConfChange(ConfChange{Op: AddNode, Node: id})})
		}
		if err := n.storage.Save(n.hardState(), n.log); err != nil {
			return nil, fmt.Errorf("raft: bootstrap: %w", err)
		}
	}
	for i, e := range n.log {
		if e.Index != n.snap.Index+1+uint64(i) {
			return nil, fmt.Errorf("raft: storage log is not contiguous at %d", e.Index)
		}
	}
	n.commit, n.applied = n.snap.Index, n.snap.Index
	n.recomputeConfig()
	n.becomeFollower(n.term, None)
	return n, nil
}

// ---- log helpers ----

func (n *Node) lastIndex() uint64 { return n.snap.Index + uint64(len(n.log)) }

func (n *Node) lastTerm() uint64 {
	t, _ := n.termAt(n.lastIndex())
	return t
}

// termAt returns the term of the entry at i. ok is false if i is compacted
// (below the snapshot) or beyond the end of the log.
func (n *Node) termAt(i uint64) (uint64, bool) {
	switch {
	case i == n.snap.Index:
		return n.snap.Term, true
	case i < n.snap.Index || i > n.lastIndex():
		return 0, false
	}
	return n.log[i-n.snap.Index-1].Term, true
}

func (n *Node) entryAt(i uint64) Entry { return n.log[i-n.snap.Index-1] }

// slice returns up to max entries starting at lo (lo > snapIndex).
func (n *Node) slice(lo uint64, max int) []Entry {
	if lo > n.lastIndex() {
		return nil
	}
	start := int(lo - n.snap.Index - 1)
	end := min(start+max, len(n.log))
	return slices.Clone(n.log[start:end])
}

func (n *Node) isUpToDate(lastIndex, lastTerm uint64) bool {
	lt := n.lastTerm()
	return lastTerm > lt || (lastTerm == lt && lastIndex >= n.lastIndex())
}

func (n *Node) hardState() HardState { return HardState{Term: n.term, VotedFor: n.votedFor} }

// flush writes pending changes to storage. It runs at the end of every public
// method, before any message from that call can leave the node.
func (n *Node) flush() {
	var err error
	switch {
	case n.snapDirty:
		err = n.storage.SaveSnapshot(n.hardState(), n.snap, n.log)
	case n.dirty:
		err = n.storage.Save(n.hardState(), n.log)
	default:
		return
	}
	if err != nil {
		// Continuing after a failed write could break Raft's safety guarantees.
		panic(fmt.Sprintf("raft: node %d: storage write failed: %v", n.id, err))
	}
	n.dirty, n.snapDirty = false, false
}

// recomputeConfig rebuilds membership from the snapshot and config entries.
func (n *Node) recomputeConfig() {
	cfg, idx := n.snap.Config.Clone(), n.snap.Index
	for _, e := range n.log {
		if e.Type == EntryConfig {
			cc, err := DecodeConfChange(e.Data)
			if err == nil {
				cfg, idx = cfg.Apply(cc), e.Index
			}
		}
	}
	n.cfg, n.cfgIndex = cfg, idx
	if n.state == Leader {
		n.syncProgress()
		if !n.cfg.Contains(n.leadTransferee) {
			n.leadTransferee = None
		}
	}
}

// configAt returns the membership in effect at index i (snapIndex <= i <= last).
func (n *Node) configAt(i uint64) Config {
	cfg := n.snap.Config.Clone()
	for _, e := range n.log {
		if e.Index > i {
			break
		}
		if e.Type == EntryConfig {
			if cc, err := DecodeConfChange(e.Data); err == nil {
				cfg = cfg.Apply(cc)
			}
		}
	}
	return cfg
}

func (n *Node) send(m Message) {
	m.From = n.id
	if m.Term == 0 {
		m.Term = n.term
	}
	n.msgs = append(n.msgs, m)
}

// ---- role changes ----

func (n *Node) resetTimers() {
	n.electionElapsed, n.heartbeatElapsed = 0, 0
	n.randomTimeout = n.electionTimeout + n.rng.Intn(n.electionTimeout)
}

func (n *Node) becomeFollower(term uint64, lead NodeID) {
	if term != n.term {
		n.term, n.votedFor = term, None
		n.dirty = true
	}
	n.state, n.lead = Follower, lead
	n.prs, n.votes = nil, nil
	n.stepDownNext = false
	n.leadTransferee = None
	n.resetTimers()
}

func (n *Node) becomePreCandidate() {
	n.state, n.lead = PreCandidate, None
	n.votes = map[NodeID]bool{}
	n.resetTimers()
	n.requestVotes(MsgPreVote, n.term+1, false)
}

func (n *Node) becomeCandidate() { n.campaign(false) }

// campaign starts an election in the next term. transfer marks one the
// leader asked for, which voters accept despite their leader lease.
func (n *Node) campaign(transfer bool) {
	n.term++
	n.votedFor = n.id
	n.dirty = true
	n.state, n.lead = Candidate, None
	n.votes = map[NodeID]bool{}
	n.resetTimers()
	n.requestVotes(MsgVote, n.term, transfer)
}

func (n *Node) requestVotes(t MsgType, term uint64, transfer bool) {
	n.votes[n.id] = true
	if n.tallyAndAdvance() {
		return
	}
	for _, id := range n.cfg.Voters {
		if id != n.id {
			n.send(Message{Type: t, To: id, Term: term, LastIndex: n.lastIndex(), LastTerm: n.lastTerm(), Transfer: transfer})
		}
	}
}

// tallyAndAdvance moves a (pre)candidate on when the vote is decided.
func (n *Node) tallyAndAdvance() bool {
	granted, rejected := 0, 0
	for _, id := range n.cfg.Voters {
		if v, ok := n.votes[id]; ok {
			if v {
				granted++
			} else {
				rejected++
			}
		}
	}
	switch {
	case granted >= n.cfg.Quorum():
		if n.state == PreCandidate {
			n.becomeCandidate()
		} else {
			n.becomeLeader()
		}
		return true
	case rejected >= n.cfg.Quorum():
		n.becomeFollower(n.term, None)
		return true
	}
	return false
}

func (n *Node) becomeLeader() {
	n.state, n.lead = Leader, n.id
	n.votes = nil
	n.leadTransferee = None
	n.resetTimers()
	n.prs = map[NodeID]*progress{}
	n.syncProgress()
	n.pendingConfIndex = n.lastIndex()
	n.appendLocal(Entry{Type: EntryNoop})
	n.noopIndex = n.lastIndex()
	n.maybeCommit()
	n.broadcastAppend()
}

// syncProgress makes the leader track exactly the current voters.
func (n *Node) syncProgress() {
	for id := range n.prs {
		if !n.cfg.Contains(id) {
			delete(n.prs, id)
		}
	}
	for _, id := range n.cfg.Voters {
		if _, ok := n.prs[id]; !ok {
			n.prs[id] = &progress{Next: n.lastIndex() + 1, RecentActive: true}
		}
	}
	if pr, ok := n.prs[n.id]; ok {
		pr.Match, pr.Next = n.lastIndex(), n.lastIndex()+1
	}
}

func (n *Node) promotable() bool { return n.cfg.Contains(n.id) }

// ---- public API ----

// Tick advances the node's logical clock by one tick.
func (n *Node) Tick() {
	defer n.flush()
	if n.state == Leader {
		n.tickLeader()
		return
	}
	n.electionElapsed++
	if n.promotable() && n.electionElapsed >= n.randomTimeout {
		if n.preVote {
			n.becomePreCandidate()
		} else {
			n.becomeCandidate()
		}
	}
}

func (n *Node) tickLeader() {
	n.heartbeatElapsed++
	n.electionElapsed++
	if n.leadTransferee != None {
		// A transfer that has not finished within an election timeout is
		// given up, so the leader takes requests again.
		n.transferElapsed++
		if n.transferElapsed >= n.electionTimeout {
			n.leadTransferee = None
		}
	}
	if n.electionElapsed >= n.electionTimeout {
		n.electionElapsed = 0
		if n.checkQuorum && !n.quorumActive() {
			n.becomeFollower(n.term, None)
			return
		}
		for id, pr := range n.prs {
			if id != n.id {
				pr.RecentActive = false
			}
		}
	}
	if n.heartbeatElapsed >= n.heartbeatTimeout {
		n.heartbeatElapsed = 0
		for _, pr := range n.prs {
			pr.ProbeSent = false
		}
		n.broadcastAppend()
	}
}

func (n *Node) quorumActive() bool {
	active := 0
	for _, id := range n.cfg.Voters {
		if id == n.id {
			active++
		} else if pr := n.prs[id]; pr != nil && pr.RecentActive {
			active++
		}
	}
	return active >= n.cfg.Quorum()
}

// Propose appends an application command if this node is the leader. The
// command is only durable once it is returned by Ready().Committed; the
// returned index and term identify it (if a different entry is committed at
// that index, the proposal was lost).
func (n *Node) Propose(data []byte) (index, term uint64, err error) {
	defer n.flush()
	if n.state != Leader {
		return 0, 0, ErrNotLeader
	}
	if n.leadTransferee != None {
		return 0, 0, ErrTransferring
	}
	n.appendLocal(Entry{Type: EntryNormal, Data: data})
	n.maybeCommit()
	n.broadcastAppend()
	return n.lastIndex(), n.term, nil
}

// ProposeConfChange starts a single-server membership change. Only one change
// may be in flight, and only after the leader has committed an entry in its
// own term (this avoids the known single-server-change bug, see Ongaro's
// raft-dev post of 2015).
func (n *Node) ProposeConfChange(cc ConfChange) (index, term uint64, err error) {
	defer n.flush()
	switch {
	case n.state != Leader:
		return 0, 0, ErrNotLeader
	case n.leadTransferee != None:
		return 0, 0, ErrTransferring
	case n.commit < n.noopIndex:
		return 0, 0, ErrConfNotReady
	case n.pendingConfIndex > n.commit:
		return 0, 0, ErrConfChangeBusy
	case !n.cfg.Contains(n.id):
		return 0, 0, ErrLeaderRemoving
	}
	next := n.cfg.Apply(cc)
	if slices.Equal(next.Voters, n.cfg.Voters) || cc.Node == None {
		return 0, 0, ErrConfChangeNoop
	}
	if len(next.Voters) == 0 {
		return 0, 0, errors.New("raft: cannot remove the last voter")
	}
	n.appendLocal(Entry{Type: EntryConfig, Data: EncodeConfChange(cc)})
	n.pendingConfIndex = n.lastIndex()
	n.maybeCommit()
	n.broadcastAppend()
	return n.lastIndex(), n.term, nil
}

// TransferLeadership hands leadership to voter to (Raft thesis section 3.10).
// The leader stops taking proposals, brings to's log up to date, then sends
// it MsgTimeoutNow so it starts an election at once; to wins it unless
// another node's log is longer. The transfer is given up after an election
// timeout. Transferring to the leader itself does nothing.
func (n *Node) TransferLeadership(to NodeID) error {
	defer n.flush()
	switch {
	case n.state != Leader:
		return ErrNotLeader
	case to == n.id:
		return nil
	case !n.cfg.Contains(to):
		return ErrTransferTarget
	case n.leadTransferee == to:
		return nil
	}
	n.leadTransferee, n.transferElapsed = to, 0
	n.electionElapsed = 0
	if pr := n.prs[to]; pr != nil && pr.Match == n.lastIndex() {
		n.send(Message{Type: MsgTimeoutNow, To: to})
	} else {
		n.sendAppend(to)
	}
	return nil
}

// Ready holds the output of the node since the last call.
type Ready struct {
	// Messages must be delivered to their destination (they may be lost or
	// reordered: Raft tolerates both).
	Messages []Message
	// Snapshot, when set, replaces the application state and must be restored
	// before Committed is applied.
	Snapshot *Snapshot
	// Committed entries must be applied in order.
	Committed []Entry
}

// Ready drains the node's outbox and newly committed entries.
func (n *Node) Ready() Ready {
	rd := Ready{Messages: n.msgs, Snapshot: n.snapToApply}
	n.msgs, n.snapToApply = nil, nil
	if n.applied < n.commit {
		rd.Committed = slices.Clone(n.log[n.applied-n.snap.Index : n.commit-n.snap.Index])
		n.applied = n.commit
	}
	return rd
}

// Compact replaces the log up to and including index with a snapshot of the
// application state (data). index must already have been applied.
func (n *Node) Compact(index uint64, data []byte) error {
	defer n.flush()
	if index <= n.snap.Index {
		return ErrSnapshotTooOld
	}
	if index > n.applied {
		return ErrInvalidSnapshot
	}
	t, _ := n.termAt(index)
	cfg := n.configAt(index)
	n.log = slices.Clone(n.log[index-n.snap.Index:])
	n.snap = Snapshot{Index: index, Term: t, Config: cfg, Data: data}
	n.snapDirty = true
	return nil
}

// ---- message handling ----

// Step processes one incoming message.
func (n *Node) Step(m Message) {
	defer n.flush()
	if m.To != n.id || m.Term == 0 {
		return
	}
	switch {
	case m.Term > n.term:
		if (m.Type == MsgVote || m.Type == MsgPreVote) && n.inLease() && !m.Transfer {
			// A leader (or follower that heard one recently) ignores campaigns:
			// this keeps partitioned or removed nodes from disrupting the cluster.
			return
		}
		switch {
		case m.Type == MsgPreVote:
			// Never change term in response to a pre-vote.
		case m.Type == MsgPreVoteResp && !m.Reject:
			// The term in a granted pre-vote is the one we would campaign in.
		case m.Type == MsgApp || m.Type == MsgSnap:
			n.becomeFollower(m.Term, m.From)
		default:
			n.becomeFollower(m.Term, None)
		}
	case m.Term < n.term:
		switch m.Type {
		case MsgApp, MsgSnap:
			// Tell a stale leader about the newer term so it steps down.
			n.send(Message{Type: MsgAppResp, To: m.From})
		case MsgPreVote:
			n.send(Message{Type: MsgPreVoteResp, To: m.From, Reject: true})
		}
		return
	}

	switch m.Type {
	case MsgPreVote, MsgVote:
		n.handleVoteRequest(m)
		return
	}
	switch n.state {
	case Leader:
		n.stepLeader(m)
	case Candidate, PreCandidate:
		n.stepCandidate(m)
	case Follower:
		n.stepFollower(m)
	}
}

func (n *Node) inLease() bool {
	return n.checkQuorum && n.lead != None && n.electionElapsed < n.electionTimeout
}

func (n *Node) handleVoteRequest(m Message) {
	resp := MsgVoteResp
	if m.Type == MsgPreVote {
		resp = MsgPreVoteResp
	}
	canVote := n.votedFor == m.From ||
		(n.votedFor == None && n.lead == None) ||
		(m.Type == MsgPreVote && m.Term > n.term)
	if canVote && n.isUpToDate(m.LastIndex, m.LastTerm) {
		if m.Type == MsgVote {
			n.electionElapsed = 0
			n.votedFor = m.From
			n.dirty = true
		}
		n.send(Message{Type: resp, To: m.From, Term: m.Term})
		return
	}
	n.send(Message{Type: resp, To: m.From, Reject: true})
}

func (n *Node) stepCandidate(m Message) {
	switch m.Type {
	case MsgApp:
		n.becomeFollower(m.Term, m.From)
		n.handleAppend(m)
	case MsgSnap:
		n.becomeFollower(m.Term, m.From)
		n.handleSnapshot(m)
	case MsgPreVoteResp, MsgVoteResp:
		if (m.Type == MsgPreVoteResp) != (n.state == PreCandidate) {
			return // a response to an earlier phase
		}
		if _, seen := n.votes[m.From]; !seen {
			n.votes[m.From] = !m.Reject
		}
		n.tallyAndAdvance()
	}
}

func (n *Node) stepFollower(m Message) {
	switch m.Type {
	case MsgTimeoutNow:
		// The leader hands over: campaign now, skipping pre-vote (the leader
		// itself will vote for us once our log is as long as its own).
		if n.promotable() && m.From == n.lead {
			n.campaign(true)
		}
	case MsgApp:
		n.electionElapsed, n.lead = 0, m.From
		n.handleAppend(m)
	case MsgSnap:
		n.electionElapsed, n.lead = 0, m.From
		n.handleSnapshot(m)
	}
}

func (n *Node) handleAppend(m Message) {
	if m.PrevIndex < n.commit {
		// Everything up to our commit index already matches any leader.
		n.send(Message{Type: MsgAppResp, To: m.From, MatchIndex: n.commit})
		return
	}
	for i, e := range m.Entries {
		if e.Index != m.PrevIndex+1+uint64(i) {
			return // malformed: drop it
		}
	}
	t, ok := n.termAt(m.PrevIndex)
	if !ok {
		n.send(Message{Type: MsgAppResp, To: m.From, Reject: true, RejectIndex: m.PrevIndex, Hint: n.lastIndex()})
		return
	}
	if t != m.PrevTerm {
		hint := m.PrevIndex - 1
		for hint > n.commit {
			if ht, _ := n.termAt(hint); ht != t {
				break
			}
			hint--
		}
		n.send(Message{Type: MsgAppResp, To: m.From, Reject: true, RejectIndex: m.PrevIndex, Hint: hint})
		return
	}
	configChanged := false
	for i, e := range m.Entries {
		if e.Index <= n.lastIndex() {
			if et, _ := n.termAt(e.Index); et == e.Term {
				continue
			}
			if e.Index <= n.commit {
				panic(fmt.Sprintf("raft: node %d: leader %d tried to overwrite committed entry %d", n.id, m.From, e.Index))
			}
			for _, old := range n.log[e.Index-n.snap.Index-1:] {
				if old.Type == EntryConfig {
					configChanged = true
				}
			}
			n.log = n.log[:e.Index-n.snap.Index-1]
		}
		for _, ne := range m.Entries[i:] {
			if ne.Type == EntryConfig {
				configChanged = true
			}
		}
		n.log = append(n.log, m.Entries[i:]...)
		n.dirty = true
		break
	}
	if configChanged {
		n.recomputeConfig()
	}
	lastNew := m.PrevIndex + uint64(len(m.Entries))
	if c := min(m.Commit, lastNew); c > n.commit {
		n.commit = c
	}
	n.send(Message{Type: MsgAppResp, To: m.From, MatchIndex: lastNew})
}

func (n *Node) handleSnapshot(m Message) {
	s := m.Snapshot
	if s == nil {
		return
	}
	if s.Index <= n.commit {
		n.send(Message{Type: MsgAppResp, To: m.From, MatchIndex: n.commit})
		return
	}
	if t, ok := n.termAt(s.Index); ok && t == s.Term {
		// We already have the entry the snapshot ends at: just commit up to it.
		n.commit = s.Index
		n.send(Message{Type: MsgAppResp, To: m.From, MatchIndex: s.Index})
		return
	}
	snap := *s
	snap.Config = s.Config.Clone()
	n.snap = snap
	n.log = nil
	n.commit, n.applied = snap.Index, snap.Index
	n.snapToApply = &snap
	n.snapDirty = true
	n.recomputeConfig()
	n.send(Message{Type: MsgAppResp, To: m.From, MatchIndex: snap.Index})
}

func (n *Node) stepLeader(m Message) {
	if m.Type != MsgAppResp {
		return
	}
	pr := n.prs[m.From]
	if pr == nil {
		return
	}
	pr.RecentActive = true
	if m.Reject {
		if !n.maybeDecrease(pr, m.RejectIndex, m.Hint) {
			return // stale rejection
		}
		pr.State, pr.ProbeSent = stateProbe, false
		n.sendAppend(m.From)
		return
	}
	if m.MatchIndex > pr.Match {
		pr.Match = m.MatchIndex
	}
	if pr.Next < pr.Match+1 {
		pr.Next = pr.Match + 1
	}
	switch pr.State {
	case stateProbe:
		pr.State = stateReplicate
	case stateSnapshot:
		if pr.Match >= pr.PendingSnap {
			pr.State, pr.PendingSnap = stateProbe, 0
		}
	}
	pr.ProbeSent = false
	if m.From == n.leadTransferee && pr.Match == n.lastIndex() {
		n.send(Message{Type: MsgTimeoutNow, To: m.From})
	}
	if n.maybeCommit() {
		if n.state != Leader {
			return
		}
		n.broadcastAppend()
	} else if pr.Next <= n.lastIndex() {
		n.sendAppend(m.From)
	}
}

func (n *Node) maybeDecrease(pr *progress, rejected, hint uint64) bool {
	if pr.State == stateReplicate {
		if rejected <= pr.Match {
			return false
		}
		pr.Next = pr.Match + 1
		return true
	}
	if pr.Next-1 != rejected {
		return false
	}
	pr.Next = max(min(rejected, hint+1), pr.Match+1, 1)
	return true
}

func (n *Node) appendLocal(e Entry) {
	e.Term, e.Index = n.term, n.lastIndex()+1
	n.log = append(n.log, e)
	n.dirty = true
	if e.Type == EntryConfig {
		n.recomputeConfig()
	}
	if pr := n.prs[n.id]; pr != nil {
		pr.Match, pr.Next = n.lastIndex(), n.lastIndex()+1
	}
}

// maybeCommit advances the commit index to the highest entry of the current
// term stored on a majority of voters. It reports whether commit moved.
func (n *Node) maybeCommit() bool {
	matches := make([]uint64, 0, len(n.cfg.Voters))
	for _, id := range n.cfg.Voters {
		if id == n.id {
			matches = append(matches, n.lastIndex())
		} else if pr := n.prs[id]; pr != nil {
			matches = append(matches, pr.Match)
		} else {
			matches = append(matches, 0)
		}
	}
	if len(matches) == 0 {
		return false
	}
	slices.Sort(matches)
	idx := matches[len(matches)-n.cfg.Quorum()]
	if idx <= n.commit {
		return false
	}
	if t, ok := n.termAt(idx); !ok || t != n.term {
		return false
	}
	n.commit = idx
	if !n.cfg.Contains(n.id) && n.commit >= n.cfgIndex {
		// The config that removes us is committed: hand over leadership by stepping down.
		n.broadcastAppend() // let followers learn the commit index first
		n.becomeFollower(n.term, None)
	}
	return true
}

func (n *Node) broadcastAppend() {
	for _, id := range n.cfg.Voters {
		if id != n.id {
			n.sendAppend(id)
		}
	}
}

func (n *Node) sendAppend(to NodeID) {
	pr := n.prs[to]
	if pr == nil || (pr.State != stateReplicate && pr.ProbeSent) {
		return
	}
	prevIndex := pr.Next - 1
	prevTerm, ok := n.termAt(prevIndex)
	if !ok && prevIndex < n.snap.Index {
		snap := n.snap
		n.send(Message{Type: MsgSnap, To: to, Snapshot: &snap})
		pr.State, pr.PendingSnap, pr.ProbeSent = stateSnapshot, snap.Index, true
		return
	}
	if !ok {
		// Next is beyond our log (stale progress after a truncation): restart probing.
		pr.Next = n.lastIndex() + 1
		prevIndex = n.lastIndex()
		prevTerm = n.lastTerm()
	}
	ents := n.slice(pr.Next, n.maxEntries)
	n.send(Message{Type: MsgApp, To: to, PrevIndex: prevIndex, PrevTerm: prevTerm, Entries: ents, Commit: n.commit})
	switch pr.State {
	case stateReplicate:
		if len(ents) > 0 {
			pr.Next = ents[len(ents)-1].Index + 1
		}
	default:
		pr.ProbeSent = true
	}
}

// ---- status ----

// ProgressStatus is a leader's view of one peer.
type ProgressStatus struct {
	Match, Next  uint64
	State        string
	RecentActive bool
}

// Status is a read-only view of a node.
type Status struct {
	ID        NodeID
	Term      uint64
	VotedFor  NodeID
	State     StateType
	Lead      NodeID
	Commit    uint64
	Applied   uint64
	LastIndex uint64
	SnapIndex uint64
	Config    Config
	Progress  map[NodeID]ProgressStatus
	// ElectionElapsed and ElectionTimeout are in ticks. For a follower or
	// candidate the timeout is its current randomized one: when elapsed
	// reaches it, the node starts an election. For a leader it is the
	// check-quorum interval.
	ElectionElapsed int
	ElectionTimeout int
	// LeadTransferee is the voter a leader is handing over to, or None.
	LeadTransferee NodeID
}

// Status returns a copy of the node's state.
func (n *Node) Status() Status {
	s := Status{
		ID: n.id, Term: n.term, VotedFor: n.votedFor, State: n.state, Lead: n.lead,
		Commit: n.commit, Applied: n.applied, LastIndex: n.lastIndex(), SnapIndex: n.snap.Index,
		Config: n.cfg.Clone(), ElectionElapsed: n.electionElapsed, ElectionTimeout: n.randomTimeout,
	}
	if n.state == Leader {
		s.LeadTransferee = n.leadTransferee
		s.ElectionTimeout = n.electionTimeout
		s.Progress = map[NodeID]ProgressStatus{}
		for id, pr := range n.prs {
			s.Progress[id] = ProgressStatus{Match: pr.Match, Next: pr.Next, State: pr.State.String(), RecentActive: pr.RecentActive}
		}
	}
	return s
}

// ID returns the node's ID.
func (n *Node) ID() NodeID { return n.id }

// IsLeader reports whether the node currently believes it is the leader.
func (n *Node) IsLeader() bool { return n.state == Leader }

// Leader returns the leader this node knows of, or None.
func (n *Node) Leader() NodeID { return n.lead }

// Term returns the current term.
func (n *Node) Term() uint64 { return n.term }

// Snapshot returns the latest snapshot (Index 0 and nil Data if none).
func (n *Node) Snapshot() Snapshot { return n.snap }

// LogSize returns the number of entries kept after the snapshot.
func (n *Node) LogSize() int { return len(n.log) }

// ---- ConfChange encoding ----

// EncodeConfChange serializes cc for an EntryConfig.
func EncodeConfChange(cc ConfChange) []byte {
	b := make([]byte, 9, 9+len(cc.Context))
	b[0] = byte(cc.Op)
	binary.BigEndian.PutUint64(b[1:], uint64(cc.Node))
	return append(b, cc.Context...)
}

// DecodeConfChange parses an EntryConfig payload.
func DecodeConfChange(b []byte) (ConfChange, error) {
	if len(b) < 9 || (ChangeOp(b[0]) != AddNode && ChangeOp(b[0]) != RemoveNode) {
		return ConfChange{}, errors.New("raft: malformed ConfChange")
	}
	return ConfChange{Op: ChangeOp(b[0]), Node: NodeID(binary.BigEndian.Uint64(b[1:])), Context: slices.Clone(b[9:])}, nil
}

// LogTail returns copies of up to k of the newest entries still in the log.
func (n *Node) LogTail(k int) []Entry {
	from := max(0, len(n.log)-k)
	out := make([]Entry, 0, len(n.log)-from)
	for _, e := range n.log[from:] {
		e.Data = slices.Clone(e.Data)
		out = append(out, e)
	}
	return out
}
