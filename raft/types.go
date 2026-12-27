// Package raft is a deterministic, single-threaded implementation of the Raft
// consensus algorithm (Ongaro and Ousterhout, "In Search of an Understandable
// Consensus Algorithm", 2014, and Ongaro's PhD dissertation, 2014).
//
// A Node never starts goroutines, reads clocks or touches the network. The
// caller drives it with Tick, Step and Propose, sends the messages returned by
// Messages, applies the entries returned by Committed, and owns the Storage the
// node persists to. That makes the same code usable in a real server and in a
// fully deterministic simulator (and in the browser through WebAssembly).
//
// Implemented: leader election with pre-vote and check-quorum, log replication
// with fast backtracking, log compaction with InstallSnapshot, and single-server
// membership changes (dissertation section 4.1).
package raft

import (
	"errors"
	"fmt"
	"slices"
)

// NodeID identifies a Raft peer. Zero means "none".
type NodeID uint64

// None is the zero NodeID.
const None NodeID = 0

// EntryType tells what a log entry carries.
type EntryType uint8

const (
	// EntryNormal carries an application command.
	EntryNormal EntryType = iota
	// EntryNoop is appended by every new leader to commit entries from earlier terms.
	EntryNoop
	// EntryConfig carries an encoded ConfChange.
	EntryConfig
)

func (t EntryType) String() string {
	switch t {
	case EntryNormal:
		return "normal"
	case EntryNoop:
		return "noop"
	case EntryConfig:
		return "config"
	}
	return fmt.Sprintf("EntryType(%d)", uint8(t))
}

// Entry is one slot of the replicated log.
type Entry struct {
	Term  uint64
	Index uint64
	Type  EntryType
	Data  []byte
}

// ChangeOp is the kind of a membership change.
type ChangeOp uint8

const (
	// AddNode adds a voter.
	AddNode ChangeOp = iota + 1
	// RemoveNode removes a voter.
	RemoveNode
)

// ConfChange adds or removes exactly one voter. Context is opaque to Raft
// (the server layer uses it to carry the new peer's address).
type ConfChange struct {
	Op      ChangeOp
	Node    NodeID
	Context []byte
}

// Config is the set of voting members, kept sorted.
type Config struct {
	Voters []NodeID
}

// Contains reports whether id is a voter.
func (c Config) Contains(id NodeID) bool {
	_, ok := slices.BinarySearch(c.Voters, id)
	return ok
}

// Quorum is the number of votes that make a majority.
func (c Config) Quorum() int { return len(c.Voters)/2 + 1 }

// Clone returns a deep copy.
func (c Config) Clone() Config { return Config{Voters: slices.Clone(c.Voters)} }

// Apply returns the config after cc.
func (c Config) Apply(cc ConfChange) Config {
	out := c.Clone()
	switch cc.Op {
	case AddNode:
		if !out.Contains(cc.Node) {
			out.Voters = append(out.Voters, cc.Node)
			slices.Sort(out.Voters)
		}
	case RemoveNode:
		out.Voters = slices.DeleteFunc(out.Voters, func(id NodeID) bool { return id == cc.Node })
	}
	return out
}

// NewConfig builds a sorted, de-duplicated config.
func NewConfig(ids ...NodeID) Config {
	v := slices.Clone(ids)
	slices.Sort(v)
	return Config{Voters: slices.Compact(v)}
}

// Snapshot is a compacted prefix of the log plus the application state at Index.
type Snapshot struct {
	Index  uint64
	Term   uint64
	Config Config
	Data   []byte
}

// MsgType is the kind of a Raft message.
type MsgType uint8

const (
	MsgPreVote MsgType = iota + 1
	MsgPreVoteResp
	MsgVote
	MsgVoteResp
	MsgApp
	MsgAppResp
	MsgSnap
	// MsgTimeoutNow asks a follower to start an election at once: the leader
	// sends it to hand leadership over (see Node.TransferLeadership).
	MsgTimeoutNow
)

func (t MsgType) String() string {
	switch t {
	case MsgPreVote:
		return "PreVote"
	case MsgPreVoteResp:
		return "PreVoteResp"
	case MsgVote:
		return "Vote"
	case MsgVoteResp:
		return "VoteResp"
	case MsgApp:
		return "Append"
	case MsgAppResp:
		return "AppendResp"
	case MsgSnap:
		return "Snapshot"
	case MsgTimeoutNow:
		return "TimeoutNow"
	}
	return fmt.Sprintf("MsgType(%d)", uint8(t))
}

// Message is a Raft RPC or its response. Fields unused by a type are zero.
type Message struct {
	Type MsgType
	From NodeID
	To   NodeID
	Term uint64

	// Vote requests: the candidate's last log position.
	LastIndex uint64
	LastTerm  uint64
	// Transfer marks a vote request from a candidate the leader asked to take
	// over (MsgTimeoutNow): voters grant it even though they heard from that
	// leader recently. The log check still applies.
	Transfer bool

	// Append requests.
	PrevIndex uint64
	PrevTerm  uint64
	Entries   []Entry
	Commit    uint64

	// Responses. Reject is true when a vote is refused or an append fails.
	Reject bool
	// MatchIndex: on a successful AppResp, the highest index known to match the leader.
	// On a rejected AppResp, RejectIndex is the PrevIndex that failed and Hint the
	// follower's suggestion for the next probe (last index that could match).
	MatchIndex  uint64
	RejectIndex uint64
	Hint        uint64

	Snapshot *Snapshot
}

// StateType is a node's role.
type StateType uint8

const (
	Follower StateType = iota
	PreCandidate
	Candidate
	Leader
)

func (s StateType) String() string {
	switch s {
	case Follower:
		return "follower"
	case PreCandidate:
		return "pre-candidate"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "unknown"
}

// HardState is the part of the node's state that must survive crashes.
type HardState struct {
	Term     uint64
	VotedFor NodeID
}

// Errors returned by Propose and ProposeConfChange.
var (
	ErrNotLeader       = errors.New("raft: not the leader")
	ErrConfChangeBusy  = errors.New("raft: a membership change is already in progress")
	ErrConfNotReady    = errors.New("raft: leader has not committed an entry in its term yet")
	ErrConfChangeNoop  = errors.New("raft: membership change would not change the config")
	ErrLeaderRemoving  = errors.New("raft: leader is being removed from the cluster")
	ErrCompacted       = errors.New("raft: requested index is compacted")
	ErrSnapshotTooOld  = errors.New("raft: snapshot is older than the current one")
	ErrInvalidSnapshot = errors.New("raft: snapshot index is not applied yet")
	ErrTransferring    = errors.New("raft: leadership transfer in progress")
	ErrTransferTarget  = errors.New("raft: transfer target is not a voter")
)
