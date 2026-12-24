package sim

import (
	"fmt"
	"strings"
)

// Suite is a named set of fixed seeds run with one configuration.
type Suite struct {
	Name      string
	FirstSeed int64
	Count     int
	Configure func(*Config)
}

// CISuites are the fault-injection suites CI runs on every push. The seeds are
// fixed so every run checks exactly the same histories.
var CISuites = []Suite{
	{Name: "3 nodes, kills + partitions + loss", FirstSeed: 1, Count: 1000, Configure: func(c *Config) {}},
	{Name: "5 nodes, kills + partitions + loss", FirstSeed: 10_001, Count: 200, Configure: func(c *Config) { c.Nodes = 5 }},
	{Name: "3 to 5 nodes, plus membership changes", FirstSeed: 20_001, Count: 300, Configure: func(c *Config) { c.Membership = true }},
	{Name: "3 to 5 nodes, membership changes, leadership transfers, duplicated messages", FirstSeed: 30_001, Count: 300, Configure: func(c *Config) {
		c.Membership, c.Transfers, c.Duplicate = true, true, true
	}},
}

// SuiteReport aggregates one suite.
type SuiteReport struct {
	Suite              Suite
	Runs, Failed       int
	KVOps, LockOps     int
	Unknown            int
	Kills, Partitions  int
	Leaders, Snapshots int
	ConfChanges        int
	WatchEvents        int
	Transfers          int
	Duplicated         int
	Failures           []Result
}

// RunSuite runs every seed of a suite.
func RunSuite(su Suite, progress func(Result)) SuiteReport {
	rep := SuiteReport{Suite: su}
	for i := 0; i < su.Count; i++ {
		cfg := DefaultConfig(su.FirstSeed + int64(i))
		su.Configure(&cfg)
		r := Run(cfg)
		rep.Runs++
		rep.KVOps += r.KVOps
		rep.LockOps += r.LockOps
		rep.Unknown += r.Unknown
		rep.Kills += r.Stats.Kills
		rep.Partitions += r.Stats.Partitions
		rep.Leaders += r.Stats.LeaderTerms
		rep.Snapshots += r.Stats.SnapshotsSent
		rep.ConfChanges += r.Stats.ConfChanges
		rep.WatchEvents += r.Stats.WatchEvents
		rep.Transfers += r.Stats.Transfers
		rep.Duplicated += r.Stats.Duplicated
		if !r.OK() {
			rep.Failed++
			rep.Failures = append(rep.Failures, r)
		}
		if progress != nil {
			progress(r)
		}
	}
	return rep
}

// Markdown renders reports as a table (used for the CI job summary).
func Markdown(reps []SuiteReport) string {
	var b strings.Builder
	runs, failed, ops := 0, 0, 0
	b.WriteString("| Suite | Seeds | Runs | Histories checked | Operations | Kills | Partitions | Leaders elected | Snapshots sent | Membership changes | Leadership transfers | Messages duplicated | Failed |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, r := range reps {
		fmt.Fprintf(&b, "| %s | %d to %d | %d | %d | %d | %d | %d | %d | %d | %d | %d | %d | %d |\n",
			r.Suite.Name, r.Suite.FirstSeed, r.Suite.FirstSeed+int64(r.Suite.Count)-1, r.Runs, 2*r.Runs,
			r.KVOps+r.LockOps, r.Kills, r.Partitions, r.Leaders, r.Snapshots, r.ConfChanges, r.Transfers, r.Duplicated, r.Failed)
		runs += r.Runs
		failed += r.Failed
		ops += r.KVOps + r.LockOps
	}
	fmt.Fprintf(&b, "\n**%d runs, %d histories (one key-value and one lock history per run), %d operations checked for linearizability with Porcupine; %d failed.**\n",
		runs, 2*runs, ops, failed)
	for _, r := range reps {
		for _, f := range r.Failures {
			fmt.Fprintf(&b, "\n- %s\n", f.Summary())
			for _, v := range f.Violations {
				fmt.Fprintf(&b, "  - %s\n", v)
			}
			if !f.KV.OK {
				fmt.Fprintf(&b, "  - kv: %s\n", strings.ReplaceAll(f.KV.Detail, "\n", " / "))
			}
			if !f.Locks.OK {
				fmt.Fprintf(&b, "  - locks: %s\n", strings.ReplaceAll(f.Locks.Detail, "\n", " / "))
			}
		}
	}
	return b.String()
}
