package sim

import (
	"os"
	"testing"
)

// TestFaultInjection runs the fixed-seed CI suites (the first 20 seeds of
// each in -short mode). Set RAFTKEEP_REPORT to a file path to also write the
// Markdown summary there. CI runs the full suites with "raftkeep check".
func TestFaultInjection(t *testing.T) {
	var reps []SuiteReport
	for _, su := range CISuites {
		if testing.Short() {
			su.Count = min(su.Count, 20)
		}
		rep := RunSuite(su, nil)
		reps = append(reps, rep)
		for _, f := range rep.Failures {
			t.Errorf("%s: %s", su.Name, f.Summary())
			for _, v := range f.Violations {
				t.Errorf("  %s", v)
			}
			if !f.KV.OK {
				t.Errorf("  kv: %s", f.KV.Detail)
			}
			if !f.Locks.OK {
				t.Errorf("  locks: %s", f.Locks.Detail)
			}
		}
	}
	md := Markdown(reps)
	t.Log("\n" + md)
	if path := os.Getenv("RAFTKEEP_REPORT"); path != "" {
		if err := os.WriteFile(path, []byte(md), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDeterministicReplay(t *testing.T) {
	cfg := DefaultConfig(42)
	cfg.Membership = true
	run := func() string {
		s := New(cfg)
		s.Advance(cfg.WorkloadMs)
		return s.fingerprint()
	}
	if a, b := run(), run(); a != b {
		t.Fatal("the same seed produced two different runs")
	}
}

func TestHealthyClusterCompletesEverything(t *testing.T) {
	cfg := DefaultConfig(7)
	cfg.Faults = false
	r := Run(cfg)
	if !r.OK() || r.Unknown != 0 || r.KVOps < 100 {
		t.Fatalf("healthy run: %s %v", r.Summary(), r.Violations)
	}
	if r.Stats.LeaderTerms != 1 {
		t.Fatalf("a healthy cluster should elect one leader, got %d", r.Stats.LeaderTerms)
	}
}
