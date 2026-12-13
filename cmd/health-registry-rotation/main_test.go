package main

import (
	"bytes"
	"testing"
)

func TestReviewedPopulationCycle(t *testing.T) {
	seen := map[string]bool{}
	for day := 0; day < 17; day++ {
		p, err := plan(inventory, uint64(452*day))
		if err != nil || p.Population != 7425 || p.PopulationSHA != "234c64d516ec20f8120ca3b3bfb1b43888bed65e05ee145d77ebb79c77d0eb21" || len(p.DatasetIDs) != 452 || p.ExecutionAllowed || p.DailyQuota != 0 || p.Charged != 0 {
			t.Fatalf("invalid preview at day %d: %v", day, err)
		}
		daily := map[string]bool{}
		for i, id := range p.DatasetIDs {
			if daily[id] || (day*452+i < 7425 && seen[id]) {
				t.Fatal("premature duplicate")
			}
			daily[id], seen[id] = true, true
		}
	}
	if len(seen) != 7425 {
		t.Fatal("incomplete rotation")
	}
}

func TestNoLiveOrUnreviewedInput(t *testing.T) {
	if _, err := plan(inventory[1:], 0); err == nil {
		t.Fatal("accepted tampered map")
	}
	var a, b bytes.Buffer
	for _, args := range [][]string{{"-execute"}, {"-quota", "452"}, {"-cursor", "-1"}, {"extra"}} {
		if run(args, &a) == nil || a.Len() != 0 {
			t.Fatal("unsafe arguments accepted")
		}
	}
	if run(nil, &a) != nil || run([]string{"-cursor", "0"}, &b) != nil || a.Len() == 0 || !bytes.Equal(a.Bytes(), b.Bytes()) {
		t.Fatal("non-deterministic preview")
	}
}
