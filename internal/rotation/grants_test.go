package rotation

import "testing"

func TestAllocateIntersectsApprovalsBeforeRotation(t *testing.T) {
	ids := []string{"1", "2", "3", "4"}
	grants := map[string]Grant{}
	for _, id := range []string{"1", "3", "4", "5"} {
		grants[id] = Grant{Item: AuthorizedItem{DatasetID: id}, Pools: []string{"agency", "service:" + id}}
	}
	pools := map[string]int{"agency": 2, "service:1": 1, "service:3": 1, "service:4": 1}
	got, err := Allocate(ids, grants, pools, 1, 452, 0)
	if err != nil || len(got) != 2 || got[0].DatasetID != "3" || got[1].DatasetID != "4" || pools["agency"] != 2 {
		t.Fatalf("approval intersection: %v %v", got, err)
	}
	pools["service:4"] = 0
	got, err = Allocate(ids, grants, pools, 1, 452, 0)
	if err != nil || len(got) != 1 || got[0].DatasetID != "3" {
		t.Fatal("bypassed exhausted service")
	}
	if _, err = Allocate(ids, grants, nil, 1, 452, 0); err == nil {
		t.Fatal("accepted unknown pool")
	}
	if got, err = Allocate(ids, nil, nil, 0, 0, 0); err != nil || len(got) != 0 {
		t.Fatal("empty authorization must be a no-op")
	}
}
