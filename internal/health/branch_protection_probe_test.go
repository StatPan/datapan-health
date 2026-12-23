package health

import "testing"

func TestIntentionalBranchProtectionFail(t *testing.T) {
	t.Fatal("intentional failure to verify branch protection blocks merge")
}
