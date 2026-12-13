package rotation

import "errors"

// Grant is a single service's already-reviewed binding. Pools are the actual
// shared limits confirmed by Infra, not agency guesses from the inquiry CSV.
type Grant struct {
	Item  AuthorizedItem
	Pools []string
}

// Allocate intersects the catalogue with explicit service grants before rotating.
// Remaining caps are supplied by the single quota owner after earlier charges.
// Stop at the first depleted pool rather than silently advancing the cursor.
// This does not persist or reserve quota; the owner must do that before Execute.
func Allocate(catalogue []string, approved map[string]Grant, remaining map[string]int, cursor uint64, dailyQuota, charged int) ([]AuthorizedItem, error) {
	if len(approved) == 0 {
		return nil, nil
	}
	var eligible []string
	for _, id := range catalogue {
		grant, ok := approved[id]
		if !ok {
			continue
		}
		if grant.Item.DatasetID != id || len(grant.Pools) == 0 {
			return nil, errors.New("incomplete service grant")
		}
		eligible = append(eligible, id)
	}
	if len(eligible) == 0 {
		return nil, nil
	}
	selected, err := Select(eligible, cursor, dailyQuota, charged)
	if err != nil {
		return nil, err
	}
	reserved := make(map[string]int)
	var result []AuthorizedItem
	for _, id := range selected {
		grant := approved[id]
		unique := make(map[string]bool)
		for _, pool := range grant.Pools {
			limit, ok := remaining[pool]
			if pool == "" || !ok || limit < 0 || unique[pool] {
				return nil, errors.New("invalid shared allocation")
			}
			unique[pool] = true
			if reserved[pool] >= limit {
				return result, nil
			}
			reserved[pool]++
		}
		result = append(result, grant.Item)
	}
	return result, nil
}
