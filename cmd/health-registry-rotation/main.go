// Command health-registry-rotation previews a candidate slice, never a request grant.
package main

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/StatPan/datapan-health/internal/rotation"
)

//go:embed approval-map.csv
var inventory []byte

const inventoryDigest = "40c67929d3d4c2df2fe4ce8473daf5b96ac13b35cc8ab1763a889453bbb5eda5"

type preview struct {
	Schema           string   `json:"schema_version"`
	RegistryRevision string   `json:"registry_revision"`
	RegistrySHA      string   `json:"source_registry_sha256"`
	ManifestSHA      string   `json:"operation_manifest_sha256"`
	ListSHA          string   `json:"list_sha256"`
	ShadowSHA        string   `json:"shadow_sha256"`
	InventorySHA     string   `json:"inventory_sha256"`
	PopulationSHA    string   `json:"population_sha256"`
	Population       int      `json:"population"`
	Cursor           uint64   `json:"cursor"`
	DailyQuota       int      `json:"daily_quota"`
	Charged          int      `json:"charged"`
	DailyTarget      int      `json:"daily_target"`
	ExecutionAllowed bool     `json:"execution_allowed"`
	DatasetIDs       []string `json:"dataset_ids"`
}

func digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func plan(data []byte, cursor uint64) (preview, error) {
	if digest(data) != inventoryDigest {
		return preview{}, errors.New("unreviewed approval map")
	}
	rows, err := csv.NewReader(bytes.NewReader(data)).ReadAll()
	if err != nil || len(rows) != 7426 || len(rows[0]) != 8 {
		return preview{}, errors.New("invalid approval map")
	}
	ids := make([]string, 0, len(rows)-1)
	for _, row := range rows[1:] {
		if row[3] != "1" || row[4] != "0" || row[5] != "data_go_kr" || row[6] != "org:"+row[1] || row[7] != "0" {
			return preview{}, errors.New("unexpected allocation")
		}
		ids = append(ids, row[0])
	}
	// This is a *hypothetical* daily capacity, not the real (zero) allocation.
	const target = rotation.DailyTarget
	selected, err := rotation.Select(ids, cursor, target, 0)
	if err != nil {
		return preview{}, err
	}
	return preview{
		Schema:           "datapan.health-registry-rotation-plan.v1",
		RegistryRevision: "a22ff041959deeee4a72353d0118e3394a7552f7",
		RegistrySHA:      "6eb07efbbfa345b0a21ede2ac0a75f3795f8ea3c12781fffc25604d389e719f9",
		ManifestSHA:      "b0a3df9ac4470ce81756be30e022e11c6f88fe1a2ae6477dd0b3e3ea539d041e",
		ListSHA:          "2d8bf58152f04171b963f546b152a773d77902a54a85e718f8c95f9380409d3f",
		ShadowSHA:        "c9f43208fd1879b364984e3dc2a306ec5897e083801982e45ee015fdf8974fe0",
		InventorySHA:     inventoryDigest,
		PopulationSHA:    digest([]byte(strings.Join(ids, "\n") + "\n")),
		Population:       len(ids),
		Cursor:           cursor,
		DailyTarget:      target,
		DatasetIDs:       selected,
	}, nil
}

func run(args []string, w io.Writer) error {
	flags := flag.NewFlagSet("preview", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	cursor := flags.Uint64("cursor", 0, "absolute service offset")
	if flags.Parse(args) != nil || flags.NArg() != 0 {
		return errors.New("expected only -cursor UINT64")
	}
	p, err := plan(inventory, *cursor)
	if err != nil {
		return err
	}
	return json.NewEncoder(w).Encode(p)
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "offline rotation preview failed")
		os.Exit(1)
	}
}
