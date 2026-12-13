package health

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"
)

const (
	DeliveryAnchorsPath   = "/delivery-anchors"
	deliveryAnchorsSchema = "datapan.health-delivery-anchors.v1"
)

// DeliveryAnchor is only a cutover boundary. It does not claim that a given
// Gatus row is the same observation as its corresponding journal entry.
type DeliveryAnchor struct {
	EndpointKey string    `json:"endpoint_key"`
	ObservedAt  time.Time `json:"observed_at"`
}

type DeliveryAnchors struct {
	SchemaVersion    string           `json:"schema_version"`
	RegistryRevision string           `json:"registry_revision"`
	Anchors          []DeliveryAnchor `json:"anchors"`
}

func migratedDeliveryKey(operationID string) string {
	switch operationID {
	case "dpr-op-00000004":
		return "public-data_private-resource-services"
	case "dpr-op-00000007":
		return "public-data_weather-nearby-realtime"
	default:
		return ""
	}
}

func configuredMigratedKeys(config CanaryConfig) map[string]string {
	keys := make(map[string]string, 2)
	for _, canary := range config.Canaries {
		if key := migratedDeliveryKey(canary.OperationID); key != "" && key == canary.GatusEndpointKey {
			keys[canary.OperationID] = key
		}
	}
	return keys
}

// DeliveryAnchorJournal is a scheduler-owned, incremental view of the private
// append-only journal. The cursor is only an optimization; restart replays the
// durable evidence from byte zero. A failed read never returns a cached anchor.
type DeliveryAnchorJournal struct {
	path, revision string
	keys           map[string]string
	readMu         sync.Mutex
	info           os.FileInfo
	offset         int64
	anchors        map[string]deliveryAnchorTimes
}

func NewDeliveryAnchorJournal(path string, config CanaryConfig) *DeliveryAnchorJournal {
	return &DeliveryAnchorJournal{path: path, revision: config.ConsumptionProvenance.RegistryDatasetRevision, keys: configuredMigratedKeys(config)}
}

func (j *DeliveryAnchorJournal) Snapshot(ctx context.Context, now time.Time) (DeliveryAnchors, error) {
	if now.IsZero() || !commitPattern.MatchString(j.revision) {
		return DeliveryAnchors{}, errDeliveryJournalUnavailable
	}
	document := DeliveryAnchors{SchemaVersion: deliveryAnchorsSchema, RegistryRevision: j.revision, Anchors: []DeliveryAnchor{}}
	if len(j.keys) == 0 {
		return document, nil
	}
	if !j.readMu.TryLock() {
		return DeliveryAnchors{}, errDeliveryJournalUnavailable
	}
	defer j.readMu.Unlock()
	file, err := os.OpenFile(j.path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if errors.Is(err, os.ErrNotExist) {
		j.reset()
		return document, nil
	}
	if err != nil {
		return DeliveryAnchors{}, errDeliveryJournalUnavailable
	}
	defer file.Close()
	if flockExclusiveContext(ctx, file) != nil {
		return DeliveryAnchors{}, errDeliveryJournalUnavailable
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return DeliveryAnchors{}, errDeliveryJournalUnavailable
	}
	if j.info == nil || !os.SameFile(info, j.info) || info.Size() < j.info.Size() || (info.Size() == j.info.Size() && !info.ModTime().Equal(j.info.ModTime())) {
		j.reset()
	}
	if info.Size() > j.offset {
		// An interrupted writer could have left a complete but unsynced line.
		// Synchronize the file and directory under the writer's lock before
		// admitting recovered bytes; a torn line never qualifies.
		if file.Sync() != nil || syncDeliveryJournalDirectory(filepath.Dir(j.path)) != nil {
			return DeliveryAnchors{}, errDeliveryJournalUnavailable
		}
		consumed, err := readDeliveryAnchorTail(ctx, io.NewSectionReader(file, j.offset, info.Size()-j.offset), j.anchors, j.keys, j.revision)
		j.offset += consumed
		j.info = info
		if err != nil {
			return DeliveryAnchors{}, errDeliveryJournalUnavailable
		}
	}
	j.info = info
	for key, times := range j.anchors {
		if !times.earliest.IsZero() && !times.latest.After(now) && (times.lastOldAcceptance.IsZero() || times.lastOldAcceptance.Before(times.earliest)) {
			document.Anchors = append(document.Anchors, DeliveryAnchor{EndpointKey: key, ObservedAt: times.earliest})
		}
	}
	slices.SortFunc(document.Anchors, func(a, b DeliveryAnchor) int {
		if a.EndpointKey < b.EndpointKey {
			return -1
		}
		if a.EndpointKey > b.EndpointKey {
			return 1
		}
		return 0
	})
	return document, nil
}

func (j *DeliveryAnchorJournal) reset() {
	j.info = nil
	j.offset = 0
	j.anchors = make(map[string]deliveryAnchorTimes, 2)
}
