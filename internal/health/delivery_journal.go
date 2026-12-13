package health

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"
)

const (
	deliveryAckSchema       = "datapan.health-delivery-ack.v1"
	maxDeliveryAckLineBytes = 1024
)

var errDeliveryJournalUnavailable = errors.New("delivery journal unavailable")

// DeliveryAcknowledgement is written only after Gatus accepted the summary.
// It retains original observation time without provider targets or rows.
type DeliveryAcknowledgement struct {
	SchemaVersion    string    `json:"schema_version"`
	ProbeID          string    `json:"probe_id"`
	OperationID      string    `json:"operation_id"`
	ObservedAt       time.Time `json:"observed_at"`
	AcceptedAt       time.Time `json:"accepted_at"`
	RegistryRevision string    `json:"registry_revision"`
	PublicReadback   string    `json:"public_readback"`
	AnchorEligible   bool      `json:"anchor_eligible,omitempty"`
}

// DeliveryJournalPath keeps the scheduler reader and its runner's default in sync.
func DeliveryJournalPath(archive, journal string) string {
	if journal == "" {
		return archive + ".deliveries.jsonl"
	}
	return journal
}

func StoreDeliveryAcknowledgement(ctx context.Context, path string, r Receipt, canary Canary) error {
	key := migratedDeliveryKey(canary.OperationID)
	record := DeliveryAcknowledgement{
		SchemaVersion: deliveryAckSchema, ProbeID: r.ProbeID, OperationID: canary.OperationID,
		ObservedAt: r.ObservedAt, AcceptedAt: time.Now().UTC(), RegistryRevision: r.Registry.DatasetRevision,
		PublicReadback: "not_checked",
		AnchorEligible: key != "" && key == canary.GatusEndpointKey && r.Execution.Attempted && r.Execution.CLIVersion != schedulerFallbackCLIVersion,
	}
	raw, err := json.Marshal(record)
	directory := filepath.Dir(path)
	if err != nil || os.MkdirAll(directory, 0750) != nil {
		return errDeliveryJournalUnavailable
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return errDeliveryJournalUnavailable
	}
	defer f.Close() // Closing releases the journal lock.
	if flockExclusiveContext(ctx, f) != nil {
		return errDeliveryJournalUnavailable
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return errDeliveryJournalUnavailable
	}
	raw = append(raw, '\n')
	if n, err := f.Write(raw); err != nil || n != len(raw) || f.Sync() != nil || syncDeliveryJournalDirectory(directory) != nil {
		// Do not leave a visible acknowledgement from a failed append. A torn
		// record surviving an interrupted rollback will fail closed on read.
		_ = f.Truncate(info.Size())
		_ = f.Sync()
		return errDeliveryJournalUnavailable
	}
	return nil
}

func syncDeliveryJournalDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// deliveryAnchorTimes tracks the earliest observation plus the most recent
// times, so a future acknowledgement cannot be hidden behind an older one.
type deliveryAnchorTimes struct {
	earliest, latest, lastOldAcceptance time.Time
}

func (times deliveryAnchorTimes) with(ack DeliveryAcknowledgement) deliveryAnchorTimes {
	if times.earliest.IsZero() || ack.ObservedAt.Before(times.earliest) {
		times.earliest = ack.ObservedAt.UTC()
	}
	if ack.ObservedAt.After(times.latest) {
		times.latest = ack.ObservedAt.UTC()
	}
	if ack.AcceptedAt.After(times.latest) {
		times.latest = ack.AcceptedAt.UTC()
	}
	return times
}

// readDeliveryAnchorTail scans a locked, already synchronized range. Only a
// complete newline-terminated record may advance the cursor.
func readDeliveryAnchorTail(ctx context.Context, input io.Reader, anchors map[string]deliveryAnchorTimes, keys map[string]string, revision string) (int64, error) {
	reader := bufio.NewReaderSize(input, maxDeliveryAckLineBytes)
	var consumed int64
	for {
		if err := ctx.Err(); err != nil {
			return consumed, err
		}
		raw, err := reader.ReadSlice('\n')
		if err == io.EOF && len(raw) == 0 {
			return consumed, nil
		}
		var ack DeliveryAcknowledgement
		if err != nil || !validExactJSON(raw, deliveryAckMember) || decodeStrictJSON(raw, &ack) != nil ||
			ack.SchemaVersion != deliveryAckSchema || !uuidPattern.MatchString(ack.ProbeID) || !catalogOperationIDPattern.MatchString(ack.OperationID) ||
			!commitPattern.MatchString(ack.RegistryRevision) || ack.PublicReadback != "not_checked" || ack.ObservedAt.IsZero() || ack.AcceptedAt.IsZero() ||
			ack.ObservedAt.After(ack.AcceptedAt.Add(receiptClockSkew)) {
			return consumed, errDeliveryJournalUnavailable
		}
		if key, ok := keys[ack.OperationID]; ok {
			times := anchors[key]
			if ack.RegistryRevision == revision {
				if ack.AnchorEligible {
					times = times.with(ack)
				}
			} else if ack.AcceptedAt.After(times.lastOldAcceptance) {
				times.lastOldAcceptance = ack.AcceptedAt.UTC()
			}
			anchors[key] = times
		}
		consumed += int64(len(raw))
	}
}

func deliveryAckMember(key string) bool {
	switch key {
	case "schema_version", "probe_id", "operation_id", "observed_at", "accepted_at", "registry_revision", "public_readback", "anchor_eligible":
		return true
	default:
		return false
	}
}
