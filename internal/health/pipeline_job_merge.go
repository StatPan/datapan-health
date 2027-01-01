package health

import (
	"encoding/json"
	"reflect"
	"sort"
	"strings"
	"time"
)

// pipelineMergedRecoveryLink preserves one recovery linkage from an
// observation in a same-instant merged batch. ExecutionID is the execution
// flow_run_id of the observation that carried the linkage, so linkage
// validation can still compare recovery_execution_id with the observation
// it came from after observations from different executions are merged.
type pipelineMergedRecoveryLink struct {
	Recovery    PipelineJobRecovery
	ExecutionID string
	JudgmentID  string
}

type pipelineMergedMetadata struct {
	JudgmentIDs   []string
	ExecutionIDs  []string
	RecoveryLinks []pipelineMergedRecoveryLink
}

type pipelineMergedBatch struct {
	Content       PipelineJobJudgment
	JudgmentIDs   []string
	ExecutionIDs  []string
	RecoveryLinks []pipelineMergedRecoveryLink
	Conflict      bool
}

func pipelineRecoveryLinkKey(link pipelineMergedRecoveryLink) string {
	raw, _ := json.Marshal(link)
	return string(raw)
}

func pipelineRecoveryLinksFor(rec *PipelineJobJudgment) []pipelineMergedRecoveryLink {
	if rec == nil {
		return nil
	}
	if rec.merged != nil {
		return append([]pipelineMergedRecoveryLink(nil), rec.merged.RecoveryLinks...)
	}
	if rec.Recovery == nil {
		return nil
	}
	return []pipelineMergedRecoveryLink{{
		Recovery:    *rec.Recovery,
		ExecutionID: rec.Execution.FlowRunID,
		JudgmentID:  rec.JudgmentID,
	}}
}

func pipelineRecordJudgmentIDs(rec *PipelineJobJudgment) []string {
	if rec == nil {
		return nil
	}
	if rec.merged != nil {
		return append([]string(nil), rec.merged.JudgmentIDs...)
	}
	if rec.JudgmentID == "" {
		return nil
	}
	return []string{rec.JudgmentID}
}

func pipelineRecordExecutionIDs(rec *PipelineJobJudgment) []string {
	if rec == nil {
		return nil
	}
	if rec.merged != nil {
		return append([]string(nil), rec.merged.ExecutionIDs...)
	}
	if rec.Execution.FlowRunID == "" {
		return nil
	}
	return []string{rec.Execution.FlowRunID}
}

func pipelineCanonicalObservationKey(record PipelineJobJudgment) string {
	copyRecord := record
	copyRecord.JudgmentID = ""
	copyRecord.Previous = nil
	copyRecord.merged = nil
	raw, err := json.Marshal(copyRecord)
	if err != nil {
		return ""
	}
	return string(raw)
}

// mergeSameInstantObservations merges observations from one job, slot, and
// instant into one state. All comparison content must be equal; any content
// difference is a conflict. Identifiers, execution identifiers, and every
// recovery linkage are preserved in deterministic sorted lists. The merge is
// input-order independent and idempotent, including when the same observation
// is repeated.
func mergeSameInstantObservations(records []PipelineJobJudgment) pipelineMergedBatch {
	considered := make([]PipelineJobJudgment, 0, len(records))
	for i := range records {
		if records[i].isCheckOnlyObservation() {
			continue
		}
		considered = append(considered, records[i])
	}
	if len(considered) == 0 {
		return pipelineMergedBatch{}
	}

	judgmentSet := map[string]bool{}
	executionSet := map[string]bool{}
	linkSet := map[string]pipelineMergedRecoveryLink{}
	for i := range considered {
		rec := &considered[i]
		for _, id := range pipelineRecordJudgmentIDs(rec) {
			if id != "" {
				judgmentSet[id] = true
			}
		}
		for _, id := range pipelineRecordExecutionIDs(rec) {
			if id != "" {
				executionSet[id] = true
			}
		}
		for _, link := range pipelineRecoveryLinksFor(rec) {
			linkSet[pipelineRecoveryLinkKey(link)] = link
		}
	}
	judgmentIDs := make([]string, 0, len(judgmentSet))
	for id := range judgmentSet {
		judgmentIDs = append(judgmentIDs, id)
	}
	sort.Strings(judgmentIDs)
	executionIDs := make([]string, 0, len(executionSet))
	for id := range executionSet {
		executionIDs = append(executionIDs, id)
	}
	sort.Strings(executionIDs)
	linkKeys := make([]string, 0, len(linkSet))
	for key := range linkSet {
		linkKeys = append(linkKeys, key)
	}
	sort.Strings(linkKeys)
	recoveryLinks := make([]pipelineMergedRecoveryLink, 0, len(linkKeys))
	for _, key := range linkKeys {
		recoveryLinks = append(recoveryLinks, linkSet[key])
	}

	conflict := false
	reference := pipelineObservationComparisonOf(&considered[0])
	for i := 1; i < len(considered); i++ {
		if !reflect.DeepEqual(reference, pipelineObservationComparisonOf(&considered[i])) {
			conflict = true
			break
		}
	}
	if conflict {
		return pipelineMergedBatch{
			JudgmentIDs:   judgmentIDs,
			ExecutionIDs:  executionIDs,
			RecoveryLinks: recoveryLinks,
			Conflict:      true,
		}
	}

	representative := considered[0]
	representativeKey := pipelineCanonicalObservationKey(considered[0])
	for i := 1; i < len(considered); i++ {
		key := pipelineCanonicalObservationKey(considered[i])
		if key < representativeKey {
			representative = considered[i]
			representativeKey = key
		}
	}
	content := representative
	content.merged = nil
	content.Validity = mergeWorstValidity(considered)
	content.Schedule = mergeWorstSchedule(considered)
	if len(judgmentIDs) > 0 {
		content.JudgmentID = judgmentIDs[0]
	} else {
		content.JudgmentID = ""
	}
	if len(executionIDs) > 0 {
		content.Execution.FlowRunID = executionIDs[0]
	}
	if len(recoveryLinks) > 0 {
		recovery := recoveryLinks[0].Recovery
		content.Recovery = &recovery
	} else {
		content.Recovery = nil
	}
	content.merged = &pipelineMergedMetadata{
		JudgmentIDs:   judgmentIDs,
		ExecutionIDs:  executionIDs,
		RecoveryLinks: recoveryLinks,
	}
	return pipelineMergedBatch{
		Content:       content,
		JudgmentIDs:   judgmentIDs,
		ExecutionIDs:  executionIDs,
		RecoveryLinks: recoveryLinks,
	}
}

// pipelineRecoveryLinksStateKey is the state-equality signature for recovery
// linkages: a deduplicated set of semantic linkages. Judgment IDs and the
// number of duplicate retransmissions never participate; excluded metadata
// such as state_name never participates either.
func pipelineRecoveryLinksStateKey(rec *PipelineJobJudgment) string {
	links := pipelineRecoveryLinksFor(rec)
	if len(links) == 0 {
		return ""
	}
	keySet := map[string]bool{}
	for _, link := range links {
		copyLink := link
		copyLink.JudgmentID = ""
		raw, _ := json.Marshal(copyLink)
		keySet[string(raw)] = true
	}
	keys := make([]string, 0, len(keySet))
	for key := range keySet {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return strings.Join(keys, "\n")
}

// pipelineVerdictMetadataKey covers excluded-from-comparison fields that
// still participate in judgment (validity expiry and schedule lifecycle).
// state_name, timing metadata, and identifiers are deliberately absent.
func pipelineVerdictMetadataKey(rec *PipelineJobJudgment) string {
	validity := rec.Validity
	if validity.FreshnessValidUntil != nil {
		v := validity.FreshnessValidUntil.UTC()
		validity.FreshnessValidUntil = &v
	}
	if validity.NextScheduledAt != nil {
		v := validity.NextScheduledAt.UTC()
		validity.NextScheduledAt = &v
	}
	schedule := rec.Schedule
	if schedule.ActivatedAt != nil {
		v := schedule.ActivatedAt.UTC()
		schedule.ActivatedAt = &v
	}
	raw, _ := json.Marshal(struct {
		Validity PipelineJobValidity
		Schedule PipelineJobSchedule
	}{Validity: validity, Schedule: schedule})
	return string(raw)
}

// pipelineObservationStateEquivalent reports whether two observations from
// one execution represent the same state: equal comparison content, equal
// recovery-link set, and equal verdict-relevant validity/schedule metadata.
func pipelineObservationStateEquivalent(a, b *PipelineJobJudgment) bool {
	if a == nil || b == nil {
		return a == b
	}
	if !reflect.DeepEqual(pipelineObservationComparisonOf(a), pipelineObservationComparisonOf(b)) {
		return false
	}
	if pipelineRecoveryLinksStateKey(a) != pipelineRecoveryLinksStateKey(b) {
		return false
	}
	return pipelineVerdictMetadataKey(a) == pipelineVerdictMetadataKey(b)
}

// pipelineObservationContentMetadataEquivalent compares judgment content and
// verdict-relevant metadata (validity/schedule) while ignoring identity,
// display name, and recovery-link set. It is used to confirm that a later
// success observation with rejected linkage has the same judgment content as
// an already confirmed recovery.
func pipelineObservationContentMetadataEquivalent(a, b *PipelineJobJudgment) bool {
	if a == nil || b == nil {
		return a == b
	}
	if !reflect.DeepEqual(pipelineObservationComparisonOf(a), pipelineObservationComparisonOf(b)) {
		return false
	}
	return pipelineVerdictMetadataKey(a) == pipelineVerdictMetadataKey(b)
}

// pipelineExecutionStateSame compares judgment content, recovery-link set,
// and verdict-relevant validity/schedule metadata; state_name, execution
// timing metadata, and judgment IDs never create a new state.
func pipelineExecutionStateSame(a, b PipelineJobJudgment) bool {
	return pipelineObservationStateEquivalent(&a, &b)
}

// mergeWorstValidity evaluates every observation's validity independently
// and keeps the more conservative expiry: missing expiry remains missing and
// otherwise the earliest expiry wins. It never chooses one representative by
// state_name or judgment ID.
func mergeWorstValidity(records []PipelineJobJudgment) PipelineJobValidity {
	if len(records) == 0 {
		return PipelineJobValidity{}
	}
	out := records[0].Validity
	sawNil := false
	hasExpiry := false
	var earliest time.Time
	minGrace := int64(0)
	hasGrace := false
	var earliestNext time.Time
	hasNext := false
	for i := range records {
		v := records[i].Validity
		if v.FreshnessValidUntil == nil {
			sawNil = true
		} else if !hasExpiry || v.FreshnessValidUntil.Before(earliest) {
			earliest = v.FreshnessValidUntil.UTC()
			hasExpiry = true
		}
		if v.GraceSeconds != nil && (!hasGrace || *v.GraceSeconds < minGrace) {
			minGrace = *v.GraceSeconds
			hasGrace = true
		}
		if v.NextScheduledAt != nil && (!hasNext || v.NextScheduledAt.Before(earliestNext)) {
			earliestNext = v.NextScheduledAt.UTC()
			hasNext = true
		}
	}
	if sawNil {
		out.FreshnessValidUntil = nil
	} else if hasExpiry {
		expiry := earliest
		out.FreshnessValidUntil = &expiry
	}
	if hasGrace {
		grace := minGrace
		out.GraceSeconds = &grace
	}
	if hasNext {
		next := earliestNext
		out.NextScheduledAt = &next
	}
	return out
}

// mergeWorstSchedule evaluates excluded schedule metadata conservatively.
// An activated schedule is retained over paused, and activation start keeps
// the wider (nil or earlier) expected-slot range so no expected slot is hidden.
func mergeWorstSchedule(records []PipelineJobJudgment) PipelineJobSchedule {
	if len(records) == 0 {
		return PipelineJobSchedule{}
	}
	out := records[0].Schedule
	hasActivated := false
	hasPaused := false
	anyNilActivated := false
	hasActivatedAt := false
	var earliestActivated time.Time
	for i := range records {
		s := records[i].Schedule
		switch s.Lifecycle {
		case pipelineLifecycleActivated:
			hasActivated = true
		case pipelineLifecycleRegisteredPaused:
			hasPaused = true
		}
		if s.ActivatedAt == nil {
			anyNilActivated = true
		} else if !hasActivatedAt || s.ActivatedAt.Before(earliestActivated) {
			earliestActivated = s.ActivatedAt.UTC()
			hasActivatedAt = true
		}
	}
	if hasActivated {
		out.Lifecycle = pipelineLifecycleActivated
	} else if hasPaused {
		out.Lifecycle = pipelineLifecycleRegisteredPaused
	}
	if anyNilActivated || !hasActivatedAt {
		out.ActivatedAt = nil
	} else {
		activated := earliestActivated
		out.ActivatedAt = &activated
	}
	return out
}

// appendObservationEvidence adds a retransmission's judgment/execution IDs
// and linkage evidence without changing the retained observation's content,
// time, validity, recovery-link set, or state.
func appendObservationEvidence(target *PipelineJobJudgment, extra PipelineJobJudgment) {
	if target == nil {
		return
	}
	idSet := map[string]bool{}
	execSet := map[string]bool{}
	linkSet := map[string]pipelineMergedRecoveryLink{}
	for _, rec := range []*PipelineJobJudgment{target, &extra} {
		for _, id := range pipelineRecordJudgmentIDs(rec) {
			if id != "" {
				idSet[id] = true
			}
		}
		for _, id := range pipelineRecordExecutionIDs(rec) {
			if id != "" {
				execSet[id] = true
			}
		}
		for _, link := range pipelineRecoveryLinksFor(rec) {
			linkSet[pipelineRecoveryLinkKey(link)] = link
		}
	}
	ids := make([]string, 0, len(idSet))
	for id := range idSet {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	execs := make([]string, 0, len(execSet))
	for id := range execSet {
		execs = append(execs, id)
	}
	sort.Strings(execs)
	linkKeys := make([]string, 0, len(linkSet))
	for key := range linkSet {
		linkKeys = append(linkKeys, key)
	}
	sort.Strings(linkKeys)
	links := make([]pipelineMergedRecoveryLink, 0, len(linkKeys))
	for _, key := range linkKeys {
		links = append(links, linkSet[key])
	}
	target.merged = &pipelineMergedMetadata{
		JudgmentIDs:   ids,
		ExecutionIDs:  execs,
		RecoveryLinks: links,
	}
}

// normalizeExecutionObservations first removes retransmissions at the front:
// an observation whose comparison content, recovery-link set, and
// verdict-relevant metadata equal the execution's preceding state is not a new
// observation. Only its judgment/evidence IDs are added; it never changes the
// effective time, transition list, or same-instant grouping. Remaining
// observations sharing one job, slot, and instant are then merged (equal
// content) or kept raw (differing content) for conflict evidence.
func normalizeExecutionObservations(observations []PipelineJobJudgment) []PipelineJobJudgment {
	out := make([]PipelineJobJudgment, 0, len(observations))
	priorBySlot := map[string]int{}
	for i := 0; i < len(observations); {
		j := i + 1
		for j < len(observations) &&
			observations[j].ObservedAt.Equal(observations[i].ObservedAt) &&
			observations[j].slotLabelKey() == observations[i].slotLabelKey() {
			j++
		}
		group := observations[i:j]
		slotKey := group[0].slotLabelKey()
		prevIndex, hasPrev := priorBySlot[slotKey]
		newGroup := make([]PipelineJobJudgment, 0, len(group))
		for k := range group {
			rec := group[k]
			if hasPrev && pipelineObservationStateEquivalent(&out[prevIndex], &rec) {
				appendObservationEvidence(&out[prevIndex], rec)
				continue
			}
			newGroup = append(newGroup, rec)
		}
		if len(newGroup) == 1 {
			out = append(out, newGroup[0])
			priorBySlot[slotKey] = len(out) - 1
		} else if len(newGroup) > 1 {
			merged := mergeSameInstantObservations(newGroup)
			if merged.Conflict {
				out = append(out, newGroup...)
			} else {
				out = append(out, merged.Content)
			}
			priorBySlot[slotKey] = len(out) - 1
		}
		i = j
	}
	return out
}

// mergePipelineBatchExecutions merges executions in the same effective-time
// batch whose current observations have equal judgment content into one
// state. Retransmissions were removed before batching, so the batch is decided
// only by first effective time, never re-split by raw observation time.
func mergePipelineBatchExecutions(executions []pipelineJobExecution, batch []int) (pipelineJobExecution, bool) {
	if len(batch) == 0 {
		return pipelineJobExecution{}, false
	}
	records := make([]PipelineJobJudgment, 0, len(batch))
	for _, idx := range batch {
		records = append(records, *executions[idx].Current)
	}
	merged := mergeSameInstantObservations(records)
	if merged.Conflict {
		return pipelineJobExecution{}, false
	}
	ordered := append([]int(nil), batch...)
	sort.SliceStable(ordered, func(i, j int) bool {
		return executions[ordered[i]].Key < executions[ordered[j]].Key
	})
	keys := make([]string, 0, len(ordered))
	observations := make([]PipelineJobJudgment, 0)
	for _, idx := range ordered {
		keys = append(keys, executions[idx].Key)
		observations = append(observations, executions[idx].Observations...)
	}
	content := merged.Content
	return pipelineJobExecution{
		Key:                  "merged:" + strings.Join(keys, "|"),
		ExecutionID:          content.Execution.FlowRunID,
		Current:              &content,
		EffectiveObservation: &content,
		EffectiveAt:          executions[batch[0]].EffectiveAt,
		Observations:         observations,
		sourceExecutionCount: len(batch),
	}, true
}

func pipelineExecutionSourceCount(executions []pipelineJobExecution) int {
	count := 0
	for i := range executions {
		if executions[i].sourceExecutionCount > 0 {
			count += executions[i].sourceExecutionCount
		} else {
			count++
		}
	}
	return count
}
