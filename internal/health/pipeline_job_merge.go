package health

import (
	"encoding/json"
	"reflect"
	"sort"
	"strings"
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
// linkages. Judgment IDs never participate; excluded metadata such as
// state_name never participates.
func pipelineRecoveryLinksStateKey(rec *PipelineJobJudgment) string {
	links := pipelineRecoveryLinksFor(rec)
	if len(links) == 0 {
		return ""
	}
	keys := make([]string, 0, len(links))
	for _, link := range links {
		copyLink := link
		copyLink.JudgmentID = ""
		raw, _ := json.Marshal(copyLink)
		keys = append(keys, string(raw))
	}
	sort.Strings(keys)
	return strings.Join(keys, "\n")
}

// pipelineExecutionStateSame compares judgment content and recovery linkages
// only; state_name, validity, execution timing metadata, and judgment IDs do
// not create a new state.
func pipelineExecutionStateSame(a, b PipelineJobJudgment) bool {
	if !reflect.DeepEqual(pipelineObservationComparisonOf(&a), pipelineObservationComparisonOf(&b)) {
		return false
	}
	return pipelineRecoveryLinksStateKey(&a) == pipelineRecoveryLinksStateKey(&b)
}

// normalizeExecutionObservations merges equal-content observations that share
// one job, slot, and instant within an execution. Differing contents stay as
// raw observations so conflict detection retains every evidence ID.
func normalizeExecutionObservations(observations []PipelineJobJudgment) []PipelineJobJudgment {
	out := make([]PipelineJobJudgment, 0, len(observations))
	for i := 0; i < len(observations); {
		j := i + 1
		for j < len(observations) &&
			observations[j].ObservedAt.Equal(observations[i].ObservedAt) &&
			observations[j].slotLabelKey() == observations[i].slotLabelKey() {
			j++
		}
		if j-i == 1 {
			out = append(out, observations[i])
		} else {
			merged := mergeSameInstantObservations(observations[i:j])
			if merged.Conflict {
				out = append(out, observations[i:j]...)
			} else {
				out = append(out, merged.Content)
			}
		}
		i = j
	}
	return out
}

// mergePipelineBatchExecutions merges executions whose current observations
// share one instant and equal judgment content into one state. It returns
// false when observation times differ or content conflicts.
func mergePipelineBatchExecutions(executions []pipelineJobExecution, batch []int) (pipelineJobExecution, bool) {
	if len(batch) == 0 {
		return pipelineJobExecution{}, false
	}
	records := make([]PipelineJobJudgment, 0, len(batch))
	observedAt := executions[batch[0]].Current.ObservedAt
	for _, idx := range batch {
		if !executions[idx].Current.ObservedAt.Equal(observedAt) {
			return pipelineJobExecution{}, false
		}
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
