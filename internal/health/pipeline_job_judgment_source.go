package health

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	DefaultPipelineJobJudgmentRelation = "dataops.pipeline_job_judgments"
	maxPipelineJobJudgmentFileBytes    = 16 * 1024 * 1024
	pipelineJobSourceQueryTimeout      = 5 * time.Second
)

var pipelineJudgmentRelationPattern = regexp.MustCompile(`^[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*$`)

// PipelineJobJudgmentSource loads append-only job-level judgments. The
// production source is read-only PostgreSQL; the file/static sources support
// local tests and offline review without any database connection.
type PipelineJobJudgmentSource interface {
	LoadFreshness(ctx context.Context, now time.Time) ([]PipelineJobJudgment, error)
	LoadHistory(ctx context.Context, query PipelineJobHistoryQuery) ([]PipelineJobJudgment, error)
}

type StaticPipelineJobJudgmentSource struct {
	Records []PipelineJobJudgment
	Err     error
}

func (s *StaticPipelineJobJudgmentSource) LoadFreshness(_ context.Context, _ time.Time) ([]PipelineJobJudgment, error) {
	if s.Err != nil {
		return nil, s.Err
	}
	return append([]PipelineJobJudgment(nil), s.Records...), nil
}

func (s *StaticPipelineJobJudgmentSource) LoadHistory(_ context.Context, _ PipelineJobHistoryQuery) ([]PipelineJobJudgment, error) {
	if s.Err != nil {
		return nil, s.Err
	}
	return append([]PipelineJobJudgment(nil), s.Records...), nil
}

type FilePipelineJobJudgmentSource struct {
	Path string
}

func NewFilePipelineJobJudgmentSource(path string) *FilePipelineJobJudgmentSource {
	return &FilePipelineJobJudgmentSource{Path: path}
}

func (s *FilePipelineJobJudgmentSource) load() ([]PipelineJobJudgment, error) {
	if s == nil || strings.TrimSpace(s.Path) == "" {
		return nil, ErrPipelineJudgmentUnavailable
	}
	info, err := os.Stat(s.Path)
	if err != nil || info.IsDir() || info.Size() > maxPipelineJobJudgmentFileBytes {
		return nil, ErrPipelineJudgmentUnavailable
	}
	raw, err := os.ReadFile(s.Path)
	if err != nil {
		return nil, ErrPipelineJudgmentUnavailable
	}
	var rows []json.RawMessage
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&rows); err != nil {
		return nil, pipelineJudgmentInvalid("invalid_fixture_array")
	}
	records := make([]PipelineJobJudgment, 0, len(rows))
	for _, row := range rows {
		record, err := ParsePipelineJobJudgmentJSON(row)
		if err != nil {
			return nil, ErrPipelineJobJudgmentInvalid
		}
		records = append(records, *record)
	}
	sort.SliceStable(records, func(i, j int) bool {
		if !records[i].ObservedAt.Equal(records[j].ObservedAt) {
			return records[i].ObservedAt.Before(records[j].ObservedAt)
		}
		return records[i].JudgmentID < records[j].JudgmentID
	})
	return records, nil
}

func (s *FilePipelineJobJudgmentSource) LoadFreshness(_ context.Context, _ time.Time) ([]PipelineJobJudgment, error) {
	return s.load()
}

func (s *FilePipelineJobJudgmentSource) LoadHistory(_ context.Context, _ PipelineJobHistoryQuery) ([]PipelineJobJudgment, error) {
	return s.load()
}

type pipelineJobJudgmentRow struct {
	JudgmentID string
	Job        string
	Domain     string
	Slot       string
	ObservedAt time.Time
	Judgment   []byte
}

func validatePipelineJudgmentRelation(relation string) (string, error) {
	relation = strings.TrimSpace(relation)
	if !pipelineJudgmentRelationPattern.MatchString(relation) {
		return "", pipelineJudgmentInvalid("invalid_relation")
	}
	return relation, nil
}

func parsePipelineJobJudgmentRow(row pipelineJobJudgmentRow) (*PipelineJobJudgment, error) {
	record, err := ParsePipelineJobJudgmentJSON(row.Judgment)
	if err != nil {
		return nil, ErrPipelineJobJudgmentInvalid
	}
	if record.JudgmentID != row.JudgmentID || record.Job != row.Job ||
		record.Domain != row.Domain || record.Slot != row.Slot ||
		!record.ObservedAt.Equal(row.ObservedAt.UTC()) {
		return nil, pipelineJudgmentInvalid("row_column_mismatch")
	}
	return record, nil
}

func allScheduledJobNames() []string {
	jobs := make([]string, 0, len(pipelineScheduledJobDefinitions))
	for job := range pipelineScheduledJobDefinitions {
		jobs = append(jobs, job)
	}
	sort.Strings(jobs)
	return jobs
}

type PostgresPipelineJobJudgmentSource struct {
	pool     *pgxpool.Pool
	relation string
}

// NewPostgresPipelineJobJudgmentSource opens a read-only pool. The default
// transaction read-only startup parameter is enforced by the server; this
// source issues SELECT statements only and never creates accounts, changes
// permissions, writes rows, or runs DDL.
func NewPostgresPipelineJobJudgmentSource(ctx context.Context, dsn, relation string) (*PostgresPipelineJobJudgmentSource, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, ErrPipelineJudgmentUnavailable
	}
	relation, err := validatePipelineJudgmentRelation(relation)
	if err != nil {
		return nil, err
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, ErrPipelineJudgmentUnavailable
	}
	config.MaxConns = 2
	config.MinConns = 0
	if config.ConnConfig.RuntimeParams == nil {
		config.ConnConfig.RuntimeParams = map[string]string{}
	}
	config.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	config.ConnConfig.RuntimeParams["application_name"] = "datapan-health-pipeline-job-judgments-readonly"
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, ErrPipelineJudgmentUnavailable
	}
	pingCtx, cancel := context.WithTimeout(ctx, pipelineJobSourceQueryTimeout)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, ErrPipelineJudgmentUnavailable
	}
	return &PostgresPipelineJobJudgmentSource{pool: pool, relation: relation}, nil
}

func (s *PostgresPipelineJobJudgmentSource) Close() {
	if s != nil && s.pool != nil {
		s.pool.Close()
	}
}

type pipelinePriorBaselineQuery struct {
	Job  string
	Slot string
}

// pipelinePriorBaselineQueries lists the single slot immediately preceding the
// earliest expected slot in an evaluation window for jobs whose schedule gaps
// can exceed seven days. The query reads only those slot rows in addition to
// the ordinary range.
func pipelinePriorBaselineQueries(jobs []string, windowFrom, expectedFrom, cutoff time.Time) []pipelinePriorBaselineQuery {
	out := make([]pipelinePriorBaselineQuery, 0)
	for _, job := range jobs {
		definition, ok := pipelineScheduledJobDefinitions[job]
		if !ok {
			continue
		}
		support := pipelinePriorBaselineSupportSlots(job, definition, windowFrom, expectedFrom, cutoff)
		for slot := range support {
			out = append(out, pipelinePriorBaselineQuery{Job: job, Slot: slot})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Job != out[j].Job {
			return out[i].Job < out[j].Job
		}
		return out[i].Slot < out[j].Slot
	})
	return out
}

// pipelineFreshnessSupplementalQueries selects, for monthly day-of-month
// jobs, the current latest due slot and the single expected slot immediately
// before it as its date baseline. It never widens the rolling observed range
// and never reads older history rows.
func pipelineFreshnessSupplementalQueries(jobs []string, windowFrom, cutoff time.Time) []pipelinePriorBaselineQuery {
	out := make([]pipelinePriorBaselineQuery, 0)
	seen := map[pipelinePriorBaselineQuery]bool{}
	add := func(job, slot string) {
		key := pipelinePriorBaselineQuery{Job: job, Slot: slot}
		if seen[key] {
			return
		}
		seen[key] = true
		out = append(out, key)
	}
	for _, job := range jobs {
		definition, ok := pipelineScheduledJobDefinitions[job]
		if !ok {
			continue
		}
		if pipelineJobUsesMonthlyDueStatus(definition) {
			if due, found, err := pipelineLatestDueExpectedSlot(job, definition, cutoff); err == nil && found {
				add(job, pipelineExpectedSlotKey(definition, due))
				if previous, ok, err := pipelinePreviousExpectedSlot(job, due); err == nil && ok {
					add(job, pipelineExpectedSlotKey(definition, previous))
				}
				continue
			}
		}
		for slot := range pipelinePriorBaselineSupportSlots(job, definition, windowFrom, windowFrom, cutoff) {
			add(job, slot)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Job != out[j].Job {
			return out[i].Job < out[j].Job
		}
		return out[i].Slot < out[j].Slot
	})
	return out
}

func (s *PostgresPipelineJobJudgmentSource) query(ctx context.Context, jobs []string, observedLower, observedUpper time.Time, prior []pipelinePriorBaselineQuery) ([]PipelineJobJudgment, error) {
	if s == nil || s.pool == nil {
		return nil, ErrPipelineJudgmentUnavailable
	}
	if len(jobs) == 0 {
		return []PipelineJobJudgment{}, nil
	}
	slotLower := observedLower.UTC().Format("20060102T1504Z")
	relation := validatePipelineJudgmentRelationSanitized(s.relation)
	args := []any{jobs, observedUpper.UTC(), observedLower.UTC(), slotLower}
	rangeClause := `(observed_at >= $3 OR slot >= $4`
	if len(prior) > 0 {
		priorJobs := make([]string, 0, len(prior))
		priorSlots := make([]string, 0, len(prior))
		for _, item := range prior {
			priorJobs = append(priorJobs, item.Job)
			priorSlots = append(priorSlots, item.Slot)
		}
		args = append(args, priorJobs, priorSlots)
		rangeClause += fmt.Sprintf(` OR (job, slot) IN (SELECT job_name, slot_key FROM unnest($%d::text[], $%d::text[]) AS t(job_name, slot_key))`, len(args)-1, len(args))
	}
	rangeClause += `)`
	limitParam := len(args) + 1
	args = append(args, maxPipelineHistoryRows+1)
	query := fmt.Sprintf(`SELECT judgment_id, job, domain, slot, observed_at, judgment
FROM %s
WHERE job = ANY($1)
  AND observed_at <= $2
  AND %s
ORDER BY observed_at ASC, judgment_id ASC
LIMIT $%d`, relation, rangeClause, limitParam)
	queryCtx, cancel := context.WithTimeout(ctx, pipelineJobSourceQueryTimeout)
	defer cancel()
	rows, err := s.pool.Query(queryCtx, query, args...)
	if err != nil {
		return nil, ErrPipelineJudgmentUnavailable
	}
	defer rows.Close()
	records := make([]PipelineJobJudgment, 0, 64)
	for rows.Next() {
		var row pipelineJobJudgmentRow
		if err := rows.Scan(&row.JudgmentID, &row.Job, &row.Domain, &row.Slot, &row.ObservedAt, &row.Judgment); err != nil {
			return nil, ErrPipelineJudgmentUnavailable
		}
		record, err := parsePipelineJobJudgmentRow(row)
		if err != nil {
			return nil, err
		}
		records = append(records, *record)
		if len(records) > maxPipelineHistoryRows {
			return nil, ErrPipelineHistoryTooBroad
		}
	}
	if rows.Err() != nil {
		return nil, ErrPipelineJudgmentUnavailable
	}
	return records, nil
}

func validatePipelineJudgmentRelationSanitized(relation string) string {
	parts := strings.Split(relation, ".")
	if len(parts) != 2 {
		return relation
	}
	quote := func(part string) string {
		return `"` + strings.ReplaceAll(part, `"`, `""`) + `"`
	}
	return quote(parts[0]) + "." + quote(parts[1])
}

func (s *PostgresPipelineJobJudgmentSource) LoadFreshness(ctx context.Context, now time.Time) ([]PipelineJobJudgment, error) {
	now = now.UTC()
	lower := now.Add(-pipelineJobStatusLookback - 48*time.Hour)
	jobs := allScheduledJobNames()
	windowFrom := now.Add(-pipelineJobStatusLookback)
	prior := pipelineFreshnessSupplementalQueries(jobs, windowFrom, now)
	return s.query(ctx, jobs, lower, now.Add(5*time.Minute), prior)
}

func (s *PostgresPipelineJobJudgmentSource) LoadHistory(ctx context.Context, query PipelineJobHistoryQuery) ([]PipelineJobJudgment, error) {
	if _, err := ValidatePipelineJobHistoryQuery(query, query.To); err != nil {
		return nil, err
	}
	lower := query.From.Add(-48 * time.Hour)
	jobs := jobDefinitionsForDomain(query.Domain)
	expectedFrom := query.From.Add(-pipelineJobMissingGrace)
	prior := pipelinePriorBaselineQueries(jobs, query.From, expectedFrom, query.To)
	return s.query(ctx, jobs, lower, query.To, prior)
}

var _ PipelineJobJudgmentSource = (*StaticPipelineJobJudgmentSource)(nil)
var _ PipelineJobJudgmentSource = (*FilePipelineJobJudgmentSource)(nil)
var _ PipelineJobJudgmentSource = (*PostgresPipelineJobJudgmentSource)(nil)
