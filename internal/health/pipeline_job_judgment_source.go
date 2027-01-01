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

func (s *PostgresPipelineJobJudgmentSource) query(ctx context.Context, jobs []string, observedLower, observedUpper time.Time) ([]PipelineJobJudgment, error) {
	if s == nil || s.pool == nil {
		return nil, ErrPipelineJudgmentUnavailable
	}
	if len(jobs) == 0 {
		return []PipelineJobJudgment{}, nil
	}
	slotLower := observedLower.UTC().Format("20060102T1504Z")
	relation := validatePipelineJudgmentRelationSanitized(s.relation)
	query := fmt.Sprintf(`SELECT judgment_id, job, domain, slot, observed_at, judgment
FROM %s
WHERE job = ANY($1)
  AND observed_at <= $2
  AND (observed_at >= $3 OR slot >= $4)
ORDER BY observed_at ASC, judgment_id ASC
LIMIT $5`, relation)
	queryCtx, cancel := context.WithTimeout(ctx, pipelineJobSourceQueryTimeout)
	defer cancel()
	rows, err := s.pool.Query(queryCtx, query, jobs, observedUpper.UTC(), observedLower.UTC(), slotLower, maxPipelineHistoryRows+1)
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
	return s.query(ctx, allScheduledJobNames(), lower, now.Add(5*time.Minute))
}

func (s *PostgresPipelineJobJudgmentSource) LoadHistory(ctx context.Context, query PipelineJobHistoryQuery) ([]PipelineJobJudgment, error) {
	if _, err := ValidatePipelineJobHistoryQuery(query, query.To); err != nil {
		return nil, err
	}
	lower := query.From.Add(-48 * time.Hour)
	return s.query(ctx, jobDefinitionsForDomain(query.Domain), lower, query.To)
}

var _ PipelineJobJudgmentSource = (*StaticPipelineJobJudgmentSource)(nil)
var _ PipelineJobJudgmentSource = (*FilePipelineJobJudgmentSource)(nil)
var _ PipelineJobJudgmentSource = (*PostgresPipelineJobJudgmentSource)(nil)
