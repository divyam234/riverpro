package riverpro

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	prodriver "github.com/divyam234/riverpro/driver"
	"github.com/riverqueue/river/rivertype"
)

// JobDeadLetterFacet identifies an archived attribute available for
// dead-letter autocomplete suggestions.
type JobDeadLetterFacet string

const (
	JobDeadLetterFacetKind  JobDeadLetterFacet = "kind"
	JobDeadLetterFacetQueue JobDeadLetterFacet = "queue"
)

// JobDeadLetterListCursor identifies an exclusive position in descending job ID
// order for dead-letter pagination. It supports text encoding for URLs and JSON.
type JobDeadLetterListCursor struct {
	id int64
}

// JobDeadLetterListCursorFromJob returns a pagination cursor positioned at job.
func JobDeadLetterListCursorFromJob(job *rivertype.JobRow) *JobDeadLetterListCursor {
	if job == nil {
		return nil
	}
	return &JobDeadLetterListCursor{id: job.ID}
}

// MarshalText encodes the cursor as base-10 text.
func (c JobDeadLetterListCursor) MarshalText() ([]byte, error) {
	if c.id <= 0 {
		return nil, errors.New("riverpro: invalid dead letter cursor")
	}
	return []byte(strconv.FormatInt(c.id, 10)), nil
}

// UnmarshalText decodes a cursor previously produced by MarshalText.
func (c *JobDeadLetterListCursor) UnmarshalText(text []byte) error {
	if len(text) == 0 {
		return errors.New("riverpro: dead letter cursor text is empty")
	}
	id, err := strconv.ParseInt(string(text), 10, 64)
	if err != nil || id <= 0 {
		return fmt.Errorf("riverpro: invalid dead letter cursor %q", string(text))
	}
	c.id = id
	return nil
}

// JobDeadLetterListParams configures filtering and cursor pagination for
// JobDeadLetterList. Values within each slice filter match with OR semantics;
// distinct non-empty filters combine with AND semantics.
type JobDeadLetterListParams struct {
	After      *JobDeadLetterListCursor
	IDs        []int64
	Kinds      []string
	Max        int
	Priorities []int16
	Queues     []string
	Tags       []string
}

// JobDeadLetterListResult contains one page of dead-letter jobs in descending
// job ID order. LastCursor is non-nil only when another page existed.
type JobDeadLetterListResult struct {
	Jobs       []*rivertype.JobRow
	LastCursor *JobDeadLetterListCursor
}

// JobDeadLetterAutocompleteParams selects distinct dead-letter facet values
// matching an ASCII case-insensitive literal prefix.
type JobDeadLetterAutocompleteParams struct {
	Exclude []string
	Facet   JobDeadLetterFacet
	Match   string
	Max     int
}

// JobDeadLetterList lists archived jobs in descending job ID order with cursor
// pagination and optional filters.
func (c *Client[TTx]) JobDeadLetterList(ctx context.Context, params *JobDeadLetterListParams) (*JobDeadLetterListResult, error) {
	if c == nil || c.proDriver == nil {
		return nil, errors.New("riverpro: client is not configured with a Pro driver")
	}
	return jobDeadLetterListWithExec(ctx, c.proDriver.GetProExecutor(), c.config.Schema, params)
}

// JobDeadLetterListTx is the transactional variant of JobDeadLetterList.
func (c *Client[TTx]) JobDeadLetterListTx(ctx context.Context, tx TTx, params *JobDeadLetterListParams) (*JobDeadLetterListResult, error) {
	if c == nil || c.proDriver == nil {
		return nil, errors.New("riverpro: client is not configured with a Pro driver")
	}
	return jobDeadLetterListWithExec(ctx, c.proDriver.UnwrapProExecutor(tx), c.config.Schema, params)
}

// JobDeadLetterAutocomplete returns distinct kind or queue values from the
// dead-letter archive ordered by ASCII-folded UTF-8 bytes then original bytes.
func (c *Client[TTx]) JobDeadLetterAutocomplete(ctx context.Context, params *JobDeadLetterAutocompleteParams) ([]string, error) {
	if c == nil || c.proDriver == nil {
		return nil, errors.New("riverpro: client is not configured with a Pro driver")
	}
	return jobDeadLetterAutocompleteWithExec(ctx, c.proDriver.GetProExecutor(), c.config.Schema, params)
}

// JobDeadLetterAutocompleteTx is the transactional variant of
// JobDeadLetterAutocomplete.
func (c *Client[TTx]) JobDeadLetterAutocompleteTx(ctx context.Context, tx TTx, params *JobDeadLetterAutocompleteParams) ([]string, error) {
	if c == nil || c.proDriver == nil {
		return nil, errors.New("riverpro: client is not configured with a Pro driver")
	}
	return jobDeadLetterAutocompleteWithExec(ctx, c.proDriver.UnwrapProExecutor(tx), c.config.Schema, params)
}

// JobDeadLetterDelete permanently deletes an archived job from the dead-letter
// table and returns the deleted row.
func (c *Client[TTx]) JobDeadLetterDelete(ctx context.Context, jobID int64) (*rivertype.JobRow, error) {
	if c == nil || c.proDriver == nil {
		return nil, errors.New("riverpro: client is not configured with a Pro driver")
	}
	return c.proDriver.GetProExecutor().JobDeadLetterDeleteByID(ctx, &prodriver.JobDeadLetterDeleteByIDParams{ID: jobID, Schema: c.config.Schema})
}

// JobDeadLetterDeleteTx is the transactional variant of JobDeadLetterDelete.
func (c *Client[TTx]) JobDeadLetterDeleteTx(ctx context.Context, tx TTx, jobID int64) (*rivertype.JobRow, error) {
	if c == nil || c.proDriver == nil {
		return nil, errors.New("riverpro: client is not configured with a Pro driver")
	}
	return c.proDriver.UnwrapProExecutor(tx).JobDeadLetterDeleteByID(ctx, &prodriver.JobDeadLetterDeleteByIDParams{ID: jobID, Schema: c.config.Schema})
}

func normalizeDeadLetterListParams(schema string, params *JobDeadLetterListParams) (*prodriver.JobDeadLetterListParams, int, error) {
	maxCount := 100
	out := &prodriver.JobDeadLetterListParams{Schema: schema}
	if params != nil {
		if params.Max != 0 {
			maxCount = params.Max
		}
		if maxCount < 1 || maxCount > 1000 {
			return nil, 0, fmt.Errorf("riverpro: JobDeadLetterList Max must be between 1 and 1000, got %d", params.Max)
		}
		if params.After != nil {
			if params.After.id <= 0 {
				return nil, 0, errors.New("riverpro: invalid JobDeadLetterList After cursor")
			}
			afterID := params.After.id
			out.AfterID = &afterID
		}
		out.IDs = params.IDs
		out.Kinds = params.Kinds
		out.Priorities = params.Priorities
		out.Queues = params.Queues
		out.Tags = params.Tags
	}
	out.Max = maxCount + 1
	return out, maxCount, nil
}

func jobDeadLetterListWithExec(ctx context.Context, exec prodriver.ProExecutor, schema string, params *JobDeadLetterListParams) (*JobDeadLetterListResult, error) {
	driverParams, pageSize, err := normalizeDeadLetterListParams(schema, params)
	if err != nil {
		return nil, err
	}
	rows, err := exec.JobDeadLetterList(ctx, driverParams)
	if err != nil {
		return nil, err
	}
	res := &JobDeadLetterListResult{Jobs: rows}
	if len(rows) > pageSize {
		res.Jobs = rows[:pageSize]
		res.LastCursor = &JobDeadLetterListCursor{id: res.Jobs[pageSize-1].ID}
	}
	return res, nil
}

func normalizeDeadLetterAutocompleteParams(schema string, params *JobDeadLetterAutocompleteParams) (*prodriver.JobDeadLetterAutocompleteParams, error) {
	if params == nil {
		return nil, errors.New("riverpro: nil JobDeadLetterAutocompleteParams")
	}
	if params.Facet != JobDeadLetterFacetKind && params.Facet != JobDeadLetterFacetQueue {
		return nil, fmt.Errorf("riverpro: invalid JobDeadLetterFacet %q", params.Facet)
	}
	if len(params.Exclude) > 100 {
		return nil, fmt.Errorf("riverpro: JobDeadLetterAutocomplete Exclude must have at most 100 entries, got %d", len(params.Exclude))
	}
	maxCount := 20
	if params.Max != 0 {
		maxCount = params.Max
	}
	if maxCount < 1 || maxCount > 100 {
		return nil, fmt.Errorf("riverpro: JobDeadLetterAutocomplete Max must be between 1 and 100, got %d", params.Max)
	}
	return &prodriver.JobDeadLetterAutocompleteParams{
		Exclude: params.Exclude,
		Facet:   string(params.Facet),
		Match:   params.Match,
		Max:     maxCount,
		Schema:  schema,
	}, nil
}

func jobDeadLetterAutocompleteWithExec(ctx context.Context, exec prodriver.ProExecutor, schema string, params *JobDeadLetterAutocompleteParams) ([]string, error) {
	driverParams, err := normalizeDeadLetterAutocompleteParams(schema, params)
	if err != nil {
		return nil, err
	}
	return exec.JobDeadLetterAutocomplete(ctx, driverParams)
}
