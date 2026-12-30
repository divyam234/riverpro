package riverpro

import (
	"context"
	"errors"
	"fmt"
	"time"

	prodriver "github.com/divyam234/riverpro/driver"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivertype"
)

// ErrJobNotInSequence is returned by SequenceJobInspect when the inspected job
// does not belong to a sequence.
var ErrJobNotInSequence = errors.New("riverpro: job is not part of a sequence")

// SequencePendingReason describes why a pending job in a sequence is not
// running yet. Precedence from highest to lowest is: Halted,
// WaitingBehindPending, WaitingOnActive.
type SequencePendingReason string

const (
	SequencePendingReasonHalted               SequencePendingReason = "halted"
	SequencePendingReasonNone                 SequencePendingReason = "none"
	SequencePendingReasonUpNext               SequencePendingReason = "up_next"
	SequencePendingReasonWaitingBehindPending SequencePendingReason = "waiting_behind_pending"
	SequencePendingReasonWaitingOnActive      SequencePendingReason = "waiting_on_active"
)

// SequenceJobRef is a compact summary of a job in a sequence.
type SequenceJobRef struct {
	ID          int64
	Kind        string
	Queue       string
	ScheduledAt time.Time
	State       rivertype.JobState
}

// SequenceInspectResult is a snapshot of a sequence's promotion state.
type SequenceInspectResult struct {
	Blockers []*SequenceJobRef
	HaltedBy *SequenceJobRef
	Head     *SequenceJobRef
	Key      string
}

// SequenceJobInspectResult explains why a specific job in a sequence is
// waiting and whether it is halting the sequence.
type SequenceJobInspectResult struct {
	Halting       bool
	Job           *SequenceJobRef
	PendingReason SequencePendingReason
	Sequence      *SequenceInspectResult
	WaitingOn     *SequenceJobRef
}

// SequenceCountPendingParams configures SequenceCountPending.
type SequenceCountPendingParams struct {
	Key string
	Max int
}

// SequenceCountPendingResult contains the bounded count of pending jobs in a
// sequence. Count is exact when HasMore is false.
type SequenceCountPendingResult struct {
	Count   int
	HasMore bool
}

// SequenceJobListParams selects a page of a sequence's jobs ordered by ID.
type SequenceJobListParams struct {
	AfterID  *int64
	BeforeID *int64
	Key      string
	Max      int
}

// SequenceJobListItem wraps one job returned by SequenceJobList.
type SequenceJobListItem struct {
	Job *rivertype.JobRow
}

// SequenceJobListResult contains one page of a sequence's jobs in run order.
type SequenceJobListResult struct {
	HasEarlier bool
	HasLater   bool
	Jobs       []*SequenceJobListItem
}

// SequenceInspect reports a sequence's head pending job and blockers.
func (c *Client[TTx]) SequenceInspect(ctx context.Context, key string) (*SequenceInspectResult, error) {
	if c == nil || c.proDriver == nil {
		return nil, errors.New("riverpro: client is not configured with a Pro driver")
	}
	return sequenceInspectWithExec(ctx, c.proDriver.GetProExecutor(), c.config.Schema, key)
}

// SequenceInspectTx is the transactional variant of SequenceInspect.
func (c *Client[TTx]) SequenceInspectTx(ctx context.Context, tx TTx, key string) (*SequenceInspectResult, error) {
	if c == nil || c.proDriver == nil {
		return nil, errors.New("riverpro: client is not configured with a Pro driver")
	}
	return sequenceInspectWithExec(ctx, c.proDriver.UnwrapProExecutor(tx), c.config.Schema, key)
}

// SequenceJobInspect explains why a job in a sequence is pending and whether
// the job is halting its sequence.
func (c *Client[TTx]) SequenceJobInspect(ctx context.Context, jobID int64) (*SequenceJobInspectResult, error) {
	if c == nil || c.proDriver == nil {
		return nil, errors.New("riverpro: client is not configured with a Pro driver")
	}
	return sequenceJobInspectWithExec(ctx, c.proDriver.GetProExecutor(), c.config.Schema, jobID)
}

// SequenceJobInspectTx is the transactional variant of SequenceJobInspect.
func (c *Client[TTx]) SequenceJobInspectTx(ctx context.Context, tx TTx, jobID int64) (*SequenceJobInspectResult, error) {
	if c == nil || c.proDriver == nil {
		return nil, errors.New("riverpro: client is not configured with a Pro driver")
	}
	return sequenceJobInspectWithExec(ctx, c.proDriver.UnwrapProExecutor(tx), c.config.Schema, jobID)
}

// SequenceCountPending counts pending jobs in a sequence up to Max.
func (c *Client[TTx]) SequenceCountPending(ctx context.Context, params *SequenceCountPendingParams) (*SequenceCountPendingResult, error) {
	if c == nil || c.proDriver == nil {
		return nil, errors.New("riverpro: client is not configured with a Pro driver")
	}
	return sequenceCountPendingWithExec(ctx, c.proDriver.GetProExecutor(), c.config.Schema, params)
}

// SequenceCountPendingTx is the transactional variant of SequenceCountPending.
func (c *Client[TTx]) SequenceCountPendingTx(ctx context.Context, tx TTx, params *SequenceCountPendingParams) (*SequenceCountPendingResult, error) {
	if c == nil || c.proDriver == nil {
		return nil, errors.New("riverpro: client is not configured with a Pro driver")
	}
	return sequenceCountPendingWithExec(ctx, c.proDriver.UnwrapProExecutor(tx), c.config.Schema, params)
}

// SequenceJobList lists a page of a sequence's jobs across all states in run
// order (ascending job ID).
func (c *Client[TTx]) SequenceJobList(ctx context.Context, params *SequenceJobListParams) (*SequenceJobListResult, error) {
	if c == nil || c.proDriver == nil {
		return nil, errors.New("riverpro: client is not configured with a Pro driver")
	}
	return sequenceJobListWithExec(ctx, c.proDriver.GetProExecutor(), c.config.Schema, params)
}

// SequenceJobListTx is the transactional variant of SequenceJobList.
func (c *Client[TTx]) SequenceJobListTx(ctx context.Context, tx TTx, params *SequenceJobListParams) (*SequenceJobListResult, error) {
	if c == nil || c.proDriver == nil {
		return nil, errors.New("riverpro: client is not configured with a Pro driver")
	}
	return sequenceJobListWithExec(ctx, c.proDriver.UnwrapProExecutor(tx), c.config.Schema, params)
}

func sequenceInspectWithExec(ctx context.Context, exec prodriver.ProExecutor, schema, key string) (*SequenceInspectResult, error) {
	if key == "" {
		return nil, errors.New("riverpro: sequence key is required")
	}
	res, err := exec.SequenceInspect(ctx, &prodriver.SequenceInspectParams{Key: key, Schema: schema})
	if err != nil {
		return nil, err
	}
	out := &SequenceInspectResult{
		Key:      res.Key,
		Head:     sequenceJobRefFromDriver(res.Head),
		HaltedBy: sequenceJobRefFromDriver(res.HaltedBy),
		Blockers: make([]*SequenceJobRef, 0, len(res.Blockers)),
	}
	for _, b := range res.Blockers {
		if ref := sequenceJobRefFromDriver(b); ref != nil {
			out.Blockers = append(out.Blockers, ref)
		}
	}
	return out, nil
}

func sequenceJobInspectWithExec(ctx context.Context, exec prodriver.ProExecutor, schema string, jobID int64) (*SequenceJobInspectResult, error) {
	job, err := exec.JobGetByID(ctx, &riverdriver.JobGetByIDParams{ID: jobID, Schema: schema})
	if err != nil {
		return nil, err
	}
	meta := metadataMap(job.Metadata)
	seqKey, _ := meta[metadataKeySequenceKey].(string)
	if seqKey == "" {
		return nil, ErrJobNotInSequence
	}
	seq, err := sequenceInspectWithExec(ctx, exec, schema, seqKey)
	if err != nil {
		return nil, err
	}
	halting := seq.Head != nil && job.ID < seq.Head.ID &&
		((job.State == rivertype.JobStateCancelled && !isTruthy(meta[metadataKeySequenceContinueOnCancelled])) ||
			(job.State == rivertype.JobStateDiscarded && !isTruthy(meta[metadataKeySequenceContinueOnDiscarded])))
	pendingReason := SequencePendingReasonNone
	var waitingOn *SequenceJobRef
	if job.State == rivertype.JobStatePending {
		switch {
		case seq.HaltedBy != nil:
			pendingReason = SequencePendingReasonHalted
			waitingOn = seq.HaltedBy
		case seq.Head != nil && seq.Head.ID < job.ID:
			pendingReason = SequencePendingReasonWaitingBehindPending
			waitingOn = seq.Head
		default:
			for _, b := range seq.Blockers {
				if b != nil && b.State != rivertype.JobStateCancelled && b.State != rivertype.JobStateDiscarded {
					waitingOn = b
					break
				}
			}
			if waitingOn != nil {
				pendingReason = SequencePendingReasonWaitingOnActive
			} else {
				pendingReason = SequencePendingReasonUpNext
			}
		}
	}
	return &SequenceJobInspectResult{
		Halting:       halting,
		Job:           sequenceJobRefFromRow(job),
		PendingReason: pendingReason,
		Sequence:      seq,
		WaitingOn:     waitingOn,
	}, nil
}

func normalizeSequenceCountPendingParams(schema string, params *SequenceCountPendingParams) (*prodriver.SequenceCountPendingParams, error) {
	if params == nil {
		return nil, errors.New("riverpro: nil SequenceCountPendingParams")
	}
	if params.Key == "" {
		return nil, errors.New("riverpro: sequence key is required")
	}
	maxCount := 1000
	if params.Max != 0 {
		maxCount = params.Max
	}
	if maxCount < 1 || maxCount > 10000 {
		return nil, fmt.Errorf("riverpro: SequenceCountPending Max must be between 1 and 10000, got %d", params.Max)
	}
	return &prodriver.SequenceCountPendingParams{Key: params.Key, Max: maxCount, Schema: schema}, nil
}

func sequenceCountPendingWithExec(ctx context.Context, exec prodriver.ProExecutor, schema string, params *SequenceCountPendingParams) (*SequenceCountPendingResult, error) {
	driverParams, err := normalizeSequenceCountPendingParams(schema, params)
	if err != nil {
		return nil, err
	}
	res, err := exec.SequenceCountPending(ctx, driverParams)
	if err != nil {
		return nil, err
	}
	return &SequenceCountPendingResult{Count: res.Count, HasMore: res.HasMore}, nil
}

func normalizeSequenceJobListParams(schema string, params *SequenceJobListParams) (*prodriver.SequenceJobListParams, error) {
	if params == nil {
		return nil, errors.New("riverpro: nil SequenceJobListParams")
	}
	if params.Key == "" {
		return nil, errors.New("riverpro: sequence key is required")
	}
	if params.AfterID != nil && params.BeforeID != nil {
		return nil, errors.New("riverpro: SequenceJobList AfterID and BeforeID cannot both be set")
	}
	maxCount := 100
	if params.Max != 0 {
		maxCount = params.Max
	}
	if maxCount < 1 || maxCount > 1000 {
		return nil, fmt.Errorf("riverpro: SequenceJobList Max must be between 1 and 1000, got %d", params.Max)
	}
	return &prodriver.SequenceJobListParams{
		AfterID:  params.AfterID,
		BeforeID: params.BeforeID,
		Key:      params.Key,
		Max:      maxCount,
		Schema:   schema,
	}, nil
}

func sequenceJobListWithExec(ctx context.Context, exec prodriver.ProExecutor, schema string, params *SequenceJobListParams) (*SequenceJobListResult, error) {
	driverParams, err := normalizeSequenceJobListParams(schema, params)
	if err != nil {
		return nil, err
	}
	res, err := exec.SequenceJobList(ctx, driverParams)
	if err != nil {
		return nil, err
	}
	items := make([]*SequenceJobListItem, 0, len(res.Jobs))
	for _, job := range res.Jobs {
		items = append(items, &SequenceJobListItem{Job: job})
	}
	return &SequenceJobListResult{
		HasEarlier: res.HasEarlier,
		HasLater:   res.HasLater,
		Jobs:       items,
	}, nil
}

func sequenceJobRefFromDriver(ref *prodriver.SequenceJobRef) *SequenceJobRef {
	if ref == nil {
		return nil
	}
	return &SequenceJobRef{
		ID:          ref.ID,
		Kind:        ref.Kind,
		Queue:       ref.Queue,
		ScheduledAt: ref.ScheduledAt,
		State:       ref.State,
	}
}

func sequenceJobRefFromRow(job *rivertype.JobRow) *SequenceJobRef {
	if job == nil {
		return nil
	}
	return &SequenceJobRef{
		ID:          job.ID,
		Kind:        job.Kind,
		Queue:       job.Queue,
		ScheduledAt: job.ScheduledAt,
		State:       job.State,
	}
}
