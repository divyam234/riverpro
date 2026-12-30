package riverpro

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivershared/baseservice"
	"github.com/riverqueue/river/rivershared/riverpilot"
	"github.com/riverqueue/river/rivershared/startstop"
	"github.com/riverqueue/river/rivertype"

	prodriver "github.com/divyam234/riverpro/driver"
	"github.com/divyam234/riverpro/riverworkflow"
)

const (
	metadataKeyBatchKey                    = "riverpro_batch_key"
	metadataKeyEphemeral                   = "riverpro_ephemeral"
	metadataKeySequenceKey                 = "riverpro_sequence_key"
	metadataKeySequenceContinueOnCancelled = "riverpro_sequence_continue_on_cancelled"
	metadataKeySequenceContinueOnDiscarded = "riverpro_sequence_continue_on_discarded"
	producerShutdownTimeout                = 5 * time.Second
	producerCrashRescueBatchSize           = 1000
)

type sequenceInsertJob struct {
	job   *riverdriver.JobInsertFastParams
	queue string
	key   string
}

type proPilot[TTx any] struct {
	riverpilot.StandardPilot
	archetype      *baseservice.Archetype
	config         *Config
	queueStore     *queueStateStore
	driver         prodriver.ProDriver[TTx]
	params         *riverpilot.PilotInitParams
	ephemeralKinds map[string]bool
}

func newProPilot[TTx any](driver prodriver.ProDriver[TTx], config *Config, store ...*queueStateStore) *proPilot[TTx] {
	var qs *queueStateStore
	if len(store) > 0 && store[0] != nil {
		qs = store[0]
	} else {
		qs = newQueueStateStore(config)
	}
	return &proPilot[TTx]{driver: driver, config: config, queueStore: qs}
}

func (p *proPilot[TTx]) PilotInit(archetype *baseservice.Archetype, params *riverpilot.PilotInitParams) {
	p.archetype = archetype
	p.params = params
	p.ephemeralKinds = registeredEphemeralKinds(p.config)
	p.StandardPilot.PilotInit(archetype, params)
}

// River doesn't expose registered args through WorkerMetadata. Inspect only
// their types (never private values) to recognize ephemeral kinds and aliases.
func registeredEphemeralKinds(config *Config) map[string]bool {
	kinds := map[string]bool{}
	if config == nil || config.Workers == nil {
		return kinds
	}
	workers := reflect.ValueOf(config.Workers).Elem().FieldByName("workersMap")
	if !workers.IsValid() || workers.Kind() != reflect.Map {
		return kinds
	}
	ephemeralType := reflect.TypeFor[JobArgsWithEphemeralOpts]()
	iter := workers.MapRange()
	for iter.Next() {
		args := iter.Value().FieldByName("jobArgs")
		if args.IsValid() && args.Kind() == reflect.Interface && !args.IsNil() && args.Elem().Type().Implements(ephemeralType) {
			kinds[iter.Key().String()] = true
		}
	}
	return kinds
}

type crashRescueMetadata struct {
	CancelAttemptedAt time.Time `json:"cancel_attempted_at"`
}

func (p *proPilot[TTx]) PluginMaintenanceServices() []startstop.Service {
	if p == nil || p.config == nil || p.config.ProducerCrashRescueInterval < 0 || p.config.ProducerStaleRetentionPeriod < 0 {
		return nil
	}
	return []startstop.Service{startstop.StartStopFunc(func(ctx context.Context, shouldStart bool, started, stopped func()) error {
		if !shouldStart {
			return nil
		}
		go func() {
			started()
			defer stopped()

			run := func() {
				count, err := p.crashRescueOnce(ctx)
				if err != nil {
					if p.archetype != nil && p.archetype.Logger != nil && !errors.Is(err, context.Canceled) {
						p.archetype.Logger.ErrorContext(ctx, "riverpro: error rescuing jobs from inactive producers", "error", err)
					}
					return
				}
				if count > 0 && p.archetype != nil && p.archetype.Logger != nil {
					p.archetype.Logger.InfoContext(ctx, "riverpro: rescued jobs from inactive producers", "count", count)
				}
			}

			run()
			ticker := time.NewTicker(p.config.ProducerCrashRescueInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					run()
				}
			}
		}()
		return nil
	})}
}

func (p *proPilot[TTx]) PluginServices() []startstop.Service { return nil }

func (p *proPilot[TTx]) crashRescueOnce(ctx context.Context) (int, error) {
	if p == nil || p.config == nil || p.driver == nil {
		return 0, nil
	}
	now := time.Now().UTC()
	staleHorizon := now.Add(-p.config.ProducerStaleRetentionPeriod)
	exec := p.driver.GetProExecutor()
	var afterID int64
	rescued := 0

	for {
		jobs, err := exec.JobGetRunningWithInactiveProducer(ctx, &prodriver.JobGetRunningWithInactiveProducerParams{
			AfterID:              afterID,
			Max:                  producerCrashRescueBatchSize,
			ProducerStaleHorizon: staleHorizon,
			Schema:               p.config.Schema,
		})
		if err != nil {
			return rescued, err
		}
		if len(jobs) == 0 {
			return rescued, nil
		}
		afterID = jobs[len(jobs)-1].ID

		params := &riverdriver.JobRescueManyParams{
			ID:           make([]int64, 0, len(jobs)),
			Error:        make([][]byte, 0, len(jobs)),
			FinalizedAt:  make([]*time.Time, 0, len(jobs)),
			ScheduledAt:  make([]time.Time, 0, len(jobs)),
			Schema:       p.config.Schema,
			State:        make([]string, 0, len(jobs)),
			StuckHorizon: time.Time{},
		}
		for _, job := range jobs {
			var metadata crashRescueMetadata
			if err := json.Unmarshal(job.Metadata, &metadata); err != nil {
				return rescued, fmt.Errorf("decode job %d metadata: %w", job.ID, err)
			}
			errorData, err := json.Marshal(rivertype.AttemptError{
				At:      now,
				Attempt: max(job.Attempt, 0),
				Error:   "Job rescued after producer became inactive",
				Trace:   "",
			})
			if err != nil {
				return rescued, err
			}

			state := rivertype.JobStateRetryable
			var finalizedAt *time.Time
			scheduledAt := now
			switch {
			case !metadata.CancelAttemptedAt.IsZero():
				state = rivertype.JobStateCancelled
				finalizedAt = &now
				scheduledAt = job.ScheduledAt
			case job.Attempt >= max(job.MaxAttempts, 0):
				state = rivertype.JobStateDiscarded
				finalizedAt = &now
				scheduledAt = job.ScheduledAt
			}
			params.ID = append(params.ID, job.ID)
			params.Error = append(params.Error, errorData)
			params.FinalizedAt = append(params.FinalizedAt, finalizedAt)
			params.ScheduledAt = append(params.ScheduledAt, scheduledAt)
			params.State = append(params.State, string(state))
		}

		if err := exec.JobRescueManyWithInactiveProducer(ctx, &prodriver.JobRescueManyWithInactiveProducerParams{
			JobRescueManyParams:  params,
			InactiveProducerOnly: true,
			ProducerStaleHorizon: staleHorizon,
		}); err != nil {
			return rescued, err
		}
		rescued += len(jobs)
		if len(jobs) < producerCrashRescueBatchSize {
			return rescued, nil
		}
	}
}

func (p *proPilot[TTx]) JobInsertMany(ctx context.Context, exec riverdriver.ExecutorTx, params *riverdriver.JobInsertFastManyParams) ([]*riverdriver.JobInsertFastResult, error) {
	if params == nil || len(params.Jobs) == 0 {
		return p.StandardPilot.JobInsertMany(ctx, exec, params)
	}

	sequenceJobs := make([]sequenceInsertJob, 0, len(params.Jobs))
	sequenceKeys := make([]string, 0, len(params.Jobs))
	for _, job := range params.Jobs {
		if job == nil {
			continue
		}
		meta := metadataMap(job.Metadata)
		if p.isEphemeral(job) {
			meta[metadataKeyEphemeral] = true
		}
		if batchArgs, ok := job.Args.(JobArgsWithBatchOpts); ok {
			meta[metadataKeyBatchKey] = batchKey(job.Kind, job.EncodedArgs, batchArgs.BatchOpts().ByArgs, job.Args)
		}
		if seqArgs, ok := job.Args.(JobArgsWithSequenceOpts); ok {
			if workflowID, _ := meta[riverworkflow.MetadataKeyWorkflowID].(string); workflowID != "" {
				return nil, errors.New("riverpro: sequences are not compatible with workflows")
			}
			opts := seqArgs.SequenceOpts()
			if opts.KindGroup != "" && opts.ExcludeKind {
				return nil, errors.New("riverpro: SequenceOpts.KindGroup and ExcludeKind cannot both be set")
			}
			if strings.ContainsRune(opts.KindGroup, 0) {
				return nil, errors.New("riverpro: SequenceOpts.KindGroup must not contain NUL bytes")
			}
			seqKey := sequenceKey(job.Queue, job.Kind, job.EncodedArgs, opts, job.Args)
			meta[metadataKeySequenceKey] = seqKey
			meta[metadataKeySequenceContinueOnCancelled] = opts.ContinueOnCancelled
			meta[metadataKeySequenceContinueOnDiscarded] = opts.ContinueOnDiscarded
			sequenceJobs = append(sequenceJobs, sequenceInsertJob{job: job, queue: job.Queue, key: seqKey})
			sequenceKeys = append(sequenceKeys, seqKey)
		}
		data, err := json.Marshal(meta)
		if err != nil {
			return nil, err
		}
		job.Metadata = data
	}

	activeCounts, err := sequenceActiveCounts(ctx, exec, params.Schema, sequenceJobs)
	if err != nil {
		return nil, err
	}
	sequenceSeen := make(map[string]int, len(sequenceJobs))
	for _, item := range sequenceJobs {
		lookupKey := sequenceLookupKey(item.queue, item.key)
		if activeCounts[lookupKey]+sequenceSeen[lookupKey] > 0 && item.job.State != rivertype.JobStateScheduled {
			item.job.State = rivertype.JobStatePending
		}
		sequenceSeen[lookupKey]++
	}

	if len(sequenceKeys) > 0 && p.driver != nil {
		_, err := (&prodriver.Executor{Executor: exec}).SequenceAppendMany(ctx, &prodriver.SequenceAppendManyParams{Schema: params.Schema, SeqKeys: sequenceKeys})
		if err != nil {
			return nil, err
		}
	}
	return p.StandardPilot.JobInsertMany(ctx, exec, params)
}

func (p *proPilot[TTx]) JobGetAvailable(ctx context.Context, exec riverdriver.Executor, state riverpilot.ProducerState, params *riverdriver.JobGetAvailableParams) (*riverdriver.JobGetAvailableResult, error) {
	if params == nil {
		return nil, nil
	}
	eff, ok := p.effectiveConcurrency(params.Queue)
	if ok && (eff.GlobalLimit > 0 || eff.LocalLimit > 0) {
		limitedParams := &prodriver.JobGetAvailableLimitedParams{
			JobGetAvailableParams: params,
			GlobalLimit:           int32(eff.GlobalLimit),
			LocalLimit:            int32(eff.LocalLimit),
			PartitionByArgs:       eff.Partition.ByArgs,
			PartitionByKind:       eff.Partition.ByKind,
		}
		if producerState, ok := state.(*proProducerState); ok {
			limitedParams.CurrentProducerPartitionKeys, limitedParams.CurrentProducerPartitionRunningCounts = producerState.snapshotFor(eff.Partition)
		}
		jobs, err := (&prodriver.Executor{Executor: exec}).JobGetAvailableLimited(ctx, limitedParams)
		if err != nil {
			return nil, err
		}
		if producerState, ok := state.(*proProducerState); ok {
			producerState.add(jobs)
		}
		return &riverdriver.JobGetAvailableResult{Jobs: jobs}, nil
	}
	res, err := p.StandardPilot.JobGetAvailable(ctx, exec, state, params)
	if err != nil {
		return nil, err
	}
	if res != nil {
		if producerState, ok := state.(*proProducerState); ok {
			producerState.add(res.Jobs)
		}
	}
	return res, nil
}

func (p *proPilot[TTx]) JobGetStuck(ctx context.Context, exec riverdriver.Executor, params *riverdriver.JobGetStuckParams) ([]*rivertype.JobRow, error) {
	return p.StandardPilot.JobGetStuck(ctx, exec, params)
}

func (p *proPilot[TTx]) JobRescueMany(ctx context.Context, exec riverdriver.Executor, params *riverdriver.JobRescueManyParams) (*struct{}, error) {
	return p.StandardPilot.JobRescueMany(ctx, exec, params)
}

func (p *proPilot[TTx]) JobSetStateIfRunningMany(ctx context.Context, exec riverdriver.Executor, params *riverdriver.JobSetStateIfRunningManyParams) ([]*rivertype.JobRow, error) {
	updated, err := p.StandardPilot.JobSetStateIfRunningMany(ctx, exec, params)
	if err != nil || len(updated) == 0 {
		return updated, err
	}
	pe := &prodriver.Executor{Executor: exec}
	sequenceKeys := map[string]bool{}
	var postErr error
	for _, job := range updated {
		if job == nil {
			continue
		}
		meta := metadataMap(job.Metadata)
		if key, _ := meta[metadataKeySequenceKey].(string); key != "" && sequenceShouldContinue(job.State, meta) {
			sequenceKeys[key] = true
		}
		qc, _ := p.queueConfig(job.Queue)
		if job.State == rivertype.JobStateCompleted && (p.ephemeralKinds[job.Kind] || qc.Ephemeral.Enabled || isTruthy(meta[metadataKeyEphemeral])) {
			if _, deleteErr := exec.JobDelete(ctx, &riverdriver.JobDeleteParams{ID: job.ID, Schema: schemaFromParams(params)}); deleteErr != nil {
				postErr = errors.Join(postErr, fmt.Errorf("delete ephemeral job %d: %w", job.ID, deleteErr))
			}
		}
	}
	if len(sequenceKeys) > 0 {
		keys := make([]string, 0, len(sequenceKeys))
		for key := range sequenceKeys {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		if _, promoteErr := pe.SequencePromote(ctx, &prodriver.SequencePromoteParams{Keys: keys, Schema: schemaFromParams(params), Now: ptrTimeProPilot(time.Now())}); promoteErr != nil {
			postErr = errors.Join(postErr, fmt.Errorf("promote completed sequences: %w", promoteErr))
		}
	}
	return updated, postErr
}

func (p *proPilot[TTx]) PeriodicJobGetAll(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
	if p.config == nil || !p.config.DurablePeriodicJobs.Enabled {
		return p.StandardPilot.PeriodicJobGetAll(ctx, exec, params)
	}
	// Pro owns the table: the upstream enqueuer must do no work.
	return nil, nil
}

func (p *proPilot[TTx]) PeriodicJobKeepAliveAndReap(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobKeepAliveAndReapParams) ([]*riverpilot.PeriodicJob, error) {
	if p.config == nil || !p.config.DurablePeriodicJobs.Enabled {
		return p.StandardPilot.PeriodicJobKeepAliveAndReap(ctx, exec, params)
	}
	// Pro owns the table: the upstream enqueuer must do no work.
	return nil, nil
}

func (p *proPilot[TTx]) PeriodicJobUpsertMany(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, error) {
	if p.config == nil || !p.config.DurablePeriodicJobs.Enabled {
		return p.StandardPilot.PeriodicJobUpsertMany(ctx, exec, params)
	}
	// Pro owns the table: the upstream enqueuer must do no work. User-side
	// mutations go through the durable periodic job client API.
	return nil, nil
}

func (p *proPilot[TTx]) ProducerInit(ctx context.Context, exec riverdriver.Executor, params *riverpilot.ProducerInitParams) (int64, riverpilot.ProducerState, error) {
	maxWorkers := int32(0)
	if p != nil && p.queueStore != nil {
		if mw, ok := p.queueStore.maxWorkersFor(params.Queue); ok {
			maxWorkers = int32(mw)
		}
	}
	if maxWorkers == 0 && p != nil && p.config != nil {
		if queueConfig, ok := p.config.Queues[params.Queue]; ok {
			maxWorkers = int32(queueConfig.MaxWorkers)
		}
	}
	producer, err := (&prodriver.Executor{Executor: exec}).ProducerInsertOrUpdate(ctx, &prodriver.ProducerInsertOrUpdateParams{
		ID: params.ProducerID, ClientID: params.ClientID, QueueName: params.Queue, MaxWorkers: maxWorkers, Schema: params.Schema,
	})
	if err != nil {
		return 0, nil, err
	}
	qc, _ := p.queueConfig(params.Queue)
	return producer.ID, &proProducerState{queue: params.Queue, partition: qc.Concurrency.Partition, running: map[int64]*rivertype.JobRow{}}, nil
}

func (p *proPilot[TTx]) QueueMetadataChanged(ctx context.Context, exec riverdriver.Executor, params *riverpilot.QueueMetadataChangedParams) error {
	if err := p.StandardPilot.QueueMetadataChanged(ctx, exec, params); err != nil {
		return err
	}
	if p == nil || p.queueStore == nil || params == nil {
		return nil
	}
	trimmed := bytes.TrimSpace(params.Metadata)
	if len(trimmed) == 0 {
		p.queueStore.setConcurrencyOverride(params.Queue, nil)
		return nil
	}
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &envelope); err != nil {
		return fmt.Errorf("riverpro: decode queue %q metadata: %w", params.Queue, err)
	}
	rawConc, exists := envelope["concurrency"]
	if !exists {
		p.queueStore.setConcurrencyOverride(params.Queue, nil)
		return nil
	}
	rawConcTrimmed := bytes.TrimSpace(rawConc)
	if len(rawConcTrimmed) == 0 || bytes.Equal(rawConcTrimmed, []byte("null")) {
		p.queueStore.setConcurrencyOverride(params.Queue, nil)
		return nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(rawConcTrimmed, &obj); err != nil {
		return fmt.Errorf("riverpro: decode queue %q concurrency override: %w", params.Queue, err)
	}
	if len(obj) == 0 {
		p.queueStore.setConcurrencyOverride(params.Queue, nil)
		return nil
	}
	var cfg ConcurrencyConfig
	if err := json.Unmarshal(rawConcTrimmed, &cfg); err != nil {
		return fmt.Errorf("riverpro: decode queue %q concurrency override: %w", params.Queue, err)
	}
	if err := validateConcurrencyConfig(params.Queue, cfg); err != nil {
		return err
	}
	p.queueStore.setConcurrencyOverride(params.Queue, &cfg)
	return nil
}

func (p *proPilot[TTx]) ProducerKeepAlive(ctx context.Context, exec riverdriver.Executor, params *riverdriver.ProducerKeepAliveParams) error {
	_, err := (&prodriver.Executor{Executor: exec}).ProducerKeepAlive(ctx, &prodriver.ProducerKeepAliveParams{ID: params.ID, QueueName: params.QueueName, Schema: params.Schema})
	return err
}

func (p *proPilot[TTx]) ProducerShutdown(ctx context.Context, exec riverdriver.Executor, params *riverpilot.ProducerShutdownParams) error {
	// River starts producer cleanup with very small retry deadlines (100ms,
	// 500ms, ...). A brief PostgreSQL lock can therefore emit noisy errors even
	// though cleanup succeeds on a later attempt. Producer removal is a bounded
	// shutdown operation, so give it one realistic budget independent of those
	// per-attempt deadlines.
	cleanupCtx, cancel := producerShutdownContext(ctx)
	defer cancel()
	return (&prodriver.Executor{Executor: exec}).ProducerDelete(cleanupCtx, &prodriver.ProducerDeleteParams{ID: params.ProducerID, Schema: params.Schema})
}

func producerShutdownContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), producerShutdownTimeout)
}

type proProducerState struct {
	mu        sync.Mutex
	queue     string
	partition PartitionConfig
	running   map[int64]*rivertype.JobRow
}

func (s *proProducerState) JobFinish(job *rivertype.JobRow) {
	if s == nil || job == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.running, job.ID)
}

func (s *proProducerState) add(jobs []*rivertype.JobRow) {
	if s == nil || len(jobs) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running == nil {
		s.running = make(map[int64]*rivertype.JobRow, len(jobs))
	}
	for _, job := range jobs {
		if job != nil {
			s.running[job.ID] = job
		}
	}
}

func (s *proProducerState) snapshot() ([]string, []int32) {
	if s == nil {
		return nil, nil
	}
	return s.snapshotFor(s.partition)
}

func (s *proProducerState) snapshotFor(partition PartitionConfig) ([]string, []int32) {
	if s == nil {
		return nil, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	grouped := make(map[string]int32, len(s.running))
	for _, job := range s.running {
		if job != nil {
			grouped[concurrencyPartitionKey(job, partition)]++
		}
	}
	keys := make([]string, 0, len(grouped))
	for key := range grouped {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	counts := make([]int32, len(keys))
	for i, key := range keys {
		counts[i] = grouped[key]
	}
	return keys, counts
}

func lookupNestedJSONArg(raw map[string]json.RawMessage, segments []string) json.RawMessage {
	if len(raw) == 0 || len(segments) == 0 {
		return nil
	}
	cur, ok := raw[segments[0]]
	if !ok {
		return nil
	}
	for _, seg := range segments[1:] {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(cur, &obj); err != nil || obj == nil {
			return nil
		}
		next, ok := obj[seg]
		if !ok {
			return nil
		}
		cur = next
	}
	return cur
}

func concurrencyPartitionKey(job *rivertype.JobRow, partition PartitionConfig) string {
	parts := make([]string, 0, 2)
	if partition.ByKind {
		parts = append(parts, "kind="+job.Kind)
	}
	if partition.ByArgs != nil {
		args := string(job.EncodedArgs)
		if len(partition.ByArgs) > 0 {
			var raw map[string]json.RawMessage
			_ = json.Unmarshal(job.EncodedArgs, &raw)
			keys := append([]string(nil), partition.ByArgs...)
			sort.Strings(keys)
			var b strings.Builder
			b.WriteByte('{')
			for i, key := range keys {
				if i > 0 {
					b.WriteString(", ")
				}
				name, _ := json.Marshal(key)
				b.Write(name)
				b.WriteString(": ")
				segments, err := prodriver.ParsePartitionArgPath(key)
				var value json.RawMessage
				if err == nil {
					value = lookupNestedJSONArg(raw, segments)
				}
				if len(value) > 0 {
					b.Write(bytes.TrimSpace(value))
				} else {
					b.WriteString("null")
				}
			}
			b.WriteByte('}')
			args = b.String()
		}
		parts = append(parts, "args="+args)
	}
	if len(parts) == 0 {
		return "queue=" + job.Queue
	}
	return strings.Join(parts, "|")
}

func (p *proPilot[TTx]) queueConfig(queue string) (QueueConfig, bool) {
	if p == nil {
		return QueueConfig{}, false
	}
	if p.queueStore != nil {
		return p.queueStore.proQueue(queue)
	}
	if queue == "" {
		queue = "default"
	}
	if p.config == nil || p.config.ProQueues == nil {
		return QueueConfig{}, false
	}
	qc, ok := p.config.ProQueues[queue]
	return qc, ok
}

func (p *proPilot[TTx]) effectiveConcurrency(queue string) (ConcurrencyConfig, bool) {
	if p == nil {
		return ConcurrencyConfig{}, false
	}
	if p.queueStore != nil {
		return p.queueStore.effectiveConcurrency(queue)
	}
	qc, ok := p.queueConfig(queue)
	if !ok {
		return ConcurrencyConfig{}, false
	}
	return qc.Concurrency, true
}

func (p *proPilot[TTx]) isEphemeral(job *riverdriver.JobInsertFastParams) bool {
	if job == nil {
		return false
	}
	if _, ok := job.Args.(JobArgsWithEphemeralOpts); ok {
		return true
	}
	qc, ok := p.queueConfig(job.Queue)
	return ok && qc.Ephemeral.Enabled
}

func metadataMap(data []byte) map[string]any {
	m := map[string]any{}
	if len(data) > 0 {
		_ = json.Unmarshal(data, &m)
	}
	return m
}

func isTruthy(v any) bool {
	switch t := v.(type) {
	case bool:
		return t
	case string:
		return t == "true"
	default:
		return false
	}
}

func batchKey(kind string, encodedArgs []byte, byArgs bool, args any) string {
	parts := []string{"kind=" + kind}
	if byArgs {
		parts = append(parts, "args="+selectedArgsFingerprint(encodedArgs, args, "batch"))
	}
	return stableKey(parts...)
}

func sequenceKey(queue, kind string, encodedArgs []byte, opts SequenceOpts, args any) string {
	parts := []string{}
	if opts.ByQueue {
		parts = append(parts, "queue="+queue)
	}
	if opts.KindGroup != "" {
		parts = append(parts, "kind_group="+opts.KindGroup)
	} else if !opts.ExcludeKind {
		parts = append(parts, "kind="+kind)
	}
	if opts.ByArgs {
		parts = append(parts, "args="+selectedArgsFingerprint(encodedArgs, args, "sequence"))
	}
	if len(parts) == 0 {
		parts = append(parts, "kind="+kind)
	}
	return stableKey(parts...)
}

func selectedArgsFingerprint(encodedArgs []byte, args any, tag string) string {
	selected := selectedTaggedFields(args, tag)
	if len(selected) > 0 {
		data, _ := json.Marshal(selected)
		return string(data)
	}
	return string(encodedArgs)
}

func selectedTaggedFields(args any, tag string) map[string]any {
	out := map[string]any{}
	v := reflect.ValueOf(args)
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return out
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return out
	}
	t := v.Type()
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if f.PkgPath != "" {
			continue
		}
		if !strings.Contains(f.Tag.Get("river"), tag) {
			continue
		}
		name := f.Tag.Get("json")
		if idx := strings.IndexByte(name, ','); idx >= 0 {
			name = name[:idx]
		}
		if name == "" {
			name = f.Name
		}
		if name == "-" {
			continue
		}
		out[name] = v.Field(i).Interface()
	}
	return out
}

func stableKey(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func sequenceActiveCounts(ctx context.Context, exec riverdriver.Executor, schema string, jobs []sequenceInsertJob) (map[string]int, error) {
	counts := make(map[string]int)
	if exec == nil || len(jobs) == 0 {
		return counts, nil
	}
	type lookup struct {
		Queue string `json:"queue"`
		Key   string `json:"key"`
	}
	unique := make(map[string]lookup, len(jobs))
	for _, item := range jobs {
		if item.key == "" {
			continue
		}
		unique[sequenceLookupKey(item.queue, item.key)] = lookup{Queue: item.queue, Key: item.key}
	}
	lookups := make([]lookup, 0, len(unique))
	for _, item := range unique {
		lookups = append(lookups, item)
	}
	payload, err := json.Marshal(lookups)
	if err != nil {
		return nil, err
	}
	type countRow struct {
		Queue string `json:"queue"`
		Key   string `json:"key"`
		Count int    `json:"count"`
	}
	var encodedCounts []byte
	err = exec.QueryRow(ctx, fmt.Sprintf(`
		WITH requested AS (
			SELECT queue, key
			FROM jsonb_to_recordset($1::jsonb) AS x(queue text, key text)
		), grouped AS (
			SELECT r.queue, r.key, count(j.id)::integer AS count
			FROM requested AS r
			LEFT JOIN %s AS j
			  ON j.metadata->>$2 = r.key
			 AND (
				j.state IN ('available','running','retryable','scheduled','pending')
				OR (j.state = 'cancelled' AND coalesce(j.metadata->>$3, 'false') <> 'true')
				OR (j.state = 'discarded' AND coalesce(j.metadata->>$4, 'false') <> 'true')
			 )
			GROUP BY r.queue, r.key
		)
		SELECT coalesce(json_agg(grouped ORDER BY queue, key), '[]'::json)
		FROM grouped
	`, qTableName(schema, "river_job")), payload, metadataKeySequenceKey, metadataKeySequenceContinueOnCancelled, metadataKeySequenceContinueOnDiscarded).Scan(&encodedCounts)
	if err != nil {
		return nil, err
	}
	var grouped []countRow
	if err := json.Unmarshal(encodedCounts, &grouped); err != nil {
		return nil, err
	}
	for _, item := range grouped {
		counts[sequenceLookupKey(item.Queue, item.Key)] = item.Count
	}
	return counts, nil
}

func sequenceLookupKey(queue, key string) string {
	return queue + "\x00" + key
}

func schemaFromParams(params *riverdriver.JobSetStateIfRunningManyParams) string {
	if params == nil {
		return ""
	}
	return params.Schema
}

func sequenceShouldContinue(state rivertype.JobState, metadata map[string]any) bool {
	switch state {
	case rivertype.JobStateCompleted:
		return true
	case rivertype.JobStateCancelled:
		return isTruthy(metadata[metadataKeySequenceContinueOnCancelled])
	case rivertype.JobStateDiscarded:
		return isTruthy(metadata[metadataKeySequenceContinueOnDiscarded])
	default:
		return false
	}
}

func qTableName(schema, table string) string {
	if schema == "" {
		schema = "river"
	}
	return quoteIdent(schema) + "." + quoteIdent(table)
}

func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

func ptrTimeProPilot(t time.Time) *time.Time { return &t }
