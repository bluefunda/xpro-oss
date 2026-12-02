// Package process orchestrates the read → parse → batch → insert pipeline:
// split file names into DB-aware batches, run each batch in its own
// goroutine bounded by a worker pool (not one goroutine per file — see
// xpro's AGENTS.md notes on why unbounded fan-out doesn't scale safely),
// and retry a batch inline (once by default; see Pipeline.MaxAttempts) when the
// whole transaction fails with a transient, connection-level error. This inline retry replaces the separate
// retry-processor daemon xpro used.
package process

import (
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"math"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/bluefunda/xpro-oss/db"
	"github.com/bluefunda/xpro-oss/model"
	"github.com/bluefunda/xpro-oss/parser"
)

// defaultMaxErrors caps Result.Errors so a run with a million bad rows can't
// balloon memory or the /status response.
const defaultMaxErrors = 100

// Inserter is the subset of db.Inserter that Pipeline actually uses — a
// small, consumer-defined interface.
type Inserter interface {
	InsertBatch(ctx context.Context, records []model.Record) (db.BatchResult, error)
	DefaultBatchSize() int
}

// Pipeline wires one source through the mapping-driven parser into one
// target for a single run. Source is only read: whoever created it (and
// connected it, if it needs a session) owns closing it.
type Pipeline struct {
	Source    fs.FS
	Mapping   []parser.Mapping
	Target    Inserter
	BatchSize int          // 0 = Target.DefaultBatchSize()
	Workers   int          // 0 = 8
	Limit     int          // 0 = no limit; otherwise cap the number of files processed this run
	MaxErrors int          // 0 = 100; cap on Result.Errors entries kept
	Logger    *slog.Logger // nil = slog.Default()

	// Retry policy for a batch whose whole transaction failed with a
	// transient error (see runBatch). Zero values reproduce the original
	// behaviour: one retry, no pause.
	MaxAttempts   int           // total tries per batch including the first; 0 = 2 (one retry), 1 = never retry
	RetryDelay    time.Duration // pause before the first retry; doubles on each further retry; 0 = none
	RetryMaxDelay time.Duration // cap on the pause between retries; 0 = no cap
	RetryJitter   bool          // randomize each pause in [0, delay] ("full jitter")

	// StatementTimeout bounds one InsertBatch attempt; 0 = no per-batch
	// deadline (only the run's context applies). A batch that times out is
	// failed, not retried: db.Retryable treats context.DeadlineExceeded as
	// non-retryable because the outcome of a timed-out commit is unknown.
	StatementTimeout time.Duration

	// File selection, applied to each file's base name before Limit. Include
	// and Exclude are path.Match globs (Exclude wins; empty Include = all).
	// MinAge skips files modified more recently than this; 0 = no check.
	Include []string
	Exclude []string
	MinAge  time.Duration

	// Memory bounds. A file larger than MaxFileSize fails before it is read;
	// 0 = no limit. MaxBatchBytes closes a batch early once the listed file
	// sizes add up past it (a larger single file still gets its own batch);
	// 0 = batches are bounded by BatchSize only. Peak memory scales with
	// Workers x batch size x file size, so these cap the file-size term.
	MaxFileSize   int64
	MaxBatchBytes int64
}

// defaultMaxAttempts keeps the original "retry once" behaviour.
const defaultMaxAttempts = 2

// Result summarizes one pipeline run. Every file is accounted for:
// Inserted + Duplicates + Failed == Files unless the run was interrupted (see
// Run). Duplicates is always 0 unless target.skipDuplicates is set.
type Result struct {
	Files    int `json:"files"`
	Inserted int `json:"inserted"`
	// Duplicates counts files whose row was rejected by a unique constraint
	// and skipped on purpose (target.skipDuplicates): already loaded, not failed.
	Duplicates int `json:"duplicates,omitempty"`
	// Failed counts files that were not inserted: unreadable, unparseable,
	// rejected by the database, or never started because the run was cancelled.
	Failed  int `json:"failed"`
	Batches int `json:"batches"`
	// Skipped counts files left for a later run because they were newer than
	// MinAge. They are not part of Files.
	Skipped int      `json:"skipped,omitempty"`
	Errors  []string `json:"errors,omitempty"`
	// ErrorsOmitted counts failures beyond the MaxErrors kept in Errors.
	ErrorsOmitted int           `json:"errorsOmitted,omitempty"`
	Elapsed       time.Duration `json:"elapsedNs"`
}

func (r *Result) addError(max int, msg string) {
	if len(r.Errors) < max {
		r.Errors = append(r.Errors, msg)
		return
	}
	r.ErrorsOmitted++
}

// Run lists every file the Source has, splits it into batches, and drains
// them through a bounded worker pool. If ctx is cancelled mid-run, batches
// not yet started are counted as failed, in-flight batches finish or abort
// with their database calls, and Run returns the partial Result together
// with an error wrapping ctx.Err() (unless everything had already succeeded).
func (p *Pipeline) Run(ctx context.Context) (Result, error) {
	start := time.Now()
	log := p.Logger
	if log == nil {
		log = slog.Default()
	}
	maxErrors := p.MaxErrors
	if maxErrors <= 0 {
		maxErrors = defaultMaxErrors
	}

	entries, err := fs.ReadDir(p.Source, ".")
	if err != nil {
		return Result{}, fmt.Errorf("list source: %w", err)
	}
	names, tooNew, err := p.selectFiles(entries, log)
	if err != nil {
		return Result{}, fmt.Errorf("select files: %w", err)
	}
	if tooNew > 0 {
		log.Info("skipped files newer than minAge", "count", tooNew, "minAge", p.MinAge)
	}
	if p.Limit > 0 && len(names) > p.Limit {
		names = names[:p.Limit]
	}
	sizes := p.fileSizes(entries)
	names, oversized := p.splitOversized(names, sizes)

	batchSize := p.BatchSize
	if batchSize <= 0 {
		batchSize = p.Target.DefaultBatchSize()
	}
	workers := p.Workers
	if workers <= 0 {
		workers = 8
	}
	batches := splitBatches(names, batchSize, sizes, p.MaxBatchBytes)

	log.Info("pipeline run starting", "files", len(names)+len(oversized), "batches", len(batches), "batchSize", batchSize, "workers", workers)

	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup
	var mu sync.Mutex
	res := Result{Files: len(names) + len(oversized), Failed: len(oversized), Batches: len(batches), Skipped: tooNew}
	for _, e := range oversized {
		log.Error("file too large", "err", e)
		res.addError(maxErrors, e.Error())
	}

	skipped := 0
dispatch:
	for i, batch := range batches {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			for _, rest := range batches[i:] {
				skipped += len(rest)
			}
			break dispatch
		}
		wg.Add(1)
		go func(idx int, names []string) {
			defer wg.Done()
			defer func() { <-sem }()
			defer func() {
				if r := recover(); r != nil {
					log.Error("batch panicked", "batch", idx, "panic", r)
					mu.Lock()
					res.Failed += len(names)
					res.addError(maxErrors, fmt.Sprintf("batch %d panicked: %v", idx, r))
					mu.Unlock()
				}
			}()

			br := p.runBatch(ctx, log, idx, names)

			mu.Lock()
			res.Inserted += br.Success
			res.Failed += br.Failed
			res.Duplicates += br.Duplicates
			for _, e := range br.Errors {
				res.addError(maxErrors, e.Error())
			}
			mu.Unlock()
		}(i, batch)
	}
	wg.Wait()

	if skipped > 0 {
		res.Failed += skipped
		res.addError(maxErrors, fmt.Sprintf("%d files not processed: %v", skipped, ctx.Err()))
	}
	var runErr error
	if ctx.Err() != nil && res.Failed > 0 {
		runErr = fmt.Errorf("run interrupted: %w", ctx.Err())
	}

	res.Elapsed = time.Since(start)
	log.Info("pipeline run finished", "inserted", res.Inserted, "failed", res.Failed, "elapsed", res.Elapsed)
	return res, runErr
}

// runBatch reads + parses one batch of files and inserts the result. Files
// that can't be read or parsed are counted as failed (with their error) —
// never silently dropped. When the whole transaction fails with a transient
// error (db.Retryable: dropped connection, timeout — not a server-side error
// or an uncertain commit) and no row got through, it retries the batch (see
// insertWithRetry). Per-row
// failures are already isolated by the Inserter and are not retried, since
// re-running a partially-successful batch risks duplicate-key errors on the
// rows that already committed.
func (p *Pipeline) runBatch(ctx context.Context, log *slog.Logger, idx int, names []string) db.BatchResult {
	var out db.BatchResult
	records := make([]model.Record, 0, len(names))
	for _, name := range names {
		raw, err := p.readFile(name)
		if err != nil {
			log.Error("read", "batch", idx, "file", name, "err", err)
			out.Failed++
			out.Errors = append(out.Errors, fmt.Errorf("%s: read: %w", name, err))
			continue
		}
		rec, err := parser.Parse(name, raw, p.Mapping)
		if err != nil {
			log.Error("parse", "batch", idx, "file", name, "err", err)
			out.Failed++
			out.Errors = append(out.Errors, fmt.Errorf("%s: %w", name, err))
			continue
		}
		records = append(records, rec)
	}
	if len(records) == 0 {
		return out
	}

	result, err := p.insertWithRetry(ctx, log, idx, records)

	if err != nil {
		// Transaction-level failure: report why, not just how many.
		out.Errors = append(out.Errors, fmt.Errorf("batch %d: %w", idx, err))
	}
	out.Success += result.Success
	out.Failed += result.Failed
	out.Duplicates += result.Duplicates
	out.Errors = append(out.Errors, result.Errors...)
	return out
}

// wholeBatchFailed reports whether InsertBatch failed at the transaction level
// with nothing committed: the only case where a retry cannot duplicate rows.
func wholeBatchFailed(res db.BatchResult, err error, records int) bool {
	return err != nil && res.Success == 0 && res.Failed == records
}

// insertWithRetry inserts records, retrying the whole batch up to
// MaxAttempts-1 times, and only when the whole transaction failed (no row got
// through) with a transient error (db.Retryable: dropped connection, network
// timeout; never a server-side error, a deadline, or an uncertain commit).
// If the retries all fail, the first attempt's result and error are returned.
func (p *Pipeline) insertWithRetry(ctx context.Context, log *slog.Logger, idx int, records []model.Record) (db.BatchResult, error) {
	attempts := p.MaxAttempts
	if attempts <= 0 {
		attempts = defaultMaxAttempts
	}
	result, err := p.insertOnce(ctx, records)
	lastRes, lastErr := result, err
	for retry := 1; retry < attempts; retry++ {
		if !wholeBatchFailed(lastRes, lastErr, len(records)) || !db.Retryable(lastErr) || ctx.Err() != nil {
			break
		}
		log.Warn("batch failed entirely, retrying", "batch", idx, "retry", retry, "of", attempts-1, "err", lastErr)
		if d := backoff(p.RetryDelay, p.RetryMaxDelay, retry, p.RetryJitter); d > 0 {
			t := time.NewTimer(d)
			select {
			case <-t.C:
			case <-ctx.Done():
				t.Stop()
			}
		}
		if ctx.Err() != nil {
			break
		}
		lastRes, lastErr = p.insertOnce(ctx, records)
		if lastErr == nil || lastRes.Success > 0 {
			return lastRes, lastErr
		}
	}
	return result, err
}

// insertOnce runs one InsertBatch attempt under StatementTimeout, if set.
func (p *Pipeline) insertOnce(ctx context.Context, records []model.Record) (db.BatchResult, error) {
	if p.StatementTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, p.StatementTimeout)
		defer cancel()
	}
	return p.Target.InsertBatch(ctx, records)
}

// backoff returns the pause before retry number retry (1-based): base doubled
// per earlier retry, capped at max when max > 0, and with jitter a uniformly
// random value in [0, that].
func backoff(base, max time.Duration, retry int, jitter bool) time.Duration {
	if base <= 0 {
		return 0
	}
	d := base
	for i := 1; i < retry && (max <= 0 || d < max); i++ {
		if d > math.MaxInt64/2 {
			break
		}
		d *= 2
	}
	if max > 0 && d > max {
		d = max
	}
	if jitter {
		d = time.Duration(rand.Int64N(int64(d) + 1))
	}
	return d
}

// splitInGroups splits names into batches of at most groupSize.
func splitInGroups(names []string, groupSize int) [][]string {
	if len(names) == 0 {
		return nil
	}
	if len(names) <= groupSize {
		return [][]string{names}
	}
	var groups [][]string
	for i := 0; i < len(names); i += groupSize {
		end := i + groupSize
		if end > len(names) {
			end = len(names)
		}
		groups = append(groups, names[i:end])
	}
	return groups
}
