// Package fetcher (fetcher.go) implements the cycle loop: time.Ticker,
// bounded work channel, worker pool, batched storage UPSERT, deduped
// hash-mismatch logging, and per-cycle summary log.
//
// Spec: openspec/specs/pool-offchain-fetcher/spec.md §poll-cycle.
package fetcher

import (
	"context"
	"log/slog"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cardano-community/koios-artifacts/pool-meta-fetcher/internal/config"
	"github.com/cardano-community/koios-artifacts/pool-meta-fetcher/internal/storage"
)

// DBStore is the storage surface the fetcher needs. It is implemented by
// *storage.Pool in production and by fakes in tests.
type DBStore interface {
	DiscoverWorkItems(ctx context.Context, batchSize int, pollStaleAfter, minPollAfter time.Duration, allowList, denyList []string, afterPoolID int64) ([]storage.WorkItem, error)
	UpsertBatch(ctx context.Context, batch []storage.PoolMetadata) error
	MarkPoolAttempted(ctx context.Context, poolID, lastPoolUpdateID int64, metaURL string, succeeded bool, baseSeconds, maxExponent int) error
}

// Fetcher is the cycle driver.
type Fetcher struct {
	cfg  atomic.Pointer[config.Config]
	db   DBStore
	pool atomic.Pointer[PoolFetcher]
	log  atomic.Pointer[slog.Logger]

	// Per-cycle summaries (exposed at /debug/pools when enabled).
	statsLk     sync.Mutex
	lastCycleAt time.Time
	lastSucc    atomic.Uint64
	lastFail    atomic.Uint64
	lastSkip    atomic.Uint64
	lastDurMS   atomic.Int64

	// currentTicker holds the live *time.Ticker so we can swap it on SIGHUP
	// without leaking the old one. Mutated only inside reloadConfig.
	currentTicker atomic.Pointer[time.Ticker]
}

// New constructs a Fetcher. The PoolFetcher is built from the same config so
// that per-cycle settings (timeouts, content-type allowlist, body caps,
// user-agent, hash algorithm) all stay in lockstep.
func New(cfg *config.Config, db DBStore, pf *PoolFetcher, logger *slog.Logger) *Fetcher {
	if logger == nil {
		logger = slog.Default()
	}
	f := &Fetcher{db: db}
	f.log.Store(logger.With(slog.String("subsystem", "fetcher")))
	f.cfg.Store(cfg)
	f.pool.Store(pf)
	return f
}

// SetPoolFetcher swaps the runtime PoolFetcher after a live reload.
func (f *Fetcher) SetPoolFetcher(pf *PoolFetcher) {
	if pf != nil {
		f.pool.Store(pf)
	}
}

// SetLogger swaps the fetcher logger after a live reload.
func (f *Fetcher) SetLogger(l *slog.Logger) {
	if l == nil {
		l = slog.Default()
	}
	f.log.Store(l.With(slog.String("subsystem", "fetcher")))
}

func (f *Fetcher) logger() *slog.Logger {
	if l := f.log.Load(); l != nil {
		return l
	}
	return slog.Default()
}

// currentCfg returns the live config. Reads are lock-free and race-free.
func (f *Fetcher) currentCfg() *config.Config {
	return f.cfg.Load()
}

// ReloadConfig swaps in a new config and recreates the ticker with the
// new poll interval. Safe to call from a SIGHUP handler goroutine.
func (f *Fetcher) ReloadConfig(cfg *config.Config) {
	f.cfg.Store(cfg)
	if old := f.currentTicker.Swap(time.NewTicker(cfg.PollInterval())); old != nil {
		old.Stop()
	}
}

// Run blocks until ctx is cancelled, ticking on the live poll interval.
// The interval is re-read on every tick so SIGHUP-reloaded config takes
// effect at the next tick boundary.
func (f *Fetcher) Run(ctx context.Context) error {
	ticker := time.NewTicker(f.currentCfg().PollInterval())
	f.currentTicker.Store(ticker)

	// Run one cycle immediately at startup.
	f.runCycle(ctx)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			f.runCycle(ctx)
			// If SIGHUP swapped the ticker while we were running, adopt it.
			if nt := f.currentTicker.Load(); nt != ticker {
				ticker.Stop()
				ticker = nt
			}
		}
	}
}

// runCycle performs one discovery-then-fetch-then-store iteration.
func (f *Fetcher) runCycle(ctx context.Context) {
	start := time.Now()
	cfg := f.currentCfg()
	cycleCtx, cancel := context.WithTimeout(ctx, f.intervalTimeout())
	defer cancel()
	if pf := f.pool.Load(); pf != nil {
		pf.BeginCycle()
	}

	batchSize := cfg.Fetch.WorkQueue.BatchSize
	if batchSize < 1 {
		batchSize = 100
	}
	var skipped, succeeded, failed int
	var afterPoolID int64
	for {
		items, err := f.db.DiscoverWorkItems(
			cycleCtx,
			batchSize,
			cfg.PollInterval(),
			cfg.MinPollInterval(),
			cfg.Fetch.WorkQueue.PoolIDAllowList,
			cfg.Fetch.WorkQueue.PoolIDDenyList,
			afterPoolID,
		)
		if err != nil {
			f.logger().Error("discover_work_items failed", slog.String("err", err.Error()))
			break
		}
		if len(items) == 0 {
			break
		}
		afterPoolID = items[len(items)-1].PoolID
		work := f.applyFilterLists(items)
		skipped += len(items) - len(work)

		if len(work) > 0 {
			batchSucceeded, batchFailed := f.processBatch(cycleCtx, cfg, work)
			succeeded += batchSucceeded
			failed += batchFailed
		}
		if len(items) < batchSize || cycleCtx.Err() != nil {
			break
		}
	}

	f.recordStats(start, skipped, succeeded, failed)
}

func (f *Fetcher) processBatch(ctx context.Context, cfg *config.Config, work []WorkItem) (int, int) {
	results := f.dispatch(ctx, work)
	successResults, upsertBatch := f.collectSuccesses(results)

	writeBatchSize := cfg.Fetch.WorkQueue.WriteBatchSize
	if writeBatchSize < 1 {
		writeBatchSize = 50
	}
	upsertFailedIDs := map[int64]bool{}
	for startIdx := 0; startIdx < len(upsertBatch); startIdx += writeBatchSize {
		endIdx := startIdx + writeBatchSize
		if endIdx > len(upsertBatch) {
			endIdx = len(upsertBatch)
		}
		if err := f.db.UpsertBatch(ctx, upsertBatch[startIdx:endIdx]); err != nil {
			f.logger().Error("upsert_failed",
				slog.Int("rows", endIdx-startIdx),
				slog.String("err", err.Error()),
			)
			for _, r := range successResults[startIdx:endIdx] {
				upsertFailedIDs[r.PoolID] = true
			}
		}
	}

	failedCount := 0
	for _, r := range results {
		if !r.Succeeded() || upsertFailedIDs[r.PoolID] {
			failedCount++
		}
	}
	if failedCount > 0 {
		f.markFailedAttempts(ctx, results, upsertFailedIDs)
	}
	return len(upsertBatch) - len(upsertFailedIDs), failedCount
}

// markFailedAttempts records a failed-attempt marker for every result
// whose payload wasn't fetched OR whose fetched payload failed to upsert.
// baseSeconds controls the exponential-backoff floor (failed_pool_retry_seconds).
//
// For brand-new pools whose first attempt failed, MarkPoolAttempted upserts
// a placeholder row in pool_offchain_metadata (URL only, meta_hash/meta_json
// NULL, is_valid=FALSE) so the discovery query picks the pool back up on
// the failure cadence rather than the success cadence.
func (f *Fetcher) markFailedAttempts(ctx context.Context, results []Result, upsertFailedIDs map[int64]bool) {
	baseSecs := int(f.currentCfg().FailedPoolRetry().Seconds())
	maxExponent := f.currentCfg().Fetch.Retry.MaxAttempts
	for _, r := range results {
		if r.Succeeded() && !upsertFailedIDs[r.PoolID] {
			continue // successful fetch + successful upsert: nothing to mark
		}
		if err := f.db.MarkPoolAttempted(ctx, r.PoolID, r.PoolUpdateID, r.URL, false, baseSecs, maxExponent); err != nil {
			f.logger().Warn("mark_failed_attempt_failed",
				slog.Int64("pool_id", r.PoolID),
				slog.String("err", err.Error()),
			)
		}
	}
}

// intervalTimeout bounds a single cycle to roughly one poll interval.
func (f *Fetcher) intervalTimeout() time.Duration {
	return f.currentCfg().PollInterval()
}

// applyFilterLists applies the allow_list / deny_list rules from
// config.Fetch.WorkQueue against the discovered work items. Filtering happens
// here (not in SQL) so glob patterns can be matched uniformly.
//
// Rules (per spec §fetch-work-queue):
//   - allow_list empty: every pool is eligible.
//   - allow_list non-empty: only pools whose bech32 matches an entry are
//     eligible (exact match OR path-glob match).
//   - deny_list: applied AFTER allow_list; entries win (pool excluded).
func (f *Fetcher) applyFilterLists(items []storage.WorkItem) []WorkItem {
	cfg := f.currentCfg()
	allow := cfg.Fetch.WorkQueue.PoolIDAllowList
	deny := cfg.Fetch.WorkQueue.PoolIDDenyList

	out := make([]WorkItem, 0, len(items))
	for _, wi := range items {
		bech32 := wi.Bech32
		if !poolAllowed(bech32, allow) {
			continue
		}
		if poolMatched(bech32, deny) {
			continue
		}
		if !resolvePoolConfig(cfg, bech32).Enabled {
			continue
		}
		out = append(out, WorkItem{
			PoolID:         wi.PoolID,
			PoolUpdateID:   wi.PoolUpdateID,
			PMRID:          wi.PMRID,
			URL:            wi.URL,
			OnChainHash:    wi.OnChainHash,
			Bech32:         bech32,
			LastPolled:     wi.LastPolled,
			LastPoolUpdate: wi.LastPoolUpdate,
		})
	}
	return out
}

type resolvedPoolConfig struct {
	Enabled         bool
	MaxBodyBytes    int
	Timeout         time.Duration
	UserAgent       string
	PrivateIPPolicy string
}

// resolvePoolConfig applies matching fetch.pools_overrides records on top of
// the global config. Later matching records win over earlier ones.
func resolvePoolConfig(cfg *config.Config, pool string) resolvedPoolConfig {
	res := resolvedPoolConfig{
		Enabled:         cfg.Fetch.Enabled,
		MaxBodyBytes:    cfg.Fetch.Validation.MaxBodyBytes,
		Timeout:         cfg.HTTPTimeout(),
		UserAgent:       cfg.Fetch.HTTP.UserAgent,
		PrivateIPPolicy: string(cfg.Fetch.PrivateIPPolicy),
	}
	lowerPool := strings.ToLower(pool)
	for _, ov := range cfg.Fetch.PoolsOverrides {
		match := strings.ToLower(ov.Match)
		matched := false
		if cfg.Fetch.PoolsOverridesMatch == config.MatchGlob {
			matched, _ = path.Match(match, lowerPool)
		} else {
			matched = match == lowerPool
		}
		if !matched {
			continue
		}
		if n, ok := ov.Int("max_body_bytes"); ok && n > 0 {
			res.MaxBodyBytes = n
		}
		if n, ok := ov.Int("timeout_seconds"); ok && n > 0 {
			res.Timeout = time.Duration(n) * time.Second
		}
		if s, ok := ov.String("user_agent"); ok && s != "" {
			res.UserAgent = s
		}
		if s, ok := ov.String("private_ip_policy"); ok && config.PrivateIPPolicyEnum(s).Valid() {
			res.PrivateIPPolicy = s
		}
		if b, ok := ov.Bool("enabled"); ok {
			res.Enabled = b
		}
	}
	return res
}

// poolAllowed returns true when allow is empty (everyone allowed) or when
// pool matches one of the allow-list entries (exact or glob).
func poolAllowed(pool string, allow []string) bool {
	if len(allow) == 0 {
		return true
	}
	return poolMatched(pool, allow)
}

// poolMatched returns true when pool matches any entry of patterns. An entry
// is treated as an exact match unless it contains a glob metacharacter
// (`*`, `?`, `[`), in which case path.Match is used. The pool-side comparison
// is case-insensitive (bech32 strings are conventionally lowercase).
func poolMatched(pool string, patterns []string) bool {
	pool = strings.ToLower(pool)
	for _, pat := range patterns {
		patL := strings.ToLower(pat)
		if isGlob(patL) {
			if ok, _ := path.Match(patL, pool); ok {
				return true
			}
		} else if patL == pool {
			return true
		}
	}
	return false
}

func isGlob(s string) bool {
	return strings.ContainsAny(s, "*?[")
}

// LogFilterConfig emits the spec-mandated startup (or post-reload) logs for
// fetch.work_queue.pool_id_allow_list / pool_id_deny_list:
//
//   - event=pools_excluded count=<n>     (info,  once)
//   - event=large_deny_list count=<n>   (warn,  when > 100)
//   - event=config_overlap pool_id=<id> (warn,  for each pool in BOTH lists)
func LogFilterConfig(log *slog.Logger, allow, deny []string) {
	if log == nil {
		log = slog.Default()
	}
	if len(deny) > 0 {
		log.Info("pools_excluded", slog.Int("count", len(deny)))
	}
	if len(deny) > 100 {
		log.Warn("large_deny_list",
			slog.Int("count", len(deny)),
			slog.String("hint", "consider if this should be a pools_override match instead"),
		)
	}
	overlap := overlapExact(allow, deny)
	for _, id := range overlap {
		log.Warn("config_overlap", slog.String("pool_id", id))
	}
}

// overlapExact returns the intersection of a and b by exact, case-insensitive
// comparison. Glob entries in either list are NOT counted as overlaps (their
// matches can't be enumerated statically without a pool list).
func overlapExact(a, b []string) []string {
	set := make(map[string]struct{}, len(a))
	for _, x := range a {
		if !isGlob(x) {
			set[strings.ToLower(x)] = struct{}{}
		}
	}
	var out []string
	for _, y := range b {
		if isGlob(y) {
			continue
		}
		if _, ok := set[strings.ToLower(y)]; ok {
			out = append(out, y)
		}
	}
	return out
}

// dispatch runs fetch workers in parallel against the bounded channel.
func (f *Fetcher) dispatch(ctx context.Context, work []WorkItem) []Result {
	if len(work) == 0 {
		return nil
	}
	cfg := f.currentCfg()
	pf := f.pool.Load()
	concurrency := cfg.Fetch.WorkQueue.Concurrency
	maxInflight := cfg.Fetch.WorkQueue.MaxInflight
	if concurrency < 1 {
		concurrency = 1
	}
	if maxInflight < concurrency {
		maxInflight = concurrency
	}
	queue := make(chan WorkItem, maxInflight)
	results := make(chan Result, maxInflight)

	// Feed the queue.
	go func() {
		defer close(queue)
		for _, w := range work {
			select {
			case <-ctx.Done():
				return
			case queue <- w:
			}
		}
	}()

	// Workers.
	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for w := range queue {
				if ctx.Err() != nil {
					return
				}
				resolved := resolvePoolConfig(cfg, w.Bech32)
				results <- *pf.FetchWithOptions(ctx, w, PoolFetchOptions{
					MaxBodyBytes:    resolved.MaxBodyBytes,
					Timeout:         resolved.Timeout,
					UserAgent:       resolved.UserAgent,
					PrivateIPPolicy: resolved.PrivateIPPolicy,
				})
			}
		}()
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	var out []Result
	for r := range results {
		out = append(out, r)
	}
	return out
}

// collectSuccesses returns the successful results and the rows ready for batched UPSERT.
func (f *Fetcher) collectSuccesses(results []Result) ([]Result, []storage.PoolMetadata) {
	now := time.Now().UTC()
	okResults := make([]Result, 0, len(results))
	out := make([]storage.PoolMetadata, 0, len(results))
	for _, r := range results {
		if !r.Succeeded() {
			continue
		}
		okResults = append(okResults, r)
		meta := storage.PoolMetadata{
			PoolID:         r.PoolID,
			MetaURL:        r.URL,
			MetaHash:       r.Validated.MetaHash,
			MetaJSON:       r.Validated.JSON,
			LastPolled:     now,
			LastPoolUpdate: r.PoolUpdateID,
			IsValid:        true,
		}
		out = append(out, meta)
	}
	return okResults, out
}

// recordStats updates the /debug/pools snapshot and emits the per-cycle summary.
func (f *Fetcher) recordStats(start time.Time, skipped, succeeded, failed int) {
	durMS := time.Since(start).Milliseconds()
	f.statsLk.Lock()
	f.lastCycleAt = start
	f.statsLk.Unlock()
	f.lastSucc.Store(uint64(succeeded))
	f.lastFail.Store(uint64(failed))
	f.lastSkip.Store(uint64(skipped))
	f.lastDurMS.Store(durMS)

	f.logger().Info("cycle_summary",
		slog.Int("succeeded", succeeded),
		slog.Int("failed", failed),
		slog.Int("skipped", skipped),
		slog.Int64("duration_ms", durMS),
	)
}

// Snapshot returns a JSON-serialisable summary of the most recent cycle for
// /debug/pools. Safe to call concurrently.
func (f *Fetcher) Snapshot() map[string]any {
	f.statsLk.Lock()
	last := f.lastCycleAt
	f.statsLk.Unlock()

	recent := []map[string]any{}
	if pf := f.pool.Load(); pf != nil {
		for _, rs := range pf.RetrySnapshot(f.currentCfg().Fetch.Poll.FailedPoolRetrySeconds, f.currentCfg().Fetch.Retry.MaxAttempts) {
			recent = append(recent, map[string]any{
				"pool_id":      rs.PoolID,
				"attempts":     rs.Attempts,
				"next_delay_s": int(rs.NextDelay.Seconds()),
			})
		}
	}
	return map[string]any{
		"last_cycle_at":   last.Format(time.RFC3339Nano),
		"succeeded":       f.lastSucc.Load(),
		"failed":          f.lastFail.Load(),
		"skipped":         f.lastSkip.Load(),
		"duration_ms":     f.lastDurMS.Load(),
		"recent_failures": recent,
	}
}
