package pebble

import (
	"bytes"
	"context"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/ipni/go-indexer-core/metrics"
	"go.opencensus.io/stats"
)

// removalBatchSize is the most multihash keys checked and deleted under one hold
// of the put lock. It bounds how long a Put waits for the cleanup.
const removalBatchSize = 1000

// removeCandidates deletes the candidates, multihash keys in key order, that
// have an empty value, and takes them out of the Deleted totals. The
// merge-deletes of their slots must be committed before. A candidate that is not
// empty, as when a Put gave it a new slot, is kept.
//
// The put lock is taken for removalBatchSize keys at a time and released in
// between, so that waiting Puts commit before the next keys. When ctx is done,
// the keys not yet reached stay in the store.
func (r *meteringRunner) removeCandidates(
	ctx context.Context,
	candidates [][]byte,
	scanID uint64,
	counters *multihashScanCounters,
) error {
	for len(candidates) > 0 {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		n := min(len(candidates), removalBatchSize)
		if err := r.removeCandidateBatch(candidates[:n], scanID, counters); err != nil {
			return err
		}
		candidates = candidates[n:]
	}
	return nil
}

// removeCandidateBatch reads every candidate again and deletes those that are
// empty, all under one hold of the put lock. The updated totals are part of the
// same commit.
//
// A Put merges its slots without reading the key, so a delete that commits
// after such a merge would drop the new slot. The put lock prevents that: a Put
// has either committed before the read here, which then sees its slot, or
// commits after the delete, which leaves its slot in place. Removals take no
// put lock. They never add a slot, so an empty key stays empty.
func (r *meteringRunner) removeCandidateBatch(
	candidates [][]byte,
	scanID uint64,
	counters *multihashScanCounters,
) error {
	b := r.db.NewBatch()
	defer b.Close()

	var deletedKeys, deletedKeyBytes uint64
	kept := 0

	// New Puts wait from this call on, also while it waits for earlier ones
	lockStart := time.Now()
	r.putLock.Lock()
	defer r.putLock.Unlock()
	lockWaitMs := metrics.MsecSince(lockStart)

	// The iterator reads the store as of its creation, so it is opened under
	// the lock
	iter, err := r.db.NewIter(&pebble.IterOptions{
		LowerBound: candidates[0],
		UpperBound: multihashScanUpper,
	})
	if err != nil {
		return err
	}
	defer iter.Close()

	for _, key := range candidates {
		if !iter.SeekGE(key) || !bytes.Equal(iter.Key(), key) {
			if err := iter.Error(); err != nil {
				return err
			}
			// The key is already gone
			continue
		}
		// Reading the value applies all merges of the key
		value, err := iter.ValueAndErr()
		if err != nil {
			return err
		}
		if len(value) != 0 {
			kept++
			continue
		}
		if err := b.Delete(key, nil); err != nil {
			return err
		}
		deletedKeys++
		deletedKeyBytes += uint64(len(key))
	}

	if !b.Empty() {
		counters.totals.Deleted.Entries -= deletedKeys
		counters.totals.Deleted.KeyBytes -= deletedKeyBytes
		// No provider rows change
		if err := counters.writeModifiedCounters(b, scanID, nil); err != nil {
			return err
		}
		if err := b.Commit(pebble.NoSync); err != nil {
			return err
		}
	}

	stats.Record(context.Background(),
		metrics.MeteringCleanupMultihashes.M(int64(deletedKeys)),
		metrics.MeteringCleanupKeyBytes.M(int64(deletedKeyBytes)),
		metrics.MeteringCleanupMultihashesKept.M(int64(kept)),
		metrics.MeteringCleanupLockMs.M(metrics.MsecSince(lockStart)),
		metrics.MeteringCleanupLockWaitMs.M(lockWaitMs),
	)
	return nil
}
