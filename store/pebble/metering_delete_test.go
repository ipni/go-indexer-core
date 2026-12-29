package pebble

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/ipfs/go-test/random"
	"github.com/ipni/go-indexer-core"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multihash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opencensus.io/stats/view"
)

var deleteKeysConfig = MeteringConfig{
	BatchSize: 50,
	TimeFill:  1,
	Cleanup:   true,
}

// storedMultihashes returns every multihash that has a key in the store, with
// or without slots.
func storedMultihashes(t *testing.T, s *store) []multihash.Multihash {
	t.Helper()
	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: multihashScanLower,
		UpperBound: multihashScanUpper,
	})
	require.NoError(t, err)
	defer iter.Close()

	var mhs []multihash.Multihash
	for valid := iter.First(); valid; valid = iter.Next() {
		mhs = append(mhs, slices.Clone(iter.Key()[1:]))
	}
	require.NoError(t, iter.Error())
	return mhs
}

func multihashKeyOf(mh multihash.Multihash) []byte {
	return append([]byte{byte(multihashKeyPrefix)}, mh...)
}

func scanTotals(t *testing.T, s *store) indexer.StoreTotals {
	t.Helper()
	require.NoError(t, s.metering.runMultihashScan(t.Context(), nil))
	report, err := s.MeteringAllStats(t.Context(), nil)
	require.NoError(t, err)
	return report.Totals
}

func TestMeteringDeletesRemovedMultihashes(t *testing.T) {
	registerMeteringViews(t)
	dir := t.TempDir()
	peers := random.Peers(2)
	kept, removed := peers[0], peers[1]

	// More removed keys than one group and one scan batch hold
	removedMhs := random.Multihashes(2*removalBatchSize + 10)
	mixed, live := random.Multihashes(3), random.Multihashes(3)

	cfg := deleteKeysConfig
	cfg.BatchSize = removalBatchSize + 100
	s := openStoppedMetered(t, dir, cfg)
	putValue(t, s, kept, []byte("live"), []byte("m"), slices.Concat(live, mixed)...)
	putValue(t, s, removed, []byte("a"), []byte("m"), slices.Concat(removedMhs, mixed)...)
	// These keys have two removed slots
	putValue(t, s, removed, []byte("b"), []byte("m"), removedMhs[5:10]...)
	require.NoError(t, s.RemoveProvider(t.Context(), removed))

	totals := scanTotals(t, s)
	require.EqualValues(t, 6, totals.Active.Entries)
	require.EqualValues(t, 6, totals.Active.Slots)
	require.Zero(t, totals.Deleted)
	require.ElementsMatch(t, slices.Concat(live, mixed), storedMultihashes(t, s))

	var keyBytes int
	for _, mh := range removedMhs {
		keyBytes += 1 + len(mh)
	}
	slots := len(removedMhs) + 5 + len(mixed)
	require.EqualValues(t, len(removedMhs), meteringSum(t, "core/metering/cleanup_multihashes"))
	require.EqualValues(t, keyBytes, meteringSum(t, "core/metering/cleanup_key_bytes"))
	require.EqualValues(t, slots, meteringSum(t, "core/metering/cleanup_slots"))
	require.EqualValues(t, slots*marshalledValueKeyLength, meteringSum(t, "core/metering/cleanup_value_bytes"))
	require.Zero(t, meteringSum(t, "core/metering/cleanup_multihashes_kept"))
	rows, err := view.RetrieveData("core/metering/cleanup_lock_ms")
	require.NoError(t, err)
	if deleteEmptyKeys {
		// Pebble deletes the keys, so the scan never blocks a Put
		require.Empty(t, rows)
	} else {
		require.Len(t, rows, 1)
		require.GreaterOrEqual(t, rows[0].Data.(*view.DistributionData).Count, int64(3))
	}

	// The deleted keys stay gone, and one of them can be advertised again
	require.NoError(t, s.db.Compact(t.Context(), []byte{0}, []byte{0xff}, false))
	require.ElementsMatch(t, slices.Concat(live, mixed), storedMultihashes(t, s))
	putValue(t, s, removed, []byte("a"), []byte("again"), removedMhs[0])
	require.NoError(t, s.db.Compact(t.Context(), []byte{0}, []byte{0xff}, false))
	require.NoError(t, s.Close())

	s = openStoppedMetered(t, dir, cfg)
	require.ElementsMatch(t, slices.Concat(live, mixed, removedMhs[:1]), storedMultihashes(t, s))
	values, found, err := s.Get(removedMhs[0])
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, []indexer.Value{{ProviderID: removed, ContextID: []byte("a"), MetadataBytes: []byte("again")}}, values)
}

func TestMeteringKeepsRemovedMultihashesWithoutCleanup(t *testing.T) {
	s := openStoppedMetered(t, t.TempDir(), MeteringConfig{BatchSize: 50, TimeFill: 1})
	pid := random.Peers(1)[0]
	mhs := random.Multihashes(3)
	putValue(t, s, pid, []byte("ctx"), []byte("m"), mhs...)
	require.NoError(t, s.RemoveProvider(t.Context(), pid))
	// This key is already empty
	empty := random.Multihashes(1)[0]
	require.NoError(t, s.db.Set(multihashKeyOf(empty), nil, pebble.NoSync))

	totals := scanTotals(t, s)
	require.EqualValues(t, 4, totals.Deleted.Entries)
	require.EqualValues(t, 3, totals.Deleted.Slots)
	require.ElementsMatch(t, append(mhs, empty), storedMultihashes(t, s))
}

func lockTimes(t *testing.T, name string) *view.DistributionData {
	t.Helper()
	rows, err := view.RetrieveData(name)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	return rows[0].Data.(*view.DistributionData)
}

func TestPutLockWaitMetric(t *testing.T) {
	registerMeteringViews(t)
	s := openStoppedMetered(t, t.TempDir(), deleteKeysConfig)
	provider := random.Peers(1)[0]
	mhs := random.Multihashes(2)

	// A Put that does not have to wait is counted too
	putValue(t, s, provider, []byte("a"), []byte("m"), mhs[0])
	require.EqualValues(t, 1, lockTimes(t, "core/metering/put_lock_wait_ms").Count)

	s.putLock.Lock()
	done := make(chan error, 1)
	go func() {
		done <- s.Put(indexer.Value{ProviderID: provider, ContextID: []byte("b"), MetadataBytes: []byte("m")}, mhs[1])
	}()
	// Far longer than the Put needs to reach the lock
	time.Sleep(200 * time.Millisecond)
	s.putLock.Unlock()
	require.NoError(t, <-done)

	waits := lockTimes(t, "core/metering/put_lock_wait_ms")
	require.EqualValues(t, 2, waits.Count)
	require.Greater(t, waits.Max, 10.0)
}

func TestMeteringCleanupLockMetrics(t *testing.T) {
	if deleteEmptyKeys {
		t.Skip("the scan leaves the delete to Pebble")
	}
	registerMeteringViews(t)
	s := openStoppedMetered(t, t.TempDir(), deleteKeysConfig)
	provider := random.Peers(1)[0]
	putValue(t, s, provider, []byte("a"), []byte("m"), random.Multihashes(1)...)
	require.NoError(t, s.RemoveProvider(t.Context(), provider))

	// Hold the lock as a Put does while it commits
	s.putLock.RLock()
	done := make(chan error, 1)
	go func() {
		done <- s.metering.runMultihashScan(t.Context(), nil)
	}()
	// Far longer than the scan needs to reach the lock
	time.Sleep(200 * time.Millisecond)
	s.putLock.RUnlock()
	require.NoError(t, <-done)

	waits := lockTimes(t, "core/metering/cleanup_lock_wait_ms")
	require.EqualValues(t, 1, waits.Count)
	require.Greater(t, waits.Max, 10.0)
	// The total covers the wait and the work after it. They are equal when the
	// clock is too coarse to see the work, as on Windows.
	total := lockTimes(t, "core/metering/cleanup_lock_ms")
	require.EqualValues(t, 1, total.Count)
	require.GreaterOrEqual(t, total.Max, waits.Max)
}

// The scan reads keys without live slots, and some change before it deletes them.
func TestMeteringDeleteChecksAgain(t *testing.T) {
	if deleteEmptyKeys {
		t.Skip("the scan leaves the delete to Pebble")
	}
	registerMeteringViews(t)
	s := openStoppedMetered(t, t.TempDir(), deleteKeysConfig)
	r := s.metering
	pid := random.Peers(1)[0]
	mhs := random.Multihashes(4)
	slices.SortFunc(mhs, func(a, b multihash.Multihash) int { return bytes.Compare(a, b) })
	putValue(t, s, pid, []byte("ctx"), []byte("old"), mhs...)
	require.NoError(t, s.RemoveProvider(t.Context(), pid))

	// Read the keys as the scan does
	providerIDByHash := make(map[string]peer.ID)
	counters := &multihashScanCounters{providers: make(map[string]*indexer.ProviderStats)}
	b := s.db.NewBatch()
	defer b.Close()
	var cleaned cleanupTally
	var removalCandidates [][]byte
	for _, mh := range mhs {
		value, closer, err := s.db.Get(multihashKeyOf(mh))
		require.NoError(t, err)
		require.NoError(t, r.countMultihashScanRecord(counters, multihashKeyOf(mh), value,
			make(map[string]struct{}), providerIDByHash, b, &cleaned, &removalCandidates))
		require.NoError(t, closer.Close())
	}
	require.Len(t, removalCandidates, len(mhs))
	require.Equal(t, cleanupTally{slots: 4, valueBytes: 4 * marshalledValueKeyLength}, cleaned)
	// Every key counts as deleted until it is gone from the store
	keyBytes := uint64(len(multihashKeyOf(mhs[0])))
	require.Equal(t, indexer.EntryMeters{
		Entries: 4, KeyBytes: 4 * keyBytes,
	}, counters.totals.Deleted)

	// One key is advertised again, one is already gone, and one no longer
	// decodes
	want := indexer.Value{ProviderID: pid, ContextID: []byte("ctx"), MetadataBytes: []byte("new")}
	require.NoError(t, s.Put(want, mhs[1]))
	require.NoError(t, b.Commit(pebble.NoSync))
	require.NoError(t, s.db.Delete(multihashKeyOf(mhs[2]), pebble.NoSync))
	require.NoError(t, s.db.Set(multihashKeyOf(mhs[3]), []byte{0x7f}, pebble.NoSync))

	const scanID = 1
	require.NoError(t, r.removeCandidates(t.Context(), removalCandidates, scanID, counters))
	// Only the key that this deleted leaves the totals
	require.Equal(t, indexer.EntryMeters{
		Entries: 3, KeyBytes: 3 * keyBytes,
	}, counters.totals.Deleted)
	stored, err := r.loadScanTotals(s.db, scanID)
	require.NoError(t, err)
	require.Equal(t, &counters.totals, stored)
	// The key that is advertised again has lost its removed slot
	value, closer, err := s.db.Get(multihashKeyOf(mhs[1]))
	require.NoError(t, err)
	require.Len(t, value, marshalledValueKeyLength)
	require.NoError(t, closer.Close())
	require.Equal(t, []multihash.Multihash{mhs[1], mhs[3]}, storedMultihashes(t, s))
	require.EqualValues(t, 1, meteringSum(t, "core/metering/cleanup_multihashes"))
	require.EqualValues(t, 2, meteringSum(t, "core/metering/cleanup_multihashes_kept"))

	values, found, err := s.Get(mhs[1])
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, []indexer.Value{want}, values)
}

func TestMeteringDeleteStopsWhenCancelled(t *testing.T) {
	s := openStoppedMetered(t, t.TempDir(), deleteKeysConfig)
	mh := random.Multihashes(1)[0]
	require.NoError(t, s.db.Set(multihashKeyOf(mh), nil, pebble.NoSync))

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	counters := &multihashScanCounters{totals: indexer.StoreTotals{Deleted: indexer.EntryMeters{Entries: 1}}}
	err := s.metering.removeCandidates(ctx, [][]byte{multihashKeyOf(mh)}, 1, counters)
	require.ErrorIs(t, err, context.Canceled)
	require.EqualValues(t, 1, counters.totals.Deleted.Entries)
	require.Len(t, storedMultihashes(t, s), 1)
}

// A scan stops after its merge-deletes are committed and only one group of the
// emptied keys is deleted. The next scan deletes the other keys, also after a
// compaction has applied the merges.
func TestMeteringDeleteInterrupted(t *testing.T) {
	if deleteEmptyKeys {
		t.Skip("the scan leaves the delete to Pebble")
	}
	const left = 10
	dir := t.TempDir()
	peers := random.Peers(2)
	removedMhs := random.Multihashes(removalBatchSize + left)
	live := random.Multihashes(3)

	cfg := deleteKeysConfig
	cfg.BatchSize = len(removedMhs) + len(live)
	s := openStoppedMetered(t, dir, cfg)
	r := s.metering
	putValue(t, s, peers[0], []byte("ctx"), []byte("m"), live...)
	putValue(t, s, peers[1], []byte("ctx"), []byte("m"), removedMhs...)
	require.NoError(t, s.RemoveProvider(t.Context(), peers[1]))

	progress, err := r.createMultihashScanProgress(t.Context())
	require.NoError(t, err)
	counters := &multihashScanCounters{providers: make(map[string]*indexer.ProviderStats)}
	// The context is checked once for each key and once for each group
	ctx := &cancelAfterCtx{Context: t.Context(), n: cfg.BatchSize + 1}
	_, err = r.runMultihashScanBatch(ctx, progress, counters, make(map[string]peer.ID))
	require.ErrorIs(t, err, context.Canceled)

	// The stored totals match what is left in the store
	require.Len(t, storedMultihashes(t, s), left+len(live))
	totals, err := r.loadScanTotals(s.db, progress.ScanID)
	require.NoError(t, err)
	require.EqualValues(t, left, totals.Deleted.Entries)
	require.Zero(t, totals.Deleted.Slots)
	require.EqualValues(t, len(live), totals.Active.Entries)

	require.NoError(t, s.db.Compact(t.Context(), []byte{0}, []byte{0xff}, false))
	require.NoError(t, s.Close())
	s = openStoppedMetered(t, dir, cfg)
	require.Len(t, storedMultihashes(t, s), left+len(live))

	final := scanTotals(t, s)
	require.Zero(t, final.Deleted)
	require.EqualValues(t, len(live), final.Active.Entries)
	require.ElementsMatch(t, live, storedMultihashes(t, s))
}

// A key whose merges already resolved to an empty value stays through
// compactions until a cleanup scan deletes it.
func TestMeteringRemovesStoredEmptyKeys(t *testing.T) {
	if deleteEmptyKeys {
		t.Skip("Pebble does not store emptied keys")
	}
	registerMeteringViews(t)
	s := openStoppedMetered(t, t.TempDir(), deleteKeysConfig)
	mhs := random.Multihashes(3)
	for _, mh := range mhs {
		require.NoError(t, s.db.Set(multihashKeyOf(mh), nil, pebble.NoSync))
	}
	compact := func() {
		t.Helper()
		require.NoError(t, s.db.Compact(t.Context(), []byte{0}, []byte{0xff}, false))
	}
	compact()
	require.Len(t, storedMultihashes(t, s), len(mhs))

	require.Zero(t, scanTotals(t, s))
	require.EqualValues(t, len(mhs), meteringSum(t, "core/metering/cleanup_multihashes"))
	compact()
	require.Empty(t, storedMultihashes(t, s))
}

// A value that holds bytes the scan does not understand is not deleted.
func TestMeteringKeepsUnknownValues(t *testing.T) {
	registerMeteringViews(t)
	s := openStoppedMetered(t, t.TempDir(), deleteKeysConfig)
	mhs := random.Multihashes(2)

	unknownSlot := make([]byte, marshalledValueKeyLength)
	unknownSlot[0] = marshalledValueKeyLength - 1
	unknownSlot[1] = 0x7f
	require.NoError(t, s.db.Set(multihashKeyOf(mhs[0]), unknownSlot, pebble.NoSync))
	require.NoError(t, s.db.Set(multihashKeyOf(mhs[1]), []byte{0x7f}, pebble.NoSync))

	totals := scanTotals(t, s)
	require.EqualValues(t, 1, totals.Deleted.Entries)
	require.EqualValues(t, 1, totals.Invalid.Entries)
	// The scan does not even try to delete them
	require.Zero(t, meteringSum(t, "core/metering/cleanup_multihashes_kept"))
	require.ElementsMatch(t, mhs, storedMultihashes(t, s))
}

// Writers put and remove contexts of a few multihashes while cleanup scans,
// flushes and compactions run. Each writer owns one provider and keeps a model
// of it, so at every quiet point the store must hold exactly the model. A slot
// lost to a racing delete shows as a missing value.
func TestMeteringDeleteModel(t *testing.T) {
	const (
		writers     = 8
		rounds      = 15
		ops         = 150
		contexts    = 3
		multihashes = 50
		maxPut      = 5
	)
	seed := rand.Int63()
	t.Logf("seed %d", seed)

	dir := t.TempDir()
	cfg := deleteKeysConfig
	cfg.BatchSize = 25
	s := openStoppedMetered(t, dir, cfg)
	pids := random.Peers(writers)
	mhs := random.Multihashes(multihashes)

	type modelValue struct {
		meta string
		mhs  map[int]struct{}
	}
	models := make([]map[string]*modelValue, writers)
	rngs := make([]*rand.Rand, writers)
	for i := range writers {
		models[i] = make(map[string]*modelValue)
		rngs[i] = rand.New(rand.NewSource(seed + int64(i)))
	}

	// checkContext checks what a writer has in one of its contexts. It runs
	// before the context is removed, which would hide a lost slot.
	checkContext := func(w int, ctxID string) error {
		v := models[w][ctxID]
		if v == nil {
			return nil
		}
		want := indexer.Value{ProviderID: pids[w], ContextID: []byte(ctxID), MetadataBytes: []byte(v.meta)}
		for i := range v.mhs {
			values, _, err := s.Get(mhs[i])
			if err != nil {
				return err
			}
			if !slices.ContainsFunc(values, want.Equal) {
				return fmt.Errorf("multihash %d lost context %s of writer %d", i, ctxID, w)
			}
		}
		return nil
	}

	write := func(w, op int) error {
		rng, model := rngs[w], models[w]
		ctxID := strconv.Itoa(rng.Intn(contexts))
		switch n := rng.Intn(10); {
		case n < 5:
			v := model[ctxID]
			if v == nil {
				v = &modelValue{mhs: make(map[int]struct{})}
				model[ctxID] = v
			}
			v.meta = strconv.Itoa(op)
			var put []multihash.Multihash
			for _, i := range rng.Perm(len(mhs))[:1+rng.Intn(maxPut)] {
				v.mhs[i] = struct{}{}
				put = append(put, mhs[i])
			}
			return s.Put(indexer.Value{ProviderID: pids[w], ContextID: []byte(ctxID), MetadataBytes: []byte(v.meta)}, put...)
		case n < 7:
			i := rng.Intn(len(mhs))
			if v := model[ctxID]; v != nil {
				delete(v.mhs, i)
			}
			return s.Remove(indexer.Value{ProviderID: pids[w], ContextID: []byte(ctxID)}, mhs[i])
		case n < 9:
			if err := checkContext(w, ctxID); err != nil {
				return err
			}
			delete(model, ctxID)
			return s.RemoveProviderContext(pids[w], []byte(ctxID))
		default:
			for ctxID := range model {
				if err := checkContext(w, ctxID); err != nil {
					return err
				}
			}
			clear(model)
			return s.RemoveProvider(t.Context(), pids[w])
		}
	}

	check := func() {
		t.Helper()
		for i, mh := range mhs {
			var want []string
			for w, model := range models {
				for ctxID, v := range model {
					if _, ok := v.mhs[i]; ok {
						want = append(want, pids[w].String()+"/"+ctxID+"/"+v.meta)
					}
				}
			}
			values, found, err := s.Get(mh)
			require.NoError(t, err)
			require.Equal(t, len(want) != 0, found)
			var got []string
			for _, v := range values {
				got = append(got, v.ProviderID.String()+"/"+string(v.ContextID)+"/"+string(v.MetadataBytes))
			}
			require.ElementsMatch(t, want, got)
		}
	}

	for round := range rounds {
		stop := make(chan struct{})
		var background, writing sync.WaitGroup
		background.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if !assert.NoError(t, s.metering.runMultihashScan(t.Context(), nil)) {
					return
				}
				if i%20 == 0 && !assert.NoError(t, s.db.Compact(t.Context(), []byte{0}, []byte{0xff}, false)) {
					return
				}
			}
		})
		for w := range writers {
			writing.Go(func() {
				for op := range ops {
					if !assert.NoError(t, write(w, round*ops+op)) {
						return
					}
				}
			})
		}
		writing.Wait()
		close(stop)
		background.Wait()
		require.False(t, t.Failed())
		check()

		// With no writer running, a scan leaves exactly the live multihashes
		require.NoError(t, s.metering.runMultihashScan(t.Context(), nil))
		check()
		live := 0
		for _, mh := range mhs {
			if _, found, err := s.Get(mh); err == nil && found {
				live++
			}
		}
		require.Len(t, storedMultihashes(t, s), live)

		if round%5 == 4 {
			require.NoError(t, s.Close())
			s = openStoppedMetered(t, dir, cfg)
			check()
		}
	}
}
