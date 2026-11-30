package pebble

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/ipfs/go-test/random"
	"github.com/ipni/go-indexer-core"
	"github.com/ipni/go-indexer-core/importer"
	"github.com/ipni/go-indexer-core/importer/importertest"
	"github.com/stretchr/testify/require"
)

// TestStreamLargeParts reads and copies a store with several megabytes of
// each value store kind, with size hints of up to 8 MiB. A hint over the
// 1 MiB sample makes PlanPart estimate a part's end from the clusters, so
// parts read on after their sample up to that end, and the target commits
// in the middle of a part.
func TestStreamLargeParts(t *testing.T) {
	if testing.Short() {
		t.Skip("writes several megabytes")
	}
	rng := rand.New(rand.NewPCG(5, 6))
	src := openPebbleStore(t)
	pids := random.Peers(4)
	mhs := testMixedMultihashes(t, rng, 200_000)
	for i := range 20_000 {
		v := indexer.Value{
			ProviderID:    pids[i%len(pids)],
			ContextID:     fmt.Appendf(nil, "ctx-%d", i),
			MetadataBytes: random.Bytes(int64(200 + rng.IntN(200))),
		}
		require.NoError(t, src.Put(v, mhs[i*10:i*10+10]...))
	}
	require.NoError(t, src.Flush())
	source := any(src).(importer.Source)

	const maxHint = 8 << 20
	for _, kind := range Kinds {
		parts := importertest.ReadParts(t, rng, source, kind, maxHint)
		require.Equal(t, testExpectedWire(t, src, kind), importertest.Entries(parts), kind)
		requireTestPartSizes(t, parts)
	}

	dst := openPebbleStore(t)
	target := any(dst).(importer.Target)
	for _, kind := range Kinds {
		importertest.Copy(t, rng, source, target, kind, maxHint, 4)
	}
	require.Equal(t, testRawEntries(t, src, valueKeyPrefix), testRawEntries(t, dst, valueKeyPrefix))
	require.Equal(t, testRawEntries(t, src, contextMapKeyPrefix), testRawEntries(t, dst, contextMapKeyPrefix))
	require.Equal(t, testExpectedWire(t, src, importer.KindMultihashes), testExpectedWire(t, dst, importer.KindMultihashes))
}
