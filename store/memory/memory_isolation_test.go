package memory

import (
	"bytes"
	"testing"

	"github.com/ipni/go-indexer-core"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multihash"
)

func TestGetReturnsDefensiveCopyOfSlices(t *testing.T) {
	s := New()
	mh, err := multihash.Sum([]byte("test-data"), multihash.SHA2_256, -1)
	if err != nil {
		t.Fatal(err)
	}
	origCtx := []byte("ctx-1")
	origMeta := []byte("meta-1")
	val := indexer.Value{
		ProviderID:    peer.ID("peer-1"),
		ContextID:     append([]byte(nil), origCtx...),
		MetadataBytes: append([]byte(nil), origMeta...),
	}
	if err := s.Put(val, mh); err != nil {
		t.Fatal(err)
	}

	got, found, err := s.Get(mh)
	if err != nil || !found || len(got) != 1 {
		t.Fatalf("unexpected Get result: found=%v len=%d err=%v", found, len(got), err)
	}
	// Mutate returned slices.
	got[0].ContextID[0] = 'X'
	got[0].MetadataBytes[0] = 'Y'

	got2, found, err := s.Get(mh)
	if err != nil || !found || len(got2) != 1 {
		t.Fatalf("unexpected second Get result: found=%v len=%d err=%v", found, len(got2), err)
	}
	if !bytes.Equal(got2[0].ContextID, origCtx) {
		t.Fatalf("ContextID mutated in store: got %q, want %q", got2[0].ContextID, origCtx)
	}
	if !bytes.Equal(got2[0].MetadataBytes, origMeta) {
		t.Fatalf("MetadataBytes mutated in store: got %q, want %q", got2[0].MetadataBytes, origMeta)
	}
}
