package importer_test

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ipni/go-indexer-core/importer"
	"github.com/stretchr/testify/require"
)

func TestPermanentError(t *testing.T) {
	base := errors.New("base")
	err := importer.PermanentError(base)
	require.True(t, importer.IsPermanent(err))
	require.ErrorIs(t, err, base)
	require.Equal(t, "base", err.Error())

	wrapped := fmt.Errorf("context: %w", err)
	require.True(t, importer.IsPermanent(wrapped))

	require.False(t, importer.IsPermanent(base))
	require.False(t, importer.IsPermanent(nil))
	require.NoError(t, importer.PermanentError(nil))
}

func TestShortHex(t *testing.T) {
	require.Equal(t, "", importer.ShortHex(nil))
	require.Equal(t, "6162", importer.ShortHex([]byte("ab")))
	exact := bytes.Repeat([]byte{0xab}, 32)
	require.Equal(t, strings.Repeat("ab", 32), importer.ShortHex(exact))
	long := bytes.Repeat([]byte{0xcd}, 60000)
	require.Equal(t, strings.Repeat("cd", 32)+"… (60000 bytes)", importer.ShortHex(long))

	err := &importer.PartialError{Resume: long}
	require.Less(t, len(err.Error()), 200, "a long Resume is printed short")
}
