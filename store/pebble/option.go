package pebble

import (
	"errors"
	"fmt"
	"regexp"
	"time"
)

// Option configures a Pebble store.
type Option func(*storeOptions) error

type storeOptions struct {
	metering    *MeteringConfig
	debugServer *DebugServerConfig
}

// MeteringConfig configures the background per-provider metering scanner.
type MeteringConfig struct {
	// BatchSize is the maximum number of keys read per batch. Defaults to 1000000.
	BatchSize int
	// Interval is the wait before the next automatic scan. A manual trigger
	// restarts this wait. Zero disables automatic scans (manual MeteringTriggerScan
	// still works).
	Interval time.Duration
	// TimeFill is the fraction of time a scan spends reading, in (0, 1].
	// After a batch that took T, the scan sleeps T*(1-TimeFill)/TimeFill.
	// 1 runs the next batch immediately. 0 selects 0.1.
	TimeFill float64
	// ExportProviderMetrics records per-provider scan gauges. Each gauge is one
	// Prometheus series per provider. Leave false unless the provider set is
	// known to be small; the HTTP stats API still returns every provider.
	ExportProviderMetrics bool
	// Cleanup removes multihash slots whose value record is already gone. Each
	// removal is a merge-delete committed with the batch that read the slot.
	// Defaults to false.
	//
	// A slot the scan removes counts in the cleanup metrics, not in the scan
	// totals or the provider's DeletedContexts. A multihash whose key the scan
	// removes also counts in the cleanup metrics. A multihash that stays in the
	// store without live slots counts as deleted, including one whose slots
	// were all removed while emptied keys are kept in the store. Without
	// Cleanup, every slot stays and is counted in the totals.
	Cleanup bool
}

func (c *MeteringConfig) withDefaults() MeteringConfig {
	out := *c
	if out.BatchSize <= 0 {
		out.BatchSize = 1000000
	}
	if out.TimeFill <= 0 || out.TimeFill > 1 {
		out.TimeFill = 0.1
	}
	return out
}

// WithMetering enables the background metering scanner with the given config.
func WithMetering(cfg MeteringConfig) Option {
	return func(o *storeOptions) error {
		c := cfg.withDefaults()
		o.metering = &c
		return nil
	}
}

// DebugServerConfig configures the debug server, which serves read-only,
// low-level scans of the pebble database over HTTP. The server has its own
// listener, and every request needs the token as a bearer token. It must not be
// reachable from outside the deployment.
//
// GET /pebble/debug/v0/iter takes these query arguments, with keys in hex and
// never empty:
//   - lower, upper: the iterator's LowerBound (inclusive) and UpperBound
//     (exclusive).
//   - prefix: the bounds of every key with this prefix. Not combined with
//     lower or upper.
//   - seekGE: start at the first key >= this key, and scan forward. Not
//     combined with seekLT or reverse.
//   - seekLT: start at the last key < this key, and scan backward.
//   - reverse: scan backward from the last key. Not combined with seekGE.
//   - limit: the most keys returned, 1 to 1000000. Defaults to 100.
//   - keysOnly: leave out the values.
//
// Any other argument is an error.
//
// The response is NDJSON, one DebugLine per key. A scan that fails after it
// started ends with a line that has only Error set. A scan that stopped at its
// limit with keys left ends with a line that has only More set. Requests made
// while the store closes get 503.
type DebugServerConfig struct {
	// ListenAddr is the address the server listens on, such as
	// "127.0.0.1:8081". Use a fixed port: the store does not report the
	// address it bound.
	ListenAddr string
	// Token is the bearer token every request needs. It must be at least
	// DebugServerTokenMinLen bytes of printable ASCII without spaces.
	Token string
}

// WithDebugServer starts the debug server when the store opens. Closing the
// store stops it.
func WithDebugServer(cfg DebugServerConfig) Option {
	return func(o *storeOptions) error {
		if cfg.ListenAddr == "" {
			return errors.New("debug server: listen address is required")
		}
		if len(cfg.Token) < DebugServerTokenMinLen {
			return fmt.Errorf("debug server: token must be at least %d bytes", DebugServerTokenMinLen)
		}
		// A token read from a file often ends with a newline. The server
		// would start, but no client could send that token. The error does
		// not hold the token.
		if !validDebugToken.MatchString(cfg.Token) {
			return errors.New("debug server: token must be printable ASCII without spaces")
		}
		o.debugServer = &cfg
		return nil
	}
}

// validDebugToken matches a token that fits an Authorization header as it is:
// printable ASCII characters other than space.
var validDebugToken = regexp.MustCompile(`^[!-~]+$`)

func newStoreOptions(opts ...Option) (*storeOptions, error) {
	o := &storeOptions{}
	for _, apply := range opts {
		if err := apply(o); err != nil {
			return nil, err
		}
	}
	return o, nil
}
