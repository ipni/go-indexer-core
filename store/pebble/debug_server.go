package pebble

import (
	"bufio"
	"context"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/cockroachdb/pebble/v2"
)

const (
	// DebugServerTokenMinLen is the shortest token the debug server accepts.
	DebugServerTokenMinLen = 32

	debugIterDefaultLimit = 100
	debugIterMaxLimit     = 1_000_000
)

// DebugLine is one line of the NDJSON output of a debug server scan. Key and
// Value are hex encoded. Value is nil when the scan leaves values out. A scan
// that fails after it has started writing ends with a line that has only Error
// set. A scan that stopped at its limit with keys left ends with a line that
// has only More set.
type DebugLine struct {
	Key   string  `json:"key,omitempty"`
	Value *string `json:"value,omitempty"`
	Error string  `json:"error,omitempty"`
	More  bool    `json:"more,omitempty"`
}

// debugServer serves read-only, low-level scans of the pebble database, for
// inspection and debugging. It listens on its own address, and every request
// needs the bearer token.
type debugServer struct {
	db     *pebble.DB
	token  []byte
	server *http.Server
	ln     net.Listener
	cancel context.CancelFunc

	mu       sync.Mutex
	stopped  bool
	handlers sync.WaitGroup
	served   chan struct{}
}

func newDebugServer(db *pebble.DB, token string) *debugServer {
	return &debugServer{
		db:    db,
		token: []byte(token),
	}
}

// start listens on the address and serves in the background.
func (s *debugServer) start(listenAddr string) error {
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("debug server: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.ln = ln
	s.cancel = cancel
	s.served = make(chan struct{})
	s.server = &http.Server{
		Handler:           s.serveMux(),
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	go func() {
		defer close(s.served)
		if err := s.server.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Errorw("Debug server stopped", "err", err)
		}
	}()
	// Warn, so that the default log level shows that raw read access to the
	// store is open.
	log.Warnw("Debug server listening", "addr", ln.Addr().String())
	return nil
}

// stop closes the server, cancels the scans in progress and waits for them to
// close their iterators. The store calls it before it closes the database.
func (s *debugServer) stop() {
	s.mu.Lock()
	s.stopped = true
	s.mu.Unlock()
	if s.server == nil {
		return
	}
	s.cancel()
	if err := s.server.Close(); err != nil {
		log.Errorw("Debug server close", "err", err)
	}
	<-s.served
	s.handlers.Wait()
}

func (s *debugServer) serveMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /pebble/debug/v0/iter", s.authorized(s.iterHandler))
	return mux
}

func (s *debugServer) authorized(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		const scheme = "Bearer "
		auth := r.Header.Get("Authorization")
		if len(auth) <= len(scheme) || auth[:len(scheme)] != scheme ||
			subtle.ConstantTimeCompare([]byte(auth[len(scheme):]), s.token) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

// debugIterArgs are the arguments of a scan. They follow pebble's iterator:
// the bounds of pebble.IterOptions, then a starting position.
type debugIterArgs struct {
	lower, upper []byte
	seekGE       []byte
	seekLT       []byte
	reverse      bool
	limit        int
	keysOnly     bool
}

func parseDebugIterArgs(r *http.Request) (*debugIterArgs, error) {
	q := r.URL.Query()
	args := &debugIterArgs{limit: debugIterDefaultLimit}
	var err error
	// known records every argument the parser reads, so that any other
	// argument, such as a misspelled one, is an error rather than quietly
	// widening the scan.
	known := make(map[string]bool)
	arg := func(name string) (string, bool) {
		known[name] = true
		if err != nil || !q.Has(name) {
			return "", false
		}
		return q.Get(name), true
	}
	hexArg := func(name string) []byte {
		v, ok := arg(name)
		if !ok {
			return nil
		}
		// An empty key has no use as a bound or a seek key, and pebble does
		// not treat it consistently: an empty upper bound is no bound, and
		// with invariants enabled seeking to it panics. A scan without a
		// bound leaves the argument out.
		if v == "" {
			err = fmt.Errorf("%s: must not be empty", name)
			return nil
		}
		var b []byte
		if b, err = hex.DecodeString(v); err != nil {
			err = fmt.Errorf("%s: %w", name, err)
			return nil
		}
		return b
	}
	boolArg := func(name string) bool {
		v, ok := arg(name)
		if !ok {
			return false
		}
		var b bool
		if b, err = strconv.ParseBool(v); err != nil {
			err = fmt.Errorf("%s: %w", name, err)
		}
		return b
	}

	args.lower = hexArg("lower")
	args.upper = hexArg("upper")
	prefix := hexArg("prefix")
	args.seekGE = hexArg("seekGE")
	args.seekLT = hexArg("seekLT")
	args.reverse = boolArg("reverse")
	args.keysOnly = boolArg("keysOnly")
	if v, ok := arg("limit"); ok {
		if args.limit, err = strconv.Atoi(v); err == nil && (args.limit < 1 || args.limit > debugIterMaxLimit) {
			err = fmt.Errorf("limit: must be between 1 and %d", debugIterMaxLimit)
		}
	}
	for name := range q {
		if !known[name] {
			return nil, fmt.Errorf("unknown argument %q", name)
		}
	}
	if err != nil {
		return nil, err
	}

	if prefix != nil {
		if args.lower != nil || args.upper != nil {
			return nil, errors.New("prefix cannot be combined with lower or upper")
		}
		args.lower = prefix
		args.upper = prefixSuccessor(prefix)
	}
	if args.seekGE != nil && (args.seekLT != nil || args.reverse) {
		return nil, errors.New("seekGE scans forward, so it cannot be combined with seekLT or reverse")
	}
	if args.seekLT != nil {
		args.reverse = true
	}
	return args, nil
}

// prefixSuccessor returns the smallest key greater than every key with the
// prefix, or nil when there is none (the prefix is all 0xff).
func prefixSuccessor(prefix []byte) []byte {
	end := append([]byte(nil), prefix...)
	for i := len(end) - 1; i >= 0; i-- {
		end[i]++
		if end[i] != 0 {
			return end[:i+1]
		}
	}
	return nil
}

func (s *debugServer) iterHandler(w http.ResponseWriter, r *http.Request) {
	args, err := parseDebugIterArgs(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// stop waits for the scans that got here, so that every iterator is
	// closed before the database is.
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		http.Error(w, "server is stopping", http.StatusServiceUnavailable)
		return
	}
	s.handlers.Add(1)
	s.mu.Unlock()
	defer s.handlers.Done()
	ctx := r.Context()

	iter, err := s.db.NewIterWithContext(ctx, &pebble.IterOptions{
		LowerBound: args.lower,
		UpperBound: args.upper,
	})
	if err != nil {
		http.Error(w, fmt.Sprintf("cannot create iterator: %s", err), http.StatusInternalServerError)
		return
	}
	defer func() {
		if err := iter.Close(); err != nil {
			log.Errorw("Debug server: cannot close iterator", "err", err)
		}
	}()

	var valid bool
	switch {
	case args.seekGE != nil:
		valid = iter.SeekGE(args.seekGE)
	case args.seekLT != nil:
		valid = iter.SeekLT(args.seekLT)
	case args.reverse:
		valid = iter.Last()
	default:
		valid = iter.First()
	}
	step := iter.Next
	if args.reverse {
		step = iter.Prev
	}

	w.Header().Set("Content-Type", "application/x-ndjson")
	bw := bufio.NewWriter(w)
	enc := json.NewEncoder(bw)
	writeErr := func(err error) {
		_ = enc.Encode(DebugLine{Error: err.Error()})
	}

	var n int
	for ; valid && n < args.limit; n++ {
		if n%1000 == 0 && ctx.Err() != nil {
			writeErr(ctx.Err())
			break
		}
		line := DebugLine{Key: hex.EncodeToString(iter.Key())}
		if !args.keysOnly {
			v, err := iter.ValueAndErr()
			if err != nil {
				// The iterator keeps the error, and the check after the
				// loop writes it.
				break
			}
			value := hex.EncodeToString(v)
			line.Value = &value
		}
		if err := enc.Encode(line); err != nil {
			// The client is gone.
			return
		}
		valid = step()
	}
	if err := iter.Error(); err != nil {
		writeErr(err)
	} else if valid && n == args.limit {
		// The scan stopped at its limit, and the iterator is on the next key.
		_ = enc.Encode(DebugLine{More: true})
	}
	_ = bw.Flush()
}
