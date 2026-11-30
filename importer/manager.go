package importer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Defaults of a KindManager's options
const (
	DefaultWorkers     = 16
	DefaultRetryWindow = 30 * time.Minute
	DefaultStagger     = 300 * time.Millisecond
	// MaxWorkers is the most workers a KindManager runs
	MaxWorkers = 1024

	// A failing part waits minBackoff before its first retry, backoffFactor
	// times longer before each next one up to maxBackoff, and each wait
	// up to backoffJitter of it shorter or longer, so that parts that fail
	// together retry apart
	minBackoff    = time.Second
	maxBackoff    = time.Minute
	backoffFactor = 2
	backoffJitter = 0.2
)

type managerConfig struct {
	start       []byte
	workers     int
	retryWindow time.Duration
	stagger     time.Duration
	minBackoff  time.Duration
	maxBackoff  time.Duration
	progress    func(start []byte, done bool) error
}

// ManagerOption sets an option of NewKindManager
type ManagerOption func(*managerConfig)

// WithStart sets the start of the first part, nil (the beginning) by
// default: the progress that an earlier run of the kind reported
func WithStart(start []byte) ManagerOption {
	return func(c *managerConfig) { c.start = start }
}

// WithWorkers sets the number of workers that Run starts with,
// DefaultWorkers by default, from 0 to MaxWorkers; Run refuses another
// number. SetWorkers changes it while the kind runs.
func WithWorkers(n int) ManagerOption {
	return func(c *managerConfig) { c.workers = n }
}

// WithRetryWindow sets how long a part may keep failing with transient
// errors before Run stops with an error, DefaultRetryWindow by default
func WithRetryWindow(d time.Duration) ManagerOption {
	return func(c *managerConfig) { c.retryWindow = d }
}

// WithStagger sets the time between the starts of new workers,
// DefaultStagger by default, since a burst of new connections gets reset
func WithStagger(d time.Duration) ManagerOption {
	return func(c *managerConfig) { c.stagger = d }
}

// WithProgress sets a function that Run calls with the kind's progress
// after a part, or a part's stretch up to a partial stop, is written: the
// lowest start still registered. Every entry before it is written, so a
// later run can start there (see WithStart). Once every part is written,
// done is set and start is nil: the kind is done. Run makes the calls one
// at a time while the workers go on copying, so writes close together may
// give one call, and a later call never reports an older progress. The
// function makes the target's writes durable before it stores the
// progress (see Target.Sync). An error from it stops the kind.
//
// Run calls the function once more after the workers have exited, so the
// stored progress ends where they stopped: done when the kind is done,
// which may be reported twice. When that call fails, Run returns its error
// if the kind was done, and the error that stopped the kind otherwise.
func WithProgress(f func(start []byte, done bool) error) ManagerOption {
	return func(c *managerConfig) { c.progress = f }
}

// runState is the stage of a KindManager's run
type runState int

const (
	// notStarted is a manager that Run has not started
	notStarted runState = iota
	// running is a manager whose workers copy the kind
	running
	// stopped is a manager whose Run has stopped its workers; no worker
	// starts after it
	stopped
)

// KindManager copies one kind from a Source to a Target with a pool of
// workers.
//
// The start of each part waits in a queue. A worker takes a start, opens
// the part there, and enqueues the end that the source picked for it as
// the start of the next part, so the next worker can start while it
// streams. A part that runs to the end of the data has no end, so nothing
// is enqueued after it. Parts are taken in order, never overlap and leave
// no gap. The manager orders parts by when they are enqueued, not by their
// cursors; it compares cursors, as bytes, only to check what the source
// returns: an open part's end must be after its start, and a partial stop's
// Resume after the part's start and before its end.
//
// Every start is registered when it is enqueued, and stays registered
// until its part is written; a partial stop moves it to the cursor the
// part resumes from. The lowest registered start, the first one enqueued
// that is still registered, is the kind's progress. A part registers the
// next start before it is unregistered, and only the last part registers
// none, so the kind is done when no start is registered.
type KindManager struct {
	kind Kind
	src  Source
	dst  Target
	cfg  managerConfig

	// starts holds the next part's start. Each part enqueues at most one
	// start, after it is taken, so one slot is enough.
	starts chan *managedPart

	mu sync.Mutex
	// parts are the registered parts, in the order they were enqueued
	parts []*managedPart

	// done is closed when no part is registered: the kind is done
	done chan struct{}

	// ctx is the running Run's context, which the workers run with, nil
	// before it. Run sets it before it starts a worker, and it does not
	// change after.
	ctx context.Context

	// progressed holds a signal that a worker wrote a part or a stretch of
	// one since Run last reported the progress. Writes close together give
	// one signal.
	progressed chan struct{}

	// failed holds the error of the first worker that failed; the errors
	// of the workers that fail after it are dropped, as Run stops on the
	// first.
	failed chan error

	// state is the stage of the manager's one run
	state runState

	// targetWorkersCnt is the number of workers set
	targetWorkersCnt int

	// workerRunning is set for each worker ID that has a worker running. A
	// worker clears it when it exits.
	workerRunning []bool

	// workersChanged is closed and replaced when the number of workers
	// changes, to wake the idle workers
	workersChanged chan struct{}

	// workersFinished waits for the workers to return
	workersFinished sync.WaitGroup

	// The counters of Stats
	partsInFlight, partsWritten, entries, bytes, retries atomic.Int64
	// lastRetryError is the message of Stats.LastRetryError
	lastRetryError atomic.Pointer[string]
}

// KindStats is a snapshot of a KindManager's work since its Run started
type KindStats struct {
	Kind Kind `json:"kind"`
	// Workers is the number of workers set, and WorkersRunning the number
	// that run: more while workers over a lower number finish their parts
	Workers        int `json:"workers"`
	WorkersRunning int `json:"workersRunning"`
	// PartsInFlight is the number of parts that workers hold
	PartsInFlight int64 `json:"partsInFlight"`
	// PartsWritten is the number of parts written whole
	PartsWritten int64 `json:"partsWritten"`
	// Entries and Bytes count the entries written and their keys' and
	// values' bytes, including those of parts that are written again after
	// a failure
	Entries int64 `json:"entries"`
	Bytes   int64 `json:"bytes"`
	// Retries is the number of times a part failed and was tried again
	Retries int64 `json:"retries"`
	// LastRetryError is the error of the last part that failed and was
	// tried again, empty before any did
	LastRetryError string `json:"lastRetryError,omitempty"`
}

// Stats returns a snapshot of the manager's work
func (m *KindManager) Stats() KindStats {
	m.mu.Lock()
	workers, running := m.targetWorkersCnt, 0
	for _, r := range m.workerRunning {
		if r {
			running++
		}
	}
	m.mu.Unlock()
	var lastRetryError string
	if msg := m.lastRetryError.Load(); msg != nil {
		lastRetryError = *msg
	}
	return KindStats{
		Kind:           m.kind,
		Workers:        workers,
		WorkersRunning: running,
		PartsInFlight:  m.partsInFlight.Load(),
		PartsWritten:   m.partsWritten.Load(),
		Entries:        m.entries.Load(),
		Bytes:          m.bytes.Load(),
		Retries:        m.retries.Load(),
		LastRetryError: lastRetryError,
	}
}

// managedPart is one part, from when its start is enqueued until it is
// written
type managedPart struct {
	// start is where the part, or the rest of it after a partial stop, starts
	start []byte
}

// NewKindManager returns a manager that copies kind from src to dst
func NewKindManager(kind Kind, src Source, dst Target, opts ...ManagerOption) *KindManager {
	cfg := managerConfig{
		workers:     DefaultWorkers,
		retryWindow: DefaultRetryWindow,
		stagger:     DefaultStagger,
		minBackoff:  minBackoff,
		maxBackoff:  maxBackoff,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return &KindManager{
		kind:             kind,
		src:              src,
		dst:              dst,
		cfg:              cfg,
		targetWorkersCnt: cfg.workers,
		starts:           make(chan *managedPart, 1),
		done:             make(chan struct{}),
		workersChanged:   make(chan struct{}),
		progressed:       make(chan struct{}, 1),
		failed:           make(chan error, 1),
	}
}

// Run copies the kind. It returns nil once every part is written, and the
// error that stopped it otherwise: a permanent error, a part that kept
// failing for the retry window, an error of the progress function, or
// ctx's. A manager runs once; Run called again returns an error. Run
// refuses to start with a number of workers out of SetWorkers's range.
func (m *KindManager) Run(ctx context.Context) error {
	ctx, cancelWorkers := context.WithCancelCause(ctx)
	defer cancelWorkers(nil)

	// Initialize workers
	if err := func() error {
		m.mu.Lock()
		defer m.mu.Unlock()

		if m.state != notStarted {
			return errors.New("the kind manager has already run")
		}
		if err := checkWorkers(m.targetWorkersCnt); err != nil {
			return err
		}
		m.state = running
		m.ctx = ctx
		m.enqueue(m.cfg.start)
		m.setWorkers(m.targetWorkersCnt)

		return nil
	}(); err != nil {
		return err
	}

	// Watch the progress updates and error reports, loops until we're done
	err := func() error {
		for {
			select {
			case <-m.done:
				// Successful exit
				return nil

			case <-ctx.Done():
				// Context cancelled
				return context.Cause(ctx)

			case err := <-m.failed:
				// Worker failed and can't recover
				return err

			case <-m.progressed:
				// Progress updated, report it
				if err := m.reportProgress(); err != nil {
					return err
				}
			}
		}
	}()

	// Cancelling the run makes the idle workers exit. No worker starts
	// after this, so that Wait does not race a new one.
	m.mu.Lock()
	m.state = stopped
	m.mu.Unlock()

	// Shutdown all the workers still running and wait for them to exit
	cancelWorkers(err)
	m.workersFinished.Wait()

	// Store the progress the workers reached, also when the kind stopped
	// early: best effort then, as a failure leaves an older progress, from
	// which a later run copies a little more again
	if rerr := m.reportProgress(); err == nil {
		err = rerr
	}

	return err
}

// SetWorkers sets the number of workers, from 0, which pauses the kind
// between parts, to MaxWorkers. Before Run it sets the number that Run
// starts, as WithWorkers does. While Run runs, a worker over the new number
// finishes the part it holds before it exits; if the number grows back
// meanwhile, it goes on as one of them. Once Run has stopped, it only
// records the number, which Stats shows.
func (m *KindManager) SetWorkers(n int) error {
	if err := checkWorkers(n); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	switch m.state {
	case notStarted, stopped:
		m.targetWorkersCnt = n
	default:
		m.setWorkers(n)
	}

	return nil
}

// checkWorkers returns an error when n is not a number of workers that
// SetWorkers accepts
func checkWorkers(n int) error {
	if n < 0 || n > MaxWorkers {
		return fmt.Errorf("the number of workers must be from 0 to %d, not %d", MaxWorkers, n)
	}
	return nil
}

// setWorkers sets the number of workers to n. It starts a worker, a
// stagger apart, for each ID under n that has none running, and wakes the
// idle workers so that those from n up exit. Call it with mu held.
func (m *KindManager) setWorkers(n int) {
	m.targetWorkersCnt = n

	var started int
	for id := range n {
		if id == len(m.workerRunning) {
			m.workerRunning = append(m.workerRunning, false)
		}
		if m.workerRunning[id] {
			continue
		}
		m.workerRunning[id] = true

		delay := time.Duration(started) * m.cfg.stagger
		m.workersFinished.Go(func() { m.work(m.ctx, id, delay) })
		started++
	}

	// wake the idle workers so that those from n up exit
	close(m.workersChanged)
	m.workersChanged = make(chan struct{})
}

// work takes parts and copies them until the run ends, which is when the
// kind is done, or the number of workers drops to id or below. It first
// waits delay.
func (m *KindManager) work(ctx context.Context, id int, delay time.Duration) {
	isRunning := true
	defer func() {
		if isRunning {
			m.mu.Lock()
			defer m.mu.Unlock()

			m.workerRunning[id], isRunning = false, false
		}
	}()

	// The delay spreads the starts of new workers over time
	select {
	case <-ctx.Done():
		return
	case <-time.After(delay):
	}

	for {
		// The worker exits in the same lock that sees it over the number,
		// so a SetWorkers after it starts a new one
		workersChanged := func() chan struct{} {
			m.mu.Lock()
			defer m.mu.Unlock()

			if id >= m.targetWorkersCnt {
				// Note setting worker running here is important to ensure
				// we're doing this within a single mutex lock
				m.workerRunning[id], isRunning = false, false
				return nil
			}

			return m.workersChanged
		}()
		if workersChanged == nil {
			return
		}

		select {
		case <-ctx.Done():
			return

		case <-workersChanged:
			// if change signal is received, the number of workers has changed,
			// go over the check at the beginning of the loop again to see if
			// this worker should still be running

		case p := <-m.starts:
			if err := func() error {
				m.partsInFlight.Add(1)
				defer m.partsInFlight.Add(-1)

				return m.copyPart(ctx, p)
			}(); err != nil {
				// Failed to process part, no point in continuing
				// since the whole machinery will be stopped now
				m.signalError(err)
				return
			}
		}
	}
}

// enqueue registers a part that starts at start, and queues it. Call it
// with mu held.
func (m *KindManager) enqueue(start []byte) {
	p := &managedPart{start: start}
	m.parts = append(m.parts, p)
	m.starts <- p
}

// copyPart copies part p, and retries it until it is written or fails for
// good. It returns nil once the part is written, and the error that stops
// the kind otherwise.
func (m *KindManager) copyPart(ctx context.Context, p *managedPart) error {
	var (
		start = p.start
		// end is the part's end, once the source has picked it; until then
		// the part is opened open
		end          []byte
		err          error
		failingSince time.Time
		backoff      = m.cfg.minBackoff
	)

	for {
		var partial *PartialError

		end, err = m.copyOnce(ctx, p, start, end)
		switch {
		case err == nil:
			// Part finished successfully
			m.signalProgressUpdate()
			return nil

		case errors.As(err, &partial):
			// The stretch before the stop is written; the rest of the
			// part starts at its resume cursor
			start = partial.Resume
			failingSince, backoff = time.Time{}, m.cfg.minBackoff
			m.signalProgressUpdate()
			continue

		case ctx.Err() != nil:
			return context.Cause(ctx)

		case IsPermanent(err):
			return fmt.Errorf("%s part from %s: %w", m.kind, ShortHex(start), err)
		}

		// Transient error, back off and retry
		m.retries.Add(1)
		msg := fmt.Sprintf("%s part from %s: %v", m.kind, ShortHex(start), err)
		m.lastRetryError.Store(&msg)
		if failingSince.IsZero() {
			failingSince = time.Now()
		} else if time.Since(failingSince) >= m.cfg.retryWindow {
			return fmt.Errorf("%s part from %s kept failing for %s: %w", m.kind, ShortHex(start), m.cfg.retryWindow, err)
		}

		wait := time.Duration(float64(backoff) * (1 - backoffJitter + 2*backoffJitter*rand.Float64()))
		backoff = min(backoffFactor*backoff, m.cfg.maxBackoff)

		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
}

// copyOnce opens part p from start, closed at end when the source has
// picked the part's end and open otherwise, and writes its entries to the
// target. It returns the part's end: end, or the end that the source picks
// for an open request, which it enqueues as the next part's start. On a
// partial stop it writes the stretch before it, moves p's start to the
// resume cursor and returns the *PartialError. Once the part is written
// whole, it unregisters p and returns nil.
func (m *KindManager) copyOnce(ctx context.Context, p *managedPart, start, end []byte) ([]byte, error) {
	partEnd, stream, err := m.src.OpenStream(ctx, m.kind, start, end, 0)
	if err != nil {
		return end, err
	}
	defer stream.Close()

	switch {
	case end != nil:
		if !bytes.Equal(partEnd, end) {
			return end, PermanentError(fmt.Errorf("the source ended a part at %s, not at its end %s", ShortHex(partEnd), ShortHex(end)))
		}

	case partEnd != nil:
		// An empty end is at or before every start too
		if bytes.Compare(partEnd, start) <= 0 {
			return end, PermanentError(fmt.Errorf("the source ended an open part from %s at %s", ShortHex(start), ShortHex(partEnd)))
		}
		end = partEnd

		m.mu.Lock()
		m.enqueue(end)
		m.mu.Unlock()
	}

	var partial *PartialError
	var n, size int64
	err = m.dst.Write(ctx, m.kind, func(yield func(Entry, error) bool) {
		for e, err := range untilPartial(stream.All(), &partial) {
			if err == nil {
				n++
				size += int64(len(e.Key) + len(e.Value))
			}
			if !yield(e, err) {
				return
			}
		}
	})
	m.entries.Add(n)
	m.bytes.Add(size)
	if err != nil {
		return end, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if partial != nil {
		// A partial stop with nothing before it, or that resumes at or
		// before the start (an empty Resume included), would repeat or
		// rewind the part; one that resumes at or after the end would
		// leave the part
		if n == 0 || bytes.Compare(partial.Resume, start) <= 0 {
			return end, PermanentError(fmt.Errorf("the source stopped a part from %s with no progress, resuming from %s", ShortHex(start), ShortHex(partial.Resume)))
		}
		if end != nil && bytes.Compare(partial.Resume, end) >= 0 {
			return end, PermanentError(fmt.Errorf("the source stopped a part from %s to %s, resuming from %s, not before its end", ShortHex(start), ShortHex(end), ShortHex(partial.Resume)))
		}
		p.start = partial.Resume
		return end, partial
	}
	m.partsWritten.Add(1)
	m.parts = slices.DeleteFunc(m.parts, func(q *managedPart) bool { return q == p })
	if len(m.parts) == 0 {
		close(m.done)
	}
	return end, nil
}

func (m *KindManager) signalError(err error) {
	select {
	case m.failed <- err:
	default:
	}
}

// signalProgressUpdate tells Run that the progress may have moved, without
// waiting for it to report
func (m *KindManager) signalProgressUpdate() {
	select {
	case m.progressed <- struct{}{}:
	default:
	}
}

// reportProgress calls the progress function with the current progress,
// or with done once no part is registered. Only Run calls it.
func (m *KindManager) reportProgress() error {
	if m.cfg.progress == nil {
		return nil
	}

	// The lock is not held while the progress function syncs the target
	// and stores the progress: the workers register and unregister parts
	// meanwhile
	return m.cfg.progress(func() ([]byte, bool) {
		m.mu.Lock()
		defer m.mu.Unlock()

		if len(m.parts) == 0 {
			// Every part is written: the kind is done
			return nil, true
		}
		return m.parts[0].start, false
	}())
}

// untilPartial yields the entries until a *PartialError, which it stores
// in *partial instead of yielding, so the target writes the stretch before
// it
func untilPartial(entries iter.Seq2[Entry, error], partial **PartialError) iter.Seq2[Entry, error] {
	return func(yield func(Entry, error) bool) {
		for e, err := range entries {
			if errors.As(err, partial) {
				return
			}
			if !yield(e, err) {
				return
			}
		}
	}
}
