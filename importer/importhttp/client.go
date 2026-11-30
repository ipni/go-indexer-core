package importhttp

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"time"

	"github.com/ipni/go-indexer-core/importer"
	"github.com/ipni/go-indexer-core/metrics"
	"github.com/klauspost/compress/zstd"
	"go.opencensus.io/stats"
	"go.opencensus.io/tag"
)

// maxErrorBytes is the most bytes of an error response's body that the
// client reads into its error
const maxErrorBytes = 4 << 10

// DefaultIdleTimeout is the default of WithClientIdleTimeout
const DefaultIdleTimeout = 5 * time.Minute

type clientConfig struct {
	httpClient  *http.Client
	maxKeyBytes int
	idleTimeout time.Duration
}

// ClientOption sets an option of NewClient
type ClientOption func(*clientConfig)

// WithHTTPClient sets the HTTP client that requests parts. A part's
// response streams for as long as the part takes, so the client must have
// no Timeout. Its transport should set ResponseHeaderTimeout, so that a
// sender that does not answer fails the request. By default the client uses
// http.DefaultTransport with ResponseHeaderTimeout set to the idle timeout
// (see WithClientIdleTimeout).
func WithHTTPClient(c *http.Client) ClientOption {
	return func(cfg *clientConfig) {
		if c != nil {
			cfg.httpClient = c
		}
	}
}

// client is an importer.Source whose parts come from a sender over HTTP
type client struct {
	baseURL     *url.URL
	httpClient  *http.Client
	token       string
	maxKeyBytes int
	idleTimeout time.Duration
}

// WithClientMaxKeyBytes sets the limit on the bytes of a key that the
// client reads, DefaultMaxKeyBytes by default. A longer key, or a part end
// or Resume cursor more than one byte longer, is a permanent error: a
// sender that sends one would send it again. It must be at least the
// sender's limit (see WithSenderMaxKeyBytes).
func WithClientMaxKeyBytes(n int) ClientOption {
	return func(cfg *clientConfig) {
		cfg.maxKeyBytes = n
	}
}

// WithClientIdleTimeout sets how long a read of a part's body may wait for
// data before the client gives up on the part, DefaultIdleTimeout by
// default. The part then ends with a transient error, and is retried. Only
// the time that a read waits counts, not the time the caller takes between
// entries. The default HTTP client also waits this long for a part's
// response headers (see WithHTTPClient). A sender sends what it holds at
// least every 30 seconds while its source yields entries, so the timeout
// must be longer than the longest time that a source reads without
// yielding one.
func WithClientIdleTimeout(d time.Duration) ClientOption {
	return func(cfg *clientConfig) {
		cfg.idleTimeout = d
	}
}

// validToken matches an import token: one or more printable ASCII
// characters other than space, so that it fits an Authorization header as
// it is
var validToken = regexp.MustCompile(`^[!-~]+$`)

// CheckToken returns an error when token cannot be an import token (see
// validToken). The error does not hold the token.
func CheckToken(token string) error {
	if !validToken.MatchString(token) {
		return errors.New("the import token is empty or not printable ASCII without spaces")
	}
	return nil
}

// NewClient returns an importer.Source that reads the parts of a sender
// (see NewSender) at baseURL: each part of kind is a request to baseURL +
// PartPath + kind, carrying token as "Authorization: Bearer <token>". The
// token must pass CheckToken. One base URL serves every kind; a proxy in front
// may route each kind's path to a different sender.
//
// The sender picks the size of open parts, so OpenStream ignores its size
// hint. Every request asks for a body compressed with zstd, and the client
// reads a plain body too. OpenStream returns once the sender has sent the
// part's headers, and the stream's entries read the part's body as the
// caller ranges over them. Closing the stream closes the response, whether
// the entries were ranged or not.
//
// A response that refuses the part is an error with the sender's message:
// permanent for a request the sender cannot serve (400, 404, 405) or a
// permanent refusal of its source (422), and transient for any other
// status. A refused token (401) is transient too: the sender's token may be
// changed back while the import retries. The entries end as the body's
// trailer says (see readBody).
//
// baseURL is an http or https URL with a host.
func NewClient(baseURL, token string, opts ...ClientOption) (importer.Source, error) {
	if err := CheckToken(token); err != nil {
		return nil, err
	}
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("cannot parse the import base URL: %w", err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("the import base URL %q is not an http or https URL with a host", baseURL)
	}
	cfg := clientConfig{maxKeyBytes: DefaultMaxKeyBytes, idleTimeout: DefaultIdleTimeout}
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.maxKeyBytes < 1 {
		return nil, fmt.Errorf("the import client's key limit must be positive, not %d", cfg.maxKeyBytes)
	}
	if cfg.idleTimeout <= 0 {
		return nil, fmt.Errorf("the import client's idle timeout must be positive, not %s", cfg.idleTimeout)
	}
	if cfg.httpClient == nil {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.ResponseHeaderTimeout = cfg.idleTimeout
		cfg.httpClient = &http.Client{Transport: transport}
	}
	return &client{baseURL: u, httpClient: cfg.httpClient, token: token, maxKeyBytes: cfg.maxKeyBytes, idleTimeout: cfg.idleTimeout}, nil
}

// OpenStream implements importer.Source. It records the measures of the
// client in metrics.ImportViews: a request starts here and ends when the
// stream is closed, or when OpenStream fails.
func (c *client) OpenStream(
	ctx context.Context,
	kind importer.Kind,
	start, end []byte,
	_ uint64,
) (
	[]byte,
	importer.Stream,
	error,
) {
	ctx, _ = tag.New(ctx, tag.Upsert(metrics.ImportKind, string(kind)))
	stats.Record(ctx, metrics.ImportClientRequestsStarted.M(1))
	// The request has a context of its own, which the idle timeout cancels
	reqCtx, cancel := context.WithCancelCause(ctx)
	part, result, err := c.openPart(reqCtx, kind, start, end)
	if err != nil {
		cancel(nil)
		recordResult(ctx, metrics.ImportClientRequestsEnded, result)
		return nil, nil, err
	}
	part.ctx, part.cancel = reqCtx, cancel
	return part.end, readPart(ctx, part, c.maxKeyBytes, c.idleTimeout), nil
}

// partResponse is a part's response that the client has accepted
type partResponse struct {
	// end is the part's end, nil when the part runs to the end of the data
	end        []byte
	body       io.ReadCloser
	compressed bool
	// ctx is the request's context, and cancel cancels it
	ctx    context.Context
	cancel context.CancelCauseFunc
}

// openPart requests a part and checks the response's headers. On an error
// it returns the request's result.
func (c *client) openPart(ctx context.Context, kind importer.Kind, start, end []byte) (partResponse, string, error) {
	body, err := json.Marshal(partRequest{Start: start, End: end})
	if err != nil {
		return partResponse{}, resultFailed, importer.PermanentError(err)
	}
	// A kind's name is a path below PartPath, such as "ds/sync"
	u := c.baseURL.JoinPath(PartPath, string(kind))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(body))
	if err != nil {
		return partResponse{}, resultFailed, importer.PermanentError(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept-Encoding", zstdEncoding)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return partResponse{}, failedOrAborted(ctx), err
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		result := resultFailed
		if resp.StatusCode >= 400 && resp.StatusCode < 500 {
			result = resultRefused
		}
		return partResponse{}, result, responseError(resp)
	}

	part := partResponse{body: resp.Body}
	switch coding := resp.Header.Get("Content-Encoding"); coding {
	case "":
	case zstdEncoding:
		part.compressed = true
	default:
		resp.Body.Close()
		return partResponse{}, resultFailed, importer.PermanentError(fmt.Errorf("the sender sent a body in content coding %q", coding))
	}
	if v, ok := resp.Header[endHeader]; ok {
		if part.end, err = base64.RawURLEncoding.DecodeString(v[0]); err != nil {
			resp.Body.Close()
			return partResponse{}, resultFailed, importer.PermanentError(fmt.Errorf("the sender sent an end that does not decode: %w", err))
		}
		if len(part.end) > c.maxKeyBytes+1 {
			resp.Body.Close()
			return partResponse{}, resultFailed, importer.PermanentError(fmt.Errorf("the sender sent an end of %d bytes, over the limit of %d", len(part.end), c.maxKeyBytes+1))
		}
	}
	return part, "", nil
}

// readPart returns the stream of part's body. A read of the body that waits
// for data for idleTimeout cancels the request, which ends its entries with
// a transient error.
// Its Close closes the body and records the bytes and entries received and
// the request's result, with the tags of ctx.
func readPart(ctx context.Context, part partResponse, maxKeyBytes int, idleTimeout time.Duration) importer.Stream {
	errIdle := fmt.Errorf("the sender sent no data for %s", idleTimeout)
	idle := time.AfterFunc(idleTimeout, func() { part.cancel(errIdle) })
	idle.Stop()
	wire := &countingReader{r: idleReader{r: part.body, idle: idle, timeout: idleTimeout}}
	plain := &countingReader{}
	var count int64
	// result is the request's result. A part whose entries are never
	// ranged, or whose loop breaks before their end, is aborted.
	result := resultAborted
	entries := func(yield func(importer.Entry, error) bool) {
		result = resultOK
		var body io.Reader = wire
		if part.compressed {
			d, err := newDecoder(body)
			if err != nil {
				result = resultFailed
				yield(importer.Entry{}, err)
				return
			}
			defer d.Close()
			body = d
		}
		plain.r = body
		for e, err := range readBody(plain, maxKeyBytes) {
			var partial *importer.PartialError
			switch {
			case err == nil:
				count++
			case errors.As(err, &partial):
			case errors.Is(err, zstd.ErrWindowSizeExceeded):
				// The sender's encoder needs more memory than the client
				// gives a decoder, and does for every retry
				err = importer.PermanentError(fmt.Errorf("the sender compressed the part with a window over the client's limit of %d bytes: %w", zstdMaxWindowBytes, err))
				result = resultFailed
			case ctx.Err() == nil && context.Cause(part.ctx) == errIdle:
				err = errIdle
				result = resultFailed
			default:
				result = failedOrAborted(ctx)
			}
			if !yield(e, err) {
				if err == nil {
					result = resultAborted
				}
				return
			}
		}
	}
	return importer.NewStream(entries, func() error {
		idle.Stop()
		err := part.body.Close()
		part.cancel(nil)
		stats.Record(ctx, metrics.ImportReceivedBytes.M(plain.n), metrics.ImportReceivedWireBytes.M(wire.n), metrics.ImportReceivedEntries.M(count))
		recordResult(ctx, metrics.ImportClientRequestsEnded, result)
		return err
	})
}

// idleReader reads r, and runs the idle timer while a read waits
type idleReader struct {
	r       io.Reader
	idle    *time.Timer
	timeout time.Duration
}

func (r idleReader) Read(p []byte) (int, error) {
	r.idle.Reset(r.timeout)
	defer r.idle.Stop()
	return r.r.Read(p)
}

// failedOrAborted returns the result of a request that failed: aborted when
// ctx is done, which fails the request, and failed otherwise
func failedOrAborted(ctx context.Context) string {
	if ctx.Err() != nil {
		return resultAborted
	}
	return resultFailed
}

// responseError returns the error of a response that refuses a part, with
// the start of its body as the message
func responseError(resp *http.Response) error {
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBytes))
	err := fmt.Errorf("the sender answered %s: %s", resp.Status, bytes.TrimSpace(msg))
	switch resp.StatusCode {
	case http.StatusBadRequest, http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusUnprocessableEntity:
		return importer.PermanentError(err)
	default:
		return err
	}
}
