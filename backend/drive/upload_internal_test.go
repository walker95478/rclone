package drive

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/lib/dircache"
	"github.com/rclone/rclone/lib/pacer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	drive "google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

const (
	unstructured429HTML = "<!DOCTYPE html><html><body>" +
		"<h1>429 Too Many Requests</h1>" +
		"<p>Sorry, automated queries are not allowed.</p></body></html>"
	// Contains a fserrors.ShouldRetry substring to verify bare 429 errors are
	// never short-circuited by error-string matching.
	unstructured429HTMLWithRetryText = "<!DOCTYPE html><html><body>" +
		"<h1>429 Too Many Requests</h1><p>stream error: automated queries</p></body></html>"
)

// TestResumableUploadRetry checks that a chunk which fails with a 5xx is
// retried successfully. The chunk buffer is pool-backed and implements
// io.Closer, so if it reaches the http transport unwrapped the transport
// closes it after the failed attempt, returning its pages to the pool, and
// the retry then reads a freed buffer.
func TestResumableUploadRetry(t *testing.T) {
	content := bytes.Repeat([]byte("resumable"), 512)
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		assert.Equal(t, content, body, "retried chunk should re-send the full chunk")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"fake-id","name":"remote"}`))
	}))
	defer server.Close()

	f := &Fs{
		pacer:  fs.NewPacer(context.Background(), pacer.NewGoogleDrive()),
		client: server.Client(),
	}
	f.opt.ChunkSize = fs.SizeSuffix(len(content))
	rx := &resumableUpload{
		f:             f,
		remote:        "remote",
		URI:           server.URL,
		Media:         bytes.NewReader(content),
		MediaType:     "application/octet-stream",
		ContentLength: int64(len(content)),
	}
	info, err := rx.Upload(context.Background())
	require.NoError(t, err)
	require.NotNil(t, info)
	assert.Equal(t, "fake-id", info.Id)
	assert.Equal(t, int32(2), attempts.Load(), "expected exactly one failed attempt and one retry")
}

func testCtxWithRetries(retries int) context.Context {
	ctx, ci := fs.AddConfig(context.Background())
	ci.LowLevelRetries = retries
	return ctx
}

func newUploadTestFs(client *http.Client, chunkSize int) *Fs {
	f := &Fs{
		pacer:  fs.NewPacer(context.Background(), pacer.NewGoogleDrive(pacer.MinSleep(time.Millisecond))),
		client: client,
	}
	f.opt.ChunkSize = fs.SizeSuffix(chunkSize)
	return f
}

type rewriteHostTransport struct {
	target *url.URL
	base   http.RoundTripper
}

func (rt *rewriteHostTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	cloned := req.Clone(req.Context())
	cloned.URL.Scheme = rt.target.Scheme
	cloned.URL.Host = rt.target.Host
	return rt.base.RoundTrip(cloned)
}

type mockSourceFs struct{}

func (mockSourceFs) Name() string             { return "mocksrc" }
func (mockSourceFs) Root() string             { return "" }
func (mockSourceFs) String() string           { return "mocksrc:" }
func (mockSourceFs) Precision() time.Duration { return time.Second }
func (mockSourceFs) Hashes() hash.Set         { return hash.Set(hash.None) }
func (mockSourceFs) Features() *fs.Features   { return &fs.Features{} }
func (mockSourceFs) List(context.Context, string) (fs.DirEntries, error) {
	return nil, fs.ErrorNotImplemented
}
func (mockSourceFs) NewObject(context.Context, string) (fs.Object, error) {
	return nil, fs.ErrorNotImplemented
}
func (mockSourceFs) Put(context.Context, io.Reader, fs.ObjectInfo, ...fs.OpenOption) (fs.Object, error) {
	return nil, fs.ErrorNotImplemented
}
func (mockSourceFs) Mkdir(context.Context, string) error { return fs.ErrorNotImplemented }
func (mockSourceFs) Rmdir(context.Context, string) error { return fs.ErrorNotImplemented }

type mockSourceObject struct {
	remote string
	data   []byte
	opens  atomic.Int32
}

func (o *mockSourceObject) Fs() fs.Info    { return mockSourceFs{} }
func (o *mockSourceObject) String() string { return o.remote }
func (o *mockSourceObject) Remote() string { return o.remote }
func (o *mockSourceObject) ModTime(context.Context) time.Time {
	return time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
}
func (o *mockSourceObject) Size() int64    { return int64(len(o.data)) }
func (o *mockSourceObject) Storable() bool { return true }
func (o *mockSourceObject) Hash(context.Context, hash.Type) (string, error) {
	return "", hash.ErrUnsupported
}
func (o *mockSourceObject) SetModTime(context.Context, time.Time) error {
	return fs.ErrorNotImplemented
}
func (o *mockSourceObject) Open(context.Context, ...fs.OpenOption) (io.ReadCloser, error) {
	o.opens.Add(1)
	return io.NopCloser(bytes.NewReader(o.data)), nil
}
func (o *mockSourceObject) Update(context.Context, io.Reader, fs.ObjectInfo, ...fs.OpenOption) error {
	return fs.ErrorNotImplemented
}
func (o *mockSourceObject) Remove(context.Context) error { return fs.ErrorNotImplemented }

func newCopyTestDriveFs(t *testing.T, handler http.Handler, uploadCutoff, chunkSize int) (*Fs, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	targetURL, err := url.Parse(server.URL)
	require.NoError(t, err)
	client := &http.Client{
		Transport: &rewriteHostTransport{
			target: targetURL,
			base:   server.Client().Transport,
		},
	}
	svc, err := drive.NewService(
		context.Background(),
		option.WithHTTPClient(client),
		option.WithEndpoint(server.URL+"/"),
	)
	require.NoError(t, err)

	ctx := context.Background()
	f := &Fs{
		name:            "testdrive",
		ci:              fs.GetConfig(ctx),
		svc:             svc,
		client:          client,
		rootFolderID:    "root",
		pacer:           fs.NewPacer(ctx, pacer.NewGoogleDrive(pacer.MinSleep(time.Millisecond))),
		listRmu:         new(sync.Mutex),
		listRempties:    make(map[string]struct{}),
		dirResourceKeys: new(sync.Map),
		permissionsMu:   new(sync.Mutex),
		permissions:     make(map[string]*drive.Permission),
	}
	f.opt.UploadCutoff = fs.SizeSuffix(uploadCutoff)
	f.opt.ChunkSize = fs.SizeSuffix(chunkSize)
	f.dirCache = dircache.New("", "root", f)
	f.features = (&fs.Features{
		DuplicateFiles: true,
		ReadMimeType:   true,
		WriteMimeType:  true,
	}).Fill(ctx, f)
	return f, server
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, time.December, 30, 12, 0, 0, 0, time.UTC)
	header := func(value string) http.Header {
		return http.Header{"Retry-After": {value}}
	}
	for _, test := range []struct {
		name       string
		header     http.Header
		want       time.Duration
		wantStatus retryAfterStatus
	}{
		{"nil header", nil, 0, retryAfterNone},
		{"empty header", http.Header{}, 0, retryAfterNone},
		{"empty value", header(""), 0, retryAfterNone},
		{"whitespace value", header(" \t "), 0, retryAfterNone},
		{"positive seconds", header("5"), 5 * time.Second, retryAfterValid},
		{"seconds with leading zeros", header("00005"), 5 * time.Second, retryAfterValid},
		{"seconds with surrounding whitespace", header(" 12 "), 12 * time.Second, retryAfterValid},
		{"seconds at maximum cap", header("300"), maxUnstructured429RetryAfter, retryAfterValid},
		{"seconds over maximum cap", header("301"), 301 * time.Second, retryAfterTooLong},
		{"one hour seconds", header("3600"), time.Hour, retryAfterTooLong},
		{"zero seconds", header("0"), 0, retryAfterNone},
		{"all-zero seconds", header("000"), 0, retryAfterNone},
		{"negative seconds", header("-3"), 0, retryAfterNone},
		{"leading plus sign", header("+5"), 0, retryAfterNone},
		{"seconds duration overflow", header("99999999999"), 0, retryAfterTooLong},
		{"seconds int64 overflow", header("99999999999999999999999"), 0, retryAfterTooLong},
		{"future HTTP-date", header(now.Add(90 * time.Second).Format(http.TimeFormat)), 90 * time.Second, retryAfterValid},
		{"HTTP-date at maximum cap", header(now.Add(maxUnstructured429RetryAfter).Format(http.TimeFormat)), maxUnstructured429RetryAfter, retryAfterValid},
		{"HTTP-date over maximum cap", header(now.Add(maxUnstructured429RetryAfter + time.Second).Format(http.TimeFormat)), maxUnstructured429RetryAfter + time.Second, retryAfterTooLong},
		{"far future HTTP-date", header(time.Date(2099, time.January, 1, 0, 0, 0, 0, time.UTC).Format(http.TimeFormat)), time.Date(2099, time.January, 1, 0, 0, 0, 0, time.UTC).Sub(now), retryAfterTooLong},
		{"past HTTP-date", header(now.Add(-time.Minute).Format(http.TimeFormat)), 0, retryAfterNone},
		{"HTTP-date equal to now", header(now.Format(http.TimeFormat)), 0, retryAfterNone},
		{"invalid value", header("soon"), 0, retryAfterNone},
		{"fractional seconds", header("1.5"), 0, retryAfterNone},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, status := parseRetryAfter(test.header, now)
			assert.Equal(t, test.want, got)
			assert.Equal(t, test.wantStatus, status)
		})
	}
}

func TestUnstructured429Backoff(t *testing.T) {
	zeroJitter := func(int64) int64 { return 0 }
	maxJitter := func(n int64) int64 { return n - 1 }
	wantBases := []time.Duration{
		1 * time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		16 * time.Second,
		16 * time.Second,
	}
	for i, wantBase := range wantBases {
		attempt := i + 1
		assert.Equal(t, wantBase, unstructured429Backoff(attempt, 0, zeroJitter))
		assert.Equal(t, wantBase+time.Second-1, unstructured429Backoff(attempt, 0, maxJitter))
	}

	seen := make(map[time.Duration]struct{})
	for range 32 {
		d := unstructured429Backoff(1, time.Second, rand.Int63n)
		assert.GreaterOrEqual(t, d, time.Second)
		assert.Less(t, d, 2*time.Second)
		seen[d] = struct{}{}
	}
	assert.Greater(t, len(seen), 1, "expected randomized jitter across samples")
}

func TestShouldRetryUnchangedForNonUploadBare429(t *testing.T) {
	f := &Fs{}
	err429 := &googleapi.Error{
		Code:   http.StatusTooManyRequests,
		Body:   unstructured429HTML,
		Header: http.Header{"Retry-After": {"5"}},
	}
	retry, gotErr := f.shouldRetry(context.Background(), err429)
	assert.False(t, retry, "non-upload APIs should keep existing shouldRetry behavior")
	assert.Equal(t, err429, gotErr)
}

func TestResumableUploadUnstructured429Retry(t *testing.T) {
	content := []byte("abcdefghijkl")
	const chunkSize = 4

	type chunkRequest struct {
		contentRange string
		body         []byte
		at           time.Time
	}
	var (
		mu         sync.Mutex
		requests   []chunkRequest
		assembled  = make([]byte, len(content))
		handlerErr error
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		now := time.Now()
		body, err := io.ReadAll(r.Body)
		if err != nil {
			mu.Lock()
			handlerErr = err
			mu.Unlock()
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		contentRange := r.Header.Get("Content-Range")
		requests = append(requests, chunkRequest{contentRange: contentRange, body: body, at: now})
		if len(requests) == 2 {
			w.Header().Set("Content-Type", "text/html")
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(unstructured429HTML))
			return
		}
		var start, end, total int64
		if n, err := fmt.Sscanf(contentRange, "bytes %d-%d/%d", &start, &end, &total); err != nil || n != 3 {
			handlerErr = fmt.Errorf("unexpected Content-Range %q", contentRange)
			http.Error(w, handlerErr.Error(), http.StatusBadRequest)
			return
		}
		if total != int64(len(content)) || start < 0 || end < start || end >= total || int64(len(body)) != end-start+1 {
			handlerErr = fmt.Errorf("invalid chunk %q with %d bytes", contentRange, len(body))
			http.Error(w, handlerErr.Error(), http.StatusBadRequest)
			return
		}
		copy(assembled[start:end+1], body)
		if end+1 == total {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"fake-id","name":"remote"}`))
			return
		}
		w.WriteHeader(statusResumeIncomplete)
	}))
	defer server.Close()

	f := newUploadTestFs(server.Client(), chunkSize)
	rx := &resumableUpload{
		f:             f,
		remote:        "remote",
		URI:           server.URL,
		Media:         bytes.NewReader(content),
		MediaType:     "application/octet-stream",
		ContentLength: int64(len(content)),
	}
	info, err := rx.Upload(testCtxWithRetries(3))
	require.NoError(t, err)
	require.NotNil(t, info)
	assert.Equal(t, "fake-id", info.Id)

	mu.Lock()
	defer mu.Unlock()
	require.NoError(t, handlerErr)
	require.Len(t, requests, 4)
	wantRanges := []string{"bytes 0-3/12", "bytes 4-7/12", "bytes 4-7/12", "bytes 8-11/12"}
	for i, want := range wantRanges {
		assert.Equal(t, want, requests[i].contentRange, "request %d", i)
	}
	assert.Equal(t, content[:4], requests[0].body)
	assert.Equal(t, content[4:8], requests[1].body)
	assert.Equal(t, content[4:8], requests[2].body)
	assert.Equal(t, content[8:12], requests[3].body)
	assert.Equal(t, content, assembled)

	retryGap := requests[2].at.Sub(requests[1].at)
	assert.GreaterOrEqual(t, retryGap, time.Second, "first retry must actually wait Retry-After: 1")
	assert.Less(t, retryGap, 2500*time.Millisecond, "first retry must not double-sleep")
	assert.Less(t, requests[3].at.Sub(requests[2].at), 500*time.Millisecond, "subsequent chunk should not be delayed")
}

func TestResumableUploadUnstructured429FirstRetryBackoff(t *testing.T) {
	const content = "01234567"
	var (
		mu    sync.Mutex
		times []time.Time
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		times = append(times, time.Now())
		n := len(times)
		mu.Unlock()
		if n == 1 {
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(unstructured429HTML))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"fake-id","name":"remote"}`))
	}))
	defer server.Close()

	f := newUploadTestFs(server.Client(), len(content))
	rx := &resumableUpload{
		f:             f,
		remote:        "remote",
		URI:           server.URL,
		Media:         strings.NewReader(content),
		MediaType:     "application/octet-stream",
		ContentLength: int64(len(content)),
	}
	info, err := rx.Upload(testCtxWithRetries(3))
	require.NoError(t, err)
	require.NotNil(t, info)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, times, 2)
	gap := times[1].Sub(times[0])
	assert.GreaterOrEqual(t, gap, time.Second, "first retry without Retry-After must wait exponential backoff")
	assert.Less(t, gap, 2500*time.Millisecond, "first retry must not add a second pacer wait")
}

func TestUploadCallConsecutive429BackoffAndNoDoubleWait(t *testing.T) {
	f := newUploadTestFs(nil, 8)
	var times []time.Time
	err := f.uploadCall(testCtxWithRetries(4), 80*time.Millisecond, func() (bool, error) {
		times = append(times, time.Now())
		if len(times) <= 2 {
			return false, &googleapi.Error{Code: http.StatusTooManyRequests, Body: unstructured429HTML}
		}
		return true, nil
	})
	require.NoError(t, err)
	require.Len(t, times, 3)

	gap1 := times[1].Sub(times[0])
	gap2 := times[2].Sub(times[1])
	assert.GreaterOrEqual(t, gap1, 80*time.Millisecond)
	assert.Less(t, gap1, 500*time.Millisecond)
	assert.GreaterOrEqual(t, gap2, 160*time.Millisecond)
	assert.Less(t, gap2, 700*time.Millisecond, "must not stack shared pacer.GoogleDrive backoff")
}

func TestUploadCallCancelAndConnectionTokenReleasedDuringWait(t *testing.T) {
	ctx, cancel := context.WithCancel(testCtxWithRetries(3))
	defer cancel()

	// Limit to 1 concurrent connection to prove that sleeping for Retry-After
	// happens outside the pacer and does not hold the connection token.
	f := &Fs{
		pacer: fs.NewPacer(context.Background(), pacer.NewGoogleDrive(pacer.MinSleep(time.Millisecond))),
	}
	f.pacer.SetMaxConnections(1)

	waiting := make(chan struct{})
	done := make(chan error, 1)
	var attempts atomic.Int32
	started := time.Now()
	go func() {
		done <- f.uploadCall(ctx, time.Second, func() (bool, error) {
			attempts.Add(1)
			close(waiting)
			return false, &googleapi.Error{
				Code:   http.StatusTooManyRequests,
				Body:   unstructured429HTML,
				Header: http.Header{"Retry-After": {"30"}},
			}
		})
	}()

	<-waiting
	time.Sleep(40 * time.Millisecond)

	// Another call on the same Fs must acquire the single connection token immediately.
	otherStart := time.Now()
	require.NoError(t, f.pacer.Call(func() (bool, error) { return false, nil }))
	assert.Less(t, time.Since(otherStart), 200*time.Millisecond, "429 wait must not hold pacer connection token")

	cancel()
	err := <-done
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, int32(1), attempts.Load(), "canceled wait must not issue another request")
	assert.Less(t, time.Since(started), 500*time.Millisecond, "cancel must abort sleep promptly")
}

func TestUploadCallMixedErrorsAndStructuredQuotaRegression(t *testing.T) {
	t.Run("429 then 503 then 429 respects single retry budget without trailing wait", func(t *testing.T) {
		f := newUploadTestFs(nil, 8)
		var times []time.Time
		err := f.uploadCall(testCtxWithRetries(3), 50*time.Millisecond, func() (bool, error) {
			times = append(times, time.Now())
			switch len(times) {
			case 1:
				return false, &googleapi.Error{Code: http.StatusTooManyRequests, Body: unstructured429HTML}
			case 2:
				return false, &googleapi.Error{Code: http.StatusServiceUnavailable}
			default:
				return false, &googleapi.Error{
					Code:   http.StatusTooManyRequests,
					Body:   unstructured429HTMLWithRetryText,
					Header: http.Header{"Retry-After": {"30"}},
				}
			}
		})
		finishedAt := time.Now()
		require.Error(t, err)
		require.Len(t, times, 3, "must share one --low-level-retries budget across mixed errors")
		assert.GreaterOrEqual(t, times[1].Sub(times[0]), 50*time.Millisecond)
		assert.Less(t, finishedAt.Sub(times[2]), 500*time.Millisecond, "must not sleep after retries are exhausted")
		assert.False(t, fserrors.IsRetryError(err))
		assert.False(t, fserrors.ShouldRetry(err))
		assert.True(t, fserrors.IsNoRetryError(err))
		var gerr *googleapi.Error
		require.ErrorAs(t, err, &gerr)
		assert.Equal(t, http.StatusTooManyRequests, gerr.Code)
	})

	t.Run("429 then 503 then success recovers within budget", func(t *testing.T) {
		f := newUploadTestFs(nil, 8)
		var attempts int
		err := f.uploadCall(testCtxWithRetries(3), 30*time.Millisecond, func() (bool, error) {
			attempts++
			switch attempts {
			case 1:
				return false, &googleapi.Error{Code: http.StatusTooManyRequests, Body: unstructured429HTML}
			case 2:
				return false, &googleapi.Error{Code: http.StatusServiceUnavailable}
			default:
				return true, nil
			}
		})
		require.NoError(t, err)
		assert.Equal(t, 3, attempts)
	})

	t.Run("503 then 429 then success has no double wait", func(t *testing.T) {
		f := newUploadTestFs(nil, 8)
		var times []time.Time
		err := f.uploadCall(testCtxWithRetries(3), 60*time.Millisecond, func() (bool, error) {
			times = append(times, time.Now())
			switch len(times) {
			case 1:
				return false, &googleapi.Error{Code: http.StatusServiceUnavailable}
			case 2:
				return false, &googleapi.Error{Code: http.StatusTooManyRequests, Body: unstructured429HTML}
			default:
				return true, nil
			}
		})
		require.NoError(t, err)
		require.Len(t, times, 3)
		gapAfter429 := times[2].Sub(times[1])
		assert.GreaterOrEqual(t, gapAfter429, 60*time.Millisecond)
		assert.Less(t, gapAfter429, 600*time.Millisecond, "503 pacer sleep must not stack onto 429 sleep")
	})

	t.Run("structured quota errors keep FatalError and stop policies", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			reason      string
			message     string
			stopUpload  bool
			wantFatal   bool
			wantRetries int
		}{
			{"quotaExceeded fatal", "quotaExceeded", "", true, true, 1},
			{"storageQuotaExceeded fatal", "storageQuotaExceeded", "", true, true, 1},
			{"userRateLimitExceeded fatal", "userRateLimitExceeded", "User rate limit exceeded.", true, true, 1},
			{"teamDriveFileLimitExceeded fatal", "teamDriveFileLimitExceeded", "", true, true, 1},
			{"dailyLimitExceeded stops", "dailyLimitExceeded", "", true, false, 1},
			{"rateLimitExceeded retries", "rateLimitExceeded", "", false, false, 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				f := newUploadTestFs(nil, 8)
				f.opt.StopOnUploadLimit = tc.stopUpload
				attempts := 0
				err := f.uploadCall(testCtxWithRetries(2), 10*time.Millisecond, func() (bool, error) {
					attempts++
					return false, &googleapi.Error{
						Code:   http.StatusTooManyRequests,
						Errors: []googleapi.ErrorItem{{Reason: tc.reason, Message: tc.message}},
						Header: http.Header{"Retry-After": {"30"}},
					}
				})
				require.Error(t, err)
				assert.Equal(t, tc.wantRetries, attempts)
				assert.Equal(t, tc.wantFatal, fserrors.IsFatalError(err))
			})
		}
	})

	t.Run("invalid session 404/410 stops retrying", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			codes        []int
			wantAttempts int
			wantCode     int
		}{
			{"404", []int{http.StatusNotFound}, 1, http.StatusNotFound},
			{"410", []int{http.StatusGone}, 1, http.StatusGone},
			{"429 then 404", []int{http.StatusTooManyRequests, http.StatusNotFound}, 2, http.StatusNotFound},
			{"429 then 410", []int{http.StatusTooManyRequests, http.StatusGone}, 2, http.StatusGone},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var times []time.Time
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = io.Copy(io.Discard, r.Body)
					times = append(times, time.Now())
					code := tc.codes[min(len(times)-1, len(tc.codes)-1)]
					w.Header().Set("Content-Type", "text/html")
					w.WriteHeader(code)
					_, _ = fmt.Fprintf(w, "<html><body>upload error %d</body></html>", code)
				}))
				defer server.Close()

				const content = "01234567"
				f := newUploadTestFs(server.Client(), len(content))
				rx := &resumableUpload{
					f:             f,
					remote:        "remote",
					URI:           server.URL,
					Media:         strings.NewReader(content),
					MediaType:     "application/octet-stream",
					ContentLength: int64(len(content)),
					baseBackoff:   20 * time.Millisecond,
				}
				info, err := rx.Upload(testCtxWithRetries(5))
				require.Error(t, err)
				assert.Nil(t, info)
				require.Len(t, times, tc.wantAttempts)
				if tc.wantAttempts == 2 {
					assert.GreaterOrEqual(t, times[1].Sub(times[0]), 20*time.Millisecond)
				}
				var gerr *googleapi.Error
				require.ErrorAs(t, err, &gerr)
				assert.Equal(t, tc.wantCode, gerr.Code)
			})
		}
	})
}

func TestOperationsCopyChunked429ExhaustedDoesNotRestartFile(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name              string
		chunkHeaders      []string
		body              string
		maxTries          int
		wantOpens         int32
		wantSessions      int32
		wantChunkRequests int32
		wantNoRetry       bool
	}{
		{
			name:              "no Retry-After keeps command retry capability without Copy restart",
			chunkHeaders:      []string{"", ""},
			body:              unstructured429HTMLWithRetryText,
			maxTries:          2,
			wantOpens:         1,
			wantSessions:      1,
			wantChunkRequests: 2,
			wantNoRetry:       false,
		},
		{
			name:              "final valid Retry-After blocks Copy and command restart without trailing wait",
			chunkHeaders:      []string{"1", "30"},
			body:              unstructured429HTMLWithRetryText,
			maxTries:          2,
			wantOpens:         1,
			wantSessions:      1,
			wantChunkRequests: 2,
			wantNoRetry:       true,
		},
		{
			name:              "excessive Retry-After seconds stops immediately",
			chunkHeaders:      []string{"3600"},
			body:              unstructured429HTMLWithRetryText,
			maxTries:          3,
			wantOpens:         1,
			wantSessions:      1,
			wantChunkRequests: 1,
			wantNoRetry:       true,
		},
		{
			name:              "excessive Retry-After overflow stops immediately",
			chunkHeaders:      []string{"99999999999"},
			body:              unstructured429HTML,
			maxTries:          3,
			wantOpens:         1,
			wantSessions:      1,
			wantChunkRequests: 1,
			wantNoRetry:       true,
		},
		{
			name:              "excessive Retry-After far future HTTP-date stops immediately",
			chunkHeaders:      []string{now.Add(24 * time.Hour).UTC().Format(http.TimeFormat)},
			body:              unstructured429HTML,
			maxTries:          3,
			wantOpens:         1,
			wantSessions:      1,
			wantChunkRequests: 1,
			wantNoRetry:       true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				sessionCreates atomic.Int32
				chunkRequests  atomic.Int32
				mu             sync.Mutex
				chunkTimes     []time.Time
			)
			var serverURL string
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				switch {
				case r.Method == http.MethodGet && (r.URL.Path == "/files" || strings.HasPrefix(r.URL.Path, "/drive/v3/files")):
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"files":[]}`))
				case r.Method == http.MethodPost && r.URL.Query().Get("uploadType") == "resumable":
					n := sessionCreates.Add(1)
					w.Header().Set("Location", fmt.Sprintf("%s/session/%d", serverURL, n))
					w.WriteHeader(http.StatusOK)
				case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/session/"):
					idx := int(chunkRequests.Add(1)) - 1
					mu.Lock()
					chunkTimes = append(chunkTimes, time.Now())
					mu.Unlock()
					w.Header().Set("Content-Type", "text/html")
					if hdr := tc.chunkHeaders[min(idx, len(tc.chunkHeaders)-1)]; hdr != "" {
						w.Header().Set("Retry-After", hdr)
					}
					w.WriteHeader(http.StatusTooManyRequests)
					_, _ = w.Write([]byte(tc.body))
				default:
					http.Error(w, "unexpected request: "+r.Method+" "+r.URL.String(), http.StatusBadRequest)
				}
			})

			content := []byte("0123456789abcdef")
			f, srv := newCopyTestDriveFs(t, handler, 8, 8)
			serverURL = srv.URL
			srcObj := &mockSourceObject{remote: "large.bin", data: content}

			started := time.Now()
			dstObj, err := operations.Copy(testCtxWithRetries(tc.maxTries), f, nil, "large.bin", srcObj)
			finished := time.Now()

			require.Error(t, err)
			assert.Nil(t, dstObj)
			assert.Equal(t, tc.wantOpens, srcObj.opens.Load(), "operations.Copy must not reopen source and restart the file")
			assert.Equal(t, tc.wantSessions, sessionCreates.Load(), "must create only one upload session")
			assert.Equal(t, tc.wantChunkRequests, chunkRequests.Load(), "chunk attempts must not multiply with operations.Copy")
			assert.False(t, fserrors.IsRetryError(err))
			assert.False(t, fserrors.ShouldRetry(err))
			_, isRetryAfter := pacer.IsRetryAfter(err)
			assert.False(t, isRetryAfter)
			assert.Equal(t, tc.wantNoRetry, fserrors.IsNoRetryError(err))
			assert.False(t, fserrors.IsFatalError(err))
			var gerr *googleapi.Error
			require.ErrorAs(t, err, &gerr)
			assert.Equal(t, http.StatusTooManyRequests, gerr.Code)

			mu.Lock()
			if len(chunkTimes) == 2 {
				assert.GreaterOrEqual(t, chunkTimes[1].Sub(chunkTimes[0]), time.Second)
				assert.Less(t, finished.Sub(chunkTimes[1]), 500*time.Millisecond, "must not sleep after retries are exhausted")
			} else {
				assert.Less(t, finished.Sub(started), 500*time.Millisecond)
			}
			mu.Unlock()
		})
	}
}

func TestOperationsCopySingleShotUpload429RetryAfter(t *testing.T) {
	newSingleShotHandler := func(wantMethod, wantPathPrefix string, onUpload func(n int, w http.ResponseWriter)) (http.Handler, *[]time.Time, *sync.Mutex) {
		var (
			mu    sync.Mutex
			times []time.Time
		)
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			switch {
			case r.Method == http.MethodGet && (r.URL.Path == "/files" || strings.HasPrefix(r.URL.Path, "/drive/v3/files")):
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"files":[]}`))
			case r.Method == wantMethod && strings.HasPrefix(r.URL.Path, wantPathPrefix):
				mu.Lock()
				times = append(times, time.Now())
				n := len(times)
				mu.Unlock()
				onUpload(n, w)
			default:
				http.Error(w, "unexpected request: "+r.Method+" "+r.URL.String(), http.StatusBadRequest)
			}
		})
		return h, &times, &mu
	}
	writeSmallFileJSON := func(w http.ResponseWriter, id string) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"id":%q,"name":"small.txt","size":"5","mimeType":"text/plain","md5Checksum":"5d41402abc4b2a76b9719d911017c592"}`, id)
	}
	writeBare429 := func(w http.ResponseWriter, retryAfter string) {
		w.Header().Set("Content-Type", "text/html")
		if retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		w.WriteHeader(http.StatusTooManyRequests)
		// Include a retryable substring to prove ShouldRetry cannot short-circuit Retry-After.
		_, _ = w.Write([]byte(unstructured429HTMLWithRetryText))
	}

	t.Run("PutUnchecked honours Retry-After via operations.Copy", func(t *testing.T) {
		handler, times, mu := newSingleShotHandler(http.MethodPost, "/upload/drive/v3/files", func(n int, w http.ResponseWriter) {
			if n == 1 {
				writeBare429(w, "1")
				return
			}
			writeSmallFileJSON(w, "small-id")
		})
		f, _ := newCopyTestDriveFs(t, handler, 1024, 1024)
		srcObj := &mockSourceObject{remote: "small.txt", data: []byte("hello")}

		dstObj, err := operations.Copy(testCtxWithRetries(3), f, nil, "small.txt", srcObj)
		require.NoError(t, err)
		require.NotNil(t, dstObj)
		assert.Equal(t, int32(2), srcObj.opens.Load(), "operations.Copy must reopen stream once after Retry-After")

		mu.Lock()
		defer mu.Unlock()
		require.Len(t, *times, 2)
		gap := (*times)[1].Sub((*times)[0])
		assert.GreaterOrEqual(t, gap, time.Second)
		assert.Less(t, gap, 2500*time.Millisecond)
	})

	t.Run("Update honours Retry-After via operations.Copy", func(t *testing.T) {
		handler, times, mu := newSingleShotHandler(http.MethodPatch, "/upload/drive/v3/files/existing-id", func(n int, w http.ResponseWriter) {
			if n == 1 {
				writeBare429(w, "1")
				return
			}
			writeSmallFileJSON(w, "existing-id")
		})
		f, _ := newCopyTestDriveFs(t, handler, 1024, 1024)
		existing := &Object{
			baseObject: baseObject{fs: f, remote: "small.txt", id: "existing-id", mimeType: "text/plain", bytes: 5},
		}
		srcObj := &mockSourceObject{remote: "small.txt", data: []byte("hello")}

		dstObj, err := operations.Copy(testCtxWithRetries(3), f, existing, "small.txt", srcObj)
		require.NoError(t, err)
		require.NotNil(t, dstObj)
		assert.Equal(t, int32(2), srcObj.opens.Load())

		mu.Lock()
		defer mu.Unlock()
		require.Len(t, *times, 2)
		assert.GreaterOrEqual(t, (*times)[1].Sub((*times)[0]), time.Second)
	})

	t.Run("SingleShot excessive Retry-After stops immediately without retry", func(t *testing.T) {
		handler, times, mu := newSingleShotHandler(http.MethodPost, "/upload/drive/v3/files", func(_ int, w http.ResponseWriter) {
			writeBare429(w, "3600")
		})
		f, _ := newCopyTestDriveFs(t, handler, 1024, 1024)
		srcObj := &mockSourceObject{remote: "small.txt", data: []byte("hello")}

		started := time.Now()
		dstObj, err := operations.Copy(testCtxWithRetries(3), f, nil, "small.txt", srcObj)
		require.Error(t, err)
		assert.Nil(t, dstObj)
		assert.Less(t, time.Since(started), 500*time.Millisecond)
		assert.Equal(t, int32(1), srcObj.opens.Load())
		mu.Lock()
		assert.Len(t, *times, 1)
		mu.Unlock()
		assert.True(t, fserrors.IsNoRetryError(err))
		var gerr *googleapi.Error
		require.ErrorAs(t, err, &gerr)
		assert.Equal(t, http.StatusTooManyRequests, gerr.Code)
	})

	t.Run("SingleShot exhausted retries does not sleep for final Retry-After", func(t *testing.T) {
		handler, times, mu := newSingleShotHandler(http.MethodPost, "/upload/drive/v3/files", func(n int, w http.ResponseWriter) {
			if n == 1 {
				writeBare429(w, "1")
				return
			}
			writeBare429(w, "30")
		})
		f, _ := newCopyTestDriveFs(t, handler, 1024, 1024)
		srcObj := &mockSourceObject{remote: "small.txt", data: []byte("hello")}

		dstObj, err := operations.Copy(testCtxWithRetries(2), f, nil, "small.txt", srcObj)
		finished := time.Now()
		require.Error(t, err)
		assert.Nil(t, dstObj)
		assert.Equal(t, int32(2), srcObj.opens.Load())

		mu.Lock()
		defer mu.Unlock()
		require.Len(t, *times, 2)
		assert.GreaterOrEqual(t, (*times)[1].Sub((*times)[0]), time.Second)
		assert.Less(t, finished.Sub((*times)[1]), 500*time.Millisecond, "must not sleep for final Retry-After when Copy tries are exhausted")
	})
}
