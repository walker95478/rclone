// Upload for drive
//
// Docs
// Resumable upload: https://developers.google.com/drive/web/manage-uploads#resumable
// Best practices: https://developers.google.com/drive/web/manage-uploads#best-practices
// Files insert: https://developers.google.com/drive/v2/reference/files/insert
// Files update: https://developers.google.com/drive/v2/reference/files/update
//
// This contains code adapted from google.golang.org/api (C) the GO AUTHORS

package drive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/lib/multipart"
	"github.com/rclone/rclone/lib/pacer"
	"github.com/rclone/rclone/lib/readers"
	"google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"
)

const (
	// statusResumeIncomplete is the code returned by the Google uploader when the transfer is not yet complete.
	statusResumeIncomplete = 308
	// maxUnstructured429RetryAfter caps how long an upload will wait for a bare
	// HTTP 429 Retry-After header before failing without retrying early.
	maxUnstructured429RetryAfter      = 5 * time.Minute
	defaultUnstructured429BaseBackoff = time.Second
	unstructured429MaxShift           = 4
)

type retryAfterStatus int

const (
	retryAfterNone retryAfterStatus = iota
	retryAfterValid
	retryAfterTooLong
)

func isUnstructured429(err error) (*googleapi.Error, bool) {
	var gerr *googleapi.Error
	if errors.As(err, &gerr) && gerr.Code == http.StatusTooManyRequests && len(gerr.Errors) == 0 {
		return gerr, true
	}
	return nil, false
}

// parseRetryAfter parses a Retry-After header against now and classifies it as
// missing/invalid, a valid delay within maxUnstructured429RetryAfter, or an
// excessively long delay that must not be retried early.
func parseRetryAfter(header http.Header, now time.Time) (time.Duration, retryAfterStatus) {
	value := strings.TrimSpace(header.Get("Retry-After"))
	if value == "" {
		return 0, retryAfterNone
	}
	digitsOnly := true
	for i := 0; i < len(value); i++ {
		if value[i] < '0' || value[i] > '9' {
			digitsOnly = false
			break
		}
	}
	if digitsOnly {
		seconds, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			if errors.Is(err, strconv.ErrRange) {
				return 0, retryAfterTooLong
			}
			return 0, retryAfterNone
		}
		if seconds <= 0 {
			return 0, retryAfterNone
		}
		if seconds > int64(math.MaxInt64/time.Second) {
			return 0, retryAfterTooLong
		}
		delay := time.Duration(seconds) * time.Second
		if delay > maxUnstructured429RetryAfter {
			return delay, retryAfterTooLong
		}
		return delay, retryAfterValid
	}
	if t, err := http.ParseTime(value); err == nil && t.After(now) {
		delay := t.Sub(now)
		if delay > maxUnstructured429RetryAfter {
			return delay, retryAfterTooLong
		}
		return delay, retryAfterValid
	}
	return 0, retryAfterNone
}

func unstructured429Backoff(attempt int, base time.Duration, randInt63n func(int64) int64) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if base <= 0 {
		base = defaultUnstructured429BaseBackoff
	}
	shift := min(attempt-1, unstructured429MaxShift)
	delay := base << uint(shift)
	if randInt63n != nil {
		delay += time.Duration(randInt63n(int64(base)))
	}
	return delay
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (f *Fs) clampUnstructured429Delay(delay time.Duration) time.Duration {
	if minSleep := time.Duration(f.opt.PacerMinSleep); minSleep > 0 && delay < minSleep {
		return minSleep
	}
	return delay
}

func (f *Fs) excessiveRetryAfterError(gerr *googleapi.Error, delay time.Duration) error {
	if delay > 0 {
		fs.Errorf(f, "Received HTTP 429 with Retry-After %v exceeding maximum %v: %v", delay, maxUnstructured429RetryAfter, gerr)
		return fserrors.NoRetryError(fserrors.NoLowLevelRetryError(fmt.Errorf("unstructured HTTP 429 Retry-After %v exceeds maximum %v: %w", delay, maxUnstructured429RetryAfter, gerr)))
	}
	fs.Errorf(f, "Received HTTP 429 with Retry-After exceeding maximum %v: %v", maxUnstructured429RetryAfter, gerr)
	return fserrors.NoRetryError(fserrors.NoLowLevelRetryError(fmt.Errorf("unstructured HTTP 429 Retry-After exceeds maximum %v: %w", maxUnstructured429RetryAfter, gerr)))
}

// singleShotUploadCall runs a non-replayable upload request once through
// f.pacer.CallNoRetry. For bare HTTP 429 responses it avoids pacerInvoker's
// RetryError wrapper so operations.Copy can honour Retry-After with context
// cancellation instead of retrying immediately.
func (f *Fs) singleShotUploadCall(ctx context.Context, fn func() error) error {
	var u429Err error
	err := f.pacer.CallNoRetry(func() (bool, error) {
		err := fn()
		if err == nil {
			return false, nil
		}
		if fserrors.ContextError(ctx, &err) {
			return false, err
		}
		if gerr, ok := isUnstructured429(err); ok {
			delay, status := parseRetryAfter(gerr.Header, time.Now())
			if status == retryAfterTooLong {
				u429Err = f.excessiveRetryAfterError(gerr, delay)
				return false, nil
			}
			if status != retryAfterValid {
				delay = unstructured429Backoff(1, defaultUnstructured429BaseBackoff, rand.Int63n)
			}
			delay = f.clampUnstructured429Delay(delay)
			// Wrap gerr with NoLowLevelRetryError so fserrors.ShouldRetry's
			// error-string matching cannot short-circuit operations.Copy's
			// pacer.IsRetryAfter handling.
			u429Err = pacer.RetryAfterError(fserrors.NoLowLevelRetryError(gerr), delay)
			return false, nil
		}
		return f.shouldRetry(ctx, err)
	})
	if u429Err != nil {
		return u429Err
	}
	return err
}

// uploadCall executes a replayable resumable-upload step with up to
// --low-level-retries attempts. Bare HTTP 429 responses wait outside the shared
// pacer (releasing connection tokens and respecting context cancellation) and
// return a non-RetryError once exhausted so operations.Copy will not restart
// the entire file from byte 0.
func (f *Fs) uploadCall(ctx context.Context, baseBackoff time.Duration, fn func() (bool, error)) error {
	maxTries := max(fs.GetConfig(ctx).LowLevelRetries, 1)
	u429Attempt := 0
	for try := 1; try <= maxTries; try++ {
		var (
			callRetry bool
			u429      *googleapi.Error
		)
		err := f.pacer.CallNoRetry(func() (bool, error) {
			done, err := fn()
			if done {
				return false, nil
			}
			if fserrors.ContextError(ctx, &err) {
				return false, err
			}
			if gerr, ok := isUnstructured429(err); ok {
				u429 = gerr
				return false, nil
			}
			retry, retryErr := f.shouldRetry(ctx, err)
			callRetry = retry
			return retry, retryErr
		})
		if u429 != nil {
			delay, status := parseRetryAfter(u429.Header, time.Now())
			if status == retryAfterTooLong {
				return f.excessiveRetryAfterError(u429, delay)
			}
			if try >= maxTries {
				if status == retryAfterValid {
					return fserrors.NoRetryError(fserrors.NoLowLevelRetryError(u429))
				}
				return fserrors.NoLowLevelRetryError(u429)
			}
			u429Attempt++
			if status != retryAfterValid {
				delay = unstructured429Backoff(u429Attempt, baseBackoff, rand.Int63n)
			}
			delay = f.clampUnstructured429Delay(delay)
			fs.Debugf(f, "Unstructured HTTP 429 during upload (attempt %d/%d), sleeping for %v before retry", try, maxTries, delay)
			if err := sleepWithContext(ctx, delay); err != nil {
				return err
			}
			continue
		}
		if err == nil || !callRetry || try >= maxTries {
			return err
		}
	}
	return nil
}

// resumableUpload is used by the generated APIs to provide resumable uploads.
// It is not used by developers directly.
type resumableUpload struct {
	f      *Fs
	remote string
	// URI is the resumable resource destination provided by the server after specifying "&uploadType=resumable".
	URI string
	// Media is the object being uploaded.
	Media io.Reader
	// MediaType defines the media type, e.g. "image/jpeg".
	MediaType string
	// ContentLength is the full size of the object being uploaded.
	ContentLength int64
	// Return value
	ret *drive.File
	// baseBackoff overrides defaultUnstructured429BaseBackoff in unit tests when positive.
	baseBackoff time.Duration
}

// Upload the io.Reader in of size bytes with contentType and info
func (f *Fs) Upload(ctx context.Context, in io.Reader, size int64, contentType, fileID, remote string, info *drive.File) (*drive.File, error) {
	params := url.Values{
		"alt":        {"json"},
		"uploadType": {"resumable"},
		"fields":     {partialFields},
	}
	params.Set("supportsAllDrives", "true")
	if f.opt.KeepRevisionForever {
		params.Set("keepRevisionForever", "true")
	}
	urls := "https://www.googleapis.com/upload/drive/v3/files"
	method := "POST"
	if fileID != "" {
		params.Set("setModifiedDate", "true")
		urls += "/{fileId}"
		method = "PATCH"
	}
	urls += "?" + params.Encode()
	var res *http.Response
	var err error
	err = f.uploadCall(ctx, defaultUnstructured429BaseBackoff, func() (bool, error) {
		var body io.Reader
		body, err = googleapi.WithoutDataWrapper.JSONReader(info)
		if err != nil {
			return false, err
		}
		var req *http.Request
		req, err = http.NewRequestWithContext(ctx, method, urls, body)
		if err != nil {
			return false, err
		}
		googleapi.Expand(req.URL, map[string]string{
			"fileId": fileID,
		})
		req.Header.Set("Content-Type", "application/json; charset=UTF-8")
		req.Header.Set("X-Upload-Content-Type", contentType)
		if size >= 0 {
			req.Header.Set("X-Upload-Content-Length", fmt.Sprintf("%v", size))
		}
		res, err = f.client.Do(req)
		if err == nil {
			defer googleapi.CloseBody(res)
			err = googleapi.CheckResponse(res)
		}
		return err == nil && ctx.Err() == nil, err
	})
	if err != nil {
		return nil, err
	}
	loc := res.Header.Get("Location")
	rx := &resumableUpload{
		f:             f,
		remote:        remote,
		URI:           loc,
		Media:         in,
		MediaType:     contentType,
		ContentLength: size,
	}
	return rx.Upload(ctx)
}

// Make an http.Request for the range passed in
//
// The body is wrapped in readers.NoCloser so the transport can't upgrade it
// to an io.Closer and close it after each attempt — the chunk buffer is
// pool-backed, so an early close would free its pages and a retry would then
// read a dead buffer. The upload loop owns the buffer's lifetime.
func (rx *resumableUpload) makeRequest(ctx context.Context, start int64, body io.ReadSeeker, reqSize int64) *http.Request {
	req, _ := http.NewRequestWithContext(ctx, "POST", rx.URI, readers.NoCloser(body))
	req.ContentLength = reqSize
	totalSize := "*"
	if rx.ContentLength >= 0 {
		totalSize = strconv.FormatInt(rx.ContentLength, 10)
	}
	if reqSize != 0 {
		req.Header.Set("Content-Range", fmt.Sprintf("bytes %v-%v/%v", start, start+reqSize-1, totalSize))
	} else {
		req.Header.Set("Content-Range", fmt.Sprintf("bytes */%v", totalSize))
	}
	req.Header.Set("Content-Type", rx.MediaType)
	return req
}

// Transfer a chunk - caller must call googleapi.CloseBody(res) if err == nil || res != nil
func (rx *resumableUpload) transferChunk(ctx context.Context, start int64, chunk io.ReadSeeker, chunkSize int64) (int, error) {
	_, _ = chunk.Seek(0, io.SeekStart)
	req := rx.makeRequest(ctx, start, chunk, chunkSize)
	res, err := rx.f.client.Do(req)
	if err != nil {
		return 599, err
	}
	defer googleapi.CloseBody(res)
	if res.StatusCode == statusResumeIncomplete {
		return res.StatusCode, nil
	}
	err = googleapi.CheckResponse(res)
	if err != nil {
		return res.StatusCode, err
	}

	// When the entire file upload is complete, the server
	// responds with an HTTP 201 Created along with any metadata
	// associated with this resource. If this request had been
	// updating an existing entity rather than creating a new one,
	// the HTTP response code for a completed upload would have
	// been 200 OK.
	//
	// So parse the response out of the body.  We aren't expecting
	// any other 2xx codes, so we parse it unconditionally on
	// StatusCode
	if err = json.NewDecoder(res.Body).Decode(&rx.ret); err != nil {
		return 598, err
	}

	return res.StatusCode, nil
}

// Upload uploads the chunks from the input
// It retries each chunk using the pacer and --low-level-retries
func (rx *resumableUpload) Upload(ctx context.Context) (*drive.File, error) {
	start := int64(0)
	var StatusCode int
	var err error
	chunkSize := int64(rx.f.opt.ChunkSize)
	for finished := false; !finished; {
		reqSize := chunkSize
		if rx.ContentLength >= 0 {
			if start >= rx.ContentLength {
				break
			}
			reqSize = min(rx.ContentLength-start, chunkSize)
		}

		// Buffer the chunk in memory from the global pool so reads are
		// repeatable for retries
		rw := multipart.NewRW()
		var n int64
		n, err = io.CopyN(rw, rx.Media, reqSize)
		if rx.ContentLength < 0 {
			if err == io.EOF {
				// Send the last chunk with the correct ContentLength
				// otherwise Google doesn't know we've finished
				rx.ContentLength = start + n
				finished = true
				err = nil
			}
			reqSize = n
		}
		if err != nil {
			_ = rw.Close()
			return nil, err
		}

		// Transfer the chunk
		err = rx.f.uploadCall(ctx, rx.baseBackoff, func() (bool, error) {
			fs.Debugf(rx.remote, "Sending chunk %d length %d", start, reqSize)
			StatusCode, err = rx.transferChunk(ctx, start, rw, reqSize)
			if StatusCode == statusResumeIncomplete || StatusCode == http.StatusCreated || StatusCode == http.StatusOK {
				return true, nil
			}
			return false, err
		})
		closeErr := rw.Close()
		if err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeErr
		}

		start += reqSize
	}
	// Resume or retry uploads that fail due to connection interruptions or
	// any 5xx errors, including:
	//
	// 500 Internal Server Error
	// 502 Bad Gateway
	// 503 Service Unavailable
	// 504 Gateway Timeout
	//
	// Use an exponential backoff strategy if any 5xx server error is
	// returned when resuming or retrying upload requests. These errors can
	// occur if a server is getting overloaded. Exponential backoff can help
	// alleviate these kinds of problems during periods of high volume of
	// requests or heavy network traffic.  Other kinds of requests should not
	// be handled by exponential backoff but you can still retry a number of
	// them. When retrying these requests, limit the number of times you
	// retry them. For example your code could limit to ten retries or less
	// before reporting an error.
	//
	// Handle 404 Not Found errors when doing resumable uploads by starting
	// the entire upload over from the beginning.
	if rx.ret == nil {
		return nil, fserrors.RetryErrorf("Incomplete upload - retry, last error %d", StatusCode)
	}
	return rx.ret, nil
}
