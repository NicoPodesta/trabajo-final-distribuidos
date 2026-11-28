package q2imagefetcher

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	downloadBudget      = 5 * time.Second
	downloadMaxAttempts = 4
	downloadRetryDelay  = 1 * time.Second
)

var errImageNotFound = errors.New("image not found")

type retryableImageError struct {
	cause         error
	retryAfter    time.Duration
	hasRetryAfter bool
}

func (e *retryableImageError) Error() string {
	return e.cause.Error()
}

func (e *retryableImageError) Unwrap() error {
	return e.cause
}

type DownloadedImage struct {
	Path string
	Size int64
}

type imageFileWriter struct {
	writer io.Writer
}

// Intenta descargar la imagen sin límite de tamaño y devuelve un archivo temporal.
func DownloadImage(ctx context.Context, clientID, imageID, imageRef string) (*DownloadedImage, error) {
	if strings.TrimSpace(clientID) == "" || strings.TrimSpace(imageID) == "" {
		return nil, fmt.Errorf("image download requires client_id and image_id")
	}

	downloadCtx, cancel := context.WithTimeout(ctx, downloadBudget)
	defer cancel()
	var err error
	for attempt := 1; attempt <= downloadMaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := downloadCtx.Err(); err != nil {
			return nil, fmt.Errorf("%w: download budget exhausted: %w", errImageSource, err)
		}
		var image *DownloadedImage
		image, err = downloadImageAttempt(downloadCtx, clientID, imageID, imageRef)
		if err == nil {
			return image, nil
		}
		// La cancelación del Fetcher deja el pedido pendiente para reentrega.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if downloadCtx.Err() != nil {
			return nil, fmt.Errorf("%w: download budget exhausted: %w", errImageSource, downloadCtx.Err())
		}
		var retryable *retryableImageError
		if !isImageSourceError(err) || !errors.As(err, &retryable) {
			return nil, err
		}
		if attempt == downloadMaxAttempts {
			return nil, fmt.Errorf("image download failed after %d attempts: %w", attempt, err)
		}

		retryDelay := downloadRetryDelay
		if retryable.hasRetryAfter {
			retryDelay = retryable.retryAfter
		}
		if deadline, ok := downloadCtx.Deadline(); ok && retryDelay >= time.Until(deadline) {
			return nil, fmt.Errorf("%w: retry delay %s exceeds remaining download budget: %w", errImageSource, retryDelay, err)
		}
		if retryDelay <= 0 {
			continue
		}
		timer := time.NewTimer(retryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-downloadCtx.Done():
			timer.Stop()
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return nil, fmt.Errorf("%w: download budget exhausted: %w", errImageSource, downloadCtx.Err())
		case <-timer.C:
		}
	}
	return nil, fmt.Errorf("image download failed after %d attempts: %w", downloadMaxAttempts, err)
}

func downloadImageAttempt(ctx context.Context, clientID, imageID, imageRef string) (download *DownloadedImage, err error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, imageRef, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: creating HTTP request: %w", errImageSource, err)
	}
	if request.URL.Scheme != "http" && request.URL.Scheme != "https" {
		return nil, fmt.Errorf("%w: unsupported image URL scheme %q", errImageSource, request.URL.Scheme)
	}
	if request.URL.Host == "" {
		return nil, fmt.Errorf("%w: image URL has no host", errImageSource)
	}
	request.Header.Set("User-Agent", "trabajo-final-distribuidos")
	client := http.Client{}
	response, err := client.Do(request)
	if err != nil {
		sourceErr := fmt.Errorf("%w: requesting image: %w", errImageSource, err)
		if isRetryableRequestError(err) {
			return nil, &retryableImageError{cause: sourceErr}
		}
		return nil, sourceErr
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNotFound {
		return nil, fmt.Errorf("%w: %w: HTTP %s", errImageSource, errImageNotFound, response.Status)
	}
	if response.StatusCode != http.StatusOK {
		sourceErr := fmt.Errorf("%w: image download returned HTTP %s", errImageSource, response.Status)
		if isRetryableHTTPStatus(response.StatusCode) {
			retryAfter, hasRetryAfter := parseRetryAfter(response.Header.Get("Retry-After"), time.Now())
			return nil, &retryableImageError{
				cause:         sourceErr,
				retryAfter:    retryAfter,
				hasRetryAfter: hasRetryAfter,
			}
		}
		return nil, sourceErr
	}

	pattern := fmt.Sprintf("q2-%.64s-%.64s-*.tmp", url.PathEscape(clientID), url.PathEscape(imageID))
	file, err := os.CreateTemp("", pattern)
	if err != nil {
		return nil, fmt.Errorf("%w: creating temporary image: %w", errImageLocal, err)
	}
	// Se conserva el archivo cuando se descarga de manera correcta
	defer func() {
		if closeErr := file.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("%w: closing temporary image after download: %w", errImageLocal, closeErr))
		}
		if err != nil {
			download = nil
			err = errors.Join(err, removeTemporaryImage(file.Name()))
		}
	}()

	// Escribe la imagen por chunks en el archivo temporal
	size, err := io.Copy(imageFileWriter{writer: file}, response.Body)
	if err != nil {
		if errors.Is(err, errImageLocal) {
			return nil, err
		}
		return nil, &retryableImageError{cause: fmt.Errorf("%w: reading image response: %w", errImageSource, err)}
	}
	if size == 0 {
		return nil, &retryableImageError{cause: fmt.Errorf("%w: image download is empty", errImageSource)}
	}
	if response.ContentLength >= 0 && size != response.ContentLength {
		return nil, &retryableImageError{cause: fmt.Errorf("%w: image download size mismatch: expected %d bytes, got %d", errImageSource, response.ContentLength, size)}
	}
	if err := ctx.Err(); err != nil {
		return nil, &retryableImageError{cause: fmt.Errorf("%w: finishing image download: %w", errImageSource, err)}
	}
	return &DownloadedImage{Path: file.Name(), Size: size}, nil
}

func isRetryableHTTPStatus(statusCode int) bool {
	return statusCode == http.StatusRequestTimeout ||
		statusCode == http.StatusTooManyRequests
}

func isRetryableRequestError(err error) bool {
	var requestErr *url.Error
	if errors.As(err, &requestErr) {
		err = requestErr.Err
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var networkErr net.Error
	return errors.As(err, &networkErr)
}

func parseRetryAfter(value string, now time.Time) (time.Duration, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, false
	}
	seconds, err := strconv.ParseUint(value, 10, 64)
	if err == nil {
		const maxDuration = time.Duration(1<<63 - 1)
		if seconds > uint64(maxDuration/time.Second) {
			return maxDuration, true
		}
		return time.Duration(seconds) * time.Second, true
	}
	if numberErr, ok := err.(*strconv.NumError); ok && numberErr.Err == strconv.ErrRange {
		return time.Duration(1<<63 - 1), true
	}
	retryAt, err := http.ParseTime(value)
	if err != nil {
		return 0, false
	}
	delay := retryAt.Sub(now)
	if delay < 0 {
		delay = 0
	}
	return delay, true
}

func (w imageFileWriter) Write(data []byte) (int, error) {
	n, err := w.writer.Write(data)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	if err != nil {
		return n, fmt.Errorf("%w: writing temporary image: %w", errImageLocal, err)
	}
	return n, nil
}

func removeTemporaryImage(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: removing temporary image %q: %w", errImageLocal, path, err)
	}
	return nil
}
