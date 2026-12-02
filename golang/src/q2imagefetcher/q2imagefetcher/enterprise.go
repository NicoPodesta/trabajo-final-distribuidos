package q2imagefetcher

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"trabajo-final-distribuidos/common/messageprotocol/inner"
)

const enterpriseBaseURL = "https://api.enterprise.wikimedia.com"

type enterpriseStats struct {
	lookups, resolved, changed, fallback, rateLimited atomic.Uint64
}

type enterpriseImageResolver struct {
	token  string
	client *http.Client
	stats  enterpriseStats
}

func newEnterpriseImageResolver(token string) *enterpriseImageResolver {
	client := &http.Client{Timeout: 5 * time.Second}
	client.CheckRedirect = func(request *http.Request, _ []*http.Request) error {
		if request.URL.Scheme != "https" || request.URL.Hostname() != "api.enterprise.wikimedia.com" {
			return fmt.Errorf("Wikimedia Enterprise redirect to another host")
		}
		return nil
	}
	return &enterpriseImageResolver{token: token, client: client}
}

func (r *enterpriseImageResolver) ResolveImageURL(ctx context.Context, request inner.ImageDownloadRequest) (string, error) {
	project, ok := enterpriseProject(request.Url)
	if !ok || strings.TrimSpace(request.Name) == "" {
		return request.ImageRef, nil
	}
	r.stats.lookups.Add(1)

	body := []byte(fmt.Sprintf(`{"filters":[{"field":"is_part_of.identifier","value":%q}],"fields":["image.content_url"],"limit":1}`, project))
	name := url.PathEscape(strings.ReplaceAll(strings.TrimSpace(request.Name), " ", "_"))
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, enterpriseBaseURL+"/v2/articles/"+name, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	httpRequest.Header.Set("Authorization", "Bearer "+r.token)
	httpRequest.Header.Set("Content-Type", "application/json")
	httpRequest.Header.Set("User-Agent", wikimediaUserAgent)
	response, err := r.client.Do(httpRequest)
	if err != nil {
		r.stats.fallback.Add(1)
		slog.Warn("Wikimedia Enterprise lookup failed; using original image URL", "err", err)
		return request.ImageRef, nil
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden {
		return "", fmt.Errorf("Wikimedia Enterprise authentication failed: HTTP %s", response.Status)
	}
	if response.StatusCode != http.StatusOK {
		r.stats.fallback.Add(1)
		if response.StatusCode == http.StatusTooManyRequests {
			r.stats.rateLimited.Add(1)
		}
		slog.Warn("Wikimedia Enterprise lookup failed; using original image URL", "statusCode", response.StatusCode)
		return request.ImageRef, nil
	}

	var articles []struct {
		Image struct {
			ContentURL string `json:"content_url"`
		} `json:"image"`
	}
	if err := json.NewDecoder(response.Body).Decode(&articles); err != nil || len(articles) == 0 {
		r.stats.fallback.Add(1)
		return request.ImageRef, nil
	}
	imageURL := strings.TrimSpace(articles[0].Image.ContentURL)
	parsed, err := url.Parse(imageURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		r.stats.fallback.Add(1)
		return request.ImageRef, nil
	}
	r.stats.resolved.Add(1)
	if imageURL != request.ImageRef {
		r.stats.changed.Add(1)
	}
	return imageURL, nil
}

func (r *enterpriseImageResolver) LogStats() {
	slog.Info("Wikimedia Enterprise image lookup summary",
		"lookups", r.stats.lookups.Load(), "resolved", r.stats.resolved.Load(),
		"changedURLs", r.stats.changed.Load(), "fallback", r.stats.fallback.Load(),
		"rateLimited", r.stats.rateLimited.Load())
}

func enterpriseProject(articleURL string) (string, bool) {
	parsed, err := url.Parse(articleURL)
	if err != nil {
		return "", false
	}
	switch strings.ToLower(parsed.Hostname()) {
	case "en.wikipedia.org":
		return "enwiki", true
	case "fr.wikipedia.org":
		return "frwiki", true
	default:
		return "", false
	}
}
