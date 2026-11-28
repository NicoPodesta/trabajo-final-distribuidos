package q2filter

import (
	"fmt"
	"hash/fnv"
	"log/slog"

	"trabajo-final-distribuidos/common/messageprotocol/inner"
)

func imageDownloadShard(clientID, requestID string, amount int) int {
	hasher := fnv.New32a()
	_, _ = hasher.Write([]byte(clientID))
	_, _ = hasher.Write([]byte{0})
	_, _ = hasher.Write([]byte(requestID))
	return int(hasher.Sum32() % uint32(amount))
}

func (filter *Filter) publishImageDownload(clientID, requestID string, article inner.Q2ArticleItem) error {
	msg, err := inner.SerializeImageDownload(clientID, inner.ImageDownloadRequest{
		RequestID: requestID,
		Name:      article.Name,
		Url:       article.Url,
		ImageRef:  article.Image,
	})
	if err != nil {
		return err
	}
	fetcherID := imageDownloadShard(clientID, requestID, len(filter.downloadsQueues))
	if err := filter.downloadsQueues[fetcherID].Send(*msg); err != nil {
		return fmt.Errorf("publishing image download for client %q, article %q: %w", clientID, article.Url, err)
	}
	slog.Debug("Published image download request", "clientID", clientID, "requestID", requestID, "url", article.Url, "fetcherID", fetcherID)
	return nil
}

func (filter *Filter) publishManifest(clientID string, batchID uint64, requestIDs []string) error {
	msg, err := inner.SerializeQ2Manifest(clientID, batchID, requestIDs)
	if err != nil {
		return err
	}
	if err := filter.manifestPublisher.Publish(clientID, *msg); err != nil {
		return fmt.Errorf("publishing Q2 manifest for client %q, batch %d: %w", clientID, batchID, err)
	}
	slog.Debug("Published Q2 batch manifest", "clientID", clientID, "batchID", batchID, "requestIDs", len(requestIDs))
	return nil
}

func (filter *Filter) publishEOF(clientID string) error {
	filter.mu.Lock()
	defer filter.mu.Unlock()
	msg, err := inner.SerializeImageDownloadsProducerEOF(clientID, filter.id)
	if err != nil {
		return err
	}
	for fetcherID, queue := range filter.downloadsQueues {
		if err := queue.Send(*msg); err != nil {
			return fmt.Errorf("publishing image downloads EOF for client %q, fetcher %d: %w", clientID, fetcherID, err)
		}
	}
	slog.Info("Published end of image download requests", "clientID", clientID, "filterID", filter.id)
	return nil
}
