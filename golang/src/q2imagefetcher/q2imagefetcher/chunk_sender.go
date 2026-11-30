package q2imagefetcher

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"

	"trabajo-final-distribuidos/common/messageprotocol/inner"
	"trabajo-final-distribuidos/common/result"
)

// Abre la imagen completa de la cache y publica todos sus chunks. El archivo se
// conserva hasta que el pedido de entrada sea confirmado.
func (f *Fetcher) publishDownloadedImage(ctx context.Context, clientID, imageID string, request inner.ImageDownloadRequest, image *DownloadedImage) (err error) {
	file, err := os.Open(image.Path)
	if err != nil {
		return errors.Join(fmt.Errorf("%w: opening cached image: %w", errImageLocal, err), removeImageFile(image.Path))
	}

	discard := false
	defer func() { err = errors.Join(err, closeCachedImage(file, image.Path, discard)) }()

	buffer := make([]byte, int(min(int64(f.chunkSize), image.Size)))
	remaining := image.Size
	for seq := uint64(0); remaining > 0; seq++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if seq > math.MaxUint32 {
			return fmt.Errorf("image chunk sequence exceeds uint32")
		}
		data := buffer[:int(min(int64(len(buffer)), remaining))]
		if _, err := io.ReadFull(file, data); err != nil {
			discard = true
			return fmt.Errorf("%w: reading cached image: %w", errImageLocal, err)
		}
		remaining -= int64(len(data))
		chunk := result.Q2ImageChunk{
			ImageID: imageID,
			Seq:     uint32(seq),
			Last:    remaining == 0,
			Bytes:   data,
		}
		if seq == 0 {
			chunk.Name = request.Name
			chunk.Url = request.Url
		}
		message, err := inner.SerializeQ2ImageChunk(clientID, chunk)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := f.publisher.Publish(clientID, *message); err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return fmt.Errorf("publishing chunk %d: %w", seq, err)
		}
	}
	return nil
}

func closeCachedImage(file io.Closer, path string, discard bool) error {
	var cleanupErr error
	if err := file.Close(); err != nil {
		cleanupErr = fmt.Errorf("%w: closing cached image after reading: %w", errImageLocal, err)
	}
	if discard {
		cleanupErr = errors.Join(cleanupErr, removeImageFile(path))
	}
	return cleanupErr
}
