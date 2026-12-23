package azure

import (
	"context"
	"io"
)

// StoreFrom saves a blob into storage, getting data from a reader.
func (b *Backend) StoreFrom(ctx context.Context, name string, r io.Reader) error {
	name = b.prependGlobalPrefix(name)
	info, err := b.doStoreReader(ctx, name, r)
	if err != nil {
		return err
	}
	var etag string
	if info.ETag != nil {
		etag = string(*info.ETag)
	}
	return b.setMarker(ctx, name, etag, false)
}

// NewReader satisfies StreamReader and provides a read streaming interface to
// a blob located on an Azure Storage container.
func (b *Backend) NewReader(ctx context.Context, name string) (io.ReadCloser, error) {
	name = b.prependGlobalPrefix(name)
	r, err := b.doLoadReader(ctx, name)
	if err != nil {
		return nil, err
	}
	return r, nil
}
