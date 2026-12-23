package s3

import (
	"context"
	"io"

	"github.com/minio/minio-go/v7"
)

// StoreFrom saves a blob into storage, getting data from a reader.
func (b *Backend) StoreFrom(ctx context.Context, name string, r io.Reader) error {
	ctx, _ = b.clientTimeoutContext(ctx)
	name = b.prependGlobalPrefix(name)
	info, err := b.doStoreReader(ctx, name, r, -1)
	if err != nil {
		return err
	}
	ctx, _ = b.clientTimeoutContext(ctx)
	return b.setMarker(ctx, name, info.ETag, false)
}

// NewReader satisfies StreamReader and provides a read streaming interface to
// a blob located on an S3 server.
func (b *Backend) NewReader(ctx context.Context, name string) (io.ReadCloser, error) {
	ctx, cancel := b.clientTimeoutContext(ctx)
	name = b.prependGlobalPrefix(name)
	r, err := b.doLoadReader(ctx, name)
	if err != nil {
		return nil, err
	}
	return &readWrapper{r, ctx, cancel}, nil
}

// A readWrapper implements io.ReadCloser and allows keeping the context around.
type readWrapper struct {
	obj    *minio.Object
	ctx    context.Context
	cancel context.CancelFunc
}

func (r *readWrapper) Read(b []byte) (n int, err error) {
	n, err = r.obj.Read(b)
	if err == context.DeadlineExceeded {
		return n, context.Cause(r.ctx)
	}
	return n, err
}

func (r *readWrapper) Close() (err error) {
	err = r.obj.Close()
	if err == nil {
		err = context.Cause(r.ctx)
	}
	r.cancel()
	return err
}
