// Package ioshim contains a wrapper turning a [simpleblob.StorerFrom] into an [io.WriteCloser]
// to be returned by [simpleblob.NewWriter].
// _
// It is made available as an internal package so that our Azure and S3 backends can still implement the [simpleblob.StreamWriter]
// via a [NewWriter] method, not to break things.
// In a future version, we should remove their [NewWriter] methods, and move [WrapStorerFrom]
// into a private function in the top-level simpleblob package along with other definitions here.
package ioshim

import (
	"context"
	"io"
	"io/fs"

	"golang.org/x/sync/errgroup"
)

// A StorerFrom is a storage that allows storing data coming from a reader.
type StorerFrom interface {
	// StoreFrom saves data in the reader to the storage, under the given name.
	StoreFrom(ctx context.Context, name string, r io.Reader) error
}

// storerFromWriter wraps a storage that implements [StorerFrom] to return a [io.Writer].
type storerFromWriter struct {
	st     StorerFrom
	pw     *io.PipeWriter
	g      *errgroup.Group
	closed bool
}

// Write provides p to the wrapped storage.
func (w *storerFromWriter) Write(p []byte) (int, error) {
	if w.closed {
		return 0, fs.ErrClosed
	}
	n, err := w.pw.Write(p)
	if err == io.ErrClosedPipe {
		err = fs.ErrClosed
	} else if err != nil {
		_ = w.pw.CloseWithError(err)
	}
	return n, err
}

// Close makes the wrapped [StorerFrom]
func (w *storerFromWriter) Close() error {
	if w.closed {
		return fs.ErrClosed
	}
	w.closed = true
	_ = w.pw.CloseWithError(nil)
	return w.g.Wait()
}

// WrapStorerFrom turns a storage that implements [StorerFrom] into a [io.WriteCloser].
func WrapStorerFrom(sf StorerFrom, name string) io.WriteCloser {
	var g errgroup.Group
	pr, pw := io.Pipe()
	g.Go(func() error {
		err := sf.StoreFrom(context.Background(), name, pr)
		_ = pr.CloseWithError(err)
		return err
	})
	return &storerFromWriter{st: sf, g: &g, pw: pw}
}
