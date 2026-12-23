package simpleblob

import (
	"bytes"
	"context"
	"io"
	"io/fs"

	"golang.org/x/sync/errgroup"
)

// A StreamReader is an Interface providing an optimized way to create an io.ReadCloser.
type StreamReader interface {
	Interface
	// NewReader returns an io.ReadCloser, allowing stream reading
	// of named blob from the underlying backend.
	NewReader(ctx context.Context, name string) (io.ReadCloser, error)
}

// A StreamWriter is an Interface providing an optimized way to create an io.WriteCloser.
type StreamWriter interface {
	Interface
	// NewWriter returns an io.WriteCloser, allowing stream writing
	// to named blob in the underlying backend.
	NewWriter(ctx context.Context, name string) (io.WriteCloser, error)
}

// A StorerFrom is a storage that allows storing data coming from a reader.
type StorerFrom interface {
	Interface
	// StoreFrom saves data in the reader to the storage, under the given name.
	StoreFrom(ctx context.Context, name string, r io.Reader) error
}

// NewReader allows reading a named blob from st.
// It returns an optimized io.ReadCloser if available, else a basic buffered implementation.
func NewReader(ctx context.Context, st Interface, name string) (io.ReadCloser, error) {
	if sst, ok := st.(StreamReader); ok {
		return sst.NewReader(ctx, name)
	}
	b, err := st.Load(ctx, name)
	if err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

// A fallbackWriter wraps a backend to satisfy io.WriteCloser.
// The bytes written to it are buffered, then sent to backend when closed.
type fallbackWriter struct {
	st     Interface
	ctx    context.Context
	name   string
	closed bool
	buf    bytes.Buffer
}

// ErrClosed implies that the Close function has already been called.
var ErrClosed = fs.ErrClosed

// Write appends p to the data ready to be stored.
//
// Content will only be sent to backend when w.Close is called.
func (w *fallbackWriter) Write(p []byte) (int, error) {
	if w.closed {
		return 0, ErrClosed
	}
	return w.buf.Write(p)
}

// Close signifies operations on writer are over.
// The file is sent to backend when called.
func (w *fallbackWriter) Close() error {
	if w.closed {
		return ErrClosed
	}
	w.closed = true
	return w.st.Store(w.ctx, w.name, w.buf.Bytes())
}

// NewWriter allows writing a named blob to st.
// It returns an optimized io.WriteCloser if available, else a basic buffered implementation.
func NewWriter(ctx context.Context, st Interface, name string) (io.WriteCloser, error) {
	if sst, ok := st.(StreamWriter); ok {
		return sst.NewWriter(ctx, name)
	}
	if sst, ok := st.(StorerFrom); ok {
		return wrapStorerFrom(sst, name), nil
	}
	return &fallbackWriter{
		st:   st,
		ctx:  ctx,
		name: name,
	}, nil
}

// StoreFrom saves data in r into st, under the given name.
func StoreFrom(ctx context.Context, st Interface, name string, r io.Reader) error {
	if st, ok := st.(StorerFrom); ok {
		return st.StoreFrom(ctx, name, r)
	}
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	return st.Store(ctx, name, b)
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
		return 0, ErrClosed
	}
	n, err := w.pw.Write(p)
	if err == io.ErrClosedPipe {
		err = ErrClosed
	} else if err != nil {
		_ = w.pw.CloseWithError(err)
	}
	return n, err
}

// Close makes the wrapped [StorerFrom]
func (w *storerFromWriter) Close() error {
	if w.closed {
		return ErrClosed
	}
	w.closed = true
	_ = w.pw.CloseWithError(nil)
	return w.g.Wait()
}

// wrapStorerFrom turns a storage that implements [StorerFrom] into a [io.WriteCloser].
func wrapStorerFrom(sf StorerFrom, name string) io.WriteCloser {
	var g errgroup.Group
	pr, pw := io.Pipe()
	g.Go(func() error {
		err := sf.StoreFrom(context.Background(), name, pr)
		_ = pr.CloseWithError(err)
		return err
	})
	return &storerFromWriter{st: sf, g: &g, pw: pw}
}
