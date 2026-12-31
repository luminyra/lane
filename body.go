package lane

import (
	"errors"
	"io"
	"net/http"
	"sync"
)

var errAbandoned = errors.New("lane: attempt abandoned")

// maxChunk bounds one recorded read of the client's body.
const maxChunk = 16 << 10

// requestBody is the client's body, read by one upstream attempt at a time.
// While recording it keeps what has been read, so that a later attempt can
// send it again, without reading ahead of what the upstream takes: a stream
// is never held back.
//
// An HTTP/2 transport waits for its read of the body to return before it
// reports that the upstream reset the stream, or closes a response, so a read
// must be possible to abandon while the client is quiet. While recording, or
// when async, the client is read on a goroutine of its own; otherwise closing
// an attempt closes the client's stream, which HTTP/2 allows.
type requestBody struct {
	mu            sync.Mutex
	cond          sync.Cond
	src           io.ReadCloser
	touch         func() // called when bytes move
	client        *clientWait
	limit         int
	record        bool // keeping bytes for another attempt
	interruptible bool // closing src ends a blocked read
	async         bool // reads must be abandonable and src is not
	started       bool // bytes have been asked of src
	reading       bool // a read of src is running
	closed        bool
	gen           int // the current attempt
	buf           []byte
	err           error       // the first error of src
	trailer       http.Header // of the client's request; complete once src has ended
}

// bodyAttempt is the body of one upstream request.
type bodyAttempt struct {
	b      *requestBody
	gen    int
	off    int // position in b.buf
	closed bool
	// trailer holds the names of the trailers to send, and gets their values
	// before Read reports the end.
	trailer http.Header
}

func newRequestBody(src io.ReadCloser, limit int, touch func()) *requestBody {
	b := &requestBody{src: src, limit: limit, record: limit > 0, touch: touch}
	b.cond.L = &b.mu
	return b
}

// attempt returns the body for a new attempt, abandoning any earlier one.
func (b *requestBody) attempt(trailer http.Header) *bodyAttempt {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.gen++
	b.cond.Broadcast()
	return &bodyAttempt{b: b, gen: b.gen, trailer: trailer}
}

// replayable reports whether another attempt would send the whole body.
func (b *requestBody) replayable() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return !b.closed && (!b.started || b.record) && (b.err == nil || b.err == io.EOF)
}

// commit stops recording: no further attempt will be made.
func (b *requestBody) commit() {
	b.mu.Lock()
	b.record = false
	b.mu.Unlock()
}

// sourceError returns the error of reading the client's body, if any.
func (b *requestBody) sourceError() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err == io.EOF {
		return nil
	}
	return b.err
}

// drained reports whether the client's body has been read to its end.
func (b *requestBody) drained() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.err == io.EOF
}

// finish ends the body when the handler returns: no attempt reads the client
// after that.
func (b *requestBody) finish() {
	b.mu.Lock()
	b.closed = true
	b.cond.Broadcast()
	b.mu.Unlock()
	_ = b.src.Close() // waits for a running read, or ends it
}

// Close is called by the transport when it will read no more. It leaves the
// client's body to another attempt, unless a read is blocked that nothing
// else would end.
func (a *bodyAttempt) Close() error {
	b := a.b
	b.mu.Lock()
	a.closed = true
	interrupt := a.gen == b.gen && b.reading && !b.record && b.interruptible && !b.closed
	if interrupt {
		b.closed = true
	}
	b.cond.Broadcast()
	b.mu.Unlock()
	if interrupt {
		return b.src.Close()
	}
	return nil
}

func (a *bodyAttempt) Read(p []byte) (int, error) {
	b := a.b
	b.mu.Lock()
	defer b.mu.Unlock()
	n, err := a.read(p)
	if err == io.EOF {
		fillTrailer(a.trailer, b.trailer)
	}
	return n, err
}

// read is Read with b.mu held.
func (a *bodyAttempt) read(p []byte) (int, error) {
	b := a.b
	for {
		switch {
		case b.closed || a.closed || a.gen != b.gen:
			return 0, errAbandoned
		case a.off < len(b.buf):
			n := copy(p, b.buf[a.off:])
			a.off += n
			if !b.record && a.off == len(b.buf) {
				b.buf, a.off = nil, 0
			}
			return n, nil
		case b.err != nil:
			return 0, b.err
		case !b.reading && !b.record && !b.async:
			return b.direct(p)
		case !b.reading && len(p) > 0:
			b.reading, b.started = true, true
			go b.pump(min(len(p), maxChunk))
		}
		b.cond.Wait()
	}
}

// direct reads the client into p. It is called and returns with b.mu held.
func (b *requestBody) direct(p []byte) (int, error) {
	b.reading, b.started = true, true
	b.mu.Unlock()
	b.client.begin()
	n, err := b.src.Read(p)
	b.client.end()
	b.mu.Lock()
	b.done(n, err)
	return n, err
}

// pump reads the client once into the buffer.
func (b *requestBody) pump(size int) {
	chunk := make([]byte, size)
	b.client.begin()
	n, err := b.src.Read(chunk)
	b.client.end()
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf = append(b.buf, chunk[:n]...)
	if len(b.buf) > b.limit {
		b.record = false
	}
	b.done(n, err)
}

// done records the end of a read of src. b.mu must be held.
func (b *requestBody) done(n int, err error) {
	b.reading = false
	if err != nil && !b.closed {
		b.err = err
	}
	if n > 0 && b.touch != nil && !b.closed {
		b.touch()
	}
	b.cond.Broadcast()
}
