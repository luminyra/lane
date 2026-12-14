package lane

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"strings"
)

// tunnel switches protocols, such as to WebSocket, and copies bytes both ways
// until either side ends, a time limit passes or the proxy closes.
func (x *exchange) tunnel(a attemptResult) {
	res := a.res
	back, ok := res.Body.(io.ReadWriteCloser)
	if !ok || x.upgrade == "" || !strings.EqualFold(x.upgrade, res.Header.Get("Upgrade")) {
		x.fail(errProtocol)
		return
	}
	x.rt.respOp.apply(res.Header)
	// The server cancels the request's context as soon as reading the client
	// ends, which in a tunnel is only one direction closing.
	x.unbind()
	conn, brw, err := x.rc.Hijack()
	if err != nil {
		x.p.logger.LogAttrs(x.r.Context(), slog.LevelError, "lane: cannot upgrade the client connection",
			slog.String("route", x.rt.cfg.Name), slog.Any("error", err))
		x.fail(errUpgrade)
		return
	}
	closeBoth := func() {
		_ = conn.Close()
		_ = back.Close()
	}
	defer closeBoth()
	defer context.AfterFunc(x.ctx, closeBoth)()
	defer context.AfterFunc(x.p.ctx, closeBoth)()

	h := x.w.Header()
	addHeaders(h, res.Header)
	res.Header, res.Body = h, nil // Write then sends only the header
	if x.obs != nil {
		x.obs.result.Status = http.StatusSwitchingProtocols
	}
	if err := res.Write(brw); err != nil {
		return
	}
	if err := brw.Flush(); err != nil {
		return
	}

	done := make(chan error, 2)
	pipe := func(dst io.Writer, src io.Reader) {
		if x.idle != nil {
			src = touchReader{src, x}
		}
		_, err := x.p.buffers.Copy(dst, src)
		if err == nil {
			// Pass the end of one direction on and let the other finish.
			if half, ok := dst.(interface{ CloseWrite() error }); ok {
				err = half.CloseWrite()
			} else {
				err = io.EOF
			}
		}
		done <- err
	}
	go pipe(back, brw.Reader)
	go pipe(conn, back)
	if <-done != nil {
		closeBoth()
	}
	<-done
}

type touchReader struct {
	r io.Reader
	x *exchange
}

func (t touchReader) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	if n > 0 {
		t.x.touch()
	}
	return n, err
}
