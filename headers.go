package lane

import (
	"net/http"
	"net/netip"
	"net/textproto"
	"net/url"
	"slices"
	"strings"
)

// isHopByHop reports whether a header, in canonical form, is meant for one
// connection only.
func isHopByHop(name string) bool {
	switch name {
	case "Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization",
		"Te", "Trailer", "Transfer-Encoding", "Upgrade", "Http2-Settings":
		return true
	}
	return false
}

// hasToken reports whether a comma-separated header holds token.
func hasToken(values []string, token string) bool {
	for _, v := range values {
		for part := range strings.SplitSeq(v, ",") {
			if strings.EqualFold(textproto.TrimString(part), token) {
				return true
			}
		}
	}
	return false
}

// removeHopByHop deletes the hop-by-hop headers of h, including those its
// Connection header names.
func removeHopByHop(h http.Header) {
	for _, f := range h["Connection"] {
		for name := range strings.SplitSeq(f, ",") {
			if name = textproto.TrimString(name); name != "" {
				h.Del(name)
			}
		}
	}
	for name := range h {
		if isHopByHop(name) {
			delete(h, name)
		}
	}
}

// usable reports whether the transports take the method, the host and the
// announced trailers of r. The server passes some on that they refuse, as an
// HTTP/2 client may send them, and their errors look like the upstream's.
func usable(r *http.Request) bool {
	for name := range r.Trailer {
		if !isToken(name) {
			return false
		}
	}
	return (r.Method == "" || isToken(r.Method)) && !strings.ContainsFunc(r.Host, func(c rune) bool {
		return !alphanumeric(c) && !strings.ContainsRune("!$%&'()*+,-.:;=[]_~", c)
	})
}

func alphanumeric(c rune) bool {
	return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9'
}

// notTrailer reports whether a canonical name must not be sent as a trailer:
// it frames, routes or authenticates a message, for which HTTP/2 servers
// reset the stream, or only a proxy may assert it.
func notTrailer(name string) bool {
	switch name {
	case "Authorization", "Cache-Control", "Content-Encoding", "Content-Length", "Content-Range", "Content-Type",
		"Cookie", "Expect", "Host", "Max-Forwards", "Pragma", "Range", "Realm", "Www-Authenticate":
		return true
	}
	return strings.HasPrefix(name, "If-") || isHopByHop(name) || spoofable(dashed(name))
}

// outboundTrailer returns the trailers to announce upstream, without values:
// what the client announced and may send. It is nil without any.
func (op *headerOp) outboundTrailer(in http.Header) http.Header {
	var out http.Header
	for name := range in {
		if notTrailer(name) || op.owns(dashed(name)) {
			continue
		}
		if out == nil {
			out = make(http.Header, len(in))
		}
		out[name] = nil
	}
	return out
}

// fillTrailer gives the announced trailers in out the values that came.
func fillTrailer(out, in http.Header) {
	for name := range out {
		out[name] = in[name]
	}
}

// oversized reports whether a request for u with h may have more headers than
// a server accepts. One that has not told its limit yet breaks the connection
// off for it.
func oversized(u *url.URL, h http.Header) bool {
	const perField = 32 // what HTTP/2 adds
	count, size := 0, len(u.Path)+len(u.RawQuery)
	for name, values := range h {
		for _, v := range values {
			count++
			size += len(name) + len(v) + perField
		}
	}
	return count > 100 || size > 8<<10
}

// headerOp is a compiled HeaderRules.
type headerOp struct {
	remove   []string
	set, add []headerValue
}

type headerValue struct {
	name   string
	values []string // capped, so that appending to it copies
}

func compileHeaders(h HeaderRules) *headerOp {
	if len(h.Set)+len(h.Add)+len(h.Remove) == 0 {
		return nil
	}
	op := &headerOp{}
	for _, name := range h.Remove {
		op.remove = append(op.remove, http.CanonicalHeaderKey(name))
	}
	for _, m := range []struct {
		from map[string]string
		to   *[]headerValue
	}{{h.Set, &op.set}, {h.Add, &op.add}} {
		for name, value := range m.from {
			*m.to = append(*m.to, headerValue{http.CanonicalHeaderKey(name), []string{value}})
		}
		slices.SortFunc(*m.to, func(a, b headerValue) int { return strings.Compare(a.name, b.name) })
	}
	return op
}

// dashed returns the canonical name that a header has for a server that takes
// '_' for '-', as those that hand headers on as environment variables do.
func dashed(name string) string {
	if strings.IndexByte(name, '_') < 0 {
		return name
	}
	return http.CanonicalHeaderKey(strings.ReplaceAll(name, "_", "-"))
}

// owns reports whether op removes or sets the header of that canonical name.
func (op *headerOp) owns(name string) bool {
	return op != nil && (slices.Contains(op.remove, name) ||
		slices.ContainsFunc(op.set, func(v headerValue) bool { return v.name == name }))
}

// disguised deletes the headers of a request that such a server could not tell
// from those that op removes or sets.
func (op *headerOp) disguised(h http.Header) {
	if op == nil {
		return
	}
	for name := range h {
		if d := dashed(name); d != name && op.owns(d) {
			delete(h, name)
		}
	}
}

func (op *headerOp) apply(h http.Header) {
	if op == nil {
		return
	}
	for _, name := range op.remove {
		delete(h, name)
	}
	for _, v := range op.set {
		h[v.name] = v.values
	}
	for _, v := range op.add {
		h[v.name] = append(slices.Clip(h[v.name]), v.values...)
	}
}

// trusted reports whether addr, an ip:port, is in one of the prefixes.
func trusted(prefixes []netip.Prefix, ip string) bool {
	if len(prefixes) == 0 {
		return false
	}
	a, err := netip.ParseAddr(ip)
	if err != nil {
		return false
	}
	a = a.Unmap()
	return slices.ContainsFunc(prefixes, func(p netip.Prefix) bool { return p.Contains(a) })
}

// remoteIP returns the host of an address, without allocating.
func remoteIP(addr string) string {
	host, _, ok := strings.CutLast(addr, ":")
	if !ok {
		return addr
	}
	return strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
}

// clientIP returns the client's address: the peer's, or behind trusted
// proxies the rightmost X-Forwarded-For address that is not one of them.
func clientIP(r *http.Request, prefixes []netip.Prefix) string {
	ip := remoteIP(r.RemoteAddr)
	if !trusted(prefixes, ip) {
		return ip
	}
	values := r.Header["X-Forwarded-For"]
	for _, rest := range slices.Backward(values) {
		for rest != "" {
			before, hop, ok := strings.CutLast(rest, ",")
			if !ok {
				before, hop = "", rest
			}
			hop = strings.TrimSpace(hop)
			rest = before
			if _, err := netip.ParseAddr(hop); err != nil {
				return ip
			}
			if ip = hop; !trusted(prefixes, ip) {
				return ip
			}
		}
	}
	return ip
}

// cookieValue returns the value of the named cookie without allocating.
func cookieValue(h http.Header, name string) (string, bool) {
	for _, line := range h["Cookie"] {
		for line != "" {
			var part string
			part, line, _ = strings.Cut(line, ";")
			k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
			if ok && k == name {
				return v, true
			}
		}
	}
	return "", false
}

var noUserAgent = []string{""}

// spoofable reports whether the canonical header name claims something about
// the client that only a trusted proxy may assert.
func spoofable(name string) bool {
	switch name {
	case "Forwarded", "X-Real-Ip", "True-Client-Ip", "Cf-Connecting-Ip":
		return true
	}
	return strings.HasPrefix(name, "X-Forwarded-")
}

// outboundHeader returns the header sent upstream: the client's without
// hop-by-hop headers, with the forwarding headers set.
func (p *Proxy) outboundHeader(r *http.Request, upgrade string) http.Header {
	in := r.Header
	out := make(http.Header, len(in)+4)
	connection := in["Connection"]
	for name, values := range in {
		if isHopByHop(name) || connection != nil && hasToken(connection, name) {
			continue
		}
		out[name] = values
	}
	// gRPC requires Te: trailers end to end.
	if hasToken(in["Te"], "trailers") {
		out["Te"] = []string{"trailers"}
	}
	if upgrade != "" {
		out["Connection"] = []string{"Upgrade"}
		out["Upgrade"] = []string{upgrade}
	}
	if _, ok := out["User-Agent"]; !ok {
		out["User-Agent"] = noUserAgent // keeps Go's own from being sent
	}

	ip := remoteIP(r.RemoteAddr)
	believe := trusted(p.opts.TrustedProxies, ip)
	if !believe {
		for name := range out {
			if spoofable(dashed(name)) {
				delete(out, name)
			}
		}
	}
	forwarded := ip
	if prior := out["X-Forwarded-For"]; len(prior) > 0 {
		forwarded = strings.Join(prior, ", ") + ", " + ip
	}
	// One backing array for the three values.
	values := []string{forwarded, r.Host, "http"}
	if r.TLS != nil {
		values[2] = "https"
	}
	if ip != "" && ip != "@" {
		out["X-Forwarded-For"] = values[0:1:1]
	}
	if len(out["X-Forwarded-Host"]) == 0 {
		out["X-Forwarded-Host"] = values[1:2:2]
	}
	if len(out["X-Forwarded-Proto"]) == 0 {
		out["X-Forwarded-Proto"] = values[2:3:3]
	}
	return out
}
