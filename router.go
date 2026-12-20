package lane

import (
	"cmp"
	"net/http"
	"slices"
	"strings"
)

// router finds the route of a request. It is immutable once built, and
// matching does not allocate.
//
// Priority levels are tried from the highest. Within one, exact hosts come
// before wildcards (longest first), which come before routes for any host.
// Within a host, paths are compared segment by segment, where a literal beats
// a parameter, which beats the end of a pattern; at the same end an exact
// path beats a prefix. Among routes with the same pattern, one that names
// methods comes first, then one with more header matchers, then the one listed
// first. A host or path that matches nothing falls back to the next.
type router struct {
	levels []*level
}

type level struct {
	priority  int
	exact     map[string]*node
	wildcards []wildcard
	anyHost   *node
}

type wildcard struct {
	suffix string // ".example.com"
	root   *node
}

// node is a path segment in a tree of patterns.
type node struct {
	literal map[string]*node
	param   *node
	exact   []*route // patterns that end here and must end the path
	prefix  []*route // patterns that end here and may have more below
}

func newRouter(routes []*route) *router {
	// Inserting in order of precedence leaves every slice sorted.
	sorted := slices.Clone(routes)
	slices.SortStableFunc(sorted, func(a, b *route) int {
		am, bm := a.cfg.Match, b.cfg.Match
		return cmp.Or(
			cmp.Compare(min(len(bm.Methods), 1), min(len(am.Methods), 1)),
			cmp.Compare(len(bm.Headers), len(am.Headers)))
	})
	rt := &router{}
	levels := map[int]*level{}
	for _, r := range sorted {
		l := levels[r.cfg.Priority]
		if l == nil {
			l = &level{priority: r.cfg.Priority, exact: map[string]*node{}}
			levels[r.cfg.Priority] = l
			rt.levels = append(rt.levels, l)
		}
		hosts := r.cfg.Match.Hosts
		if len(hosts) == 0 {
			if l.anyHost == nil {
				l.anyHost = &node{}
			}
			l.anyHost.insert(r)
			continue
		}
		for _, h := range hosts {
			h = strings.TrimSuffix(strings.ToLower(h), ".")
			if suffix, ok := strings.CutPrefix(h, "*"); ok {
				i := slices.IndexFunc(l.wildcards, func(w wildcard) bool { return w.suffix == suffix })
				if i < 0 {
					i = len(l.wildcards)
					l.wildcards = append(l.wildcards, wildcard{suffix, &node{}})
				}
				l.wildcards[i].root.insert(r)
				continue
			}
			if l.exact[h] == nil {
				l.exact[h] = &node{}
			}
			l.exact[h].insert(r)
		}
	}
	slices.SortFunc(rt.levels, func(a, b *level) int { return cmp.Compare(b.priority, a.priority) })
	for _, l := range rt.levels {
		slices.SortStableFunc(l.wildcards, func(a, b wildcard) int { return cmp.Compare(len(b.suffix), len(a.suffix)) })
	}
	return rt
}

// pattern returns a route's path pattern and whether it matches a prefix.
func (r *Route) pattern() (string, bool) {
	if r.Match.Path != "" {
		return r.Match.Path, false
	}
	return strings.TrimRight(r.Match.Prefix, "/"), true
}

func isParam(seg string) bool { return len(seg) > 1 && seg[0] == '{' }

func (n *node) insert(r *route) {
	pattern, prefix := r.cfg.pattern()
	if pattern != "" {
		for seg := range strings.SplitSeq(pattern[1:], "/") {
			if isParam(seg) {
				if n.param == nil {
					n.param = &node{}
				}
				n = n.param
				continue
			}
			next := n.literal[seg]
			if next == nil {
				if n.literal == nil {
					n.literal = map[string]*node{}
				}
				next = &node{}
				n.literal[seg] = next
			}
			n = next
		}
	}
	if prefix {
		n.prefix = append(n.prefix, r)
	} else {
		n.exact = append(n.exact, r)
	}
}

// match finds the route below n for the rest of a path, which is empty or
// starts with a slash.
func (n *node) match(rest string, r *http.Request) *route {
	if rest == "" {
		if found := first(n.exact, r); found != nil {
			return found
		}
		return first(n.prefix, r)
	}
	seg, tail := rest[1:], ""
	if i := strings.IndexByte(seg, '/'); i >= 0 {
		seg, tail = seg[:i], seg[i:]
	}
	if next := n.literal[seg]; next != nil {
		if found := next.match(tail, r); found != nil {
			return found
		}
	}
	if n.param != nil && seg != "" {
		if found := n.param.match(tail, r); found != nil {
			return found
		}
	}
	return first(n.prefix, r)
}

// first returns the first route whose methods and headers accept r.
func first(routes []*route, r *http.Request) *route {
	for _, rt := range routes {
		if rt.accepts(r) {
			return rt
		}
	}
	return nil
}

func (rt *route) accepts(r *http.Request) bool {
	if len(rt.cfg.Match.Methods) > 0 && !slices.Contains(rt.cfg.Match.Methods, r.Method) {
		return false
	}
	for i := range rt.headers {
		if !rt.headers[i].matches(r) {
			return false
		}
	}
	return true
}

// matches reports whether any value of the header, whose name is canonical,
// satisfies h.
func (h *HeaderMatch) matches(r *http.Request) bool {
	if h.Name == "Host" {
		return h.value(r.Host)
	}
	return slices.ContainsFunc(r.Header[h.Name], h.value)
}

func (h *HeaderMatch) value(v string) bool {
	switch {
	case h.Value != "":
		return v == h.Value
	case h.Prefix != "":
		return strings.HasPrefix(v, h.Prefix)
	}
	return true
}

// match returns the route of r, or nil.
func (rt *router) match(r *http.Request) *route {
	path := r.URL.Path
	if path == "" || path[0] != '/' {
		return nil
	}
	host := hostname(r.Host)
	for _, l := range rt.levels {
		if n := l.exact[host]; n != nil {
			if found := n.match(path, r); found != nil {
				return found
			}
		}
		for _, w := range l.wildcards {
			if len(host) > len(w.suffix) && strings.HasSuffix(host, w.suffix) {
				if found := w.root.match(path, r); found != nil {
					return found
				}
			}
		}
		if l.anyHost != nil {
			if found := l.anyHost.match(path, r); found != nil {
				return found
			}
		}
	}
	return nil
}

// hostname returns the host of a Host header in lower case, without port or
// trailing dot. It allocates only for a host with upper-case letters.
func hostname(host string) string {
	if before, after, ok := strings.CutLast(host, ":"); ok && !strings.Contains(after, "]") {
		host = before
	}
	host = strings.TrimSuffix(host, ".")
	return strings.ToLower(host)
}

// unsafePath reports whether a decoded path has dot segments or empty interior
// segments, which an upstream might resolve to a path that another route,
// with other middleware, should have matched. A backslash counts as a
// separator too, since some upstreams treat it as one.
func unsafePath(p string) bool {
	for i := 0; i < len(p); i++ {
		if !isSep(p[i]) || i+1 == len(p) {
			continue
		}
		switch c := p[i+1]; {
		case isSep(c):
			return true
		case c == '.':
			j := i + 2
			if j < len(p) && p[j] == '.' {
				j++
			}
			if j == len(p) || isSep(p[j]) {
				return true
			}
		}
	}
	return false
}

func isSep(c byte) bool { return c == '/' || c == '\\' }
