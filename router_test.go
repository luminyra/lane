package lane

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func testRouter(t testing.TB, routes ...Route) *router {
	var rs []*route
	for _, c := range routes {
		rt := &route{cfg: c}
		for _, h := range c.Match.Headers {
			h.Name = http.CanonicalHeaderKey(h.Name)
			rt.headers = append(rt.headers, h)
		}
		rs = append(rs, rt)
	}
	return newRouter(rs)
}

var routingTable = []Route{
	{Name: "root"},
	{Name: "api", Match: Match{Prefix: "/api/"}},
	{Name: "users", Match: Match{Prefix: "/api/users"}},
	{Name: "user", Match: Match{Path: "/api/users/{id}"}},
	{Name: "me", Match: Match{Path: "/api/users/me"}},
	{Name: "posts", Match: Match{Prefix: "/api/users/{id}/posts"}},
	{Name: "exact", Match: Match{Path: "/api"}},
	{Name: "post", Match: Match{Prefix: "/api/users", Methods: []string{"POST"}}},
	{Name: "canary", Match: Match{Prefix: "/api/users", Headers: []HeaderMatch{{Name: "x-canary"}}}},
	{Name: "beta", Match: Match{Prefix: "/api/users", Headers: []HeaderMatch{{Name: "x-canary", Value: "beta"}, {Name: "x-team", Prefix: "core-"}}}},
	{Name: "internal", Match: Match{Prefix: "/api/users", Headers: []HeaderMatch{{Name: "host", Prefix: "in"}}, Hosts: []string{"internal.test"}}},
	{Name: "greeter", Match: Match{Prefix: "/pkg.Greeter"}},
	{Name: "hello", Match: Match{Path: "/pkg.Greeter/Hello"}},
	{Name: "host", Match: Match{Hosts: []string{"Example.com"}, Prefix: "/api"}},
	{Name: "wild", Match: Match{Hosts: []string{"*.example.com"}}},
	{Name: "deep", Match: Match{Hosts: []string{"*.a.example.com"}}},
	{Name: "maintenance", Priority: 10, Match: Match{Prefix: "/api", Headers: []HeaderMatch{{Name: "x-down"}}}},
}

func TestRouting(t *testing.T) {
	rt := testRouter(t, routingTable...)
	for _, tc := range []struct {
		method, host, path string
		headers            []string
		want               string
	}{
		{path: "/", want: "root"},
		{path: "/apix", want: "root"},
		{path: "/api", want: "exact"},
		{path: "/api/", want: "api"},
		{path: "/api/x", want: "api"},
		{path: "/api/users", want: "users"},
		{path: "/api/users/", want: "users"},
		{path: "/api/users/me", want: "me"},
		{path: "/api/users/42", want: "user"},
		{path: "/api/users/42/", want: "users"},
		{path: "/api/users/42/posts", want: "posts"},
		{path: "/api/users/me/posts/1", want: "posts"},
		{method: "POST", path: "/api/users", want: "post"},
		{path: "/api/users", headers: []string{"X-Canary", "yes"}, want: "canary"},
		{path: "/api/users", headers: []string{"X-Canary", "a", "X-Canary", "beta", "X-Team", "core-1"}, want: "beta"},
		{host: "internal.test", path: "/api/users", want: "internal"},
		{host: "other.test", path: "/api/users", want: "users"},
		{path: "/pkg.Greeter/Hello", want: "hello"},
		{path: "/pkg.Greeter/Bye", want: "greeter"},
		{host: "example.com:8080", path: "/api/users/me", want: "host"},
		{host: "EXAMPLE.com.", path: "/api", want: "host"},
		{host: "example.com", path: "/other", want: "root"},
		{host: "x.example.com", path: "/api/users", want: "wild"},
		{host: "x.a.example.com", path: "/", want: "deep"},
		{host: "[::1]:80", path: "/", want: "root"},
		{host: "x.example.com", path: "/api", headers: []string{"X-Down", "1"}, want: "maintenance"},
	} {
		r := httptest.NewRequest("GET", "http://localhost/", nil)
		if tc.method != "" {
			r.Method = tc.method
		}
		if tc.host != "" {
			r.Host = tc.host
		}
		r.URL.Path = tc.path
		for i := 0; i < len(tc.headers); i += 2 {
			r.Header.Add(tc.headers[i], tc.headers[i+1])
		}
		got := ""
		if m := rt.match(r); m != nil {
			got = m.cfg.Name
		}
		if got != tc.want {
			t.Errorf("%s %s%s %v: route %q, want %q", r.Method, tc.host, tc.path, tc.headers, got, tc.want)
		}
	}
	r := httptest.NewRequest("GET", "/", nil)
	r.URL.Path = "*"
	if rt.match(r) != nil {
		t.Error("matched *")
	}
	none := testRouter(t, Route{Match: Match{Path: "/a"}})
	r.URL.Path = "/b"
	if none.match(r) != nil {
		t.Error("matched /b")
	}
}

func TestMatchDoesNotAllocate(t *testing.T) {
	rt := testRouter(t, routingTable...)
	r := httptest.NewRequest("GET", "http://x.example.com:80/api/users/42/posts/7", nil)
	r.Header.Set("X-Canary", "beta")
	for _, path := range []string{"/api/users/42/posts/7", "/pkg.Greeter/Hello", "/nothing/here"} {
		r.URL.Path = path
		if n := testing.AllocsPerRun(100, func() { rt.match(r); unsafePath(path) }); n != 0 {
			t.Errorf("%s: %v allocations", path, n)
		}
	}
}

func TestUnsafePath(t *testing.T) {
	for path, want := range map[string]bool{
		"/": false, "/a/b/": false, "/.well-known/x": false, "/a/...": false, "/a..b": false, "/..a": false,
		"//a": true, "/a//b": true, "/.": true, "/..": true, "/a/./b": true, "/a/../b": true,
		"/a\\b": false, "/a/..\\b": true, "/a\\..\\b": true, "/a\\.": true, "/a\\\\b": true, "/a/\\b": true,
	} {
		if unsafePath(path) != want {
			t.Errorf("unsafePath(%q) = %v", path, !want)
		}
	}
}
