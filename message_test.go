package lane

import (
	"net/http"
	"testing"
)

func TestErrorMessage(t *testing.T) {
	p := newProxy(t, Options{ErrorMessage: func(r *http.Request, reason, message string) string {
		if r.Header.Get("Accept-Language") != "de" {
			return message
		}
		if message != ErrorMessages()[reason] {
			t.Errorf("%s: %q", reason, message)
		}
		return "nicht gefunden: " + reason
	}}, Config{})
	s := front(t, p)
	res, body := get(t, s.URL+"/x", "Accept-Language", "de")
	if res.StatusCode != http.StatusNotFound {
		t.Fatal(res.StatusCode, body)
	}
	contains(t, body, `"detail":"nicht gefunden: NO_ROUTE"`)
	_, body = get(t, s.URL+"/x")
	contains(t, body, `"detail":"no route matches the request"`)

	req := grpcRequest(t, s.URL+"/a.B/C", nil)
	req.Header.Set("Accept-Language", "de")
	res, _ = do(t, client(t, H2C), req)
	if got := res.Header.Get("Grpc-Message"); got != "nicht gefunden: NO_ROUTE" || res.Header.Get("Grpc-Status") != "12" {
		t.Fatal(got, res.Header)
	}
	if len(ErrorMessages()) != 16 {
		t.Fatal(ErrorMessages())
	}
}
