package token

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"
)

var uuid4RE = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func TestGigaChatFetchRequestShape(t *testing.T) {
	var uids []string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("method = %s", r.Method)
		}
		if got := r.Header.Get("Authorization"); got != "Basic AUTHKEY" {
			t.Errorf("Authorization = %q", got)
		}
		uid := r.Header.Get("RqUID")
		if !uuid4RE.MatchString(uid) {
			t.Errorf("RqUID = %q", uid)
		}
		uids = append(uids, uid)
		if got := r.Header.Get("Content-Type"); got != "application/x-www-form-urlencoded" {
			t.Errorf("Content-Type = %q", got)
		}
		if got := r.Header.Get("Accept"); got != "application/json" {
			t.Errorf("Accept = %q", got)
		}
		if err := r.ParseForm(); err != nil {
			t.Error(err)
		}
		if got := r.PostForm.Get("scope"); got != "GIGACHAT_API_PERS" {
			t.Errorf("scope = %q", got)
		}
		_, _ = w.Write([]byte(`{"access_token":"tok-1","expires_at":1893456000000}`))
	}))
	defer srv.Close()
	g := &GigaChat{URL: srv.URL, AuthKey: "AUTHKEY", Scope: "GIGACHAT_API_PERS", Client: srv.Client()}
	for i := 0; i < 2; i++ {
		tok, err := g.Fetch(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if tok.Value != "tok-1" || !tok.ExpiresAt.Equal(time.UnixMilli(1893456000000)) {
			t.Fatalf("token = %+v", tok)
		}
	}
	if len(uids) != 2 || uids[0] == uids[1] {
		t.Fatalf("RqUIDs = %v", uids)
	}
}

func TestGigaChatFetchNon2xxCarriesOnlyStatusAndCode(t *testing.T) {
	status := http.StatusBadRequest
	body := `{"code":6,"message":"echo Basic AUTHKEY ` + strings.Repeat("LONGMSG", 100) + `"}`
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()
	g := &GigaChat{URL: srv.URL, AuthKey: "AUTHKEY", Scope: "S", Client: srv.Client()}

	_, err := g.Fetch(context.Background())
	var fe *FetchError
	if !errors.As(err, &fe) || fe.Status != 400 || fe.Code != 6 || !IsRejected(err) {
		t.Fatalf("err = %v", err)
	}
	for _, bad := range []string{"AUTHKEY", "Basic", "LONGMSG", "echo"} {
		if strings.Contains(err.Error(), bad) {
			t.Fatalf("body text %q leaked: %v", bad, err)
		}
	}
	if err.Error() != "token endpoint: status 400 (code 6)" {
		t.Fatalf("err = %q", err)
	}

	status, body = http.StatusServiceUnavailable, "<html>upstream SECRETTEXT</html>"
	_, err = g.Fetch(context.Background())
	if err == nil || IsRejected(err) || err.Error() != "token endpoint: status 503" {
		t.Fatalf("503: err = %v", err)
	}
}

func TestGigaChatFetchTruncatedErrorBodyKeepsStatus(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"co`))
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			conn.Close()
		}
	}))
	defer srv.Close()
	g := &GigaChat{URL: srv.URL, AuthKey: "AUTHKEY", Scope: "S", Client: srv.Client()}
	_, err := g.Fetch(context.Background())
	var fe *FetchError
	if !errors.As(err, &fe) || fe.Status != 401 || fe.Err == nil || !IsRejected(err) {
		t.Fatalf("err = %v", err)
	}
}

func TestGigaChatFetchTruncated2xxBodyIsNotRejection(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"acc`))
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			conn.Close()
		}
	}))
	defer srv.Close()
	g := &GigaChat{URL: srv.URL, AuthKey: "AUTHKEY", Scope: "S", Client: srv.Client()}
	_, err := g.Fetch(context.Background())
	var fe *FetchError
	if !errors.As(err, &fe) || fe.Status != 0 || IsRejected(err) {
		t.Fatalf("err = %v", err)
	}
}

func TestGigaChatFetchTransportErrorIsFetchErrorStatusZero(t *testing.T) {
	srv := httptest.NewTLSServer(http.NotFoundHandler())
	g := &GigaChat{URL: srv.URL, AuthKey: "AUTHKEY", Scope: "S", Client: srv.Client()}
	srv.Close()
	_, err := g.Fetch(context.Background())
	var fe *FetchError
	if !errors.As(err, &fe) || fe.Status != 0 || IsRejected(err) {
		t.Fatalf("err = %v", err)
	}
	if strings.Contains(err.Error(), "AUTHKEY") {
		t.Fatalf("secret leaked: %v", err)
	}
}

func TestGigaChatFetchMalformedBody(t *testing.T) {
	body := "not json SECRETBODY"
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()
	g := &GigaChat{URL: srv.URL, AuthKey: "AUTHKEY", Scope: "S", Client: srv.Client()}
	_, err := g.Fetch(context.Background())
	var fe *FetchError
	if !errors.As(err, &fe) || fe.Status != 0 || strings.Contains(err.Error(), "SECRETBODY") || strings.Contains(err.Error(), "invalid character") {
		t.Fatalf("err = %v", err)
	}
	body = "{}"
	tok, err := g.Fetch(context.Background())
	if err != nil || tok != (Token{}) {
		t.Fatalf("tok = %+v err = %v", tok, err)
	}
}

func TestGigaChatFetchChunkedReadFailureNeverLeaksBody(t *testing.T) {
	for _, tls := range []bool{false, true} {
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, buf, err := w.(http.Hijacker).Hijack()
			if err != nil {
				return
			}
			defer conn.Close()
			_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
			_, _ = buf.WriteString("zz-AUTHKEY-not-a-chunk-size\r\n")
			_ = buf.Flush()
		})
		var srv *httptest.Server
		if tls {
			srv = httptest.NewTLSServer(h)
		} else {
			srv = httptest.NewServer(h)
		}
		g := &GigaChat{URL: srv.URL, AuthKey: "AUTHKEY", Scope: "S", Client: srv.Client()}
		_, err := g.Fetch(context.Background())
		srv.Close()
		var fe *FetchError
		if !errors.As(err, &fe) || fe.Status != 0 {
			t.Fatalf("tls=%v err = %v", tls, err)
		}
		if strings.Contains(err.Error(), "AUTHKEY") || err.Error() != "token endpoint: read failed" {
			t.Fatalf("tls=%v err = %q", tls, err)
		}
	}
}
