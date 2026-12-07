package upstream

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"local-proxy/internal/upstream/token"
)

type fakeSource struct {
	tok         string
	err         error
	invalidated []string
}

func (f *fakeSource) Token(context.Context) (token.Token, error) {
	return token.Token{Value: f.tok}, f.err
}
func (f *fakeSource) Invalidate(tok string) { f.invalidated = append(f.invalidated, tok) }

func TestTokenAuthPrepareSetsBearerAndStripsInbound(t *testing.T) {
	src := &fakeSource{tok: "tok-1"}
	a, err := (TokenAuth{Source: src}).Prepare(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	r, _ := http.NewRequest("POST", "https://example.com", nil)
	r.Header.Set("Authorization", "Bearer lp_virtual")
	r.Header["x-api-key"] = []string{"lp_virtual"}
	r.Header.Set("Proxy-Authorization", "Basic abc")
	if err := a.Apply(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	if got := r.Header.Get("Authorization"); got != "Bearer tok-1" {
		t.Errorf("Authorization = %q", got)
	}
	if _, ok := r.Header["x-api-key"]; ok || r.Header.Get("Proxy-Authorization") != "" {
		t.Error("inbound credentials must be removed")
	}
	a.(Rejecter).Rejected()
	if len(src.invalidated) != 1 || src.invalidated[0] != "tok-1" {
		t.Errorf("invalidated = %v", src.invalidated)
	}
}

func TestTokenAuthPrepareError(t *testing.T) {
	boom := errors.New("boom")
	a, err := (TokenAuth{Source: &fakeSource{err: boom}}).Prepare(context.Background())
	if !errors.Is(err, boom) || a != nil {
		t.Fatalf("Prepare = %v, %v", a, err)
	}
}

func TestTokenAuthApplyFallback(t *testing.T) {
	r, _ := http.NewRequest("POST", "https://example.com", nil)
	if err := (TokenAuth{Source: &fakeSource{tok: "t2"}}).Apply(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	if r.Header.Get("Authorization") != "Bearer t2" {
		t.Errorf("Authorization = %q", r.Header.Get("Authorization"))
	}

	// A Prepare failure still strips the caller's credentials.
	r, _ = http.NewRequest("POST", "https://example.com", nil)
	r.Header.Set("Authorization", "Bearer virtual")
	r.Header.Set("x-api-key", "virtual")
	r.Header.Set("Proxy-Authorization", "Basic virtual")
	boom := errors.New("boom")
	if err := (TokenAuth{Source: &fakeSource{err: boom}}).Apply(context.Background(), r); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	for _, h := range []string{"Authorization", "x-api-key", "Proxy-Authorization"} {
		if v := r.Header.Get(h); v != "" {
			t.Errorf("%s = %q survived a failed Apply", h, v)
		}
	}
}

func TestBearerAndNoAuthAreNotPreparers(t *testing.T) {
	var b Authenticator = BearerAuth{}
	var n Authenticator = NoAuth{}
	if _, ok := b.(Preparer); ok {
		t.Error("BearerAuth must not be a Preparer")
	}
	if _, ok := n.(Preparer); ok {
		t.Error("NoAuth must not be a Preparer")
	}
}
