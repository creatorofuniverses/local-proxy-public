package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRunHealthcheckSucceedsOn200AndFailsOtherwise(t *testing.T) {
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer ok.Close()
	if err := runHealthcheck(context.Background(), ok.URL); err != nil {
		t.Errorf("runHealthcheck on 200 = %v, want nil", err)
	}

	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer bad.Close()
	if err := runHealthcheck(context.Background(), bad.URL); err == nil {
		t.Error("runHealthcheck on 503 = nil, want error")
	}

	if err := runHealthcheck(context.Background(), "http://127.0.0.1:1"); err == nil {
		t.Error("runHealthcheck against an unreachable address = nil, want error")
	}
}
