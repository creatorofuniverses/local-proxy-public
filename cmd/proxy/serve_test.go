package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"local-proxy/internal/config"
	"local-proxy/internal/event"
	"local-proxy/internal/keys"
	"local-proxy/internal/store"
)

// fakeWriter is a store.Writer test double that just records what it was
// given, so touchingWriter's own behaviour (touch then delegate) can be
// pinned without a database.
type fakeWriter struct{ got []event.CallEvent }

func (f *fakeWriter) Write(ev event.CallEvent) { f.got = append(f.got, ev) }

func TestTouchingWriterTouchesKeyAndDelegatesWrite(t *testing.T) {
	fw := &fakeWriter{}
	lastUsed := keys.NewLastUsedRecorder(nil, time.Hour)
	defer lastUsed.Close(context.Background())
	w := &touchingWriter{next: fw, lastUsed: lastUsed}

	w.Write(event.CallEvent{ID: "1", KeyID: "abc"})

	if len(fw.got) != 1 || fw.got[0].KeyID != "abc" {
		t.Fatalf("delegate Write not called correctly: %+v", fw.got)
	}
	if got := lastUsed.PendingCount(); got != 1 {
		t.Errorf("PendingCount() = %d, want 1 — Write must touch the resolved key", got)
	}
}

// TestServeEndToEndAgainstLiveDatabase runs the actual serve() wiring
// (config -> pool -> registry -> resolver -> invalidation listener ->
// last_used_at recorder -> async writer -> health recorder -> mux ->
// http.Server) against the live test database and a real upstream stub,
// rather than mocking any of it: it issues a key directly through
// keys.Repo, sends a real HTTP request through the running server with
// that key, and asserts a row actually lands in calls with the provider's
// real credential (never the caller's virtual key) on the wire. It also
// exercises graceful shutdown by cancelling the context and requiring
// serve() to return within the bound the task brief sets (Async.Close's
// 5s, generously budgeted here).
func TestServeEndToEndAgainstLiveDatabase(t *testing.T) {
	dbURL := os.Getenv("TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping serve() integration test")
	}
	ctx := context.Background()

	var gotAuth string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"id":"gen-1","choices":[{"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}))
	defer upstream.Close()

	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()
	if err := store.Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	repo := keys.NewRepo(pool)
	full, k, err := keys.Generate("serve-e2e-test", []string{"stub"})
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if err := repo.Insert(ctx, k); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	t.Cleanup(func() {
		pool.Exec(context.Background(), `DELETE FROM api_keys WHERE keyid = $1`, k.KeyID)
		pool.Exec(context.Background(), `DELETE FROM calls WHERE keyid = $1`, k.KeyID)
	})

	const addr = "127.0.0.1:18077"
	cfg := &config.Config{
		Listen:        addr,
		DatabaseURL:   dbURL,
		FallbackPath:  t.TempDir() + "/fallback.jsonl",
		QueueCapacity: 100,
		Timeouts: config.Timeouts{
			Connect: time.Second, ResponseHeader: 5 * time.Second, Idle: 5 * time.Second,
		},
		Providers: []config.ProviderConfig{{
			Name: "stub", BaseURL: upstream.URL, Keys: []config.KeyConfig{{Label: config.DefaultKeyLabel, APIKey: "real-upstream-key"}}, CostCurrency: "usd",
		}},
	}

	servCtx, cancel := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() { errCh <- serve(servCtx, cfg, serveHooks{}) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-errCh:
			if err != nil {
				t.Errorf("serve() returned error on shutdown: %v", err)
			}
		case <-time.After(15 * time.Second):
			t.Error("serve() did not shut down within 15s")
		}
	})

	base := "http://" + addr
	waitForHealthy(t, base)

	if resp, err := http.Get(base + "/readyz"); err != nil || resp.StatusCode != http.StatusOK {
		t.Errorf("/readyz against a live database = (%v, %v), want 200", resp, err)
	} else {
		resp.Body.Close()
	}

	req, err := http.NewRequest(http.MethodPost, base+"/stub/v1/chat/completions",
		strings.NewReader(`{"model":"m","messages":[],"stream":false}`))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+full)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("proxied request: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("proxied request status = %d, want 200", resp.StatusCode)
	}
	if gotAuth != "Bearer real-upstream-key" {
		t.Errorf("upstream saw Authorization = %q, want the swapped provider credential, never the caller's virtual key", gotAuth)
	}

	// The async writer batches on a 1s ticker (internal/store/async.go), so
	// poll rather than reading immediately.
	deadline := time.Now().Add(5 * time.Second)
	var httpStatus int
	found := false
	for time.Now().Before(deadline) {
		err := pool.QueryRow(ctx,
			`SELECT http_status FROM calls WHERE keyid = $1 ORDER BY ts DESC LIMIT 1`, k.KeyID).Scan(&httpStatus)
		if err == nil {
			found = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !found {
		t.Fatal("no calls row landed for this key within 5s")
	}
	if httpStatus != http.StatusOK {
		t.Errorf("calls.http_status = %d, want 200", httpStatus)
	}
}

func TestServeEnforcesBudget(t *testing.T) {
	dbURL := os.Getenv("TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping serve() integration test")
	}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"id":"gen-1","choices":[{"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"cost":1}}`)
	}))
	t.Cleanup(upstream.Close)

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := store.Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	project := fmt.Sprintf("serve-budget-test-%d", time.Now().UnixNano())
	full, key, err := keys.Generate(project, []string{"stub"})
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if err := keys.NewRepo(pool).Insert(ctx, key); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	t.Cleanup(func() {
		for _, query := range []string{
			`DELETE FROM calls WHERE keyid = $1`,
			`DELETE FROM api_keys WHERE keyid = $1`,
		} {
			if _, err := pool.Exec(ctx, query, key.KeyID); err != nil {
				t.Errorf("clean up budget test: %v", err)
			}
		}
	})

	cfg := &config.Config{
		Listen:        "127.0.0.1:0",
		DatabaseURL:   dbURL,
		FallbackPath:  filepath.Join(t.TempDir(), "fallback.jsonl"),
		QueueCapacity: 100,
		Timeouts: config.Timeouts{
			Connect: time.Second, ResponseHeader: 5 * time.Second, Idle: 5 * time.Second,
		},
		Providers: []config.ProviderConfig{{
			Name: "stub", BaseURL: upstream.URL, Keys: []config.KeyConfig{{Label: config.DefaultKeyLabel, APIKey: "real-upstream-key"}}, CostCurrency: "usd",
		}},
		Budgets: []config.BudgetConfig{{
			Project: project, Provider: "stub", Limit: 0.0001, Period: config.PeriodTotal, Mode: config.ModeEnforce, Currency: "usd",
		}},
	}

	servCtx, cancel := context.WithCancel(ctx)
	addrCh := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		errCh <- serve(servCtx, cfg, serveHooks{OnListening: func(addr string) { addrCh <- addr }})
		close(errCh)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-errCh:
			if err != nil {
				t.Errorf("serve() on shutdown: %v", err)
			}
		case <-time.After(15 * time.Second):
			t.Error("serve() did not shut down within 15s")
		}
	})

	var base string
	select {
	case addr := <-addrCh:
		base = "http://" + addr
	case err := <-errCh:
		t.Fatalf("serve() returned before listening: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("serve() did not start listening within 5s")
	}

	client := &http.Client{Timeout: 2 * time.Second}
	do := func(method, path, body string) (int, []byte) {
		t.Helper()
		req, err := http.NewRequest(method, base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if method == http.MethodPost {
			req.Header.Set("Authorization", "Bearer "+full)
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read %s %s response: %v", method, path, err)
		}
		return resp.StatusCode, data
	}
	metrics := func() string {
		t.Helper()
		status, data := do(http.MethodGet, "/metrics", "")
		if status != http.StatusOK {
			t.Fatalf("GET /metrics: status = %d, want 200", status)
		}
		return string(data)
	}

	labels := fmt.Sprintf(`{project="%s",provider="stub",currency="usd"}`, project)
	seeded := "budget_seeded" + labels + " 1\n"
	deadline := time.Now().Add(5 * time.Second)
	for got := metrics(); !strings.Contains(got, seeded); got = metrics() {
		if time.Now().After(deadline) {
			t.Fatalf("budget did not seed within 5s; /metrics = %q, want %q", got, seeded)
		}
		time.Sleep(50 * time.Millisecond)
	}

	const path = "/stub/v1/chat/completions"
	const body = `{"model":"m","messages":[],"stream":false}`
	if status, data := do(http.MethodPost, path, body); status != http.StatusOK {
		t.Fatalf("first POST: status = %d, want 200; response = %s", status, data)
	}
	status, data := do(http.MethodPost, path, body)
	if status != http.StatusPaymentRequired {
		t.Fatalf("second POST: status = %d, want 402; response = %s", status, data)
	}
	var reply struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(data, &reply); err != nil {
		t.Fatalf("decode refusal: %v", err)
	}
	if reply.Error.Code != "project_budget_exceeded" {
		t.Errorf("refusal code = %q, want project_budget_exceeded", reply.Error.Code)
	}
	refused := "budget_refused_total" + labels + " 1\n"
	if got := metrics(); !strings.Contains(got, refused) {
		t.Errorf("/metrics = %q, want %q", got, refused)
	}
}

func waitForHealthy(t *testing.T, base string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := http.Get(base + "/healthz")
		if err == nil {
			resp.Body.Close()
			return
		}
		lastErr = err
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("server never came up: %v", lastErr)
}

func TestServeReportsBoundAddress(t *testing.T) {
	dbURL := os.Getenv("TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping serve() integration test")
	}
	cfg := &config.Config{
		Listen:        "127.0.0.1:0",
		DatabaseURL:   dbURL,
		FallbackPath:  t.TempDir() + "/fallback.jsonl",
		QueueCapacity: 100,
		Timeouts: config.Timeouts{
			Connect: time.Second, ResponseHeader: 5 * time.Second, Idle: 5 * time.Second,
		},
		Providers: []config.ProviderConfig{{
			Name: "stub", BaseURL: "http://127.0.0.1:1", Keys: []config.KeyConfig{{Label: config.DefaultKeyLabel, APIKey: "k"}}, CostCurrency: "usd",
		}},
	}
	addrCh := make(chan string, 1)
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- serve(ctx, cfg, serveHooks{OnListening: func(a string) { addrCh <- a }}) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-errCh:
		case <-time.After(15 * time.Second):
			t.Error("serve() did not shut down within 15s")
		}
	})

	var addr string
	select {
	case addr = <-addrCh:
	case err := <-errCh:
		t.Fatalf("serve returned early: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("OnListening not called")
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil || port == "" || port == "0" {
		t.Fatalf("OnListening addr = %q, want a non-zero port", addr)
	}
	waitForHealthy(t, "http://"+addr)
}

// TestServeReturnsBindErrorPromptly: when the listen address is taken, serve
// must return the bind error at once. The key invalidation listener already
// holds a pool connection on serve's background ctx, so that ctx has to be
// cancelled before the pool is closed, or pool.Close waits for it forever.
func TestServeReturnsBindErrorPromptly(t *testing.T) {
	dbURL := os.Getenv("TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping serve() integration test")
	}
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	// A distinct application_name finds this serve's LISTEN connection.
	app := fmt.Sprintf("bindtest_%d", time.Now().UnixNano())
	sep := "?"
	if strings.Contains(dbURL, "?") {
		sep = "&"
	}
	cfg := &config.Config{
		Listen:        taken.Addr().String(),
		DatabaseURL:   dbURL + sep + "application_name=" + app,
		FallbackPath:  t.TempDir() + "/fallback.jsonl",
		QueueCapacity: 100,
		Timeouts: config.Timeouts{
			Connect: time.Second, ResponseHeader: 5 * time.Second, Idle: 5 * time.Second,
		},
		Providers: []config.ProviderConfig{{
			Name: "stub", BaseURL: "http://127.0.0.1:1", Keys: []config.KeyConfig{{Label: config.DefaultKeyLabel, APIKey: "k"}}, CostCurrency: "usd",
		}},
	}
	probe, err := pgxpool.New(context.Background(), dbURL)
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	// Bind only once the invalidation listener holds its connection.
	waitListening := func() {
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			var n int
			err := probe.QueryRow(context.Background(),
				`SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 AND query = 'LISTEN keys_changed'`, app).Scan(&n)
			if err == nil && n > 0 {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Error("invalidation listener never held a connection")
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- serve(ctx, cfg, serveHooks{beforeListen: waitListening}) }()
	returned := false
	defer func() {
		// Unblock a hung serve so the test binary can go on.
		cancel()
		if !returned {
			select {
			case <-errCh:
			case <-time.After(15 * time.Second):
			}
		}
	}()
	select {
	case err := <-errCh:
		returned = true
		if err == nil || !strings.Contains(err.Error(), "listen") {
			t.Fatalf("serve() = %v, want the bind error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve() still running 5s after its listen address was found taken")
	}
}

// TestServeStartsGigaChatTokenRefresh: serve must start the token sources
// (registry.Start), so the first OAuth fetch happens before any request; and
// cancelling the context must end serve.
func TestServeStartsGigaChatTokenRefresh(t *testing.T) {
	dbURL := os.Getenv("TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping serve() integration test")
	}
	caFile, cert := testCAFile(t)
	var hits atomic.Int32
	oauth := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		fmt.Fprintf(w, `{"access_token":"t","expires_at":%d}`, time.Now().Add(30*time.Minute).UnixMilli())
	}))
	oauth.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	oauth.StartTLS()
	defer oauth.Close()

	cfg := &config.Config{
		Listen:        "127.0.0.1:0",
		DatabaseURL:   dbURL,
		FallbackPath:  t.TempDir() + "/fallback.jsonl",
		QueueCapacity: 100,
		Timeouts: config.Timeouts{
			Connect: time.Second, ResponseHeader: 5 * time.Second, Idle: 5 * time.Second,
		},
		Providers: []config.ProviderConfig{{
			Name: "gigachat", BaseURL: "https://gigachat.example/api/v1", Auth: config.AuthGigaChat,
			GigaChat: &config.GigaChatConfig{Scope: "GIGACHAT_API_PERS", TokenURL: oauth.URL},
			CAFile:   caFile, CostCurrency: "RUB",
			Keys: []config.KeyConfig{{Label: config.DefaultKeyLabel, APIKey: "auth-key", Scope: "GIGACHAT_API_PERS"}},
		}},
	}
	addrCh := make(chan string, 1)
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- serve(ctx, cfg, serveHooks{OnListening: func(a string) { addrCh <- a }}) }()
	defer cancel()

	select {
	case <-addrCh:
	case err := <-errCh:
		t.Fatalf("serve returned early: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("OnListening not called")
	}
	deadline := time.Now().Add(5 * time.Second)
	for hits.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("token fetches before any request = %d, want 1", got)
	}
	cancel()
	select {
	case <-errCh:
	case <-time.After(15 * time.Second):
		t.Fatal("serve did not return after cancel")
	}
}

// testCAFile returns a CA PEM path and a TLS leaf for 127.0.0.1 signed by it.
func testCAFile(t *testing.T) (string, tls.Certificate) {
	t.Helper()
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	caTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, _ := x509.ParseCertificate(caDER)
	leafKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "leaf"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return path, tls.Certificate{Certificate: [][]byte{leafDER}, PrivateKey: leafKey}
}
