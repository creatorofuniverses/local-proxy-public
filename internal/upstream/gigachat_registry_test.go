package upstream

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"local-proxy/internal/config"
)

// testCA returns a CA PEM file path and a TLS leaf certificate for 127.0.0.1 signed by it.
func testCA(t *testing.T) (string, tls.Certificate) {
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

func gigaCfg(url, caFile string) *config.Config {
	return &config.Config{Providers: []config.ProviderConfig{{
		Name: "gigachat", BaseURL: "https://gigachat.example/api/v1", Auth: config.AuthGigaChat,
		GigaChat: &config.GigaChatConfig{Scope: "GIGACHAT_API_PERS", TokenURL: url},
		CAFile:   caFile,
		Keys: []config.KeyConfig{
			{Label: config.DefaultKeyLabel, APIKey: "k-default", Scope: "GIGACHAT_API_PERS"},
			{Label: "billing", APIKey: "k-billing", Scope: "GIGACHAT_API_B2B", Projects: []string{"p1", "p2"}},
			{Label: "other", APIKey: "k-other", Scope: "GIGACHAT_API_PERS", Projects: []string{"p3"}},
			{Label: "lookup", APIKey: "k-lookup", Scope: "GIGACHAT_API_PERS"},
		},
	}}}
}

func TestNewRegistryGigaChatBuildsOneSourcePerLabel(t *testing.T) {
	reg, err := NewRegistry(gigaCfg("https://x.example/oauth", ""))
	if err != nil {
		t.Fatal(err)
	}
	p := reg["gigachat"]
	b, ok1 := p.CredentialFor("p1").Auth.(TokenAuth)
	b2, ok2 := p.CredentialFor("p2").Auth.(TokenAuth)
	o, ok3 := p.CredentialFor("p3").Auth.(TokenAuth)
	f, ok4 := p.Auth.(TokenAuth)
	if !ok1 || !ok2 || !ok3 || !ok4 {
		t.Fatal("gigachat credentials must be TokenAuth")
	}
	if b.Source != b2.Source {
		t.Error("projects bound to one label must share a source")
	}
	if b.Source == o.Source || b.Source == f.Source || o.Source == f.Source {
		t.Error("distinct labels need distinct sources")
	}
	if p.CredentialFor("p1").Label != "billing" {
		t.Error("label lost")
	}
	if len(p.sources) != 3 {
		t.Errorf("sources = %d, want 3 (lookup-only key gets none)", len(p.sources))
	}
}

func TestNewRegistryCAFileBuildsRootPool(t *testing.T) {
	caFile, cert := testCA(t)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	srv.StartTLS()
	defer srv.Close()

	reg, err := NewRegistry(gigaCfg(srv.URL, caFile))
	if err != nil {
		t.Fatal(err)
	}
	pool := reg["gigachat"].RootCAs
	if pool == nil {
		t.Fatal("RootCAs nil with ca_file")
	}
	c := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}}
	resp, err := c.Get(srv.URL)
	if err != nil {
		t.Fatalf("verify against pool: %v", err)
	}
	resp.Body.Close()

	reg, err = NewRegistry(gigaCfg(srv.URL, ""))
	if err != nil {
		t.Fatal(err)
	}
	if reg["gigachat"].RootCAs != nil {
		t.Error("RootCAs must be nil without ca_file")
	}
}

func TestRegistryStartRunsSources(t *testing.T) {
	caFile, cert := testCA(t)
	var hits atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Write([]byte(`{"access_token":"t","expires_at":` + itoa(time.Now().Add(30*time.Minute).UnixMilli()) + `}`))
	}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	srv.StartTLS()
	defer srv.Close()

	reg, err := NewRegistry(gigaCfg(srv.URL, caFile))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	reg.Start(ctx)
	deadline := time.Now().Add(2 * time.Second)
	for hits.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := hits.Load(); got != 3 {
		t.Fatalf("fetches = %d, want 3 (one per label)", got)
	}
	cancel()
	time.Sleep(100 * time.Millisecond)
	if got := hits.Load(); got != 3 {
		t.Errorf("fetches after cancel = %d", got)
	}
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

func TestNewRegistryCAFileForNoAuthAndBearer(t *testing.T) {
	caFile, cert := testCA(t)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	srv.StartTLS()
	defer srv.Close()

	cfg := &config.Config{Providers: []config.ProviderConfig{
		{Name: "gw", BaseURL: "https://gw.example", Auth: config.AuthNone, CAFile: caFile},
		{Name: "bearer", BaseURL: "https://b.example", CAFile: caFile,
			Keys: []config.KeyConfig{{Label: config.DefaultKeyLabel, APIKey: "k"}}},
	}}
	reg, err := NewRegistry(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"gw", "bearer"} {
		pool := reg[name].RootCAs
		if pool == nil {
			t.Fatalf("%s: RootCAs nil", name)
		}
		c := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}}
		resp, err := c.Get(srv.URL)
		if err != nil {
			t.Fatalf("%s: verify: %v", name, err)
		}
		resp.Body.Close()
	}
}
