package tlsutil_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mikewong23571/delta-proxy/client"
	"github.com/mikewong23571/delta-proxy/internal/httpwire"
	"github.com/mikewong23571/delta-proxy/internal/tlsutil"
	"github.com/mikewong23571/delta-proxy/server"
)

type testPKI struct {
	caCert     string
	serverCert string
	serverKey  string
	clientCert string
	clientKey  string
}

func newTestPKI(t *testing.T) testPKI {
	t.Helper()
	dir := t.TempDir()
	now := time.Now()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "delta-proxy test CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}

	writeCert := func(name string, tmpl *x509.Certificate, pub any, priv any) (string, string) {
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, pub, caKey)
		if err != nil {
			t.Fatal(err)
		}
		certPath := filepath.Join(dir, name+".crt")
		keyPath := filepath.Join(dir, name+".key")
		certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
		if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
			t.Fatal(err)
		}
		keyDER, err := x509.MarshalECPrivateKey(priv.(*ecdsa.PrivateKey))
		if err != nil {
			t.Fatal(err)
		}
		keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
		if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
			t.Fatal(err)
		}
		return certPath, keyPath
	}

	caPath := filepath.Join(dir, "ca.crt")
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serverTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	serverCert, serverKeyPath := writeCert("server", serverTmpl, &serverKey.PublicKey, serverKey)

	clientKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	clientTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(3),
		Subject:      pkix.Name{CommonName: "delta-client"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	clientCert, clientKeyPath := writeCert("client", clientTmpl, &clientKey.PublicKey, clientKey)

	return testPKI{
		caCert:     caPath,
		serverCert: serverCert,
		serverKey:  serverKeyPath,
		clientCert: clientCert,
		clientKey:  clientKeyPath,
	}
}

func TestConfigValidation(t *testing.T) {
	// Server without cert files auto-generates a self-signed delta-server cert.
	cfg, err := tlsutil.ServerConfig(tlsutil.ServerOptions{})
	if err != nil || cfg == nil || len(cfg.Certificates) != 1 {
		t.Fatalf("auto server config: %+v %v", cfg, err)
	}
	if cfg.Certificates[0].Leaf.Subject.CommonName != tlsutil.DefaultEphemeralName {
		t.Fatalf("CN = %q", cfg.Certificates[0].Leaf.Subject.CommonName)
	}
	if _, err := tlsutil.ServerConfig(tlsutil.ServerOptions{CertFile: "only-cert"}); err == nil {
		t.Fatal("expected cert/key pairing error")
	}
	if _, err := tlsutil.ServerConfig(tlsutil.ServerOptions{CertFile: "missing", KeyFile: "missing"}); err == nil {
		t.Fatal("expected load error")
	}
	if cfg, err := tlsutil.ClientConfig(tlsutil.ClientOptions{}); err != nil || cfg != nil {
		t.Fatalf("empty client opts: %v %v", cfg, err)
	}
	if _, err := tlsutil.ClientConfig(tlsutil.ClientOptions{CertFile: "only-cert"}); err == nil {
		t.Fatal("expected client cert/key pairing error")
	}
	if _, err := tlsutil.ClientConfig(tlsutil.ClientOptions{CAFile: "missing"}); err == nil {
		t.Fatal("expected CA load error")
	}
	if _, err := tlsutil.ClientConfig(tlsutil.ClientOptions{InsecureSkipVerify: true, CAFile: "ca"}); err == nil {
		t.Fatal("expected conflict error between insecure skip verify and CA")
	}
	if _, err := tlsutil.ClientConfig(tlsutil.ClientOptions{ServerName: ""}); err != nil {
		// empty config returns nil, which is valid
		t.Fatalf("empty client config: %v", err)
	}
}

func TestEphemeralServerConfig(t *testing.T) {
	cfg1, err := tlsutil.ServerConfig(tlsutil.ServerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	leaf1 := cfg1.Certificates[0].Leaf
	if leaf1.Subject.CommonName != "delta-server" {
		t.Fatalf("CN = %q", leaf1.Subject.CommonName)
	}
	found := false
	for _, n := range leaf1.DNSNames {
		if n == "delta-server" {
			found = true
		}
	}
	if !found {
		t.Fatalf("DNSNames = %v", leaf1.DNSNames)
	}
	cfg2, err := tlsutil.ServerConfig(tlsutil.ServerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	key1, _ := x509.MarshalPKIXPublicKey(cfg1.Certificates[0].Leaf.PublicKey)
	key2, _ := x509.MarshalPKIXPublicKey(cfg2.Certificates[0].Leaf.PublicKey)
	if string(key1) == string(key2) {
		t.Fatal("ephemeral configs reused the same keypair")
	}
}

func TestMutualTLSDeltaProxy(t *testing.T) {
	pki := newTestPKI(t)

	serverTLS, err := tlsutil.ServerConfig(tlsutil.ServerOptions{
		CertFile:     pki.serverCert,
		KeyFile:      pki.serverKey,
		ClientCAFile: pki.caCert,
	})
	if err != nil {
		t.Fatal(err)
	}
	clientTLS, err := tlsutil.ClientConfig(tlsutil.ClientOptions{
		CertFile: pki.clientCert,
		KeyFile:  pki.clientKey,
		CAFile:   pki.caCert,
	})
	if err != nil {
		t.Fatal(err)
	}
	noClientCertTLS, err := tlsutil.ClientConfig(tlsutil.ClientOptions{CAFile: pki.caCert})
	if err != nil {
		t.Fatal(err)
	}

	var upstreamBodies []string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		upstreamBodies = append(upstreamBodies, string(body))
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"ok":true}`)
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	deltaSrv, err := server.New(server.Config{Upstream: upstream.URL, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	// https front for delta-server with mandatory client certificates.
	serverHTTPS := httptest.NewUnstartedServer(deltaSrv)
	serverHTTPS.TLS = serverTLS
	serverHTTPS.StartTLS()
	defer serverHTTPS.Close()

	tr := httpwire.NewTransport(0)
	tr.TLSClientConfig = clientTLS
	deltaCli, err := client.New(client.Config{Upstream: serverHTTPS.URL, Transport: tr, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	clientHTTP := httptest.NewServer(deltaCli)
	defer clientHTTP.Close()

	raw := `{"model":"m","messages":[{"role":"user","content":"hello over mtls"}]}`
	resp, err := http.Post(clientHTTP.URL+"/v1/chat/completions", "application/json", strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != `{"ok":true}` {
		t.Fatalf("status=%d body=%s", resp.StatusCode, body)
	}
	if len(upstreamBodies) != 1 || !strings.Contains(upstreamBodies[0], "hello over mtls") {
		t.Fatalf("upstream bodies = %v", upstreamBodies)
	}

	// Without a client certificate, the mTLS handshake is rejected and the
	// client proxy returns 502.
	trNoCert := httpwire.NewTransport(0)
	trNoCert.TLSClientConfig = noClientCertTLS
	badCli, err := client.New(client.Config{Upstream: serverHTTPS.URL, Transport: trNoCert, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	badHTTP := httptest.NewServer(badCli)
	defer badHTTP.Close()
	badResp, err := http.Post(badHTTP.URL+"/v1/chat/completions", "application/json", strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	badBody, _ := io.ReadAll(badResp.Body)
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadGateway {
		t.Fatalf("missing client cert status=%d body=%s", badResp.StatusCode, badBody)
	}

	// Direct TLS connection without a client certificate fails handshake.
	direct := &http.Transport{TLSClientConfig: noClientCertTLS}
	directResp, err := (&http.Client{Transport: direct, Timeout: 2 * time.Second}).Get(serverHTTPS.URL + "/healthz")
	if err == nil {
		directResp.Body.Close()
		t.Fatal("mTLS server accepted a connection without client certificate")
	}
}

func TestServerNameVerificationFailure(t *testing.T) {
	pki := newTestPKI(t)
	serverTLS, err := tlsutil.ServerConfig(tlsutil.ServerOptions{CertFile: pki.serverCert, KeyFile: pki.serverKey})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok")
	}))
	ts.TLS = serverTLS
	ts.StartTLS()
	defer ts.Close()

	badTLS, err := tlsutil.ClientConfig(tlsutil.ClientOptions{
		CAFile:     pki.caCert,
		ServerName: "wrong.example",
	})
	if err != nil {
		t.Fatal(err)
	}
	tr := httpwire.NewTransport(0)
	tr.TLSClientConfig = badTLS
	client := &http.Client{Transport: tr, Timeout: 2 * time.Second}
	resp, err := client.Get(ts.URL)
	if err == nil {
		resp.Body.Close()
		t.Fatal("expected server name verification failure")
	}
}

func TestEphemeralTLSHandshakeAndRotation(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok")
	}))
	defer upstream.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	defaultClientTLS, err := tlsutil.ClientConfig(tlsutil.ClientOptions{ServerName: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}

	start := func() *httptest.Server {
		cfg, err := tlsutil.ServerConfig(tlsutil.ServerOptions{})
		if err != nil {
			t.Fatal(err)
		}
		ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.WriteString(w, "ok")
		}))
		ts.TLS = cfg
		ts.StartTLS()
		return ts
	}

	tr := httpwire.NewTransport(0)
	tr.TLSClientConfig = defaultClientTLS
	httpClient := &http.Client{Transport: tr, Timeout: 2 * time.Second}

	s1 := start()
	defer s1.Close()
	resp, err := httpClient.Get(s1.URL)
	if err != nil {
		t.Fatalf("delta-server self-signed fallback failed: %v", err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	// A restarted server with a brand-new ephemeral key is accepted by the
	// same client configuration.
	s2 := start()
	defer s2.Close()
	resp, err = httpClient.Get(s2.URL)
	if err != nil {
		t.Fatalf("handshake after server key rotation failed: %v", err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	// With --server-ca (CAFile), only formally verified certificates are
	// accepted and the delta-server self-signed fallback is disabled.
	pki := newTestPKI(t)
	strictTLS, err := tlsutil.ClientConfig(tlsutil.ClientOptions{CAFile: pki.caCert, ServerName: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	strictTR := httpwire.NewTransport(0)
	strictTR.TLSClientConfig = strictTLS
	strictClient := &http.Client{Transport: strictTR, Timeout: 2 * time.Second}
	if resp, err := strictClient.Get(s1.URL); err == nil {
		resp.Body.Close()
		t.Fatal("strict CA client accepted self-signed server certificate")
	}

	// Formal CA-signed certificates still work in strict mode.
	caServerTLS, err := tlsutil.ServerConfig(tlsutil.ServerOptions{CertFile: pki.serverCert, KeyFile: pki.serverKey})
	if err != nil {
		t.Fatal(err)
	}
	caServer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok")
	}))
	caServer.TLS = caServerTLS
	caServer.StartTLS()
	defer caServer.Close()
	resp, err = strictClient.Get(caServer.URL)
	if err != nil {
		t.Fatalf("formal CA verification failed: %v", err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	// An unrelated self-signed certificate is rejected by the default policy.
	evilKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	evilTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(9),
		Subject:      pkix.Name{CommonName: "not-delta-server"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"not-delta-server"},
	}
	evilDER, err := x509.CreateCertificate(rand.Reader, evilTmpl, evilTmpl, &evilKey.PublicKey, evilKey)
	if err != nil {
		t.Fatal(err)
	}
	evilTLS := &tls.Config{
		MinVersion: tls.VersionTLS12,
		Certificates: []tls.Certificate{{
			Certificate: [][]byte{evilDER},
			PrivateKey:  evilKey,
		}},
	}
	evilServer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok")
	}))
	evilServer.TLS = evilTLS
	evilServer.StartTLS()
	defer evilServer.Close()
	if resp, err := httpClient.Get(evilServer.URL); err == nil {
		resp.Body.Close()
		t.Fatal("unrelated self-signed certificate accepted")
	}

	// End-to-end delta proxy over default HTTPS/flags.
	deltaSrv, err := server.New(server.Config{Upstream: upstream.URL, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	serverTLS, err := tlsutil.ServerConfig(tlsutil.ServerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	httpsFront := httptest.NewUnstartedServer(deltaSrv)
	httpsFront.TLS = serverTLS
	httpsFront.StartTLS()
	defer httpsFront.Close()

	clientTR := httpwire.NewTransport(0)
	clientTR.TLSClientConfig = defaultClientTLS
	deltaCli, err := client.New(client.Config{Upstream: httpsFront.URL, Transport: clientTR, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	clientFront := httptest.NewServer(deltaCli)
	defer clientFront.Close()
	chatResp, err := http.Post(clientFront.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"messages":[{"role":"user","content":"ephemeral tls"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(chatResp.Body)
	chatResp.Body.Close()
	if chatResp.StatusCode != http.StatusOK || string(body) != "ok" {
		t.Fatalf("delta proxy over self-signed TLS status=%d body=%s", chatResp.StatusCode, body)
	}
}

func TestHTTP2OverTLS(t *testing.T) {
	serverTLS, err := tlsutil.ServerConfig(tlsutil.ServerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	protoCh := make(chan int, 1)
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		protoCh <- r.ProtoMajor
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{}`)
	}))
	ts.EnableHTTP2 = true
	ts.TLS = serverTLS
	ts.StartTLS()
	defer ts.Close()

	clientTLS, err := tlsutil.ClientConfig(tlsutil.ClientOptions{ServerName: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	tr := httpwire.NewTransport(0)
	tr.TLSClientConfig = clientTLS
	resp, err := (&http.Client{Transport: tr, Timeout: 2 * time.Second}).Get(ts.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if proto := <-protoCh; proto != 2 {
		t.Fatalf("negotiated HTTP/%d, want HTTP/2", proto)
	}
}
