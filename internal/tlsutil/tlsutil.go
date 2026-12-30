// Package tlsutil builds TLS configurations for the proxy link using
// standard X.509 certificates and private keys.
package tlsutil

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"time"
)

// DefaultEphemeralName is the identity used by the in-memory self-signed
// server certificate generated when no certificate files are configured.
const DefaultEphemeralName = "delta-server"

// ServerOptions configures TLS on the delta server listener.
// When CertFile and KeyFile are empty, a self-signed certificate named
// delta-server is generated in memory. ClientCAFile optionally requires and
// verifies client certificates (mutual TLS).
type ServerOptions struct {
	CertFile     string
	KeyFile      string
	ClientCAFile string
}

// ClientOptions configures TLS on the delta client upstream connection.
// Without CAFile, standard system-CA verification is attempted first and a
// self-signed certificate named delta-server is accepted as fallback.
// With CAFile, only certificates verified by that CA are accepted.
type ClientOptions struct {
	CertFile           string
	KeyFile            string
	CAFile             string
	ServerName         string
	InsecureSkipVerify bool
}

// ServerConfig builds the server TLS configuration. With no certificate files
// it always returns an ephemeral in-memory self-signed configuration.
func ServerConfig(opts ServerOptions) (*tls.Config, error) {
	if (opts.CertFile == "") != (opts.KeyFile == "") {
		return nil, errors.New("tls: cert and key files must be set together")
	}
	var cert tls.Certificate
	var err error
	if opts.CertFile == "" {
		cert, err = generateEphemeralCert()
		if err != nil {
			return nil, err
		}
	} else {
		cert, err = tls.LoadX509KeyPair(opts.CertFile, opts.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("tls: load server certificate: %w", err)
		}
	}
	cfg := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	}
	if opts.ClientCAFile != "" {
		pool, err := loadCertPool(opts.ClientCAFile)
		if err != nil {
			return nil, fmt.Errorf("tls: load client CA: %w", err)
		}
		cfg.ClientCAs = pool
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return cfg, nil
}

// ClientConfig returns nil when no TLS options are needed; otherwise it
// returns a configuration using system CAs (or CAFile) and optional
// delta-server self-signed fallback when no CAFile is supplied.
func ClientConfig(opts ClientOptions) (*tls.Config, error) {
	if opts.CertFile == "" && opts.KeyFile == "" && opts.CAFile == "" &&
		opts.ServerName == "" && !opts.InsecureSkipVerify {
		return nil, nil
	}
	if (opts.CertFile == "") != (opts.KeyFile == "") {
		return nil, errors.New("tls: client cert and key files must be set together")
	}
	if opts.InsecureSkipVerify && opts.CAFile != "" {
		return nil, errors.New("tls: insecure skip verify cannot be combined with a CA file")
	}
	if opts.CAFile == "" && !opts.InsecureSkipVerify && opts.ServerName == "" {
		return nil, errors.New("tls: server name is required for certificate verification")
	}
	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		ClientSessionCache: tls.NewLRUClientSessionCache(64),
	}
	if opts.ServerName != "" {
		cfg.ServerName = opts.ServerName
	}
	var roots *x509.CertPool
	if opts.CAFile != "" {
		pool, err := loadCertPool(opts.CAFile)
		if err != nil {
			return nil, fmt.Errorf("tls: load server CA: %w", err)
		}
		roots = pool
		cfg.RootCAs = pool
	}
	if opts.CertFile != "" {
		cert, err := tls.LoadX509KeyPair(opts.CertFile, opts.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("tls: load client certificate: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	switch {
	case opts.InsecureSkipVerify:
		cfg.InsecureSkipVerify = true
	case opts.CAFile != "":
		// Strict CA verification; standard library handles it.
	default:
		serverName := opts.ServerName
		cfg.InsecureSkipVerify = true
		cfg.VerifyPeerCertificate = func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			return verifyFormalOrDeltaServer(rawCerts, roots, serverName)
		}
	}
	return cfg, nil
}

func verifyFormalOrDeltaServer(rawCerts [][]byte, roots *x509.CertPool, serverName string) error {
	if len(rawCerts) == 0 {
		return errors.New("tls: server presented no certificate")
	}
	leaf, err := x509.ParseCertificate(rawCerts[0])
	if err != nil {
		return fmt.Errorf("tls: parse server certificate: %w", err)
	}
	intermediates := x509.NewCertPool()
	for _, raw := range rawCerts[1:] {
		if cert, perr := x509.ParseCertificate(raw); perr == nil {
			intermediates.AddCert(cert)
		}
	}
	opts := x509.VerifyOptions{
		DNSName:       serverName,
		Roots:         roots,
		Intermediates: intermediates,
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	_, verifyErr := leaf.Verify(opts)
	if verifyErr == nil {
		return nil
	}
	if isSelfSignedDeltaServer(leaf, time.Now()) {
		return nil
	}
	return fmt.Errorf("tls: server certificate is neither CA-verified nor a self-signed %s certificate: %w", DefaultEphemeralName, verifyErr)
}

func isSelfSignedDeltaServer(cert *x509.Certificate, now time.Time) bool {
	if now.Before(cert.NotBefore) || now.After(cert.NotAfter) {
		return false
	}
	if err := cert.CheckSignature(cert.SignatureAlgorithm, cert.RawTBSCertificate, cert.Signature); err != nil {
		return false
	}
	ekuOK := false
	for _, eku := range cert.ExtKeyUsage {
		if eku == x509.ExtKeyUsageServerAuth {
			ekuOK = true
			break
		}
	}
	if !ekuOK {
		return false
	}
	if cert.Subject.CommonName == DefaultEphemeralName {
		return true
	}
	for _, name := range cert.DNSNames {
		if name == DefaultEphemeralName {
			return true
		}
	}
	return false
}

func generateEphemeralCert() (tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("tls: generate ephemeral key: %w", err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("tls: generate serial: %w", err)
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: DefaultEphemeralName},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(365 * 24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{DefaultEphemeralName},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("tls: create ephemeral certificate: %w", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("tls: parse ephemeral certificate: %w", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, nil
}

func loadCertPool(path string) (*x509.CertPool, error) {
	pemBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		return nil, errors.New("no certificates found in PEM file " + path)
	}
	return pool, nil
}
