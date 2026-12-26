package kafka

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/fips140"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
)

func TestBearerSources(t *testing.T) {
	t.Setenv("KAFKO_OAUTH_TOKEN", "env-token")
	a := AuthOptions{TLS: true, SASLMechanism: "OAUTHBEARER"}
	m, err := buildSASL(a)
	if err != nil {
		t.Fatal(err)
	}
	if _, v, err := m.Authenticate(t.Context(), "broker"); err != nil || !bytes.Contains(v, []byte("env-token")) {
		t.Fatal("missing env token")
	}
	a.OAuthTokenFile = filepath.Join(t.TempDir(), "token")
	m, err = buildSASL(a)
	if err != nil {
		t.Fatal(err)
	}
	for _, token := range []string{"first", "rotated"} {
		if err := os.WriteFile(a.OAuthTokenFile, []byte(token+"\r\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, v, err := m.Authenticate(t.Context(), "broker"); err != nil || !bytes.Contains(v, []byte("Bearer "+token+"\x01")) {
			t.Fatal("failed token rotation")
		}
	}
	if err := os.WriteFile(a.OAuthTokenFile, []byte("secret\x01bad"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := m.Authenticate(t.Context(), "broker"); err == nil || strings.Contains(err.Error(), "secret") {
		t.Error("invalid token must be rejected without disclosure")
	}
	a.TLS = false
	if _, err := buildSASL(a); err == nil {
		t.Fatal("allowed plaintext")
	}
	a.TLS = true
	a.TLSInsecure = true
	if _, err := buildSASL(a); err == nil {
		t.Fatal("allowed insecure TLS")
	}
}

func TestFIPSPolicy(t *testing.T) {
	cfg, err := buildTLS(AuthOptions{TLSFIPS: true})
	want := fips140.Enabled() && fips140.Version() != "latest"
	if (err == nil) != want || want && cfg == nil {
		t.Fatalf("FIPS enabled=%t version=%s err=%v", fips140.Enabled(), fips140.Version(), err)
	}
	if os.Getenv("KAFKO_TEST_REQUIRE_FIPS") == "1" && !want {
		t.Fatal("expected active frozen module")
	}
	if _, err := buildTLS(AuthOptions{TLSFIPS: true, TLSInsecure: true}); err == nil {
		t.Fatal("insecure FIPS")
	}
	if _, err := buildTLS(AuthOptions{TLSFIPS: true, SASLMechanism: "GSSAPI"}); err == nil {
		t.Fatal("GSSAPI in FIPS policy")
	}
}

// Each broker trusts only its own CA and requires a client certificate.
func mtlsBroker(t *testing.T, name string) ClientOptions {
	t.Helper()
	dir := t.TempDir()
	key := func() *ecdsa.PrivateKey {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	caKey := key()
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	sign := func(tmpl *x509.Certificate, k *ecdsa.PrivateKey) []byte {
		der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &k.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	}
	store := func(name string, b []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, b, 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	roots := x509.NewCertPool()
	cert := sign(ca, caKey)
	roots.AppendCertsFromPEM(cert)
	leaf := func(serial int64, usage x509.ExtKeyUsage) ([]byte, []byte) {
		k := key()
		b, err := x509.MarshalPKCS8PrivateKey(k)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{SerialNumber: big.NewInt(serial), NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, ExtKeyUsage: []x509.ExtKeyUsage{usage}, KeyUsage: x509.KeyUsageDigitalSignature}
		return sign(tmpl, k), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: b})
	}
	server, err := tls.X509KeyPair(leaf(2, x509.ExtKeyUsageServerAuth))
	if err != nil {
		t.Fatal(err)
	}
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.TLS(&tls.Config{Certificates: []tls.Certificate{server}, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS12}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	client, priv := leaf(3, x509.ExtKeyUsageClientAuth)
	return ClientOptions{Brokers: cluster.ListenAddrs(), Auth: AuthOptions{TLS: true, TLSCAFile: store("ca", cert), TLSCertFile: store("client", client), TLSKeyFile: store("key", priv)}}
}

func TestIsolatedMTLS(t *testing.T) {
	a, b := mtlsBroker(t, "one"), mtlsBroker(t, "two")
	wrongRoot, wrongKey, missing := a, a, b
	wrongRoot.Auth.TLSCAFile = b.Auth.TLSCAFile
	wrongKey.Auth.TLSCertFile, wrongKey.Auth.TLSKeyFile = b.Auth.TLSCertFile, b.Auth.TLSKeyFile
	missing.Auth.TLSCertFile, missing.Auth.TLSKeyFile = "", ""
	for i, opts := range []ClientOptions{a, b, wrongRoot, wrongKey, missing} {
		t.Run(string(rune('A'+i)), func(t *testing.T) {
			t.Parallel()
			c, err := NewClient(opts)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if err := c.Ping(ctx); (err == nil) != (i < 2) {
				t.Fatalf("unexpected TLS result: %v", err)
			}
		})
	}
}
