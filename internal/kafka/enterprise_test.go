//go:build enterprise

package kafka

import (
	"bytes"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
)

func TestKerberosKDC(t *testing.T) {
	kt := os.Getenv("KAFKO_TEST_KEYTAB")
	if kt == "" {
		t.Skip("use tests/kerberos.sh with MIT Kerberos")
	}
	for _, path := range []string{"", kt} {
		mech, err := buildSASL(AuthOptions{SASLMechanism: "GSSAPI", KerberosPrincipal: "app@KAFKO.TEST", KerberosKeytab: path})
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			_, req, err := mech.Authenticate(t.Context(), "broker.kafko.test:9093")
			if err != nil || len(req) == 0 {
				t.Fatalf("service ticket: %v", err)
			}
		}
	}
}

func TestOIDC(t *testing.T) {
	t.Setenv("KAFKO_OAUTH_CLIENT_SECRET", "private-secret")
	var calls atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		id, secret, ok := r.BasicAuth()
		if !ok || id != "app" || secret != "private-secret" || r.FormValue("grant_type") != "client_credentials" || r.FormValue("scope") != "read write" {
			t.Error("unexpected client credentials request")
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, "/unexpected", http.StatusFound)
		case "/unexpected":
			t.Error("followed redirect")
		case "/fail":
			http.Error(w, "private-secret", http.StatusUnauthorized)
		case "/bad":
			fmt.Fprint(w, `{"access_token":"private-secret","token_type":"unsupported"}`)
		default:
			ttl := 3600
			if n == 1 {
				ttl = 5
			} // Within oauth2's ten-second early renewal window.
			fmt.Fprintf(w, `{"access_token":"value%d","token_type":"Bearer","expires_in":%d}`, n, ttl)
		}
	}))
	defer srv.Close()
	ca := t.TempDir() + "/ca.pem"
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	a := AuthOptions{TLS: true, SASLMechanism: "OAUTHBEARER", SASLUsername: "app", OAuthTokenURL: srv.URL, OAuthCAFile: ca, OAuthScope: "read write"}
	m, err := buildSASL(a)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"value1", "value2", "value2"} {
		_, init, err := m.Authenticate(t.Context(), "broker")
		if err != nil || !bytes.Contains(init, []byte(want)) {
			t.Fatalf("token cache/refresh: %v", err)
		}
	}
	for _, path := range []string{"/redirect", "/fail", "/bad"} {
		a.OAuthTokenURL = srv.URL + path
		m, err := buildSASL(a)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err = m.Authenticate(t.Context(), "broker"); err == nil || strings.Contains(err.Error(), "private-secret") {
			t.Error("expected sanitized token error")
		}
	}
	a.OAuthTokenURL = "http://identity.invalid/token"
	if _, err := buildSASL(a); err == nil {
		t.Fatal("accepted HTTP")
	}
}
