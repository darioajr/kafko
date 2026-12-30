package cli

import (
	"crypto/tls"
	"encoding/pem"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestCLI_MSKIAMSignIn(t *testing.T) {
	// Borrow the certificate for 127.0.0.1 from httptest.
	web := httptest.NewTLSServer(nil)
	defer web.Close()
	dir := t.TempDir()
	ca := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: web.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "events"), kfake.TLS(&tls.Config{Certificates: web.TLS.Certificates}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	var mechanism, payload atomic.Value
	cluster.ControlKey(int16(kmsg.SASLHandshake), func(req kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		mechanism.Store(req.(*kmsg.SASLHandshakeRequest).Mechanism)
		return req.ResponseKind(), nil, true
	})
	cluster.ControlKey(int16(kmsg.SASLAuthenticate), func(req kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		payload.Store(string(req.(*kmsg.SASLAuthenticateRequest).SASLAuthBytes))
		resp := req.ResponseKind().(*kmsg.SASLAuthenticateResponse)
		resp.SASLAuthBytes = []byte(`{"version":"2020_10_22","request-id":"1"}`)
		return resp, nil, true
	})

	t.Setenv("KAFKO_CONFIG_DIR", dir)
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(dir, "none"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "none"))
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDTEST")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "the-secret-key")
	t.Setenv("AWS_SESSION_TOKEN", "the-session-token")
	t.Setenv("AWS_REGION", "eu-west-1")
	out, stderr, err := runDiagnostics(t, cluster.ListenAddrs(), "", "-v", "--tls", "--tls-ca", ca, "--sasl-mechanism", "AWS_MSK_IAM", "topics", "list")
	if err != nil || !strings.Contains(out, "events") {
		t.Fatalf("%v %q %q", err, out, stderr)
	}
	sent, _ := payload.Load().(string)
	if mechanism.Load() != "AWS_MSK_IAM" || !strings.Contains(sent, "AKIDTEST/") || !strings.Contains(sent, `"user-agent":"kafko"`) {
		t.Errorf("mechanism %v, payload %q", mechanism.Load(), sent)
	}
	if strings.Contains(sent, "the-secret-key") {
		t.Error("the secret key was sent to the broker")
	}
	if stderr == "" || strings.Contains(stderr+out, "the-secret-key") || strings.Contains(stderr+out, "the-session-token") {
		t.Errorf("credentials in the diagnostics, or no diagnostics: %q", stderr)
	}
}
