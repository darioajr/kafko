package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/sasl"
)

const mskHost = "b-1.example.abc123.c2.kafka.eu-west-1.amazonaws.com:9098"

// isolateAWS hides the credentials of the machine that runs the tests.
func isolateAWS(t *testing.T, sharedConfig string) {
	t.Helper()
	for _, kv := range os.Environ() {
		if name, _, _ := strings.Cut(kv, "="); strings.HasPrefix(name, "AWS_") {
			t.Setenv(name, "")
			os.Unsetenv(name)
		}
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "config")
	if err := os.WriteFile(path, []byte(sharedConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", path)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "none"))
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
}

func mskAuth() AuthOptions { return AuthOptions{TLS: true, SASLMechanism: mskIAM} }

func mskMechanism(t *testing.T, a AuthOptions) sasl.Mechanism {
	t.Helper()
	m, err := buildSASL(a)
	if err != nil {
		t.Fatal(err)
	}
	if m.Name() != "AWS_MSK_IAM" {
		t.Fatalf("mechanism %s", m.Name())
	}
	return m
}

func signIn(t *testing.T, m sasl.Mechanism, host string) (map[string]string, string) {
	t.Helper()
	_, msg, err := m.Authenticate(context.Background(), host)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]string
	if err := json.Unmarshal(msg, &fields); err != nil {
		t.Fatal(err)
	}
	return fields, string(msg)
}

func TestMSKIAM_Environment(t *testing.T) {
	isolateAWS(t, "")
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDENV")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "env-secret")
	t.Setenv("AWS_SESSION_TOKEN", "env-token")
	fields, raw := signIn(t, mskMechanism(t, mskAuth()), mskHost)
	if !strings.HasPrefix(fields["x-amz-credential"], "AKIDENV/") || !strings.HasSuffix(fields["x-amz-credential"], "/eu-west-1/kafka-cluster/aws4_request") {
		t.Errorf("credential %q", fields["x-amz-credential"])
	}
	if fields["x-amz-security-token"] != "env-token" || fields["action"] != "kafka-cluster:Connect" || fields["x-amz-signature"] == "" {
		t.Errorf("fields %v", fields)
	}
	if strings.Contains(raw, "env-secret") {
		t.Error("the secret key was sent")
	}

	// Custom DNS names need the region from the environment.
	m := mskMechanism(t, mskAuth())
	if _, _, err := m.Authenticate(context.Background(), "kafka.internal:9098"); err == nil || !strings.Contains(err.Error(), "region") {
		t.Errorf("got %v", err)
	}
	t.Setenv("AWS_REGION", "sa-east-1")
	if fields, _ := signIn(t, m, "kafka.internal:9098"); !strings.Contains(fields["x-amz-credential"], "/sa-east-1/") {
		t.Errorf("credential %q", fields["x-amz-credential"])
	}
}

func TestMSKIAM_SharedProfile(t *testing.T) {
	isolateAWS(t, "[default]\naws_access_key_id=AKIDDEFAULT\naws_secret_access_key=x\n[profile other]\naws_access_key_id=AKIDOTHER\naws_secret_access_key=y\n")
	for profile, want := range map[string]string{"": "AKIDDEFAULT/", "other": "AKIDOTHER/"} {
		a := mskAuth()
		a.AWSProfile = profile
		if fields, _ := signIn(t, mskMechanism(t, a), mskHost); !strings.HasPrefix(fields["x-amz-credential"], want) {
			t.Errorf("profile %q: credential %q", profile, fields["x-amz-credential"])
		}
	}
	a := mskAuth()
	a.AWSProfile = "missing"
	if _, err := buildSASL(a); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Errorf("got %v", err)
	}
}

func TestMSKIAM_RenewsExpiringCredentials(t *testing.T) {
	isolateAWS(t, "")
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := calls.Add(1)
		expires := time.Now().Add(time.Hour)
		if n == 1 {
			expires = time.Now().Add(time.Second)
		}
		fmt.Fprintf(w, `{"AccessKeyId":"AKID%d","SecretAccessKey":"s","Token":"t","Expiration":%q}`, n, expires.UTC().Format(time.RFC3339))
	}))
	defer srv.Close()
	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", srv.URL)
	m := mskMechanism(t, mskAuth())
	time.Sleep(1100 * time.Millisecond)
	for range 3 {
		if fields, _ := signIn(t, m, mskHost); !strings.HasPrefix(fields["x-amz-credential"], "AKID2/") {
			t.Fatalf("credential %q", fields["x-amz-credential"])
		}
	}
	if n := calls.Load(); n != 2 {
		t.Errorf("fetched credentials %d times, want 2", n)
	}
}

func TestMSKIAM_WebIdentity(t *testing.T) {
	isolateAWS(t, "")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.FormValue("Action") != "AssumeRoleWithWebIdentity" || r.FormValue("WebIdentityToken") != "jwt" {
			http.Error(w, "unexpected", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/xml")
		fmt.Fprintf(w, `<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>AKIDWEB</AccessKeyId><SecretAccessKey>s</SecretAccessKey><SessionToken>t</SessionToken><Expiration>%s</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>`,
			time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
	}))
	defer srv.Close()
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("jwt"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", token)
	t.Setenv("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/kafko")
	t.Setenv("AWS_REGION", "eu-west-1")
	t.Setenv("AWS_ENDPOINT_URL_STS", srv.URL)
	if fields, _ := signIn(t, mskMechanism(t, mskAuth()), mskHost); !strings.HasPrefix(fields["x-amz-credential"], "AKIDWEB/") {
		t.Errorf("credential %q", fields["x-amz-credential"])
	}
}

func TestMSKIAM_Errors(t *testing.T) {
	isolateAWS(t, "[profile leaky]\ncredential_process = echo not-json-secret-output\n[profile failing]\ncredential_process = false\n")
	for want, change := range map[string]func(*AuthOptions){
		"requires verified TLS":   func(a *AuthOptions) { a.TLS = false },
		"requires verified TLS ":  func(a *AuthOptions) { a.TLSInsecure = true },
		"remove the SASL":         func(a *AuthOptions) { a.SASLUsername = "u" },
		"get AWS credentials":     func(*AuthOptions) {},
		"credential_process":      func(a *AuthOptions) { a.AWSProfile = "leaky" },
		"credential_process ":     func(a *AuthOptions) { a.AWSProfile = "failing" },
		"AWS profile requires":    func(a *AuthOptions) { a.SASLMechanism, a.AWSProfile = "PLAIN", "x" },
		"unsupported SASL mechan": func(a *AuthOptions) { a.SASLMechanism, a.SASLUsername = "aws_msk_iam", "u" },
	} {
		a := mskAuth()
		change(&a)
		_, err := buildSASL(a)
		if err == nil || !strings.Contains(err.Error(), strings.TrimSpace(want)) {
			t.Errorf("got %v, want %q", err, want)
		} else if strings.Contains(err.Error(), "secret-output") {
			t.Errorf("error exposes credential_process output: %v", err)
		}
	}
}
