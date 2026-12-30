// Package kafka wraps franz-go with the option set kafko exposes on the CLI.
package kafka

import (
	"crypto/fips140"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// AuthOptions controls TLS and SASL credentials. Zero value disables both.
// For mTLS, TLSCertFile and TLSKeyFile must be set together.
// SASLPassword falls back to the KAFKO_SASL_PASSWORD environment variable when empty.
type AuthOptions struct {
	TLSFIPS           bool
	OAuthTokenFile    string
	OAuthTokenURL     string
	OAuthScope        string
	OAuthCAFile       string
	KerberosService   string
	KerberosKeytab    string
	KerberosPrincipal string
	TLS               bool
	TLSCAFile         string
	TLSCertFile       string
	TLSKeyFile        string
	TLSInsecure       bool
	AWSProfile        string // shared AWS profile for AWS_MSK_IAM

	SASLMechanism string // PLAIN, SCRAM, OAUTHBEARER, GSSAPI or AWS_MSK_IAM
	SASLUsername  string
	SASLPassword  string
}

// ClientOptions is the input to NewClient. ExtraOpts is appended last and
// can override any kgo.Opt set via the Brokers/ClientID/Auth fields.
type ClientOptions struct {
	Brokers   []string
	ClientID  string // defaults to "kafko"
	Auth      AuthOptions
	Logger    kgo.Logger // nil disables client logs
	ExtraOpts []kgo.Opt
}

// NewClient builds a *kgo.Client from kafko's option set. Returns an error
// when Brokers is empty, when SASL credentials are incomplete, or when TLS
// material fails to load.
func NewClient(opts ClientOptions) (*kgo.Client, error) {
	if len(opts.Brokers) == 0 {
		return nil, errors.New("no brokers configured (use --brokers or a profile)")
	}

	clientID := opts.ClientID
	if clientID == "" {
		clientID = "kafko"
	}

	kopts := []kgo.Opt{
		kgo.SeedBrokers(opts.Brokers...),
		kgo.ClientID(clientID),
	}

	tlsCfg, err := buildTLS(opts.Auth)
	if err != nil {
		return nil, fmt.Errorf("tls: %w", err)
	}
	if tlsCfg != nil {
		kopts = append(kopts, kgo.DialTLSConfig(tlsCfg))
	}

	saslMech, err := buildSASL(opts.Auth)
	if err != nil {
		return nil, fmt.Errorf("sasl: %w", err)
	}
	if saslMech != nil {
		kopts = append(kopts, kgo.SASL(saslMech))
	}

	if opts.Logger != nil {
		kopts = append(kopts, kgo.WithLogger(opts.Logger))
	}
	kopts = append(kopts, opts.ExtraOpts...)

	return kgo.NewClient(kopts...)
}

func (a AuthOptions) tlsEnabled() bool {
	return a.TLS || a.TLSFIPS || a.TLSCAFile != "" || a.TLSCertFile != "" || a.TLSKeyFile != ""
}

func buildTLS(a AuthOptions) (*tls.Config, error) {
	if a.TLSFIPS {
		if a.TLSInsecure || !fips140.Enabled() || fips140.Version() == "latest" {
			return nil, errors.New("--tls-fips requires certificate verification and an active frozen Go FIPS module (make enterprise)")
		}
		if a.SASLMechanism == "GSSAPI" {
			return nil, errors.New("GSSAPI is outside the supported --tls-fips policy")
		}
	}
	if !a.tlsEnabled() {
		return nil, nil
	}
	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: a.TLSInsecure,
	}
	if a.TLSCAFile != "" {
		ca, err := os.ReadFile(a.TLSCAFile)
		if err != nil {
			return nil, fmt.Errorf("read ca: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(ca) {
			return nil, errors.New("invalid CA certificate")
		}
		cfg.RootCAs = pool
	}
	if a.TLSCertFile != "" || a.TLSKeyFile != "" {
		if a.TLSCertFile == "" || a.TLSKeyFile == "" {
			return nil, errors.New("both --tls-cert and --tls-key are required for mTLS")
		}
		cert, err := tls.LoadX509KeyPair(a.TLSCertFile, a.TLSKeyFile)
		if err != nil {
			return nil, fmt.Errorf("load keypair: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

func buildSASL(a AuthOptions) (sasl.Mechanism, error) {
	if a.SASLMechanism != "OAUTHBEARER" && (a.OAuthTokenURL != "" || a.OAuthTokenFile != "" || a.OAuthScope != "" || a.OAuthCAFile != "") {
		return nil, errors.New("OAuth settings require OAUTHBEARER")
	}
	if a.SASLMechanism != "GSSAPI" && (a.KerberosService != "" || a.KerberosKeytab != "" || a.KerberosPrincipal != "") {
		return nil, errors.New("kerberos settings require GSSAPI")
	}
	if a.SASLMechanism != mskIAM && a.AWSProfile != "" {
		return nil, errors.New("AWS profile requires " + mskIAM)
	}
	switch a.SASLMechanism {
	case mskIAM:
		return buildMSKIAM(a)
	case "OAUTHBEARER":
		return buildOAuth(a)
	case "GSSAPI":
		return buildKerberos(a)
	case "":
		return nil, nil
	}
	if a.SASLUsername == "" {
		return nil, errors.New("--sasl-username is required when SASL is enabled")
	}
	password := a.SASLPassword
	if password == "" {
		password = os.Getenv("KAFKO_SASL_PASSWORD")
	}
	switch a.SASLMechanism {
	case "PLAIN":
		return plain.Auth{User: a.SASLUsername, Pass: password}.AsMechanism(), nil
	case "SCRAM-SHA-256":
		return scram.Auth{User: a.SASLUsername, Pass: password}.AsSha256Mechanism(), nil
	case "SCRAM-SHA-512":
		return scram.Auth{User: a.SASLUsername, Pass: password}.AsSha512Mechanism(), nil
	default:
		return nil, fmt.Errorf("unsupported SASL mechanism %q (use PLAIN|SCRAM-SHA-256|SCRAM-SHA-512|OAUTHBEARER|GSSAPI|AWS_MSK_IAM)", a.SASLMechanism)
	}
}
