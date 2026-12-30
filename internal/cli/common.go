package cli

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/darioajr/kafko/internal/config"
	"github.com/darioajr/kafko/internal/kafka"
	"github.com/spf13/cobra"
	"github.com/twmb/franz-go/pkg/kadm"
)

// resolveClientOptions merges global flags on top of the active profile.
// Flags take precedence over profile values; profile values are the fallback.
func resolveClientOptions() (kafka.ClientOptions, error) {
	cfg, err := config.Load(globalOpts.ConfigDir)
	if err != nil {
		return kafka.ClientOptions{}, err
	}
	prof, err := cfg.Resolve(globalOpts.Profile)
	if err != nil {
		return kafka.ClientOptions{}, err
	}
	// A shared Rust profile can request OpenSSL without setting tls=true.
	if prof.TLSOpenSSL {
		return kafka.ClientOptions{}, errors.New("tls_openssl requires a system OpenSSL backend unavailable in this build")
	}
	return kafka.ClientOptions{
		Brokers:  pickStrings(globalOpts.Brokers, prof.Brokers),
		ClientID: prof.ClientID,
		Auth: kafka.AuthOptions{
			TLSFIPS:           globalOpts.TLSFIPS || prof.TLSFIPS,
			OAuthTokenFile:    pickString(globalOpts.OAuthTokenFile, prof.OAuthTokenFile),
			OAuthTokenURL:     pickString(globalOpts.OAuthTokenURL, prof.OAuthTokenURL),
			OAuthScope:        pickString(globalOpts.OAuthScope, prof.OAuthScope),
			OAuthCAFile:       pickString(globalOpts.OAuthCAFile, prof.OAuthCAFile),
			KerberosService:   pickString(globalOpts.KerberosService, prof.KerberosService),
			KerberosKeytab:    pickString(globalOpts.KerberosKeytab, prof.KerberosKeytab),
			KerberosPrincipal: pickString(globalOpts.KerberosPrincipal, prof.KerberosPrincipal),

			TLS:           globalOpts.TLS || prof.TLS,
			TLSCAFile:     pickString(globalOpts.TLSCA, prof.TLSCAFile),
			TLSCertFile:   pickString(globalOpts.TLSCert, prof.TLSCertFile),
			TLSKeyFile:    pickString(globalOpts.TLSKey, prof.TLSKeyFile),
			TLSInsecure:   globalOpts.TLSInsecure || prof.TLSInsecure,
			SASLMechanism: pickString(globalOpts.SASLMechanism, prof.SASLMechanism),
			SASLUsername:  pickString(globalOpts.SASLUsername, prof.SASLUsername),
			SASLPassword:  pickString(globalOpts.SASLPassword, prof.SASLPassword),
			AWSProfile:    pickString(globalOpts.AWSProfile, prof.AWSProfile),
		},
	}, nil
}

func pickString(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func pickStrings(a, b []string) []string {
	if len(a) > 0 {
		return a
	}
	return b
}

func signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

func adminContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), time.Duration(globalOpts.Timeout)*time.Second)
}

// newAdminClient builds a *kadm.Client and a closer for the underlying kgo client.
func newAdminClient(cmd *cobra.Command) (*kadm.Client, func(), error) {
	clientOpts, err := clientOptions(cmd)
	if err != nil {
		return nil, nil, err
	}
	c, err := kafka.NewClient(clientOpts)
	if err != nil {
		return nil, nil, err
	}
	return kadm.NewClient(c), c.Close, nil
}
