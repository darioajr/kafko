//go:build enterprise

package kafka

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/jcmturner/gokrb5/v8/client"
	"github.com/jcmturner/gokrb5/v8/config"
	"github.com/jcmturner/gokrb5/v8/credentials"
	"github.com/jcmturner/gokrb5/v8/keytab"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/kerberos"
)

func buildKerberos(a AuthOptions) (sasl.Mechanism, error) {
	path := os.Getenv("KRB5_CONFIG")
	if path == "" {
		path = "/etc/krb5.conf"
	}
	service := a.KerberosService
	if service == "" {
		service = "kafka"
	}
	principal := a.KerberosPrincipal
	if principal == "" {
		principal = a.SASLUsername
	}
	user, realm, _ := strings.Cut(principal, "@")
	if a.KerberosKeytab != "" && (user == "" || realm == "") {
		return nil, errors.New("--kerberos-keytab requires --kerberos-principal name@REALM")
	}
	cache := os.Getenv("KRB5CCNAME")
	if cache == "" {
		cache = fmt.Sprintf("/tmp/krb5cc_%d", os.Getuid())
	}
	if a.KerberosKeytab == "" && strings.Contains(cache, ":") && !strings.HasPrefix(cache, "FILE:") {
		return nil, errors.New("KRB5CCNAME must be a FILE cache or path")
	}
	// Each SASL session loads fresh credentials. franz-go destroys this
	// non-persistent client after obtaining the broker service ticket.
	return kerberos.Kerberos(func(context.Context) (kerberos.Auth, error) {
		cfg, err := config.Load(path)
		if err != nil {
			return kerberos.Auth{}, errors.New("cannot load Kerberos configuration")
		}
		auth := kerberos.Auth{Service: service}
		if a.KerberosKeytab != "" {
			kt, err := keytab.Load(a.KerberosKeytab)
			if err != nil {
				return kerberos.Auth{}, errors.New("cannot load Kerberos keytab")
			}
			auth.Client = client.NewWithKeytab(user, realm, kt, cfg)
		} else {
			cc, err := credentials.LoadCCache(strings.TrimPrefix(cache, "FILE:"))
			if err != nil {
				return kerberos.Auth{}, errors.New("cannot load Kerberos FILE cache")
			}
			if principal != "" && (user != cc.GetClientPrincipalName().PrincipalNameString() || (realm != "" && realm != cc.GetClientRealm())) {
				return kerberos.Auth{}, errors.New("cache principal does not match the configured principal")
			}
			auth.Client, err = client.NewFromCCache(cc, cfg)
			if err != nil {
				return kerberos.Auth{}, errors.New("cannot initialize Kerberos from cache")
			}
		}
		return auth, nil
	}), nil
}
