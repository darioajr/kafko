package kafka

import (
	"context"
	"errors"
	"os"
	"strings"

	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/oauth"
)

type tokenSource func(context.Context) (string, error)

func buildOAuth(a AuthOptions) (sasl.Mechanism, error) {
	if !a.tlsEnabled() || a.TLSInsecure {
		return nil, errors.New("OAUTHBEARER requires verified TLS")
	}
	var get tokenSource
	switch {
	case a.OAuthTokenURL != "":
		if a.OAuthTokenFile != "" {
			return nil, errors.New("choose one OAuth token source")
		}
		var err error
		get, err = oidcSource(a)
		if err != nil {
			return nil, err
		}
	case a.OAuthCAFile != "" || a.OAuthScope != "":
		return nil, errors.New("OAuth scope and CA require --oauth-token-url")
	case a.OAuthTokenFile != "":
		get = func(context.Context) (string, error) {
			b, err := os.ReadFile(a.OAuthTokenFile)
			if err != nil {
				return "", errors.New("cannot read OAuth token file")
			}
			return strings.TrimRight(string(b), "\r\n"), nil
		}
	default:
		if os.Getenv("KAFKO_OAUTH_TOKEN") == "" {
			return nil, errors.New("set KAFKO_OAUTH_TOKEN, --oauth-token-file or --oauth-token-url")
		}
		get = func(context.Context) (string, error) { return os.Getenv("KAFKO_OAUTH_TOKEN"), nil }
	}
	return oauth.Oauth(func(ctx context.Context) (oauth.Auth, error) {
		tok, err := get(ctx)
		if err != nil {
			return oauth.Auth{}, err
		}
		if tok == "" || strings.IndexFunc(tok, func(r rune) bool { return r < 33 || r > 126 }) >= 0 {
			return oauth.Auth{}, errors.New("invalid OAuth bearer token")
		}
		return oauth.Auth{Token: tok}, nil
	}), nil
}
