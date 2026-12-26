#!/usr/bin/env bash
# Isolated MIT Kerberos realm. All state, including the stash, is disposable.
set -euo pipefail
umask 077
tmp=$(mktemp -d)
trap 'if [[ -n ${pid:-} ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" || true; fi; rm -rf "$tmp"' EXIT
export KRB5_CONFIG="$tmp/krb5.conf" KRB5_KDC_PROFILE="$tmp/kdc.conf" KRB5CCNAME="FILE:$tmp/tickets"
port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])')
cat > "$KRB5_CONFIG" <<CONF
[libdefaults]
 default_realm = KAFKO.TEST
 dns_lookup_kdc = false
 udp_preference_limit = 1
[realms]
 KAFKO.TEST = {
  kdc = 127.0.0.1:$port
 }
CONF
cat > "$KRB5_KDC_PROFILE" <<CONF
[kdcdefaults]
 kdc_listen = 127.0.0.1:$port
 kdc_tcp_listen = 127.0.0.1:$port
[realms]
 KAFKO.TEST = {
  database_name = $tmp/principal
  key_stash_file = $tmp/stash
  acl_file = $tmp/kadm5.acl
  admin_keytab = $tmp/kadm5.keytab
 }
CONF
master=$(openssl rand -hex 24)
printf '%s\n%s\n' "$master" "$master" | kdb5_util create -s -r KAFKO.TEST
kadmin.local -q 'addprinc -randkey app@KAFKO.TEST'
kadmin.local -q 'addprinc -randkey kafka/broker.kafko.test@KAFKO.TEST'
kadmin.local -q "ktadd -k $tmp/client.keytab app@KAFKO.TEST"
krb5kdc -n -P "$tmp/kdc.pid" >"$tmp/log" 2>&1 &
pid=$!
for _ in {1..20}; do
  if kinit -k -t "$tmp/client.keytab" app@KAFKO.TEST; then break; fi
  sleep .2
done
klist -s
KAFKO_TEST_KEYTAB="$tmp/client.keytab" go test -tags enterprise -count=1 -timeout 45s ./internal/kafka -run TestKerberosKDC -v
