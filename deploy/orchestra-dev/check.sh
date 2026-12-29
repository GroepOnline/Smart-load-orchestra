#!/usr/bin/env bash
# Prove the installed development runtime. Run on the host as root; prints no secrets.
set -euo pipefail
cd /opt/chefgroep/orchestra-dev/current
api=http://127.0.0.1:18790
fail() { echo "FAIL $*" >&2; exit 1; }
status() { curl -sS -m 5 -o /dev/null -w '%{http_code}' "$@"; }
# want <text> <what> <command...>: the command's output must contain text. The
# exit code is ignored: valkey-cli reports a refusal through both.
want() {
  local text=$1 what=$2 out; shift 2
  out=$("$@" 2>&1 </dev/null) || true
  [[ $out == *"$text"* ]] || fail "$what"
}
# vk <server|relay> <command...>: Valkey as that service's own user.
vk() {
  local file=/opt/chefgroep/orchestra-dev/secrets/$1.env user pass; shift
  user=$(sed -n 's/^CHEF_REDIS_ACL_USER=//p' "$file")
  pass=$(sed -n 's/^CHEF_REDIS_ACL_PASSWORD=//p' "$file")
  REDISCLI_AUTH=$pass docker compose exec -T -e REDISCLI_AUTH valkey valkey-cli --user "$user" "$@"
}

[ "$(status $api/readyz)" = 200 ] || fail readyz
want '"resource":"https://orchestra-dev.chefgroep.online","authorization_servers":["https://auth-dev.chefgroep.online"]' \
  "resource metadata" curl -sS -m 5 $api/.well-known/oauth-protected-resource
for path in control/systems control/jobs telemetry/events; do
  for header in "X-None: 1" "Authorization: Bearer invalid"; do
    code=$(status -H "$header" "$api/v1/$path")
    [ "$code" = 401 ] || fail "$path answered $code to '$header', want 401"
  done
done
[ "$(status $api/metrics)" = 404 ] || fail "metrics are public"
echo "ok   api: ready, metadata correct, anonymous and forged tokens refused"

want NOAUTH "default user can log in" docker compose exec -T valkey valkey-cli ping
for role in server relay; do
  want PONG "$role cannot log in" vk $role ping
  want NOPERM "$role may flush" vk $role flushall
  want NOPERM "$role may read config" vk $role config get maxmemory
done
want NOPERM "relay may read control config" vk relay hget '{cfg}:probe' x
echo "ok   valkey: default user off, roles limited"

key='{cfg}:deploy-check'
since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
want OK "write" vk server set "$key" "value-$$"
docker compose restart valkey >/dev/null 2>&1 </dev/null
docker compose up -d --wait --wait-timeout 60 >/dev/null 2>&1 </dev/null || fail "not healthy after store restart"
want "value-$$" "write lost over restart" vk server get "$key"
want 1 "cleanup" vk server del "$key"
[ "$(status $api/readyz)" = 200 ] || fail "not ready after store restart"
echo "ok   recovery: acknowledged write survived a store restart, api ready again"

sleep 12 # two maintenance intervals
logs=$(docker compose logs --no-log-prefix --since "$since" server relay 2>&1 </dev/null)
if grep -iE 'NOPERM|WRONGPASS|panic' <<<"$logs"; then
  fail "permission errors in the logs above"
fi
echo "ok   logs: no permission errors after two maintenance intervals"
