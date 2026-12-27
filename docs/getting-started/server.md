# Start a local server

Run GraphArrow on your computer and send a Cypher query over HTTP.
This walkthrough uses Native storage and a REST bearer token.

## Start HTTP

After [installation](install.md), run these commands from the directory
containing `.venv` on macOS or Linux.

```bash
source .venv/bin/activate
umask 077
mkdir -p .local-secrets
token=.local-secrets/rest.token
if [ ! -f "$token" ]; then
  python - > "$token" <<'PY'
import secrets
print(secrets.token_urlsafe(32))
PY
fi
GRAPHARROW_SERVER_AUTH_TOKEN=$(cat "$token")
export GRAPHARROW_SERVER_AUTH_TOKEN
grapharrow-server --path ./people-db \
  --no-ana
```

The server listens on `127.0.0.1:8000` and creates the database if needed.
Leave this terminal open. The next launch reuses the saved token.

## Send a query

In another terminal, open the same directory and check that the server is ready.

```bash
curl -fsS http://127.0.0.1:8000/v1/health
```

Send a query with the token from the first step.

```bash
curl -fsS http://127.0.0.1:8000/v1/query \
  -H "Authorization: Bearer $(cat .local-secrets/rest.token)" \
  -H "Content-Type: application/json" \
  -d '{"query":"RETURN 1 AS value"}'
```

Look for `"rows":[{"value":1}]` inside `data`. Press **Ctrl+C** in the
server terminal to stop it. The graph remains in `people-db`.

??? note "Use an existing graph"

    Pass its directory to `--path`. For Delta Lake, install the `delta`
    extra and set `GRAPHARROW_STORAGE_BACKEND=delta` before starting
    the server. See [storage selection](storage.md).

??? note "Enable ANA or start Bolt"

    The command above uses `--no-ana` for a REST-only example. For ANA,
    configure `ANA_AUTH_FILE` with a client key and omit `--no-ana`.
    Bolt runs as a second process with its own token. Use the
    [authenticated setup](../server-configuration.md#prepare-a-local-configuration)
    for both interfaces.

## Other deployment options

[Docker](../server-configuration.md#docker){ .md-button }
[Helm on Kubernetes](../kubernetes.md#quickstart-on-a-single-pvc){ .md-button }
[Server settings](../server-configuration.md#configuration-and-network-access){ .md-button }
