# Choose Native or Delta Lake

Start with **Native** for a local graph or a deployment with one writer.
Choose **Delta Lake** when multiple GraphArrow replicas need to write to
the same graph. Delta support is experimental.

## Compare the backends

| Requirement | Native | Delta Lake |
| --- | --- | --- |
| Local development | Default | Optional `delta` extra |
| Shared reads | Multiple readers | Multiple readers |
| Shared writes | One writer on object storage | Multiple writer replicas |
| Storage locations | Local, S3, Azure Blob, GCS | Local, S3, Azure Blob |
| Publication | Parquet files and a snapshot pointer | One Delta table and transaction log |

Both backends serve the same graph queries. Use a separate database
directory or object-storage prefix for each backend. Every replica
of a graph must use the same backend and location.

## Open a new graph

For Native, the default configuration is enough.

```python
from grapharrow import Database

db = Database("people-native")
db.initialize()
```

For Delta Lake, [install the delta extra](install.md) and select the backend
explicitly.

```python
from grapharrow import Database, GraphArrowSettings

db = Database("people-delta", settings=GraphArrowSettings(storage_backend="delta"))
db.initialize()
```

??? note "Running a server"

    Set `GRAPHARROW_STORAGE_BACKEND=native` or
    `GRAPHARROW_STORAGE_BACKEND=delta` before starting the HTTP or Bolt
    server. The default container image includes both backends.
    Follow the [local server guide](server.md)
    to set up credentials and start the services.

??? note "Multiple replicas and conflicting writes"

    On shared object storage, route Native writes to a single writer
    and send reads to read-only replicas. Local Native processes on
    the same host coordinate writes using a filesystem lock.

    Delta replicas publish through the same transaction log. Concurrent
    changes can conflict. Review [write conflicts and retries](../transactions.md#conflicts-and-lost-responses)
    and the [Delta storage requirements](../storage-backends.md#delta-lake-setup)
    before enabling multiple writers.

[Storage internals](../storage-backends.md){ .md-button }
[Deploy with Helm](../kubernetes.md#quickstart-on-a-single-pvc){ .md-button }
