---
hide:
  - navigation
  - toc
---

<div class="intro" markdown>
<div markdown>

# GraphArrow

Build a property graph in Python and query it with Cypher. GraphArrow stores
your data on disk using PyArrow and Parquet.

[Get started](getting-started/install.md){ .md-button .md-button--primary }
[Start a server](getting-started/server.md){ .md-button }

</div>
<div class="example" markdown>

<div class="graph" role="img" aria-label="Ada knows Lin">
  <span class="person">Ada</span>
  <span class="edge">KNOWS</span>
  <span class="person">Lin</span>
</div>

```text
MATCH (a)-[:KNOWS]->(b)
RETURN a.name, b.name
```

</div>
</div>

## Start with a local graph

<div class="paths" markdown>

-   **[Install GraphArrow](getting-started/install.md)**

    Set up Python with a release wheel or a source checkout.

-   **[Run your first query](getting-started/first-query.md)**

    Create two nodes, connect them and read the result.

-   **[Choose Native or Delta Lake](getting-started/storage.md)**

    Match your storage backend to the number of writers.

</div>

## Run GraphArrow as a service

<div class="paths" markdown>

-   **[Start a local server](getting-started/server.md)**

    Run the HTTP server and send a Cypher query with curl.

-   **[Connect ANA and Bolt](server-configuration.md)**

    Set up client credentials and verify all three interfaces.

-   **[Deploy with Helm](kubernetes.md#quickstart-on-a-single-pvc)**

    Install a single pod with persistent storage or configure replicas.

</div>
