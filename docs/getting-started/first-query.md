# Run your first query

Create a graph with two people and one directed relationship. This example
uses the embedded Python API and a temporary directory on your computer.

## Create and read a graph

Save this example as `first_query.py`.

```python
from tempfile import TemporaryDirectory

from grapharrow import Database

with TemporaryDirectory() as path:
    db = Database(path)
    db.initialize()

    create = """
    CREATE (:Person {name: 'Ada'})
        -[:KNOWS]->(:Person {name: 'Lin'})
    """
    match = """
    MATCH (a:Person)-[:KNOWS]->(b:Person)
    RETURN a.name AS source,
           b.name AS target
    """
    with db.write_transaction() as session:
        session.query(create)

    with db.read_transaction() as session:
        print(session.query(match).rows)
```

Run `python first_query.py` in your activated environment. From a source
checkout, run `uv run --locked --no-dev python first_query.py`.

## Check the result

```text
({'source': 'Ada', 'target': 'Lin'},)
```

The arrow in the pattern follows the outgoing `KNOWS` relationship from
Ada to Lin. Each row is a dictionary keyed by the names in `RETURN`.

??? tip "Keep the graph on disk"

    Use a dedicated directory such as `Database("people-db")` instead of the
    temporary directory. Initialize it once and run the creation statement
    once. Each subsequent `CREATE` adds new nodes and a relationship.

    To reopen the graph, instantiate `Database("people-db")` and use the read
    session from the example. See [embedded sessions](../transactions.md#embedded-context-managers)
    for details on write visibility.

??? example "Find the people known by a specific person"

    Inside the read session, pass the name as a query parameter.

    ```python
    result = session.query(
        "MATCH (a:Person {name: $name})-[:KNOWS]->(b:Person) "
        "RETURN b.name AS friend",
        {"name": "Ada"},
    )
    print(result.rows)
    ```

[Start a server](server.md){ .md-button .md-button--primary }
[Choose storage](storage.md){ .md-button }
[Explore Cypher](../cypher-v1.md){ .md-button }
