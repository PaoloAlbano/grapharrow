# Cypher compatibility

GraphArrow supports Cypher reads, writes and bounded traversals. See the
[query guide](cypher-v1.md) for syntax and examples.

## Traversal limits

Every variable-length relationship needs a finite upper bound. For example,
to find people up to three connections away, use a closed range.

```cypher
MATCH (a:Person {name: 'Ada'})-[:KNOWS*1..3]->(b:Person)
RETURN DISTINCT b.name AS name
```

| Pattern | Behavior |
| --- | --- |
| `[:KNOWS*3]` | Exactly three hops |
| `[:KNOWS*1..3]` | One to three hops |
| `[:KNOWS*0..3]` | Zero to three hops, including the starting node |
| `[:KNOWS*]`, `[:KNOWS*1..]` | Rejected because the upper bound is missing |

The default maximum is **10 hops per variable-length segment**. Set
`GRAPHARROW_CYPHER_MAX_VARIABLE_LENGTH_HOPS` to an integer from 1 to 10
to configure the limit. The [MCP read tool](mcp-interface-design.md#query-results-and-limits)
also limits the entire pattern chain to five hops by default.

## Other language limits

- Read subqueries can return values. Updating subqueries and
  `CALL ... IN TRANSACTIONS` are outside the supported subset.
- `UNION` and `UNION ALL` combine read queries. Use separate statements for writes.
- Procedure calls require a built-in or registered read procedure.
- Named time zones support years 1 through 9999.

See [read subqueries](cypher-v1.md#read-subqueries),
[query errors](cypher-v1.md#query-errors) and
[write visibility](transactions.md) for details.

## openCypher 2024.3 audit

The [latest audit on main](https://github.com/PaoloAlbano/grapharrow/actions/workflows/opencypher.yml)
reports results for the tested commit. In the audit of `5147e1b`, **3,864 of
3,896 scenarios passed (99.2%)**. All 32 rejected scenarios used a
variable-length relationship without an upper bound.

??? note "How to reproduce the audit"

    Run `make tck` from a source checkout with Python 3.12 and uv.
    The runner checks the pinned [openCypher 2024.3 scenarios](https://github.com/opencypher/openCypher/tree/2024.3/tck)
    through the embedded API. It counts expected errors as successes
    when they match the scenario. It excludes upstream `@ignore` cases.
    The workflow retains per-scenario outcomes and both commit IDs.

    The audit measures this test suite. For deployment-specific behavior,
    check the [interface contracts](transactions.md) and
    [storage backends](storage-backends.md).
