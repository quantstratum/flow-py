# flow-py

Read only async Python client for the QuantStratum Flow data API.

**Status: base only.** Flow has no public API yet, so this package has no operations. It holds the
parts that do not depend on the contract. It will pin the commit of the Flow contract once that exists.

| Module | Content |
| --- | --- |
| `numbers` | Exact decimals from JSON strings. Never a float. |
| `markets` | Market keys with exact case, encoded as one path segment. |
| `window` | UTC milliseconds and half open windows `[from, to)`. |
| `errors` | Typed errors. |
| `http` | GET with a deadline, bounded retries, a size limit and a redacted key. |
| `pages` | Iteration over opaque cursors. |

Provisional until the contract: the `Authorization: Bearer` header, the statuses that are retried,
the fields of an error and the fixture format in `tests/fixtures/provisional`.

There are no orders, wallets, signing or paper trading. The key travels only in a header.

Run `make pre-push` for every check. Publication and licence are not decided.
