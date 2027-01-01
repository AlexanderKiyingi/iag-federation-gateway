# iag-federation-gateway

Central **sync and conflict resolution** for federated IAG deployments.

Edge deployments (depot nodes, POS terminals, field apps) keep working without
connectivity: they capture and mutate records locally, then push them here when
the link returns. Because two nodes can edit the same record during the same
offline window, sync is not a copy — it is a **merge with an explicit conflict
policy**. That arbitration is what this service exists to do.

Headless Go/Gin JSON API — no bundled UI.

## How it works

```
 node A (offline edits) ──┐
                          ├──POST /v1/sync/push──▶ [ arbitrate ] ──▶ federation_resources
 node B (offline edits) ──┘                              │              (authoritative)
                                                         │
                                                         ├──▶ federation_log (cursor)
                                                         │        │
                                                         │        └──GET /v1/sync/pull──▶ other nodes
                                                         │
                                                         └──▶ federation_conflicts (parked)
```

- **Authoritative state** — one row per federated record, keyed by
  `(resourceType, resourceId)`, carrying a `revision` that increments on every
  applied change.
- **Conflict detection** — every change declares the `baseRevision` the node
  believed it was editing. Equal to the current revision means a clean
  fast-forward; anything else means someone got there first.
- **Replication order** — `federation_log.cursor` is a database sequence, not a
  timestamp. Edge clocks drift, so ordering is assigned centrally and nodes pull
  "everything after cursor N".
- **Idempotency** — each change carries a node-generated `changeId`. A resend
  after a lost acknowledgement returns `duplicate` instead of applying twice.
- **Events** — `federation.change.applied`, `federation.conflict.detected`,
  `federation.conflict.resolved`, `federation.node.registered` on
  `iag.operations`, written through a transactional outbox so a change and its
  announcement commit together.

### What it deliberately does not do

It has no idea what a delivery note or a stock count *is*. Payloads are opaque
JSON; domain services keep ownership of meaning and this service owns only
convergence. It therefore cannot validate business rules — a node pushing
nonsense gets it stored faithfully.

It is also not a message broker or an API gateway: nothing routes *through* it
to another service.

## Conflict policy per resource type

Each resource type has its own policy, kept in code as a reviewable Go map:
`DefaultPolicies` in [`internal/federation/policy.go`](internal/federation/policy.go).
A change for a type that is not in the table is **rejected** with a reason that
names the type. The table is checked at boot and by the test suite.

| Resource type | Strategy | Schema versions |
|---|---|---|
| `payment` | `manual` | 1 |
| `approval` | `manual` | 1 |
| `note` | `last_write_wins` | 1 |
| `measurement` | `last_write_wins` | 1 |

The strategies:

| Strategy | Behaviour | Use when |
|---|---|---|
| `last_write_wins` | Later edit stamp wins; **ties keep the server** so the result does not depend on arrival order | Notes, readings, measurements |
| `server_wins` | Always keep the central record, reject the node's change | The centre owns the record |
| `node_wins` | Always apply the node's change | The edge is the system of record (e.g. physical stock counts) |
| `manual` | Park every conflict for a human; nothing is lost and nothing is guessed | Money and approvals |

**Adding a type:** add one line to `DefaultPolicies` in a PR, e.g.
`"stock_count": {Strategy: models.StrategyNodeWins, Versions: []int{1}},`.
Pick the strategy by what a wrong automatic merge would cost.

`CONFLICT_STRATEGY` is retired. If it is still set, the service logs a warning
and ignores it.

### Schema versions

Each change may carry `schemaVersion` (omitted means `1`). A version the type
does not accept is **held, never final**, because a site's data would be lost:

- newer than the gateway accepts: `server_behind` (the gateway needs upgrading);
- older, with no translator for it: `upgrade_required` (the node needs upgrading).

Like a seq gap, nothing is recorded and the seq is not used up, so this change
and every later one from the node wait. The node keeps them queued and resends
them; the same `changeId` is processed normally once the version is accepted
(by a node upgrade, a gateway upgrade, or a new translator).

An older version is let through if the type has a
`Translator` that up-converts it (`NoopTranslator` relabels an old version
whose shape still fits; `TranslatorFunc` converts it). When a type's payload
changes shape, add the new version to `Versions` and either add a translator
for the old one or drop it.

Two refinements apply regardless of strategy:

- A node re-pushing against **its own** already-superseded revision is a
  straggler, not a two-writer conflict — it is discarded without raising a
  conflict for a human.
- A change naming a `baseRevision` for a resource the centre has never seen is
  **not** treated as a fresh insert. That means state diverged, so it goes
  through conflict handling.

## API

All `/v1` routes require a Bearer token with `aud=iag.federation-gateway`.

| Method | Path | Permission |
|---|---|---|
| `GET` | `/v1/status` | `federation.view` |
| `POST` | `/v1/nodes/register` | `federation.sync` |
| `GET` | `/v1/nodes`, `/v1/nodes/:nodeId` | `federation.view` |
| `PATCH` | `/v1/nodes/:nodeId/status` | `federation.manage` |
| `DELETE` | `/v1/nodes/:nodeId/owner` | `federation.manage` |
| `GET` | `/v1/nodes/:nodeId/scope` | `federation.view` |
| `PUT` | `/v1/nodes/:nodeId/scope` | `federation.manage` |
| `PUT` | `/v1/nodes/:nodeId/seq` | `federation.manage` |
| `POST` | `/v1/sync/push` | `federation.sync` |
| `GET` | `/v1/sync/pull?nodeId=&cursor=&limit=&wait=` | `federation.sync` |
| `POST` | `/v1/sync/ack` | `federation.sync` |
| `GET` | `/v1/resources/:type/:id` | `federation.view` |
| `GET` | `/v1/conflicts?state=pending` | `federation.view` |
| `POST` | `/v1/conflicts/:id/resolve` | `federation.resolve` |

`federation.sync` is deliberately separate from `federation.manage`: an edge
node's service account must push and pull continuously but must never be able
to suspend a sibling node or rewrite the conflict policy.

`/`, `/health`, `/healthz` and `/ready` are public probe paths.

### Node binding

A node is bound to the principal that first registers it: the token's client
id for a service account (`client:<client_id>`), otherwise its subject
(`sub:<subject>`). The binding is stored as `ownerPrincipal` on the node.

- `POST /v1/nodes/register` binds an unregistered or unbound node to the
  caller, and is a heartbeat for the owner. A node bound to someone else is
  refused with `403` and left unchanged.
- `POST /v1/sync/push`, `GET /v1/sync/pull` and `POST /v1/sync/ack` treat
  `nodeId` as a claim: it must name a registered node bound to the caller, or
  the call is refused (`404` unknown node, `403` unbound or someone else's).
  `nodeId` is required on pull.
- No permission bypasses this — not `federation.manage`, not staff or
  superuser. Acting as a node is a question of identity, not privilege.
- When a node's credentials change, an operator clears the binding with
  `DELETE /v1/nodes/:nodeId/owner` (`federation.manage`); the node's next
  registration binds it to the new credentials. Status, cursor and history are
  kept.
- Nodes registered before binding existed (migration `0002_node_owner`) are
  unbound: they cannot sync until they register again, and the first caller to
  register one binds it. Check `GET /v1/nodes` for `ownerPrincipal: ""` rows
  after migrating if that window matters.
- A verified token with neither a subject nor a client id cannot register or
  sync (`403`).

**Site-node tokens.** iag-authentication issues each enrolled site node a
token with `node_id` (e.g. `DEPOT-1`) and `site` (e.g. `KAM-01`) claims
(`internal/platformauth.NodeClaims`).

- With `node_id`, register, push, pull and ack must name exactly that node; any
  other `nodeId` gets `403`. The ownership binding above still applies too.
- With `site`, registration records it on the node (`site`) and writes it as
  the node's **claim** scope row (`source: "claim"`), replacing an earlier
  claim row. Operator rows from the scope PUT have `source: "admin"` and are
  never touched by registration; the PUT replaces only admin rows.
- A pull with a `site` claim sees that site plus the operator's admin rows,
  nothing else: a claim row left over for another site is ignored.
- Tokens without `node_id` (admins, existing service clients) behave as before,
  and a pull without a `site` claim uses every scope row.

### Node scope

A node receives on pull only the changes for its own scope. Its scope is a set
of `(key, value)` rows in `federation_node_scope`, e.g. `site=KAM-01`, set by an
operator:

```http
PUT /v1/nodes/depot-kam-01/scope
{"scope": [{"key": "site", "value": "KAM-01"}]}
```

The list replaces the node's scope; `[]` clears it. A change is delivered to a
node when **any** of the change's scope tags matches one of the node's rows. A
row with value `*` matches every value of its key (`site=*` sees all sites). A
node with no scope rows receives nothing.

Every pushed change must carry scope tags (`"scope": {"site": "KAM-01"}`);
a change without them is rejected, because it could never be delivered.

### Push

```json
{
  "nodeId": "depot-kla-01",
  "changes": [
    {
      "changeId": "3f1c…",
      "seq": 42,
      "resourceType": "measurement",
      "resourceId": "moisture-77",
      "op": "upsert",
      "baseRevision": 4,
      "schemaVersion": 1,
      "scope": {"site": "KAM-01"},
      "updatedAt": "2026-08-16T10:00:00Z",
      "payload": {"moisturePct": 11.5}
    }
  ]
}
```

Each change gets its own result: `applied`, `duplicate`, `conflict_resolved`,
`conflict_pending`, `rejected`, `upgrade_required`, `server_behind`,
`held_out_of_order`, `retry_later` or `held_for_parent`. A push is a batch for transport efficiency,
**not** an atomic unit — one parked conflict must not roll back the changes
that merged cleanly, so partial success is the normal outcome.

**Order.** `seq` is the node's own counter for its changes: 1, 2, 3, … with no
gaps. The gateway keeps the last settled seq per node (`lastPushSeq` on the
node) and settles a node's changes strictly in seq order, whatever order the
batch lists them in (results come back in the batch's order).

- `seq = lastPushSeq + 1`: settled. Every final outcome (`applied`,
  `conflict_*`, `rejected` by policy) moves `lastPushSeq` on and is recorded
  under the `changeId`. A version mismatch (`upgrade_required`,
  `server_behind`) is not final: it is held, as below.
- `seq > lastPushSeq + 1`: `held_out_of_order`, with `expectedSeq`. Nothing is
  recorded; every later change waits too. Send the missing change, then resend.
  Held changes are **not stored** on the gateway: the node keeps them queued
  and resends them.
- A `changeId` already settled: `duplicate`, the stored result, whatever its
  `seq`.
- `seq <= lastPushSeq` under a new `changeId`, or no `seq`: `rejected`, not
  recorded.

A node's first change is seq 1. For a rebuilt node whose counter restarted,
or a node joining with its own counter already running, an operator sets the
last settled seq (`federation.manage`); the next change must carry it plus one:

```http
PUT /v1/nodes/depot-kam-01/seq
{"lastPushSeq": 0}
```

The operator is recorded on the node (`seqSetBy`, `seqSetAt`) and in a
`federation.node.seq_set` outbox event with the previous and new values.
Lowering it is safe for resends: replay is keyed on `changeId`, so an already
settled change is still answered `duplicate`.

### Appliers: applying a change in its owning service

A resource type can name its owning service in the policy table
(`internal/federation/policy.go`, `Applier: &applier.Spec{…}`). A change of
that type that the gateway decides to apply is then sent to the service's
normal API before it counts as applied, so the service's own validation,
numbering, postings and events run as for an online user. Types without an
applier keep the old behaviour: the gateway's central store only. No type in
the shipped table has one yet.

The call is `Method` (default `POST`) to `$<BaseURLEnv><Path>` (`{resourceId}`
and `{resourceType}` are filled in), with the change's payload as the body and:

- `Authorization: Bearer <the gateway's own service token>` for the spec's
  `Audience` (`SERVICE_CLIENT_ID` / `SERVICE_CLIENT_SECRET`, `AUTH_TOKEN_URL`);
- `X-On-Behalf-Of: <userId>` from the change (required for these types);
- `Idempotency-Key: <changeId>`, so a resend after a lost answer replays;
- `X-Node-Id: <the pushing node>`.

The service's `id` (or `IDField`) and `NumberField` are read from the
response (also under a `data` envelope). What happens next:

| Service answer | Outcome | Seq | Recorded |
|---|---|---|---|
| 2xx | `applied`, with `applied: {by, serverId, number, data}` | used | yes; the log entry carries the values |
| other 4xx (validation, business conflict, structured 404) | `rejected`, `reason` = service message, `errorCode` = service code | used | yes |
| 5xx, network, timeout, 401/403, 408/425/429, 409 `IDEMPOTENCY_IN_PROGRESS`, bare 404 | `retry_later` | **not** used; later changes from the node are held | no |

A rejected change shows the service's own code and message, never a raw body
(an unstructured 4xx gets a generic message). Pulled entries carry `changeId`
and `applied`, and an entry applied by a service is also returned to its
**origin** node (whatever its scope), so it can swap its provisional id and
number for the official ones. A resent `changeId` is answered `duplicate` with
the same values, without calling the service again.

Deletes of an applier type, and changes without `userId`, are rejected.

**Parent/child.** A change may carry `parentChangeId` (an earlier change from
the same node). If the parent was rejected (or parked and then resolved
`keep_server`), the child is `rejected` with reason `parent_rejected`. If the
parent has not settled yet (not received, or parked as a conflict), the child
is `held_for_parent`: not recorded, seq not used, resend later.

**Time budget.** A push settles changes for at most 20 s; changes it does not
reach in time get `retry_later` (the first change is always attempted).

**Conflicts.** Resolving a parked change of an applier type `keep_node` or
`merged` calls the service as the parked change's user. A refusal answers
`422` with the service's code and message, a temporary failure `503`; the
conflict stays pending either way.

### Live pull (long-poll)

`GET /v1/sync/pull?nodeId=…&cursor=…&wait=60` holds the request open while
there is nothing new in the node's scope after `cursor`, for up to `wait`
seconds (whole seconds, 0–60; higher values are treated as 60). It answers as
soon as a change the node may see is written, with the same page an immediate
pull would return, or with an empty page (`count: 0`, `nextCursor` = the
cursor sent) when the wait runs out. A node simply pulls again from
`nextCursor` in a loop. Without `wait`, or with `wait=0`, pull answers at once
as before.

- Every write to `federation_log` sends `pg_notify('federation_log', cursor)`
  in the same transaction, so it is announced only once committed.
- Each gateway process keeps one dedicated `LISTEN` connection (outside the
  pool) and wakes every held pull in the process. A woken pull re-runs its own
  scoped query, so a change outside the node's scope wakes it but is never
  returned to it.
- If the listener connection drops, it reconnects with backoff (0.5 s up to
  30 s); meanwhile held pulls re-read the log every second.
- A client that disconnects ends its wait. On shutdown, held pulls answer at
  once with what they have.
- The server's read and write timeouts stay 30 s for every route. A held pull
  extends its own connection's deadlines to `wait + 30 s` (through
  `http.ResponseController`). Anything in front of the gateway (the
  api-gateway route) needs a timeout above 90 s.

Target: a change pushed by one node reaches a connected node in well under
5 s (the tests measure under 1 s).

## Configuration

| Variable | Default | Notes |
|---|---|---|
| `PORT` / `ADDR` | `:4021` | Railway probes `PORT` |
| `DATABASE_URL` | — | **Required.** No memory mode: this service is the record of what every node has synced |
| `JWT_ISSUER`, `JWKS_URL` | `http://localhost:3001` | Point `JWKS_URL` at the private network; `JWT_ISSUER` must stay the public issuer string that auth signs into `iss` |
| `AUDIENCE` | `iag.federation-gateway` | Must appear in auth's `USER_TOKEN_AUDIENCES` |
| `SERVICE_CLIENT_ID` / `SERVICE_CLIENT_SECRET` | `iag-federation-gateway` | Must match the entry in auth's `SERVICE_CLIENT_SECRETS_JSON` |
| `MAX_PUSH_BATCH` / `MAX_PULL_BATCH` | `200` / `500` | Bounds lock-hold and response size |
| `AUTO_MIGRATE` | `true` | Must be `false` in production |
| `EVENT_BUS_ENABLED`, `KAFKA_BROKERS` | off | Events drop silently when disabled |
| `APPLIER_TIMEOUT_SECONDS` | `15` | One call to an owning service; 1–20 |
| each applier's `BaseURLEnv` (e.g. `WAREHOUSE_API_URL`) | — | Required once a type in the policy table declares that applier; the boot fails without it. None are declared yet |

## Tests

```sh
go test ./...                       # merge rules, config, routing
TEST_DATABASE_URL=postgres://... go test ./...   # + real schema, queries, LISTEN and HTTP
```

The store tests use `TEST_DATABASE_URL` itself; the handler and listener
tests use their own databases next to it (`<db>_handlers`, `<db>_livepull`,
created on first use by `internal/testdb`), because packages run in parallel
and each one empties the tables. The long-poll tests run the real pull handler behind a real
`http.Server` with a live `LISTEN` connection: a held pull answers within 1 s
of another node's push, times out empty, stops when the client disconnects,
is not handed an out-of-scope change, outlives the server's 30 s timeouts, and
falls back to polling with no listener.

The store tests skip without `TEST_DATABASE_URL`, so CI without Postgres stays
green. They cover migration idempotency, the push/pull round-trip, `changeId`
replay, conflict park-then-resolve, transactional outbox writes, suspended-node
blocking, cursor monotonicity, deletes, node binding (first registration
binds, other principals refused, legacy rows bound on re-register, release),
scope-filtered pull, node scope admin, seq gaps held until filled, version
mismatches held (both directions) and resent after the version table changes,
the operator seq endpoint, and the per-type policies.

## Migrations

`AUTO_MIGRATE` must be `false` in production. The image's entrypoint
(`scripts/docker-entrypoint.sh`) runs `/app/migrate` before the gateway starts,
so a deploy applies its own migrations; if one fails, the container does not
start and the previous build keeps serving. To run them by hand:
`go run ./cmd/migrate`.

- `0003_scope_seq_schema_version` adds `federation_node_scope`,
  `federation_nodes.last_push_seq` (+ `seq_set_by`, `seq_set_at`), and `scope` + `schema_version` on
  `federation_log` and `federation_conflicts`. Log entries from before it have
  an empty scope and are no longer handed out by pull.
- `0004_applier_results` adds `change_id`, `applied_by`, `server_id`,
  `official_number`, `applied_data` to `federation_log`, `reason` and
  `error_code` to `federation_changes`, and `user_id` to
  `federation_conflicts`. All nullable; apply before deploying the appliers
  code (push, pull and replays read and write them).
- `0005_node_site_claim` adds `federation_nodes.site` and
  `federation_node_scope.source` (`admin` | `claim`, existing rows `admin`).
  Apply before deploying the node-claim code (node and scope queries read
  them).

Registry: [`subrepos.json`](../../subrepos.json)
