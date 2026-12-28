# HeerRanjId SQL Specification

This repository contains reusable SQL assets for the HeerId and RanjId
identifier system.

The goal of this SQL layer is to keep the identifier model, schema, and
database behavior portable across multiple application stacks by placing as
much backend-specific logic as possible in shared SQL files.

## Overview

HeerId and RanjId are time-ordered identifiers designed to be database-native.

- `HeerId` is a 64-bit identifier intended for standard entity primary keys.
- `RanjId` is a 128-bit identifier intended for high-precision event and log
  streams.
- Both are sortable in database-native form.
- Both support single-node deployments first, while allowing expansion to
  multi-node deployments without schema changes.

## Design Goals

- feel simple in single-node applications
- scale without schema changes
- avoid centralized ID services
- remain database-native
- stay portable across database backends
- support long system lifetimes

## Core Principles

- single-node by default
- distributed-ready by design
- fail fast on misconfiguration
- database enforces correctness
- application configuration defines node identity
- no runtime coordination required
- stable format over time
- database-native ergonomics

## Identifier Format

### HeerId

HeerId is a signed 64-bit integer with 63 usable bits.

| 41-bit timestamp | 9-bit node_id | 13-bit sequence |

- timestamp is measured in milliseconds since a custom epoch
- node_id supports up to 512 nodes
- sequence supports up to 8192 IDs per millisecond per node

### RanjId

RanjId is a 128-bit identifier structured for UUIDv8 RFC 9562 compliance.
Its effective payload is `89-bit timestamp + 15-bit node_id + 16-bit sequence`
with version and variant bits reserved for UUID semantics.

| Bit Range | Length | Content | Note |
| :--- | :--- | :--- | :--- |
| 0 - 47 | 48 bits | Timestamp (High) | Part 1 of 89-bit timestamp |
| 48 - 51 | 4 bits | Version (`1000`) | UUIDv8 marker |
| 52 - 63 | 12 bits | Timestamp (Mid) | Part 2 of timestamp |
| 64 - 65 | 2 bits | Variant (`10`) | RFC 4122 marker |
| 66 - 94 | 29 bits | Timestamp (Low) | Part 3 of timestamp |
| 96 - 110 | 15 bits | Node ID | Supports 32,768 nodes |
| 112 - 127 | 16 bits | Sequence | Supports 65,536 IDs per microsecond |

## Field Definitions

### Timestamp

- HeerId uses a 41-bit millisecond timestamp
- RanjId uses a 96-bit physical microsecond timestamp with 89 effective payload bits
- the epoch is not hardcoded by this SQL repository
- the active epoch is stored in `heer_config`
- the 89-bit effective range covers ~19.62 trillion years at microsecond precision

### Node ID

- node identity must be unique per writer
- node identity must exist in `heer_nodes`
- node IDs may be statically assigned for long-lived infrastructure
- ephemeral infrastructure may lease and recycle node IDs through the registry

### Sequence

- HeerId sequence range: `0..8191`
- RanjId sequence range: `0..65535`

## Schema

The shared PostgreSQL schema lives in
[`postgres/schema.sql`](./postgres/schema.sql).

The core tables are:

- `heer_nodes`: registry of valid nodes
- `heer_config`: singleton configuration row containing the custom epoch
- `heer_node_state`: state used for HeerId generation
- `heer_ranj_node_state`: state used for RanjId generation

### Default Seed Values

- `node_id = 1`
- `name = "default"`

### Table Semantics

`heer_nodes` records valid node identifiers and supports node recycling through
`is_active`.

`heer_config` contains exactly one logical configuration row and defines the
epoch used for timestamp encoding. The `ranj_epoch_offset` column extends the
RanjId epoch beyond the range of `TIMESTAMP` — see **Extended Epochs** below.

`heer_node_state` stores the last generated millisecond and sequence for each
node.

`heer_ranj_node_state` stores the last generated microsecond timestamp and
sequence for each node.

## Extended Epochs (RanjId)

PostgreSQL `TIMESTAMP` only covers ~4713 BC to ~294276 AD. For epochs
beyond that range — such as the Big Bang (~13.787 billion years ago) — use
the `ranj_epoch_offset` column in `heer_config`.

The offset is added to the RanjId timestamp after subtracting the `epoch`
TIMESTAMP. The unit is always **microseconds**, regardless of the configured
precision.

```
current_tick = (now - epoch) + ranj_epoch_offset
```

When `ranj_epoch_offset` is 0 (the default), the behavior is identical to
using `epoch` alone.

### Example: Big Bang epoch at microsecond precision

```sql
INSERT INTO heer_config (id, epoch, ranj_epoch_offset)
VALUES (
    1,
    TIMESTAMP '1970-01-01 00:00:00',
    FLOOR(13.787e9 * 365.25 * 86400 * 1e6)::NUMERIC(30,0)
);
```

This produces timestamps encoding microseconds since the Big Bang. The
resulting values (~4.35 × 10²³) far exceed BIGINT range but fit comfortably
in the 89-bit RanjId timestamp field (max ~6.19 × 10²⁶).

### Range at different precisions

| Precision | Max Range (2⁸⁹) | Big Bang to now |
| :--- | :--- | :--- |
| Microseconds (default) | ~39.24 trillion years | ~13.8 billion years ✓ |
| Nanoseconds | ~39.24 billion years | ~13.8 billion years ✓ |

## Node Identity

The application is responsible for supplying the active node identity.

That node identity must:

- exist
- be valid
- be unique per writer
- exist in `heer_nodes`

## Session-Based Node Configuration

The SQL API assumes a session-scoped node configuration mechanism:

```sql
set_heer_node_id(node_id INTEGER);
current_heer_node_id() RETURNS INTEGER;
```

This allows callers to bind a node identity to the current connection or
session before generating identifiers.

## Generation API

The SQL API is intended to expose these entry points:

```sql
generate_id() RETURNS BIGINT;
generate_id(node_id INTEGER) RETURNS BIGINT;
```

For bulk allocation:

```sql
generate_ids(count INTEGER) RETURNS TABLE(id BIGINT);

generate_ids(
    count INTEGER,
    allow_spanning BOOLEAN DEFAULT true
) RETURNS TABLE(id BIGINT);

generate_ids(
    node_id INTEGER,
    count INTEGER,
    allow_spanning BOOLEAN DEFAULT true
) RETURNS TABLE(id BIGINT);
```

### Bulk Behavior

- returns exactly `count` IDs
- strictly increasing within a batch
- fully concurrency-safe
- uses a read-once, compute, write-once state update
- performs exactly one update to `heer_node_state` for the full batch
- may span multiple milliseconds when needed
- should keep locks only for the read and write window

### RanjId Generation API

```sql
generate_ranjid() RETURNS UUID;
generate_ranjid(node_id INTEGER) RETURNS UUID;
```

For bulk allocation:

```sql
generate_ranjids(count INTEGER) RETURNS TABLE(id UUID);

generate_ranjids(
    count INTEGER,
    allow_spanning BOOLEAN DEFAULT true
) RETURNS TABLE(id UUID);

generate_ranjids(
    node_id INTEGER,
    count INTEGER,
    allow_spanning BOOLEAN DEFAULT true
) RETURNS TABLE(id UUID);
```

### RanjId Bulk Behavior

- returns exactly `count` UUIDs
- strictly increasing within a batch (UUIDv8 byte ordering)
- fully concurrency-safe
- uses a read-once, compute, write-once state update
- performs exactly one update to `heer_ranj_node_state` for the full batch
- may span multiple microseconds when needed
- clock rollback detection threshold is 50,000 microseconds (50ms)

## Column Defaults

The SQL layer is intended to support native database defaults such as:

```sql
id BIGINT PRIMARY KEY DEFAULT generate_id();
```

For RanjId:

```sql
id UUID PRIMARY KEY DEFAULT generate_ranjid();
```

## File Structure

```
postgres/
├── schema.sql                      -- table definitions
├── seed.sql                        -- default single-node seed data
├── install.sql                     -- psql install entrypoint
├── functions/
│   ├── session.sql                 -- set/get session node
│   ├── generate_heerid.sql         -- HeerId generation
│   └── generate_ranjid.sql         -- RanjId generation
├── upgrades/
│   ├── check_earlier_ranjids.sql   -- stops install.sql at old generators
│   └── fix_misdated_ranjids.sql    -- corrects RanjIds with a wrong timestamp
└── queries/
    ├── fetch_node.sql              -- node lookup
    ├── fetch_epoch.sql             -- epoch lookup
    └── fetch_active_node.sql       -- active node lookup
```

## Upgrading from before 0.6.0

The PostgreSQL generators of earlier versions could issue RanjIds with a wrong
timestamp. The corrected generators can issue the same IDs a second time. Before
you replace the generators of an existing database, read
[Misdated RanjIds before 0.6.0](https://github.com/TarunvirBains/HeeRanjID/blob/main/docs/migrations/misdated-ranjids.md).
`postgres/install.sql` stops if it finds old generators, until you run
`SET heeranjid.earlier_ranjids_checked = 'true';`.

A database that uses microsecond precision without a `ranj_epoch_offset`, or no
RanjIds, only needs the new generators.

## Guarantees

### Provided

- HeerId provides millisecond precision
- HeerId is K-sortable by node
- RanjId provides microsecond precision
- RanjId is strictly sortable by Time -> Node -> Sequence
- RanjId provides deterministic uniqueness across 32,768 nodes
- both identifiers are database-native and sortable in stored form

### Not Provided

- anonymity
- strict global ordering
- exact timestamp equality

Both identifiers intentionally expose creation time and node identity.

## Scaling Model

A deployment may start with a single node and later add more nodes without
changing the schema.

The important scaling rule is simple:

- each writer must use a unique node ID
- each node ID must be registered
- schema changes are not required when adding nodes

## Clock and Sequence Edge Cases

### Clock Rollback

- minor drift under 50ms should raise an error so the caller can retry
- major drift over 50ms should fail fast
- database logic should not sleep or stall while handling rollback conditions

### Sequence Overflow

- advance the timestamp by one unit
- reset sequence to zero

## Clock Skew Between Nodes

- expected in distributed deployments
- slight ordering differences across nodes are acceptable
- use `created_at` when strict external ordering is required

## Failure Modes

| Issue | Cause | Mitigation |
|------|------|-----------|
| ID collision | duplicate node_id | enforce registry |
| startup failure | invalid node_id | fail fast |
| ordering drift | clock skew | expected |
| generator stall | overflow or rollback | brief blocking |
| clock rollback error | severe drift | error plus NTP |
| session missing | node not set | runtime error |

## Best Practices

- store `created_at` alongside generated IDs for auditing
- treat `node_id` as infrastructure, not user data
- use `generate_ids()` for bulk work to reduce contention
- use NTP in slew mode to avoid clock jumps
- use native database column types for each identifier format
- prevent node ID reuse collisions through the `heer_nodes` registry
- set the session node explicitly for each connection
- avoid relying on strict global ordering across nodes

## Deployment Contract

### Schema Model

HeeRanjID installs into the caller's current schema (typically `public`). All
objects (`heer_nodes`, `heer_config`, `heer_node_state`, `heer_ranj_node_state`,
and all functions) are created in whichever schema is first in `search_path` at
install time. There is no dedicated HeeRanjID schema.

### search_path Hardening

All `LANGUAGE plpgsql` functions pin their own search path with:

```sql
SET search_path = pg_catalog, public
```

This prevents ambient-object injection attacks: a malicious or accidental same-
name table or function in a later search_path entry cannot shadow the `heer_*`
objects that these functions reference. The fix applies to:

- `generate_ids(...)` — HeerId bulk generator
- `generate_ranjids(...)` — RanjId bulk generator
- `set_heer_node_id(...)` — session node binding (HeerId)
- `current_heer_node_id()` — session node read (HeerId)
- `set_heer_ranj_node_id(...)` — session node binding (RanjId)
- `current_heer_ranj_node_id()` — session node read (RanjId)
- `heer_configure(...)` — configuration and smoke-test runner

`LANGUAGE sql` wrapper functions (`generate_id`, `generate_ranjid`, and the
two-argument `generate_ids`/`generate_ranjids` overloads) delegate immediately
to their plpgsql counterparts and do not need a separate `SET search_path`.

### Required Grants

After installation, grant the application role access to the generation API:

```sql
-- HeerId generation
GRANT EXECUTE ON FUNCTION generate_ids(INTEGER, INTEGER, BOOLEAN) TO app_role;
GRANT EXECUTE ON FUNCTION generate_ids(INTEGER, BOOLEAN)          TO app_role;
GRANT EXECUTE ON FUNCTION generate_ids(INTEGER)                   TO app_role;
GRANT EXECUTE ON FUNCTION generate_id(INTEGER)                    TO app_role;
GRANT EXECUTE ON FUNCTION generate_id()                           TO app_role;

-- RanjId generation
GRANT EXECUTE ON FUNCTION generate_ranjids(INTEGER, INTEGER, BOOLEAN) TO app_role;
GRANT EXECUTE ON FUNCTION generate_ranjids(INTEGER, BOOLEAN)          TO app_role;
GRANT EXECUTE ON FUNCTION generate_ranjids(INTEGER)                   TO app_role;
GRANT EXECUTE ON FUNCTION generate_ranjid(INTEGER)                    TO app_role;
GRANT EXECUTE ON FUNCTION generate_ranjid()                           TO app_role;

-- Session node configuration
GRANT EXECUTE ON FUNCTION set_heer_node_id(INTEGER)      TO app_role;
GRANT EXECUTE ON FUNCTION current_heer_node_id()         TO app_role;
GRANT EXECUTE ON FUNCTION set_heer_ranj_node_id(INTEGER) TO app_role;
GRANT EXECUTE ON FUNCTION current_heer_ranj_node_id()    TO app_role;

-- Table access required by the generator functions
GRANT SELECT, INSERT, UPDATE ON TABLE heer_node_state      TO app_role;
GRANT SELECT, INSERT, UPDATE ON TABLE heer_ranj_node_state TO app_role;
GRANT SELECT                 ON TABLE heer_nodes           TO app_role;
GRANT SELECT                 ON TABLE heer_config          TO app_role;
```

### heer_configure Privilege

`heer_configure()` is restricted to superusers or roles that have received an
explicit `GRANT EXECUTE`. The install script revokes the default PUBLIC grant:

```sql
REVOKE EXECUTE ON FUNCTION heer_configure(BOOLEAN) FROM PUBLIC;
```

Only a database administrator or deploy-time role should call
`heer_configure()`. Normal application roles must not have access.

### Multi-Schema Environments

If installing into a non-`public` schema (e.g. `heerid`), set `search_path`
before running the install script and ensure the `SET search_path` clause in
the functions references that schema instead of `public`. The default clause
`SET search_path = pg_catalog, public` assumes `public`.

When all `heer_*` objects live in a non-public schema, callers must also
include that schema in their session `search_path`:

```sql
SET search_path = pg_catalog, heerid, public;
```

## Summary

- simple defaults
- raw SQL compatibility
- high throughput
- safe concurrency
- scalable architecture

| Feature | HeerId | RanjId |
| :--- | :--- | :--- |
| Bit Width | 64-bit | 128-bit |
| PostgreSQL Type | `BIGINT` | `UUID` |
| Precision | Millisecond | Microsecond |
| Timestamp Bits | 41 bits | 96 bits (89 effective) |
| Node ID Bits | 9 bits (512) | 15 bits (32,768) |
| Sequence Bits | 13 bits (8,192/ms) | 16 bits (65,536 per microsecond) |
| Max Lifespan | ~69 years | ~2.5 trillion years |
