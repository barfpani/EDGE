# EDGE

EDGE is a C++ edge server that sits between an HTTP client layer and an MQTT-based machine simulator. It does four core jobs:

- exposes machine control APIs over HTTP
- subscribes to simulator telemetry over MQTT
- keeps an in-memory runtime view of machines in `Core`
- persists master data and history in SQLite through `TelemetryDB`

This project is built around a simulator-first workflow. A lot of the behavior is intentionally shaped by how the current Python simulator behaves, especially around product/operation changes and machine state transitions.

The repository now contains both sides of that flow:

- the C++ edge server under `src/` and `include/`
- the Python simulator under `simulator/`

## Architecture Overview

The codebase is split into five main parts:

1. `src/main.cpp`
- process entrypoint
- creates `Core`
- initializes HTTP, MQTT, and DB modules

2. `src/core.cpp` / `include/core.h`
- orchestration layer
- owns runtime machine state in memory
- loads hard/master metadata from SQLite at startup
- validates transitions
- builds simulator-facing MQTT request payloads
- waits for `config_response` acknowledgements before committing state/history changes

3. `src/http_server.cpp` / `include/http_server.h`
- HTTP API boundary using `cpp-httplib`
- parses request payloads
- performs request-shape validation
- delegates actual behavior to `Core`

4. `src/mqtt_manager.cpp` / `include/mqtt_manager.h`
- transport layer using Eclipse Paho MQTT C++
- subscribes to simulator topics
- queues incoming MQTT messages
- parses telemetry/config responses and forwards them into `Core`

5. `src/telemetry_db.cpp` / `include/telemetry_db.h`
- SQLite persistence layer
- seeds hard/master data
- loads metadata into `Core`
- logs suspensions, breakdowns, commands, and rejections

6. `simulator/edgesim.py` / `simulator/simulator.toml`
- Python machine/controller simulator
- publishes retained machine telemetry over MQTT
- listens for `config_request`
- publishes `config_response`
- simulates machine behavior, breakdowns, and control transitions using TOML config

## Repository Layout

```text
.
├── CMakeLists.txt
├── README.md
├── include/
│   ├── core.h
│   ├── http_server.h
│   ├── mqtt_manager.h
│   ├── telemetry_db.h
│   └── httplib.h
├── src/
│   ├── core.cpp
│   ├── http_server.cpp
│   ├── main.cpp
│   ├── mqtt_manager.cpp
│   └── telemetry_db.cpp
└── simulator/
    ├── edgesim.py
    └── simulator.toml
```

## Runtime Model

The server uses two kinds of data:

### 1. Hard/master data

This is seeded into SQLite and treated as the authoritative registry:

- controllers
- customers
- machines
- operators
- products
- operations
- product-operation mappings
- planned suspension definitions
- planned suspension-to-machine mappings

This data is loaded into `Core` at startup and cached in unordered maps for fast lookup.

### 2. Runtime state

This lives in `Core` as in-memory `MachineState` objects:

- machine identity
- current reported state
- current product / operation / operator
- production count
- cycle timing
- last seen telemetry timestamp
- derived flags like `seen` and `producing`

If a machine exists in hardDB but has not yet sent telemetry, the server still exposes it through `GET /machines`, with a default state of `SUSPENSION`.

### 3. Historical/event data

This is written to SQLite:

- `suspension_st`
- `breakdown_st`
- `commands`
- `rejection_st`

These tables are updated only after the simulator confirms a request or emits an event.

## Current Data Flow

The main request/response loop is:

1. HTTP client calls an API
2. `HTTPServer` parses JSON and calls `Core`
3. `Core` validates machine metadata and current runtime state
4. `Core` builds a simulator-specific MQTT payload
5. `MQTTManager` publishes `config_request`
6. simulator publishes `config_response`
7. `MQTTManager` forwards that response to `Core`
8. `Core` marks the pending request accepted/rejected
9. if accepted, `Core` updates runtime state and writes DB history

Telemetry flow is separate:

1. simulator publishes a `status` message
2. `MQTTManager` parses it
3. `Core::on_machine_status(...)` updates in-memory runtime state
4. `TelemetryDB` is updated for timing fields when applicable

## HTTP API Overview

The server currently exposes the following routes.

### Health

`GET /ping`

Returns a simple health response:

```json
{
  "status": "ok"
}
```

### Machine list

`GET /machines`

Returns all machines from hardDB with a compact runtime summary:

```json
[
  {
    "serial": "HSE1",
    "status": 3
  }
]
```

Important behavior:

- this route lists all known machines, not just machines that have already emitted telemetry
- once a machine has runtime state in `Core`, the reported status comes from runtime state, not the hardDB default

### Machine detail

`GET /machines/:id`

`id` may be either:

- hardDB machine ID
- machine serial

Returns the full current machine view, including:

- machine identity
- controller identity
- production counters
- cycle timing
- current product / operation / operator
- current status

### Product change

`PUT /machines/:id/product`

Request body:

```json
{
  "new_product_id": 2
}
```

Current behavior:

- server reads the current `operation_id` from runtime state
- server sends product + operation together because the simulator expects them as a pair
- denied if:
  - machine is in `BREAKDOWN`
  - current `operation_id` is missing
  - the new `(product_id, operation_id)` pair is not present in `product_operation_st`

### Operation change

`PUT /machines/:id/operation`

Request body:

```json
{
  "new_operation_id": 4
}
```

Current behavior:

- server reads the current `product_id` from runtime state
- server sends product + operation together because the simulator expects them as a pair
- denied if:
  - machine is in `BREAKDOWN`
  - current `product_id` is missing
  - the new `(product_id, operation_id)` pair is not present in `product_operation_st`

### Operator change

`PUT /machines/:id/operator`

Request body:

```json
{
  "new_operator_id": 2
}
```

Denied if machine is in:

- `BREAKDOWN`
- `SUSPENSION`

### Suspend machine

`POST /machines/:id/suspend`

Request body:

```json
{
  "reason": "lunch",
  "operator_id": 2
}
```

Behavior:

- valid only when machine is currently `RUNNING`
- issues a state-change request to `SUSPENSION`
- on success:
  - runtime state is updated
  - `suspension_st` gets an open row
  - `commands` logs the action

### Pull machine out of suspension

`POST /machines/:id/pull_suspension`

Request body:

```json
{
  "product_id": 2,
  "operation_id": 3,
  "operator_id": 2,
  "reason": "resume after lunch"
}
```

Behavior:

- valid only when machine is currently `SUSPENSION`
- sends product change
- sends operator change
- sends state change to `RUNNING`
- on success:
  - closes the open suspension row
  - logs `pull_suspension` in `commands`

### Pull machine out of breakdown

`POST /machines/:id/pull_breakdown`

Request body:

```json
{
  "operator_id": 2,
  "reason": "issue resolved"
}
```

Behavior:

- valid only when machine is currently `BREAKDOWN`
- sends state change to `RUNNING`
- closes the open breakdown row
- logs `pull_breakdown` in `commands`

## MQTT Topics

The server currently subscribes to simulator topics under:

- `PPTPL/edge/170X24024/+/status`
- `PPTPL/edge/170X24024/+/config_response`
- `PPTPL/edge/170X24024/+/breakdown_reason`

The server publishes requests to:

- `PPTPL/edge/<controller_serial>/<machine_serial>/config_request`

Current topic handling:

- `status`
  - updates runtime machine state
- `config_response`
  - completes pending request/response correlation in `Core`
- `breakdown_reason`
  - closes suspension if needed
  - opens a breakdown record

## SQLite Schema Overview

The DB stores both master data and history.

### Master tables

- `controller_st`
- `customer_st`
- `machine_st`
- `operator_st`
- `product_st`
- `operation_st`
- `product_operation_st`
- `suspension_plan_st`
- `suspension_plan_machine_st`

### History tables

- `suspension_st`
- `breakdown_st`
- `commands`
- `rejection_st`

### Notes on `machine_st`

For now, `machine_st` also holds two runtime-ish fields:

- `last_update_gap_ms`
- `last_config_ts_ms`

This is a pragmatic choice for the current implementation. Long term these fields likely belong in a dedicated runtime table rather than a static machine metadata table.

## Seeded Master Data

On startup, `TelemetryDB` seeds:

- one controller
- five machines
- operators
- customers
- products
- operations
- product-operation mappings
- planned suspension definitions

This means the server can boot into a usable state without requiring an external import step.

## Authentication & RBAC

The server uses Google Sign-In ID tokens (OpenID Connect) to authenticate users and a local SQLite `users_st` table to manage roles.

### How it works

1. **Frontend** signs in with Google Identity Services and gets a Google ID token.
2. Frontend sends `Authorization: Bearer <Google ID token>` with every request.
3. **HTTPServer** (`require_role`) extracts the token, calls `AuthManager::verify_id_token`:
   - fetches / caches Google JWKS from `https://www.googleapis.com/oauth2/v3/certs`
   - verifies RS256 signature using OpenSSL
   - validates `iss`, `aud` (must match `GOOGLE_CLIENT_ID`), `exp`
4. **Strict Provisioning**: On first login, unknown users are registered with `role='pending'` and `active=0`. They **do not** receive viewer or machine access until an admin approves them and assigns a role.
5. **Initial Admin Bootstrap**: Set `INITIAL_ADMIN_EMAIL="admin@yourdomain.com"` when launching the server. The server pre-provisions this email as `admin` (`active=1`), linking seamlessly when that person signs in via Google.

### Environment variables

| Variable | Required | Description |
|---|---|---|
| `GOOGLE_CLIENT_ID` | **Yes** | Your OAuth 2.0 client ID from Google Cloud Console |
| `INITIAL_ADMIN_EMAIL` | Optional | Email of the initial administrator to bootstrap with `admin` permissions |

```bash
export GOOGLE_CLIENT_ID="YOUR_CLIENT_ID.apps.googleusercontent.com"
export INITIAL_ADMIN_EMAIL="admin@example.com"
./build/edge_server
```

### Role hierarchy

```
viewer ⊂ operator ⊂ supervisor ⊂ admin
```

| Role | Allowed routes |
|---|---|
| **viewer** | GET /ping, GET /machines, GET /machines/:id, GET /mqtt/messages, GET /me |
| **operator** | viewer + PUT product/operation/operator, POST suspend, POST pull_suspension |
| **supervisor** | operator + POST pull_breakdown |
| **admin** | supervisor + GET /users, PUT /users/:subject/role, DELETE /users/:subject |

### User management API (admin only)

```bash
# List all users
curl -H "Authorization: Bearer <token>" http://localhost:8080/users | jq

# Promote user to supervisor
curl -X PUT -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{"role":"supervisor"}' \
  http://localhost:8080/users/<google_subject>/role | jq

# Delete a user from the database
curl -X DELETE -H "Authorization: Bearer <token>" \
  http://localhost:8080/users/<google_subject> | jq

# See your own profile
curl -H "Authorization: Bearer <token>" http://localhost:8080/me | jq
```

### Build requirements (additions)

The auth layer adds two dependencies that are typically already present on macOS:

- **OpenSSL** (`brew install openssl`)
- **libcurl** (`brew install curl`)

CMakeLists.txt uses `find_package(OpenSSL REQUIRED)` and `find_package(CURL REQUIRED)` — no manual path changes needed.

## Build Requirements

Current build expects:

- C++17
- `cpp-httplib`
- `nlohmann/json`
- SQLite3
- Eclipse Paho MQTT C++
- Eclipse Paho MQTT C

The current `CMakeLists.txt` uses local include and library paths for Paho:

- `/Users/barfpani/documents/dev/paho.mqtt.cpp/...`
- `/Users/barfpani/documents/dev/paho.mqtt.c/...`

You will likely need to adjust those paths for another machine.

## Authentication & RBAC

The server uses Google Sign-In ID tokens (OpenID Connect) to authenticate users and a local SQLite `users_st` table to manage roles.

### How it works

1. **Frontend** signs in with Google Identity Services and gets a Google ID token.
2. Frontend sends `Authorization: Bearer <Google ID token>` with every request.
3. **HTTPServer** (`require_role`) extracts the token, calls `AuthManager::verify_id_token`:
   - fetches / caches Google JWKS from `https://www.googleapis.com/oauth2/v3/certs`
   - verifies RS256 signature using OpenSSL
   - validates `iss`, `aud` (must match `GOOGLE_CLIENT_ID`), `exp`
4. **Strict Provisioning**: On first login, unknown users are registered with `role='pending'` and `active=0`. They **do not** receive viewer or machine access until an admin approves them and assigns a role.
5. **Initial Admin Bootstrap**: Set `INITIAL_ADMIN_EMAIL="admin@yourdomain.com"` when launching the server. The server pre-provisions this email as `admin` (`active=1`), linking seamlessly when that person signs in via Google.

### Environment variables

| Variable | Required | Description |
|---|---|---|
| `GOOGLE_CLIENT_ID` | **Yes** | Your OAuth 2.0 client ID from Google Cloud Console |
| `INITIAL_ADMIN_EMAIL` | Optional | Email of the initial administrator to bootstrap with `admin` permissions |

```bash
export GOOGLE_CLIENT_ID="YOUR_CLIENT_ID.apps.googleusercontent.com"
export INITIAL_ADMIN_EMAIL="admin@example.com"
./build/edge_server
```

### Role hierarchy

```
viewer ⊂ operator ⊂ supervisor ⊂ admin
```

| Role | Allowed routes |
|---|---|
| **viewer** | GET /ping, GET /machines, GET /machines/:id, GET /mqtt/messages, GET /me |
| **operator** | viewer + PUT product/operation/operator, POST suspend, POST pull_suspension |
| **supervisor** | operator + POST pull_breakdown |
| **admin** | supervisor + GET /users, PUT /users/:subject/role, DELETE /users/:subject |

### User management API (admin only)

```bash
# List all users
curl -H "Authorization: Bearer <token>" http://localhost:8080/users | jq

# Promote user to supervisor
curl -X PUT -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{"role":"supervisor"}' \
  http://localhost:8080/users/<google_subject>/role | jq

# Delete a user from the database
curl -X DELETE -H "Authorization: Bearer <token>" \
  http://localhost:8080/users/<google_subject> | jq

# See your own profile
curl -H "Authorization: Bearer <token>" http://localhost:8080/me | jq
```

### Build requirements (additions)

The auth layer adds two dependencies that are typically already present on macOS:

- **OpenSSL** (`brew install openssl`)
- **libcurl** (`brew install curl`)

CMakeLists.txt uses `find_package(OpenSSL REQUIRED)` and `find_package(CURL REQUIRED)` — no manual path changes needed.

## Build

```bash
cmake -S . -B build
cmake --build build
```

## Run

```bash
./build/edge_server
```

By default the server:

- opens `telemetry.db`
- starts HTTP on port `8080`
- connects to MQTT broker at `tcp://localhost:1883`

## Simulator

The simulator is now part of this repository under `simulator/`.

Files:

- `simulator/edgesim.py`
- `simulator/simulator.toml`

What it does:

- simulates a controller and its machines
- publishes retained `status`, `config_response`, and `breakdown_reason` messages
- subscribes to per-machine `config_request`
- applies config/state changes and emits new telemetry

The current C++ server is explicitly aligned to this simulator contract.

### Simulator config

`simulator/simulator.toml` defines:

- controller name and serial
- MQTT broker connection
- MQTT topic behavior
- machine serials and machine names
- publish frequency and retain flags

The current checked-in simulator config includes at least:

- controller serial `170X24024`
- machine serials `HSE1` and `ASM1`

Those values match the current server-side subscriptions and seeded metadata assumptions.

### Run the simulator

From the repo root:

```bash
python3 simulator/edgesim.py --config simulator/simulator.toml
```

If your local script entry arguments differ, check `simulator/edgesim.py --help`.

## End-to-End Local Run Flow

To run the full stack locally:

1. start the MQTT broker on `localhost:1883`
2. start the Python simulator from `simulator/`
3. start the C++ edge server
4. call the HTTP APIs against `localhost:8080`

Typical order:

```bash
# terminal 1
python3 simulator/edgesim.py --config simulator/simulator.toml

# terminal 2
./build/edge_server

# terminal 3
curl -s http://localhost:8080/machines | jq
```

## Example API Calls

### Ping

```bash
curl -s http://localhost:8080/ping | jq
```

### List machines

```bash
curl -s http://localhost:8080/machines | jq
```

### Get one machine

```bash
curl -s http://localhost:8080/machines/HSE1 | jq
```

### Change product

```bash
curl -s -X PUT http://localhost:8080/machines/HSE1/product \
  -H "Content-Type: application/json" \
  -d '{"new_product_id":2}' | jq
```

### Change operation

```bash
curl -s -X PUT http://localhost:8080/machines/HSE1/operation \
  -H "Content-Type: application/json" \
  -d '{"new_operation_id":4}' | jq
```

### Change operator

```bash
curl -s -X PUT http://localhost:8080/machines/HSE1/operator \
  -H "Content-Type: application/json" \
  -d '{"new_operator_id":2}' | jq
```

### Suspend

```bash
curl -s -X POST http://localhost:8080/machines/HSE1/suspend \
  -H "Content-Type: application/json" \
  -d '{"reason":"lunch","operator_id":2}' | jq
```

### Pull suspension

```bash
curl -s -X POST http://localhost:8080/machines/HSE1/pull_suspension \
  -H "Content-Type: application/json" \
  -d '{"product_id":2,"operation_id":3,"operator_id":2,"reason":"resume after lunch"}' | jq
```

### Pull breakdown

```bash
curl -s -X POST http://localhost:8080/machines/HSE1/pull_breakdown \
  -H "Content-Type: application/json" \
  -d '{"operator_id":2,"reason":"issue resolved"}' | jq
```

## Design Constraints and Current Assumptions

This project is intentionally aligned with the current simulator contract, and a few parts reflect that:

1. Product and operation are transmitted together
- even when the API only changes one of them
- because the simulator currently accepts product/operation as a pair

2. `Core` is the runtime authority
- runtime machine state is kept in memory
- DB is used for metadata and history

3. Unseen machines default to suspended
- this is a current policy choice so the machine list remains complete before first telemetry

4. Some cleaner API shapes are intentionally commented out
- `src/http_server.cpp` still contains commented route versions that reflect a more idealized API design
- the active routes are the simulator-specific versions that match current behavior

## Current Limitations

- `CMakeLists.txt` still contains machine-specific local dependency paths
- runtime state is not yet fully normalized into dedicated runtime tables
- MQTT subscriptions are currently hardcoded to one controller serial
- state-change responses are correlated in memory and use a fixed timeout
- some server behavior is simulator-driven rather than domain-pure by design

## Recommended Next Steps

1. move dependency paths in `CMakeLists.txt` to a portable install/find-package setup
2. move runtime-only machine fields into a dedicated runtime table
3. generalize MQTT subscriptions to load controller serials from metadata instead of hardcoding them
4. expose DB timing fields in the machine-detail API if they are operationally important
5. replace simulator-specific compromises with cleaner domain APIs once the simulator contract is widened
