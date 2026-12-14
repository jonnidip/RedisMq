# HTTP Management API Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add an optional, API-key-protected HTTP JSON management surface over `AmqpBrokerServer.Accounts` and `AmqpBrokerServer.GetHealth()`.

**Architecture:** A new `RedisMQ.Management` package owns the HTTP transport using the BCL `HttpListener`, so the core broker gains no package or web dependency. Endpoints mutate the existing thread-safe `BrokerAccountStore`; user responses never expose passwords or hashes.

**Tech Stack:** .NET 10, `System.Net.HttpListener`, `System.Text.Json`, xUnit v3.

**Spec:** `docs/ARCHITECTURE.md` (Permissions), `docs/API.md` (`BrokerAccountStore`), `README.md` (What's Next).

## Global Constraints

- No new `PackageReference` in `src/RedisMQ.Broker`.
- No AMQP wire-protocol changes.
- `RedisMQ.Management` may reference only `RedisMQ.Broker` and BCL assemblies.
- Every request requires `Authorization: Bearer <api-key>`; keys shorter than 16 characters are invalid.
- Default prefix is loopback-only: `http://127.0.0.1:15672/`.
- JSON user responses expose name and permissions only, never `Password` or `PasswordHash`.
- Vhost removal conflict returns 409 and leaves the store unchanged.
- Invalid input returns 400 and leaves prior state unchanged.
- Tests must use real loopback HTTP, not a mocked listener.

## Review Focus

- Missing or wrong bearer key: 401 with `WWW-Authenticate`, no state change.
- Path/query encoding for vhost names containing `/`: use a JSON body or `name` query value, never a path segment.
- Non-empty vhost removal: 409, vhost and queues survive.
- Credential leakage: list/get user responses must not contain `password`, `passwordHash`, or the PBKDF2 string.
- Oversized request body: 413 before JSON parsing.
- Server stop: listener stops, in-flight requests do not crash the process.

---

### Task 1: Scaffold the optional package and validated options

**Files:**
- Create: `src/RedisMQ.Management/RedisMQ.Management.csproj`
- Create: `src/RedisMQ.Management/BrokerManagementOptions.cs`
- Create: `tests/RedisMQ.Management.Tests/RedisMQ.Management.Tests.csproj`
- Modify: `RedisMQ.sln`
- Test: `tests/RedisMQ.Management.Tests/ManagementOptionsTests.cs`

**Interfaces:**
- Produces: `namespace RedisMQ.Management; public sealed class BrokerManagementOptions`
  with `Prefix`, `ApiKey`, `MaxRequestBodyBytes`, and internal `Validate()`.
- Produces: test project references to `RedisMQ.Management`, `RedisMQ.Broker`, xUnit v3.

- [ ] **Step 1: Create the projects and solution entries**

`RedisMQ.Management.csproj` targets `net10.0`, nullable/latest/implicit usings, references `..\RedisMQ.Broker\RedisMQ.Broker.csproj`, and has no `PackageReference`.

`RedisMQ.Management.Tests.csproj` mirrors `RedisMQ.Broker.Tests.csproj` package versions and references both source projects.

- [ ] **Step 2: Write the failing options tests**

Assertions:
- `ApiKey = "short"` throws `BrokerConfigurationException`.
- `Prefix = "ftp://127.0.0.1:1/"` throws `BrokerConfigurationException`.
- `Prefix = "http://127.0.0.1:15672"` is normalized to a trailing slash.
- `MaxRequestBodyBytes = 0` throws `BrokerConfigurationException`.
- Defaults are `http://127.0.0.1:15672/` and 65536 bytes.

- [ ] **Step 3: Run the tests and verify failure**

Run the built test DLL with `-class RedisMQ.Management.Tests.ManagementOptionsTests`.
Expected: compile failure because `BrokerManagementOptions` does not exist.

- [ ] **Step 4: Implement options validation**

`Validate()` rejects empty/short keys, non-HTTP(S) or non-absolute prefixes, and a body limit outside `1..1_048_576`. Expose `internal string NormalizedPrefix` and `internal int BodyLimit`.

- [ ] **Step 5: Run the tests and verify pass**

Run the class again. Expected: all pass.

- [ ] **Step 6: Commit**

```powershell
git add RedisMQ.sln src/RedisMQ.Management tests/RedisMQ.Management.Tests
git commit -m "feat: scaffold optional management package"
```

---

### Task 2: HTTP lifecycle, bearer authentication, health and routing errors

**Files:**
- Create: `src/RedisMQ.Management/BrokerManagementServer.cs`
- Create: `tests/RedisMQ.Management.Tests/TestManagementHost.cs`
- Test: `tests/RedisMQ.Management.Tests/ManagementServerTests.cs`

**Interfaces:**
- Consumes: `BrokerManagementOptions.Validate()`.
- Produces: `public sealed class BrokerManagementServer : IAsyncDisposable`
  with `BrokerManagementServer(AmqpBrokerServer broker, BrokerManagementOptions options)`,
  `string Prefix`, `Task StartAsync(CancellationToken cancellationToken = default)`,
  `Task StopAsync(CancellationToken cancellationToken = default)`.

- [ ] **Step 1: Write the failing server tests**

Harness `TestManagementHost` picks a free loopback port with `TcpListener(IPAddress.Loopback, 0)`, builds an `AmqpBrokerServer` with an in-memory engine and no listeners, starts the broker and management server, and exposes an `HttpClient` with the bearer header.

Assertions:
- Request without the header gets 401 and `WWW-Authenticate: Bearer`.
- Wrong key gets 401.
- Correct key + `GET /v1/health` gets 200 JSON with `live=true`, `activeConnections=0`, `activeChannels=0`.
- `GET /v1/missing` gets 404.
- `POST /v1/users` gets 405 with `Allow: PUT`.
- Double `StartAsync()` throws `InvalidOperationException`.

- [ ] **Step 2: Run and verify failure**

Expected: compile failure because the server type does not exist.

- [ ] **Step 3: Implement lifecycle and routing**

Use one `HttpListener`, a cancellation-token source, and an accept loop started by `StartAsync`. Route by `request.Url.AbsolutePath.TrimEnd('/')`, reject unauthenticated requests before routing, and write JSON errors via `System.Text.Json`. Hash the expected and presented keys with SHA-256 before `CryptographicOperations.FixedTimeEquals`. Stop cancels, stops/closes the listener, and awaits the accept loop.

- [ ] **Step 4: Run and verify pass**

Expected: the server test class passes.

- [ ] **Step 5: Commit**

```powershell
git add src/RedisMQ.Management tests/RedisMQ.Management.Tests
git commit -m "feat: add authenticated management HTTP server"
```

---

### Task 3: Vhost endpoints

**Files:**
- Modify: `src/RedisMQ.Management/BrokerManagementServer.cs`
- Test: `tests/RedisMQ.Management.Tests/ManagementVhostTests.cs`

**Interfaces:**
- Consumes: `AmqpBrokerServer.Accounts`, `BrokerAccountStore.HasVhost/AddVhost/RemoveVhost`.
- Produces: `GET /v1/vhosts`, `PUT /v1/vhosts`, `DELETE /v1/vhosts?name=`.

- [ ] **Step 1: Write failing vhost tests**

Assertions:
- `GET /v1/vhosts` returns `{"vhosts":["/"]}`.
- `PUT /v1/vhosts` with `{"name":"team"}` returns 201 and `added=true`; repeat returns 200 and `added=false`.
- `GET` then includes `team`; `DELETE /v1/vhosts?name=team` returns 204; repeat returns 404.
- Add `team`, declare a queue through the engine, then `DELETE` returns 409 and `GET` still includes `team`.
- `PUT {"name":""}` returns 400 and does not add a vhost.
- A vhost name containing `/` round-trips through the JSON body and query string.

- [ ] **Step 2: Run and verify failure**

Expected: 404/405 because routes are absent.

- [ ] **Step 3: Implement vhost routes**

Read bodies with the configured byte cap. Map `BrokerConfigurationException` to 400 and `InvalidOperationException` from removal to 409. Return 201 when added, 200 when already present, 204 when removed, 404 when absent.

- [ ] **Step 4: Run and verify pass**

Expected: vhost tests pass.

- [ ] **Step 5: Commit**

```powershell
git add src/RedisMQ.Management tests/RedisMQ.Management.Tests
git commit -m "feat: expose vhost management over HTTP"
```

---

### Task 4: User and permission endpoints

**Files:**
- Modify: `src/RedisMQ.Management/BrokerManagementServer.cs`
- Test: `tests/RedisMQ.Management.Tests/ManagementUserTests.cs`

**Interfaces:**
- Consumes: `BrokerAccountStore.Users/FindUser/SetUser/RemoveUser`.
- Produces: `GET /v1/users[?name=]`, `PUT /v1/users`, `DELETE /v1/users?name=`.

- [ ] **Step 1: Write failing user tests**

Assertions:
- `PUT /v1/users` with `{"name":"alice","password":"pw","permissions":[{"vhost":"/","configure":".*","write":".*","read":".*"}]}` returns 201.
- `GET /v1/users` returns alice with permissions and no credential field or PBKDF2 text in the raw body.
- `GET /v1/users?name=alice` returns one user; unknown returns 404.
- A second `PUT` with `passwordHash` returns 200 and replaces the record.
- `DELETE /v1/users?name=alice` returns 204; repeat returns 404.
- A request with both `password` and `passwordHash` returns 400 and leaves the prior account unchanged.
- An invalid permission regex returns 400 and leaves the prior account unchanged.
- `PUT` without a name returns 400.

- [ ] **Step 2: Run and verify failure**

Expected: routes absent.

- [ ] **Step 3: Implement user routes**

Deserialize a private request record with `Name`, `Password`, `PasswordHash`, `Permissions`. Determine create vs replace with `FindUser` before `SetUser`. Map validation failures to 400. Project responses to a private record containing only name and permissions.

- [ ] **Step 4: Run and verify pass**

Expected: user tests pass.

- [ ] **Step 5: Commit**

```powershell
git add src/RedisMQ.Management tests/RedisMQ.Management.Tests
git commit -m "feat: expose user and permission management over HTTP"
```

---

### Task 5: Request limits, docs, packaging and full verification

**Files:**
- Modify: `src/RedisMQ.Management/BrokerManagementServer.cs`
- Test: `tests/RedisMQ.Management.Tests/ManagementServerTests.cs`
- Modify: `README.md`, `docs/API.md`, `docs/ARCHITECTURE.md`, `docs/PACKAGING.md`, `docs/DEVELOPMENT.md`, `docs/index.md`

- [ ] **Step 1: Write the failing oversized-body test**

Set `MaxRequestBodyBytes = 32`, send a larger `PUT /v1/vhosts`, assert 413 and no vhost mutation.

- [ ] **Step 2: Run and verify failure**

Expected: current server accepts or returns 400, not 413.

- [ ] **Step 3: Implement the body cap and response cleanup**

Check `ContentLength64` first and enforce the same limit while reading. Ensure every response closes its output stream and errors do not leak stack traces.

- [ ] **Step 4: Update docs and package metadata**

- README: fourth package, run command and expected count for the new suite, project layout, endpoint/curl example, security note (TLS termination upstream), and remove the HTTP item from What's Next.
- `docs/PACKAGING.md`: package table row and usage snippet.
- `docs/API.md`: `RedisMQ.Management` namespace, options and server signatures, endpoint table.
- `docs/ARCHITECTURE.md`: replace "no HTTP admin endpoint" with the optional package boundary.
- `docs/DEVELOPMENT.md` and `docs/index.md`: test table/counts and remaining-work wording.
- Keep the connection/channel profiles roadmap item.

- [ ] **Step 5: Run the full matrix**

Commands:
- `dotnet build RedisMQ.sln -c Release`
- Broker, Redis, Conformance, Hosting and Management test DLLs
- `tests/clients/run.ps1 -SkipPrepare -SkipMissing`
- Redis must be listening on `127.0.0.1:6379`.

Expected: 0 warnings/errors, all suites pass, 9/9 for each client.

- [ ] **Step 6: Commit and push**

```powershell
git add -A
git commit -m "feat: add optional HTTP management API"
git push origin main
```
