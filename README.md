# ticket-service

A Spring Boot service that lets customers **reserve** (HU1) and **cancel** (HU2) tickets for events with limited
capacity. It sits in front of two external services it does not own:

| Service | What it owns | What we use it for |
|---|---|---|
| **Customer service** | Customer records and their status | Is this customer allowed to reserve? (`ACTIVE` only) |
| **Event service** (the provider) | The ticket inventory, **shared with other sales channels** | Atomically reserve / cancel a ticket, check availability |

The service is built to fulfil HU1 and HU2 exactly. It never confirms a reservation the provider did not confirm, never
lets a repeated request create a second reservation, and stays up and gives clear answers when either dependency is
slow or down.

**Stack:** Java 25 · Spring Boot 3.5 · Gradle (Kotlin DSL) · PostgreSQL 17 · Flyway · Resilience4j (circuit breaker + retry) ·
JDBC (`JdbcClient`) · virtual threads · JUnit 5 + Testcontainers.

---

## Table of contents

1. [Quick start](#1-quick-start)
2. [Architecture](#2-architecture)
3. [Why there is no local ticket counter](#3-why-there-is-no-local-ticket-counter)
4. [API reference](#4-api-reference)
5. [How a reservation works, step by step](#5-how-a-reservation-works-step-by-step)
6. [The reservation state machine](#6-the-reservation-state-machine)
7. [Idempotency: `operationId`](#7-idempotency-operationid)
8. [Concurrency: how double booking is made impossible](#8-concurrency-how-double-booking-is-made-impossible)
9. [How a cancellation works](#9-how-a-cancellation-works)
10. [The reconciler: cleaning up unknown outcomes](#10-the-reconciler-cleaning-up-unknown-outcomes)
11. [Resilience: timeouts, retries, circuit breakers, fallbacks](#11-resilience-timeouts-retries-circuit-breakers-fallbacks)
12. [Failure matrix](#12-failure-matrix)
13. [Acceptance criteria → mechanism → test](#13-acceptance-criteria--mechanism--test)
14. [Error model](#14-error-model)
15. [Database](#15-database)
16. [Configuration reference](#16-configuration-reference)
17. [The local simulator (`mocks/Downstream.java`)](#17-the-local-simulator-mocksdownstreamjava)
18. [Testing](#18-testing)
19. [Observability](#19-observability)
20. [Guided curl walkthrough](#20-guided-curl-walkthrough)
21. [Design decisions and trade-offs](#21-design-decisions-and-trade-offs)
22. [Known limitations and next steps](#22-known-limitations-and-next-steps)

---

## 1. Quick start

### Prerequisites
- JDK 25 (Gradle's toolchain will use it; `java -version` should say 25)
- Docker (for local Postgres and for the integration tests via Testcontainers)
- Nothing else. The Gradle wrapper (`./gradlew`) downloads Gradle and all dependencies.

### Run it locally

```bash
# 1. Database: local Postgres 17 on :5432 (db/user/password = tickets)
docker compose up -d

# 2. Downstream services: the customer + event services are not reachable yet,
#    so a local stand-in with the same contracts runs on :9090
java mocks/Downstream.java

# 3. The service itself on :8080 (Flyway creates the schema on first start)
./gradlew bootRun
#    port 8080 taken?  ./gradlew bootRun --args='--server.port=18080'
```

### Try it

```bash
curl -s -X POST localhost:8080/api/v1/events/EVENT-001/reservations \
  -H 'Content-Type: application/json' \
  -d '{"customerId":"CUST-001","ticketId":"TKT-042","operationId":"op-1"}'
# {"reservationId":"RES-f182a4a5","eventId":"EVENT-001","ticketId":"TKT-042","customerId":"CUST-001","status":"CONFIRMED"}
```

### Test it

```bash
./gradlew test                                # 14 tests; starts a throwaway Postgres container, no network to real services
URL=http://localhost:8080 ./load-test.sh      # 500 customers race for 100 tickets → expect 100x 201, 400x 409
```

### Stop / clean up

```bash
docker compose down        # stops Postgres, keeps the data volume
docker compose down -v     # also deletes the data volume (all reservations)
```

---

## 2. Architecture

```mermaid
flowchart LR
    client[Client / other front-ends]
    subgraph ticket-service
        ctrl[ReservationController<br/>validation, HTTP mapping]
        svc[ReservationService<br/>state machine, idempotency,<br/>reconciler]
        err[ErrorHandler<br/>contract error shape]
        cc[CustomerClient<br/>Retry + CircuitBreaker]
        ec[EventsClient<br/>Retry + CircuitBreaker]
        db[(PostgreSQL<br/>reservation table)]
    end
    cs[Customer service<br/>GET /api/v1/customers/id]
    es[Event service<br/>availability · reserve · cancel]
    other[Other sales channels]

    client -->|HTTP| ctrl --> svc
    svc --> cc -->|HTTP| cs
    svc --> ec -->|HTTP| es
    svc --> db
    other -->|compete for the same tickets| es
```

### Source files

| File | Responsibility |
|---|---|
| `TicketApplication.java` | Spring Boot entry point; enables scheduling (for the reconciler). |
| `ReservationController.java` | The HTTP API: paths, request validation (`@NotBlank`), status codes. No business logic. |
| `ReservationService.java` | All business rules: customer eligibility, idempotency, the state machine, cancellation, the reconciler, availability fallback. |
| `CustomerClient.java` | Calls `GET /api/v1/customers/{id}`. Maps 404 → `Customer not found`. Wrapped in Retry + CircuitBreaker `customers`. |
| `EventsClient.java` | Calls the event service's availability / reserve / cancel. Adds `partnerId`, forwards `operationId`. Converts the provider's 404/409 into `ApiException` carrying the provider's own message. Wrapped in Retry + CircuitBreaker `events`. |
| `ApiException.java` | "A definitive answer for the client": an HTTP status + message. Also the signal that tells the circuit breaker "the dependency answered, it is not sick". |
| `ErrorHandler.java` | Turns every error into the contract shape `{"status","error","message"}`. |
| `db/migration/V1__reservation.sql` | The schema, applied by Flyway. |
| `application.yml` | Datasource, timeouts, circuit breaker / retry tuning, downstream URLs, partner id. |
| `mocks/Downstream.java` | A single-file, dependency-free simulator of both downstream services (see §17). Not part of the build. |
| `load-test.sh` | 500 concurrent reservations via curl. |
| `docker-compose.yml` | Local Postgres. |

### Request threading

`spring.threads.virtual.enabled: true` makes Tomcat run every request on a **virtual thread**. A request spends most of
its time waiting on the customer service, the event service, and Postgres. Virtual threads park cheaply while they
wait, so hundreds of in-flight requests don't use up a fixed pool of 200 platform threads. The real limits are the
Postgres pool (20 connections, held only for single short statements) and the downstream services themselves.

---

## 3. Why there is no local ticket counter

From the exercise context: *"La compañía comparte el inventario del evento con otros canales de venta, por lo que la
disponibilidad puede cambiar mientras una solicitud está siendo procesada."*

The event service is the **single source of truth** for who holds which ticket. Other channels sell from the same pool
at the same time. So:

- We **do not** keep our own "available = 73" counter. It would go stale the moment another channel sells a ticket.
- We **do not** call `GET /availability` before reserving. The contract calls availability *orientative*: a ticket that
  looks free can be taken milliseconds later. Checking first and then reserving is a classic time-of-check/time-of-use
  race, and it costs an extra network hop for nothing.
- The **only** check that counts is the provider's reserve call itself (`POST .../reservations`). It is atomic on the
  provider's side: it either gives us the ticket (`201`) or tells us it's gone (`409 Ticket already reserved`). That is
  exactly "la entrada debe encontrarse disponible **al momento de confirmar** la reserva".

What our database *does* hold is **our own record of every reservation attempt**. We need it for idempotency (§7),
for local double-booking protection (§8), for cancellation (§9), and for recovering from unknown outcomes (§10).

---

## 4. API reference

The public API mirrors the provider's contract: same paths, same response shapes, same error format. A client that
knows the provider contract already knows this API. The one difference is that **`partnerId` is ours to add**. Clients
don't send it; the service injects it from configuration. If a client sends it anyway it is ignored.

All errors look like this:

```json
{"status": 409, "error": "Conflict", "message": "Ticket already reserved: TKT-042"}
```

### 4.1 `POST /api/v1/events/{eventId}/reservations` — reserve a ticket (HU1)

**Request**

```http
POST /api/v1/events/EVENT-001/reservations
Content-Type: application/json

{"customerId": "CUST-001", "ticketId": "TKT-042", "operationId": "7f9c2b1e-..."}
```

| Field | Type | Required | Meaning |
|---|---|---|---|
| `customerId` | String | yes | The customer reserving. Must exist and be `ACTIVE` in the customer service. |
| `ticketId` | String | yes | The specific ticket to reserve. |
| `operationId` | String | yes | **Idempotency key**, unique per logical reservation attempt (a UUID generated by the client is ideal). Send the *same* value when retrying the *same* request. |

**Responses**

| Status | When | `message` |
|---|---|---|
| `201 Created` | Reserved and confirmed by the provider. Also returned when the same `operationId` is repeated after success (same body, same `reservationId`). | — (body is the reservation) |
| `400 Bad Request` | A required field is missing or blank, or the JSON is malformed. | `customerId: must not be blank; operationId: must not be blank; ticketId: must not be blank` / `Malformed JSON request` |
| `404 Not Found` | Unknown customer, event, or ticket. | `Customer not found: CUST-999` / `Event not found: EVENT-999` / `Ticket not found: TKT-999` |
| `409 Conflict` | The ticket is taken (by us or another channel). | `Ticket already reserved: TKT-042` |
| `409 Conflict` | The customer already has a live reservation for this event. | `Customer already has reservation for event` |
| `409 Conflict` | The `operationId` was already used with a different customer/ticket/event. | `operationId already used for a different request: op-1` |
| `409 Conflict` | An identical request with this `operationId` is being processed right now. | `Operation already in progress: op-1` |
| `409 Conflict` | This `operationId` produced a reservation that has since been cancelled. | `Reservation already cancelled: RES-…` |
| `409 Conflict` | This `operationId`'s outcome was unknown, nobody retried, and the reconciler released it (§10). | `Operation expired, use a new operationId: op-1` |
| `422 Unprocessable Entity` | The customer exists but is `INACTIVE` or `BLOCKED`. | `Customer not enabled to reserve: CUST-007 (BLOCKED)` |
| `500 Internal Server Error` | Unexpected error, or the provider rejected our request as malformed (a contract mismatch on our side). | `Unexpected error` / `Event service rejected the request: 400 BAD_REQUEST` |
| `503 Service Unavailable` | The customer service can't be reached, so eligibility can't be verified. Nothing was reserved. | `Reservation not completed: customer service unavailable` |
| `503 Service Unavailable` | The event service can't be reached or timed out. **Retrying with the same `operationId` is safe.** | `Reservation not completed: event service unavailable. Retrying with the same operationId is safe` |

**Success body**

```json
{"reservationId":"RES-f182a4a5","eventId":"EVENT-001","ticketId":"TKT-042","customerId":"CUST-001","status":"CONFIRMED"}
```

`reservationId` is the provider's id. Use it to cancel.

### 4.2 `DELETE /api/v1/events/{eventId}/reservations/{reservationId}` — cancel (HU2)

| Status | When |
|---|---|
| `200 OK` (empty body) | Cancelled. The ticket is available again at the provider, and the customer can reserve again. |
| `200 OK` (empty body) | Already cancelled. No call is made and nothing changes (idempotent). |
| `404 Not Found` | We have no reservation with that id for that event: `Reservation not found: RES-xyz`. |
| `503 Service Unavailable` | The event service could not confirm the cancellation. **The reservation is still active, on both sides.** Retry later. |
| `500 Internal Server Error` | Unexpected error. |

### 4.3 `GET /api/v1/events/{eventId}/availability` — orientative availability

A pass-through of the provider's response, returned **untouched** so no field of the contract is lost, e.g.:

```json
{"eventId":"EVENT-001","totalCapacity":100,"availableTickets":73,"availableTicketIds":["TKT-001", "..."]}
```

| Status | When |
|---|---|
| `200 OK` | Fresh answer from the provider, **or the last known answer** if the provider is unavailable (it's advisory anyway, see §11.5). |
| `404 Not Found` | `Event not found: EVENT-999`. |
| `503 Service Unavailable` | Provider unavailable and no previous answer is cached for that event. |

### 4.4 Operational endpoints

| Endpoint | Purpose |
|---|---|
| `GET /actuator/health` | Liveness/readiness, including DB and both circuit breakers. |
| `GET /actuator/circuitbreakers` | State (`CLOSED` / `OPEN` / `HALF_OPEN`) and metrics of each breaker. |

---

## 5. How a reservation works, step by step

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant S as ticket-service
    participant DB as Postgres
    participant CS as Customer service
    participant ES as Event service

    C->>S: POST /events/E/reservations {customerId, ticketId, operationId}
    S->>S: validate body (400 if blank)
    S->>DB: SELECT by operation_id
    alt operationId already known
        DB-->>S: row
        S-->>C: replay (201 same reservation / 409) — or continue if PENDING
    end
    S->>CS: GET /customers/{id}  (retry + breaker)
    CS-->>S: {status: ACTIVE}
    Note over S: 404 → 404 · not ACTIVE → 422 · unreachable → 503
    S->>DB: INSERT reservation (status PENDING)
    Note over DB: partial unique indexes reject a live clash → 409
    S->>ES: POST /events/E/reservations {customerId, ticketId, partnerId, operationId}  (retry + breaker)
    alt 201 Created
        ES-->>S: {reservationId}
        S->>DB: UPDATE → CONFIRMED, reservation_id (only if still PENDING)
        S-->>C: 201 {reservation}
    else 404 / 409 (definitive no)
        ES-->>S: {message}
        S->>DB: DELETE the PENDING row
        S-->>C: 404 / 409 with the provider's message
    else timeout / 5xx / breaker open (outcome unknown)
        S-->>C: 503 "retry with the same operationId is safe" (row stays PENDING)
    end
```

In words, `ReservationService.reserve(eventId, customerId, ticketId, operationId)`:

1. **Validation** (controller). All three body fields must be non-blank, otherwise `400` with every violation listed.
2. **Have we seen this `operationId` before?** One `SELECT` by primary key.
   - Seen with a *different* event/customer/ticket → `409 operationId already used for a different request`.
     An idempotency key must identify one request, never two.
   - `CONFIRMED` → return the stored reservation with `201`. **No second reservation is made, and the provider isn't called.**
   - `CANCELLED` → `409 Reservation already cancelled: RES-…`.
   - `EXPIRING` / `EXPIRED` → `409 Operation expired, use a new operationId`.
   - `PENDING` → the previous attempt's outcome is unknown. Carry on and re-send it; that's safe (§7).
3. **Is the customer enabled?** `GET /api/v1/customers/{id}`.
   - `404` → `404 Customer not found: …`
   - `status != ACTIVE` → `422 Customer not enabled to reserve: … (INACTIVE|BLOCKED)`
   - Customer service unreachable → `503`. **We fail closed:** no cached "probably active" answer, because a customer
     blocked a minute ago must not get through.
   - This check happens *before* anything is written or reserved, so a rejected customer never touches inventory.
4. **Record the attempt** (only if it's new): `INSERT ... status = 'PENDING'`. The row is "live", so the two partial unique
   indexes (§8) make the insert fail if this customer already has a live reservation for this event, or this ticket
   already has a live customer. The service then re-reads to tell the client exactly which rule they hit (`409`).
5. **Ask the provider**: `POST /api/v1/events/{eventId}/reservations` with `customerId`, `ticketId`, our `partnerId`
   and the client's `operationId`. This is the moment of truth: the provider atomically decides against every channel.
   - `201` → `UPDATE reservation SET status='CONFIRMED', reservation_id=… WHERE operation_id=… AND status='PENDING'`,
     then return `201`. The `AND status='PENDING'` matters: if the reconciler claimed this row in the meantime (§10) the
     update does nothing, and the client gets `409 expired` instead of a success we can't stand behind.
   - `409` / `404` → a definitive "no". Nothing is held at the provider, so the `PENDING` row is **deleted** (the
     customer and ticket are free again locally), and the provider's own message goes back to the client.
   - Timeout, connection error, `5xx`, or breaker open → **the outcome is unknown.** The provider might have reserved
     before the connection dropped. The row **stays `PENDING`** (the customer and ticket stay held locally) and the
     client gets `503` telling them a retry with the same `operationId` is safe.

"La reserva solo debe considerarse exitosa cuando pueda completarse correctamente" holds because the **only** code path
that returns `201` is the one where the provider returned `201` and our row moved to `CONFIRMED`.

---

## 6. The reservation state machine

```mermaid
stateDiagram-v2
    [*] --> PENDING: new operationId, customer ACTIVE, no live clash
    PENDING --> CONFIRMED: provider 201
    PENDING --> [*]: provider 404/409 (row deleted, nothing held)
    PENDING --> PENDING: provider unreachable / timeout (client may retry)
    PENDING --> EXPIRING: reconciler claims it (older than 2 min)
    EXPIRING --> EXPIRED: provider confirmed nothing is held for it
    EXPIRING --> EXPIRING: provider unreachable (retried next run)
    CONFIRMED --> CANCELLED: provider confirmed the cancellation
```

| Status | Live? (holds customer + ticket) | Meaning | Who moves it out |
|---|---|---|---|
| `PENDING` | yes | We asked (or are about to ask) the provider; answer not known yet. | Client request (→ `CONFIRMED` / deleted) or reconciler (→ `EXPIRING`) |
| `CONFIRMED` | yes | Provider confirmed. The customer has the ticket. | Cancel (→ `CANCELLED`) |
| `EXPIRING` | yes | Reconciler is making sure the provider holds nothing for this attempt. | Reconciler (→ `EXPIRED`) |
| `CANCELLED` | no | Cancelled at the provider. Terminal. | — |
| `EXPIRED` | no | Abandoned attempt, cleaned up at the provider. Terminal. | — |

**Every transition is a conditional update**: `UPDATE ... SET status = :to WHERE operation_id = :op AND status = :from`.
Postgres locks the row, re-checks the `WHERE` against the latest committed version, and exactly one concurrent caller
gets "1 row updated". Everyone else gets 0 and knows they lost the race. That's how, for example, two simultaneous
cancels (or a client retry racing the reconciler) can never both act.

Leaving a live status automatically frees the customer and ticket for new reservations, because the unique indexes
only cover live rows (§8). No separate "unlock" step exists that could be forgotten.

---

## 7. Idempotency: `operationId`

Acceptance criterion: *"Una misma solicitud realizada más de una vez no debe provocar que el cliente termine con reservas
adicionales."* Networks drop responses, users double-click, clients retry. Idempotency is enforced at **two layers**,
both keyed by the client's `operationId`:

**Layer 1: our database.** `operation_id` is the table's primary key. A repeated request finds its row and the rules in
§5 step 2 apply. For a finished request that means **the stored answer is replayed** and nothing is re-executed.

**Layer 2: the provider.** We forward the same `operationId` to the provider, whose contract says it's there *"para
idempotencia"*. Re-sending the same operation to the provider returns the original reservation instead of creating a
second one. That's what makes it safe to:
- let Resilience4j **retry a POST** automatically (normally dangerous for a non-idempotent call), and
- re-drive a `PENDING` attempt when the client retries after a `503`.

### The "lost response" scenario (the dangerous one)

```
t0  client  → POST op-1                          row op-1 = PENDING
t1  service → provider POST op-1                 provider reserves TKT-042 for CUST-001 ✔
t2  provider's response is lost / times out      service does NOT know it succeeded
t3  service → client 503 "retry with the same operationId is safe"
t4  client  → POST op-1 again                    row is PENDING → re-drive
t5  service → provider POST op-1                 provider: "already done", returns the SAME RES-f182a4a5
t6  row op-1 → CONFIRMED                         client gets 201 RES-f182a4a5 — exactly one reservation
```

Without layer 2, t5 would create a second reservation or fail with a conflict against ourselves. Without layer 1, we
couldn't tell t4 apart from a brand new request. The test
`lostResponseThenRetryWithSameOperationIdYieldsExactlyOneReservation` reproduces this exact timeline.

### Replay rules summary

| Stored state for `operationId` | Same payload repeated | Different payload |
|---|---|---|
| (none) | normal flow | normal flow |
| `PENDING` | re-check customer, re-send to provider (safe) | `409 operationId already used…` |
| `CONFIRMED` | `201` with the stored reservation, no downstream calls | `409 operationId already used…` |
| `CANCELLED` | `409 Reservation already cancelled` | `409 operationId already used…` |
| `EXPIRING` / `EXPIRED` | `409 Operation expired, use a new operationId` | `409 operationId already used…` |

**Concurrent duplicates** (the same request fired 20 times at once): one wins the `INSERT`. The others either see the
`PENDING` row and re-drive it (the provider dedupes, and every one of them ends with the *same* `reservationId`) or lose the
primary-key race and get `409 Operation already in progress`. A later retry gets the `201` replay. In every case the
provider ends up with **one** reservation (test `repeatedRequestNeverCreatesAdditionalReservations`).

**Client guidance:** generate a new UUID per *intent* to reserve and reuse it for every retry of that intent. Use a new
one only when you deliberately want a new, different attempt.

---

## 8. Concurrency: how double booking is made impossible

Two acceptance criteria are about exclusivity:
- *"Una entrada solamente puede ser asignada a un cliente."*
- *"Un cliente solamente puede tener una entrada para el mismo evento."*

The provider enforces both across all channels. We enforce them as well for our own traffic, **in the database**, with
two partial unique indexes:

```sql
CREATE UNIQUE INDEX one_ticket_per_customer ON reservation (event_id, customer_id)
    WHERE status IN ('PENDING', 'CONFIRMED', 'EXPIRING');
CREATE UNIQUE INDEX one_customer_per_ticket ON reservation (event_id, ticket_id)
    WHERE status IN ('PENDING', 'CONFIRMED', 'EXPIRING');
```

Why this design:

- **It lives in Postgres, not in the JVM.** `synchronized`, `ReentrantLock` or an in-memory map only protect one
  process. Run two instances behind a load balancer and they'd happily double-book. A unique index protects every
  instance, every thread, every restart.
- **It is atomic under concurrency.** When two transactions insert clashing rows at the same moment, Postgres makes the
  second wait for the first to commit and then rejects it with a unique violation (SQLState `23505`). Spring translates
  that to `DuplicateKeyException`, and the service answers `409`. There's no "check, then insert" window.
- **"Partial" means only live reservations count.** A cancelled or expired row no longer matches the `WHERE`, so it drops
  out of the index and the customer or ticket is immediately free again. History is kept, and exclusivity is enforced.
- **The row is claimed as `PENDING` *before* the provider call.** So while one request for `CUST-001` is still talking to
  the provider, a second concurrent request for `CUST-001` (any ticket) is rejected locally without costing a provider
  call (test `customerCannotHoldTwoTicketsForTheSameEventEvenConcurrently`: 50 simultaneous attempts, exactly 1 wins).

Everything else is **single statements in autocommit**. There are no long transactions, and **no database connection is
ever held while waiting on the network**. The provider call happens between statements. That keeps the 20-connection pool
enough for hundreds of concurrent requests.

---

## 9. How a cancellation works

`ReservationService.cancel(eventId, reservationId)`:

1. Look up our row by `reservation_id` + `event_id`. Not found → `404 Reservation not found: RES-xyz`.
   *"Solo pueden cancelarse reservas existentes."*
2. Already `CANCELLED` → return `200` immediately with **no provider call and no changes**.
   *"Repetir la cancelación de una reserva ya cancelada no debe generar efectos adicionales."*
3. **Provider first:** `DELETE /api/v1/events/{eventId}/reservations/{reservationId}` (retry + breaker; the provider's
   `DELETE` is idempotent, so retries are safe).
   - `200` → continue.
   - `404` → the provider has no such reservation. There's nothing to release, so we mark it cancelled locally (with a
     warning log) to make our record match the source of truth.
   - Unreachable / timeout / breaker open → `503 Cancellation not completed … The reservation is still active`. **Our row
     stays `CONFIRMED`.**
4. **Our record second:** `CONFIRMED → CANCELLED` (conditional). The row leaves the live set, so the customer and ticket
   are free again locally. *"Al cancelar una reserva, la entrada debe volver a estar disponible" / "Una reserva cancelada
   no puede continuar figurando como activa."*

**Why this order?** *"Si la cancelación no puede completarse correctamente, el sistema debe evitar dejar la reserva en un
estado inconsistente."* Consider the two possible crashes:

| Order | Crash between the two steps leaves… | Consistent? |
|---|---|---|
| Local first, then provider | Local says `CANCELLED`, provider still holds the ticket. We'd report the ticket free while nobody can buy it, and the customer lost it without a refund path. | ✗ |
| **Provider first, then local** (chosen) | Provider cancelled, local still `CONFIRMED`. A retry of the same `DELETE` calls the provider again, which answers `200` (idempotent), and local catches up. | ✓ self-healing |

Test `cancelDuringOutageLeavesReservationActiveEverywhere` checks this. When the order was deliberately reversed in the
code, that test failed.

---

## 10. The reconciler: cleaning up unknown outcomes

**The problem:** a `503` after a timeout means "we don't know". The provider may be holding a ticket for that
`operationId`. If the client retries, §7 resolves it. But a client that gives up leaves:
- a ticket held at the provider that nobody will ever use (bad in a shared inventory: other channels can't sell it), and
- a `PENDING` row blocking that customer and ticket locally.

We told that client *"la operación no fue realizada"*, so the right fix is to **undo** it, not quietly confirm it.

**The job:** `releaseAbandoned()` runs every 30 s (`@Scheduled(fixedDelay = 30_000)`):

1. Select rows that are `PENDING` and older than **2 minutes** (far longer than any sane client retry after a `503`),
   plus any row left in `EXPIRING` by an earlier run.
2. **Claim** each `PENDING` row with the conditional transition `PENDING → EXPIRING`. If it returns 0, a client retry
   got there first, so skip it. From here on a client retry of that `operationId` gets `409 expired` and can't confirm.
3. **Replay** the reserve with the *same* `operationId`. Because the provider is idempotent, this returns the
   reservation if one exists (and learns its `reservationId`, which we never received), or `404/409` if the provider
   holds nothing.
4. If a reservation came back → `DELETE` it at the provider.
5. Once the provider holds nothing → `EXPIRING → EXPIRED`, which frees the customer and ticket locally.
6. If the provider is unreachable at any point → leave the row `EXPIRING`. The next run retries. A crash mid-way is
   also covered, because `EXPIRING` rows are always picked up again.

Test `abandonedUnknownOutcomeIsReleasedByReconciler`: lost response → row aged 5 minutes → reconciler runs → provider
holds nothing, the old `operationId` answers `409 expired`, and the same customer can reserve again with a new one.

*Edge note:* if, during step 3, the provider has meanwhile sold that ticket to someone else, the replay answers `409`.
That correctly means "nothing held for us", and the row is expired.

---

## 11. Resilience: timeouts, retries, circuit breakers, fallbacks

The goal: **a slow or dead dependency must never take this service down or hang its clients.** Four mechanisms, in the
order a call goes through them:

```
Retry( CircuitBreaker( HTTP call with connect/read timeout ) )
```

(This nesting is Resilience4j's default aspect order. Every retry attempt passes through the breaker, so the breaker sees
the real failure rate, and once it opens, retries stop immediately.)

### 11.1 Timeouts: never wait forever

| Setting | Value | Why |
|---|---|---|
| `spring.http.client.connect-timeout` | 500 ms | A healthy service accepts a connection in a few ms. 500 ms means it's down or unreachable. |
| `spring.http.client.read-timeout` | 1 s | Upper bound for one response. |

Worst case for one downstream call: 3 attempts × 1 s + 100 ms + 200 ms backoff ≈ **3.3 s**, and then the client gets a
clear `503`. Once the breaker is open, the answer takes **milliseconds**. (Measured: an earlier 2 s timeout gave 6.3 s
worst case, which is why it was lowered.)

### 11.2 Retry: absorb blips, only when safe

| Setting | Value |
|---|---|
| `max-attempts` | 3 (1 call + 2 retries) |
| `wait-duration` | 100 ms, exponential ×2 → waits of 100 ms, then 200 ms |
| `retry-exceptions` | `HttpServerErrorException` (5xx), `ResourceAccessException` (timeouts, connection refused/reset) |

Things that are **never** retried:
- `ApiException`: a 404/409/422-style answer. Asking again gives the same answer.
- `CallNotPermittedException`: the breaker is open. Retrying would defeat its purpose.

Retrying the **POST** reserve is safe *only* because of `operationId` (§7). Retrying the `DELETE` is safe because the
provider's cancel is idempotent. `GET`s are naturally safe.

### 11.3 Circuit breaker: stop hammering a sick dependency

One breaker **per downstream service** (`customers`, `events`), because a service that's down is down for all of its
endpoints. Shared settings:

| Setting | Value | Meaning |
|---|---|---|
| `sliding-window-type` / `size` | COUNT_BASED / 20 | Judge health on the last 20 calls. |
| `minimum-number-of-calls` | 10 | Don't judge on less evidence than 10 calls. |
| `failure-rate-threshold` | 50 % | ≥ 50 % failures → **OPEN**. |
| `slow-call-duration-threshold` / `slow-call-rate-threshold` | 800 ms / 50 % | ≥ 50 % of calls slower than 800 ms also → **OPEN** (slow is the new down). |
| `wait-duration-in-open-state` | 10 s | While OPEN, every call fails instantly without touching the network. |
| `automatic-transition-from-open-to-half-open-enabled` | true | After 10 s, move to **HALF_OPEN** on its own. |
| `permitted-number-of-calls-in-half-open-state` | 3 | Let 3 trial calls through: mostly OK → **CLOSED**, otherwise → OPEN again. |
| `ignore-exceptions` | `com.tickets.ApiException` | A 404/409 is the dependency **answering correctly**, not failing. Customers mistyping ids must never trip the breaker. |

```mermaid
stateDiagram-v2
    CLOSED --> OPEN: ≥50% failed or slow (of last 20, min 10)
    OPEN --> HALF_OPEN: after 10 s
    HALF_OPEN --> CLOSED: trial calls succeed
    HALF_OPEN --> OPEN: trial calls fail
```

What an open breaker buys: while the event service is down, each reservation fails in about **3 ms** instead of 3.3 s.
Threads aren't stuck and the dependency gets breathing room to recover. Observed in the local demo: `503` in 0.003 s,
automatic recovery after the service came back.

> Note: with a dependency failing ~50 % of the time, the breaker will open even though retries were absorbing some of
> the failures, since it counts every attempt. That's by design at a 50 % threshold. Raise it if your provider is
> known to be flaky but alive.

### 11.4 Per-dependency failure policy (the fallbacks)

Not every dependency gets the same treatment. The rule is **how dangerous a wrong answer is**:

| Dependency / call | When unavailable | Why |
|---|---|---|
| Customer service (eligibility) | **Fail closed** → `503`, nothing reserved | A cached "ACTIVE" could let a blocked customer through. Correctness beats availability here. |
| Event service: reserve | **Fail** → `503`, attempt kept `PENDING`, retry with same `operationId` is safe | Only the provider can say whether a ticket is free. Guessing means overselling. |
| Event service: cancel | **Fail** → `503`, reservation stays active on both sides | Never report a cancellation the provider didn't make (§9). |
| Event service: availability | **Degrade** → serve the last known answer for that event | The contract itself calls it orientative. A few seconds stale beats an error, and reservations never rely on it. |

### 11.5 What the client always gets

A **clear, contract-shaped answer** that says the operation was *not* performed and whether retrying is safe. Never a
hang, never a stack trace, never a false success.

---

## 12. Failure matrix

What happens when things break at each point of a reservation:

| Failure | Client gets | Local row | Provider | Recovery |
|---|---|---|---|---|
| Customer service down / slow | `503` | none written | untouched | Client retries later (any `operationId`) |
| Customer 404 / not ACTIVE | `404` / `422` | none written | untouched | — |
| DB unreachable | `500` | — | untouched | Hikari reconnects when DB is back |
| Local clash (customer or ticket already live) | `409` | insert rejected | untouched | — |
| Provider 409 (sold on another channel, or customer has one elsewhere) | `409` provider message | deleted | nothing held | — |
| Provider 404 (event/ticket) | `404` provider message | deleted | nothing held | — |
| Provider down **before** it processed the request | `503` | `PENDING` | nothing held | Client retry with same `operationId`, or reconciler expires it |
| Provider processed it, **response lost** | `503` | `PENDING` | ticket held | Client retry → `201` with the same reservation; or reconciler cancels it |
| Service crashes right after provider `201`, before `CONFIRMED` | connection dropped | `PENDING` | ticket held | Same as above |
| Cancel: provider down | `503` "still active" | `CONFIRMED` | still held | Client retries `DELETE` |
| Cancel: provider done, service crashes before local update | connection dropped | `CONFIRMED` | cancelled | Retried `DELETE` → provider `200` (idempotent) → local catches up |
| Reconciler: provider down | — | `EXPIRING` | maybe held | Next run (every 30 s) |

---

## 13. Acceptance criteria → mechanism → test

### HU1 — Reservar una entrada

| Criterion | Mechanism | Test |
|---|---|---|
| El cliente debe estar habilitado | `GET /customers/{id}`, only `ACTIVE` passes; fail closed on outage | `disabledCustomerIsRejectedWithoutTouchingInventory`, `customerServiceDownFailsClosed` |
| Disponible al momento de confirmar | No pre-check; the provider's atomic reserve decides | `ticketTakenByAnotherChannelMidRequestIsNotConfirmed` |
| Una entrada → un cliente | Provider + `one_customer_per_ticket` partial unique index | `fiveHundredCustomersRaceForOneHundredTickets` |
| Un cliente → una entrada por evento | Provider + `one_ticket_per_customer` partial unique index | `customerCannotHoldTwoTicketsForTheSameEventEvenConcurrently` |
| Exitosa solo si se completa correctamente | `201` only after provider `201` + conditional `PENDING→CONFIRMED` | `lostResponseThenRetry…`, `ticketTaken…` |
| Si deja de estar disponible, no se confirma | Provider `409` → row deleted → `409` to client | `ticketTakenByAnotherChannelMidRequestIsNotConfirmed` |
| Misma solicitud repetida → sin reservas adicionales | `operationId` as PK + forwarded to provider | `repeatedRequestNeverCreatesAdditionalReservations`, `lostResponseThenRetry…` |
| Respuesta clara si no se completa | Contract error shape; `503` messages say "not completed" and whether retry is safe | `validationErrorsFollowTheContract` + all of the above |

### HU2 — Cancelar una reserva

| Criterion | Mechanism | Test |
|---|---|---|
| Solo reservas existentes | Lookup by `reservation_id` → `404` | `cancelFreesTheTicketAndRepeatingItHasNoFurtherEffects` |
| La entrada vuelve a estar disponible | Provider `DELETE`; row leaves the live set | same (another customer then reserves that ticket) |
| Cancelada no figura como activa | Status `CANCELLED`, not in the partial indexes | same (the customer can reserve again) |
| Repetir no genera efectos adicionales | Already `CANCELLED` → `200`, provider not called | same (`verify(events, times(1)).cancel(...)`) |
| Sin estados inconsistentes si falla | Provider first, local second | `cancelDuringOutageLeavesReservationActiveEverywhere` |

---

## 14. Error model

- `ApiException(HttpStatus, message)` is thrown for every *expected* outcome that isn't a success. `ErrorHandler`
  renders it as `{"status","error","message"}`, where `error` is the standard reason phrase.
- Validation errors list **every** violated field, sorted by field name, joined with `; `.
- Malformed JSON → `400 Malformed JSON request`.
- Spring's own errors (unknown route, wrong method) keep their status code, in the same shape.
- Anything unexpected → `500 Unexpected error`, with the full stack trace **in the log only**, never in the response.
- Provider messages for `404`/`409` are **passed through verbatim** (e.g. `Ticket already reserved: TKT-042`), so our
  clients see exactly what the contract promises.

---

## 15. Database

PostgreSQL 17. The schema is managed by **Flyway**: migrations live in `src/main/resources/db/migration`, run
automatically at startup, and are recorded in `flyway_schema_history`. To change the schema, add `V2__….sql`. Never edit
an applied migration.

```sql
CREATE TABLE reservation (
    operation_id   VARCHAR(100) PRIMARY KEY,          -- client's idempotency key
    event_id       VARCHAR(50)  NOT NULL,
    customer_id    VARCHAR(50)  NOT NULL,
    ticket_id      VARCHAR(50)  NOT NULL,
    status         VARCHAR(16)  NOT NULL CHECK (status IN ('PENDING','CONFIRMED','CANCELLED','EXPIRING','EXPIRED')),
    reservation_id VARCHAR(100) UNIQUE,               -- provider's id, set on CONFIRMED
    created_at     TIMESTAMPTZ  NOT NULL
);
-- + the two partial unique indexes from §8
-- + (status, created_at) index for the reconciler's scan
```

| Constraint / index | Protects |
|---|---|
| `PRIMARY KEY (operation_id)` | One row per operation → idempotency |
| `UNIQUE (reservation_id)` | A provider reservation maps to exactly one of our operations |
| `CHECK (status IN …)` | No invented states, even from a manual SQL fix |
| `one_ticket_per_customer` (partial) | One live reservation per customer per event |
| `one_customer_per_ticket` (partial) | One live customer per ticket |
| `reservation_status_created` | Keeps the reconciler's periodic scan cheap as the table grows |

Access is plain SQL through Spring's `JdbcClient`. Rows map to Java records. There's no ORM: every statement is visible
and every concurrency-relevant `WHERE` clause is explicit.

---

## 16. Configuration reference

All in `src/main/resources/application.yml`. Anything can be overridden by environment variable or `--key=value`.

| Property | Env var | Default | Meaning |
|---|---|---|---|
| `spring.datasource.url` | `DB_URL` | `jdbc:postgresql://localhost:5432/tickets` | Postgres JDBC URL |
| `spring.datasource.username` | `DB_USER` | `tickets` | |
| `spring.datasource.password` | `DB_PASSWORD` | `tickets` | **Local default only. Always set it outside local dev.** |
| `spring.datasource.hikari.maximum-pool-size` | | 20 | DB connections (held only per statement) |
| `clients.customers.url` | `CLIENTS_CUSTOMERS_URL` | `http://localhost:9090` | Customer service base URL |
| `clients.events.url` | `CLIENTS_EVENTS_URL` | `http://localhost:9090` | Event service base URL |
| `clients.events.partner-id` | `CLIENTS_EVENTS_PARTNER_ID` | `COMPANY-XX` | Our company's `partnerId` sent on every reserve |
| `spring.http.client.connect-timeout` | | 500ms | |
| `spring.http.client.read-timeout` | | 1s | |
| `server.port` | `SERVER_PORT` | 8080 | |
| `resilience4j.circuitbreaker.*` / `resilience4j.retry.*` | | see §11 | |

Constants in code: reconciler period **30 s** and abandonment threshold **2 min** (`ReservationService`).

To point at the real services once they're reachable:

```bash
CLIENTS_CUSTOMERS_URL=https://customers.example.com \
CLIENTS_EVENTS_URL=https://events.example.com \
CLIENTS_EVENTS_PARTNER_ID=OUR-REAL-PARTNER-ID \
DB_URL=jdbc:postgresql://db-host:5432/tickets DB_USER=… DB_PASSWORD=… \
java -jar build/libs/ticket-service.jar
```

---

## 17. The local simulator (`mocks/Downstream.java`)

The real customer and event services aren't reachable yet, so `mocks/Downstream.java` implements **both contracts**
on `:9090`. It's a single file using only the JDK's built-in HTTP server: no dependencies, and not part of the Gradle
build. Run it with `java mocks/Downstream.java`.

**Data**

| | |
|---|---|
| Customers | `CUST-001` … `CUST-600` are `ACTIVE`. `CUST-INACTIVE` is `INACTIVE`, `CUST-BLOCKED` is `BLOCKED`. Any other id → `404 {"error":"Customer not found: …"}` |
| Events | `EVENT-001` only; any other → `404 Event not found` |
| Tickets | `TKT-001` … `TKT-100`; anything else → `404 Ticket not found` |

**Behaviour** (matching the contract): one customer per ticket, one ticket per customer (`409` with the contract's
messages), idempotent on `operationId` (a replay returns the original reservation), `DELETE` is idempotent (`200` when
already cancelled), and availability lists the free ticket ids. State is in memory and resets on restart.

**Simulating another sales channel** (sell a ticket behind our back):

```bash
curl -X POST localhost:9090/api/v1/events/EVENT-001/reservations \
  -d '{"customerId":"SOMEONE","ticketId":"TKT-050","partnerId":"OTHER-CHANNEL","operationId":"x1"}'
```

**Breaking things on purpose**:

```bash
curl -X POST 'localhost:9090/__mode/events?set=down'      # every call → 503
curl -X POST 'localhost:9090/__mode/events?set=slow'      # every call sleeps 5 s (> our 1 s timeout)
curl -X POST 'localhost:9090/__mode/events?set=flaky'     # 50 % of calls → 503
curl -X POST 'localhost:9090/__mode/events?set=up'        # healthy again
# same for /__mode/customers
```

Killing the process simulates connection-refused.

---

## 18. Testing

```bash
./gradlew test
```

Two test classes, 14 tests. **None of them talk to the real downstream services.**

### `ClientContractTest` (no Spring context, no DB)
Uses Spring's `MockRestServiceServer` to check that our HTTP clients speak the documented contracts **exactly**:
the right paths and methods, the request body includes `partnerId` and `operationId`, the provider's `404`/`409` messages
are surfaced verbatim, and the customer `404` is mapped.

### `ReservationServiceTest` (full Spring context, **real Postgres via Testcontainers**)
The service runs for real against a throwaway `postgres:17-alpine` container that Testcontainers starts and removes.
The partial unique indexes and conditional updates being tested are therefore the real Postgres ones, not an imitation.
The two HTTP clients are replaced by a `FakeProvider`: a thread-safe, in-memory model of the provider's rules
(ticket uniqueness, customer uniqueness, idempotency on `operationId`, idempotent cancel) that can also simulate
"reserved but the response was lost".

| Test | Proves |
|---|---|
| `fiveHundredCustomersRaceForOneHundredTickets` | 500 virtual threads released at the same instant (5 per ticket) → exactly 100 reservations, 100 distinct tickets, no double booking |
| `customerCannotHoldTwoTicketsForTheSameEventEvenConcurrently` | 50 simultaneous attempts by one customer → exactly 1 |
| `repeatedRequestNeverCreatesAdditionalReservations` | 20 concurrent + 1 later copy of one request → one reservation, same id everywhere; reusing the id for another ticket → 409 |
| `disabledCustomerIsRejectedWithoutTouchingInventory` | BLOCKED → 422, provider never called |
| `customerServiceDownFailsClosed` | Customer service down → 503, provider never called |
| `ticketTakenByAnotherChannelMidRequestIsNotConfirmed` | Sold elsewhere → 409 with provider's message, nothing confirmed |
| `lostResponseThenRetryWithSameOperationIdYieldsExactlyOneReservation` | The §7 timeline |
| `abandonedUnknownOutcomeIsReleasedByReconciler` | The §10 cleanup |
| `cancelFreesTheTicketAndRepeatingItHasNoFurtherEffects` | HU2 end to end, idempotent cancel, 404 for unknown |
| `cancelDuringOutageLeavesReservationActiveEverywhere` | §9 ordering |
| `validationErrorsFollowTheContract` | Exact 400 body via MockMvc |

**The tests catch real bugs.** They were checked by deliberately breaking the code:
- letting a double cancel release a reservation twice → a test failed
- marking cancelled locally *before* the provider confirmed → a test failed
- forgetting an attempt after an unknown outcome → a test failed

### Load test against a running instance

```bash
URL=http://localhost:8080 ./load-test.sh
#  100 201
#  400 409
# availability:
# "availableTickets":0
```

500 customers (`CUST-001`…`CUST-500`), 200 in flight at a time, 5 competing for each of the 100 tickets. Measured
locally: about 3 s for all 500 against the simulator.

---

## 19. Observability

- `GET /actuator/health` shows `UP`/`DOWN` for the DB and each circuit breaker (with details).
- `GET /actuator/circuitbreakers` shows state and failure/slow rates per breaker. Watch it flip to `OPEN` in the demo.
- Logs worth alerting on:
  - `WARN provider has no reservation …, marking it cancelled locally`: our record and the provider disagreed.
  - `ERROR unexpected error`: a real bug; the full stack trace is logged.

---

## 20. Guided curl walkthrough

With Postgres, the simulator and the service running (service on `:8080`):

```bash
A=localhost:8080/api/v1/events/EVENT-001; M=localhost:9090
res() { curl -s -w "  [%{http_code}]\n" -X POST $A/reservations -H 'Content-Type: application/json' \
          -d "{\"customerId\":\"$1\",\"ticketId\":\"$2\",\"operationId\":\"$3\"}"; }

res CUST-001 TKT-042 op-1          # 201 CONFIRMED
res CUST-001 TKT-042 op-1          # 201, SAME reservationId (idempotent replay)
res CUST-001 TKT-043 op-2          # 409 Customer already has reservation for event
res CUST-002 TKT-042 op-3          # 409 Ticket already reserved: TKT-042
res CUST-BLOCKED TKT-001 op-4      # 422 Customer not enabled to reserve
res CUST-999 TKT-001 op-5          # 404 Customer not found: CUST-999
res CUST-002 TKT-999 op-6          # 404 Ticket not found: TKT-999

RID=$(res CUST-001 TKT-042 op-1 | grep -o 'RES-[a-z0-9]*')
curl -s -w "[%{http_code}]\n" -X DELETE $A/reservations/$RID   # 200, empty
curl -s -w "[%{http_code}]\n" -X DELETE $A/reservations/$RID   # 200 again, no effect
res CUST-002 TKT-042 op-7          # 201: the ticket is free again

curl -s -X POST "$M/__mode/events?set=down"
for i in $(seq 10 25); do res CUST-0$i TKT-0$i op-$i; done       # 503s, the last ones in ~3 ms
curl -s localhost:8080/actuator/circuitbreakers                  # events: OPEN
curl -s $A/availability                                          # last known answer, still 200
curl -s -X POST "$M/__mode/events?set=up"; sleep 11
res CUST-010 TKT-010 op-10         # 201: the same operationId that got 503 now completes
```

---

## 21. Design decisions and trade-offs

| Decision | Alternative | Why this one |
|---|---|---|
| Provider is the source of truth; no local counter | Local stock counter synced with provider | Inventory is shared with other channels; a local counter is stale by design. |
| No availability pre-check before reserving | Check, then reserve | TOCTOU race + wasted call; the contract says availability is orientative. |
| Exclusivity via Postgres partial unique indexes | JVM locks, `SELECT … FOR UPDATE`, Redis locks | Works across instances, atomic, no lock bookkeeping, frees itself when status changes. |
| Plain SQL (`JdbcClient`) | JPA/Hibernate | Concurrency lives in the exact `WHERE` clauses; an ORM would hide them. |
| Remote calls outside DB transactions | One transaction around everything | Never hold a DB connection while waiting on the network; that's how pools starve under load. |
| Retry POST reserve | Never retry POSTs | Safe here specifically because of `operationId`; turns transient blips into successes. |
| Keep `PENDING` on unknown outcome + reconciler | Delete the row / mark failed immediately | Deleting could orphan a ticket held at the provider; keeping it lets retries resolve it exactly-once. |
| Compensate (cancel) abandoned attempts | Confirm them silently | The client was told "not completed"; confirming later would contradict that. |
| Cancel: provider first, local second | Local first | Only this order stays consistent under a crash (§9). |
| Customer check fails closed | Serve cached status | A blocked customer must not get through during an outage. |
| Availability degrades to last known | Fail with 503 | It's advisory; stale-but-useful beats an error. |
| One breaker per downstream service | One per endpoint | A dead service is dead for all its endpoints; per-service trips faster. |
| `422` for INACTIVE/BLOCKED customer | `403` / `409` | The contract doesn't specify it; it's a business-rule rejection of a valid request. |
| Virtual threads | Bigger Tomcat thread pool | I/O-bound workload; parking is nearly free. |
| Flyway migrations | `schema.sql` on startup | A persistent DB needs versioned, repeatable schema changes. |
| Testcontainers Postgres in tests | H2 in "Postgres mode" | Test the real indexes and locking behaviour we rely on. |
| Single-file JDK mock for downstreams | WireMock / separate projects | Zero dependencies, contract-faithful, controllable with curl. |

---

## 22. Known limitations and next steps

- **No authorization on cancel.** The `DELETE` contract carries no customer id, so anyone holding a `reservationId` can
  cancel it. Add authentication and check ownership (`customer_id` is stored) once the identity model is defined.
- **Assumed response fields.** The contract screenshots were cut off. The 201 body is assumed to be
  `{reservationId, eventId, ticketId, customerId, status}` (unknown extra fields are ignored). Availability is passed
  through untouched, so nothing is lost there.
- **Availability cache is per instance and unbounded by event count.** Fine for a handful of events; use a TTL cache
  (e.g. Caffeine) if there are thousands.
- **Reconciler runs on every instance.** Correct (conditional claims + idempotent provider calls make duplicates
  harmless) but redundant. Add ShedLock or a Postgres advisory lock if the instance count grows.
- **No rate limiting / bulkhead.** Timeouts + breakers bound the damage from slow dependencies. Add a Resilience4j
  `Bulkhead` per client if one dependency must never be able to occupy all in-flight requests.
- **No metrics export.** Add `micrometer-registry-prometheus` to scrape breaker and HTTP metrics.
- **Tuning.** Breaker thresholds, timeouts and the 2-minute abandonment window are starting points. Tune them against
  the real services' latency and error profiles once they're reachable.
