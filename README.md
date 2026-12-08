# Realtime Todo

A collaborative todo list with live updates in every open browser — built as a
full-stack project on the **Python standard library only**. No frameworks, no
npm, no pip installs. The WebSocket server is implemented by hand.

## Try it

```sh
cd 06-realtime-todo
python server.py            # http://127.0.0.1:8000
```

Open the page in two browser windows, add a task in one, and watch it appear in
the other. The header shows how many clients are online. Port can be changed
with the `PORT` environment variable.

## Architecture

```
server.py            ThreadingHTTPServer + hand-rolled RFC 6455 WebSockets
  TodoStore          JSON-file persistence behind a threading.Lock
  broadcast()        fan-out of created/updated/deleted/presence events
static/
  index.html         page shell
  app.js             REST writes, WebSocket reads, reconnect with backoff
  style.css          dark UI, no build step
tests/test_api.py    8 integration tests against the real server
data.json            runtime state (git-ignored, created on first write)
```

### REST API

| Route | Description |
| --- | --- |
| `GET /api/health` | `{ok, clients}` liveness + presence count |
| `GET /api/todos?filter=all\|active\|done` | list, oldest first |
| `POST /api/todos` `{title}` | create → 201 + broadcast `created` |
| `PATCH /api/todos/:id` `{title?, done?}` | update → broadcast `updated` |
| `DELETE /api/todos/:id` | delete → 204 + broadcast `deleted` |
| `POST /api/todos/clear-done` | bulk delete finished → broadcast `reset` |

Validation: titles are trimmed and must be 1–200 chars (`400`), unknown ids
return `404`, malformed JSON is rejected instead of crashing a handler thread.

### WebSocket protocol

Client connects to `/ws`, gets a `snapshot` (full list + online count), then a
stream of events: `created`, `updated`, `deleted`, `reset`, `presence`,
`pong`. Ping frames are answered with pong at the protocol level; a JSON
`{"action":"ping"}` keepalive is also supported. Dead sockets are pruned from
the broadcast set on send failure.

The tricky parts done properly: the `Sec-WebSocket-Accept` handshake digest,
masked client frames (including 16-bit and 64-bit length encodings), and
frame-boundary handling over a buffered reader.

## Tests

```sh
python -m unittest discover -s tests -v
```

8 tests, all against the live server on an ephemeral port:

- CRUD round trip incl. filters, validation errors, persistence across a
  store reload from disk
- 20 concurrent creates from separate threads — unique ids, no lost writes
- Raw-socket WebSocket client: snapshot on connect, `created`/`updated`/
  `deleted` broadcasts received by *two* simultaneous clients, ping→pong

```
Ran 8 tests in 2.8s — OK
```

## Design notes

**Why hand-roll WebSocket?** Because "install `websockets`" teaches you the
library, not the protocol. Implementing the handshake and framing from RFC 6455
is about 80 lines and makes the browser's `WebSocket` object stop being magic.

**Server is the source of truth.** The frontend never applies optimistic
local edits on writes — it waits for the broadcast (usually its own) and
re-renders. That keeps every client convergent by construction, at the cost of
one round trip.

**Atomic-enough persistence.** Writes go to a temp file then `replace()` over
`data.json`, all under one lock. Not a database — but crash-safe, dependency
free, and honest about it.

## Screenshot

No screenshot yet — the UI is plain HTML/CSS; run it and open two tabs.
