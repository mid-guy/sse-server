# sse-server

A tiny **push-based** broadcast server using **Server-Sent Events (SSE)** —
the minimal-dependency cousin of `broadcast-server` (which uses WebSocket).

The server holds each client's `GET /events` request open forever and keeps
*pushing* messages down it. The client never polls; it makes one request and
receives an endless stream. That is the whole idea of push.

## SSE vs WebSocket (the broadcast-server comparison)

| | `sse-server` (this) | `broadcast-server` (WebSocket) |
|---|---|---|
| Transport | Plain HTTP, one long response | Protocol upgrade |
| Direction | Server → client only | Bidirectional |
| Dependencies | **None** (stdlib) | `gorilla/websocket` |
| Sending from client | Separate `POST /publish` | Same socket |
| Auto-reconnect | Built into the SSE spec (`retry:`) | You build it |
| Browser API | `new EventSource(url)` | `new WebSocket(url)` |

Use SSE when you only need server→client (live feeds, notifications,
progress). Reach for WebSocket when the client must also stream back.

## Run

```sh
go build -o sse-server .

# terminal 1 — server
./sse-server start --port 8080

# terminal 2 — a subscriber that can also type messages
./sse-server connect --url http://localhost:8080/events --name alice

# terminal 3 — publish from anything, no client needed
curl -d 'hello everyone' http://localhost:8080/publish
curl -d 'tagged'  'http://localhost:8080/publish?name=bob'
```

Any browser can subscribe with no library:

```js
new EventSource("http://localhost:8080/events")
  .onmessage = e => console.log(e.data);
```

## The SSE wire format

`GET /events` responds `Content-Type: text/event-stream` and writes:

```
retry: 2000          ← client waits 2s before reconnecting if dropped

data: hello everyone  ← one event, terminated by a blank line

data: bob: tagged

: ping               ← comment line, heartbeat so idle proxies don't cut us
```

Each `flush` is a push. The connection stays open between events.
