# node-backend
Basic node backend using useful modules

## Job manager transport

Use Node.js 20 (`nvm use`; a recent 20.x release is recommended).

The API binds TCP ports `zmqPort` (default 3000, jobs) and `zmqBackPort`
(default 3100, worker events). Workers connect both sockets to
`zmqRemoteHost` (for example `tcp://api-service` in Kubernetes). The API
opens its sockets lazily on the first enqueue. A Kubernetes Service must
select the API pods and expose both TCP ports.

All four sockets use ZMTP heartbeats every 5 seconds with a 15-second
timeout and peer TTL. This lets ZeroMQ detect silent connection failures
and use its built-in reconnection; no application-level reconnect loop is
used. Connection events and socket errors are logged with the `job-manager`
tag. A `connect` event indicates TCP connection, not job processing readiness.

Enqueue rejects if either API socket fails to bind, and waits for the send
callback before returning the job ID. This can apply backpressure while no
worker is available; no new send timeout is imposed. Worker event sends
retain their fire-and-forget interface and log asynchronous failures.

The 30-second diagnostics distinguish `queued` send attempts, `pending`
callbacks, `failed` sends, and `sentToZmq` successful send callbacks.
`sentToZmq` means accepted by the local ZeroMQ transport, **not** received
or processed by a worker. Receive counters indicate application receipt.
This is an in-memory PUSH/PULL transport, not a durable queue: reconnection
does not guarantee replay of messages lost during an outage.

Run `npm run test:job-manager` for focused error-handling and transport
tests. The recovery test drops traffic in both directions through local
TCP proxies, checks heartbeat disconnection within 25 seconds, restores
traffic, and verifies a new job and worker events without restarting either
manager. It does not modify firewall rules or cluster networking.
