# Raft Cluster

A visual guide on how Raft consensus works in the distributed system. This is the best place to learn what will happen in case of new nodes are getting added, older getting suspended, no quorum and many more cases.

The simple UI accessible by following below steps gives you everything you need to learn, if you dont want to go into codebase.

A local Raft cluster built with Java and Spring Boot. Each voter runs on its own thread and receives peer messages through a bounded mailbox. The leader replicates commands to a majority, and each node applies committed entries in log order.

Since this is a human + agent coded repo, I have removed most of the documentation. You should definitely use your preferred agent like claude, codex or copilot, to understand nuances of what each component own, why some decisions have been made, etc.

Feel free to open new PR with your ideas

[Demo](https://drive.google.com/file/d/1hrAJg5badc10vKzHHTYVpPo30kdasO2e/view?usp=sharing)

## Run locally

Use JDK 17 and the included Gradle wrapper.

```bash
./gradlew bootRun
```

Open the [Raft dashboard](http://127.0.0.1:2211/) and click **Start cluster**. A fresh data directory starts with three voters. On restart, **Start cluster** recovers the persisted membership and resumes eligible voters.

## Watch the cluster

- The ring shows voter roles, the current leader, and how many voters are online versus required for quorum.
- Small envelopes represent peer messages. Select a voter to highlight its traffic and inspect its term, commit index, and commit lag.
- Click **Add node** to join a voter through a committed membership change.
- From the node details, suspend the leader to watch the remaining voters elect a replacement. Activate the suspended node to let it catch up. Suspension keeps the voter in the quorum calculation.

The browser opens a Server-Sent Events connection at `GET /cluster/events`. The server pushes health changes and peer traffic, and a reconnect can replay the latest 512 retained messages using `Last-Event-ID`. A dropped envelope means the receiver's mailbox did not accept the message.

To inspect the stream from a terminal, run the following while the cluster is active.

```bash
curl -fsSN http://127.0.0.1:2211/cluster/events
```

## Submit a replicated command

After the dashboard shows **Ready**, submit a payload with a caller-generated request ID.

```bash
curl -fsS -X POST http://127.0.0.1:2211/cluster/command \
    -H 'Content-Type: application/json' \
    -d '{"requestId":"job-42","payload":"assign report to worker-3"}'
```

The server returns a receipt with the request ID, payload, log index, and term after commit. Reusing that ID and payload returns the original receipt, including after failover or restart. Reusing the ID with a different payload returns HTTP `409`. If the request times out, the entry may still commit. Retry with the same ID and payload.

## HTTP API

| Method | Endpoint | Result |
| --- | --- | --- |
| `POST` | `/cluster` | Start or recover the cluster |
| `GET` | `/cluster/status` | Report whether a leader with a live voter quorum is available |
| `GET` | `/cluster/nodes` | List live voter IDs |
| `GET` | `/cluster/node/leader` | Return the available leader ID |
| `GET` | `/cluster/node/{id}` | Inspect a node's role, term, membership, and commit index |
| `POST` | `/cluster/node` | Add a voter and return its ID after commit |
| `PUT` | `/cluster/node/suspend/{id}` | Stop a worker and preserve its voter membership |
| `PUT` | `/cluster/node/activate/{id}` | Restart an eligible worker from disk |
| `DELETE` | `/cluster/node/{id}` | Commit removal of a voter |
| `POST` | `/cluster/command` | Submit a payload and return its committed receipt |
| `GET` | `/cluster/events` | Stream health and peer traffic as SSE |
| `GET` | `/cluster/telemetry` | Return a health snapshot and optional traffic since the supplied `epoch` and `after` cursor |

## Configuration and storage

| Property | Default | Purpose |
| --- | --- | --- |
| `server.address` | `127.0.0.1` | Bind the API and dashboard to loopback |
| `server.port` | `2211` | HTTP port |
| `raft.data-dir` | `./raft-data` | Directory for the cluster manifest and per-node state |
| `raft.initial-voters` | `3` | Bootstrap voter count for a fresh data directory |
| `raft.operation-timeout-ms` | `3000` | Maximum wait for a command or membership commit |

The idle Raft heartbeat interval is **500 ms**, with randomized election timeouts between **1.5 and 2.5 seconds**. Spring Boot properties live in [application.properties](src/main/resources/application.properties).

Term, vote, log, and commit index persist in `<data-dir>/cluster/nodes/<id>/state.bin`. A suspended voter stays suspended across process restarts until activated. The cluster runs in a single JVM and uses in-process transport. Persistence currently rewrites each node's full log when saving its state.

## Code and tests

- [Node.java](src/main/java/org/example/raft/nodes/Node.java) owns Raft elections, replication, and commitment on the node worker.
- [ClusterService.java](src/main/java/org/example/raft/service/ClusterService.java) manages voter lifecycle, routes client requests, and records peer traffic.
- [FileRaftStore.java](src/main/java/org/example/raft/storage/FileRaftStore.java) saves and verifies durable node snapshots.
- [ClusterEventStream.java](src/main/java/org/example/raft/service/ClusterEventStream.java) publishes SSE health and traffic updates.
- [dashboard.js](src/main/resources/static/dashboard.js) draws the ring, animates traffic, and wires the node controls.

Run the test suite with `./gradlew test`. It covers elections, failover, membership changes, recovery, and SSE replay.
