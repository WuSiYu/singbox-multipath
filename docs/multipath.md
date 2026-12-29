# Multipath Architecture and Mechanism Guide

[中文](multipath.zh-CN.md) · [Quick-Start & Configuration Reference](../README.md#english)

This document describes the transport architecture, authentication model, tiered path modes, small-flow replication and adaptive FEC datagrams, ECF scheduling, shared memory management, seamless failover, and runtime telemetry of `singbox-multipath` (`multipath2` series, wire protocol v17, status schema 6). For deployment examples and field tables, see the [README](../README.md#english).

---

## 1. Transport Model and Scope

Multipath combines two or three independent underlying paths (*legs*) between a client `multipath` outbound and a server `multipath` inbound into one logical transport channel:

- **For TCP connections**: each leg carries an ordered, reliable byte stream inside its child outbound (such as QUIC-based Hysteria2 / TUIC, WireGuard, TLS tunnels, or an interface-bound `direct` outbound). Above those child streams, Multipath runs its own framing protocol, mapping bytes onto a unified 64-bit connection-level sequence space and opening a single TCP connection to the target destination from the aggregation server.
- **For UDP associations**: application UDP datagrams are relayed over each leg's native UDP channel without being encapsulated inside TCP streams, preserving unreliable datagram semantics (no cross-packet head-of-line blocking) while keeping the aggregation server's target-facing UDP socket and source port intact across path switches.

Its connection-level mechanisms draw on [MPTCP (RFC 8684)](https://www.rfc-editor.org/rfc/rfc8684.html)—unified data sequence numbers and cumulative Data ACKs, Earliest Completion First (ECF) scheduling, BLEST window blocking checks, opportunistic reinjection with slow-path penalty, and ordered `DATA_FIN`—while operating purely in user space as a Layer-4 relay. Neither client operating systems, target services, nor intermediate L4 forwarders need kernel MPTCP support; packet-level congestion control, pacing, and transport retransmissions remain with each leg's child transport.

---

## 2. Security Model, Authentication, and Access Control

Multipath frames multiplex and schedule traffic without encrypting payload bytes; confidentiality on public networks is provided by the child transport protocols or underlying tunnels.

- **Single-Hub Loopback Deployment (Recommended)**: when all legs (e.g., a direct transport leg plus a relay host L3/L4 port-forwarded leg) terminate their outer encrypted transport on the same aggregation server, the Multipath inbound listens on `127.0.0.1` only. Plaintext Multipath frames never leave the loopback interface and the Multipath port is never exposed to the public network.
- **Cross-Node Public Listener Deployment**: when a leg exits an independent relay server and traverses the public network to reach a public Multipath listener on the aggregation hub, protect the listener with two complementary mechanisms:
  1. **`psk` (Mutual HMAC-SHA256 Handshake and UDP Challenge Authentication)**:
     - **TCP Session Handshakes**: every `hello` carries a timestamp, random nonce, and `HMAC-SHA256` tag covering the session ID, directional policies, destination address, timestamp, and nonce. The server rejects invalid signatures, clock skew exceeding ±2 minutes, or any nonce seen in its bounded ring replay cache.
     - **UDP Path Challenges (`SMU8`)**: every `UDPPing` and `UDPPong` carries an 8-byte timestamp and a 16-byte truncated `HMAC-SHA256` tag authenticating the full 64-byte `SMU8` header and timestamp. Unauthenticated packets cannot bind or hijack any leg's server-side UDP return address or update recovery group state. Authentication applies strictly to control challenges, keeping **0 bytes of per-packet auth overhead** on relayed UDP and small-flow data/FEC/ACK datagrams.
     - Both endpoints use `sing-box`'s configured `ntp` clock when enabled, falling back to the system clock.
  2. **`allowed_ips` (Source Prefix Allowlist)**: filters incoming TCP connections and UDP datagrams by source address before parsing handshakes or relaying packets. Listening on a non-private address with neither `psk` nor `allowed_ips` emits a startup warning.

Both endpoints must run wire protocol v17 (`multipath2` series). On a protocol version mismatch, the server replies with an explicit version refusal, the client logs an upgrade notice, and `status_file` reports `server_protocol: -1`.

---

## 3. Equal Legs, Directional Modes, and Tiered Fallback

A client configures 2–3 equal legs with no primary or secondary designation; leg order only breaks exact ties. Each leg's `upload` and `download` modes are configured independently and enforced by that direction's sender:

| Mode | Small Flows | Bulk Flows |
| --- | --- | --- |
| `all` (default) | Sends a full concurrent copy | Participates in ECF bandwidth aggregation |
| `small` | Sends a full concurrent copy | Idle while `all` legs work; takes over bulk if no `all` leg is usable |
| `backup` | Idle while `all`/`small` legs work; takes over if none is usable | Idle while other tiers work; takes over as last resort |

At least one leg must be `all` in each direction. When all usable legs of a tier fail, stall, or are excluded by health checks, traffic steps down automatically tier by tier (bulk: `all → small → backup`; small: `all + small → backup`), reporting `failover` in runtime telemetry.

- **Zero-Noise Backups and On-Demand Dialing**: while higher tiers are healthy, a `backup` leg carries no application data, no redundant feedback copies, and no session RTT probes (unless it has carried data on that session). A leg configured as `backup` in **both** upload and download (such as a metered LTE/5G uplink) is not dialed when a session starts; it connects immediately only if a direction has had no ready non-backup leg for 2 seconds or health checks exclude all non-backup legs for a direction.

---

## 4. Session Lifecycle and Peer Control

Every attached leg is an equal control peer: `WINDOW` feedback, `DATA_FIN`, session close, reset, and `SenderStatus` telemetry frames travel over any ready leg, so **no single leg is ever required to keep a session alive**.

- **Hedged Connection Racing**: new connections start on the lowest-RTT healthy leg of the highest upload tier (`all` first). If that dial fails, the next leg is tried immediately; if it is still dialing after twice its moving-average connect duration (at least 100 ms, or 250 ms before any sample), the next candidate is dialed in parallel so initial packets do not stall behind single-path SYN loss. Whichever leg finishes first creates the session while the remaining non-backup legs `join` concurrently. With `tcp_fast_open` enabled (default), `hello` and initial `DATA` merge into a single write, saving one handshake RTT.
- **Automatic Redial and Stale-Leg Eviction**: a leg that drops or makes no progress for 15 seconds (while another leg is usable) is detached and redialed in the background with exponential backoff from 250 ms to 5 s, rejoining the existing session without disturbing the server's target connection. If a client network change leaves a half-open stale connection occupying that leg slot on the server, the incoming `join` prompts the server to ping the old leg and evict it if nothing arrives within `max(2 s, 4 × probe RTT)`, restoring full multi-leg service in ~2 seconds instead of waiting minutes for child transport timeouts.
- **Multi-Leg Feedback Spacing**: `WINDOW` frames take the least write-blocked leg while other healthy non-backup legs receive a sequenced copy at most every 20 ms (or immediately if the chosen leg's writer blocks past `max(10 ms, SRTT/2)` or a leg fails/is excluded), flushing a trailing copy at the end of a burst so a silently blackholed leg never strands path receipts or cumulative ACKs. Active sessions send feedback at least once per second; completely idle sessions repeat unchanged feedback only every 15 seconds.

---

## 5. Small-Flow Replication and Bulk Transition

Upload and download directions are classified independently per TCP connection (and UDP association), starting as a small flow (`small_flow_mbps: 0` makes every flow bulk from byte zero):

- **First-Arrival Replication for Small Flows**: new bytes go immediately to the earliest-completing idle leg of the tier while every other usable `all`/`small` leg streams all unacknowledged bytes it has not yet sent; the receiver delivers whichever copy arrives first and drops duplicates by sequence number. All copies reference the single connection send history with zero payload copying, masking single-leg jitter, packet loss, and stalls.
- **Promotion to Bulk Aggregation** occurs when either condition holds:
  1. **Rate Condition**: throughput exceeds `small_flow_mbps` (default 24 Mbps, measured by a token bucket with a 256 KiB burst so web page bursts complete with full replication while large transfers promote after their opening burst).
  2. **Bottleneck Condition**: evaluated only for flows sending at least `small_flow_mbps / 4` (default 6 Mbps) over at least 0.5 s—triggered when local unsent data stay above half the dynamic unsent limit for 200 ms while the fastest leg's delivery rate grows by less than 25% over two consecutive RTTs (full pipe), or when every carrying leg's recent 0.5–1 s **minimum** delivery RTT stays elevated above `max(2 × minRTT, minRTT + 50 ms)` for 200 ms (real queueing rather than random-loss retransmission delay). Interactive sessions, games, voice calls, and moderate-bitrate streams below a quarter of the threshold never lose replication due to background congestion or packet loss.
- **Demotion (`bulk_fallback`)**: when enabled, a bulk direction sending below `small_flow_mbps / 2` for 2 seconds with no unsent backlog returns to small-flow replication, benefiting multiplexed tunnels and long-lived HTTP/2 connections.

---

## 6. Experimental: Small-Flow UDP Datagrams and Adaptive FEC

On ordered child streams, a single lost packet stalls everything behind it on that leg, including co-located feedback frames. Under heavy simultaneous packet loss across all legs (20%–35%+), stream replication alone spends much of its time waiting on stream head-of-line recovery.

Setting `small_flow_datagrams: true` (off by default) moves new TCP data of small flows (up to 8 Mbps and 128 KiB bursts per connection while sending below `small_flow_mbps / 4`) and small-flow feedback onto each leg's native UDP channel (`1060 B` maximum payload per datagram, fitting inside a single Hysteria2 QUIC datagram without fragmentation):

- **Default-On Adaptive Reed-Solomon FEC (`small_flow_fec`)**:
  Whenever `small_flow_datagrams` is `true`, **`small_flow_fec` defaults to `true`** (set `small_flow_fec: false` explicitly for pure datagram replication/retransmission without parity). With FEC active, each batch's data shards (up to 32 pieces) travel once on the lowest-RTT active UDP leg while every active UDP leg of the tier carries Reed-Solomon parity shards sized to its real-time one-way loss measured from per-leg counter gaps—targeting 95% single-pass batch completion on the fastest leg alone and 80% on each secondary leg alone.
  - **Effect**: most packet losses are reconstructed immediately on arrival, saving a full retransmission RTT. At 0% loss, total wire cost matches 2-leg replication (one parity copy); legs exceeding 60% loss (e.g., severe shallow-queue congestion) drop to a single probe parity shard per batch so parity does not feed congestion, leaving recovery to targeted repairs. Incomplete FEC receive buffers are pooled at fixed `1060 B` size, zero-cleared, and charged to the node's shared `memoryBudget`.
- **Per-Leg RFC 9002 Loss Detection and Server Burst Pacing**:
  Every datagram carries a never-reused per-leg packet number. Loss is detected via RFC 9002's time threshold (`5/4 × RTT`, tolerating Hysteria2 goroutine reordering) and independent per-leg Probe Timeouts (PTO) without exponential backoff under random loss, overtaking slow or silent legs promptly and falling back to an ordered stream only if a piece fails 10 datagram attempts. Clients measure each leg's burst arrival rate and report it in feedback so the server paces bursts past 64 KiB to 1.25× the measured rate, preventing UDP socket receive buffer drops inside child protocols.
- **Mode-Aware Feedback Convergence**:
  Datagram feedback carries cumulative Data ACK, up to 32 received byte ranges (SACKs), and per-leg 256-packet bitmaps while reducing stream feedback to once per 100 ms. When the peer sends with FEC, the primary UDP leg sends immediate 5 ms feedback while secondary UDP legs space redundant copies to 20 ms and flush a trailing copy at window end (cutting uplink ACK traffic without delaying parity-backed delivery); in pure non-FEC datagram mode, every active UDP leg sends immediate copies so retransmission triggers never wait on a single lost ACK. In both modes, 15 s idle repeats and 100 ms stream-sync wakeups emit zero redundant datagram ACKs. Payload bytes of sent and received feedback datagrams are tracked in `ack_tx_bytes` and `ack_rx_bytes`.

---

## 7. Bulk ECF Scheduling, Reinjection, and Stall Detection

- **Earliest Completion First (ECF) with BLEST**:
  Each bulk segment is assigned to the leg of its tier minimizing expected delivery time:
  `(outstanding bytes on path + segment length) / delivery rate + minRTT / 2`
  computed entirely from far-end path receipts without manual bandwidth weights. While the application writer is backlogged, free slower legs also take segments within two bounds: the **BLEST window check** (preventing a slow leg from exhausting the receive window and stalling the fast leg) and an **8-propagation-RTT skew cap**; once `DATA_FIN` is queued or the writer drains, strict ECF resumes so transfer tails never linger on slow paths.
- **Zero-Copy Repair and Reinjection**:
  - **Failed-Path and Eviction Repairs**: unacknowledged ranges on disconnected or stalled legs, or unacknowledged pages dropped under extreme receiver memory pressure, are resent directly from the shared send history on surviving legs.
  - **Opportunistic Reinjection with Penalty**: when window or history limits block new sends and head-of-line data sit on a leg silent for at least 1 of its own RTTs (and 2× the fast leg's RTT), an idle faster leg reinjects those bytes and pauses new assignments to the slow leg for 1 RTT.
  - **Tail Reinjection**: when no new bytes remain and head-of-line data queued on a slow-starting or slower path would arrive later than a fresh send on an idle faster leg, the faster leg sends a race copy so transfers finish cleanly.
- **Outage-Safe Stall Detection**: no-progress timeout equals smoothed delivery RTT plus 4× variation (200 ms default floor, configurable via `path_stall_timeout_min`), capping post-outage samples at 2× the floor-computed timeout and ignoring older pre-outage segments (Karn's rule) so a single stall never leaves multi-second timeouts behind.

---

## 8. Byte Stream, Adaptive Ceilings, and Shared Memory Budget

`queue_frames`, `send_buffer_bytes`, and `receive_window_bytes` act strictly as **upper ceilings**, while live limits track path BDP and memory shares automatically:

- **Host-Local Shared Budget (`memory_limit`)**: defaults to `min(512 MiB, available physical/cgroup memory × 0.5)` and configures a process-wide Go soft `GOMEMLIMIT` when none is set externally. Reserving 1/16 as an emergency margin, the pool dynamically shares capacity across transmit payloads (TX), pooled 16 KiB receive pages (RX), and metadata/other reservations (session head-page guarantees, UDP reassembly, and incomplete FEC shard buffers).
- **Max-Min Fair Scaling and Idle Window Reclamation**: send history targets `2 × BDP + unsent limit` across active senders; receive windows expand to max-min fair shares for active downloads while idle or low-rate sessions shrink their advertised windows down to actual demand (as low as 1 frame) on request, allowing a single bulk transfer alongside dozens of idle keep-alive sockets to use nearly the entire memory pool. Bytes already covered by cumulative Data ACK are never evicted.

---

## 9. Always-On Path Failover and Native UDP Relay

Each outbound maintains one shared TCP control connection and one shared native UDP association per child outbound:

- **Independent TCP/UDP Health and Exponential Failback Hold**: a full `failover_timeout` (default 5 s) without a probe reply marks that protocol unhealthy on the leg. A recovering leg that previously failed must remain healthy for an observation hold (3 s initially, doubling on repeated failures up to `failback_delay`, default 30 s) before re-entering service, preventing flapping links from thrashing active sessions (bypassed automatically if all healthy legs are still within their hold).
- **Tiered UDP Relay and Direct Fallback**: small UDP associations (sharing `small_flow_mbps` with a 64 KiB burst) duplicate packets across non-blocking per-leg queues (dropping only a congested leg's own copy as `udp_queue_drops` rather than blocking healthier legs); bulk UDP associations pick the lowest-RTT UDP leg in the highest available tier and switch smoothly when another leg stays at ≤80% of its RTT for 3 s or on failure. Large datagrams fragment and reassemble independently (5 s expiry, up to 4 incomplete packets per association, zero wait for single-fragment packets). If no leg answers UDP challenges for one `failover_timeout` after startup (or two consecutive `failover_timeout`s later), new UDP associations fall back to direct forwarding through a child outbound until server UDP recovers.
- **Silence-Gated Session Ownership Confirmation**: clients register session ownership before sending the first `hello` and release it only after logical connection termination. Server control heartbeats query at most 64 session IDs per round strictly among sessions with **no attached leg** (queried immediately) or whose attached legs have **all been silent for 30 s** (re-verified at most once per 30 s). Actively heard sessions generate **zero ownership query traffic**, and orphan sessions holding silent half-open legs are reclaimed after 30 s of silence once the client reports them gone.

---

## 10. Ordered Shutdown and Runtime Telemetry (Status Schema 6)

`DATA_FIN` occupies one sequence number at the end of each direction and is acknowledged only after all preceding bytes arrive, supporting clean half-close (`CloseWrite`); full `Close` enforces a 2-minute no-progress safeguard when all paths fail permanently.

With `status_file` configured, the client writes schema 6 JSON snapshots every second, merging coalesced `SenderStatus` downlink frames pushed by the server (repeated every 10 s when unchanged, marked `stale` after 12 s; detailed `flowPipeline` metrics are computed only for the top 10 busiest flows):

| Section | Key Metrics |
| --- | --- |
| `node` | `server_protocol` (`17` when accepted, `-1` on version mismatch), `aggregation_server`, `parameters` (effective `frame_size`, `small_flow_mbps`, `bulk_fallback`, ceilings) |
| `node.recovery` | `tcp_mask`, `udp_mask`, bulk `udp_up` / `udp_down`, `create_leg`, per-leg health, reply ages, `udp_rtt_us`, cumulative and recent-64 UDP probe loss counts, `datagram_loss_out_pct`, `datagram_rate_in_mbps`, `datagram_srtt_ms` / `datagram_rttvar_ms` |
| `node.memory` | `tx_bytes`, `rx_bytes`, `reserved_bytes`, `cached_bytes`, active sender/receiver counts, `receive_share_bytes`, pressure threshold, and peaks |
| `logical` | Aggregate flow state, per-direction state counts, `cumulative` unique bytes, `copy_cumulative`, `udp` association counts, `top_flows` (top 10 flows with per-leg rates and send/receive pipeline gauges) |
| `logical.datagrams` | `tx_bytes`, `rx_bytes`, first-arrival `used_bytes`, FEC `parity_bytes` / `parity_rx_bytes`, parity-reconstructed `decoded_bytes`, **feedback payload `ack_tx_bytes` / `ack_rx_bytes`**, repair counts, and wait times |
| `logical.local_sender` / `remote_sender` | Effective unsent and history limits, replay occupancy, bulk transitions, fallback/eviction repairs, opportunistic and tail reinjections, backpressure counts |
| `legs[]` | Per-direction modes, `on_demand`, live state, application `cumulative` and full `wire_cumulative` bytes, local and remote in-flight vs. pipeline limits, writer queue peaks, feedback frame counts, joins/dials/remote failures, and error provenance |

---

## 11. Source Map

| Area | Files |
| --- | --- |
| Configuration options, leg modes, and policy encoding | [option/multipath.go](../option/multipath.go), [policy.go](../protocol/multipath/policy.go), [outbound.go](../protocol/multipath/outbound.go) |
| Wire framing, PSK handshake auth, and version negotiation | [protocol.go](../protocol/multipath/protocol.go), [inbound.go](../protocol/multipath/inbound.go) |
| Hedged connection racing, leg re-attachment, and early write | [recovery_tcp.go](../protocol/multipath/recovery_tcp.go), [outbound.go](../protocol/multipath/outbound.go), [early_conn.go](../protocol/multipath/early_conn.go) |
| Small-flow replication, bottleneck promotion, and fallback | [activation.go](../protocol/multipath/activation.go), [scheduler.go](../protocol/multipath/scheduler.go) |
| Experimental UDP datagrams, RFC 9002 recovery, and Reed-Solomon FEC | [datagram.go](../protocol/multipath/datagram.go), [datagram_ack.go](../protocol/multipath/datagram_ack.go), [datagram_fec.go](../protocol/multipath/datagram_fec.go), [datagram_loss.go](../protocol/multipath/datagram_loss.go), [datagram_pacer.go](../protocol/multipath/datagram_pacer.go) |
| ECF scheduling, BLEST check, feedback pacing, and reinjection | [scheduler.go](../protocol/multipath/scheduler.go), [stream/path.go](../protocol/multipath/stream/path.go) |
| Connection send history, receive pages, and zero-relay I/O | [stream/send.go](../protocol/multipath/stream/send.go), [stream/receive.go](../protocol/multipath/stream/receive.go), [core.go](../protocol/multipath/core.go), [logical_conn.go](../protocol/multipath/logical_conn.go) |
| Host-local memory budget and Go runtime soft limit | [memory.go](../protocol/multipath/memory.go), [memory_available_linux.go](../protocol/multipath/memory_available_linux.go), [memory_runtime.go](../protocol/multipath/memory_runtime.go) |
| Health checks, `SMU8` UDP challenge auth, UDP relay, and session ownership | [recovery_client.go](../protocol/multipath/recovery_client.go), [recovery_server.go](../protocol/multipath/recovery_server.go), [recovery_packet.go](../protocol/multipath/recovery_packet.go), [recovery_policy.go](../protocol/multipath/recovery_policy.go), [recovery_sessions.go](../protocol/multipath/recovery_sessions.go) |
| Ordered shutdown lifecycle and schema 6 telemetry | [lifecycle.go](../protocol/multipath/lifecycle.go), [telemetry.go](../protocol/multipath/telemetry.go), [status.go](../protocol/multipath/status.go), [status_flow.go](../protocol/multipath/status_flow.go), [recovery_status.go](../protocol/multipath/recovery_status.go) |
