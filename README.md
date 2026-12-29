# singbox-multipath

[中文](#中文) · [English](#english)

## 中文

`singbox-multipath` 是基于 `sing-box` 的**多路径四层（L4）中继网络实验项目**（扩展 `multipath` 出站与入站），在 2 至 3 条独立的底层传输通道之上构建统一的可靠 TCP 字节流与原生 UDP 报文中继。它完全运行在用户态传输层之上，客户端应用、操作系统内核以及中间四层转发节点均无需支持内核 MPTCP，只需在接入端与汇聚端运行本项目。

### 核心机制与实际效果

- **单连接带宽叠加，跑满多路径总吞吐**
  常规多线分流只能按连接哈希把不同会话分摊到不同链路上，单条 TCP 连接的吞吐仍受限于单条路径。Multipath 将单条连接的数据切分为带 64 位全局字节序号的数据帧，根据远端真实交付回执按 **最早完成优先（ECF）** 动态调度到所有承载全流量的路径上，配合 BLEST 队头阻塞防护、慢路径机会性重注入与收尾重注入，使单条 TCP 连接即可叠加多条物理链路或不同中继路径的带宽。
- **小流量多路并发取最快，平滑单路抖动与尾延迟**
  网页请求、SSH 终端、RPC 调用、语音与实时交互等速率低于 `small_flow_mbps`（默认 24 Mbps）的流量按每连接、每方向自动识别为小流量：同一字节在所有承载小流量的路径上并发发送，接收端取最先到达的一份立即交付并按序号去重。任意单条路径突发丢包、抖动或瞬时拥塞时，应用层延迟仍锁定在最快路径上；当吞吐超过阈值或路径持续排队成为瓶颈时，自动无缝切换为大流量聚合模式。
- **对等控制与无感故障接管，单路断线不掉连接**
  2–3 条腿地位完全平级，无主次之分；窗口确认（`WINDOW`）、`DATA_FIN`、状态帧与关闭控制可经任意就绪路径收发。后台共享探针每秒独立检测各路径的 TCP 与 UDP 连通性：单条路径中断时未确认数据立即由其余路径补发，故障路径在后台按指数退避自动重连并挂回原会话，应用侧 TCP 连接不断开、汇聚端不重新拨号目标服务；全部路径短暂切换期间（如客户端网络重拨），会话在租期内保持不断。
- **按方向分层调度与计费链路按需兜底**
  每条腿可按上传、下载独立设为 `all`（小流量并发多发 + 大流量聚合）、`small`（仅承载小流量低时延副本，不跑大流量传输）或 `backup`（正常时零业务流量，仅在更高层路径全部不可用时逐层接管；上下行均为 `backup` 的计费链路如 4G/5G 网卡仅在故障接管发生时按需建连）。
- **原生 UDP 多路冗余、最低时延选路与端口保持**
  UDP 保持原生不可靠数据报语义经汇聚端中继，不封装进可靠 TCP 流以避免队头阻塞，且路径切换时汇聚端面向目标的 UDP socket 与源端口保持不变：小流量 UDP（实时语音、控制信令、DNS）在多条路径并发冗余发送、先到先得；大流量 UDP（如 QUIC 数据流）自动选择并平滑跟踪当前 UDP 往返时延最短的路径。
- **高丢包链路优化：小流量 UDP 数据报与自适应纠删码（实验）**
  当各条底层路径同时出现重度随机丢包（如广域网高峰拥塞期双路 20%–35% 丢包）时，有序流上的重传会阻塞后续数据。开启 `small_flow_datagrams` 后，小流量 TCP 数据与确认改走各腿的原生 UDP 数据报通道（默认同步启用 `small_flow_fec` Reed-Solomon 前向纠删码）：数据分片走最快路径，各路径按实时测得的丢包率自适应配发校验片，绝大多数丢包在到达时直接还原，省去一整轮 RTT 的重传等待。
- **自适应主机内存预算与公平共享**
  每个 Multipath 实例维护一份主机级共享内存预算（默认自动按系统与 cgroup 可用内存折算），在发送历史、接收重排页与会话预留之间动态互借并按 max-min 公平分配：数十条空闲长连接仅占极小窗口，并发的大吞吐连接可自动扩展至完整带宽时延积，在嵌入式路由器与轻量云主机上均可稳定运行。

深入协议与算法细节见：[中文机制文档](docs/multipath.zh-CN.md) · [English mechanism guide](docs/multipath.md)。

OpenWrt 设备可配合 [luci-app-homeproxy-multipath](https://github.com/WuSiYu/luci-app-homeproxy-multipath) 使用，通过图形界面编排多路径节点，并在三视图实时面板中查看各路径健康状态、吞吐分布、连接缓冲管道与数据报统计。

---

### 快速部署示例

每条腿（`legs[].outbound`）对应客户端的一个常规 `sing-box` 子出站（如基于 QUIC 的 Hysteria2 / TUIC、WireGuard 隧道、TLS 通道或绑定不同本地 WAN 接口的 `direct`），所有腿最终汇聚到同一个 `multipath` 入站。汇聚端监听端口须同时支持 TCP 与 UDP。

下面给出广域网多路径 L4 中继最常用的两种拓扑配置。

#### 拓扑一（推荐）：单汇聚端本机回环 —— 直连传输腿 + 转发主机 L3/L4 端口转发腿

- **结构**：在汇聚服务器（示例 `203.0.113.20`）上同时运行外层加密传输监听（`:8443`）与 `multipath` 入站（仅监听本机回环 `127.0.0.1:39000`）。另有一台低延迟转发主机（示例 `198.51.100.10`），仅通过 `nftables` / `iptables` / `haproxy` 等将 `:8443` 的 TCP/UDP 四层报文原样转发至 `203.0.113.20:8443`（转发主机无需运行 `sing-box`，也不处理载荷解密）。
- **特点**：两条路径全程由外层传输协议加密，统一在汇聚服务器本机解密后经 `127.0.0.1` 回环进入 Multipath，**Multipath 端口不暴露在公网上**，安全边界最简洁。

**汇聚端配置（`203.0.113.20`）**：

```json
{
  "inbounds": [
    {
      "type": "hysteria2",
      "tag": "quic-in",
      "listen": "::",
      "listen_port": 8443,
      "users": [{ "password": "your-transport-password" }],
      "tls": {
        "enabled": true,
        "server_name": "hub.example.com",
        "certificate_path": "/etc/sing-box/fullchain.pem",
        "key_path": "/etc/sing-box/privkey.pem"
      }
    },
    {
      "type": "multipath",
      "tag": "mp-in",
      "listen": "127.0.0.1",
      "listen_port": 39000,
      "psk": "replace-with-a-long-random-psk"
    }
  ],
  "outbounds": [
    { "type": "direct", "tag": "direct-out" }
  ]
}
```

**接入端（客户端）配置**：

```json
{
  "outbounds": [
    {
      "type": "hysteria2",
      "tag": "leg-direct",
      "server": "203.0.113.20",
      "server_port": 8443,
      "up_mbps": 100,
      "down_mbps": 500,
      "password": "your-transport-password",
      "tls": { "enabled": true, "server_name": "hub.example.com" }
    },
    {
      "type": "hysteria2",
      "tag": "leg-l4-relay",
      "server": "198.51.100.10",
      "server_port": 8443,
      "up_mbps": 100,
      "down_mbps": 500,
      "password": "your-transport-password",
      "tls": { "enabled": true, "server_name": "hub.example.com" }
    },
    {
      "type": "multipath",
      "tag": "mp-out",
      "legs": [
        { "outbound": "leg-l4-relay" },
        { "outbound": "leg-direct" }
      ],
      "server": "127.0.0.1",
      "server_port": 39000,
      "psk": "replace-with-a-long-random-psk"
    }
  ]
}
```

> 若转发主机的带宽成本较高、只希望用它降低交互与小包延迟而将大流量传输留给直连路径，可将 `{ "outbound": "leg-l4-relay" }` 设为 `{ "outbound": "leg-l4-relay", "upload": "small", "download": "small" }`。若接入端本地同时具备多条上联宽带或移动备份网卡，在各子出站上分别添加 `"bind_interface": "wan1"` / `"wan2"` 即可同时叠加本地多上联带宽。

---

#### 拓扑二：跨节点公网汇聚 —— 直连传输腿 + 独立中继节点腿（Multipath 公网监听）

- **结构**：两台远端主机各自运行独立的 `sing-box` 传输服务（两侧协议可不同，无需配置系统级端口转发）：例如中继节点 A（`198.51.100.10`）运行常规加密传输服务，汇聚节点 B（`203.0.113.20`）同时运行自身加密传输服务与公网监听的 `multipath` 入站（`:39000`，防火墙同时放行 TCP 与 UDP）。客户端第一条腿经中继节点 A 出站后通过公网直连 `203.0.113.20:39000`，第二条腿经汇聚节点 B 自身的传输服务连入 `203.0.113.20:39000`。
- **安全要求**：Multipath 协议自身不对业务载荷加密（客户端至各节点段由对应腿的子传输协议加密，中继节点 A 至汇聚节点 B 之间在公网上传输 Multipath 分帧）。因此汇聚节点开启公网监听时**必须配置高强度 `psk`**（对所有 TCP 会话握手与 UDP 路径挑战做 HMAC-SHA256 签名与时间戳防重放校验），并**建议配置 `allowed_ips`** 仅放行汇聚节点本机与中继节点 A 的公网出口 IP。

**汇聚节点 B 配置（`203.0.113.20`，中继节点 A 保持常规传输服务端无需改动）**：

```json
{
  "inbounds": [
    {
      "type": "hysteria2",
      "tag": "quic-on-hub",
      "listen": "::",
      "listen_port": 8443,
      "users": [{ "password": "your-hub-password" }],
      "tls": {
        "enabled": true,
        "server_name": "hub.example.com",
        "certificate_path": "/etc/sing-box/fullchain.pem",
        "key_path": "/etc/sing-box/privkey.pem"
      }
    },
    {
      "type": "multipath",
      "tag": "mp-in",
      "listen": "::",
      "listen_port": 39000,
      "psk": "replace-with-a-long-random-psk",
      "allowed_ips": [
        "127.0.0.1/32",
        "::1/128",
        "203.0.113.20/32",
        "198.51.100.10/32"
      ]
    }
  ],
  "outbounds": [
    { "type": "direct", "tag": "direct-out" }
  ]
}
```

**接入端（客户端）配置**：

```json
{
  "outbounds": [
    {
      "type": "tuic",
      "tag": "leg-relay-node",
      "server": "198.51.100.10",
      "server_port": 9443,
      "uuid": "00000000-0000-0000-0000-000000000001",
      "password": "your-relay-password",
      "congestion_control": "bbr",
      "tls": { "enabled": true, "server_name": "relay.example.com" }
    },
    {
      "type": "hysteria2",
      "tag": "leg-direct-hub",
      "server": "203.0.113.20",
      "server_port": 8443,
      "up_mbps": 100,
      "down_mbps": 500,
      "password": "your-hub-password",
      "tls": { "enabled": true, "server_name": "hub.example.com" }
    },
    {
      "type": "multipath",
      "tag": "mp-out",
      "legs": [
        { "outbound": "leg-relay-node" },
        { "outbound": "leg-direct-hub" }
      ],
      "server": "203.0.113.20",
      "server_port": 39000,
      "psk": "replace-with-a-long-random-psk"
    }
  ]
}
```

---

### 配置参考

以下方向均从客户端视角命名（`upload` 为客户端→汇聚端，`download` 为汇聚端→客户端）。客户端在握手中同步方向策略与缓冲上限，由对应方向的发送端或接收端执行；`memory_limit` 与 `handshake_timeout` 由两端各自独立控制。默认值即为推荐值，常规部署无需调整高级上限。

#### 客户端字段（`type: "multipath"` outbound）

| 字段 | 说明与默认值 | 示例 |
| --- | --- | --- |
| `legs` | **必填**。2–3 条平级路径，每项引用一个不同的、支持 TCP 的子出站；顺序仅在指标并列时决定先后。 | `[{"outbound": "a"}, {"outbound": "b"}]` |
| `legs[].upload`、`legs[].download` | 该腿在对应方向的承载模式：`all`（默认，小流量多发 + 大流量聚合）、`small`（仅承载小流量副本；无可用 `all` 腿时接手大流量）、`backup`（仅在无可用 `all`/`small` 腿时兜底；双方向均为 `backup` 时按需建连）。每个方向至少需有一条 `all` 腿。 | `"all"`、`"small"`、`"backup"` |
| `server`、`server_port` | **必填**。各条腿经由各自子出站共同连接的 Multipath 汇聚端地址与端口（拓扑一回环填 `"127.0.0.1"`，拓扑二跨节点汇聚填汇聚主机地址）。 | `"127.0.0.1"`、`39000` |
| `psk` | 预共享密钥，须与汇聚端一致；启用后对所有 TCP 会话握手与 UDP 路径挑战进行 HMAC-SHA256 签名与防重放校验。 | `"long-random-secret"` |
| `small_flow_mbps` | 小流量速率阈值（Mbps，按每条 TCP 连接/UDP 关联、每方向独立计量）。默认 `24`；设为 `0` 时所有流量从首字节起即为大流量。 | `24`、`0` |
| `bulk_fallback` | 默认 `false`。设为 `true` 时，大流量连接连续 2 秒低于阈值一半且无未发送积压后重新回到小流量多发模式，适合混合交互与突发传输的长连接。 | `true`、`false` |
| `small_flow_datagrams` | 实验选项，默认 `false`。开启后将小流量 TCP 数据（单连接上限 8 Mbps、突发 128 KiB，且近 1 秒速率低于 `small_flow_mbps / 4`）及确认帧改经支持原生 UDP 的子出站（如 Hysteria2、TUIC、WireGuard 等）以 UDP 数据报传输，规避高丢包链路上的流队头阻塞。 | `true`、`false` |
| `small_flow_fec` | 实验选项，随 `small_flow_datagrams` 开启时**默认启用（`true`）**。数据分片走最快 UDP 腿，各腿按实测丢包率自适应加发 Reed-Solomon 校验片，到达即恢复丢包；仅在需关闭纠删码改用纯数据报重传时显式设为 `false`。 | `true`、`false` |
| `tcp_fast_open` | Multipath 层 early write（默认 `true`）：将握手 hello 与首帧数据合并写入，节省一次往返；子出站与系统 TCP socket 的 TFO 需在子出站各自配置。 | `true`、`false` |
| `failover_timeout` | 路径 TCP 或 UDP 健康探测无应答判定失效的时限，默认 `"5s"`（范围 `1s`–`5m`）。 | `"5s"` |
| `failback_delay` | 反复故障路径恢复健康后重新投入使用前的最长稳定观察期（首次 3 秒，连续故障翻倍至该上限），默认 `"30s"`（范围 `1s`–`1h`）。 | `"30s"` |
| `frame_size` | 双向最大 DATA 帧载荷，默认 `"32KB"`（范围 `1KB`–`1MB`）。 | `"32KB"` |
| `memory_limit` | 本机 Multipath 实例共享内存预算；省略或 `0` 时取 `min(512 MiB, 可用内存 × 0.5)`（Linux 同时参考 cgroup 限额）。1 GiB 内存主机可设为 `"256MB"`。 | `"256MB"` |
| `handshake_timeout` | 单腿握手超时，默认 `"10s"`（范围 `1s`–`60s`）。 | `"10s"` |
| `queue_frames`、`send_buffer_bytes`、`receive_window_bytes`、`path_stall_timeout_min` | 高级自适应上限与无进展检测下限，默认自动按带宽时延积与公平内存份额调节，详见[机制文档](docs/multipath.zh-CN.md#8-字节流自适应窗口与共享内存预算)。 | |
| `status_file` | 本地实时状态 JSON 输出路径（schema 6，每秒刷新，含远端下行遥测与数据报/确认统计）。 | `"/var/run/multipath.json"` |

#### 汇聚服务端字段（`type: "multipath"` inbound）

| 字段 | 说明与默认值 | 示例 |
| --- | --- | --- |
| `listen`、`listen_port` | 标准 `sing-box` 监听地址与端口；同机回环填 `"127.0.0.1"`，跨节点公网监听填 `"::"` 并同时放行 TCP 与 UDP。 | `"127.0.0.1"`、`39000` |
| `psk` | 与客户端一致的预共享密钥；拒绝未签名、签名不匹配、时钟偏差超过 ±2 分钟或重放的 TCP 握手与 UDP 挑战。建议两端启用 `ntp` 或系统时间同步。 | `"long-random-secret"` |
| `allowed_ips` | 允许接入的来源 IP 或网段白名单；不匹配的 TCP 连接与 UDP 报文在解析协议前直接丢弃。公网监听时建议配置。 | `["127.0.0.1/32", "198.51.100.10/32"]` |
| `memory_limit` | 服务端本机共享内存预算，规则与客户端相同，不受客户端覆盖。 | `"512MB"` |
| `handshake_timeout` | 服务端单腿握手超时，默认 `"10s"`（范围 `1s`–`60s`）。 | `"10s"` |
| `tcp_fast_open` | 服务端监听 socket 的 TCP Fast Open 开关。 | `true`、`false` |

> **容量与版本说明**：容量字符串使用整数加二进制单位（`"32KB"`、`"256MB"`，不区分大小写，不使用 `KiB`/`MiB` 或小数）；速率 `Mbps` 为 `1,000,000 bit/s`。客户端与服务端须运行相同线协议版本的构建（当前 `1.14.12-multipath2` 为线协议 v17；后续版本将跟随主线同步更新为 `1.14.x-multipath2` 或 `1.14.x-multipath2.x`，若涉及线协议升级需双端同步更新，版本不匹配时握手会明确报错拒绝）。原生 `sing-box` 其余功能请参考[上游文档](https://sing-box.sagernet.org/)。

---

## English

`singbox-multipath` is an experimental **multipath Layer-4 relay and transport** extension built on `sing-box` (`multipath` outbound and inbound), combining two or three independent underlying transport channels into one unified reliable TCP byte stream and native UDP datagram relay. Running entirely in user space above standard transport tunnels, it requires no kernel MPTCP support on client hosts, target services, or intermediate L4 forwarders—only the client edge and the aggregation server run this build.

### Key Mechanisms and Practical Effects

- **Single-Connection Bandwidth Aggregation**
  Flow-hashing load balancers only spread separate connections across links, capping any single TCP transfer at one path's capacity. Multipath segments each TCP stream into frames mapped onto a unified 64-bit connection byte sequence and schedules them across all `all`-mode legs using **Earliest Completion First (ECF)** driven by end-to-end delivery receipts, paired with BLEST head-of-line protection, opportunistic reinjection with slow-path penalty, and tail reinjection so a single TCP connection utilizes the combined throughput of multiple uplinks or relay paths.
- **Low-Latency Small-Flow Replication**
  Web requests, SSH terminals, RPCs, voice, and interactive sessions sending below `small_flow_mbps` (24 Mbps by default, tracked per connection and direction) are treated as small flows: every byte is sent concurrently across all usable `all`/`small` legs, and the receiver delivers whichever copy arrives first while discarding duplicates by sequence number. Transient packet loss, jitter spikes, or single-path congestion become invisible to interactive sessions; once throughput exceeds the threshold or the carrying legs become a sustained bottleneck, the flow transitions smoothly to bulk aggregation.
- **Peer-to-Peer Control and Seamless Failover**
  All 2–3 legs are equal peers with no primary/secondary hierarchy: acknowledgements (`WINDOW`), `DATA_FIN`, status frames, and close controls travel over any ready leg. Shared background probes monitor TCP and UDP health independently every second. When a leg drops, unacknowledged bytes are immediately repaired on surviving legs while the failed leg redials with exponential backoff and rejoins its existing session—preserving the server's target-facing TCP socket without resetting the connection, and retaining sessions across brief total network switches.
- **Directional Leg Modes and Metered On-Demand Fallback**
  Each leg configures `upload` and `download` independently as `all` (replicates small flows and aggregates bulk flows), `small` (replicates small flows only, taking over bulk traffic only if all `all` legs fail), or `backup` (carries zero traffic under normal conditions and steps in tier-by-tier during outages; legs set to `backup` in both directions dial on demand only when needed, ideal for metered LTE/5G links).
- **Native UDP Redundancy, Lowest-RTT Selection, and Socket Preservation**
  UDP packets are relayed natively without being encapsulated inside TCP streams, avoiding head-of-line blocking while preserving the aggregation server's target-facing UDP socket and source port across leg switches. Small UDP associations are duplicated across usable legs for first-arrival delivery; bulk UDP associations (such as QUIC streams) automatically select and track the leg with the lowest measured UDP round-trip time.
- **Lossy-Link Mode: Small-Flow UDP Datagrams with Adaptive FEC (Experimental)**
  On paths suffering heavy concurrent random loss (e.g., 20%–35%+ loss across all WAN paths during peak congestion), ordered stream retransmissions stall subsequent bytes. Enabling `small_flow_datagrams` moves small-flow TCP data and acknowledgements onto each leg's native UDP channel—with **`small_flow_fec` enabled by default**—sending data shards on the fastest leg and adaptive Reed-Solomon parity shards sized to each leg's measured loss rate so lost packets are reconstructed on arrival without waiting an extra RTT.
- **Bounded Host-Local Memory Budget with Max-Min Fairness**
  Each Multipath inbound or outbound manages a single host-local memory budget (sized automatically from available system/cgroup memory when unset), dynamically sharing capacity across transmit history, receive reorder pages, and pooled buffers under max-min fairness so dozens of idle connections consume minimal windows while active transfers scale smoothly to full bandwidth-delay product on routers and lightweight cloud VMs alike.

Full architectural and algorithmic details: [English mechanism guide](docs/multipath.md) · [中文机制文档](docs/multipath.zh-CN.md).

On OpenWrt routers, [luci-app-homeproxy-multipath](https://github.com/WuSiYu/luci-app-homeproxy-multipath) provides graphical node configuration and a live three-view status dashboard for paths, connection pipelines, and datagram telemetry.

---

### Quick-Start Deployment Topologies

Each leg (`legs[].outbound`) references any TCP-capable `sing-box` child outbound (QUIC-based Hysteria2 / TUIC, WireGuard, TLS tunnels, or interface-bound `direct`) reaching the same `multipath` inbound. Both TCP and UDP must be reachable on the Multipath server port.

#### Topology 1 (Recommended): Single-Hub Loopback — Direct Transport Leg + Relay Host L3/L4 Port-Forwarded Leg

- **Layout**: Run both an encrypted transport listener (`:8443`) and a loopback-only `multipath` inbound (`127.0.0.1:39000`) on the aggregation server (`203.0.113.20`). On a second relay host with a lower-latency route (`198.51.100.10`), configure pure L3/L4 TCP+UDP port forwarding (`nftables`, `iptables`, or `haproxy`) from `:8443` to `203.0.113.20:8443`—no `sing-box` process or decryption needed on the relay host.
- **Benefits**: Every leg is encrypted end-to-end by the outer transport protocol and terminates on the aggregation server, entering Multipath strictly over `127.0.0.1`. **The Multipath listener is never exposed to the public network**, keeping the security boundary minimal.

**Aggregation Server (`203.0.113.20`)**:

```json
{
  "inbounds": [
    {
      "type": "hysteria2",
      "tag": "quic-in",
      "listen": "::",
      "listen_port": 8443,
      "users": [{ "password": "your-transport-password" }],
      "tls": {
        "enabled": true,
        "server_name": "hub.example.com",
        "certificate_path": "/etc/sing-box/fullchain.pem",
        "key_path": "/etc/sing-box/privkey.pem"
      }
    },
    {
      "type": "multipath",
      "tag": "mp-in",
      "listen": "127.0.0.1",
      "listen_port": 39000,
      "psk": "replace-with-a-long-random-psk"
    }
  ],
  "outbounds": [
    { "type": "direct", "tag": "direct-out" }
  ]
}
```

**Client**:

```json
{
  "outbounds": [
    {
      "type": "hysteria2",
      "tag": "leg-direct",
      "server": "203.0.113.20",
      "server_port": 8443,
      "up_mbps": 100,
      "down_mbps": 500,
      "password": "your-transport-password",
      "tls": { "enabled": true, "server_name": "hub.example.com" }
    },
    {
      "type": "hysteria2",
      "tag": "leg-l4-relay",
      "server": "198.51.100.10",
      "server_port": 8443,
      "up_mbps": 100,
      "down_mbps": 500,
      "password": "your-transport-password",
      "tls": { "enabled": true, "server_name": "hub.example.com" }
    },
    {
      "type": "multipath",
      "tag": "mp-out",
      "legs": [
        { "outbound": "leg-l4-relay" },
        { "outbound": "leg-direct" }
      ],
      "server": "127.0.0.1",
      "server_port": 39000,
      "psk": "replace-with-a-long-random-psk"
    }
  ]
}
```

> If traffic on the relay host is metered and you want it to accelerate interactive traffic while leaving bulk transfers to the direct leg, set `{ "outbound": "leg-l4-relay", "upload": "small", "download": "small" }`. On multi-WAN clients, add `"bind_interface"` on each child outbound to aggregate local uplinks simultaneously.

---

#### Topology 2: Cross-Node Public Relay — Direct Hub Leg + Independent Relay Node Leg (Public Multipath Listener)

- **Layout**: Use two independent remote servers running their own encrypted `sing-box` transports without OS-level port forwarding—for example, Relay Node A (`198.51.100.10`) running a standard TUIC listener, and Aggregation Hub B (`203.0.113.20`) running its own Hysteria2 listener alongside a public `multipath` listener (`::` port `39000`, TCP and UDP open). Leg 1 exits Relay Node A and connects directly over the public network to `203.0.113.20:39000`, while Leg 2 reaches `203.0.113.20:39000` through Hub B's transport.
- **Security Requirements**: Because Multipath itself does not encrypt payload bytes, the Node A → Hub B hop traverses the public network as unencrypted Multipath frames (while client-to-node hops remain encrypted by each leg's transport). **Always configure a strong `psk` on both ends** (authenticating every TCP session handshake and UDP path challenge via HMAC-SHA256 with replay protection) and **restrict `allowed_ips` on Hub B** to localhost plus Node A's outbound IP addresses.

**Aggregation Hub B (`203.0.113.20`; Relay Node A runs an unmodified standard transport server)**:

```json
{
  "inbounds": [
    {
      "type": "hysteria2",
      "tag": "quic-on-hub",
      "listen": "::",
      "listen_port": 8443,
      "users": [{ "password": "your-hub-password" }],
      "tls": {
        "enabled": true,
        "server_name": "hub.example.com",
        "certificate_path": "/etc/sing-box/fullchain.pem",
        "key_path": "/etc/sing-box/privkey.pem"
      }
    },
    {
      "type": "multipath",
      "tag": "mp-in",
      "listen": "::",
      "listen_port": 39000,
      "psk": "replace-with-a-long-random-psk",
      "allowed_ips": [
        "127.0.0.1/32",
        "::1/128",
        "203.0.113.20/32",
        "198.51.100.10/32"
      ]
    }
  ],
  "outbounds": [
    { "type": "direct", "tag": "direct-out" }
  ]
}
```

**Client**:

```json
{
  "outbounds": [
    {
      "type": "tuic",
      "tag": "leg-relay-node",
      "server": "198.51.100.10",
      "server_port": 9443,
      "uuid": "00000000-0000-0000-0000-000000000001",
      "password": "your-relay-password",
      "congestion_control": "bbr",
      "tls": { "enabled": true, "server_name": "relay.example.com" }
    },
    {
      "type": "hysteria2",
      "tag": "leg-direct-hub",
      "server": "203.0.113.20",
      "server_port": 8443,
      "up_mbps": 100,
      "down_mbps": 500,
      "password": "your-hub-password",
      "tls": { "enabled": true, "server_name": "hub.example.com" }
    },
    {
      "type": "multipath",
      "tag": "mp-out",
      "legs": [
        { "outbound": "leg-relay-node" },
        { "outbound": "leg-direct-hub" }
      ],
      "server": "203.0.113.20",
      "server_port": 39000,
      "psk": "replace-with-a-long-random-psk"
    }
  ]
}
```

---

### Configuration Reference

Directions are named from the client's perspective (`upload`: client → server; `download`: server → client). Directional policies and buffer ceilings are sent in the client handshake and enforced by the endpoint owning each direction's sender or buffer; `memory_limit` and `handshake_timeout` remain host-local. Defaults are the recommended settings.

#### Client Fields (`type: "multipath"` outbound)

| Field | Scope and Default | Example |
| --- | --- | --- |
| `legs` | **Required**. 2–3 equal legs, each referencing a distinct TCP-capable child outbound; order only breaks ties. | `[{"outbound": "a"}, {"outbound": "b"}]` |
| `legs[].upload`, `legs[].download` | Per-direction leg mode: `all` (default: small-flow copies + bulk aggregation), `small` (small-flow copies only; takes over bulk only when no `all` leg is usable), `backup` (used only when no `all`/`small` leg is usable; dials on demand if `backup` in both directions). At least one leg must be `all` in each direction. | `"all"`, `"small"`, `"backup"` |
| `server`, `server_port` | **Required**. Multipath aggregation server address and port reached through every child outbound (`"127.0.0.1"` for loopback Topology 1, public hub address for Topology 2). | `"127.0.0.1"`, `39000` |
| `psk` | Pre-shared key matching the server; authenticates every TCP handshake and UDP path challenge with HMAC-SHA256 and replay protection. | `"long-random-secret"` |
| `small_flow_mbps` | Small-flow threshold in Mbps per connection/association and direction. Default `24`; `0` makes all traffic bulk from byte zero. | `24`, `0` |
| `bulk_fallback` | Default `false`. When `true`, a bulk flow staying below half the threshold for 2 s without backlog returns to small-flow replication. | `true`, `false` |
| `small_flow_datagrams` | Experimental, default `false`. Carries small-flow TCP data (up to 8 Mbps with 128 KiB bursts while below `small_flow_mbps / 4`) and acknowledgements as UDP datagrams over native-UDP child outbounds to eliminate stream head-of-line blocking on lossy links. | `true`, `false` |
| `small_flow_fec` | Experimental, **enabled by default (`true`) whenever `small_flow_datagrams` is `true`**. Sends data shards on the fastest UDP leg plus adaptive Reed-Solomon parity shards sized to each leg's measured loss; set `false` explicitly for pure datagram retransmission without parity. | `true`, `false` |
| `tcp_fast_open` | Multipath early write (default `true`): merges the hello with initial payload to save one RTT. Child and OS socket TFO are configured separately. | `true`, `false` |
| `failover_timeout` | Time without a probe reply before a leg's TCP or UDP is marked unavailable; default `"5s"` (`1s`–`5m`). | `"5s"` |
| `failback_delay` | Maximum stability hold before a repeatedly failing leg re-enters service (starts at 3 s, doubles up to this cap); default `"30s"` (`1s`–`1h`). | `"30s"` |
| `frame_size` | Maximum DATA frame payload in both directions; default `"32KB"` (`1KB`–`1MB`). | `"32KB"` |
| `memory_limit` | Shared host-local budget; omitted/`0` uses `min(512 MiB, available memory × 0.5)` including Linux cgroup headroom. Start with `"256MB"` on 1 GiB hosts. | `"256MB"` |
| `handshake_timeout` | Per-leg handshake deadline; default `"10s"` (`1s`–`60s`). | `"10s"` |
| `queue_frames`, `send_buffer_bytes`, `receive_window_bytes`, `path_stall_timeout_min` | Adaptive buffer ceilings and stall detection floor; see [Mechanism Guide](docs/multipath.md#8-byte-stream-adaptive-ceilings-and-shared-memory-budget). | |
| `status_file` | Local JSON telemetry file (schema 6), refreshed every second with server downlink status and datagram/ACK metrics. | `"/var/run/multipath.json"` |

#### Server Fields (`type: "multipath"` inbound)

| Field | Scope and Default | Example |
| --- | --- | --- |
| `listen`, `listen_port` | Standard `sing-box` TCP+UDP listener (`"127.0.0.1"` for single-hub loopback, `"::"` with TCP & UDP allowed for cross-node aggregation). | `"127.0.0.1"`, `39000` |
| `psk` | Pre-shared key matching the client; rejects unsigned, mistimed (±2 min), or replayed TCP handshakes and UDP challenges. Keep system or `ntp` clocks synced. | `"long-random-secret"` |
| `allowed_ips` | Source IP/CIDR allowlist applied before handshake parsing or UDP relay; recommended whenever listening on a public address. | `["127.0.0.1/32", "198.51.100.10/32"]` |
| `memory_limit` | Server's independent shared memory budget. | `"512MB"` |
| `handshake_timeout` | Server leg handshake deadline; default `"10s"` (`1s`–`60s`). | `"10s"` |
| `tcp_fast_open` | Server TCP listener socket TFO option. | `true`, `false` |

> **Units & Compatibility**: Byte sizes accept integers with case-insensitive binary suffixes (`"32KB"`, `"256MB"`; no `KiB`/`MiB` or decimals), and `Mbps` means `1,000,000 bit/s`. Both endpoints must run builds with the same wire protocol version (currently wire protocol v17 in `1.14.12-multipath2`; future releases track upstream as `1.14.x-multipath2` or `1.14.x-multipath2.x`, and both ends must be upgraded together whenever a release bumps the wire protocol—mismatched versions are refused explicitly during handshake). For all upstream `sing-box` features, see the [official sing-box documentation](https://sing-box.sagernet.org/).

## License

```
Copyright (C) 2022 by nekohasekai <contact-sagernet@sekai.icu>

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU General Public License as published by
the Free Software Foundation, either version 3 of the License, or
(at your option) any later version.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
GNU General Public License for more details.

You should have received a copy of the GNU General Public License
along with this program. If not, see <http://www.gnu.org/licenses/>.

In addition, no derivative work may use the name or imply association
with this application without prior consent.
```
