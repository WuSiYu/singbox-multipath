# singbox-multipath

[中文](#中文) · [English](#english)

## 中文

singbox-multipath 基于 sing-box，在代理层把两到三条已有路径组合成一条可靠 TCP 字节流，让**单条 TCP 连接**也能利用多条路径的带宽，而不只是把不同连接分配给不同节点。应用和中间代理节点无需支持 MPTCP；客户端和聚合服务端需要运行本项目。

### 机制概览

- **2–3 条平级的腿。** 每条腿是一个 child outbound，没有首选腿。每条腿的上行、下行分别设为 `all`（默认）、`small` 或 `backup`。
- **小流量多发，大流量聚合。** 每条连接按方向判断：速率低于 `small_flow_mbps`（默认 24 Mbps）是小流量，每个字节在每条可用的 `all`/`small` 腿上各发一份，接收端取先到的一份，单条腿卡顿或断开时交互不卡；速率超过阈值、或承载它的腿成为瓶颈后变为大流量，只在 `all` 腿上聚合。调度按实际交付反馈选择预计最早送达的路径（ECF），不需要手工设置带宽比例。两端按统一字节序号重组数据，应用看到的仍是有序字节流。
- **各腿对等承载控制。** 确认、窗口、FIN 和关闭可以走任一腿；任一腿断开后自动重连并重新挂入原会话，**单条腿丢失不会中断连接**。
- **逐层兜底。** 没有可用的 `all` 腿时由 `small` 腿接手，再由 `backup` 腿接手；只要还有一条腿可用，数据就有路可走。`backup` 腿平时不承载数据，上下行都是 `backup` 的腿需要时才连接。
- **故障接管始终开启。** 共享健康检查分别判断每条腿的 TCP 和 UDP。UDP 经服务端中继：小流量 UDP 在多条腿上各发一份，大流量 UDP 自动选 UDP 往返最短的腿。UDP 不做聚合，也不封装进 MP 的可靠字节流。

上传和下载分别配置、分别判断。有序交付仍可能等待缺失字节；多条路径共享物理瓶颈时也无法获得带宽之和。本项目借鉴 MPTCP 的连接级机制，并不是内核 MPTCP，也不兼容其线协议。

详细说明：[中文机制文档](docs/multipath.zh-CN.md) · [English mechanism guide](docs/multipath.md)。

OpenWrt 用户可配合 [luci-app-homeproxy-multipath](https://github.com/WuSiYu/luci-app-homeproxy-multipath)，在 LuCI 中配置 Multipath，并查看路径、连接和流量状态。该 LuCI 包依赖 OpenWrt 的 `sing-box` 软件包，但软件源中的 sing-box 不含 Multipath：请用本项目对应架构的二进制替换 `/usr/bin/sing-box`。

### 部署与配置示例

每条腿的 child outbound 都必须能够到达同一个 Multipath 服务端。中间可以使用普通 sing-box 节点或其他兼容代理，无需修改中间节点；服务端再通过自己的路由访问目标。服务端端口须同时放行 TCP 和 UDP。

**Multipath 不加密数据，未加保护的监听端口会被任何能访问它的人用来转发流量。** 请在两端配置相同的 `psk`（每个 TCP 握手和 UDP 路径挑战都经 HMAC-SHA256 认证并防重放），并在服务端用 `allowed_ips` 或防火墙限制来源；数据加密由 child 协议或私有链路负责。双端须使用协议 v17，它与 v16、beta10–12（v14）和多腿原型（v15）都不兼容；版本不一致时服务端会明确拒绝，日志提示两端同时升级。

以下是配置片段，需合并到现有 sing-box 配置。客户端仍需配置本地入站，并把需要聚合的流量路由到 `mp-out`。示例中两条腿分别绑定两个 WAN 接口，直连到服务端；请替换接口、地址和密钥。多条腿走同一出口时无法聚合多条线路。

客户端：默认值即推荐值，通常只需填写必需字段。

```json
{
  "outbounds": [
    { "type": "direct", "tag": "wan1-leg", "bind_interface": "wan" },
    { "type": "direct", "tag": "wan2-leg", "bind_interface": "wan2" },
    {
      "type": "multipath",
      "tag": "mp-out",
      "legs": [
        { "outbound": "wan1-leg" },
        { "outbound": "wan2-leg" }
      ],
      "server": "203.0.113.10",
      "server_port": 39000,
      "psk": "change-me-to-a-long-random-string"
    }
  ]
}
```

服务端：只设置监听、认证和本机资源参数，各腿模式等策略由客户端传入。

```json
{
  "inbounds": [
    {
      "type": "multipath",
      "tag": "mp-in",
      "listen": "::",
      "listen_port": 39000,
      "psk": "change-me-to-a-long-random-string",
      "allowed_ips": ["198.51.100.0/24", "2001:db8::/32"]
    }
  ]
}
```

child 可以是任何支持 TCP 的 outbound，例如加密的 Shadowsocks、Hysteria2 或 WireGuard 接口；它们决定数据在公网上的加密方式。child 不支持 UDP、或 UDP 被封锁的腿仍承载 TCP，UDP 改走其他腿。

每条腿的上行、下行可以分别设置模式。例如第二条腿的上行只承载小流量副本，第三条腿是按流量计费的 4G，只在其他腿都不可用时使用：

```json
{
  "legs": [
    { "outbound": "wan1-leg" },
    { "outbound": "wan2-leg", "upload": "small" },
    { "outbound": "lte-leg", "upload": "backup", "download": "backup" }
  ],
  "small_flow_mbps": 24,
  "bulk_fallback": false
}
```

只聚合下载时，把除一条腿外其余腿的 `upload` 设为 `backup`（或 `small`，仍为上行小流量各发一份）。

客户端 `tcp_fast_open`（默认开启）把 hello 与首次 DATA 合并写入，节省一个往返；有小流量时，随后加入的腿也把 hello 与第一个副本一起发出。它不会替 child 开启 TCP Fast Open：若希望首批数据进入 TCP SYN，还要打开 TCP child 的 `tcp_fast_open` 和服务端监听的 TFO。

故障接管无需配置。`failover_timeout`（默认 5 秒）和 `failback_delay`（默认 30 秒）可在客户端调整。若启动满 `failover_timeout` 后仍没有任何腿能经服务端中继 UDP（例如服务端 UDP 端口不通），UDP 直接经 child 转发，此时 UDP 没有接管能力。

### 参数归属

“客户端”指 Multipath outbound，“服务端”指 Multipath inbound；以下方向均从客户端视角命名。

| 方向 | 发送端 | 接收端 |
| --- | --- | --- |
| 上行（upload） | 客户端 | 服务端 |
| 下行（download） | 服务端 | 客户端 |

客户端在握手中提交两个方向的策略（各腿模式、`small_flow_mbps`、`bulk_fallback`、`small_flow_datagrams`、`small_flow_fec` 和缓冲上限）以及共同的 `frame_size`，服务端校验并确认，不会用自己的默认值替换。各腿的 `upload` 模式由客户端执行，`download` 模式由服务端执行。所有腿及重连必须保持同一策略；配置非法或服务端会话资源不足时拒绝连接，并返回原因。各主机的 `memory_limit` 独立生效，不被对端覆盖。缓冲上限在拥有该缓冲的主机上解析，例如上行的 `receive_window_bytes` 由服务端执行、下行的由客户端执行。这些参数不调整 child 的 TCP/QUIC 缓冲、拥塞控制或 UDP 转发。

### 客户端字段

| 字段 | 作用范围与默认语义 | 可接受格式实例 |
| --- | --- | --- |
| `legs` | 2–3 条腿，各引用一个不同的、支持 TCP 的 child outbound。腿之间平级，顺序只在并列时决定先后。 | `[{"outbound": "a"}, {"outbound": "b"}]` |
| `legs[].upload`、`legs[].download` | 该腿在这个方向承载什么：`all`（默认）、`small` 或 `backup`，见下表。每个方向至少一条腿为 `all`。 | `"all"`、`"small"`、`"backup"` |
| `server`、`server_port` | 所有 child 都要访问的聚合服务端，必填。 | `"203.0.113.10"`、`39000` |
| `psk` | 预共享密钥，须与服务端一致；为空时不认证。 | `"a-long-random-string"` |
| `small_flow_mbps` | 小流量速率阈值，按每条连接（和 UDP 关联）、每个方向判断。省略为 24；0 表示所有流从第一个字节起都是大流量。低于它四分之一的流不会因腿上往返时延升高而变成大流量；腿比流还慢、积压持续时仍会变成大流量。 | `24`、`0` |
| `bulk_fallback` | 默认 false：成为大流量后对该连接不再改变。true 时，大流量连续 2 秒低于阈值的一半且没有积压，就重新变为小流量。 | `true`、`false` |
| `small_flow_datagrams` | 实验，默认 false。true 时小流量的 TCP 数据（每条连接限 8 Mbit/s、突发 128 KiB；最近一秒速率达到 `small_flow_mbps` 四分之一的连接不用）和所有连接的反馈改以 UDP 数据报在每条腿上各发一份，不再走腿上的流，丢失由 multipath 自己重传；适合腿会丢包的线路。需要 child 原生转发 UDP，见[机制文档](docs/multipath.zh-CN.md#实验小流量数据报)。 | `true`、`false` |
| `small_flow_fec` | 实验，默认 false，需要 `small_flow_datagrams`。true 时这些数据报的数据只在最快的腿上发，每条腿再按测得的丢包率加发 Reed-Solomon 校验片，多数丢失当场还原；无丢包时开销约多一份，丢包越多越大。 | `true`、`false` |
| `tcp_fast_open` | MP 层 early write：hello 与首次 DATA 合并，默认 true；有小流量时加入的腿也随第一个副本发出 hello。child 和服务端 socket 的 TFO 另行配置。 | `true`、`false` |
| `frame_size` | 双向共用的最大 DATA 载荷，不含帧头。默认 32 KiB，非零范围 1 KiB–1 MiB；可以发送短帧。 | `32768`、`"64KB"` |
| `queue_frames`、`send_buffer_bytes`、`receive_window_bytes`、`path_stall_timeout_min` | 缓冲上限与停滞检测，两个方向共用，见下文。 | |
| `status_file` | 本地 JSON 状态文件（schema 6），默认关闭；每秒更新，包含服务端下行遥测。 | `"/var/run/multipath.json"` |
| `memory_limit`、`handshake_timeout` | 本机资源参数，见下文。 | |
| `failover_timeout` | 判定一条腿的 TCP 或 UDP 失效的时限；默认 5 秒，范围 1 秒–5 分钟。 | `"5s"` |
| `failback_delay` | 反复故障的腿重新使用前所需的最长稳定期：首次 3 秒，反复故障翻倍，至多该值。默认 30 秒，范围 1 秒–1 小时。 | `"30s"`、`"1m"` |

### 腿模式

| 模式 | 小流量 | 大流量 |
| --- | --- | --- |
| `all`（默认） | 每个字节各发一份 | 参与聚合 |
| `small` | 每个字节各发一份 | 仅在没有可用 `all` 腿时承载 |
| `backup` | 仅在没有可用的 `all`/`small` 腿时承载 | 仅在没有其他可用腿时承载 |

**小流量与大流量**按每条连接、每个方向独立判断。新连接从小流量开始；发送速率超过 `small_flow_mbps`（令牌桶，允许 256 KiB 突发），或承载它的腿已成为瓶颈（未发送数据持续积压且交付速率不再增长，或这些腿的往返时延持续远高于最小值），就变为大流量。小流量的副本会增加流量；`backup` 腿平时不接收数据副本、反馈副本和 RTT 探测。详见[小流量与大流量](docs/multipath.zh-CN.md#小流量与大流量)。

### 缓冲与停滞字段

这些字段**只在客户端配置**，两个方向共用，在对应方向的发送端或接收端执行。上限按每个逻辑连接、每个方向计算。**默认值即推荐值**，下列上限字段通常保持省略。

| 字段 | 作用位置与默认语义 | 可接受格式实例 |
| --- | --- | --- |
| `queue_frames` | 本地未发送数据的**上限**（以 `frame_size` 计），默认 256（帧大于 256 KiB 时取 64 MiB 能容纳的帧数）。实际值约为路径交付速率 × 10 ms，至少 1 MiB。范围 8–4096，乘积不超过 64 MiB。 | `256` |
| `send_buffer_bytes` | 连接发送历史（所有腿共用、含未发送数据）的**上限**；省略时为 512 MiB。实际值约为两倍带宽时延积，并受本机按需求公平分配（max-min）的份额约束。 | `0`、`"64MB"` |
| `receive_window_bytes` | 接收窗口的**上限**；省略时为 512 MiB。实际值为本会话在接收端按需求公平分配（max-min）的份额。 | `0`、`"128MB"` |
| `path_stall_timeout_min` | 无进展检测的下限；省略时自适应，非零范围 100 ms–5 分钟。不是固定重传间隔。 | `"500ms"` |

### 本机资源与服务端字段

| 字段 | 作用范围与默认语义 | 可接受格式实例 |
| --- | --- | --- |
| `memory_limit` | 本机每个 MP inbound/outbound 的共享预算；不协商、不被对端覆盖。省略/0 为 `min(512 MiB, 可用内存 × 0.5)`，Linux 同时考虑 cgroup 剩余额度。不是 RSS 或 child 缓冲上限。 | `0`、`"256MB"` |
| `handshake_timeout` | 各主机独立的腿握手时限；默认 10 秒，范围 1–60 秒。 | `"10s"` |
| `listen`、`listen_port` | 仅服务端，标准 sing-box TCP/UDP 监听字段；TCP 和 UDP 都须可达。 | `"::"`、`39000` |
| 服务端 `psk` | 与客户端一致的预共享密钥；设置后拒绝未认证或签名错误的 TCP hello 与 UDP 路径挑战。 | `"a-long-random-string"` |
| 服务端 `allowed_ips` | 只接受这些来源前缀（或单个地址）的 child 连接和 UDP 中继报文；为空时不限制。 | `["198.51.100.0/24"]` |
| 服务端 `tcp_fast_open` | 服务端 TCP socket 选项。 | `true`、`false` |

服务端既没有 `psk`、`allowed_ips`，又监听在非私有地址时，启动日志会警告。

容量字符串使用整数和二进制单位：`"2MB"`、`"2 MB"` 都是 2,097,152 字节；支持不区分大小写的 `B`、`K/KB`、`M/MB` 至 `E/EB`，**不接受 `KiB/MiB` 或小数**。速率单位 Mbps 是每秒 1,000,000 bit。1 GiB 主机可从 `"memory_limit": "256MB"` 起步。内存分区和自动 Go 软限制见[内存机制](docs/multipath.zh-CN.md#内存与反压)。

### 升级到 v17

- **不兼容，两端须同时升级**：协议 v17（含 `SMU8` UDP 挑战认证）与 v16、beta10–12（v14）和多腿原型（v15）都不兼容，也不回退到旧版本。版本不一致时连接失败，日志提示两端同时升级，状态文件的 `server_protocol` 为 -1。状态文件仍为 schema 6。
- **旧字段报错**：客户端的 `outbounds`、`preferred`、`udp_outbound`、`saving_outbounds`、`udp_redundancy_mbps`、`failover_enabled`、`upload`、`download` 会直接报错，并说明替代写法。
- **行为变化**：故障接管始终开启，服务端端口须同时放行 TCP 和 UDP；`frame_size` 默认 64 KiB → 32 KiB；`small_flow_mbps` 默认 24，即新连接先在每条 `all`/`small` 腿上各发一份，不需要时可设为 0。
- **服务端配置不变**。

| 旧写法 | v16 写法 |
| --- | --- |
| `outbounds` + `preferred`（原首选腿、第二条腿、附加腿） | `legs`，每个 outbound 一项；腿之间平级，顺序只在并列时决定先后，可按原顺序排列 |
| `saving_outbounds` | 该腿上下行都设为 `backup`；若原先希望它也接收冗余副本（`redundancy_includes_saving`），则设为 `small` |
| 某方向的 `leg0_traffic_saving: true` | 原首选腿在该方向设为 `small` |
| 某方向的 `aggregation_enabled: false` | 其他腿在该方向设为 `backup` |
| `redundancy_mbps`、`udp_redundancy_mbps` | 顶层 `small_flow_mbps`，TCP、UDP 和两个方向共用一个值（原值不同时可取较大值） |
| `udp_outbound` | 删除；大流量 UDP 自动选腿 |
| `failover_enabled` | 删除；故障接管始终开启 |
| `activation_*` | 删除；何时聚合由 `small_flow_mbps` 和自动瓶颈判断决定 |
| 方向内的 `queue_frames`、`send_buffer_bytes`、`receive_window_bytes`、`path_stall_timeout_min` | 移到顶层，两个方向共用 |

从 beta9 或更早版本升级时还要注意：`queue_frames`、`send_buffer_bytes` 和 `receive_window_bytes` 已是上限而非容量，实际值自动跟随路径与内存，旧配置里只为“调大缓冲”写的数值可以删除。

### 旧配置迁移

服务端仍识别更早的平铺字段 `aggregation_enabled`、全部 `activation_*`、`queue_frames`、`chunk_size`、`max_reorder_frames`、`max_reorder_bytes`、`leg1_replay_bytes`、`leg1_replay_timeout` 和 `bandwidth_mbps`，**只告警并忽略**，应当删除：服务端不配置任何方向策略。客户端不再识别这些字段，按未知字段报错。更早的字段对应如下：

| 旧字段 | 当前写法 |
| --- | --- |
| `chunk_size` | 客户端顶层 `frame_size` |
| `leg1_replay_bytes` | 客户端顶层 `send_buffer_bytes`，所有腿共用 |
| `max_reorder_bytes` | 客户端顶层 `receive_window_bytes`，由各方向接收端执行 |
| `leg1_replay_timeout` | 客户端顶层 `path_stall_timeout_min`，可作用于任一腿 |
| `bandwidth_mbps` | 删除；调度自动测量，没有带宽比例或限速替代项 |
| `max_reorder_frames` | 删除；不提供 `receive_window_frames` |

未知字段或非法字段值仍会报错；服务端的 `failover_enabled` 也应删除。原生 sing-box 功能见[上游文档](https://sing-box.sagernet.org/)。

## English

singbox-multipath extends sing-box with application-layer aggregation over two or three existing paths, allowing **a single TCP connection** to use their combined capacity instead of merely distributing separate connections between nodes. Applications and intermediate proxies do not need MPTCP support; the client and aggregation server run this project.

### Overview

- **Two or three equal legs:** each leg is a child outbound, and none is preferred. Each leg's upload and download are set separately to `all` (default), `small` or `backup`.
- **Copies for small flows, aggregation for bulk flows:** each connection is judged per direction. Below `small_flow_mbps` (24 Mbps by default) it is a small flow: every byte goes on every usable `all`/`small` leg and the receiver keeps the first copy, so a stalled or lost leg does not hold up interactive traffic. Above that rate, or once the legs carrying it are the bottleneck, it becomes a bulk flow, aggregated over the `all` legs only. Scheduling sends each segment on the path expected to deliver it first (ECF), based on measured end-to-end delivery rather than configured weights; both endpoints reconstruct one ordered byte stream.
- **All legs carry control:** acknowledgements, windows, FIN and close travel on any leg, and a lost leg is redialed and rejoins its session, so **losing one leg does not break the connection**.
- **Tiered fallback:** with no usable `all` leg, `small` legs take over, then `backup` legs; data always have a path while any leg is usable. `backup` legs carry nothing while the others work, and legs that are backups in both directions connect only when needed.
- **Failover is always on:** shared health checks judge each leg's TCP and UDP separately. UDP goes through a server relay: small UDP flows are duplicated on several legs, and bulk UDP uses the leg with the shortest UDP round trip, chosen automatically. UDP is not aggregated or carried inside the reliable stream.

Upload and download are configured and judged independently. Ordered delivery can still wait for missing bytes, and paths sharing a physical bottleneck cannot add up their capacity. This is inspired by MPTCP's connection-level mechanisms, not kernel MPTCP or its wire protocol.

Details: [English mechanism guide](docs/multipath.md) · [中文机制文档](docs/multipath.zh-CN.md).

On OpenWrt, [luci-app-homeproxy-multipath](https://github.com/WuSiYu/luci-app-homeproxy-multipath) provides LuCI configuration and a dashboard for Multipath paths, connections and traffic. The LuCI package depends on the OpenWrt `sing-box` package, whose build has no Multipath: replace `/usr/bin/sing-box` with this project's binary for your architecture.

### Deployment and examples

Every leg's child outbound must reach the same Multipath server, which uses its own routing to reach application destinations. Intermediate nodes may be ordinary, unmodified proxy nodes. The server port must accept both TCP and UDP.

**Multipath does not encrypt data, and an unprotected listener lets anyone who can reach it relay traffic.** Configure the same `psk` on both endpoints (every TCP handshake and UDP path challenge is then authenticated with HMAC-SHA256 and replay-checked) and restrict sources on the server with `allowed_ips` or a firewall; encryption is the job of the child protocols or private links. Both endpoints must run protocol v17, which is not compatible with v16, beta10–12 (v14) or the multi-leg prototype (v15); a version mismatch is rejected explicitly and the log asks to upgrade both endpoints.

These are configuration fragments to merge into an existing sing-box configuration. Add a client inbound and route the desired traffic to `mp-out`. The example binds the two legs to two WAN interfaces and connects them directly to the server; replace interfaces, addresses and the key. Legs leaving through the same uplink cannot aggregate several lines.

Client: the defaults are the recommended values, so usually only the required fields are needed.

```json
{
  "outbounds": [
    { "type": "direct", "tag": "wan1-leg", "bind_interface": "wan" },
    { "type": "direct", "tag": "wan2-leg", "bind_interface": "wan2" },
    {
      "type": "multipath",
      "tag": "mp-out",
      "legs": [
        { "outbound": "wan1-leg" },
        { "outbound": "wan2-leg" }
      ],
      "server": "203.0.113.10",
      "server_port": 39000,
      "psk": "change-me-to-a-long-random-string"
    }
  ]
}
```

Server: configure only the listener, authentication and host-local resources; leg modes and the other policies arrive from the client.

```json
{
  "inbounds": [
    {
      "type": "multipath",
      "tag": "mp-in",
      "listen": "::",
      "listen_port": 39000,
      "psk": "change-me-to-a-long-random-string",
      "allowed_ips": ["198.51.100.0/24", "2001:db8::/32"]
    }
  ]
}
```

A child can be any TCP-capable outbound, such as encrypted Shadowsocks, Hysteria2 or a WireGuard interface; children decide how data are protected on the public network. A leg whose child has no UDP, or whose UDP is blocked, still carries TCP while UDP uses the other legs.

Each leg's upload and download modes can differ. For example, the second leg's upload carries only copies of small flows, and a metered LTE third leg is used only when no other leg works:

```json
{
  "legs": [
    { "outbound": "wan1-leg" },
    { "outbound": "wan2-leg", "upload": "small" },
    { "outbound": "lte-leg", "upload": "backup", "download": "backup" }
  ],
  "small_flow_mbps": 24,
  "bulk_fallback": false
}
```

To aggregate downloads only, set `upload` to `backup` on every leg but one (or to `small`, which still copies small upload flows).

The client's `tcp_fast_open` (on by default) writes the hello together with the first DATA and saves a round trip; with small flows, legs joining later also send their hello with their first copy. It does not enable TCP Fast Open inside a child: for payload in a TCP SYN, also enable the TCP child's `tcp_fast_open` and the server listener's TFO.

Failover needs no configuration; `failover_timeout` (default 5 s) and `failback_delay` (default 30 s) can be tuned on the client. If no leg has relayed UDP through the server once `failover_timeout` has passed since startup (for example, the server's UDP port is unreachable), UDP goes directly through a child, without failover.

### Parameter ownership

The client is the Multipath outbound; the server is the Multipath inbound. Directions are named from the client's point of view.

| Direction | Sender | Receiver |
| --- | --- | --- |
| Upload | Client | Server |
| Download | Server | Client |

The client sends the policies of both directions (leg modes, `small_flow_mbps`, `bulk_fallback`, `small_flow_datagrams`, `small_flow_fec` and buffer ceilings) and a common `frame_size` in its hello; the server validates and confirms them without substituting its own defaults. The client applies the legs' `upload` modes and the server their `download` modes. All legs and every reattachment must match, and invalid policies or insufficient server memory reject the connection with a reason. Each host's `memory_limit` stays independent. A buffer ceiling is enforced by the host that owns that buffer, for example the upload `receive_window_bytes` by the server and the download one by the client. Policies do not tune child TCP/QUIC buffers, congestion control or UDP forwarding.

### Client fields

| Field | Scope and default | Examples |
| --- | --- | --- |
| `legs` | Two or three legs, each naming a different TCP-capable child outbound. Legs are equal; their order only breaks ties. | `[{"outbound": "a"}, {"outbound": "b"}]` |
| `legs[].upload`, `legs[].download` | What the leg carries in that direction: `all` (default), `small` or `backup`, see below. At least one leg must be `all` in each direction. | `"all"`, `"small"`, `"backup"` |
| `server`, `server_port` | Aggregation server reached through every child; required. | `"203.0.113.10"`, `39000` |
| `psk` | Pre-shared key, must match the server; empty disables authentication. | `"a-long-random-string"` |
| `small_flow_mbps` | Small flow rate, judged per connection (and UDP association) and direction. 24 when omitted; 0 makes every flow bulk from its first byte. Flows below a quarter of it never become bulk because their legs' round trips rise; on legs slower than the flow, a lasting backlog still makes it bulk. | `24`, `0` |
| `bulk_fallback` | Default false: a bulk flow stays bulk for the rest of the connection. With true, a bulk flow below half the rate for 2 s with nothing backlogged becomes small again. | `true`, `false` |
| `small_flow_datagrams` | Experimental, default false. With true, small flows' TCP data (8 Mbit/s and 128 KiB bursts per connection; none for a connection that sent a quarter of `small_flow_mbps` over the last second) and every connection's feedback go as UDP datagrams on every leg instead of on the legs' streams, and multipath resends what is lost; for legs that lose packets. Needs children that relay UDP natively, see [the mechanism notes](docs/multipath.md#experimental-small-flow-datagrams). | `true`, `false` |
| `small_flow_fec` | Experimental, default false; needs `small_flow_datagrams`. With true, the data of those datagrams go on the fastest leg only, with Reed-Solomon parity on every leg sized to its measured loss, so that most losses are recovered at once; costs about one more copy without loss, more the more the legs lose. | `true`, `false` |
| `tcp_fast_open` | Multipath early write: hello merged with the first DATA, default true; with small flows, joining legs also send their hello with their first copy. Child and server socket TFO are separate. | `true`, `false` |
| `frame_size` | Largest DATA payload in both directions, excluding headers. Default 32 KiB, range 1 KiB–1 MiB; shorter frames are allowed. | `32768`, `"64KB"` |
| `queue_frames`, `send_buffer_bytes`, `receive_window_bytes`, `path_stall_timeout_min` | Buffer ceilings and stall detection, shared by both directions; see below. | |
| `status_file` | Local JSON status (schema 6), off by default; updated every second, including server downlink telemetry. | `"/var/run/multipath.json"` |
| `memory_limit`, `handshake_timeout` | Host-local resources, see below. | |
| `failover_timeout` | Failure detection for a leg's TCP or UDP, default 5 s, range 1 s–5 min. | `"5s"` |
| `failback_delay` | Longest stability hold before a leg that failed repeatedly is used again: 3 s at first, doubling up to this value. Default 30 s, range 1 s–1 h. | `"30s"`, `"1m"` |

### Leg modes

| Mode | Small flows | Bulk flows |
| --- | --- | --- |
| `all` (default) | A copy of every byte | Aggregated |
| `small` | A copy of every byte | Only while no `all` leg is usable |
| `backup` | Only while no `all`/`small` leg is usable | Only while no other leg is usable |

**Small and bulk flows** are judged per connection and direction. A new connection starts small and becomes bulk when it sends faster than `small_flow_mbps` (a token bucket with a 256 KiB burst) or when the legs carrying it are the bottleneck (unsent data stay backlogged while delivery stops growing, or their round trips stay far above the minimum). Copies of small flows cost traffic; `backup` legs normally take no data copies, feedback copies or RTT probes. See [Small and bulk flows](docs/multipath.md#small-and-bulk-flows).

### Buffer and stall fields

These fields are set **only on the client**, shared by both directions and applied by each direction's sender or receiver. Limits are per logical connection and direction. **The defaults are the recommended values**; leave the ceilings unset unless you need a hard cap.

| Field | Application and default | Examples |
| --- | --- | --- |
| `queue_frames` | **Ceiling** of unsent data in `frame_size` units, default 256. The working value is about 10 ms of delivery rate, at least 1 MiB. Range 8–4096; the product may not exceed 64 MiB. | `256` |
| `send_buffer_bytes` | **Ceiling** of the send history shared by all legs, unsent data included; 512 MiB when omitted. The working value is about twice the bandwidth-delay product within the host's max-min fair share. | `0`, `"64MB"` |
| `receive_window_bytes` | **Ceiling** of the receive window; 512 MiB when omitted. The working value is the session's max-min fair share on the receiver. | `0`, `"128MB"` |
| `path_stall_timeout_min` | Floor of no-progress detection; adaptive when omitted, otherwise 100 ms–5 min. Not a fixed retransmission interval. | `"500ms"` |

### Host-local and server fields

| Field | Scope and default | Examples |
| --- | --- | --- |
| `memory_limit` | Shared budget of each local Multipath inbound/outbound; never negotiated. Omitted/0 means `min(512 MiB, available memory × 0.5)`, with cgroup headroom on Linux. Not an RSS or child-buffer cap. | `0`, `"256MB"` |
| `handshake_timeout` | Leg handshake deadline on each host, default 10 s, range 1–60 s. | `"10s"` |
| `listen`, `listen_port` | Server only; standard sing-box TCP/UDP listen fields. Both TCP and UDP must be reachable. | `"::"`, `39000` |
| Server `psk` | Pre-shared key matching the client; unauthenticated or wrongly signed TCP hellos and UDP path challenges are rejected. | `"a-long-random-string"` |
| Server `allowed_ips` | Accept child connections and UDP relay datagrams only from these source prefixes (or single addresses); empty means unrestricted. | `["198.51.100.0/24"]` |
| Server `tcp_fast_open` | Server TCP socket option. | `true`, `false` |

A server without `psk` or `allowed_ips` listening on a non-private address logs a warning.

Memory strings use integers with binary units: `"2MB"` and `"2 MB"` both mean 2,097,152 bytes. Case-insensitive `B`, `K`/`KB`, `M`/`MB` through `E`/`EB` are accepted; `KiB`/`MiB` and fractions are not. Mbps means 1,000,000 bits per second. On a 1 GiB host, start with `"memory_limit": "256MB"`. The memory regions and the automatic Go soft limit are described in [Memory and backpressure](docs/multipath.md#memory-and-backpressure).

### Upgrading to v17

- **Breaking: upgrade both endpoints together.** Protocol v17 (including `SMU8` authenticated UDP challenges) is not compatible with v16, beta10–12 (v14) or the multi-leg prototype (v15), with no fallback. A version mismatch fails the connection, the log asks to upgrade both endpoints and the status file reports `server_protocol` -1. The status file remains schema 6.
- **Old fields are errors:** the client fields `outbounds`, `preferred`, `udp_outbound`, `saving_outbounds`, `udp_redundancy_mbps`, `failover_enabled`, `upload` and `download` fail with an error naming the replacement.
- **Changed behavior:** failover is always on, so the server port must accept TCP and UDP; `frame_size` defaults to 32 KiB instead of 64 KiB; `small_flow_mbps` defaults to 24, so new connections start with a copy on every `all`/`small` leg (set 0 to turn this off).
- **Server configuration is unchanged.**

| Old configuration | v16 configuration |
| --- | --- |
| `outbounds` + `preferred` (preferred, second and extra leg) | `legs`, one entry per outbound; legs are equal and their order only breaks ties, so the old order can be kept |
| `saving_outbounds` | That leg with `backup` in both directions; `small` instead if it was meant to take redundant copies (`redundancy_includes_saving`) |
| `leg0_traffic_saving: true` in a direction | The former preferred leg set to `small` in that direction |
| `aggregation_enabled: false` in a direction | The other legs set to `backup` in that direction |
| `redundancy_mbps`, `udp_redundancy_mbps` | Top-level `small_flow_mbps`, one value for TCP, UDP and both directions (take the larger if they differed) |
| `udp_outbound` | Remove; the bulk UDP leg is chosen automatically |
| `failover_enabled` | Remove; failover is always on |
| `activation_*` | Remove; `small_flow_mbps` and automatic bottleneck detection decide when to aggregate |
| `queue_frames`, `send_buffer_bytes`, `receive_window_bytes`, `path_stall_timeout_min` inside a direction | Move to the top level, shared by both directions |

Coming from beta9 or earlier, note also that `queue_frames`, `send_buffer_bytes` and `receive_window_bytes` are ceilings instead of capacities and the working values follow paths and memory automatically; values set only to enlarge buffers can be removed.

### Legacy configuration

The server still recognizes the older flat fields `aggregation_enabled`, all five `activation_*` fields, `queue_frames`, `chunk_size`, `max_reorder_frames`, `max_reorder_bytes`, `leg1_replay_bytes`, `leg1_replay_timeout` and `bandwidth_mbps` **only to warn and ignore them**; remove them, since the server configures no direction policy. The client no longer recognizes these names and rejects them as unknown fields. The oldest names map as follows:

| Old field | Current configuration |
| --- | --- |
| `chunk_size` | Client top-level `frame_size` |
| `leg1_replay_bytes` | Client top-level `send_buffer_bytes`, shared by all legs |
| `max_reorder_bytes` | Client top-level `receive_window_bytes`, enforced by each direction's receiver |
| `leg1_replay_timeout` | Client top-level `path_stall_timeout_min`, applicable to any leg |
| `bandwidth_mbps` | Remove; scheduling is automatic, with no replacement weight or rate cap |
| `max_reorder_frames` | Remove; there is no `receive_window_frames` option |

Unknown fields and invalid field values are errors. Remove server-side `failover_enabled` as well.

Upstream features: [sing-box documentation](https://sing-box.sagernet.org/).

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
