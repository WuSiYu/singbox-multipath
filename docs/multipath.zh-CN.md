# Multipath 机制与架构说明

[English](multipath.md) · [配置与快速部署](../README.md#中文)

本文阐述 `singbox-multipath`（`multipath2` 系列，线协议 v17、状态格式 schema 6）的传输模型、认证机制、分层路径调度、小流量并发与纠删码、连接级缓冲与内存公平共享、无感故障接管以及运行时遥测。快速部署拓扑与配置字段参考见 [README](../README.md#中文)。

---

## 1. 传输模型与作用范围

Multipath 在接入端（客户端）`multipath` outbound 与汇聚端（服务端）`multipath` inbound 之间将 2 至 3 条独立的底层路径（腿，leg）组合为统一的逻辑传输通道：

- **对 TCP 业务**：每条腿在各自的子出站（child outbound，如基于 QUIC 的 Hysteria2 / TUIC、WireGuard 隧道、TLS 通道或绑定不同本地网卡的 `direct`）内部承载一条可靠的有序字节流；Multipath 在其上运行独立分帧协议，将一条逻辑 TCP 连接的数据映射到统一的 64 位连接级字节序号空间，并在汇聚端对应唯一一条面向目标地址的真实 TCP 连接。
- **对 UDP 业务**：每个应用层 UDP 关联经各腿的原生 UDP 通道直接中继至汇聚端，保持不可靠数据报语义（不封装进可靠 TCP 流，避免丢包队头阻塞），并在路径切换时保持汇聚端面向目标的 UDP socket 与源端口不变。

设计上借鉴了 [MPTCP（RFC 8684）](https://www.rfc-editor.org/rfc/rfc8684.html) 的连接级机制（连接级序列号与累计 Data ACK、最早完成优先 ECF 调度、BLEST 窗口阻塞评估、机会性重注入与按序 `DATA_FIN`），但完全运行在用户态四层（L4）中继层：客户端操作系统、目标服务与中间四层转发节点均无需支持内核 MPTCP；底层报文级拥塞控制、pacing 与传输层重传仍由各条腿的子传输协议自行负责。

---

## 2. 安全边界、认证与访问控制

Multipath 分帧协议负责多路复用、调度与完整性会话编排，**不对载荷进行加密**；公网链路上的加密由各条腿引用的子传输协议或底层隧道承担。

- **单汇聚端本机回环部署（推荐）**：当所有腿（例如直连传输腿与转发主机 L3/L4 端口转发腿）的外层加密传输连接均终结在同一台汇聚服务器上时，Multipath 入站只需监听 `127.0.0.1`，分帧流量不出本机回环网卡，Multipath 端口零公网暴露。
- **跨节点公网汇聚部署**：当某条腿由另一台独立中继节点出站后经公网连入汇聚服务器的 Multipath 监听端口时，必须通过以下两层机制保护监听端口：
  1. **`psk`（双向 HMAC-SHA256 握手与挑战认证）**：
     - **TCP 会话握手**：每个 `hello` 帧均携带时间戳、随机 nonce 以及覆盖会话 ID、双向策略、目标地址、时间戳和 nonce 的 `HMAC-SHA256` 签名。服务端拒绝签名无效、时钟偏差超过 ±2 分钟或固定容量环形重放表内已出现过的 nonce。
     - **UDP 路径挑战（`SMU8`）**：所有 `UDPPing` 与 `UDPPong` 探测包均附带 8 字节时间戳与覆盖完整 64 字节 `SMU8` 包头及时间戳的 16 字节截断 `HMAC-SHA256` 认证标签。未通过校验的数据报无法绑定或篡改服务端任一路径的 UDP 回包源地址，也无法更新恢复组策略状态；认证仅作用于低频控制挑战包，普通业务 UDP 与小流量数据报保持 **0 字节额外头部开销**。
     - 若配置了 `sing-box` 的 `ntp` 服务，两端优先采用 NTP 校准时间进行时间窗校验，否则使用系统时钟。
  2. **`allowed_ips`（源地址白名单）**：服务端在解析 TCP `hello` 或处理任何 UDP 报文前先按来源 IP/网段过滤，非白名单来源直接关闭或静默丢弃。当服务端监听非私有地址且未配置 `psk` 与 `allowed_ips` 时，启动日志会输出明确安全告警。

客户端与服务端须同为线协议 v17（`multipath2` 系列）。若协议版本不匹配，服务端返回带明确版本号的拒绝响应，客户端输出升级提示并将状态文件中的 `server_protocol` 置为 `-1`。

---

## 3. 平级腿、方向模式与逐层兜底

客户端可配置 2–3 条平级腿，无主腿/副腿之分，配置顺序仅在各项指标完全并列时用于打破平局。每条腿的上传（`upload`）与下载（`download`）模式相互独立，由各自方向的发送端执行：

| 模式 | 小流量承载行为 | 大流量承载行为 |
| --- | --- | --- |
| `all`（默认） | 并发发送每字节完整副本 | 参与 ECF 多路带宽聚合 |
| `small` | 并发发送每字节完整副本 | 正常不承载；仅当无可用 `all` 腿时接手 |
| `backup` | 正常不承载；仅当无可用 `all`/`small` 腿时接手 | 正常不承载；仅当无其他可用腿时接手 |

每个方向至少须配置一条 `all` 腿。当高层路径全部不可用（断连、健康检查未通过或传输停滞）时，流量自动按层向下无缝降级（大流量：`all → small → backup`；小流量：`all + small → backup`），此时该方向状态显示为 `failover`。

- **备用腿零打扰与按需拨号**：在其他层正常工作的日常状态下，`backup` 腿不承载业务数据、不发送冗余确认副本，也不在未承载过数据的会话上发送 RTT 探测帧。若一条腿在上下行两个方向均为 `backup`（典型如按流量计费的 4G/5G 移动网卡），新建会话时完全不发起该腿连接，仅当某方向持续 2 秒无就绪非备用腿、或共享健康检查排除了全部非备用腿时才立即按需拨号挂入。

---

## 4. 会话生命周期与对等控制

所有已挂入会话的腿在控制平面上完全对等：`WINDOW` 反馈、`DATA_FIN`、会话关闭、异常重置与服务端 `SenderStatus` 遥测帧均可经任意就绪腿传输，**不存在任何“单点控制腿”**。

- **对冲并发建连（Connect Race）**：新连接优先从健康检查允许的最高层（`all` 优先）中选取历史往返时延最短的腿发起首腿建连；若该腿建连失败立即尝试下一条，若建连耗时超过其近期建连均值的两倍（下限 100 ms，无样本时 250 ms）则不等超时直接并行拨号下一条腿，避免首包在单条有损链路上干等底层重传。先完成握手的腿创建会话，其余非双向备用的腿随即以 `join` 方式并发挂入；启用 `tcp_fast_open`（默认开启）时，`hello` 与首批业务载荷合并为单次写入，节省一轮握手 RTT。
- **断腿自动重连与陈旧腿快速驱逐**：运行中任意一条腿断开或连续 15 秒停滞无进展（且另有可用腿）时，该腿被安全撤下并以 250 ms 起指数退避（上限 5 s）在后台重拨 `join` 回原会话，服务端面向目标服务的连接丝毫不受影响。当客户端网络切换导致服务端同一腿位仍残留半开的旧传输连接时，新的 `join` 会触发服务端立即向旧腿发探测帧，若在 `max(2 s, 4 × 探测 RTT)` 内无任何帧响应即驱逐旧腿，使新腿在约 2 秒内完成接管，无需苦等数分钟的底层 TCP/QUIC 超时。
- **多腿冗余反馈帧防静默丢腿**：`WINDOW` 确认与窗口帧优先走当前写入阻塞最轻的腿，同时每间隔 20 ms（或主选腿写阻塞超过 `max(10 ms, SRTT/2)`、或有腿刚失效/被排除时立即）在其他健康非备用腿上补发一份带单调序号的副本，并在突发末尾自动补齐跳过的尾部副本，确保单条腿静默黑洞时对端仍能及时收到累计确认与各路径交付回执。活跃收流期间反馈至少每秒一次，完全空闲的长连接每 15 秒保活同步一次，避免唤醒移动无线电。

---

## 5. 小流量并发与大流量自适应切换

每个 TCP 连接（及 UDP 关联）的上传与下载方向独立进行流分类。新流默认从小流量起步（将 `small_flow_mbps` 设为 `0` 则所有流直接作为大流量聚合）：

- **小流量多发取最快**：新写入的数据优先发往当前层空闲且预计最早送达的腿，同层其余可用腿同步按序补发所有尚未被对端累计确认的字节，接收端交付最先到达的数据并按序号自动去重。所有副本共享同一份连接级发送历史，零载荷内存拷贝。单条腿突发抖动、排队或瞬断时，交互响应延迟始终锁定在当前最快路径上。
- **切换为大流量的两类判据**（满足任一即切换）：
  1. **吞吐速率判据**：发送速率超过 `small_flow_mbps`（默认 24 Mbps，带 256 KiB 突发额度的令牌桶，足以让常规网页首屏响应完整享受多发加速，而大文件下载在首个突发后即切入多路聚合，不浪费双倍流量）。
  2. **路径瓶颈判据**：仅对近 1 秒实际发送速率达到 `small_flow_mbps / 4`（默认 6 Mbps，且持续至少 0.5 秒）的流生效——当本地未发送队列持续 200 ms 超过动态上限一半且最快腿交付速率连续 2 个 RTT 增幅不足 25%（管道已满），或本层所有腿近 0.5–1 秒内的最小交付 RTT 均持续 200 ms 显著抬升（> `max(2 × minRTT, minRTT + 50 ms)`，说明真实排队而非随机丢包重传）时自动转为大流量。低于 1/4 阈值的轻量交互、游戏、语音与常规码率流媒体永远不会因外部拥塞或丢包重传导致的 RTT 波动而被误判失去冗余保护。
- **回落小流量（`bulk_fallback`）**：启用后，大流量方向若连续 2 秒速率低于 `small_flow_mbps / 2` 且无发送积压，会自动恢复为小流量多发模式，兼顾 HTTP/2 或复用隧道中“大块传输与轻量交互交替出现”的场景。

---

## 6. 实验特性：小流量 UDP 数据报与自适应纠删码

在每条腿的有序流上传输时，单个底层数据包丢失会阻塞该流后续所有数据与同流反馈帧。当所有可用腿同时处于重度随机丢包（如双路各丢 20%–35%）时，流式多发的收益会明显下降。

开启 `small_flow_datagrams: true`（默认关闭）后，小流量（单连接限速 8 Mbps、突发 128 KiB，且近 1 秒速率低于 `small_flow_mbps / 4`）的新增 TCP 数据与确认帧改走各腿的原生 UDP 通道（单包载荷上限 `1060 B`，可直接装入单个 Hysteria2 QUIC 数据报而不分片）：

- **默认启用自适应 Reed-Solomon 纠删码（`small_flow_fec`）**：
  开启 `small_flow_datagrams` 时 **`small_flow_fec` 默认启用为 `true`**（显式设为 `false` 时才退回纯数据报多发重传）。开启纠删码后，每批消息的数据分片（最多 32 片）仅在当前数据报 RTT 最短的腿上发送一份，同层每条可用 UDP 腿按接收端根据包号缺口实时测得的单向丢包率自适应加发校验片——使最快腿单独以 95% 概率、其余各腿单独以 80% 概率即可凑齐整批分片。
  - **效果**：绝大多数丢包在首轮包到达时直接由校验片当场还原，省去整整一轮 RTT 的重传等待；无丢包时总开销与双腿发副本持平（仅多一份校验片）；单腿丢包超过 60%（如浅队列严重拥塞）时自动停止向其分配批量校验片（每批仅保留 1 片用于跟踪恢复），避免加剧拥塞。未收齐批次的校验接收缓冲全部纳入节点共享 `memoryBudget` 定长池化并清零复用。
- **独立于有序流的 QUIC 级丢包恢复与服务端突发限速**：
  每个数据报在所属腿上拥有永不复用的单调包号，采用 RFC 9002 时间阈值（`5/4 × RTT`，容忍 Hysteria2 乱序转交）加每腿独立探测超时（PTO）判定丢失，慢腿超时绝不拖累快腿补发；连续 10 次数据报重传仍未送达的极端分片自动回退到可靠流兜底。客户端实时测量各腿接收服务端数据报突发的到达速率并随反馈上报，服务端在 64 KiB 突发后按该速率的 1.25 倍平滑 pacing，防止瞬间溢出子协议 UDP 套接字接收缓冲。
- **分级反馈收敛**：
  数据报反馈帧携带累计 ACK、最多 32 段接收区间（SACK）与各腿 256 位包号确认位图，同时将有序流上的周期同步反馈降频至每 100 ms 一次。对端启用 FEC 时，主 UDP 腿按 5 ms 发送即时确认，其余次级 UDP 腿按 20 ms 间隔合并冗余确认并在窗口期满补齐尾部副本（显著降低上行确认包开销且不影响还原延迟）；纯数据报模式（`small_flow_fec: false`）下每次确认仍在各可用 UDP 腿同步发出以保障高丢包重传灵敏度；两种模式下 15 s 空闲保活与 100 ms 流同步唤醒均不产生冗余数据报确认。状态文件与面板分别通过 `ack_tx_bytes` / `ack_rx_bytes` 精确统计确认数据报收发载荷。

---

## 7. 大流量 ECF 调度、重注入与停滞检测

- **最早完成优先（ECF）与 BLEST 防护**：
  大流量的每个新数据段根据远端回执测得的真实端到端交付速率与最小传播 RTT 计算各腿预计送达时间：
  `(路径在途未确认字节 + 当前段长度) / 交付速率 + minRTT / 2`
  无需手工填写任何带宽权重。当应用层持续写满时，空闲较慢路径也会在两道安全边界内参与分担：一是 **BLEST 窗口检查**（确保慢腿送达前快腿不会把剩余接收窗口跑满而被迫停等），二是 **8 倍传播 RTT 偏斜上限**（防止窗口塌缩的慢 TCP 腿在内核缓冲里囤积数秒数据拖垮按序交付）；当应用层写完（`DATA_FIN`）或暂无新数据时立即切回严格 ECF，避免传输尾部落入慢路径。
- **连接级零拷贝修复与重注入**：
  - **失效路径与丢弃页修复**：某条腿断连、停滞，或接收端在极端小内存上限下报告临时丢弃的页区间时，未确认映射立即由同层其他可用腿从共享发送历史直接重发。
  - **机会性重注入与惩罚**：当发送受限于接收窗口或发送历史，且队头附近数据压在一条超过 1 个自身 RTT（且不少于快腿 2 倍 RTT）毫无交付的慢腿上时，空闲快腿立即按序重注该段数据，并对该慢腿施加 1 个 RTT 的新数据暂停惩罚。
  - **尾部重注入**：无新数据待发而队头数据仍滞留在慢启动或较慢路径上、预计晚于空闲快腿现在重发的到达时间时，快腿主动补发一份，先到先生效，彻底消除下载收尾阶段的“卡 99%”现象。
- **抗断流污染的停滞检测**：无进展超时（RTO）取平滑交付 RTT 加 4 倍偏差（默认下限 200 ms，可由 `path_stall_timeout_min` 调整）。经历断流后迟到确认的样本按当前时限两倍封顶，且封顶样本之前发出的旧包按 Karn 原则不再重复污染 RTT 与 minRTT，保证瞬断恢复后超时阈值迅速回归正常。

---

## 8. 字节流、自适应窗口与共享内存预算

所有缓冲配置项（`queue_frames`、`send_buffer_bytes`、`receive_window_bytes`）均为**安全上限而非预分配容量**，实际工作水位随链路带宽时延积（BDP）与并发负载自动伸缩：

- **统一主机内存预算（`memory_limit`）**：每个 Multipath 实例维护一份共享预算（未显式配置时自动取 `min(512 MiB, 可用物理/cgroup 内存 × 0.5)`，并在未设置外部 `GOMEMLIMIT` 时自动配置进程级 Go 软内存限制）。预算留出 1/16 应急余量后，在发送载荷区（TX）、16 KiB 池化接收重排页区（RX）与元数据/预留区（含 UDP 重组与未完成 FEC 批次缓冲）之间动态互借，每条获准连接预先锁定队头保底页以彻底杜绝死锁。
- **Max-Min 公平分配与空闲窗口自动收缩**：发送历史目标取承载路径 `2 × BDP + 未发送上限`，在活跃发送连接间按 max-min 公平切分；接收窗口同样在活跃下载连接间按需增长，而空闲或低速保活连接在其它传输需要内存时立即将通告窗口收缩至实际用量（最低 1 帧），从而让单条高速下载在数十条后台长连接并存时依然能独享近乎完整的内存池。已通过累计 Data ACK 确认、等待应用层读取的数据绝不丢弃。

---

## 9. 始终开启的路径故障接管与原生 UDP 中继

客户端为每条腿维护一条共享 TCP 控制连接与（若子协议支持）一条共享原生 UDP 关联，所有业务会话复用同一组健康判定：

- **TCP 与 UDP 独立判定与指数回切保持**：连续 `failover_timeout`（默认 5 s）未收到控制或挑战应答即标记对应协议不可用；故障路径恢复响应后须先经过稳定观察期（首次 3 s，反复故障翻倍至 `failback_delay` 默认 30 s）才重新接纳流量，防止闪断线路反复切入切出造成抖动（若所有健康腿均处于观察期则立即启用，绝不空等）。
- **UDP 分级中继与直连回退**：小流量 UDP 关联（共享 `small_flow_mbps`，64 KiB 突发）在同层可用 UDP 腿上经独立无阻塞队列并发多发（单腿拥塞满队列时仅丢弃该腿自身副本，计入 `udp_queue_drops`，绝不拖慢其他腿）；大流量 UDP 关联自动锁定当前层 UDP RTT 最短的腿，仅在另一条腿 RTT 持续 3 秒低于当前腿 80% 或当前腿失效时平滑切换。大包在隧道层独立分片重组（5 秒超时，每关联最多 4 个未完成报文，单包报文零等待）。若启动满一个 `failover_timeout`（或运行中连续两个 `failover_timeout`）无任何腿能打通服务端 UDP，新建 UDP 关联自动回退为经首选子出站直接转发目标，待服务端 UDP 恢复后新关联自动切回多路中继。
- **按需静默门控的会话所有权确认**：客户端在发出首个 `hello` 前登记会话所有权，逻辑连接彻底关闭后才注销。服务端控制心跳仅对当前无任何挂载腿（立即询问）或所有挂载腿已连续静默满 30 秒的会话轮询确认所有权（每轮最多 64 个，确认仍存活后 30 秒内不再重复询问），有正常收帧的活跃或保活连接产生 **0 控制询问开销**；只有客户端明确回报“已释放”时服务端才提前销毁会话（因此仍挂有半开静默腿的孤儿会话在静默满 30 秒后自动回收）。

---

## 10. 有序关闭与运行时遥测（Status Schema 6）

`DATA_FIN` 在每个发送方向末尾占用 1 个字节序号，仅在前面所有字节完整到达后才被累计 Data ACK 确认，完整支持 TCP 半关闭（`CloseWrite`）；对端确认完最终序号后发送会话关闭帧，应用完整 `Close` 后若所有路径断绝则最多等待 2 分钟无进展后安全兜底释放。

客户端配置 `status_file` 后每秒输出 schema 6 状态快照，并由服务端在控制腿上按需合并推送 `SenderStatus` 下行遥测（无变化时每 10 秒同步一次，超时 12 秒标记为 `stale`；`flowPipeline` 明细仅针对速率前 10 的活跃连接计算以保持极低采样锁开销）：

| 区域 | 核心统计指标 |
| --- | --- |
| `node` | `server_protocol`（正常为 `17`，版本不匹配为 `-1`）、`aggregation_server`、`parameters`（生效的 `frame_size`、`small_flow_mbps`、`bulk_fallback` 与各项缓冲上限） |
| `node.recovery` | `tcp_mask` / `udp_mask`、大流量 UDP 上下行选腿 `udp_up` / `udp_down`、`create_leg`，以及每条腿的 TCP/UDP 健康状态、应答时龄、`udp_rtt_us`、累计及最近 64 次 UDP 探测丢包计数、单向数据报丢包率 `datagram_loss_out_pct`、下行突发交付速率 `datagram_rate_in_mbps` 与数据报 SRTT/RTTVAR |
| `node.memory` | `tx_bytes`、`rx_bytes`、`reserved_bytes`、`cached_bytes`、活跃收发会话数、公平接收窗口份额 `receive_share_bytes`、压力阈值及历史峰值 |
| `logical` | 当前汇总状态、上下行各状态连接数、`cumulative` 有效业务字节、`copy_cumulative` 冗余副本字节、`udp` 关联统计、`top_flows`（前 10 活跃连接的分腿速率与收发管道磁带状态） |
| `logical.datagrams` | 小流量数据报 `tx_bytes` / `rx_bytes`、首达有效字节 `used_bytes`、纠删码校验片 `parity_bytes` / `parity_rx_bytes`、校验直接还原字节 `decoded_bytes`、**确认数据报载荷 `ack_tx_bytes` / `ack_rx_bytes`**、重传次数与等待耗时 |
| `logical.local_sender` / `remote_sender` | 当前生效未发送上限与历史上限、重放缓冲占用、大小流切换次数、故障/丢弃修复、机会性与尾部重注入计数及内存反压事件 |
| `legs[]` | 各腿上下行模式、按需标志 `on_demand`、运行状态、有效数据与含帧头全量线字节 `wire_cumulative`、在途字节与管道上限（本端与远端）、写队列峰值、反馈帧计数、挂接/拨号/远端故障计数及最近错误来源分类 |

---

## 11. 源码索引

| 模块职责 | 源码文件 |
| --- | --- |
| 配置结构、腿模式解析与策略编码 | [option/multipath.go](../option/multipath.go)、[policy.go](../protocol/multipath/policy.go)、[outbound.go](../protocol/multipath/outbound.go) |
| 帧格式、PSK 握手签名与协议版本校验 | [protocol.go](../protocol/multipath/protocol.go)、[inbound.go](../protocol/multipath/inbound.go) |
| 对冲并发建连、重拨挂接与 early write | [recovery_tcp.go](../protocol/multipath/recovery_tcp.go)、[outbound.go](../protocol/multipath/outbound.go)、[early_conn.go](../protocol/multipath/early_conn.go) |
| 小流量多发、瓶颈识别与大小流切换 | [activation.go](../protocol/multipath/activation.go)、[scheduler.go](../protocol/multipath/scheduler.go) |
| 实验小流量 UDP 数据报、丢包恢复与 Reed-Solomon 纠删码 | [datagram.go](../protocol/multipath/datagram.go)、[datagram_ack.go](../protocol/multipath/datagram_ack.go)、[datagram_fec.go](../protocol/multipath/datagram_fec.go)、[datagram_loss.go](../protocol/multipath/datagram_loss.go)、[datagram_pacer.go](../protocol/multipath/datagram_pacer.go) |
| ECF 调度、BLEST 检查、反馈节奏与重注入 | [scheduler.go](../protocol/multipath/scheduler.go)、[stream/path.go](../protocol/multipath/stream/path.go) |
| 连接级发送历史、接收重排页与应用层零中转读写 | [stream/send.go](../protocol/multipath/stream/send.go)、[stream/receive.go](../protocol/multipath/stream/receive.go)、[core.go](../protocol/multipath/core.go)、[logical_conn.go](../protocol/multipath/logical_conn.go) |
| 主机级共享内存预算与 Go 运行时软限制 | [memory.go](../protocol/multipath/memory.go)、[memory_available_linux.go](../protocol/multipath/memory_available_linux.go)、[memory_runtime.go](../protocol/multipath/memory_runtime.go) |
| 路径健康探测、`SMU8` UDP 挑战认证、UDP 中继与会话所有权 | [recovery_client.go](../protocol/multipath/recovery_client.go)、[recovery_server.go](../protocol/multipath/recovery_server.go)、[recovery_packet.go](../protocol/multipath/recovery_packet.go)、[recovery_policy.go](../protocol/multipath/recovery_policy.go)、[recovery_sessions.go](../protocol/multipath/recovery_sessions.go) |
| 有序半关闭/全关闭生命周期与状态遥测输出 | [lifecycle.go](../protocol/multipath/lifecycle.go)、[telemetry.go](../protocol/multipath/telemetry.go)、[status.go](../protocol/multipath/status.go)、[status_flow.go](../protocol/multipath/status_flow.go)、[recovery_status.go](../protocol/multipath/recovery_status.go) |
