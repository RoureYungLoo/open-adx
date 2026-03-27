# 程序化广告系统设计 —— 支持千万级 QPS

## 1. 系统概述

本文档描述了一套能够支持 **千万级 QPS（10M+ req/s）** 的程序化广告（Programmatic Advertising）系统的完整架构设计。

系统遵循 **OpenRTB 2.6** 协议标准，覆盖 SSP（供应方平台）、Ad Exchange（广告交易市场）、DSP（需求方平台）、DMP（数据管理平台）等核心组件。

---

## 2. 核心挑战

| 挑战 | 量化指标 | 应对策略 |
|------|---------|---------|
| 超高并发 | 10M QPS | 无锁数据结构 + 多级缓存 + 水平扩展 |
| 超低延迟 | p99 < 50ms, p50 < 10ms | 内存索引 + 异步日志 + 零拷贝 |
| 预算精准控制 | 误差 < 1% | Token Bucket + Redis Lua 原子操作 |
| 频次控制 | 跨机器实时去重 | 布隆过滤器 + Sliding Window |
| 数据一致性 | 最终一致 | CRDT + 异步同步 |
| 高可用 | 99.99% SLA | 多活部署 + 熔断降级 |

---

## 3. 整体架构

```
                        ┌─────────────────────────────────────────────┐
                        │              流量入口层 (Traffic Ingress)     │
                        │  Anycast DNS → Global Load Balancer (L4)    │
                        └────────────────────┬────────────────────────┘
                                             │
                        ┌────────────────────▼────────────────────────┐
                        │           API Gateway 集群 (无状态)           │
                        │  • 协议解析 (OpenRTB JSON/Protobuf)          │
                        │  • 认证鉴权 (JWT / mTLS)                     │
                        │  • 限流熔断 (Token Bucket / Circuit Breaker) │
                        │  • 请求路由 (一致性哈希到 Bidder 集群)         │
                        └────────────────────┬────────────────────────┘
                                             │  竞价请求
              ┌──────────────────────────────┼──────────────────────────┐
              │                              │                          │
  ┌───────────▼──────┐          ┌───────────▼──────┐      ┌───────────▼──────┐
  │  Bidder Node #1  │          │  Bidder Node #2  │      │  Bidder Node #N  │
  │  ┌────────────┐  │          │  ┌────────────┐  │      │       ...        │
  │  │ Targeting  │  │          │  │ Targeting  │  │      └──────────────────┘
  │  │  Engine    │  │          │  │  Engine    │  │
  │  │(倒排索引)  │  │          │  │(倒排索引)  │  │
  │  └─────┬──────┘  │          │  └─────┬──────┘  │
  │  ┌─────▼──────┐  │          │  ┌─────▼──────┐  │
  │  │  Auction   │  │          │  │  Auction   │  │
  │  │  Engine    │  │          │  │  Engine    │  │
  │  │(Second    │  │          │  │(Second    │  │
  │  │  Price)   │  │          │  │  Price)   │  │
  │  └─────┬──────┘  │          │  └─────┬──────┘  │
  └────────┼─────────┘          └────────┼─────────┘
           │                             │
           └──────────────┬──────────────┘
                          │ 竞价胜出通知
    ┌─────────────────────▼─────────────────────────┐
    │              支撑服务层 (Support Services)       │
    ├─────────────────┬────────────────┬─────────────┤
    │  Budget Control │  Freq Capping  │  DMP/User   │
    │  (预算控制)     │  (频次控制)    │  Profile    │
    │  Redis Cluster  │  BloomFilter   │  Service    │
    │  Token Bucket   │  Sliding Win   │             │
    └─────────────────┴────────────────┴─────────────┘
           │                             │
    ┌──────▼──────────────────────────── ▼──────────┐
    │              数据层 (Data Layer)                │
    ├──────────────┬─────────────────┬───────────────┤
    │  Redis       │  Apache Kafka   │  ClickHouse   │
    │  Cluster     │  (事件流)       │  (实时报表)   │
    │  (热数据)    │                 │               │
    └──────────────┴─────────────────┴───────────────┘
```

---

## 4. 核心模块详解

### 4.1 API Gateway（竞价入口）

**职责**
- OpenRTB BidRequest 解析与校验
- JWT / mTLS 认证
- 全局 Token Bucket 限流（每个 SSP 独立令牌桶）
- 熔断降级（circuit breaker）
- 一致性哈希路由至 Bidder 集群

**关键设计**
- 使用 `fasthttp` 替代 `net/http`，减少内存分配
- 对象池（`sync.Pool`）复用 BidRequest/BidResponse 对象
- 零拷贝解析：直接在原始字节上操作，避免 JSON 反序列化开销
- 超时预算：整个竞价链路硬超时 80ms，Gateway 层保留 10ms 供自身处理

### 4.2 Targeting Engine（定向引擎）

**职责**
- 从 BidRequest 中提取用户特征（geo, device, os, browser, segment）
- 快速从百万量级广告活动中筛选出候选广告集（通常 < 200 个）

**倒排索引结构**
```
Key: dimension:value  →  Value: []AdID (sorted by priority)

例如：
geo:CN:BJ          → [ad_001, ad_007, ad_023, ...]
device:mobile      → [ad_001, ad_004, ...]
os:iOS             → [ad_001, ad_007, ...]
segment:sports_fan → [ad_007, ad_023, ...]
```

**候选集生成算法**
1. 对每个请求维度查询倒排索引，得到多个候选集
2. 对候选集取**交集**（AND 逻辑定向条件）
3. 过滤已超预算、已超频次、黑名单等广告
4. 返回 Top-K 候选广告（K 通常为 10-50）

**性能指标**
- 内存占用：百万广告 + 完整倒排索引 ≈ 8GB（单节点）
- 查询耗时：p99 < 5ms

### 4.3 Auction Engine（竞价引擎）

**拍卖机制**：广义第二价格（GSP / Second Price Auction）

```
清算价格 = max(second_highest_bid, floor_price) + 0.01
```

**竞价流程**
```
候选广告集 → 质量分计算 → eCPM 排序 → 预算/频次过滤 → 出价 → 清算 → 胜出通知
```

**eCPM 计算**
```
eCPM = bid_price × predicted_CTR × predicted_CVR × quality_score
```

**关键优化**
- 并行查询多个 DSP（goroutine pool）
- 超时控制：DSP 响应超时 50ms 则丢弃
- NUMA-aware：Bidder 进程绑定 CPU 核，避免跨 NUMA 内存访问

### 4.4 Budget Control Service（预算控制）

**挑战**：在分布式环境下精确控制广告预算，既不超支也不少花。

**三级预算架构**

```
全局预算（Redis Cluster）
    ↓ 每秒同步
各节点本地预算（内存令牌桶）
    ↓ 每次出价消耗
本地令牌计数
```

**Token Bucket 参数**
- `capacity`：本地节点单周期最大消耗量（= 全局预算 / 节点数 × 1.2 超售系数）
- `refill_rate`：令牌补充速率
- 每 100ms 从 Redis 同步一次余量，使用 Lua 脚本保证原子性

**Redis Lua 脚本（原子扣减）**
```lua
local key = KEYS[1]
local amount = tonumber(ARGV[1])
local current = tonumber(redis.call('GET', key) or 0)
if current >= amount then
    redis.call('DECRBY', key, amount)
    return 1  -- 扣减成功
else
    return 0  -- 预算不足
end
```

### 4.5 Frequency Capping Service（频次控制）

**目标**：控制同一用户在时间窗口内看到同一广告的次数（如 24h 内最多 3 次）

**布隆过滤器 + 滑动窗口**

```
用户 uid + 广告 ad_id + 时间窗口 → 布隆过滤器快速判断

如果可能存在 → 精确查询 Redis ZSET（滑动窗口）
如果不存在   → 直接通过（0% 假阴性）
```

**Redis 数据结构**
```
Key:   freq:{uid}:{ad_id}:{window}
Type:  ZSET
Score: timestamp
Value: impression_id
TTL:   window_duration
```

**滑动窗口查询（O(log N)）**
```
ZCOUNT freq:{uid}:{ad_id}:{window} (now - window_ms) now
```

### 4.6 DMP / User Profile Service（用户画像）

**数据流**
```
行为事件(点击/曝光/转化) → Kafka → Flink 实时聚合 → Redis/HBase 用户画像
```

**画像维度**
- 人口属性：年龄、性别、地域
- 兴趣标签：体育/科技/美妆/...（L1/L2/L3 三级分类）
- 商业意图：近期搜索/浏览品类
- 设备信息：机型、OS、网络类型

**访问模式**
- 热用户（DAU）：Redis Cluster，TTL=24h
- 冷用户：HBase，读延迟 5-10ms（允许在竞价链路中跳过）

---

## 5. 数据流设计

### 5.1 竞价主路径（Critical Path）

```
┌──────────────────────────────────────────────────────────────────┐
│                       竞价主路径（< 50ms 总预算）                  │
├──────────────────────────────────────────────────────────────────┤
│  t=0ms    SSP 发送 BidRequest（OpenRTB JSON/Protobuf）           │
│  t=2ms    Gateway 解析 + 鉴权 + 限流                             │
│  t=3ms    DMP 查询用户画像（本地缓存命中）                         │
│  t=5ms    Targeting Engine 倒排索引查询，得候选集                 │
│  t=8ms    Budget + Frequency 过滤                                │
│  t=10ms   eCPM 计算 + 第二价格拍卖                               │
│  t=12ms   构造 BidResponse，返回胜出广告                         │
└──────────────────────────────────────────────────────────────────┘
```

### 5.2 异步数据流

```
竞价结果 → Kafka Topic: bid_events
曝光事件 → Kafka Topic: impression_events  → Flink → ClickHouse（报表）
点击事件 → Kafka Topic: click_events        → Flink → 转化归因
转化事件 → Kafka Topic: conversion_events   → Flink → 预算结算
```

---

## 6. 容量规划

### 6.1 节点配置（以 10M QPS 为目标）

| 组件 | 单节点 QPS | 节点数 | 总 QPS |
|------|-----------|--------|--------|
| API Gateway | 200K | 60 | 12M |
| Bidder | 100K | 120 | 12M |
| Budget Service | 500K | 25 | 12.5M |
| Freq Capping | 300K | 40 | 12M |
| DMP Service | 400K | 30 | 12M |
| Redis Cluster | 1M | 20 节点(主) | - |
| Kafka | 500K msg/s | 30 broker | - |

### 6.2 内存估算（Bidder 节点）

```
倒排索引（100万广告 × 10维度 × 50B/entry）= 500MB
广告元数据缓存（100万 × 2KB）            = 2GB
本地用户缓存（LRU，热用户 100万）         = 1GB
令牌桶状态（100万活跃广告）               = 200MB
对象池 + GC 开销                         = 1GB
                                   合计 ≈ 5GB/节点
```

---

## 7. 高可用设计

### 7.1 多活部署

```
Region-A (主)     Region-B (主)     Region-C (主)
    │                  │                  │
    └──────────────────┴──────────────────┘
              全局 Anycast DNS
              按就近原则路由
              单 Region 故障自动切流
```

### 7.2 降级策略

```
Level 1：DMP 查询超时 → 使用设备默认画像
Level 2：Redis 不可用 → 本地令牌桶兜底（接受短期超支）
Level 3：Bidder 过载  → 返回 204 No Content（SSP 会使用保底广告）
Level 4：整体雪崩     → 熔断，返回静态保底广告
```

### 7.3 熔断器参数

```yaml
circuit_breaker:
  error_rate_threshold: 0.5    # 错误率超过 50% 触发熔断
  min_requests: 100            # 最少请求数
  open_duration: 10s           # 熔断开启持续时间
  half_open_max_calls: 5       # 半开状态探测请求数
```

---

## 8. 性能优化关键点

### 8.1 Go 语言层面

| 优化项 | 效果 |
|--------|------|
| `sync.Pool` 复用对象 | 减少 GC 压力 40% |
| `fasthttp` 替代 `net/http` | 吞吐提升 3-5x |
| `atomic` 无锁操作 | 避免 mutex 竞争 |
| 预分配 slice/map | 减少内存重分配 |
| CGO 禁用 | 避免 CGO 切换开销 |
| GOMAXPROCS = CPU核数 | 充分利用多核 |

### 8.2 网络层面

| 优化项 | 效果 |
|--------|------|
| HTTP/2 多路复用 | 减少连接数 80% |
| Protobuf 替代 JSON | 序列化速度提升 5x，体积减少 30% |
| 连接池复用 | 避免 TCP 三次握手开销 |
| KeepAlive | 降低连接建立延迟 |
| 批量写入 Kafka | 吞吐提升 10x |

### 8.3 缓存层面

```
L1: 进程内 LRU Cache（纳秒级）    → 热点广告/用户画像
L2: 本地 Redis（微秒级）          → 同机房 Redis Cluster
L3: 远程 Redis（百微秒级）        → 跨 AZ Redis
L4: HBase/MySQL（毫秒级）         → 冷数据
```

---

## 9. 监控与告警

### 9.1 核心指标

```
# 竞价链路
bid_request_total          # 竞价请求总量
bid_response_total         # 竞价响应总量
bid_win_rate               # 竞价胜出率
bid_latency_p50/p95/p99    # 竞价延迟分位数

# 预算
budget_consumed_total      # 预算消耗总量
budget_throttle_total      # 预算限速次数

# 频次
freq_cap_blocked_total     # 频次控制拦截次数

# 系统
cpu_utilization            # CPU 使用率
memory_utilization         # 内存使用率
gc_pause_seconds           # GC 停顿时间
redis_latency_p99          # Redis 延迟
```

### 9.2 告警规则

```yaml
alerts:
  - name: HighBidLatency
    condition: bid_latency_p99 > 100ms
    severity: critical
  - name: LowWinRate
    condition: bid_win_rate < 0.01
    severity: warning
  - name: BudgetOverspend
    condition: budget_overspend_rate > 0.05
    severity: critical
  - name: HighErrorRate
    condition: error_rate > 0.01
    severity: critical
```

---

## 10. 技术选型总结

| 层次 | 技术选型 | 理由 |
|------|---------|------|
| 编程语言 | Go 1.22 | 高并发、低延迟、GC 可控 |
| API 框架 | fasthttp + 自研路由 | 最低内存分配 |
| 消息队列 | Apache Kafka | 高吞吐、持久化、回放 |
| 缓存 | Redis Cluster 7.x | 高性能、原子脚本、Cluster 自动分片 |
| 流计算 | Apache Flink | 低延迟流处理、状态管理 |
| 列存 OLAP | ClickHouse | 实时报表、极高压缩比 |
| 服务注册 | etcd | 强一致、Watch 机制 |
| 配置中心 | etcd + 热更新 | 广告配置毫秒级生效 |
| 容器编排 | Kubernetes | 弹性扩缩容 |
| 服务网格 | Istio | mTLS、流量管理、可观测性 |
| 指标监控 | Prometheus + Grafana | 行业标准 |
| 链路追踪 | Jaeger (OpenTelemetry) | 分布式追踪 |
| CI/CD | GitHub Actions + ArgoCD | GitOps 部署 |
