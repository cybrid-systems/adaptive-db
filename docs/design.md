# adaptive-db 设计文档

对标 SQLite 与 Turso 的 Aura 运行时自适应数据库 MVP：Segment 局部索引 + 运行时热重绑。

本文给出整体架构、数据面与控制面设计、基准规范和模块规划，是迭代 issue 的共同依据。

## 1. 问题定义与对标目标

### 1.1 问题

数据库需要不同的索引应对不同的负载。传统做法是人事先决定建哪些索引，或者依赖优化器的静态代价模型：

- 索引建少了：负载漂移（热点倾斜、查询字段变化、多租户混跑）后查询退化为全表扫描，P99 延迟急剧上升。
- 索引建多了：每次写入都要同步维护所有索引，写入吞吐下降，空间成倍增长，大量索引长期不被使用。
- 在线增删全局索引本身很贵：全表扫描构建、持续写放大、并发可见性与崩溃恢复协议。

Aura 的运行时动态变换擅长“策略演进 + 访问路径特化”，但**代码可以几毫秒切换，物理索引不能**。因此本项目的核心问题是：

> 能否让数据面的索引变更足够轻、无锁、可随时丢弃，从而让上层的自适应索引策略和访问路径特化真正可用，并在动态负载下同时拿到接近“少索引”的写入性能和接近“全索引”的查询性能？

### 1.2 为什么选 SQLite，并加入 Turso

- **SQLite**：单机、嵌入式、无网络与服务端噪声，结果可复现、易解释；使用静态 B-Tree，索引完全依赖人事先 `CREATE INDEX`，没有自适应索引；可通过 Python 标准库 `sqlite3` 直接驱动。
- **Turso**（Rust 重写的 SQLite，原 Limbo）：兼容 SQLite 文件格式与 SQL，同样依赖静态 `CREATE INDEX`，但在并发写入上有自己的强项——MVCC（`PRAGMA journal_mode = 'mvcc'` + `BEGIN CONCURRENT`）允许多个连接同时写，配合 group commit 降低并发写的尾延迟。只拿 SQLite 做对照，会被质疑“挑了并发写较弱的对手”；加入 Turso 后，并发写入阶段由 Turso 的真实强项来检验 adaptive-db。
- 可通过 Python 包 `pyturso`（`import turso`，API 与 `sqlite3` 兼容）嵌入式驱动 Turso，无需服务端。
- 备选：若后续偏分析/聚合负载，可加 DuckDB 作为额外对照，不在 MVP 范围内。

### 1.3 对照矩阵（杜绝草人基准）

对照由 **SQLite、Turso、adaptive-db** 同场组成。SQLite 与 Turso 都是静态索引引擎，各自跑三档真实配置：

| 档位 | 索引配置 | 角色 |
|---|---|---|
| **Default-DBA** | `PRIMARY KEY(id)` + `CREATE INDEX idx_ts ON events(ts)` + `CREATE INDEX idx_tenant_ts ON events(tenant_id, ts)` | **主力真实对照**：模拟真实工程师上线第一天会建的常规索引（主键、时间范围、租户时间线看板）。阶段 1 的查询它都能走索引；阶段 2/3 的新谓词它可以借助 `tenant_id` 或 `ts` 前缀缩小范围后再过滤，**不是全表扫描**。 |
| **Full-Index** | Default-DBA 的全部索引 + 4 个阶段会用到的复合索引：`(tenant_id, status, tag)`、`(ts, amount)`、`(tag, status)`、`(status, amount)` | **过度防御对照**：事先知道全部负载、把索引建满的理想上界，用来展示写放大、磁盘与内存代价。 |
| **PK-Only** | 只有 `PRIMARY KEY(id)` | **仅作下界参考**，不作为主要结论中的对手，也不用来宣称胜利。 |

因此同场共 7 个配置：SQLite-{Default-DBA, Full-Index, PK-Only}、Turso-{Default-DBA, Full-Index, PK-Only}、adaptive-db。

- adaptive-db 初始布局与 Default-DBA 对齐：主键 + Segment 顺序布局（`ts` 单调递增，Segment 本身按时间有序，ZoneMap 可承担 `ts` 范围裁剪），其余索引随负载自动生长与回收。
- **不人为削弱 Turso**：
  - 报告记录 Turso 版本（`SELECT turso_version()` 与 `pyturso` 包版本）、`journal_mode`（`wal` / `mvcc`）、`synchronous`、`cache_size`、`page_size`。
  - 单写者阶段 Turso 使用与 SQLite 相同的 WAL 配置；并发写入阶段（阶段 4，以及阶段 1 的并发写子场景）Turso 额外以 MVCC + `BEGIN CONCURRENT` 运行一档 `Turso-MVCC-Default-DBA`（必要时再加 `Turso-MVCC-Full-Index`），让它发挥真实并发写强项；冲突错误按官方要求回滚重试并计入吞吐与延迟。
  - Turso 的查询计划用 `EXPLAIN QUERY PLAN` 记录，确认它确实使用了已建索引。
- **不人为削弱 Default-DBA**：Default-DBA 的查询由 SQLite/Turso 优化器自行选择索引；`ANALYZE` 在加载后执行一次，避免优化器因缺少统计信息选错计划。

### 1.4 与 Arctic（OSDI '26）的关系

[Arctic](https://usenix.org/conference/osdi26/presentation/ni)（[代码](https://github.com/nwtnni/arctic)）是 Rust 实现的**无锁并发自适应基数树（Lock-Free ART）**，提供无锁、高性能且支持范围扫描的有序索引，并配套基于操作键（operation keys）近似可达指针的安全内存回收方案（Hazard Keys 思路）。论文将其集成进 RocksDB 与 Turso，在写密集基准上相对各自默认的 skiplist 索引分别提升最高约 40% 和 12%。

- Arctic 是**底层并发内存索引原语**，不是完整数据库，也不做索引策略决策。它与 adaptive-db 是**上下游参考关系**，而不是同一层的竞争对手。
- 因此本项目**不做** Arctic 的单索引 YCSB 微基准：那是在比较数据结构实现，而 adaptive-db 要回答的是“负载漂移时索引策略能否自动演进”，两者不是同一个问题（苹果比橘子）。
- 未来若 adaptive-db 的数据面需要多线程并发更新的热 Segment 索引，可借鉴 Arctic 的无锁 ART 与安全内存回收思想，作为局部索引原语引入；这属于数据面实现优化，不改变本项目的对照设计。

### 1.5 公平性与诚实披露准则

1. **同数据**：所有配置从同一个固定种子生成的同一份数据集文件加载（CSV 或逐行插入脚本），行数、取值分布完全一致；运行期间的新增写入序列也由同一随机流生成。
2. **同查询语义、结果完全一致**：每个查询模板在所有配置返回相同结果；每个阶段抽样校验结果的行数与校验和（checksum），并与全扫描参考实现比对，不一致即判该次运行无效。
3. **同机器、同进程模型**：都在同一台机器上嵌入式执行；SQLite 通过 Python `sqlite3`、Turso 通过 `pyturso` 调用，adaptive-db 使用同一 Aura 版本。并发写入阶段各方使用相同数量的写连接/线程。
4. **同持久化级别**：SQLite 与 Turso（WAL 档）使用 `PRAGMA journal_mode=WAL`、`PRAGMA synchronous=NORMAL`，记录 `cache_size`、`page_size`、`temp_store`、`mmap_size`；Turso MVCC 档记录 `journal_mode=mvcc` 与相同的 `synchronous`。adaptive-db 的 Delta 刷盘与快照持久化采用同等持久化等级，并在报告中写明。MVP 阶段若 adaptive-db 先做纯内存版本，必须同时给出 SQLite/Turso `:memory:` 或等价配置的对照，不能拿内存实现对磁盘数据库。
5. **同预热与计时口径**：相同的预热查询数；延迟按单条查询端到端计时（含参数绑定与结果读取）；吞吐按阶段内完成的操作数 / 墙钟时间。
6. **不调参偏向**：静态引擎的索引集合在基准开始前一次性建好，运行中不人工干预，也不在阶段切换时临时 `CREATE INDEX`（另设一个“人工发现慢查询后补建索引”的参考曲线时，必须单独标注为人工干预场景）；adaptive-db 不允许读取未来阶段的负载信息（不做离线预知）。
7. **重复运行**：每个配置至少 5 次独立运行，报告中位数；查询延迟报告 P50 / P95 / P99，并给出跨运行的离散度（min/max 或 P25/P75）。
8. **如实同时列出各方输赢区间**：报告必须同时写出 adaptive-db 落后和领先的区间，不得只展示有利阶段。预期需要如实核对的区间包括：
   - **SQLite / Turso 可能占优**：阶段 1 已有索引覆盖的主键点查与租户时间线查询（成熟 C/Rust 引擎的单行常数更低）；每次负载切换后、adaptive-db 局部索引尚未建好并热切换之前的**冷启动收敛窗口**；高并发、需要落盘 fsync 的持久化写入（尤其 Turso MVCC 并发写）。
   - **adaptive-db 可能占优**：阶段 2/3 中 Default-DBA 未覆盖的漂移谓词在**收敛之后**的查询 P99；相对 Full-Index 的写入吞吐与写放大；索引内存 ≤ 数据本体 20% 的硬封顶与冷索引自动回收。
   - 以上是待验证的假设，不是预设结论；实测不符时按实测写，并分析原因。
9. **环境缺失 Turso 时**：按 #2 的自动检测与安装说明安装 `pyturso`；确实无法安装时，报告必须明确标注“Turso 未运行”及原因，不得用 SQLite 结果代替 Turso，也不得据此宣称对 Turso 的结论。

## 2. 总体架构：下稳上活

```
            ┌──────────────────────────────────────────────┐
 查询/写入 ─▶│ 执行面：特化访问路径（mutate:rebind 热切换）     │
            └───────────────┬──────────────────────────────┘
                            │ 读取路由表 / 索引目录
            ┌───────────────▼──────────────────────────────┐
            │ 控制面：负载观测器 → 决策器（收益摊还 + 滞回）   │
            └───────────────┬──────────────────────────────┘
                            │ 构建 / 回收请求
            ┌───────────────▼──────────────────────────────┐
            │ 数据面：Delta（追加写） + 不可变 Segment × N     │
            │         ZoneMap / Bloom / 局部索引 / 裂变区间   │
            └──────────────────────────────────────────────┘
```

- **数据面**只提供少量正交、可在线增量构建、可原子切换、可直接丢弃的物理结构。
- **控制面**根据真实负载决定“给哪个 Segment 的哪一列长什么索引、何时回收”。
- **执行面**把当前索引状态编译成专用访问代码，在运行时热切换。

## 3. 数据面架构（解决物理索引痛点）

### 3.1 不可变 Segment + 内存 Delta

- **表结构**：`events(id INTEGER PRIMARY KEY, ts INTEGER, tenant_id INTEGER, status INTEGER, amount INTEGER, tag TEXT)`。
- **Delta**：内存中的小型追加缓冲（默认 8K 行，或按字节上限）。所有写入（插入；MVP 中更新/删除用“追加新版本 + 墓碑”表示）只追加到 Delta。Delta 维护自己的小型主键哈希，供点查。
- **Segment**：Delta 写满后冻结为一个**不可变 Segment**，固定 64K 行（最后一个 Segment 可以不足 64K）。Segment 按列存储（SoA）：每列一个连续数组，`tag` 用字典编码 + 整数码列。行在 Segment 内的位置即局部行号。
- **不可变的意义**：Segment 一旦冻结内容不再改变，后台构建索引时不需要与写入者同步；读者拿到的 Segment 引用在其生命周期内始终有效。
- **Segment 目录（Catalog）**：一个不可变的目录快照 `{delta, [segment...]}`，通过原子指针发布。查询开始时读取一次目录快照，整个查询期间看到一致的视图（快照一致性）。

### 3.2 冷热分层

每个 Segment 维护：

| 结构 | 适用 | 成本 | 用途 |
|---|---|---|---|
| ZoneMap | 所有 Segment，默认 | 每列 2 个值（min/max） | 范围/等值查询快速排除不可能命中的 Segment |
| Bloom（可选） | 高基数字符串/等值列 | 每行约 10 bit | 等值查询排除 Segment |
| 局部 Hash 索引 | 热 Segment 的等值谓词 | 每行一个条目 | `tenant_id = ?`、`status = ?` 等 |
| 局部有序投影 | 热 Segment 的范围谓词/聚合 | 每行一个 (key, row) | `ts BETWEEN`、`amount > ?`、范围聚合 |
| 局部倒排 | 热 Segment 的低基数列 | 每个不同值一个行号列表 | `status`、`tag` 等 |
| 裂变区间 | 热 Segment 的范围列 | 原地重排的行号置换 | 见 3.4 |

- 冷 Segment 只有 ZoneMap（+ 可选 Bloom），内存开销极小。
- 只有被频繁查询的热 Segment 才按需长出局部索引；查询冷掉后直接释放对应索引块，不修改原始列数据，没有碎片和删索引风暴。

### 3.3 不可变基线 + 后台 Fiber 异步构建 + 原子指针发布

1. 写入者只追加 Delta，必要时冻结新 Segment 并发布新目录；**写路径从不等待索引构建，也不持有索引相关的锁**。
2. 控制面把“为 Segment S 的列 C 构建索引 K”的任务交给后台 Fiber。
3. 后台 Fiber 在不可变 Segment 上读取列数据构建索引。因为 Segment 不可变，构建过程不需要加锁，也不会看到半更新状态。
4. 构建完成后，后台 Fiber 以一次原子 CAS 把 Segment 的索引槽从“无”换成新索引（或发布一个新的 Segment 索引目录副本）。
5. 执行面在下一次热重绑或下一次查询读取索引目录时使用新索引。
6. 旧索引被回收时，只从目录中摘除；仍被在途查询引用的索引块在最后一个读者结束后释放（引用计数或 epoch/RCU 风格回收，MVP 可在单线程事件循环 + Fiber 协作调度下简化为“查询结束即释放”，但接口按引用安全设计）。

Delta 与新写入：Delta 冻结成 Segment 后，其索引状态从“无”开始，由控制面决定是否构建。对于在索引发布之后才冻结的 Segment，控制面根据该谓词是否仍是热点决定是否补建，保证新数据也能享受热点索引。

一致性：读者只看目录快照；索引只是加速结构，不改变结果。任何索引缺失时退回“ZoneMap + 列扫描”，结果必须与全扫描逐行一致（差分测试保证）。

### 3.4 读时局部裂变（Database Cracking）

- 对热 Segment 的范围列，维护一个**行号置换数组** `perm` 和一组**裂片边界**。
- 每次范围查询 `[lo, hi)` 扫过该 Segment 时，顺手把涉及的裂片按 `lo`、`hi` 做原地分区（类似 quicksort 的 partition），并记录新的边界。
- 越常被查询的区间，裂片越细，后续查询只需二分定位边界并扫描更小的范围；从未被查询的区间保持原样，零额外成本。
- 裂变只重排 `perm`，不改动列数据本身；裂变后的 `perm` 通过原子指针发布新版本，读者要么看到旧版本要么看到新版本。
- 为避免并发查询同时裂变同一 Segment，同一 Segment 同一列的裂变由单个所有者（后台或主 Fiber）串行执行；其他查询在裂变期间使用旧 `perm` 或直接列扫描。
- 裂变的内存成本 = `perm`（每行 4 字节）+ 边界表，计入索引内存预算。

### 3.5 硬内存预算 + 滞回与收益摊还模型

- **硬预算**：所有索引（局部索引、Bloom、裂变置换、路由缓存）总内存 ≤ 数据本体的 20%（可配置）。ZoneMap 体积很小，单独统计并计入。
- **影子试跑**：候选索引先只在 1 个最热的 Segment 上构建，对该 Segment 的相关查询实测“有索引 vs 无索引”的延迟，估算全量推广后的收益。
- **收益摊还**：只有当
  `预期节省 = 查询频率 × 单次节省时间 × 预期存活时长 > 构建成本 + 内存成本折算 + 维护成本`
  时才推广到其他热 Segment。
- **滞回（Hysteresis）**：
  - 构建阈值与回收阈值分开（例如：谓词在最近窗口内占比 ≥ 15% 才考虑构建，连续多个窗口 < 3% 才考虑回收）。
  - 每个索引有最短存活时间与冷却期，避免同一索引反复建删。
  - 负载切换后有观察窗口，窗口内只做影子试跑，不大规模推广。
- **自动 GC**：超预算时按“收益 / 内存”比值从低到高回收冷索引；被 pin 的索引（人工保留）不回收。
- **可观测**：每次构建、推广、回收都写入决策日志（原因、估算收益、实际收益、内存变化），供基准报告分析收敛过程。

## 4. 控制面与执行面（Aura 核心优势）

### 4.1 运行时负载观测器

按**谓词签名**（涉及的列 + 操作类型：点查 / 等值过滤 / 范围 / 聚合）聚合统计，滑动窗口（例如最近 5 秒或最近 N 条查询）：

- 每个谓词签名的查询次数、占比；
- 每个 Segment 被访问次数、被 ZoneMap 排除次数、实际扫描行数（用于判断冷热）；
- 查询延迟 P50 / P99（按谓词签名）；
- 写入速率与写放大（Delta 冻结次数、持久化字节数）；
- 索引命中率、索引内存占用。

观测本身必须便宜：每次查询只做常数次计数器更新，统计聚合在窗口边界或后台 Fiber 完成，不进入查询热路径的重计算。

### 4.2 决策器

输入观测窗口，输出构建 / 推广 / 回收动作：

1. 找出占比高且当前走扫描的谓词签名；
2. 找出这些谓词命中的热 Segment；
3. 选择索引种类（等值 → Hash 或倒排；范围/聚合 → 有序投影或裂变）；
4. 影子试跑 → 收益摊还判断 → 推广；
5. 超预算或冷掉 → 按收益/内存比回收。

决策器本身写成 Aura 代码，策略参数（阈值、窗口、预算比例）集中在一个可热替换的策略表中，便于后续让策略本身演进。

### 4.3 Aura 增量编译 + `mutate:rebind` 热切换特化访问路径

执行面维护一个**路由函数** `route-query`，查询入口调用它。控制面根据当前热点谓词与索引状态生成特化版本：

- **高频复合谓词内联**：例如阶段 2 的 `(tenant_id = ? AND status = ? AND tag = ?)`，生成一个专用函数，直接按 Segment 的局部 Hash/倒排求交，避免通用谓词解释。
- **按 Segment 索引状态分发**：对每个 Segment，特化代码直接走“该 Segment 当前拥有的最佳结构”（局部索引 / 裂变区间 / ZoneMap + 扫描），减少通用分发中的层层判断。
- **增量编译**：只重新编译路由函数及其依赖，不全量重编译。
- **`mutate:rebind`**：把 `route-query` 重绑到新生成的特化函数；之后的查询立即走新路径。

### 4.4 热重绑安全边界

- **切换点**：只在主 Fiber 的安全点（两次查询之间）执行 `mutate:rebind`，不在查询执行中途替换正在运行的函数。
- **不破坏并发读稳定性**：特化函数只读取目录快照和已原子发布的索引；重绑不修改数据面结构。在途查询继续使用它开始时捕获的函数与快照，直到结束。
- **语义等价**：特化路径与通用路径必须返回完全相同的结果；每次生成特化函数后，用影子对比（同一批查询分别走新旧路径）校验结果一致，不一致则拒绝切换并记录。
- **可回退**：保留上一个版本的路由函数；若特化路径出现错误、结果不一致或性能反而下降超过阈值，立即重绑回上一版本或通用路径。
- **频率限制**：重绑有最小间隔，避免频繁编译造成抖动。
- **权限**：包若使用 `mutate:rebind`，需要在 `aura.toml` 的 `[package] capabilities` 中声明 `mutate`，并以 `aura pkg lint` 校验。

## 5. 漂移负载基准规范：多租户 SaaS 订单 / 可观测事件表

### 5.1 数据集

业务背景：多租户 SaaS 平台的订单与可观测事件表，每个租户持续写入订单状态流转与业务事件。

```sql
CREATE TABLE events (
  id        INTEGER PRIMARY KEY,
  ts        INTEGER NOT NULL,   -- 单调递增的毫秒时间戳
  tenant_id INTEGER NOT NULL,   -- 1..1000，Zipf 倾斜（s = 1.1），少数大租户贡献大部分流量
  status    INTEGER NOT NULL,   -- 0..4：created / paid / failed / refunded / cancelled，分布约 55% / 30% / 8% / 4% / 3%
  amount    INTEGER NOT NULL,   -- 0..100000（分），对数正态形状，少量高金额长尾
  tag       TEXT    NOT NULL    -- 20 个取值之一（渠道 / 事件类型），Zipf 倾斜
);
```

Default-DBA 索引：

```sql
CREATE INDEX idx_ts        ON events(ts);
CREATE INDEX idx_tenant_ts ON events(tenant_id, ts);
```

Full-Index 在此基础上追加：

```sql
CREATE INDEX idx_tenant_status_tag ON events(tenant_id, status, tag);
CREATE INDEX idx_ts_amount         ON events(ts, amount);
CREATE INDEX idx_tag_status        ON events(tag, status);
CREATE INDEX idx_status_amount     ON events(status, amount);
```

- **冒烟规模**：100K 行（约 2 个满 Segment），用于测试与快速回归。
- **完整基准规模**：2M 行（约 31 个满 Segment）。
- 固定随机种子；生成脚本输出同一份数据文件供所有配置加载。
- 运行期间持续插入新行（保持 `ts` 递增，`tenant_id` 等分布与初始数据一致），同一阶段内各配置写入速率相同。

### 5.2 真实可信的 4 阶段漂移负载

整个过程不重启、不停写。每个阶段固定时长（完整规模默认每阶段 60 秒，冒烟 15 秒，可配置）。查询参数中的租户按 Zipf 抽样（大租户被查得更多）。

| 阶段 | 业务故事 | 查询（读写混合） | 热点与选择率 | 主要检验 |
|---|---|---|---|---|
| **1. Day-1 常规业务期** | 上线后的日常：订单持续写入，用户查看订单详情，运营看板查看租户时间线 | 写入 ~30%；`SELECT * FROM events WHERE id = ?`（~35%）；`SELECT * FROM events WHERE tenant_id = ? AND ts BETWEEN ? AND ? ORDER BY ts DESC LIMIT 50`（~35%，时间窗为最近 1 小时到 1 天） | 租户 Zipf；Default-DBA 的主键与 `(tenant_id, ts)` 已覆盖 | adaptive-db 在常规期**不拖后腿**；如实对比已有索引下 SQLite / Turso 的优势。另跑一个并发写子场景（4 个写连接），Turso 以 MVCC + `BEGIN CONCURRENT` 参与 |
| **2. 突发故障排查 / 大促运维期** | 支付失败告警触发，运维按“某租户 + 失败状态 + 某渠道”追查最近事件 | 写入 ~20%；`SELECT id, ts, amount FROM events WHERE tenant_id = ? AND status = ? AND tag = ? AND ts >= ? ORDER BY ts DESC LIMIT 100`（~80%） | 80% 查询集中在**最近 15% 的热 Segment**；`status = failed` 约 8%，单个 `tag` 约 5–15%，组合后在单租户内选择率通常 < 2% | Default-DBA 只能用 `(tenant_id, ts)` 定位租户时间段后逐行过滤；adaptive-db 能否只在热 Segment 上自动长出局部索引并收敛 |
| **3. 风控 / 财务临时报表期** | 风控或财务临时拉高金额订单报表，按状态汇总 | 写入 ~25%（持续新数据写入）；`SELECT status, COUNT(*), SUM(amount) FROM events WHERE ts BETWEEN ? AND ? AND amount >= ? AND status IN (?, ?) GROUP BY status`（~75%） | 时间窗覆盖最近 15%–50% 数据；`amount >= P95` 约 5% 选择率；阶段 2 的查询降到 ~5% | 阶段 2 的冷索引是否自动回收、索引内存是否始终 ≤ 20%、新谓词的局部索引是否自动收敛；Default-DBA 可用 `(ts)` 做范围扫描后过滤 |
| **4. 常态回漂 + 并发写冲击** | 故障与报表结束，业务回到常态，同时出现写入高峰（大促下单） | 4 个并发写连接，写入 ~50%；阶段 1 的点查与租户时间线 ~30%；`SELECT id FROM events WHERE tag = ? AND status = ? LIMIT 100` ~10%；`SELECT COUNT(*) FROM events WHERE status = ? AND amount BETWEEN ? AND ?` ~10% | 混合；新旧维度同时出现 | 滞回防抖（阶段 1 索引不应被反复建删）、写放大控制、索引内存封顶；与 Turso MVCC 并发写对照 |

阶段之间的切换时刻记录为时间戳，用于计算收敛窗口。读写比例、各阶段时长、并发写入者数量都作为基准配置写入结果文件。

### 5.3 采集指标

- 写入吞吐（ops/s）与写放大（磁盘写入字节 / 逻辑写入字节），按阶段统计；并发写阶段另记冲突重试次数（Turso MVCC）；
- 查询延迟 P50 / P95 / P99，按阶段、按查询模板、按秒级时间桶统计（用于画收敛曲线）；
- 峰值内存与稳态内存（进程 RSS），以及索引内存占数据本体的比例；
- 磁盘占用（数据库文件 + WAL / 日志）；
- **收敛时间 / 冷启动窗口**：从阶段切换时刻起，到 adaptive-db 该阶段查询 P99 连续 5 秒不高于 Default-DBA 同阶段 P99 为止的时间；同时单独报告收敛前窗口内 adaptive-db 的 P99；
- 结果正确性：每阶段抽样校验和；
- 自适应决策日志：构建、推广、回收、重绑、回退事件的时间线；
- 各静态引擎每个查询模板的 `EXPLAIN QUERY PLAN`；
- 环境信息：机器、CPU、内存、Aura 版本与 commit、SQLite 版本、Turso 版本（`turso_version()` 与 `pyturso` 版本）、各方 PRAGMA 配置。

### 5.4 SQLite 与 Turso 公平配置

- SQLite 与 Turso WAL 档：`PRAGMA journal_mode=WAL;`、`PRAGMA synchronous=NORMAL;`
- Turso MVCC 档（并发写阶段）：`PRAGMA journal_mode='mvcc';`、`PRAGMA synchronous=NORMAL;`，写事务使用 `BEGIN CONCURRENT`，冲突时回滚重试。
- 记录 `page_size`、`cache_size`、`temp_store`、`mmap_size`；所有配置在报告中写明。
- 加载完成后执行一次 `ANALYZE`。
- 使用预编译语句（prepared statements），避免把 SQL 解析开销算进对比。
- 写入使用批量事务（固定批大小），各方相同；并发写阶段各方写连接数相同。
- Turso 安装：`pip install pyturso`（或 `uv add pyturso`），基准脚本启动时自动检测 `import turso`，缺失时给出安装提示（见 #2）。

### 5.5 报告必须包含的输赢边界

`docs/benchmark.md` 必须包含一张“输赢边界”表，逐阶段列出 7 个配置（外加 Turso MVCC 档）的写入吞吐、查询 P50/P95/P99、收敛窗口 P99、索引/磁盘占用，并明确写出：

- 哪些阶段、哪些指标上 SQLite 或 Turso 领先；
- 哪些阶段、哪些指标上 adaptive-db 领先；
- 收敛窗口的长度与窗口内代价；
- 相对 Full-Index 的写入吞吐与写放大差异；
- adaptive-db 索引内存占数据本体比例随时间的曲线及是否始终 ≤ 20%。

结论不得只引用 PK-Only 作为对手来宣称胜利。

## 6. 模块目录规划

```
adaptive-db/
├── aura.toml              # 包清单（aura new package 生成）
├── README.md
├── LICENSE
├── docs/
│   └── design.md          # 本文
├── greet.aura             # 包模板最小入口（保留）
├── main.aura              # 包模板入口（保留）
├── db.aura                # 对外 API：open / insert / query / snapshot
├── storage/
│   ├── delta.aura         # 内存追加 Delta
│   ├── segment.aura       # 不可变 64K 行列存 Segment
│   ├── catalog.aura       # 目录快照与原子发布
│   └── persist.aura       # 持久化与快照恢复
├── index/
│   ├── zonemap.aura       # min/max ZoneMap、可选 Bloom
│   ├── local.aura         # 局部 Hash / 有序投影 / 倒排
│   ├── builder.aura       # 后台 Fiber 异步构建与发布
│   └── crack.aura         # 读时局部裂变
├── control/
│   ├── observe.aura       # 负载观测器
│   ├── decide.aura        # 收益摊还 + 滞回 + 预算 GC
│   └── specialize.aura    # 特化路径生成与 mutate:rebind 热切换
├── bench/
│   ├── gen_data.py        # 固定种子数据生成
│   ├── workload.py        # 4 阶段漂移负载定义
│   ├── sqlite_baseline.py # SQLite 三档：Default-DBA / Full-Index / PK-Only
│   ├── turso_baseline.py  # Turso 三档 + 并发写阶段 MVCC / BEGIN CONCURRENT 档
│   ├── adaptive_runner.*  # adaptive-db 驱动
│   └── report.py          # JSON/CSV → 对比报告与曲线
└── tests/
    ├── greet_test.aura    # 包模板基础测试（保留）
    └── ...                # 各模块测试与差分测试
```

目录可以随实现微调，但模块边界保持：数据面 / 索引 / 控制面 / 基准互相独立。

## 7. 测试门禁

每次提交前本地执行：

```bash
aura test          # tests/*.aura 与 tests/*.golden 比对
aura run           # 入口可运行
aura pkg lint      # capabilities 声明与实际使用一致
```

此外各阶段需要：

- **差分正确性**：随机生成插入与查询序列，adaptive-db 的每个查询结果与“全扫描参考实现”以及 SQLite、Turso 的结果逐项比对；开启/关闭任意索引组合都必须得到相同结果。
- **并发与发布**：后台构建索引期间持续写入与查询，结果不错、不丢、不重复；目录与索引发布前后读者视图一致。
- **预算**：任何时刻索引内存 ≤ 配置预算；超预算场景必须触发回收。
- **滞回**：构造抖动负载，索引建删次数不超过上限。
- **回退**：人为注入一个错误的特化路径，系统必须拒绝切换或回退，结果仍然正确。
- **基准可复现**：同一配置重复运行，输出 JSON/CSV 指标，结果校验和一致。
- 不跳过测试、不放宽断言或阈值来让门禁通过。

## 8. 风险与开放问题

- **纯 Aura 实现的扫描性能**：列扫描在 Aura 解释/JIT 下的常数因子可能高于 SQLite 的 C 实现与 Turso 的 Rust 实现。MVP 关注的是“负载漂移后的自适应收敛”和相对变化，报告中需同时给出绝对数值；若常数因子成为主要瓶颈，再评估原生扩展（native package），但不作为首要路线。
- **持久化范围**：MVP 先保证快照持久化与重启恢复，崩溃一致性（WAL）可以作为后续迭代。
- **更新与删除**：MVP 以追加 + 墓碑处理，合并（compaction）策略后续再定。
- **多列复合索引**：先支持单列局部索引 + 结果求交，再评估复合局部索引。
