# adaptive-db vs SQLite & Turso — 4 阶段漂移负载端到端对比报告

> 本文档由 `bench/report.py` 根据真实压测 JSON 自动汇总生成，所有数据均为实测值（中位数与跨运行 min-max 区间），**如实披露各方输赢边界与当前瓶颈**。

## 1. 测试环境、配置与正确性校验

- **平台**：`Linux 6.12.115+ (x86_64)`
- **Aura 版本**：`aura nightly (6b84c78bb2b318a2f46d96eeaaa9ba8417500da0)`
- **SQLite 版本**：`3.46.1`（WAL + `synchronous=NORMAL`）
- **Turso 版本**：`turso/pyturso 0.8.4 (WAL & MVCC `BEGIN CONCURRENT`)`
- **数据集规模**：`scale=full`, `rows=2000000`, `seed=1`, `events_sha256=16057c8d0aac2d72...`
- **跨引擎四阶段抽样校验和一致性**：**True**
  - `phase1`: `34656dfeafa7bfe0...` (unique=1)
  - `phase2`: `7abc03c52fbe2429...` (unique=1)
  - `phase3`: `b9ef658e6ad75777...` (unique=1)
  - `phase4`: `52a4390118122079...` (unique=1)

## 2. 全配置 4 阶段端到端汇总（中位数及跨运行 min-max）

| Config | Runs | Load (s) | P1 Write (ops/s) | P1 P99 (ms) | P2 P99 (ms) | P3 P99 (ms) | P4 Write (ops/s) | P4 P99 (ms) | Retries | Peak RSS (MB) | Disk (MB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `adaptive-db` | 5 | 0.80 (0.69-0.96) | 41250 | 0.794 (0.77-2.48) | 1.630 (1.33-2.18) | 4.768 (3.97-5.57) | 20458 | 11.521 (11.08-12.99) | 0 | 1053.8 | 0.00 |
| `sqlite-default-dba` | 5 | 12.14 (9.74-13.18) | 51976 | 0.138 (0.14-0.14) | 29.247 (26.21-32.89) | 135.197 (103.87-264.92) | 3354 | 237.486 (171.55-335.62) | 0 | 553.1 | 228.03 |
| `sqlite-full-index` | 5 | 65.32 (62.32-74.44) | 15462 | 0.169 (0.16-0.20) | 14.698 (12.86-19.28) | 66.700 (51.64-99.47) | 15666 | 8.695 (7.91-13.08) | 0 | 553.2 | 476.93 |
| `sqlite-pk-only` | 5 | 2.29 (2.13-2.36) | 1616 | 100.215 (92.23-118.56) | 97.117 (90.51-109.03) | 99.145 (96.59-103.60) | 3049 | 118.537 (115.90-125.83) | 0 | 544.5 | 56.28 |
| `turso-mvcc-default-dba` | 5 | 71.88 (71.29-73.33) | 17297 | 0.403 (0.37-0.49) | 126.463 (108.34-135.70) | 818.577 (799.11-889.01) | 1646 | 650.020 (617.43-728.49) | 0 | 784.9 | 140.82 |
| `turso-wal-default-dba` | 5 | 21.40 (21.04-21.80) | 31374 | 0.437 (0.43-0.55) | 24.691 (23.89-25.70) | 155.587 (149.84-162.51) | 3715 | 170.317 (167.14-175.06) | 0 | 593.1 | 162.24 |
| `turso-wal-full-index` | 5 | 127.42 (123.53-129.47) | 10083 | 0.650 (0.63-0.69) | 25.911 (24.45-27.04) | 581.017 (542.08-646.81) | 10895 | 7.182 (6.29-7.47) | 0 | 650.0 | 308.70 |
| `turso-wal-pk-only` | 5 | 6.51 (6.47-6.73) | 1387 | 123.722 (113.47-136.48) | 122.594 (109.96-153.51) | 156.244 (138.25-171.87) | 2584 | 136.603 (134.78-153.44) | 0 | 566.5 | 54.15 |

## 3. 核心比值结论（adaptive-db 相对 SQLite / Turso Default-DBA 与 Full-Index）

| 对手配置 | P1 写入吞吐比 (adaptive/对手) | P4 写入吞吐比 (adaptive/对手) | P1 P99 比 (adaptive/对手) | P2 P99 比 | P3 P99 比 | P4 P99 比 |
|---|---:|---:|---:|---:|---:|---:|
| `sqlite-default-dba` | 0.79x | 6.10x | 5.74x | 0.06x | 0.04x | 0.05x |
| `sqlite-full-index` | 2.67x | 1.31x | 4.71x | 0.11x | 0.07x | 1.33x |
| `turso-wal-default-dba` | 1.31x | 5.51x | 1.82x | 0.07x | 0.03x | 0.07x |
| `turso-wal-full-index` | 4.09x | 1.88x | 1.22x | 0.06x | 0.01x | 1.60x |
| `turso-mvcc-default-dba` | 2.38x | 12.43x | 1.97x | 0.01x | 0.01x | 0.02x |

## 4. 分阶段延迟分布（P50 / P95 / P99）与 4-Writer 并发写入子场景

| Config | Phase | Write ops/s | 4-Writer Concurrent ops/s | P50 (ms) | P95 (ms) | P99 (ms) |
|---|---|---:|---:|---:|---:|---:|
| `adaptive-db` | `phase1` | 41250 | 184254 | 0.120 | 0.392 | 0.794 |
| `adaptive-db` | `phase2` | 31886 | - | 0.508 | 0.994 | 1.630 |
| `adaptive-db` | `phase3` | 7413 | - | 0.900 | 1.621 | 4.768 |
| `adaptive-db` | `phase4` | 20458 | 181119 | 0.304 | 5.135 | 11.521 |
| `sqlite-default-dba` | `phase1` | 51976 | 68623 | 0.016 | 0.107 | 0.138 |
| `sqlite-default-dba` | `phase2` | 4308 | - | 2.978 | 17.883 | 29.247 |
| `sqlite-default-dba` | `phase3` | 552 | - | 67.438 | 113.943 | 135.197 |
| `sqlite-default-dba` | `phase4` | 3354 | 43334 | 0.098 | 186.966 | 237.486 |
| `sqlite-full-index` | `phase1` | 15462 | 22018 | 0.026 | 0.124 | 0.169 |
| `sqlite-full-index` | `phase2` | 7476 | - | 0.372 | 10.243 | 14.698 |
| `sqlite-full-index` | `phase3` | 752 | - | 40.583 | 51.958 | 66.700 |
| `sqlite-full-index` | `phase4` | 15666 | 22910 | 0.059 | 1.379 | 8.695 |
| `sqlite-pk-only` | `phase1` | 1616 | 271087 | 80.181 | 93.364 | 100.215 |
| `sqlite-pk-only` | `phase2` | 359 | - | 85.747 | 91.634 | 97.117 |
| `sqlite-pk-only` | `phase3` | 379 | - | 86.958 | 96.350 | 99.145 |
| `sqlite-pk-only` | `phase4` | 3049 | 330372 | 79.673 | 103.175 | 118.537 |
| `turso-mvcc-default-dba` | `phase1` | 17297 | 22421 | 0.098 | 0.316 | 0.403 |
| `turso-mvcc-default-dba` | `phase2` | 1331 | - | 8.886 | 70.059 | 126.463 |
| `turso-mvcc-default-dba` | `phase3` | 67 | - | 475.990 | 791.190 | 818.577 |
| `turso-mvcc-default-dba` | `phase4` | 1646 | 23077 | 0.360 | 605.633 | 650.020 |
| `turso-wal-default-dba` | `phase1` | 31374 | 19704 | 0.096 | 0.240 | 0.437 |
| `turso-wal-default-dba` | `phase2` | 4554 | - | 2.654 | 15.050 | 24.691 |
| `turso-wal-default-dba` | `phase3` | 352 | - | 96.194 | 149.291 | 155.587 |
| `turso-wal-default-dba` | `phase4` | 3715 | 18454 | 0.251 | 152.609 | 170.317 |
| `turso-wal-full-index` | `phase1` | 10083 | 8679 | 0.122 | 0.390 | 0.650 |
| `turso-wal-full-index` | `phase2` | 3710 | - | 2.532 | 15.308 | 25.911 |
| `turso-wal-full-index` | `phase3` | 65 | - | 469.827 | 543.633 | 581.017 |
| `turso-wal-full-index` | `phase4` | 10895 | 9812 | 0.198 | 1.690 | 7.182 |
| `turso-wal-pk-only` | `phase1` | 1387 | 52267 | 96.964 | 114.442 | 123.722 |
| `turso-wal-pk-only` | `phase2` | 286 | - | 100.625 | 113.763 | 122.594 |
| `turso-wal-pk-only` | `phase3` | 372 | - | 119.554 | 139.491 | 156.244 |
| `turso-wal-pk-only` | `phase4` | 2584 | 49658 | 6.975 | 123.509 | 136.603 |

## 5. adaptive-db 自适应决策日志、热重绑与 20% 索引内存封顶

- **索引内存占比峰值（跨 5 次运行）**：中位数 **10.60%** （区间 10.31%–17.18%），硬预算封顶 <= 20.00%：**全部达标**
- **代表性运行（run 1）热重绑记录**：共 16 次
  - sig=`and+eq:tenant_id+range:ts`, reason=`hot-sig:and+eq:tenant_id+range:ts:scans=5`
  - sig=`and+range:ts+ge:amount`, reason=`min-rebind-interval`
  - sig=`pk:id`, reason=`hot-sig:pk:id:scans=0`
  - sig=`and+eq:tenant_id+range:ts`, reason=`min-rebind-interval`
  - sig=`and+eq:tenant_id+range:ts`, reason=`min-rebind-interval`
  - sig=`and+eq:tenant_id+range:ts`, reason=`hot-sig:and+eq:tenant_id+range:ts:scans=36`
  - sig=`pk:id`, reason=`min-rebind-interval`
  - sig=`pk:id`, reason=`min-rebind-interval`
  - sig=`pk:id`, reason=`min-rebind-interval`
  - sig=`pk:id`, reason=`min-rebind-interval`
  - sig=`pk:id`, reason=`hot-sig:pk:id:scans=0`
  - sig=`and+eq:tenant_id+range:ts`, reason=`min-rebind-interval`
  - sig=`and+eq:tenant_id+range:ts`, reason=`hot-sig:and+eq:tenant_id+range:ts:scans=9`
  - sig=`and+eq:tenant_id+eq:status+eq:tag+ge:ts`, reason=`hot-sig:and+eq:tenant_id+eq:status+eq:tag+ge:ts:scans=11`
  - sig=`and+range:ts+ge:amount`, reason=`hot-sig:and+range:ts+ge:amount:scans=63`
  - sig=`and+eq:tenant_id+range:ts`, reason=`hot-sig:and+eq:tenant_id+range:ts:scans=29`
- **代表性运行（run 1）索引建删抖动统计（churn）**：`{"tenant_id:hash": 134, "amount:crack": 22}`

### 分阶段索引内存曲线（run 1）

| Phase | Segments | Delta Rows | Data Mem (MB) | Index Mem (MB) | Index/Data Ratio | Rebinds | Index Hits | ZoneMap Excludes |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `phase1` | 42 | 1800 | 124.67 | 9.16 | 7.35% | 5 | 7995 | 389859 |
| `phase2` | 49 | 20900 | 146.56 | 12.54 | 8.56% | 6 | 278039 | 652722 |
| `phase3` | 51 | 7200 | 151.94 | 4.89 | 3.22% | 7 | 284099 | 785022 |
| `phase4` | 55 | 60700 | 166.40 | 17.15 | 10.31% | 8 | 296813 | 861894 |

### 决策日志时间线（run 1，前 20 条）

| Win | Action | Detail | Index Bytes | Budget Bytes |
|---:|---|---|---:|---:|
| 1 | `shadow-trial` | `31:tenant_id:hash` | 307392 | 19200000 |
| 1 | `rebind` | `and+eq:tenant_id+range:ts` | 168512 | 19200000 |
| 1 | `converge` | `and+eq:tenant_id+range:ts:trigger=time:conv_ms=0:window_queries=13:cold_scan_ms=1.399` | 168512 | 19200000 |
| 2 | `shadow-trial` | `31:amount:crack` | 440176 | 19200000 |
| 2 | `rebind-rejected` | `and+range:ts+ge:amount` | 304496 | 19200000 |
| 3 | `promote` | `30:tenant_id:hash` | 864816 | 19200000 |
| 3 | `promote` | `29:tenant_id:hash` | 1425136 | 19200000 |
| 3 | `promote` | `28:tenant_id:hash` | 1985456 | 19200000 |
| 3 | `promote` | `27:tenant_id:hash` | 2545776 | 19200000 |
| 4 | `evict-cold` | `31:amount:crack` | 1348416 | 19200000 |
| 4 | `rebind` | `pk:id` | 1348416 | 19200000 |
| 4 | `converge` | `pk:id:trigger=time:conv_ms=1669:window_queries=211:cold_scan_ms=1.046` | 1348416 | 19200000 |
| 5 | `promote` | `26:tenant_id:hash` | 1908736 | 19200000 |
| 5 | `promote` | `25:tenant_id:hash` | 2469056 | 19200000 |
| 5 | `promote` | `24:tenant_id:hash` | 3029376 | 19200000 |
| 5 | `promote` | `23:tenant_id:hash` | 3589696 | 19200000 |
| 5 | `rebind-rejected` | `and+eq:tenant_id+range:ts` | 2528320 | 19200000 |
| 6 | `promote` | `22:tenant_id:hash` | 3088640 | 19200000 |
| 6 | `promote` | `21:tenant_id:hash` | 3648960 | 19200000 |
| 6 | `promote` | `20:tenant_id:hash` | 4209280 | 19200000 |

## 6. 静态引擎查询计划（EXPLAIN QUERY PLAN）

### `sqlite-default-dba`

- `q1_pk`: 2 | 0 | 0 | SEARCH events USING INTEGER PRIMARY KEY (rowid=?)
- `q1_tenant_ts`: 5 | 0 | 0 | SEARCH events USING INDEX idx_tenant_ts (tenant_id=? AND ts>? AND ts<?)
- `q2_incident`: 5 | 0 | 0 | SEARCH events USING INDEX idx_tenant_ts (tenant_id=? AND ts>?)
- `q3_risk_agg`: 8 | 0 | 0 | SEARCH events USING INDEX idx_ts (ts>? AND ts<?) ; 23 | 0 | 0 | USE TEMP B-TREE FOR GROUP BY
- `q4_tag_status`: 4 | 0 | 0 | SCAN events
- `q4_status_amt`: 3 | 0 | 0 | SCAN events

### `sqlite-full-index`

- `q1_pk`: 2 | 0 | 0 | SEARCH events USING INTEGER PRIMARY KEY (rowid=?)
- `q1_tenant_ts`: 5 | 0 | 0 | SEARCH events USING INDEX idx_tenant_ts (tenant_id=? AND ts>? AND ts<?)
- `q2_incident`: 5 | 0 | 0 | SEARCH events USING INDEX idx_tenant_status_tag (tenant_id=? AND status=? AND tag=?) ; 29 | 0 | 0 | USE TEMP B-TREE FOR ORDER BY
- `q3_risk_agg`: 8 | 0 | 0 | SEARCH events USING INDEX idx_status_amount (status=? AND amount>?)
- `q4_tag_status`: 4 | 0 | 0 | SEARCH events USING COVERING INDEX idx_tag_status (tag=? AND status=?)
- `q4_status_amt`: 3 | 0 | 0 | SEARCH events USING COVERING INDEX idx_status_amount (status=? AND amount>? AND amount<?)

### `turso-wal-default-dba`

- `q1_pk`: 1 | 0 | 0 | SEARCH events USING INTEGER PRIMARY KEY (rowid=?)
- `q1_tenant_ts`: 1 | 0 | 0 | SEARCH events USING INDEX idx_tenant_ts (tenant_id=? AND ts<=? AND ts>=?)
- `q2_incident`: 1 | 0 | 0 | SEARCH events USING INDEX idx_tenant_ts (tenant_id=? AND ts>=?)
- `q3_risk_agg`: 1 | 0 | 0 | SEARCH events USING INDEX idx_ts (ts>=? AND ts<=?) ; 4 | 0 | 0 | USE SORTER FOR GROUP BY
- `q4_tag_status`: 1 | 0 | 0 | SCAN events
- `q4_status_amt`: 1 | 0 | 0 | SCAN events

### `turso-wal-full-index`

- `q1_pk`: 1 | 0 | 0 | SEARCH events USING INTEGER PRIMARY KEY (rowid=?)
- `q1_tenant_ts`: 1 | 0 | 0 | SEARCH events USING INDEX idx_tenant_ts (tenant_id=? AND ts<=? AND ts>=?)
- `q2_incident`: 1 | 0 | 0 | SEARCH events USING INDEX idx_tenant_ts (tenant_id=? AND ts>=?)
- `q3_risk_agg`: 1 | 0 | 0 | SEARCH events USING INDEX idx_status_amount (status=?) ; 4 | 0 | 0 | USE SORTER FOR GROUP BY
- `q4_tag_status`: 1 | 0 | 0 | SEARCH events USING COVERING INDEX idx_tag_status (tag=? AND status=?)
- `q4_status_amt`: 1 | 0 | 0 | SEARCH events USING COVERING INDEX idx_status_amount (status=? AND amount>=? AND amount<=?)



## 7. 逐阶段输赢边界（v2 全规模实测，覆盖上文自动生成的 v1 结论）

本次为 **2,000,000 行** 装载 + 追加写，8 个配置各 **5** 次。各阶段计时窗口为 `--phase-secs 15`（full 默认是 60s；8 配置 × 5 次若用 60s，Turso MVCC 装载本身约 72s/次，总时长会再放大）。所有配置使用同一数据集与种子，跨引擎四阶段抽样校验和一致（unique=1）。

| 阶段 / 维度 | 领先方 | 落后方 | 实测依据 |
|---|---|---|---|
| 装载 2M 行 | **adaptive-db** 0.80s | SQLite Default-DBA 12.14s；Turso WAL Default-DBA 21.40s；Turso MVCC 71.88s；SQLite Full-Index 65.32s | 原生 C11 列存批量装载。adaptive-db 仍是内存引擎，磁盘占用记为 0，和 WAL 文件模式不完全对等。 |
| P1 常规热点查询 P99 | **SQLite Default-DBA** 0.138ms，Turso WAL Default-DBA 0.437ms | **adaptive-db** 0.794ms（0.77–2.48） | P1 仍慢于两个 Default-DBA：`Q1_PK` / `Q1_TENANT_TS` 走进程间行协议，单次往返常数高于进程内 B-Tree。r4 的 P1 P99 到 2.48ms，是 5 次中的高点。 |
| P1 写入吞吐 | SQLite Default-DBA 51976 ops/s | adaptive-db 41250（0.79x）；高于 Turso WAL Default-DBA 31374（1.31x） | 原生 `INS` 快路径后，P1 写入已接近 SQLite Default-DBA，并超过 Turso WAL Default-DBA。 |
| P2 漂移查询 P99 | **adaptive-db** 1.630ms | SQLite Default-DBA 29.247ms；Turso WAL Default-DBA 24.691ms；SQLite Full-Index 14.698ms | 收敛后局部索引生效，P2 约为 SQLite Default-DBA 的 0.06x、Turso WAL Default-DBA 的 0.07x。 |
| P3 聚合 P99 | **adaptive-db** 4.768ms | SQLite Default-DBA 135.197ms；Turso WAL Default-DBA 155.587ms | amount cracking + 列式聚合。部分秒级桶仍出现约 280–330ms 的长尾（见下）。 |
| P4 查询 P99 | **adaptive-db** 11.521ms | SQLite Default-DBA 237.486ms；Turso WAL Default-DBA 170.317ms | 但 adaptive-db 仍慢于 Full-Index：SQLite Full-Index 8.695ms，Turso WAL Full-Index 7.182ms。P4 的主要拖累是 `Q4_STATUS_AMT`（各次 P99 约 13.8–16.0ms）。 |
| P4 写入吞吐 | **adaptive-db** 20458 ops/s | SQLite Default-DBA 3354；Turso WAL Default-DBA 3715 | 约为 SQLite Default-DBA 的 6.10x、Turso WAL Default-DBA 的 5.51x。 |
| 4-Writer 并发写 | **adaptive-db** P1 184254 / P4 181119 ops/s | SQLite Default-DBA P1 68623 / P4 43334；Turso WAL Default-DBA P1 19704 / P4 18454 | 分片 Delta 追加。`insert_batch` 返回冲突重试次数，5 次运行 retries 均为 0。 |
| 峰值 RSS | SQLite Default-DBA 553MB | adaptive-db 1054MB | 见内存拆解。索引/数据峰值比中位数 10.60%（10.31%–17.18%），5 次均 ≤ 20%。 |

## 8. v2-4 根因、优化与仍未达标项

### `densify-fail` 崩溃

压测中 `adaptive_server` 退出，伴随 `[#2266] Moving pin contract failed` / `[#2341] Densify consistency contract failed: pin|panic_residual`，随后 `AdmissionRejected: concurrency-health:densify-fail`。根因在 adaptive-db 的调用方式与并发写，而不是把错误吞掉：

1. `control/specialize.aura` 把 `(mutate :rebind ...)` 放在 `(try ...)` 里。活跃的 panic checkpoint 使 densify 的 `panic_residual` 轴失败，健康状态锁存为 `densify-fail`，之后的 `vector-set!` / `hash-set!` 被拒绝。调试日志里 `mutate :rebind` 的失败返回值是 pair ` (persist-reject . "mutate:rebind aborted; topology restored") `，不是 `#t`；原先用 `(equal? rebound #t)` 判断本身没错，错在把 rebind 放进 `try`。
2. `index/builder.aura` 后台 fiber 与主线程同时改 builder 向量的 pending 计数，放大并发健康失败。已改为只由主线程累加 issued、fiber 只累加 completed。
3. 在默认 Moving compact 下，rebind 若发生在非零边界深度，会走 Moving pin 合同失败。去掉 `try`、消除 fiber 写冲突、并把原生索引构建改为同步（单 segment 构建 < 1ms）之后，`AURA_ARENA_MOVING_COMPACT=1` 的 100K smoke × 5 全部跑完，没有再出现 densify-fail。因此基准驱动**不再**默认设置 `AURA_ARENA_MOVING_COMPACT=0`。

### 性能拆解

| 项目 | 优化前（v1 smoke 报告，100K × 5） | 本次 v2 |
|---|---|---|
| 装载 | 171.00s | 100K smoke 约 0.41s；2M 全规模中位数 0.80s |
| P1 写入 | 197 ops/s | 2M 中位数 41250 ops/s |
| 4-Writer | 约 250 ops/s | 2M P1 中位数 184254 ops/s，P4 181119 ops/s |
| P1 P99 | 2781.648ms | 2M 中位数 0.794ms |
| P2 P99 | 3671.600ms | 2M 中位数 1.630ms |
| P3 P99 | 780.734ms | 2M 中位数 4.768ms |
| P4 P99 | 5210.367ms | 2M 中位数 11.521ms |
| RSS | 440.7MB（100K） | 2M 中位数 1053.8MB |

针对性改动：Delta 扫描补 ZoneMap 裁剪；`Q3_RISK_AGG` / `Q4_STATUS_AMT` 使用已有 amount cracking；影子校验改为只读 Top-16，避免为校验物化大结果；预算淘汰保护同一窗口仍活跃的列，单次决策最多新建 4 个索引，降低一次查询里同步建几十个 segment 索引的尖峰；观测窗口默认 100，`min-rebind-interval` 为 2s。

收敛计时原先会把 P1 里 `pk:id` 与 `tenant_ts` 的短暂优势交替算进下一次阶段漂移，smoke 上出现约 15s 的假收敛时间。现在若已提交签名重新成为窗口主导，就清掉这次漂移时钟。修正后 100K smoke 的阶段切换收敛为 59–467ms。2M 全规模里，从 `pk:id` 切到 incident 签名仍有 4654ms（r2）和 4558ms（r5），P4 回切也有一次 5436ms（r4）。**#11 的“阶段切换后 ≤ 2s”在 2M 上没有全部满足**，原因是 2M 的 P1 会把 `pk:id` 提交为当前签名，进入 P2 时要等它失去主导后再 rebind，且 2s 的最小 rebind 间隔会推迟切换。

### 内存拆解（2M）

- Aura 运行时在 `OPEN` 之后、尚未装载数据时 RSS 约 **346MB**。
- 装载 2M 行后 RSS 约 **416MB**，其中数据面统计 **96MB**（约 48 字节/行），索引 0。
- 跑完四阶段后峰值 RSS 中位数 **1054MB**。run 1 结束时数据面约 166MB、索引约 17MB，其余是运行期堆增长（查询结果缓冲、观测窗口回放、分配器未归还），不是列存本身。
- adaptive-db 不落盘，Disk 记 0；SQLite / Turso 是 WAL 文件。

### 仍存在的长尾

2M 的部分秒级桶 P99 到约 280–420ms，而且该秒内有上百次查询，不是单点毛刺。例如 r2 的 P3 有 4 个秒桶约 284–291ms，r5 的 P3/P4 也有约 310–418ms 的桶。阶段整体 P99 仍是 4–13ms，因为这些慢秒没有占到 1% 以上的查询，但长尾没有消失。

## 9. 复现命令

```bash
aura test
bash native/build.sh
bash bench/run_all.sh --scale full --repeat 5 --engines sqlite,turso,adaptive --out bench/results-full --phase-secs 15
python3 bench/report.py --in bench/results-full --markdown docs/benchmark.md
```

## 10. 2M 优化后复测（adaptive-db 单独 5 次，`--phase-secs 15`）

对比基线为上文 `origin/main`（ed56ffe）的 adaptive-db 2M × 5 结果。SQLite / Turso 列沿用上文同一数据集的基线中位数，本次没有重跑对手引擎。数据：`scale=full`，`seed=1`，2,000,000 行，`events_sha256=16057c8d…`。5 次运行的跨阶段抽样校验和全部一致，索引内存峰值全部 ≤ 20%。

| 指标 | 基线 ed56ffe 中位数（min–max） | 优化后中位数（min–max） |
|---|---:|---:|
| P1 P99 (ms) | 0.7945 (0.7663–2.4754) | 0.5264 (0.2470–0.9002) |
| P2 P99 (ms) | 1.6296 (1.3281–2.1836) | 1.7703 (1.5240–3.0634) |
| P3 P99 (ms) | 4.7683 (3.9706–5.5709) | 1.5018 (1.2276–3.6679) |
| P4 P99 (ms) | 11.5213 (11.0839–12.9910) | 2.9698 (2.3383–3.6500) |
| Q4_STATUS_AMT P50 (ms) | 3.2820 (3.1416–3.3196) | 0.4992 (0.4481–0.5402) |
| Q4_STATUS_AMT P99 (ms) | 14.0859 (13.8337–15.9763) | 5.6274 (4.3012–6.6471) |
| 单次运行最大收敛时间 (ms) | 4558 (1040–5436) | 837 (703–1018) |
| 索引内存峰值占比 | 10.60% (10.31%–17.18%) | 19.89% (19.82%–19.97%) |
| 峰值 RSS (MB) | 1053.84 (1013.89–1061.80) | 1200.33 (1186.50–1232.68) |

逐次优化后结果：

| run | P1 P99 | P2 P99 | P3 P99 | P4 P99 | Q4 P99 | 最大收敛 ms | 峰值索引占比 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0.6002 | 3.0634 | 3.6679 | 2.5124 | 6.0828 | 827 | 19.83% |
| 2 | 0.5264 | 1.7683 | 1.5018 | 3.6500 | 5.2990 | 703 | 19.97% |
| 3 | 0.9002 | 1.5240 | 3.3527 | 2.3383 | 4.3012 | 1018 | 19.82% |
| 4 | 0.2470 | 1.7703 | 1.2276 | 2.9698 | 5.6274 | 837 | 19.90% |
| 5 | 0.4103 | 1.8038 | 1.2940 | 3.3046 | 6.6471 | 888 | 19.89% |

结论：

- P4 P99 中位数 2.9698ms，低于 SQLite Full-Index 8.695ms 和 Turso WAL Full-Index 7.182ms。Q4_STATUS_AMT 不再退回全表扫描。
- 5 次运行的最大阶段收敛时间都 ≤ 1018ms，满足阶段切换后 ≤ 2s。
- 秒级桶长尾：只有 run 3 的 P3 第 0 秒 P99 为 50.6ms、末尾单查询 34.5ms，基线中 280–420ms 的慢秒没有再出现。
- P1 P99 中位数从 0.7945ms 降到 0.5264ms，低于基线，但仍高于 Turso WAL Default-DBA 0.437ms 和 SQLite Default-DBA 0.138ms。P1 P50 约 0.10–0.12ms，与基线相当；差距在尾部，来自进程间行协议往返和运行期停顿，本次没有消除。
- P2 P99 中位数 1.7703ms，略高于基线 1.6296ms，run 1 为 3.0634ms；仍远低于 SQLite Default-DBA 29.247ms。
- 索引内存峰值升到约 19.9%，因为保留了 amount crack 并补齐各 segment 的索引，仍在 20% 硬上限内。

改动要点：原生窗口观测改为批量回放；amount crack 按 perm 顺序保存 status 以顺序过滤；无 crack 的 status+amount 扫描直接读列数组；已提交签名被服务后继续补齐其索引；amount crack 不再被冷淘汰（仍受 20% 硬预算约束）；影子试验后若未索引扫描计数为 0，不再据此跳过提升；窗口内查询耗时超过时间阈值时即使查询被标记为已索引也进入 Aura 决策；漂移时钟在决策长时间空闲后清零；预算耗尽时停止逐 segment 重试。
