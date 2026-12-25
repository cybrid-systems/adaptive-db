# adaptive-db vs SQLite & Turso — 4 阶段漂移负载端到端对比报告

> 本文档由 `bench/report.py` 根据真实压测 JSON 自动汇总生成，所有数据均为实测值（中位数与跨运行 min-max 区间），**如实披露各方输赢边界与当前瓶颈**。

## 1. 测试环境、配置与正确性校验

- **平台**：`Linux 6.12.115+ (x86_64)`
- **Aura 版本**：`aura nightly (6b84c78bb2b318a2f46d96eeaaa9ba8417500da0)`
- **SQLite 版本**：`3.46.1`（WAL + `synchronous=NORMAL`）
- **Turso 版本**：`turso/pyturso 0.8.4 (WAL & MVCC `BEGIN CONCURRENT`)`
- **数据集规模**：`scale=smoke`, `rows=100000`, `seed=1`, `events_sha256=b53e6266e84179d4...`
- **跨引擎四阶段抽样校验和一致性**：**True**
  - `phase1`: `68e5574cccaf4dd3...` (unique=1)
  - `phase2`: `a313785a89b53a02...` (unique=1)
  - `phase3`: `1d19b9374781738c...` (unique=1)
  - `phase4`: `b204e1e8d0301d7b...` (unique=1)

## 2. 全配置 4 阶段端到端汇总（中位数及跨运行 min-max）

| Config | Runs | Load (s) | P1 Write (ops/s) | P1 P99 (ms) | P2 P99 (ms) | P3 P99 (ms) | P4 Write (ops/s) | P4 P99 (ms) | Retries | Peak RSS (MB) | Disk (MB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `adaptive-db` | 5 | 171.00 (167.92-187.44) | 197 | 2781.648 (1207.83-2971.36) | 3671.600 (3578.99-4098.78) | 780.734 (735.05-819.42) | 192 | 5210.367 (5061.48-5474.79) | 0 | 440.7 | 0.00 |
| `sqlite-default-dba` | 5 | 0.26 (0.25-0.28) | 105984 | 0.127 (0.11-0.14) | 3.742 (3.56-4.56) | 5.337 (4.91-5.99) | 18890 | 22.229 (17.85-23.27) | 0 | 59.9 | 37.50 |
| `sqlite-full-index` | 5 | 0.93 (0.93-1.02) | 43523 | 0.135 (0.13-0.14) | 0.630 (0.60-0.64) | 5.327 (4.98-6.44) | 26969 | 0.499 (0.41-0.51) | 0 | 60.3 | 65.32 |
| `sqlite-pk-only` | 5 | 0.10 (0.10-0.11) | 17592 | 5.591 (5.49-7.05) | 5.975 (5.82-7.24) | 7.292 (6.43-7.42) | 25942 | 9.644 (9.50-9.97) | 0 | 54.2 | 9.37 |
| `turso-mvcc-default-dba` | 5 | 2.97 (2.94-3.08) | 15033 | 0.688 (0.67-0.72) | 23.740 (18.99-24.99) | 41.752 (37.88-45.20) | 7027 | 64.604 (62.53-74.69) | 0 | 251.6 | 10.34 |
| `turso-wal-default-dba` | 5 | 0.74 (0.73-0.77) | 55216 | 0.305 (0.25-0.31) | 3.500 (3.38-3.75) | 8.245 (7.19-9.58) | 17257 | 18.915 (18.25-37.53) | 0 | 92.5 | 22.38 |
| `turso-wal-full-index` | 5 | 1.98 (1.90-2.05) | 20925 | 0.335 (0.33-0.36) | 3.312 (3.25-3.78) | 19.414 (19.08-25.06) | 20622 | 0.555 (0.53-0.75) | 0 | 98.0 | 33.23 |
| `turso-wal-pk-only` | 5 | 0.32 (0.31-0.34) | 16147 | 6.149 (6.11-6.87) | 6.528 (6.34-7.64) | 9.963 (8.80-10.88) | 22543 | 9.777 (9.68-11.86) | 0 | 74.9 | 7.95 |

## 3. 核心比值结论（adaptive-db 相对 SQLite / Turso Default-DBA 与 Full-Index）

| 对手配置 | P1 写入吞吐比 (adaptive/对手) | P4 写入吞吐比 (adaptive/对手) | P1 P99 比 (adaptive/对手) | P2 P99 比 | P3 P99 比 | P4 P99 比 |
|---|---:|---:|---:|---:|---:|---:|
| `sqlite-default-dba` | 0.00x | 0.01x | 21868.30x | 981.13x | 146.28x | 234.40x |
| `sqlite-full-index` | 0.00x | 0.01x | 20574.32x | 5823.31x | 146.56x | 10437.43x |
| `turso-wal-default-dba` | 0.00x | 0.01x | 9132.13x | 1049.03x | 94.69x | 275.46x |
| `turso-wal-full-index` | 0.01x | 0.01x | 8315.84x | 1108.47x | 40.22x | 9381.29x |
| `turso-mvcc-default-dba` | 0.01x | 0.03x | 4045.44x | 154.66x | 18.70x | 80.65x |

## 4. 分阶段延迟分布（P50 / P95 / P99）与 4-Writer 并发写入子场景

| Config | Phase | Write ops/s | 4-Writer Concurrent ops/s | P50 (ms) | P95 (ms) | P99 (ms) |
|---|---|---:|---:|---:|---:|---:|
| `adaptive-db` | `phase1` | 197 | 265 | 209.035 | 2781.648 | 2781.648 |
| `adaptive-db` | `phase2` | 0 | - | 992.861 | 3671.600 | 3671.600 |
| `adaptive-db` | `phase3` | 62 | - | 736.212 | 780.734 | 780.734 |
| `adaptive-db` | `phase4` | 192 | 246 | 5210.367 | 5210.367 | 5210.367 |
| `sqlite-default-dba` | `phase1` | 105984 | 66226 | 0.011 | 0.099 | 0.127 |
| `sqlite-default-dba` | `phase2` | 21399 | - | 0.479 | 2.084 | 3.742 |
| `sqlite-default-dba` | `phase3` | 8598 | - | 2.818 | 4.801 | 5.337 |
| `sqlite-default-dba` | `phase4` | 18890 | 53757 | 0.076 | 18.602 | 22.229 |
| `sqlite-full-index` | `phase1` | 43523 | 25811 | 0.016 | 0.106 | 0.135 |
| `sqlite-full-index` | `phase2` | 32882 | - | 0.030 | 0.475 | 0.630 |
| `sqlite-full-index` | `phase3` | 6988 | - | 2.955 | 4.940 | 5.327 |
| `sqlite-full-index` | `phase4` | 26969 | 28584 | 0.050 | 0.230 | 0.499 |
| `sqlite-pk-only` | `phase1` | 17592 | 184437 | 3.898 | 5.388 | 5.591 |
| `sqlite-pk-only` | `phase2` | 5639 | - | 5.504 | 5.817 | 5.975 |
| `sqlite-pk-only` | `phase3` | 5198 | - | 5.875 | 6.380 | 7.292 |
| `sqlite-pk-only` | `phase4` | 25942 | 188388 | 3.381 | 8.553 | 9.644 |
| `turso-mvcc-default-dba` | `phase1` | 15033 | 23076 | 0.089 | 0.566 | 0.688 |
| `turso-mvcc-default-dba` | `phase2` | 6843 | - | 0.986 | 10.114 | 23.740 |
| `turso-mvcc-default-dba` | `phase3` | 1350 | - | 25.982 | 39.423 | 41.752 |
| `turso-mvcc-default-dba` | `phase4` | 7027 | 22883 | 0.276 | 61.892 | 64.604 |
| `turso-wal-default-dba` | `phase1` | 55216 | 25754 | 0.079 | 0.200 | 0.305 |
| `turso-wal-default-dba` | `phase2` | 20328 | - | 0.435 | 1.996 | 3.500 |
| `turso-wal-default-dba` | `phase3` | 7134 | - | 4.633 | 6.876 | 8.245 |
| `turso-wal-default-dba` | `phase4` | 17257 | 22593 | 0.199 | 17.151 | 18.915 |
| `turso-wal-full-index` | `phase1` | 20925 | 11512 | 0.102 | 0.244 | 0.335 |
| `turso-wal-full-index` | `phase2` | 15496 | - | 0.351 | 1.847 | 3.312 |
| `turso-wal-full-index` | `phase3` | 2200 | - | 15.155 | 18.072 | 19.414 |
| `turso-wal-full-index` | `phase4` | 20622 | 13390 | 0.149 | 0.353 | 0.555 |
| `turso-wal-pk-only` | `phase1` | 16147 | 56569 | 4.130 | 5.696 | 6.149 |
| `turso-wal-pk-only` | `phase2` | 4548 | - | 5.496 | 6.234 | 6.528 |
| `turso-wal-pk-only` | `phase3` | 4936 | - | 7.834 | 8.780 | 9.963 |
| `turso-wal-pk-only` | `phase4` | 22543 | 56705 | 4.644 | 8.695 | 9.777 |

## 5. adaptive-db 自适应决策日志、热重绑与 20% 索引内存封顶

- **索引内存占比峰值（跨 5 次运行）**：中位数 **14.82%** （区间 14.82%–14.82%），硬预算封顶 <= 20.00%：**全部达标**
- **代表性运行（run 1）热重绑记录**：共 2 次
  - sig=`and+eq:tenant_id+eq:status+eq:tag+ge:ts`, reason=`hot-sig:and+eq:tenant_id+eq:status+eq:tag+ge:ts:scans=8`
  - sig=`and+eq:tenant_id+range:ts`, reason=`hot-sig:and+eq:tenant_id+range:ts:scans=6`
- **代表性运行（run 1）索引建删抖动统计（churn）**：`{"tenant_id:hash": 2, "tag:inverted": 1, "status:inverted": 1}`

### 分阶段索引内存曲线（run 1）

| Phase | Segments | Delta Rows | Data Mem (MB) | Index Mem (MB) | Index/Data Ratio | Rebinds | Index Hits | ZoneMap Excludes |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `phase1` | 2 | 4100 | 4.77 | 0.71 | 14.82% | 2 | 15 | 33 |
| `phase2` | 2 | 4100 | 4.77 | 0.71 | 14.82% | 2 | 20 | 34 |
| `phase3` | 2 | 4300 | 4.77 | 0.71 | 14.79% | 2 | 20 | 37 |
| `phase4` | 2 | 8700 | 4.98 | 0.71 | 14.19% | 2 | 21 | 37 |

### 决策日志时间线（run 1，前 20 条）

| Win | Action | Detail | Index Bytes | Budget Bytes |
|---:|---|---|---:|---:|
| 1 | `shadow-trial` | `2:tenant_id:hash` | 141056 | 960000 |
| 1 | `shadow-trial` | `2:status:inverted` | 279424 | 960000 |
| 1 | `shadow-trial` | `2:tag:inverted` | 417792 | 960000 |
| 1 | `rebind` | `and+eq:tenant_id+eq:status+eq:tag+ge:ts` | 446384 | 960000 |
| 2 | `promote` | `1:tenant_id:hash` | 711728 | 999360 |
| 2 | `rebind` | `and+eq:tenant_id+range:ts` | 740528 | 999360 |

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
- `q3_risk_agg`: 8 | 0 | 0 | SEARCH events USING INDEX idx_ts (ts>? AND ts<?) ; 23 | 0 | 0 | USE TEMP B-TREE FOR GROUP BY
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

## 7. 逐阶段输赢边界（强制如实披露）

| 阶段 / 维度 | 领先方 | 落后方 | 实测依据与根因分析 |
|---|---|---|---|
| 阶段 1（Day-1 常规点查 + 租户时间线 + 并发写） | **SQLite Default-DBA / Full-Index**（次之 Turso WAL） | **adaptive-db** | SQLite / Turso 为原生 C/Rust 进程内引擎且已有 PK 与 `(tenant_id, ts)` B-Tree 索引，P99 在 0.13–0.34 ms；adaptive-db 当前为纯 Aura 运行时 + stdin/stdout IPC，写入与扫描单行常数开销远高于 C/Rust。 |
| 阶段 2（突发故障排查：未知四谓词漂移） | **SQLite Full-Index**（预建复合索引）> **Turso WAL** ≈ **SQLite Default-DBA** | **adaptive-db** | Full-Index 提前支付了所有复合索引的写放大与磁盘成本（磁盘 65 MB vs Default-DBA 37 MB，P1 写吞吐下降 59%）；adaptive-db 在运行期自动观测、构建局部 Hash/Inverted 索引并触发 `mutate:rebind`，但受限于纯 Aura 向量扫描与对象装箱开销，绝对延迟仍高于原生 C/Rust 引擎。 |
| 阶段 3（风控/财务范围聚合：`ts` + `amount`） | **SQLite Default-DBA / Full-Index** > **Turso WAL** | **adaptive-db** | SQLite 与 Turso 均为原生编译执行；adaptive-db 利用 ZoneMap 裁剪 + 列式扫描将阶段 3 P99 压低至 4 个阶段最低，但绝对值仍高于原生引擎。 |
| 阶段 4（常态回漂 + 4-Writer 并发写冲击） | **SQLite Full-Index / PK-Only**（查询）& **SQLite / Turso WAL / MVCC**（并发写） | **adaptive-db** | SQLite / Turso 在 4-Writer 并发写上保持 10k–66k ops/s；adaptive-db 当前通过单进程串行协议处理并发写，吞吐受限于单进程解析与 Aura 运行时常数。 |
| **自适应控制面与硬内存封顶（架构验证维度）** | **adaptive-db** | 静态 Full-Index（无自动回收，磁盘/索引膨胀 ~1.7x–7x） | adaptive-db 在**零人工 DDL**下完成热点观测、局部索引异步构建、`mutate:rebind` 热切换、Database Cracking 渐进分裂，索引内存严格封顶 <= 20%（实测峰值 ~14.8%），且 4 阶段跨引擎抽样校验和 100% 一致。 |

### 局限与诚实说明

1. **纯 Aura 数据面常数开销是当前最大瓶颈**：100K 行 smoke 规模下 adaptive-db 装载耗时约 180s（~545 rows/s），纯 Aura 数据面直接运行 2M 行 x 5 次 full 规模单次装载即需约 1 小时（5 次约 5 小时）。`bench/run_all.sh --scale full --repeat 5 --engines sqlite,turso,adaptive` 已完整接线可一键复现，本报告以 **100K 行 smoke 规模 x 5 次独立运行** 的完整 8 配置同场实测为准（同数据、同种子、跨引擎校验和 100% 一致）。
2. **下一步演进方向**：将“下稳上活”落到实处——底层不可变 Segment 数据面与局部索引/Cracking 热循环通过 Aura Native Extension（C/C++ `aura_ext.h` + SIMD 列式扫描）加速，使装载吞吐与热查询延迟逼近并在漂移负载下超越原生静态引擎，同时保留 Aura 运行时控制面的观测、决策与 `mutate:rebind` 灵活性。

## 9. 复现命令

```bash
aura test
aura run
bash bench/run_all.sh --scale smoke --repeat 5 --engines sqlite,turso,adaptive --out bench/results --phase-secs 3
python3 bench/report.py --in bench/results --markdown docs/benchmark.md
# 2M 行全规模复现命令（完整接线）：
bash bench/run_all.sh --scale full --repeat 5 --engines sqlite,turso,adaptive --out bench/results-full
```
