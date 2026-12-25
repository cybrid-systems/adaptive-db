# adaptive-db v1 性能深度评估与 v2 演进路线图

> 基于 `docs/benchmark.md`（8 配置 × 5 次独立运行、100K 行 smoke 规模、4 阶段多租户漂移负载）与热点剖析数据撰写。

## 1. v1 实测性能深度评估

### 1.1 已验证的核心优势（架构与正确性）
1. **差分正确性 100% 达标**：4 阶段跨引擎抽样校验和与 SQLite 3.46.1、Turso 0.8.4（WAL & MVCC）逐字节一致。
2. **零人工 DDL 的自适应控制面跑通**：运行期自动完成热点观测、`shadow-trial`、摊销收益评估、`promote` 推广与 `mutate:rebind` 热重绑（实测 2 次热重绑、6 条决策事件、零抖动回退错误）。
3. **20% 硬内存预算严格受控**：5 次独立运行中索引内存占数据本体比例峰值稳定在 **14.82%**（<= 20.00% 硬上限），而静态 `sqlite-full-index` 磁盘膨胀达 65.32 MB（相比 Default-DBA 37.50 MB 膨胀 1.74x，相比 PK-Only 9.37 MB 膨胀 6.97x，且 P1 写入吞吐下降 59%）。

### 1.2 核心短板与量化瓶颈拆解
实测显示，当前 v1（纯 Aura 数据面 + 文本 IPC）在绝对性能上显著落后于原生 C/Rust 引擎（SQLite / Turso）：

| 维度 | adaptive-db (v1) | sqlite-default-dba | turso-wal-default-dba | 差距倍数 | 根因定位 |
|---|---:|---:|---:|---:|---|
| 100K 行装载耗时 | 171.00 s | 0.26 s | 0.74 s | 231x–658x | 纯 Aura 逐元素装箱向量写入 + stdin/stdout S-expr 文本解析 |
| P1 写入吞吐 | 197 ops/s | 105,984 ops/s | 55,216 ops/s | 280x–538x | 单进程文本 IPC 串行锁 + Aura 跨模块向量写入常数 |
| P1 P99 延迟 | 2781.6 ms | 0.127 ms | 0.305 ms | 9,100x–21,800x | `q1_tenant_ts` 返回数百行后在纯 Lisp 中全量 `list-sort` 再 `take 50` |
| P2 P99 延迟 | 3671.6 ms | 3.742 ms | 3.500 ms | ~1,000x | 多条件 `and` 仅取单个最小候选索引未做交集 + 纯 Aura 装箱回表校验 |
| P3 P99 延迟 | 780.7 ms | 5.337 ms | 8.245 ms | 95x–146x | `q3_risk_agg` 先物化全部匹配行列表再聚合，未下推到列式扫描 |
| P4 P99 延迟 | 5210.4 ms | 22.229 ms | 18.915 ms | 234x–275x | `q4_status_amt` 仅需 `COUNT(*)` 却物化数千条 6 元组行列表；`q4_tag_status` 全量 `list-sort` |
| 峰值 RSS | 440.7 MB | 59.9 MB | 92.5 MB | 4.8x–7.4x | Aura 装箱值（每元素 16B+）+ 临时行列表 GC 压力 |

### 1.3 四大根因总结
1. **数据面缺少原生定型列存（最大瓶颈，占 ~95% 开销）**：不可变 Segment 的 6 列本身是定长 `int64` / 字典编码 `int32`，但当前存放在 Aura 通用装箱 `vector` 中，跨模块读写无法享受 SIMD 与连续紧凑内存布局。
2. **查询算子未下推（COUNT / GROUP BY / TOP-K）与单索引无交集**：聚合与 Top-K 查询在引擎外部用纯 Lisp 构造海量临时列表并全量归并排序；`index/local.aura` 对多谓词 `and` 仅选最小单索引，未对两个已建索引做有序交集。
3. **观测窗口与冷启动窗口耦合**：纯计数窗口（`window_size=20`）在慢扫描期需要等待数十秒才触发第一次决策；应升级为“计数 OR 累计扫描耗时”双阈值触发。
4. **文本 IPC 序列化与单锁并发写瓶颈**：`adaptive_server.aura` 通过 stdin/stdout 文本协议串行处理 4-Writer 并发写入，无法释放并发写吞吐。

---

## 2. v2 演进路线图（落定“下稳上活”）

核心原则：**底层不可变 Segment 数据面与局部索引热循环用 C11 Native Extension（`aura_ext.h` ABI 1，参考 `cybrid-systems/aura-pg/native`）实现零装箱紧凑列存与 SIMD/原生扫描，保留纯 Aura 回退；上层自适应控制面（观测、决策、20% 硬预算 GC、`mutate:rebind` 热重绑）继续留在 Aura 运行时中。**

| 迭代 | 内容 | 核心量化目标 | 依赖 |
|---|---|---|---|
| **v2-1** | 查询下推（`db-count` / `db-agg-status` / 有界 `TOP-K`）+ 多索引有序倒排交集 | 纯 Aura 下 `q1_tenant_ts` / `q4_status_amt` / `q4_tag_status` / `q3_risk_agg` 延迟下降 ≥ 3x–10x，零行为回退 | 无 |
| **v2-2** | C11 Native Data Plane（`native/adb_ext.c`）：紧凑列存 Segment + ZoneMap + 原生批量装载与列式过滤扫描 | 100K 行装载 < 0.5s（提升 > 300x），2M 行装载 < 10s，峰值 RSS 下降 > 50% | v2-1 |
| **v2-3** | Native 局部索引（Hash / Inverted）与 Database Cracking 加速 + 20% 预算/GC 协同 | 阶段 2/3 收敛后 P99 逼近或优于 SQLite/Turso Default-DBA（目标 < 3 ms） | v2-2 |
| **v2-4** | 控制面增强（时间+计数双阈值观测窗口）+ 低开销压测驱动与并发 Delta 写路径 | 阶段切换后收敛时间 ≤ 1–2s，4-Writer 并发写吞吐提升 > 50x | v2-3 |
| **v2-5** | 2M 行全规模（`--scale full --repeat 5`）SQLite + Turso vs adaptive-db v2 端到端对比复测与报告更新 | 完整 2M 行 × 5 次全配置实测通过，更新 `docs/benchmark.md` 输赢边界表 | v2-4 |
