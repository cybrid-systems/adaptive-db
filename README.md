# adaptive-db

对标 SQLite 与 Turso 的 Aura 运行时自适应数据库 MVP：Segment 局部索引 + 运行时热重绑。

SQLite 与 Turso（Rust 重写的 SQLite）的索引是静态的，只能靠人事先 `CREATE INDEX`：建少了，负载一漂移到没建索引的谓词上，就可能退化成大范围扫描甚至全表扫描；建多了，写入吞吐和空间都被拖累。adaptive-db 用 Aura 的运行时动态变换来验证另一条路：**底层数据面保持少而稳，上层索引策略和访问路径随真实负载自己演进**。

## 核心亮点

- **Segment + Delta 无锁数据面**：固定 64K 行的不可变 Segment，加一个小内存追加 Delta。写路径只追加，不就地改老数据或老索引。
- **按需局部索引**：冷 Segment 只保留极轻的 ZoneMap（min/max，可选 Bloom）；热 Segment 由后台 Fiber 异步长出 Hash / 有序区间 / 倒排索引，建好后原子指针发布。
- **读时局部裂变（Database Cracking）**：范围查询扫过热 Segment 时顺手按查询边界切分，把索引成本摊到真正被查的数据上。
- **Aura 运行时热重绑特化**：负载观测器统计高频谓词和热 Segment，用增量编译 + `mutate:rebind` 把高频复合谓词内联成专用访问路径，零停机切换、可回退。
- **硬内存预算**：索引总内存 ≤ 数据本体 20%，配合滞回与收益摊还自动回收冷索引，避免负载抖动引发建删风暴。
- **真实可信的 4 阶段漂移负载对比**：多租户 SaaS 订单 / 可观测事件表场景（Zipf 租户倾斜、真实选择率、持续与并发写入），同一份数据、同一套查询语义，SQLite、Turso 与 adaptive-db 同场。SQLite 与 Turso 各跑三档真实配置：
  - `Default-DBA`（主力真实对照）：`PRIMARY KEY(id)` + `(ts)` + `(tenant_id, ts)`，即真实工程师上线第一天会建的常规索引；
  - `Full-Index`（过度防御对照）：提前建满 4 个阶段会用到的全部复合索引，展示写放大与空间代价；
  - `PK-Only`（仅作下界参考）。
- **不削弱对手、如实披露输赢**：并发写入阶段让 Turso 以 MVCC + `BEGIN CONCURRENT` 发挥并发写强项；报告同时列出各方领先与落后的区间（含负载切换后的冷启动收敛窗口）。Arctic（OSDI '26）是底层并发内存索引原语，属于上下游参考，不参与同层对比。

## 当前状态

仓库由 `aura new package adaptive-db`（Aura 包脚手架）初始化，目前只有包模板的最小可运行入口（`greet.aura`、`main.aura`、`tests/greet_test.aura`）和完整设计文档。存储引擎、索引、观测与基准按迭代 issue 推进，见路线图。

## 快速开始

```bash
aura --version
aura test          # 运行 tests/*.aura 并与 tests/*.golden 比对
aura run           # 运行 main.aura
aura pkg lint      # 检查 [package] capabilities 声明
```

作为依赖使用：

```toml
[dependencies]
adaptive-db = { git = "https://github.com/cybrid-systems/adaptive-db", version = "^0.1" }
```

```lisp
(require "adaptive-db/greet" all:)
```

## 文档与路线图

- 设计文档：[docs/design.md](docs/design.md)
- 路线图总览：[#7](https://github.com/cybrid-systems/adaptive-db/issues/7)
- 迭代子单：[#1 W0-1](https://github.com/cybrid-systems/adaptive-db/issues/1)、[#2 W0-2](https://github.com/cybrid-systems/adaptive-db/issues/2)、[#3 W1-1](https://github.com/cybrid-systems/adaptive-db/issues/3)、[#4 W1-2](https://github.com/cybrid-systems/adaptive-db/issues/4)、[#5 W2-1](https://github.com/cybrid-systems/adaptive-db/issues/5)、[#6 W2-2](https://github.com/cybrid-systems/adaptive-db/issues/6)

## 许可证

Apache-2.0
