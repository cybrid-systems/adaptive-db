# adaptive-db Benchmark Framework (W0-2)

公平、可复现、不做草人的 4 阶段多租户漂移负载基准测试套件，覆盖 SQLite（3 档）、Turso WAL（3 档）、Turso MVCC（`BEGIN CONCURRENT`）及 adaptive-db。

## 环境依赖与 Turso 检测/降级

- Python 3.11+（自带 `sqlite3`）
- Turso 适配器：

```bash
pip install pyturso
# 或使用 uv:
uv venv .venv && uv pip install --python .venv/bin/python pyturso
```

启动 `turso_baseline.py` 时会自动执行 `import turso` 并记录 `SELECT turso_version()` 与 `pyturso` 包版本：
- 若未安装 Turso 且未传 `--allow-missing-turso`，脚本会打印安装命令并以非零状态退出；
- 若显式传入 `--allow-missing-turso`，脚本会在输出目录写入 `*_not_run.json` 标记 `status: "not run"` 及原因，**绝不用 SQLite 结果代替 Turso**。

## 复现命令

### 1. 生成确定性数据（100K 冒烟 / 2M 完整）

```bash
python3 bench/gen_data.py --scale smoke --seed 1 --out bench/results/data
# 完整规模（2M 行）：
python3 bench/gen_data.py --scale full --seed 1 --out bench/results/data_full
```

### 2. 运行 SQLite 与 Turso 全部对照档位

```bash
for p in default-dba full-index pk-only; do
  python3 bench/sqlite_baseline.py --profile $p --scale smoke --seed 1 --repeat 5 --out bench/results
  python3 bench/turso_baseline.py --profile $p --journal wal --scale smoke --seed 1 --repeat 5 --out bench/results
done
python3 bench/turso_baseline.py --profile default-dba --journal mvcc --scale smoke --seed 1 --repeat 5 --out bench/results
```

### 3. 汇总报告（CSV + Markdown + 跨引擎校验和一致性检查）

```bash
python3 bench/report.py --in bench/results
```

## 落盘段 + LRU 块缓存 2M 公平对标

落盘不可变 `.seg` 列存、固定上限 LRU 块缓存与 WAL checkpoint/冷启动恢复的 2M 行对比（adaptive-db 64MB/8MB、SQLite 与 Turso full-index，NORMAL/FULL）见 [disk_cache_benchmark.md](disk_cache_benchmark.md)。
