# 独立模型试做记录（Order #22618）

- **试做模型**：Google Gemini Pro（通过独立隔离对话上下文执行单次盲测）。
- **时间界限**：输入副本于 `2026-12-27T13:13:17Z` 准备完毕，答卷于 `2026-12-27T13:18:53Z` 收录完成。
- **盲测隔离边界**：独立子代理仅获得 `task.md` 与 `starter/` 下 5 个起始文件（`engine.py`、`test_base.py`、`sample.json`、`SEED.txt`、`README.md`），未提供 `solution/`、`tests/`、`RUBRIC.md`、`BLOCKING.md` 或任何隐藏测试用例。
- **原始答卷产物**：本目录 `engine.py`（SHA-256: `61d42c16cccaf27cba0943d0f9b0f723159fb09bd0f9251965e3ac4019f2ee82`）、`test.py`（16 项自测含随机模糊测试，全部通过）、`notes.md` 均原样保留、未作事后修改；`answer.patch` 由 `diff -u starter/engine.py trial/engine.py` 生成。
- **独立判分结果**（由根目录 `python3 verify.py --all` 实跑独立离线 Oracle `tests/oracle.py` 得出）：
  - 基础回归 `starter/test_base.py`：**8/8 PASS**
  - 独立自测 `trial/test.py`：**16/16 PASS**
  - 隐藏 42 项评测套件：**34/42 PASS（`46.65/60.00`）**（`core 11/16`、`edge 17/20`、`legacy 6/6`）
  - **真实失分归因（展现本题对强模型的真实专家级区分度）**：
    - 事件时间版本规则表连接、多输入 Watermark 对齐、Chandy-Lamport 屏障对齐与崩溃精确一次恢复、以及安全规则 GC 均全部正确通过；
    - 在 8 项涉及迟到事件路由至 `late_side_output` 的隐藏用例（`core_07`、`core_08`、`core_09`、`core_12`、`core_16`、`edge_05`、`edge_06`、`edge_09`）上，未将迟到侧输出事件计入 `stats.processed_events`，违反了守恒不变量 `stats.processed_events == emitted_outputs + dropped_events + late_events`，触发 2 项不完整阻断。
  - 综合评分：自动化行为 **46.65/60.00** + 结构化审阅 **36.00/40.00** = **82.65/100.00**（判定 `PARTIAL_FAIL_BLOCKED`，详见 `review.json`）。
- **复现命令**：`python3 verify.py --all`；原始重放日志见 `trial/replay.stdout`、`trial/replay.stderr`、`trial/replay.exit` 与 `evidence/report.json`。
