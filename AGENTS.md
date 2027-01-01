# Agent 协作规范（本仓库）

## 修改 `mcd_project/` 的三条硬规矩（老板 2027-01-01 定，必须遵守）

以下三条适用于 `mcd_project/` 下的**任何代码改动**。开工前先读一遍；提交/发版前逐条自检，做不到就不许 commit/发版。

1. **局部 import 必须与函数体内实际调用逐一核对**
   - 新增/修改函数体内的局部 `import ...` 时，必须逐个对照函数体（含所有分支、重试、异常分支）实际用到的名字，确认都导入且来源正确。
   - 严禁「只加 import 不核对」：上一刀 `_set_proxy_meta` 补了 `_set_proxy_meta` 调用 `get_proxy_exit` 却漏掉函数内 import，直接线上 NameError 500，属于同类事故，禁止再犯。

2. **发版后必须打真实请求冒烟，`systemctl is-active` 不算验证**
   - 重启 `mcd-server` 后必须调用至少一个受影响路径的真实 HTTP 请求，确认返回 200 / 关键字段正确，并检查 journald / access log 无 `NameError` / `Traceback` / 500。
   - 仅看到 `systemctl status active`、进程起来了、端口在听，都不算发版完成。

3. **改完必须跑 `python3 -m pyflakes` 或至少 import 级自检**
   - 改完代码至少运行：`python3 -m pyflakes <改动文件>`；若本机没装 pyflakes，则至少运行 `python3 -m py_compile <改动文件>` 并做 import 级自检（如 `python3 -c "import mcd_server"`，注意用生产解释器 `/home/pi/venv/python3-forcrawl/bin/python`）。
   - `NameError`、未定义变量、导入错误这类最低级错误，必须在本地自检阶段拦住，不许带到线上。

> 补充：发版前遵守既有流程——`git pull` → 改动校验 → commit/push → 部署 → 真实请求冒烟；不要在 94 上直接手改代码，主源是本地 `/Users/laoz/work/claude_code`（GitHub `HLFYY/claude_code`）。
