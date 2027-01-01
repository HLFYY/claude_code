# mcd_project 修改规矩（必须遵守）

以后改 `mcd_project` 的代码，发版前必须逐条对照下面三条，缺一条都不算完成。

1. **局部 import 行必须与函数体内实际调用逐一核对**
   - 改完函数后，逐行核对函数体里用到的每个名字：是否已在局部 import 中、是否拼写一致、是否有定义；所有分支、重试、异常路径都要覆盖。
   - 禁止“只加不核”：加了 import 不代表函数体里调用都对；删改 import 也要反查该文件所有引用。
   - 典型事故：函数体调用了 `get_proxy_exit`，局部 import 行没补，线上直接 `NameError: name 'get_proxy_exit' is not defined`。

2. **发版后必须打真实请求冒烟，不能 systemctl 看着 active 就算完**
   - 服务重启后 `systemctl is-active` 只能说明进程活着，不代表接口能跑。
   - 每次涉及接口/worker 的改动，发版后必须实际发一组真实请求（或真实走一遍对应业务链路），确认返回和关键字段正常、日志无 `NameError` / `Traceback` / 500 后再汇报完成；发现异常立即回滚或修复。

3. **改完必须跑 `python3 -m pyflakes` 或至少 import 级自检**
   - 优先运行：`python3 -m pyflakes mcd_server.py mcd_api.py login_manager.py ...`（至少覆盖本次改动文件）。
   - 若环境没有 pyflakes，至少运行 `python3 -m py_compile <改动文件>` 并做一次真实 import / 启动级自检（94 生产解释器 `/home/pi/venv/python3-forcrawl/bin/python`）。
   - `NameError`、`ImportError` 这种最低级错误不能带进线上。
