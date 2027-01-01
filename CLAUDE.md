# mcd_project 改动规矩

本仓库 AGENTS.md 中的条款对 Claude 同样生效；修改 `mcd_project/` 必须遵守以下三条硬规矩：

1. **局部 import 必须与函数体内实际调用逐一核对**：新增/修改函数内局部 import 时，逐个核对函数体（含所有分支/重试/异常分支）实际用到的名字。严禁只加 import 不核对（历史事故：`_set_proxy_meta` 漏 `get_proxy_exit` import → 线上 NameError 500）。
2. **发版后必须打真实请求冒烟**：`systemctl active` 不算完；重启 `mcd-server` 后必须真实调用受影响接口，确认 HTTP 200 / 字段正确，并查日志无 `NameError` / `Traceback` / 500。
3. **改完必须自检**：跑 `python3 -m pyflakes <改动文件>`，没有 pyflakes 至少 `python3 -m py_compile` + import 级自检（生产用 `/home/pi/venv/python3-forcrawl/bin/python`）；NameError/未定义变量这类最低级错误不许带到线上。

完整说明见仓库根目录 `AGENTS.md`。
