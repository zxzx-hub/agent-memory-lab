# Agent Memory Lab 前端演示

这是一个独立的静态页面，不挂载到 Python API 进程中。页面通过 HTTP JSON API 调用本地 `MemoryService`，运行数据仍保存为 Markdown 文件。

## 启动

先在项目根目录启动 API：

```powershell
conda run -n memory python -m memory_lab.http_api --host 127.0.0.1 --port 8780 --root .\runtime
```

再打开另一个 PowerShell，在 `front/` 目录启动静态服务：

```powershell
cd D:\project\agent-memory-lab\front
conda run -n memory python -m http.server 5500 --bind 127.0.0.1
```

浏览器打开：<http://127.0.0.1:5500>

## 页面操作顺序

1. 点击“检查 API”。
2. 写入 3 条事件，观察第三条是否产生待处理任务。
3. 点击“运行 Worker”，执行 Consolidate Once 和候选治理。
4. 点击“读取 Context Package”，查看 Working Memory、Task Checkpoint 和长期记忆分组。
5. 点击“GC 评估”，查看当前生命周期动作。

页面中的 Tenant ID、Principal ID 会通过开发请求头传给 API，由 API 创建 `TenantContext`；它们不会放进业务请求正文。
