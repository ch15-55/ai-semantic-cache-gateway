# RouteCache Cockpit v3.0

离线发行包解压后，在根目录执行相应平台的命令，打开 `http://127.0.0.1:18099`。

```powershell
.\bin\cockpit.exe -listen 127.0.0.1:18099 -project-root . -gateway bin/gateway.exe
```

```bash
chmod +x bin/cockpit-linux-amd64 bin/gateway-linux-amd64
./bin/cockpit-linux-amd64 -listen 127.0.0.1:18099 -project-root . -gateway bin/gateway-linux-amd64
```

「拓扑与预检」提供 PPU 32K 校准和配置建议。正式演示前完成校准，留存烟测回执，选择是否应用配置。「答辩剧场」可单幕演练、连播和回看。运行回执默认写入 `cockpit-runs/`。

源码包的 Go 1.27.4 离线构建命令见[工程 README](README.md)。现场操作见[复验说明](retest/README.md)。
