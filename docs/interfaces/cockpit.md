# M18 现场压测指挥台

## 职责与边界

`tools/cockpit/` 是独立 Go 进程，提供预检、评审配置、轨迹发压、实时监控、批次历史与证据导出。网关接口、缓存、调度及指标由 `cmd/gateway` 与 `internal/` 实现。

## 对外接口

通过 Cockpit 的本地 HTTP 页面操作。客户端用首正文至末正文的时间窗，经网关共用的 Token 间隔函数计算客户端 TPOT。构建目标为 `./tools/cockpit`。运行参数、配置模板与现场入口见 [启动说明](../../COCKPIT-START.md) 和 [工具说明](../../tools/cockpit/README.md)。

`集群与预算` 页通过 `GET /api/v3/overview` 查看聚合遥测，通过 `GET /api/v3/budget` 刷新账本。仅回环监听上的本机访问可调用这组接口的预算读取与在线控制。服务启动前用 `COCKPIT_GATEWAY_URL` 固定目标，用 `COCKPIT_GATEWAY_ADMIN_TOKEN` 配置网关管理密钥。该密钥与已有的 Cockpit 写操作登录令牌分开。远程网关控制目标使用 HTTPS。

`POST /api/v3/invalidate-tags` 接收 `tags` 和 `tenant`。省略租户时使用可选的启动环境变量 `COCKPIT_GATEWAY_TENANT`，其余租户约束由网关处理。`POST /api/v3/config/reload` 接收 `{"patch":{...},"validate_only":true}`，预校验保持配置代次。写入错误响应沿用网关 HTTP 状态和经脱敏的 JSON 回执。

## 禁止事项

保持评审预设、指标解释和导出证据与实际发压配置一致。上游鉴权值按 Cockpit 脱敏规则处理。

## 变更记录

- 2026-11-27 正式合并工作区纳入 Cockpit 与双平台启动入口。
- 2026-11-28 增加 v3 全景、租户账本、标签失效与配置热更新。
