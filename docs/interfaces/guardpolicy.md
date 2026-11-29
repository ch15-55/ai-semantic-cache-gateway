# 领域语义策略接口

## 职责与边界

解析并预编译版本化的领域互斥规则。输入是两条问法，输出是冲突布尔值与首个命中规则组。包依赖标准库和 YAML 解码器。缓存检索、租户隔离与答案证明由 M8 负责。

## 对外接口

- [GuardMode、Pack、PropertyGroup、CompiledPack](../../internal/cache/guardpolicy/policy.go) 定义配置与查询契约。
- [默认包](../../config/semantic-guard-default.yaml) 与嵌入 YAML 同字节。外置包在启动载入，替换默认领域词组；规则按声明顺序执行。
- `version` 固定为 1。每组有唯一 `name` 和 2–64 个互斥的 `values`。正则采用 Go RE2、默认不区分大小写。可通过 `context` 约束两侧均出现的限定词。
- 缺失任一侧取值时交给模型。多选断言默认只在两侧值集相离时判冲突。`consume` 顺序消耗重叠片段，`compare_sets` 比较整个显式集合。重写按文件顺序执行。

## 禁止事项

规则只提供拒绝证据。命中授权需继续通过调用方的围栏、模型阈值与答案检查。规则名用于归因，避免放入人员、单位或业务数据。

## 变更记录

- v3.0 将领域互斥词组、歧义重写与可选错拼别名移入版本化 YAML。


## 回归夹具

生产内置策略与 [YAML 导出](../../config/semantic-guard-default.yaml)使用相同字节。15 组通用基础设施和合规互斥条件影响 `full` 模式。`generic_only` 保留结构、类型和槽位检查。历史策略只在[测试夹具](../../internal/cache/testdata/legacy-benchmark-policy.yaml)供显式回归，生产构建只嵌入其同目录下的通用默认策略。

- 2026-11-29 默认策略含 15 组，增加 `record_disposition` 以区分数据删除与去标识化。可选 `rewrites` 也可规范化已提取的动作短语。
