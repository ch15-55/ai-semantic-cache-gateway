# L3 语义复用工程候选入口

状态：**NOT_ACCEPTED（正式性能及部署验收）**。当前候选为 `l3-semantic-reuse-20261112`；新构建的正式性能、运行资源及停止时延验收仍为 pending。受控 Mock 结果见 [L3 命中率报告](../../docs/experiments/l3-semantic-hit-20261112.md)，不转移 B24/DG22＋P 历史成绩。`online_epochs` 不包含在本源集中。默认候选配置为 `config/config.final.acceptance.yaml`，完整 L1/L2/L3 缓存开启；前缀亲和与上游重叠按历史受测配置关闭。

## 构建及身份

依赖 Windows/Linux amd64 的正式 Go **1.27.x（patch ≥4）**、Python 3.13/3.14；拒绝 prerelease、devel、未知版本格式及其他 minor。Go 最低版本及依赖校验固定在根目录 `go.mod`/`go.sum`。从仓库根运行：

```sh
python deploy/final/build.py --output output/final-build
```

输出目录必须全新。构建版本与收据 candidate 均为 `l3-semantic-reuse-20261112`。收据绑定生产源码、脱敏配置、工具链版本、目标、构建参数及两份二进制 SHA256，`historical_performance_transfer=false`。无 Git 元数据仍可构建；不使用 Go overlay 或本机未提交文件。配置文件为合法 JSON/YAML，演示密钥只用于回环本地部署。

## 本地完整依赖部署

准备外部资产目录，按 [assets.json](assets.json) 的相对结构放置 Qdrant 1.15.1、llama.cpp b11175、两份指定 GGUF，以及 llama 分发包的33份 DLL。`--assets` 不依赖某台机器的固定路径。清单包含全部字节哈希与固定下载来源；两个公开 GGUF 文件的元数据 SHA256/大小均与历史资产相同，不推定原始下载行为。程序不自动下载或替换资产。Qdrant/llama 的其他版本或 TEI 服务不能复用历史成绩。

```sh
python deploy/final/local_stack.py --assets <asset-directory> --build output/final-build --output output/local-run
```

默认只显示参数。资源和预算准入后加 `--run` 才启动真实 Qdrant、CPU embedding/reranker、快慢 Mock 和网关；`--direct` 只启动两台 Mock，作为不经过网关的 D。输出目录必须全新；不同臂独立启动，不共享活跃数据库。固定端口冲突会拒绝启动，不停止其他服务。

G 地址 `http://127.0.0.1:18090/v1/chat/completions`，D 地址为 `19001`、`19002` 两端口的同一路由。模型 `DeepSeek33BV3`；业务演示密钥 `sk-final-demo`，管理密钥 `sk-final-admin-demo`。这些名称对应 Mock，不表示部署了同名真实生成模型。启动执行真实512维 embedding探测与独立 Qdrant collection创建。

Ctrl+C 触发自有独立控制台的中断链；总收尾截止40秒，记录信号、强制退出与退出时刻。关闭收据首次写入后保留，重复close不覆盖。退出不表示业务已排空；真实停止时延及停止控制部署验收仍为 **NOT_RUN**。

## 验证与复现

```sh
go build -p 1 -mod=readonly ./...
go test -p 1 -mod=readonly ./... -count=1
python -m unittest discover -s deploy/final -p test_entrypoints.py -v
```

Windows race 使用 GCC16.2 UCRT 工具链，工具链根路径需为无空格 ASCII 路径；可为自有现有分发目录创建 junction，无须复制大文件。仅为 race 测试映像关闭 dynamicbase/highentropy 并指定基址，避开 TSAN 高地址映射失败；交付网关不使用这些参数，系统策略不改。依据：[Go runtime/race #46099](https://github.com/golang/go/issues/46099)。

```powershell
pwsh -File deploy/final/race.ps1 -ToolchainRoot <ascii-gcc16-root>
```

早先 GCC8 DLL 装载失败、中文 GCC16 链接失败、TSAN error87 和10ms测试夹具未到达向量屏障的失败全部保留。夹具将超时预算改为500ms，使 race 仪表能到达被测取消屏障；未修改生产算法或正式性能门。

[原生 AIPerf 0.13.0 入口](../../tools/final_acceptance/README.md)含冻结48000条输入和直接依赖、完整版本快照；该profile入口不替代正式资源/完整性/停止控制器。

## 固定比较与回退

```sh
python deploy/final/rollback.py <new-outside-directory>
```

只在一个全新的独立目录恢复 B24 比较源，按 [B24回退清单](../../docs/releases/b24/rollback.json)校验资产；不覆盖本候选目录。B24 的原始46文件 seal 保留。历史 DG22＋P 的生产133项冻结输入和 P overlay 来源见 [恢复收据](../../docs/releases/final-engineering-20261106/recovery.json)。历史源码一致不能把历史性能成绩转移给新二进制。
