# 发布侧校验（本地门禁）

`make verify` → `scripts/verify.sh`。目标是把"在没有 CI runner、没有签名私钥、没有回退演练的情况下还能验证的东西"固化成一个可粘贴的命令。

## 覆盖项与最近一次结果

| 检查 | 命令 | 结果 |
|---|---|---|
| 格式化 | `gofmt -l hub cmd` | 空 |
| 依赖完整性 | `go mod verify` | `all modules verified` |
| 静态检查 | `go vet ./...` | exit 0 |
| 并发/竞态 | `go test -race -count=1 ./...` | 293 项通过（含新增 golden/压力/revision 用例） |
| 纯 Go 构建矩阵 | `CGO_ENABLED=0 GOOS/GOARCH go build ./...` | windows/amd64、darwin/amd64、darwin/arm64、linux/amd64、linux/arm64 全 exit 0 |
| 空白/冲突残留 | `git diff --check` | 干净 |

`make verify` 首次执行时**真实失败过一次**（新增测试文件未 gofmt），说明门禁不是装饰：它会拦住格式漂移。

## 依赖版本

`go.mod` 固定 `google.golang.org/protobuf v1.36.12`，探针二进制与全部测试都跑在该版本上；`/tmp/longbridge-hub-test.mod` 只是同版本的离线测试 modfile，不是"未锁定"。

## 仍未覆盖（需要 CI/发布流程本身）

- 在真实 CI runner 上跑同一脚本（含缓存冷启动、跨平台真实产物）。
- 产物签名与校验和分发（`scripts/build-release.sh` 已在本地生成 `SHA256SUMS`，未做签名）。
- 升级失败回退演练（DESIGN §7：先停 Reliable Collector、标未复核区间、保留旧快照）。
- 每个 HTTP 端点的 legacy golden fixture：目前只有 candlestick 订阅链路有 fixture 对照。
