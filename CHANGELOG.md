# Changelog

## 未发布

### 修复

- **默认监听地址改为回环**。此前 `--addr` 缺省值是一个通配地址，进程一启动就把
  锁服务暴露给整个网络：同一网段任何人都能 `ListLocks` 看到全部锁的 owner 与
  `Extra`、能释放别人的锁，等于默认零鉴权裸奔。现在缺省监听 `127.0.0.1`，需要对外
  提供服务时必须显式写 `--addr`，启动日志会打印实际监听地址并区分回环/非回环，
  README 同步说明。显式传 `--addr` 仍可覆盖，行为不变。

## v0.3.2
_发布日期：2027-01-01_

- ci: workflow 改用 `go-version-file` 读取 go.mod 的 Go 版本，不再写死 1.23/1.25
- ci: workflow 增加每周 `schedule` 触发（周一 03:00 UTC），上游依赖发新版后可自动发现下游退化

## v0.3.1
_发布日期：2026-12-30_

### 修复

- 队列 payload 不再丢失：go-storage-lock 升到 v0.3.8（v0.3.2 缺「抢占过期锁时保留 Extra」修复，
  队列元素内容放在 `Extra` 里跨租约存活，导致 `TestCloudQueueLifecycle` 拿到空 payload）。
  go-storage 一并升到 v0.2.0。
- `go-storage-lock-coordination` 升到 v0.3.1（补齐 GOWORK=off 测试依赖 + redis v0.2.1）。

## v0.3.0
_发布日期：2026-12-30_

### 新增

- **协调原语端点**：`/api/v1/{semaphore,queue,once,counter,ratelimit}/...`，
  与 `storage-lock-http-api` 的 `/coordination/...` 同构（同一套语义与错误映射）。
  名字落在 `tenant/<id>/{primitive}/{name}` 之下，容量/限流参数用
  `declare` 显式声明并写进存储（多节点共用同一份结论），未声明的名字 404。
- **`acquire` 支持 `fair`**：与 HTTP API 的 `AcquireRequest.Fair` 同一实现路径
  （`NewFairLockWithOptions` + `TryLock`/`Lock`）。契约与示例见 README
  「协调原语 API」一节，端到端测试见 `coordination_test.go` / `TestCloudFairAcquire`。

### 变更

- **依赖 `go-storage-lock-coordination` v0.2.0 → v0.3.0**：协调原语端点需要
  `Semaphore.AdoptPermit` / `OnceTask.AdoptRun`（无状态服务端从凭证重建句柄），
  v0.2.0 没有这两个方法，`GOWORK=off` 构建会失败。同时带上上游队列顺序/payload
  跨租约与 `RateLimiter` 令牌饿死修复。

## v0.2.2

- 修复 SQLite DSN 分隔符写成 `(` 的 bug（会导致 WAL/busy_timeout 全部失效，
  高并发下随机 "database is locked"）。
- 修复已有查询串时并发参数被丢弃的问题。
- 加 `sqlite_test.go` 锁住这两条。

## v0.2.1

- 新增 `--remote` / `--remote-token`：接
  [go-remote-storage](https://github.com/storage-lock/go-remote-storage) 作为后端。
  优先级 remote > data > memory。
- 已在 VPS 实测完整链路：客户端 → 本服务（租户隔离）→ remote-storage → SQLite。

## v0.2.0

### 安全修复（破坏性：旧接口行为变化）

- **租户隔离此前实际不成立**。旧实现用客户端自报的 `owner_id` 加内存存储，
  所有用户共享一个命名空间，且进程重启数据全丢。现在：
  - 身份由 `HMAC(服务端主密钥, secret)` 派生，请求体里的 `tenant_id` 不被采信；
  - 所有 lock id 落库前加 `tenant/<id>/` 前缀，列表/查询/释放都按前缀限定。
- **列表接口跨租户泄露**：`handleList` 用空前缀 `ListLocks(storage, "")`，
  挂着 namespace 的 Service 会把所有租户的锁一起返回。（同时修复了
  `storage-lock-http-api` 的同款问题。）
- **限流可被绕过且会 OOM**：原实现按 `c.ClientIP()` 计数，直连客户端伪造
  `X-Forwarded-For` 即可换桶；`clients` map 只增不减，扫一遍 IP 段就爆内存。
  现在只采信受信任反代覆写的头，桶按 `lastSeen` 惰性淘汰 + 后台清理。
- 请求体上限、`DisallowUnknownFields`、单请求 recover、读写/空闲超时。

### 新增

- 免费、免注册的租户签发：`POST /api/v1/tenant`，服务端不留明文 secret。
- SQLite 持久化（WAL + busy_timeout + synchronous=FULL + txlock=immediate），
  重启后租户与锁都还在。
- 多节点就近接入：`/api/v1/endpoints` 公布共用同一存储的节点清单，
  客户端可本地测延迟选择（`client/client.py --fastest`）。
- Python 客户端 `client/client.py`：自动领取并保存 secret、后台续租、
  上下文管理器 `hold()`、401/403/409 映射成异常。
- 部署产物：`deploy/Dockerfile`、`deploy/systemd/*.service`、
  `deploy/nginx.conf`（TLS + HSTS + 覆写 XFF）、`deploy/install.sh`。

### 移除

- 去掉 gin 依赖，改用标准库 `net/http`（更少的传递依赖，也更容易审计）。

## v0.1.0

- 初始版本：基于内存存储的 REST 锁 API。
