// 云端的协调原语端点：信号量 / 队列 / 单次任务 / 计数器 / 限流。
//
// 与 storage-lock-http-api 的 admin 包是同一套语义、同一套状态码，
// 差别只有两处，都是本服务固有的：
//
//  1. 所有名字都落到 tenantPrefix(tenantID) 之下，租户之间不可见、不可互相释放；
//  2. 信号量容量与限流参数不能由客户端随手声明——这里是公网多租户服务，
//     容量若可自选就等于没有配额。因此改成"首次使用时创建，记录在存储里"，
//     之后同一租户的所有节点读到同一个声明（见 coordinationDecl）。
//
// 契约（与 admin 包逐字对齐）：
//
//	POST /api/v1/semaphore/{name}/declare          body {"capacity"} → 201 | 409 与已有声明冲突
//	POST /api/v1/semaphore/{name}/acquire          body {"ttl"}      → 201 permit | 409 满载 | 404 未声明
//	POST /api/v1/semaphore/{name}/renew            body {"permit_id","ttl"}
//	POST /api/v1/semaphore/{name}/release          body {"permit_id"}
//	GET  /api/v1/semaphore/{name}                  → 容量与是否已声明
//	POST /api/v1/queue/{name}/push                 body {"id","payload"}
//	POST /api/v1/queue/{name}/claim                body {"owner","ttl"} → 201 | 404 空队
//	POST /api/v1/queue/{name}/ack                  body {"id","owner"}
//	POST /api/v1/queue/{name}/cancel               body {"id","owner"}
//	GET  /api/v1/queue/{name}/peek
//	POST /api/v1/once/{task}/run                   body {"owner","ttl"} → 201 run_id | 409 忙 | 404 已执行
//	POST /api/v1/once/{task}/complete              body {"run_id"}
//	POST /api/v1/once/{task}/abandon               body {"run_id"}
//	GET  /api/v1/counter/{name}                    → 当前值
//	POST /api/v1/counter/{name}/add                body {"delta"} → 201 新值
//	POST /api/v1/ratelimit/{name}/declare          body {"rate","burst"} → 201 | 409
//	POST /api/v1/ratelimit/{name}/take             body {"tokens"} → 201 | 429 额度不足 | 404 未声明
//	POST /api/v1/ratelimit/{name}/refill           body {"tokens"}
//	GET  /api/v1/ratelimit/{name}                  → 剩余令牌与参数
//
// 错误统一为 {"success":false,"code":...,"message":...}，与 /locks 一致。

package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/storage-lock/go-remote-storage/logx"
	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	coordination "github.com/storage-lock/go-storage-lock-coordination"
)

// coordinationSep 分隔凭证里的名字与 owner。用 NUL：名字里不会出现它。
const coordinationSep = "\x00"

// coordinationDeclPrefix 是声明记录的公共前缀（在租户前缀之下）。
//
// 声明为什么写进存储而不是进程内存：多节点共用一个存储，租户的容量必须
// 对所有节点一致；写进内存会让 A 节点按 2、B 节点按 5 放行同一批许可。
const coordinationDeclPrefix = "coordination-decl/"

// 声明类型。
const (
	declSemaphore = "semaphore"
	declRateLimit = "ratelimit"
)

const (
	// maxCoordinationCapacity 是信号量容量上限：防止一个请求把存储扫穿。
	maxCoordinationCapacity = 1000
	// maxRateBurst 是令牌桶容量上限。
	maxRateBurst = 1_000_000
	// maxDeclaredRate 是每秒补充速率上限。
	maxDeclaredRate = 100_000
	// maxNameLen 是原语名字长度上限。
	maxNameLen = 200
)

// coordinationDecl 是信号量容量 / 限流参数的落库形态。
type coordinationDecl struct {
	Kind     string `json:"kind"`
	Name     string `json:"name"`
	Capacity int64  `json:"capacity,omitempty"`
	Rate     int64  `json:"rate,omitempty"`
	Burst    int64  `json:"burst,omitempty"`
}

func coordinationDeclKey(tenantID, kind, name string) string {
	return tenantPrefix(tenantID) + coordinationDeclPrefix + kind + "-" + name
}

// ---- 装配 ----

// coordinationFacade 把租户上下文与锁配置绑在一起，避免每个处理器重复拼参数。
type coordinationFacade struct {
	store   storage.Storage
	options storage_lock.StorageLockOptions
	// scope 把客户端给的原语名字映射到本租户的命名空间。
	scope func(primitive, name string) string
}

func (s *Server) coordination(tenantID string) coordinationFacade {
	options := s.options
	options.DisableWatchDog = true
	prefix := tenantPrefix(tenantID)
	return coordinationFacade{
		store:   s.store,
		options: options,
		// 名字进入原语后会被内部再拼子路径（"<name>/permit/0"、"queue-<name>-<id>"），
		// 所以隔离必须落在名字本身：做存储层的 key 前缀会改变记录内容，
		// 内部按 LockId 解析时拿到的还是未加前缀的名字，反而会漏掉自己的记录。
		scope: func(primitive, name string) string { return prefix + primitive + "/" + name },
	}
}

// ---- 错误 ----

// errCoordination 是带 HTTP 状态码的业务错误（参数类错误走这里，其余按错误映射表）。
type errCoordination struct {
	status int
	code   string
	msg    string
}

func (e *errCoordination) Error() string { return e.msg }

func newErrCoordination(status int, code, msg string) error {
	return &errCoordination{status: status, code: code, msg: msg}
}

// coordinationStatus 把原语错误映射到 (状态码, code)。
// 与 admin 包口径一致：409 资源被占、404 不存在/空队、429 额度不足、400 参数。
func coordinationStatus(err error) (int, string) {
	switch {
	case coordination.IsNoTokens(err):
		return http.StatusTooManyRequests, "quota_exceeded"
	case errors.Is(err, coordination.ErrNoPermitAvailable),
		errors.Is(err, coordination.ErrPermitLost),
		errors.Is(err, coordination.ErrPermitReleased),
		errors.Is(err, coordination.ErrPermitUncertain),
		errors.Is(err, coordination.ErrTaskBusy),
		errors.Is(err, storage_lock.ErrLockBusy),
		errors.Is(err, storage_lock.ErrVersionMiss),
		errors.Is(err, storage_lock.ErrLockAlreadyExists):
		return http.StatusConflict, "conflict"
	case errors.Is(err, storage_lock.ErrLockNotBelongYou):
		return http.StatusConflict, "conflict"
	case errors.Is(err, coordination.ErrTaskAlreadyRan):
		return http.StatusNotFound, "task_already_ran"
	case errors.Is(err, coordination.ErrQueueEmpty):
		return http.StatusNotFound, "queue_empty"
	case errors.Is(err, storage_lock.ErrLockNotFound):
		return http.StatusNotFound, "not_found"
	case errors.Is(err, coordination.ErrInvalidSemaphoreCapacity),
		errors.Is(err, coordination.ErrInvalidSemaphoreNamespace),
		errors.Is(err, coordination.ErrInvalidRateLimit),
		errors.Is(err, coordination.ErrInvalidRateNamespace),
		errors.Is(err, coordination.ErrTokenBurstCapacity),
		errors.Is(err, coordination.ErrAtomicNamespaceEmpty),
		errors.Is(err, coordination.ErrInvalidDelay),
		errors.Is(err, storage_lock.ErrOwnerIdEmpty),
		errors.Is(err, storage_lock.ErrLockIdEmpty):
		return http.StatusBadRequest, "bad_request"
	default:
		return http.StatusInternalServerError, "internal"
	}
}

func (s *Server) writeCoordinationError(w http.ResponseWriter, r *http.Request, err error) {
	if err == nil {
		return
	}
	var ec *errCoordination
	if errors.As(err, &ec) {
		writeErr(w, ec.status, ec.code, ec.msg)
		return
	}
	status, code := coordinationStatus(err)
	if status >= 500 {
		s.logger.Error("coordination operation failed",
			"event", logx.EventStorageError,
			"request_id", logx.RequestIDFrom(r.Context()),
			"path", r.URL.Path,
			"err", err)
	}
	writeErr(w, status, code, err.Error())
}

// ---- 路由 ----

// handleCoordination 分派 /api/v1/{primitive}/{name}/{action}。
func (s *Server) handleCoordination(w http.ResponseWriter, r *http.Request) {
	tenantID := tenantFrom(r.Context())
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/")
	parts := strings.SplitN(path, "/", 3)
	if len(parts) < 2 || parts[0] == "" || parts[1] == "" {
		writeErr(w, http.StatusNotFound, "not_found", "expected /api/v1/{semaphore|queue|once|counter|ratelimit}/{name}/{action}")
		return
	}
	primitive, name := parts[0], parts[1]
	action := ""
	if len(parts) == 3 {
		action = parts[2]
	}
	if err := validateCoordinationName(name); err != nil {
		s.writeCoordinationError(w, r, err)
		return
	}
	ctx, cancel := timeoutCtx(r.Context(), 20*time.Second)
	defer cancel()

	coord := s.coordination(tenantID)
	var err error
	switch primitive {
	case "semaphore":
		err = s.handleSemaphore(w, r, ctx, coord, tenantID, name, action)
	case "queue":
		err = s.handleQueue(w, r, ctx, coord, name, action)
	case "once":
		err = s.handleOnce(w, r, ctx, coord, name, action)
	case "counter":
		err = s.handleCounter(w, r, ctx, coord, name, action)
	case "ratelimit":
		err = s.handleRateLimit(w, r, ctx, coord, tenantID, name, action)
	default:
		err = newErrCoordination(http.StatusNotFound, "not_found", "unknown coordination primitive: "+primitive)
	}
	s.writeCoordinationError(w, r, err)
}

func validateCoordinationName(name string) error {
	if strings.Contains(name, "/") {
		return newErrCoordination(http.StatusBadRequest, "bad_request", "name must not contain '/'")
	}
	if len(name) > maxNameLen {
		return newErrCoordination(http.StatusBadRequest, "bad_request", "name too long (max 200)")
	}
	// 名字后面还会被拼成声明键（"coordination-decl/..." 与声明记录同名前缀），
	// 直接以它开头会让声明键与数据键混在一起。
	if name == "coordination-decl" || strings.HasPrefix(name, "coordination-decl/") {
		return newErrCoordination(http.StatusBadRequest, "bad_request", "reserved name prefix")
	}
	return nil
}

// coordinationCredential 把 (对象名, owner) 编成不透明凭证。
// 对象名对信号量是 slotID、对单次任务是任务的完整锁名。
func coordinationCredential(name, owner string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(name + coordinationSep + owner))
}

func parseCoordinationCredential(raw string) (name, owner string, err error) {
	decoded, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return "", "", newErrCoordination(http.StatusBadRequest, "bad_request", "invalid credential")
	}
	parts := strings.SplitN(string(decoded), coordinationSep, 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", newErrCoordination(http.StatusBadRequest, "bad_request", "invalid credential")
	}
	return parts[0], parts[1], nil
}

func requireCoordinationPost(w http.ResponseWriter, r *http.Request) error {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		return newErrCoordination(http.StatusMethodNotAllowed, "method_not_allowed", "use POST")
	}
	return nil
}

func requireCoordinationGet(w http.ResponseWriter, r *http.Request) error {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		return newErrCoordination(http.StatusMethodNotAllowed, "method_not_allowed", "use GET")
	}
	return nil
}

// coordinationTTL 解析请求里的 ttl；缺省用默认租期，非法值返回 400。
func (s *Server) coordinationTTL(raw string) (time.Duration, error) {
	ttl, ok := parseTTL(raw, s.defaultLease())
	if !ok {
		return 0, newErrCoordination(http.StatusBadRequest, "bad_request", "invalid ttl")
	}
	return ttl, nil
}

// ---- 声明 ----

// readDecl 在 Extra.raw 里读取声明；不存在返回 (nil, false, nil)。
//
// 为什么用 Extra 而不是把声明放进顶层字段：底层的 Get 直接返回记录序列化后的原文，
// 声明对象不能同时是 LockInformation 的子集又是可解析的 LockInformation——
// 把它放进 LockInformation.Extra，读出的是 LockInformation，再从 Extra 里取声明。
func (s *Server) readDecl(ctx context.Context, key string) (*coordinationDecl, bool, error) {
	raw, err := s.store.Get(ctx, key)
	if err != nil {
		if errors.Is(err, storage.ErrLockNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if raw == "" {
		return nil, false, nil
	}
	var info storage.LockInformation
	if err := json.Unmarshal([]byte(raw), &info); err != nil {
		return nil, false, fmt.Errorf("corrupt declaration record %q: %w", key, err)
	}
	payload, ok := info.Extra["declaration"]
	if !ok || payload == "" {
		return nil, false, fmt.Errorf("declaration record %q carries no payload", key)
	}
	var decl coordinationDecl
	if err := json.Unmarshal([]byte(payload), &decl); err != nil {
		return nil, false, fmt.Errorf("corrupt declaration %q: %w", key, err)
	}
	return &decl, true, nil
}

// declare 写入声明；重复声明同参数是幂等成功，参数不一致 409。
//
// 幂等是必需而不是宽容：多节点同时启动、每个节点都调一次 declare 是正常部署方式。
// 参数不一致必须拒绝——否则任何客户端都能把别人的容量改掉。
func (s *Server) declare(ctx context.Context, key string, want coordinationDecl) error {
	if err := s.declareOnce(ctx, key, want); err != nil {
		return err
	}
	return nil
}

func (s *Server) declareOnce(ctx context.Context, key string, want coordinationDecl) error {
	raw, err := json.Marshal(want)
	if err != nil {
		return err
	}
	info := &storage.LockInformation{LockId: key, Version: 1, Extra: map[string]string{"declaration": string(raw)}}
	// 先写再读：Create 落在唯一约束上是"已存在"，此时读出来的就是赢家的声明。
	// 反过来（先读后写）会在读与写之间开一个窗口，两个不同参数的声明都读不到对方、都写不进去，
	// 却各自以为自己先到。
	createErr := s.store.CreateWithVersion(ctx, key, 1, info)
	if createErr == nil {
		return nil
	}
	if !errors.Is(createErr, storage.ErrLockAlreadyExists) && !errors.Is(createErr, storage_lock.ErrLockAlreadyExists) {
		// 存储故障要如实上报，不能读一遍没读到就当成"已存在且参数不同"。
		return createErr
	}
	existing, found, readErr := s.readDecl(ctx, key)
	if readErr != nil {
		return readErr
	}
	if found && existing.Kind == want.Kind && existing.Name == want.Name {
		// 比较只看"会影响行为的字段"：Capacity / Rate / Burst。
		if existing.Capacity == want.Capacity && existing.Rate == want.Rate && existing.Burst == want.Burst {
			return nil
		}
		return newErrCoordination(http.StatusConflict, "capacity_conflict",
			"the declaration already exists with different parameters")
	}
	return newErrCoordination(http.StatusInternalServerError, "internal", "declaration reported exists but cannot be read")
}

// ---- 信号量 ----

type coordinationSemaphoreRequest struct {
	Capacity int64  `json:"capacity,omitempty"`
	PermitID string `json:"permit_id,omitempty"`
	TTL      string `json:"ttl,omitempty"`
}

// semaphoreFor 按声明构造信号量；未声明返回 404。
func (s *Server) semaphoreFor(ctx context.Context, coord coordinationFacade, tenantID, name string) (*coordination.Semaphore, int, error) {
	decl, found, err := s.readDecl(ctx, coordinationDeclKey(tenantID, declSemaphore, name))
	if err != nil {
		return nil, 0, err
	}
	if !found {
		return nil, 0, newErrCoordination(http.StatusNotFound, "not_declared",
			"semaphore not declared; POST /api/v1/semaphore/"+name+"/declare with {\"capacity\":N} first")
	}
	capacity := int(decl.Capacity)
	sem, err := coordination.NewSemaphore(coord.store, coord.scope("semaphore", name), capacity, coordination.SemaphoreOptions{
		LockOptions: coord.options,
	})
	if err != nil {
		return nil, 0, err
	}
	return sem, capacity, nil
}

func (s *Server) handleSemaphore(w http.ResponseWriter, r *http.Request, ctx context.Context, coord coordinationFacade, tenantID, name, action string) error {
	switch action {
	case "declare":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req coordinationSemaphoreRequest
		if !decodeBody(w, r, s.maxBody, &req) {
			return nil
		}
		if req.Capacity <= 0 || req.Capacity > maxCoordinationCapacity {
			return newErrCoordination(http.StatusBadRequest, "bad_request",
				fmt.Sprintf("capacity must be within 1..%d", maxCoordinationCapacity))
		}
		if err := s.declare(ctx, coordinationDeclKey(tenantID, declSemaphore, name), coordinationDecl{
			Kind: declSemaphore, Name: name, Capacity: req.Capacity,
		}); err != nil {
			return err
		}
		writeJSON(w, http.StatusCreated, map[string]any{"name": name, "capacity": req.Capacity, "declared": true})
		return nil
	case "acquire":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req coordinationSemaphoreRequest
		if !decodeBody(w, r, s.maxBody, &req) {
			return nil
		}
		ttl, err := s.coordinationTTL(req.TTL)
		if err != nil {
			return err
		}
		sem, _, err := s.semaphoreFor(ctx, coord, tenantID, name)
		if err != nil {
			return err
		}
		permit, err := sem.TryAcquire(ctx)
		if err != nil {
			return err
		}
		writeJSON(w, http.StatusCreated, map[string]any{
			"name":          name,
			// 凭证里带的是完整 slotID（含租户与 primitive 前缀），拿别人的凭证重放会被前缀校验拦住。
			"permit_id":     coordinationCredential(permit.SlotID(), permit.OwnerID()),
			"slot_id":       permit.SlotID(),
			"fencing_token": uint64(permit.FencingToken()),
			"ttl":           ttl.String(),
		})
		return nil
	case "renew", "release":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req coordinationSemaphoreRequest
		if !decodeBody(w, r, s.maxBody, &req) {
			return nil
		}
		slotID, owner, err := parseCoordinationCredential(req.PermitID)
		if err != nil {
			return err
		}
		// 凭证必须是本租户本信号量的 slot：拿 A 的凭证去动 B 的许可一律拒绝。
		if !strings.HasPrefix(slotID, coord.scope("semaphore", name)+"/permit/") {
			return newErrCoordination(http.StatusBadRequest, "bad_request", "permit_id does not belong to this semaphore")
		}
		sem, _, err := s.semaphoreFor(ctx, coord, tenantID, name)
		if err != nil {
			return err
		}
		permit, err := sem.AdoptPermit(ctx, slotID, owner)
		if err != nil {
			return err
		}
		if action == "renew" {
			if err := permit.Renew(ctx); err != nil {
				return err
			}
			remaining, err := permit.TTL(ctx)
			if err != nil {
				return err
			}
			writeJSON(w, http.StatusOK, map[string]any{"renewed": permit.SlotID(), "ttl": remaining.String()})
			return nil
		}
		if err := permit.Release(ctx); err != nil {
			return err
		}
		writeJSON(w, http.StatusOK, map[string]any{"released": permit.SlotID()})
		return nil
	case "":
		if err := requireCoordinationGet(w, r); err != nil {
			return err
		}
		_, capacity, err := s.semaphoreFor(ctx, coord, tenantID, name)
		if err != nil {
			return err
		}
		writeJSON(w, http.StatusOK, map[string]any{"name": name, "capacity": capacity, "declared": true})
		return nil
	default:
		return newErrCoordination(http.StatusNotFound, "not_found", "unknown semaphore action: "+action)
	}
}

// ---- 队列 ----

type coordinationQueueRequest struct {
	ID      string `json:"id,omitempty"`
	Payload string `json:"payload,omitempty"`
	Owner   string `json:"owner,omitempty"`
	TTL     string `json:"ttl,omitempty"`
}

func (s *Server) queueFor(coord coordinationFacade, name string, ttl time.Duration) (*coordination.Queue, error) {
	options := coord.options
	if ttl > 0 {
		options.LeaseExpireAfter = ttl
	}
	return coordination.NewQueue(coord.store, coord.scope("queue", name), options)
}

func (s *Server) handleQueue(w http.ResponseWriter, r *http.Request, ctx context.Context, coord coordinationFacade, name, action string) error {
	switch action {
	case "push":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req coordinationQueueRequest
		if !decodeBody(w, r, s.maxBody, &req) {
			return nil
		}
		if req.ID == "" {
			return newErrCoordination(http.StatusBadRequest, "bad_request", "id is required")
		}
		queue, err := s.queueFor(coord, name, 0)
		if err != nil {
			return err
		}
		if err := queue.Push(ctx, req.ID, req.Payload); err != nil {
			return err
		}
		writeJSON(w, http.StatusCreated, map[string]any{"queue": name, "pushed": req.ID})
		return nil
	case "claim":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req coordinationQueueRequest
		if !decodeBody(w, r, s.maxBody, &req) {
			return nil
		}
		ttl, err := s.coordinationTTL(req.TTL)
		if err != nil {
			return err
		}
		owner := strings.TrimSpace(req.Owner)
		if owner == "" {
			owner = storage_lock.NewOwnerIdGenerator().GenOwnerId()
		}
		queue, err := s.queueFor(coord, name, ttl)
		if err != nil {
			return err
		}
		item, err := queue.Claim(ctx, owner)
		if err != nil {
			return err
		}
		writeJSON(w, http.StatusCreated, map[string]any{
			"queue": name, "id": item.ID, "payload": item.Payload,
			"owner": item.Owner, "fencing_token": uint64(item.Token),
		})
		return nil
	case "ack", "cancel":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req coordinationQueueRequest
		if !decodeBody(w, r, s.maxBody, &req) {
			return nil
		}
		if req.ID == "" || req.Owner == "" {
			return newErrCoordination(http.StatusBadRequest, "bad_request", "id and owner are required")
		}
		queue, err := s.queueFor(coord, name, 0)
		if err != nil {
			return err
		}
		if action == "ack" {
			err = queue.AckByOwner(ctx, req.ID, req.Owner)
		} else {
			err = queue.CancelByOwner(ctx, req.ID, req.Owner)
		}
		if err != nil {
			return err
		}
		writeJSON(w, http.StatusOK, map[string]any{"queue": name, "item_id": req.ID, "state": action})
		return nil
	case "peek":
		if err := requireCoordinationGet(w, r); err != nil {
			return err
		}
		queue, err := s.queueFor(coord, name, 0)
		if err != nil {
			return err
		}
		pending, err := queue.Peek(ctx)
		if err != nil {
			return err
		}
		writeJSON(w, http.StatusOK, pending)
		return nil
	default:
		return newErrCoordination(http.StatusNotFound, "not_found", "unknown queue action: "+action)
	}
}

// ---- 单次任务 ----

type coordinationOnceRequest struct {
	Owner string `json:"owner,omitempty"`
	RunID string `json:"run_id,omitempty"`
	TTL   string `json:"ttl,omitempty"`
}

// onceScope 是单次任务在租户下的完整锁名，run_id 与它绑定。
func onceScope(coord coordinationFacade, taskID string) string {
	return coord.scope("once", taskID)
}

func (s *Server) onceFor(coord coordinationFacade, taskID string, ttl time.Duration) (*coordination.OnceTask, error) {
	options := coord.options
	if ttl > 0 {
		options.LeaseExpireAfter = ttl
	}
	return coordination.NewOnceTask(coord.store, onceScope(coord, taskID), options)
}

func (s *Server) handleOnce(w http.ResponseWriter, r *http.Request, ctx context.Context, coord coordinationFacade, taskID, action string) error {
	switch action {
	case "run":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req coordinationOnceRequest
		if !decodeBody(w, r, s.maxBody, &req) {
			return nil
		}
		ttl, err := s.coordinationTTL(req.TTL)
		if err != nil {
			return err
		}
		owner := strings.TrimSpace(req.Owner)
		if owner == "" {
			owner = storage_lock.NewOwnerIdGenerator().GenOwnerId()
		}
		once, err := s.onceFor(coord, taskID, ttl)
		if err != nil {
			return err
		}
		run, err := once.TryRun(ctx, owner)
		if err != nil {
			return err
		}
		writeJSON(w, http.StatusCreated, map[string]any{
			"task":          taskID,
			"run_id":        coordinationCredential(run.TaskID, run.RunOwner()),
			"owner":         run.RunOwner(),
			"fencing_token": uint64(run.Token()),
			"ttl":           ttl.String(),
			"note":          "必须在租约内 POST /api/v1/once/" + taskID + "/complete 或 abandon，否则租约到期后别人可以重跑",
		})
		return nil
	case "complete", "abandon":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req coordinationOnceRequest
		if !decodeBody(w, r, s.maxBody, &req) {
			return nil
		}
		scope, owner, err := parseCoordinationCredential(req.RunID)
		if err != nil {
			return err
		}
		// 凭证里打包了完整任务锁名：拿 A 任务的 run_id 去完成 B 任务一律拒绝。
		if scope != onceScope(coord, taskID) {
			return newErrCoordination(http.StatusBadRequest, "bad_request", "run_id does not belong to this task")
		}
		once, err := s.onceFor(coord, taskID, 0)
		if err != nil {
			return err
		}
		run, err := once.AdoptRun(ctx, owner)
		if err != nil {
			return err
		}
		if action == "complete" {
			err = run.Complete(ctx)
		} else {
			err = run.Abandon(ctx)
		}
		if err != nil {
			return err
		}
		writeJSON(w, http.StatusOK, map[string]any{"task": taskID, "state": action})
		return nil
	default:
		return newErrCoordination(http.StatusNotFound, "not_found", "unknown once action: "+action)
	}
}

// ---- 计数器 ----

type coordinationCounterRequest struct {
	Delta int64 `json:"delta,omitempty"`
}

func (s *Server) handleCounter(w http.ResponseWriter, r *http.Request, ctx context.Context, coord coordinationFacade, name, action string) error {
	counter, err := coordination.NewAtomicLong(coord.store, coord.scope("counter", name))
	if err != nil {
		return err
	}
	switch action {
	case "":
		if err := requireCoordinationGet(w, r); err != nil {
			return err
		}
		v, err := counter.Get(ctx)
		if err != nil {
			return err
		}
		writeJSON(w, http.StatusOK, map[string]any{"name": name, "value": v})
		return nil
	case "add", "inc", "dec":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req coordinationCounterRequest
		if !decodeBody(w, r, s.maxBody, &req) {
			return nil
		}
		delta := req.Delta
		switch action {
		case "inc":
			delta = 1
		case "dec":
			delta = -1
		}
		v, err := counter.AddAndGet(ctx, delta)
		if err != nil {
			return err
		}
		writeJSON(w, http.StatusCreated, map[string]any{"name": name, "value": v})
		return nil
	default:
		return newErrCoordination(http.StatusNotFound, "not_found", "unknown counter action: "+action)
	}
}

// ---- 限流 ----

type coordinationRateRequest struct {
	Rate    int64  `json:"rate,omitempty"`
	Burst   int64  `json:"burst,omitempty"`
	Tokens  int64  `json:"tokens,omitempty"`
	Refill  int64  `json:"refill,omitempty"`
	Seconds string `json:"seconds,omitempty"`
}

func (s *Server) rateLimitFor(ctx context.Context, coord coordinationFacade, tenantID, name string) (*coordination.RateLimiter, *coordinationDecl, error) {
	decl, found, err := s.readDecl(ctx, coordinationDeclKey(tenantID, declRateLimit, name))
	if err != nil {
		return nil, nil, err
	}
	if !found {
		return nil, nil, newErrCoordination(http.StatusNotFound, "not_declared",
			"rate limiter not declared; POST /api/v1/ratelimit/"+name+"/declare with {\"rate\":N} first")
	}
	limiter, err := coordination.NewRateLimiter(coord.store, coord.scope("ratelimit", name), coordination.RateLimiterOptions{
		TokensPerSecond: decl.Rate,
		BurstCapacity:   decl.Burst,
	})
	if err != nil {
		return nil, nil, err
	}
	return limiter, decl, nil
}

func (s *Server) handleRateLimit(w http.ResponseWriter, r *http.Request, ctx context.Context, coord coordinationFacade, tenantID, name, action string) error {
	switch action {
	case "declare":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req coordinationRateRequest
		if !decodeBody(w, r, s.maxBody, &req) {
			return nil
		}
		if req.Rate <= 0 || req.Rate > maxDeclaredRate {
			return newErrCoordination(http.StatusBadRequest, "bad_request",
				fmt.Sprintf("rate must be within 1..%d tokens/sec", maxDeclaredRate))
		}
		burst := req.Burst
		if burst == 0 {
			burst = req.Rate
		}
		if burst < req.Rate || burst > maxRateBurst {
			return newErrCoordination(http.StatusBadRequest, "bad_request",
				fmt.Sprintf("burst must be within rate..%d", maxRateBurst))
		}
		if err := s.declare(ctx, coordinationDeclKey(tenantID, declRateLimit, name), coordinationDecl{
			Kind: declRateLimit, Name: name, Rate: req.Rate, Burst: burst,
		}); err != nil {
			return err
		}
		writeJSON(w, http.StatusCreated, map[string]any{"name": name, "rate": req.Rate, "burst": burst, "declared": true})
		return nil
	case "take":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req coordinationRateRequest
		if !decodeBody(w, r, s.maxBody, &req) {
			return nil
		}
		n := req.Tokens
		if n <= 0 {
			n = 1
		}
		limiter, _, err := s.rateLimitFor(ctx, coord, tenantID, name)
		if err != nil {
			return err
		}
		ok, err := limiter.TryAcquire(ctx, n)
		if err != nil {
			return err
		}
		if !ok {
			return newErrCoordination(http.StatusTooManyRequests, "quota_exceeded",
				"not enough tokens; retry later")
		}
		writeJSON(w, http.StatusCreated, map[string]any{"name": name, "taken": n})
		return nil
	case "refill":
		if err := requireCoordinationPost(w, r); err != nil {
			return err
		}
		var req coordinationRateRequest
		if !decodeBody(w, r, s.maxBody, &req) {
			return nil
		}
		if req.Tokens <= 0 {
			return newErrCoordination(http.StatusBadRequest, "bad_request", "tokens must be > 0")
		}
		limiter, _, err := s.rateLimitFor(ctx, coord, tenantID, name)
		if err != nil {
			return err
		}
		if err := limiter.Refill(ctx, req.Tokens); err != nil {
			return err
		}
		writeJSON(w, http.StatusOK, map[string]any{"name": name, "refilled": req.Tokens})
		return nil
	case "":
		if err := requireCoordinationGet(w, r); err != nil {
			return err
		}
		limiter, decl, err := s.rateLimitFor(ctx, coord, tenantID, name)
		if err != nil {
			return err
		}
		tokens, err := limiter.Tokens(ctx)
		if err != nil {
			return err
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"name": name, "tokens": tokens, "rate": decl.Rate, "burst": decl.Burst,
		})
		return nil
	default:
		return newErrCoordination(http.StatusNotFound, "not_found", "unknown ratelimit action: "+action)
	}
}

