package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// doCoord 发一个带租户凭据的请求并返回原始 recorder。
func doCoord(t *testing.T, srv *Server, method, path, secret, body string) *httptest.ResponseRecorder {
	t.Helper()
	var rd *strings.Reader
	if body != "" {
		rd = strings.NewReader(body)
	} else {
		rd = strings.NewReader("")
	}
	req := httptest.NewRequest(method, path, rd)
	req.RemoteAddr = nextTestIP()
	req.Header.Set(tenantHeader, secret)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	srv.routes().ServeHTTP(rec, req)
	return rec
}

func decodeInto(t *testing.T, rec *httptest.ResponseRecorder, dst any) {
	t.Helper()
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), dst), rec.Body.String())
}

// TestCloudSemaphoreLifecycle 走完一个租户的信号量全生命周期。
func TestCloudSemaphoreLifecycle(t *testing.T) {
	srv := newTestServer(t)
	tenantID, secret := newTenant(t, srv)
	require.NotEmpty(t, tenantID)

	// 未声明：acquire 是 404，且不会顺手把容量定下来。
	rec := doCoord(t, srv, http.MethodPost, "/api/v1/semaphore/workers/acquire", secret, `{}`)
	require.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())

	// 声明容量 1；重复声明同参数幂等。
	declare := doCoord(t, srv, http.MethodPost, "/api/v1/semaphore/workers/declare", secret, `{"capacity":1}`)
	require.Equal(t, http.StatusCreated, declare.Code, declare.Body.String())
	again := doCoord(t, srv, http.MethodPost, "/api/v1/semaphore/workers/declare", secret, `{"capacity":1}`)
	require.Equal(t, http.StatusCreated, again.Code, again.Body.String())
	// 换一个容量就是改配额：必须 409。
	conflict := doCoord(t, srv, http.MethodPost, "/api/v1/semaphore/workers/declare", secret, `{"capacity":5}`)
	require.Equal(t, http.StatusConflict, conflict.Code, conflict.Body.String())

	acquire := doCoord(t, srv, http.MethodPost, "/api/v1/semaphore/workers/acquire", secret, `{"ttl":"30s"}`)
	require.Equal(t, http.StatusCreated, acquire.Code, acquire.Body.String())
	var permit map[string]any
	decodeInto(t, acquire, &permit)
	permitID, _ := permit["permit_id"].(string)
	require.NotEmpty(t, permitID)
	// slot 落在本租户前缀下：隔离靠前缀，不靠客户端自觉。
	slot, _ := permit["slot_id"].(string)
	require.True(t, strings.HasPrefix(slot, tenantPrefix(tenantID)+"semaphore/workers/permit/"), slot)

	// 容量 1 已满。
	full := doCoord(t, srv, http.MethodPost, "/api/v1/semaphore/workers/acquire", secret, `{}`)
	require.Equal(t, http.StatusConflict, full.Code, full.Body.String())

	// 续租：凭证重新装配。
	renew := doCoord(t, srv, http.MethodPost, "/api/v1/semaphore/workers/renew", secret,
		`{"permit_id":"`+permitID+`"}`)
	require.Equal(t, http.StatusOK, renew.Code, renew.Body.String())

	// 另一个租户拿着自己的 secret 来释放：凭证里的 slot 不属于它的 namespace，直接拒。
	_, otherSecret := newTenant(t, srv)
	crossTenant := doCoord(t, srv, http.MethodPost, "/api/v1/semaphore/workers/release", otherSecret,
		`{"permit_id":"`+permitID+`"}`)
	// 凭证里的 slot 不属于 B 的命名空间：参数校验阶段就拒，400。
	require.Equal(t, http.StatusBadRequest, crossTenant.Code, crossTenant.Body.String())

	release := doCoord(t, srv, http.MethodPost, "/api/v1/semaphore/workers/release", secret,
		`{"permit_id":"`+permitID+`"}`)
	require.Equal(t, http.StatusOK, release.Code, release.Body.String())
	// 释放后凭证失效。
	after := doCoord(t, srv, http.MethodPost, "/api/v1/semaphore/workers/renew", secret,
		`{"permit_id":"`+permitID+`"}`)
	require.Equal(t, http.StatusConflict, after.Code, after.Body.String())

	get := doCoord(t, srv, http.MethodGet, "/api/v1/semaphore/workers", secret, "")
	require.Equal(t, http.StatusOK, get.Code, get.Body.String())
	require.Contains(t, get.Body.String(), `"capacity":1`)
}

// TestCloudQueueLifecycle 覆盖 push/claim/ack/cancel/peek。
func TestCloudQueueLifecycle(t *testing.T) {
	srv := newTestServer(t)
	_, secret := newTenant(t, srv)

	// 空队列 claim 是 404。
	empty := doCoord(t, srv, http.MethodPost, "/api/v1/queue/jobs/claim", secret, `{"owner":"c1"}`)
	require.Equal(t, http.StatusNotFound, empty.Code, empty.Body.String())

	push := doCoord(t, srv, http.MethodPost, "/api/v1/queue/jobs/push", secret, `{"id":"job-1","payload":"payload-1"}`)
	require.Equal(t, http.StatusCreated, push.Code, push.Body.String())

	claim := doCoord(t, srv, http.MethodPost, "/api/v1/queue/jobs/claim", secret, `{"owner":"c1","ttl":"30s"}`)
	require.Equal(t, http.StatusCreated, claim.Code, claim.Body.String())
	var item map[string]any
	decodeInto(t, claim, &item)
	require.Equal(t, "job-1", item["id"])
	require.Equal(t, "payload-1", item["payload"])

	// 别人的 owner 不能 ack。
	wrongOwner := doCoord(t, srv, http.MethodPost, "/api/v1/queue/jobs/ack", secret, `{"id":"job-1","owner":"c2"}`)
	require.Equal(t, http.StatusConflict, wrongOwner.Code, wrongOwner.Body.String())

	// 处理不下去就 cancel：元素立刻重新可见。
	cancel := doCoord(t, srv, http.MethodPost, "/api/v1/queue/jobs/cancel", secret, `{"id":"job-1","owner":"c1"}`)
	require.Equal(t, http.StatusOK, cancel.Code, cancel.Body.String())
	peek := doCoord(t, srv, http.MethodGet, "/api/v1/queue/jobs/peek", secret, "")
	require.Equal(t, http.StatusOK, peek.Code)
	require.Contains(t, peek.Body.String(), "job-1")

	reclaim := doCoord(t, srv, http.MethodPost, "/api/v1/queue/jobs/claim", secret, `{"owner":"c1"}`)
	require.Equal(t, http.StatusCreated, reclaim.Code, reclaim.Body.String())
	ack := doCoord(t, srv, http.MethodPost, "/api/v1/queue/jobs/ack", secret, `{"id":"job-1","owner":"c1"}`)
	require.Equal(t, http.StatusOK, ack.Code, ack.Body.String())

	// ack 之后队列为空。
	emptyAgain := doCoord(t, srv, http.MethodPost, "/api/v1/queue/jobs/claim", secret, `{"owner":"c1"}`)
	require.Equal(t, http.StatusNotFound, emptyAgain.Code, emptyAgain.Body.String())
}

// TestCloudOnceLifecycle 覆盖单次任务的 run/complete/abandon 与"已执行"拒绝。
func TestCloudOnceLifecycle(t *testing.T) {
	srv := newTestServer(t)
	_, secret := newTenant(t, srv)

	run := doCoord(t, srv, http.MethodPost, "/api/v1/once/schema-migrate/run", secret, `{"owner":"a1","ttl":"30s"}`)
	require.Equal(t, http.StatusCreated, run.Code, run.Body.String())
	var task map[string]any
	decodeInto(t, run, &task)
	runID, _ := task["run_id"].(string)
	require.NotEmpty(t, runID)

	// 别人来抢：任务在执行 → 409。
	busy := doCoord(t, srv, http.MethodPost, "/api/v1/once/schema-migrate/run", secret, `{"owner":"a2"}`)
	require.Equal(t, http.StatusConflict, busy.Code, busy.Body.String())

	// run_id 不能跨任务冒用。
	cross := doCoord(t, srv, http.MethodPost, "/api/v1/once/other/complete", secret, `{"run_id":"`+runID+`"}`)
	require.Equal(t, http.StatusBadRequest, cross.Code, cross.Body.String())

	complete := doCoord(t, srv, http.MethodPost, "/api/v1/once/schema-migrate/complete", secret, `{"run_id":"`+runID+`"}`)
	require.Equal(t, http.StatusOK, complete.Code, complete.Body.String())
	// 已完成：再跑 404。
	again := doCoord(t, srv, http.MethodPost, "/api/v1/once/schema-migrate/run", secret, `{"owner":"a1"}`)
	require.Equal(t, http.StatusNotFound, again.Code, again.Body.String())
	require.Contains(t, again.Body.String(), "task_already_ran")

	// abandon 不置完成标记：另一个任务可以正常走一遍。
	run2 := doCoord(t, srv, http.MethodPost, "/api/v1/once/cleanup/run", secret, `{"owner":"a1"}`)
	require.Equal(t, http.StatusCreated, run2.Code, run2.Body.String())
	var task2 map[string]any
	decodeInto(t, run2, &task2)
	abandon := doCoord(t, srv, http.MethodPost, "/api/v1/once/cleanup/abandon", secret,
		`{"run_id":"`+task2["run_id"].(string)+`"}`)
	require.Equal(t, http.StatusOK, abandon.Code, abandon.Body.String())
	retry := doCoord(t, srv, http.MethodPost, "/api/v1/once/cleanup/run", secret, `{"owner":"a2"}`)
	require.Equal(t, http.StatusCreated, retry.Code, retry.Body.String())
}

// TestCloudCounterIsolation 覆盖计数器自增与跨租户隔离。
func TestCloudCounterIsolation(t *testing.T) {
	srv := newTestServer(t)
	_, secretA := newTenant(t, srv)
	_, secretB := newTenant(t, srv)

	add := doCoord(t, srv, http.MethodPost, "/api/v1/counter/visits/add", secretA, `{"delta":3}`)
	require.Equal(t, http.StatusCreated, add.Code, add.Body.String())
	require.Contains(t, add.Body.String(), `"value":3`)

	read := doCoord(t, srv, http.MethodGet, "/api/v1/counter/visits", secretA, "")
	require.Equal(t, http.StatusOK, read.Code)
	require.Contains(t, read.Body.String(), `"value":3`)

	// 租户 B 的同名计数器是独立的一条记录。
	readB := doCoord(t, srv, http.MethodGet, "/api/v1/counter/visits", secretB, "")
	require.Equal(t, http.StatusOK, readB.Code)
	require.Contains(t, readB.Body.String(), `"value":0`)
}

// TestCloudRateLimitLifecycle 覆盖声明 → 扣减 → 429 → 补充。
func TestCloudRateLimitLifecycle(t *testing.T) {
	srv := newTestServer(t)
	tenantID, secret := newTenant(t, srv)

	undeclared := doCoord(t, srv, http.MethodPost, "/api/v1/ratelimit/api/take", secret, `{"tokens":1}`)
	require.Equal(t, http.StatusNotFound, undeclared.Code, undeclared.Body.String())

	// 声明 1 token/s、桶容量 2。声明记录落在租户前缀下，多节点看到同一份。
	declare := doCoord(t, srv, http.MethodPost, "/api/v1/ratelimit/api/declare", secret, `{"rate":1,"burst":2}`)
	require.Equal(t, http.StatusCreated, declare.Code, declare.Body.String())
	decl, found, err := srv.readDecl(context.Background(), coordinationDeclKey(tenantID, declRateLimit, "api"))
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, int64(2), decl.Burst)
	_ = tenantID

	first := doCoord(t, srv, http.MethodPost, "/api/v1/ratelimit/api/take", secret, `{"tokens":2}`)
	require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
	over := doCoord(t, srv, http.MethodPost, "/api/v1/ratelimit/api/take", secret, `{"tokens":2}`)
	require.Equal(t, http.StatusTooManyRequests, over.Code, over.Body.String())
	require.Contains(t, over.Body.String(), "quota_exceeded")

	// 手动补充 2 个：补到上限 2，再拿 2 个应当成功。
	refill := doCoord(t, srv, http.MethodPost, "/api/v1/ratelimit/api/refill", secret, `{"tokens":2}`)
	require.Equal(t, http.StatusOK, refill.Code, refill.Body.String())
	again := doCoord(t, srv, http.MethodPost, "/api/v1/ratelimit/api/take", secret, `{"tokens":2}`)
	require.Equal(t, http.StatusCreated, again.Code, again.Body.String())

	get := doCoord(t, srv, http.MethodGet, "/api/v1/ratelimit/api", secret, "")
	require.Equal(t, http.StatusOK, get.Code)
	require.Contains(t, get.Body.String(), `"burst":2`)
}

// TestCloudCoordinationRequiresTenant 没有凭据一律 401——协调原语与 /locks 同一道门。
func TestCloudCoordinationRequiresTenant(t *testing.T) {
	srv := newTestServer(t)
	for _, path := range []string{
		"/api/v1/semaphore/x/acquire",
		"/api/v1/queue/x/push",
		"/api/v1/once/x/run",
		"/api/v1/counter/x",
		"/api/v1/ratelimit/x/take",
	} {
		rec := doCoord(t, srv, http.MethodPost, path, "", `{}`)
		require.Equal(t, http.StatusUnauthorized, rec.Code, path)
	}
}

// TestCloudCoordinationBadInput 参数错误是 400，未知原语是 404。
func TestCloudCoordinationBadInput(t *testing.T) {
	srv := newTestServer(t)
	_, secret := newTenant(t, srv)

	require.Equal(t, http.StatusNotFound,
		doCoord(t, srv, http.MethodPost, "/api/v1/nope/x/a", secret, `{}`).Code)
	// 名字里带斜杠（编码或未编码）都会被切成多段：落不到具名端点，一律 404，
	// 不存在"名字里塞路径"能越权到别的键的通道。
	require.Equal(t, http.StatusNotFound,
		doCoord(t, srv, http.MethodPost, "/api/v1/counter/a%2Fb/x/add", secret, `{}`).Code)
	require.Equal(t, http.StatusNotFound,
		doCoord(t, srv, http.MethodPost, "/api/v1/counter/a/b/add", secret, `{}`).Code)
	// 名字恰好是声明前缀是 400（其余以它开头的名字照常可用）。
	require.Equal(t, http.StatusBadRequest,
		doCoord(t, srv, http.MethodPost, "/api/v1/counter/coordination-decl/add", secret, `{}`).Code)
	// 非法 ttl。
	require.Equal(t, http.StatusBadRequest,
		doCoord(t, srv, http.MethodPost, "/api/v1/queue/jobs/claim", secret, `{"ttl":"soon"}`).Code)
	// 容量越界。
	req := doCoord(t, srv, http.MethodPost, "/api/v1/semaphore/big/declare", secret, `{"capacity":5000}`)
	require.Equal(t, http.StatusBadRequest, req.Code, req.Body.String())
	// 保留前缀不能拿来当名字。
	reserved := doCoord(t, srv, http.MethodPost, "/api/v1/counter/coordination-decl/x/add", secret, `{}`)
	require.Equal(t, http.StatusBadRequest, reserved.Code, reserved.Body.String())
	// 方法不对。
	require.Equal(t, http.StatusMethodNotAllowed,
		doCoord(t, srv, http.MethodGet, "/api/v1/semaphore/workers/acquire", secret, "").Code)
}
