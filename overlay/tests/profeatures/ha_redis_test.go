package profeatures

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pkg/task_logger"
	"github.com/semaphoreui/semaphore/pro/pkg/haredis"
	proHA "github.com/semaphoreui/semaphore/pro/services/ha"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	"github.com/semaphoreui/semaphore/util"
)

func setHATestConfig(t *testing.T, cfg *util.HAConfig) {
	t.Helper()
	prev := util.Config
	util.Config = &util.ConfigType{HA: cfg}
	t.Cleanup(func() { util.Config = prev })
}

func newTestHA(t *testing.T, srv *fakeRedis, mutate func(*util.HAConfig)) *proHA.Redis {
	t.Helper()
	cfg := &util.HAConfig{Enabled: true, Redis: &util.HARedisConfig{Addr: srv.Addr()}}
	if mutate != nil {
		mutate(cfg)
	}
	setHATestConfig(t, cfg)
	haRedis := proHA.NewHARedis()
	if haRedis == nil {
		t.Fatal("NewHARedis returned nil when HA is enabled")
	}
	if _, ok := haRedis.(*proHA.Redis); !ok {
		t.Fatalf("unexpected HARedis concrete type %T", haRedis)
	}
	t.Cleanup(func() { _ = haRedis.Close() })
	return haRedis.(*proHA.Redis)
}

func TestHAFactoriesDisabled(t *testing.T) {
	prev := util.Config
	util.Config = &util.ConfigType{}
	t.Cleanup(func() { util.Config = prev })

	if r := proHA.NewHARedis(); r != nil {
		t.Fatalf("NewHARedis should be nil when HA is disabled, got %T", r)
	}
	if r := proHA.NewNodeRegistry(nil); r != nil {
		t.Fatal("NewNodeRegistry(nil) should be nil")
	}
	if r := proHA.NewScheduleDeduplicator(nil); r != nil {
		t.Fatal("NewScheduleDeduplicator(nil) should be nil")
	}
	if r := proHA.NewWSBroadcaster(nil); r != nil {
		t.Fatal("NewWSBroadcaster(nil) should be nil")
	}
	if r := proHA.NewOrphanCleaner(nil, nil, nil); r != nil {
		t.Fatal("NewOrphanCleaner(nil, ...) should be nil")
	}
	if r := proHA.NewClusterInspector(nil); r != nil {
		t.Fatal("NewClusterInspector(nil) should be nil")
	}
	if r := proHA.NewWorkflowRunLocker(nil); r != nil {
		t.Fatal("NewWorkflowRunLocker(nil) should be nil")
	}
	if r := proHA.NewAuditExportLeaser(nil); r != nil {
		t.Fatal("NewAuditExportLeaser(nil) should be nil")
	}
	if r := proHA.NewRunnerCache(nil); r != nil {
		t.Fatal("NewRunnerCache(nil) should be nil")
	}
}

func TestHARedisRedisPingAuthAndClose(t *testing.T) {
	srv := newFakeRedis(t)
	srv.RequireAuth("semaphore", "s3cret")

	haRedis := newTestHA(t, srv, func(cfg *util.HAConfig) {
		cfg.Redis.User = "semaphore"
		cfg.Redis.Pass = "s3cret"
		cfg.Redis.DB = 2
	})
	if haRedis.Describe() != srv.Addr() {
		t.Fatalf("Describe = %q, want %q", haRedis.Describe(), srv.Addr())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := haRedis.Ping(ctx); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}
	// 通过底层客户端验证 AUTH/SELECT 握手后命令可用。
	if err := haRedis.RedisClient().Set(ctx, "k", "v", 0); err != nil {
		t.Fatalf("SET failed: %v", err)
	}
	v, ok, err := haRedis.RedisClient().Get(ctx, "k")
	if err != nil || !ok || v != "v" {
		t.Fatalf("GET = %q ok=%v err=%v", v, ok, err)
	}
	if err := haRedis.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err := haRedis.Ping(ctx); err == nil {
		t.Fatal("Ping after Close should fail")
	}

	// 错误密码应当让 Ping 报错。
	srv2 := newFakeRedis(t)
	srv2.RequireAuth("", "right")
	cfg := &util.HAConfig{Enabled: true, Redis: &util.HARedisConfig{Addr: srv2.Addr(), Pass: "wrong"}}
	setHATestConfig(t, cfg)
	bad := proHA.NewHARedis()
	if bad == nil {
		t.Fatal("NewHARedis returned nil")
	}
	t.Cleanup(func() { _ = bad.Close() })
	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	if err := bad.Ping(ctx2); err == nil {
		t.Fatal("Ping with wrong password should fail")
	}
}

func TestHARedisSentinelResolveAndFailover(t *testing.T) {
	sentinel := newFakeRedis(t)
	sentinel.SetSentinelName("mymaster")
	data1 := newFakeRedis(t)
	data2 := newFakeRedis(t)
	sentinel.SetSentinelMaster(data1.Addr())

	setHATestConfig(t, &util.HAConfig{
		Enabled: true,
		Engine:  util.HAEngineRedisSentinel,
		RedisSentinel: &util.HARedisSentinelConfig{
			MasterName: "mymaster",
			Addrs:      []string{sentinel.Addr()},
		},
	})
	haRedis := proHA.NewHARedis()
	if haRedis == nil {
		t.Fatal("NewHARedis returned nil for sentinel")
	}
	t.Cleanup(func() { _ = haRedis.Close() })
	if got := haRedis.Describe(); got != "sentinel/mymaster@"+sentinel.Addr() {
		t.Fatalf("Describe = %q", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := haRedis.Ping(ctx); err != nil {
		t.Fatalf("sentinel Ping failed: %v", err)
	}
	if err := haRedis.(*proHA.Redis).RedisClient().Set(ctx, "k", "v", 0); err != nil {
		t.Fatalf("SET via sentinel failed: %v", err)
	}

	// 模拟故障转移: 旧主库下线, sentinel 返回新主库地址。
	sentinel.SetSentinelMaster(data2.Addr())
	data1.Close()
	if err := haRedis.Ping(ctx); err != nil {
		t.Fatalf("Ping after failover failed: %v", err)
	}
	if err := haRedis.(*proHA.Redis).RedisClient().Set(ctx, "k2", "v2", 0); err != nil {
		t.Fatalf("SET after failover failed: %v", err)
	}
	v, ok, err := haRedis.(*proHA.Redis).RedisClient().Get(ctx, "k2")
	if err != nil || !ok || v != "v2" {
		t.Fatalf("GET after failover = %q ok=%v err=%v", v, ok, err)
	}
}

func TestNodeRegistryLifecycleAndHeartbeat(t *testing.T) {
	srv := newFakeRedis(t)
	haRedis := newTestHA(t, srv, func(cfg *util.HAConfig) { cfg.NodeID = "node-a" })
	regA := proHA.NewNodeRegistry(haRedis)
	if regA == nil {
		t.Fatal("NewNodeRegistry returned nil")
	}
	if regA.NodeID() != "node-a" {
		t.Fatalf("NodeID = %q", regA.NodeID())
	}
	if err := regA.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	t.Cleanup(regA.Stop)

	if got := regA.NodeCount(); got != 1 {
		t.Fatalf("NodeCount = %d, want 1", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	raw, ok, err := haRedis.RedisClient().Get(ctx, "ha:node:node-a")
	if err != nil || !ok {
		t.Fatalf("heartbeat key missing: ok=%v err=%v", ok, err)
	}
	var hb map[string]any
	if err = json.Unmarshal([]byte(raw), &hb); err != nil {
		t.Fatalf("heartbeat JSON invalid: %v", err)
	}
	for _, field := range []string{"started_at", "version", "last_heartbeat"} {
		if _, exists := hb[field]; !exists {
			t.Fatalf("heartbeat JSON missing field %q: %s", field, raw)
		}
	}
	ttl, err := haRedis.RedisClient().PTTL(ctx, "ha:node:node-a")
	if err != nil || ttl <= 0 {
		t.Fatalf("heartbeat PTTL = %d err=%v, want positive", ttl, err)
	}

	util.Config.HA.NodeID = "node-b"
	regB := proHA.NewNodeRegistry(haRedis)
	if regB == nil || regB.NodeID() != "node-b" {
		t.Fatalf("second registry NodeID = %v", regB)
	}
	if err := regB.Start(); err != nil {
		t.Fatalf("Start B failed: %v", err)
	}
	t.Cleanup(regB.Stop)
	if got := regB.NodeCount(); got != 2 {
		t.Fatalf("NodeCount = %d, want 2", got)
	}

	regA.Stop()
	if got := regB.NodeCount(); got != 1 {
		t.Fatalf("NodeCount after stop A = %d, want 1", got)
	}
	regB.Stop()
	if got := regB.NodeCount(); got != 0 {
		t.Fatalf("NodeCount after stop B = %d, want 0", got)
	}
}

func TestClusterInspectorNodesAndRedisInfo(t *testing.T) {
	srv := newFakeRedis(t)
	haRedis := newTestHA(t, srv, func(cfg *util.HAConfig) { cfg.NodeID = "node-self" })
	inspector := proHA.NewClusterInspector(haRedis)
	if inspector == nil {
		t.Fatal("NewClusterInspector returned nil")
	}

	regSelf := proHA.NewNodeRegistry(haRedis)
	if err := regSelf.Start(); err != nil {
		t.Fatalf("start self: %v", err)
	}
	t.Cleanup(regSelf.Stop)

	util.Config.HA.NodeID = "node-other"
	regOther := proHA.NewNodeRegistry(haRedis)
	if err := regOther.Start(); err != nil {
		t.Fatalf("start other: %v", err)
	}
	t.Cleanup(regOther.Stop)

	client := haRedis.RedisClient()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stale := map[string]any{
		"node_id":        "dead-node",
		"started_at":     time.Now().UTC().Add(-time.Hour),
		"version":        "old",
		"last_heartbeat": time.Now().UTC().Add(-time.Hour),
	}
	raw, _ := json.Marshal(stale)
	if err := client.Set(ctx, "ha:node:dead-node", string(raw), time.Hour); err != nil {
		t.Fatalf("seed dead heartbeat: %v", err)
	}
	_ = client.Set(ctx, "foo:1", "1", 0)
	_ = client.Set(ctx, "foo:2", "2", 0)

	nodes, err := inspector.Nodes()
	if err != nil {
		t.Fatalf("Nodes failed: %v", err)
	}
	if len(nodes) != 3 {
		t.Fatalf("Nodes len = %d, want 3: %+v", len(nodes), nodes)
	}
	byID := map[string]pro_interfaces.NodeInfo{}
	for _, n := range nodes {
		byID[n.NodeID] = n
	}
	if !byID["node-self"].IsSelf || !byID["node-self"].Alive {
		t.Fatalf("self node info = %+v", byID["node-self"])
	}
	if byID["node-other"].IsSelf || !byID["node-other"].Alive {
		t.Fatalf("other node info = %+v", byID["node-other"])
	}
	if byID["dead-node"].Alive || byID["dead-node"].IsSelf {
		t.Fatalf("dead node info = %+v", byID["dead-node"])
	}
	if byID["node-self"].Version != util.Version() || byID["node-self"].StartedAt.IsZero() || byID["node-self"].LastHeartbeat.IsZero() {
		t.Fatalf("node-self missing heartbeat fields: %+v", byID["node-self"])
	}

	rinfo, err := inspector.RedisInfo()
	if err != nil {
		t.Fatalf("RedisInfo failed: %v", err)
	}
	if !rinfo.Connected || rinfo.Version != "7.4.11" || rinfo.UsedMemoryBytes != 1234567 || rinfo.UsedMemory != "1.18M" {
		t.Fatalf("RedisInfo = %+v", rinfo)
	}
	if rinfo.Addr != srv.Addr() {
		t.Fatalf("RedisInfo.Addr = %q", rinfo.Addr)
	}
	if rinfo.TotalKeys < 5 {
		t.Fatalf("TotalKeys = %d, want >= 5", rinfo.TotalKeys)
	}
	if rinfo.KeyGroups["foo"] != 2 || rinfo.KeyGroups["ha"] < 3 {
		t.Fatalf("KeyGroups = %+v", rinfo.KeyGroups)
	}
	sum := 0
	for _, n := range rinfo.KeyGroups {
		sum += n
	}
	if sum != rinfo.TotalKeys {
		t.Fatalf("key groups sum %d != total %d", sum, rinfo.TotalKeys)
	}
}

type orphanStore struct {
	db.Store
	mu      sync.Mutex
	tasks   map[int]db.Task
	updates []db.Task
}

func newOrphanStore(tasks ...db.Task) *orphanStore {
	s := &orphanStore{tasks: map[int]db.Task{}}
	for _, task := range tasks {
		s.tasks[task.ID] = task
	}
	return s
}

func (s *orphanStore) GetTaskByID(taskID int) (db.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	task, ok := s.tasks[taskID]
	if !ok {
		return db.Task{}, db.ErrNotFound
	}
	return task, nil
}

func (s *orphanStore) UpdateTask(task db.Task) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tasks[task.ID] = task
	s.updates = append(s.updates, task)
	return nil
}

func (s *orphanStore) updatedIDs() map[int]db.Task {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[int]db.Task)
	for _, task := range s.updates {
		out[task.ID] = task
	}
	return out
}

type stubNodeRegistry struct{ id string }

func (r *stubNodeRegistry) Start() error   { return nil }
func (r *stubNodeRegistry) Stop()          {}
func (r *stubNodeRegistry) NodeCount() int { return 1 }
func (r *stubNodeRegistry) NodeID() string { return r.id }

func TestOrphanCleanerFailsDeadNodeTasks(t *testing.T) {
	srv := newFakeRedis(t)
	haRedis := newTestHA(t, srv, func(cfg *util.HAConfig) { cfg.NodeID = "self-node" })
	client := haRedis.RedisClient()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// alive-node 有心跳; dead-node 没有。
	aliveHB := map[string]any{
		"node_id":        "alive-node",
		"started_at":     time.Now().UTC().Add(-time.Minute),
		"version":        util.Version(),
		"last_heartbeat": time.Now().UTC(),
	}
	rawAlive, _ := json.Marshal(aliveHB)
	if err := client.Set(ctx, "ha:node:alive-node", string(rawAlive), time.Minute); err != nil {
		t.Fatal(err)
	}

	marshal := func(rec map[string]any) string {
		b, _ := json.Marshal(rec)
		return string(b)
	}
	// task 1 属于自己 -> 保留; task 2/3 属于 dead-node -> 回收; task 4 属于 alive-node -> 保留。
	for id, owner := range map[int]string{1: "self-node", 2: "dead-node", 3: "dead-node", 4: "alive-node"} {
		rec := map[string]any{
			"task_id": id, "project_id": 10, "template_id": 100, "status": "running",
			"username": "admin", "alias": "", "node_id": owner,
		}
		if id == 3 {
			rec["alias"] = "dead-alias"
		}
		field := jsonInt(id)
		if err := client.HSet(ctx, haredis.TaskRunningKey, map[string]string{field: marshal(rec)}); err != nil {
			t.Fatal(err)
		}
		_ = client.Set(ctx, haredis.TaskClaimPrefix+field, owner, time.Minute)
	}
	_ = client.HSet(ctx, haredis.TaskActivePrefix+"10", map[string]string{
		"2": marshal(map[string]any{"task_id": 2, "project_id": 10, "status": "running", "node_id": "dead-node"}),
		"4": marshal(map[string]any{"task_id": 4, "project_id": 10, "status": "running", "node_id": "alive-node"}),
	})
	_ = client.HSet(ctx, haredis.TaskAliasesKey, map[string]string{"dead-alias": "3"})
	_ = client.Set(ctx, haredis.TaskRuntimePrefix+"2", `{"username":"admin"}`, 0)

	store := newOrphanStore(
		db.Task{ID: 1, ProjectID: 10, Status: task_logger.TaskRunningStatus},
		db.Task{ID: 2, ProjectID: 10, Status: task_logger.TaskRunningStatus},
		db.Task{ID: 3, ProjectID: 10, Status: task_logger.TaskSuccessStatus},
		db.Task{ID: 4, ProjectID: 10, Status: task_logger.TaskRunningStatus},
	)
	cleaner := proHA.NewOrphanCleaner(haRedis, &stubNodeRegistry{id: "self-node"}, store)
	if cleaner == nil {
		t.Fatal("NewOrphanCleaner returned nil")
	}
	cleaner.Start()
	cleaner.Stop()

	updates := store.updatedIDs()
	if task, ok := updates[2]; !ok || task.Status != task_logger.TaskFailStatus || task.End == nil {
		t.Fatalf("task 2 update = %+v, ok=%v", task, ok)
	}
	if _, ok := updates[3]; ok {
		t.Fatal("already finished task 3 should not be updated in DB")
	}
	if _, ok := updates[1]; ok {
		t.Fatal("self-node task 1 should not be failed")
	}
	if _, ok := updates[4]; ok {
		t.Fatal("alive-node task 4 should not be failed")
	}

	running, err := client.HGetAll(ctx, haredis.TaskRunningKey)
	if err != nil {
		t.Fatal(err)
	}
	if len(running) != 2 {
		t.Fatalf("running records left = %d (%v), want 2 (task 1 and 4)", len(running), running)
	}
	if _, ok := running["2"]; ok {
		t.Fatal("dead task 2 still in running set")
	}
	if _, ok := running["3"]; ok {
		t.Fatal("dead task 3 still in running set")
	}
	if _, ok, _ := client.Get(ctx, haredis.TaskClaimPrefix+"2"); ok {
		t.Fatal("dead task 2 claim not removed")
	}
	if _, ok, _ := client.Get(ctx, haredis.TaskRuntimePrefix+"2"); ok {
		t.Fatal("dead task 2 runtime fields not removed")
	}
	if _, ok, _ := client.HGet(ctx, haredis.TaskAliasesKey, "dead-alias"); ok {
		t.Fatal("dead task alias not removed")
	}
	if _, ok, _ := client.HGet(ctx, haredis.TaskActivePrefix+"10", "2"); ok {
		t.Fatal("dead task active entry not removed")
	}
	if _, ok, _ := client.HGet(ctx, haredis.TaskActivePrefix+"10", "4"); !ok {
		t.Fatal("alive task active entry should remain")
	}
}

func jsonInt(v int) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestWorkflowRunLocker(t *testing.T) {
	srv := newFakeRedis(t)
	haRedis := newTestHA(t, srv, nil)
	locker := proHA.NewWorkflowRunLocker(haRedis)
	if locker == nil {
		t.Fatal("NewWorkflowRunLocker returned nil")
	}
	rel, ok := locker.TryLockRun(1, 2)
	if !ok || rel == nil {
		t.Fatal("first TryLockRun should succeed")
	}
	if _, ok := locker.TryLockRun(1, 2); ok {
		t.Fatal("second TryLockRun should fail while held")
	}
	relStart, ok := locker.TryLockStart(1, 3)
	if !ok {
		t.Fatal("TryLockStart should succeed")
	}
	if _, ok := locker.TryLockStart(1, 3); ok {
		t.Fatal("second TryLockStart should fail while held")
	}
	relStart()
	relStart() // 幂等
	if _, ok := locker.TryLockStart(1, 3); !ok {
		t.Fatal("TryLockStart after release should succeed")
	}
	rel()
	rel()
	rel2, ok := locker.TryLockRun(1, 2)
	if !ok {
		t.Fatal("TryLockRun after release should succeed")
	}
	rel2()
}

func TestAuditExportLeaser(t *testing.T) {
	srv := newFakeRedis(t)
	haRedis := newTestHA(t, srv, nil)
	client := haRedis.RedisClient()
	leaser := proHA.NewAuditExportLeaser(haRedis)
	if leaser == nil {
		t.Fatal("NewAuditExportLeaser returned nil")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	lease, ok, err := leaser.TryAcquire(ctx, "dest-1")
	if err != nil || !ok || lease == nil {
		t.Fatalf("TryAcquire = lease:%v ok:%v err:%v", lease, ok, err)
	}
	if !lease.Valid() {
		t.Fatal("lease should be valid right after acquire")
	}
	if _, ok, _ := leaser.TryAcquire(ctx, "dest-1"); ok {
		t.Fatal("second TryAcquire for same destination should fail")
	}
	select {
	case <-lease.Lost():
		t.Fatal("Lost should not fire while lease is held")
	default:
	}

	// 删除 redis key 后通过 Valid 立即发现丢失, Lost 被关闭。
	if _, err := client.Del(ctx, "ha:audit:lease:dest-1"); err != nil {
		t.Fatal(err)
	}
	if lease.Valid() {
		t.Fatal("lease should be invalid after key deletion")
	}
	select {
	case <-lease.Lost():
	default:
		t.Fatal("Lost should be closed after lease loss")
	}
	lease.Release()
	lease.Release()

	lease2, ok, err := leaser.TryAcquire(ctx, "dest-1")
	if err != nil || !ok {
		t.Fatalf("TryAcquire after release failed: ok=%v err=%v", ok, err)
	}
	if !lease2.Valid() {
		t.Fatal("lease2 should be valid")
	}
	lease2.Release()
	if lease2.Valid() {
		t.Fatal("lease2 should be invalid after release")
	}
	select {
	case <-lease2.Lost():
	default:
		t.Fatal("Lost should fire on release")
	}

	// 通过删除 key 触发后台续租检测丢失。
	lease3, ok, err := leaser.TryAcquire(ctx, "dest-2")
	if err != nil || !ok {
		t.Fatalf("TryAcquire dest-2 failed: ok=%v err=%v", ok, err)
	}
	_, _ = client.Del(ctx, "ha:audit:lease:dest-2")
	select {
	case <-lease3.Lost():
	case <-time.After(3 * time.Second):
		t.Fatal("Lost did not fire after lease key deletion")
	}
	if lease3.Valid() {
		t.Fatal("lease3 should be invalid after loss")
	}
	lease3.Release()
}

func TestRunnerCacheSharedInvalidation(t *testing.T) {
	srv := newFakeRedis(t)
	haRedis := newTestHA(t, srv, nil)
	cacheA := proHA.NewRunnerCache(haRedis)
	cacheB := proHA.NewRunnerCache(haRedis)
	if cacheA == nil || cacheB == nil {
		t.Fatal("NewRunnerCache returned nil")
	}
	runner := db.Runner{ID: 1, Name: "r1", Token: "tok"}

	if _, _, ok := cacheA.Get("tok"); ok {
		t.Fatal("empty cache should miss")
	}
	_, gen, ok := cacheA.Get("tok")
	if ok {
		t.Fatal("empty cache should miss")
	}
	cacheA.Put("tok", runner, gen)
	got, gen2, ok := cacheA.Get("tok")
	if !ok || got.ID != 1 || got.Name != "r1" || gen2 != gen {
		t.Fatalf("cache hit = %+v gen=%d ok=%v", got, gen2, ok)
	}

	// 另一节点失效后, 本节点下一次 Get 看到共享代数变化 -> miss。
	cacheB.Invalidate()
	if _, _, ok := cacheA.Get("tok"); ok {
		t.Fatal("cacheA should miss after cacheB Invalidate")
	}

	// Get 与 Put 之间发生失效时, 旧 generation 的 Put 必须被丢弃。
	_, gen, _ = cacheA.Get("tok")
	cacheB.Invalidate()
	cacheA.Put("tok", runner, gen)
	if _, _, ok := cacheA.Get("tok"); ok {
		t.Fatal("stale Put after Invalidate must not populate cache")
	}

	// Forget 只影响指定 token 且对其它缓存实例可见。
	_, gen, _ = cacheA.Get("tok")
	cacheA.Put("tok", runner, gen)
	cacheB.Forget("tok")
	if _, _, ok := cacheA.Get("tok"); ok {
		t.Fatal("cacheA should miss after cacheB Forget")
	}

	// 后端不可用时 fail open: 当作 miss, 不 panic。
	srv.Close()
	if _, _, ok := cacheA.Get("tok"); ok {
		t.Fatal("cache should fail open to miss when Redis is down")
	}
	cacheA.Put("tok", runner, 0)
	cacheA.Invalidate()
}

func TestScheduleDeduplicator(t *testing.T) {
	srv := newFakeRedis(t)
	haRedis := newTestHA(t, srv, nil)
	dedup := proHA.NewScheduleDeduplicator(haRedis)
	if dedup == nil {
		t.Fatal("NewScheduleDeduplicator returned nil")
	}
	if !dedup.TryLockExecution(7) {
		t.Fatal("first TryLockExecution should succeed")
	}
	if dedup.TryLockExecution(7) {
		t.Fatal("second TryLockExecution should fail")
	}

	// 并发触发同一个计划, 只能有一个节点成功。
	var success atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if dedup.TryLockExecution(99) {
				success.Add(1)
			}
		}()
	}
	wg.Wait()
	if success.Load() != 1 {
		t.Fatalf("concurrent schedule lock successes = %d, want 1", success.Load())
	}
}

func TestWSBroadcasterPublishAndSubscribe(t *testing.T) {
	srv := newFakeRedis(t)
	haRedis := newTestHA(t, srv, nil)
	b1 := proHA.NewWSBroadcaster(haRedis)
	b2 := proHA.NewWSBroadcaster(haRedis)
	if b1 == nil || b2 == nil {
		t.Fatal("NewWSBroadcaster returned nil")
	}
	b1.Start()
	b2.Start()
	t.Cleanup(func() {
		b1.Stop()
		b2.Stop()
	})

	raw := haredis.New(haredis.Options{Addr: srv.Addr()})
	t.Cleanup(func() { _ = raw.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	sub, err := raw.Subscribe(ctx, haredis.WSChannel)
	if err != nil {
		t.Fatalf("raw subscribe failed: %v", err)
	}
	t.Cleanup(sub.Close)

	b1.Publish(42, []byte("hello ws"))

	select {
	case msg := <-sub.Messages():
		var env struct {
			Origin  string `json:"origin"`
			UserID  int    `json:"user_id"`
			Message []byte `json:"message"`
		}
		if err = json.Unmarshal([]byte(msg.Payload), &env); err != nil {
			t.Fatalf("ws envelope invalid: %v (%q)", err, msg.Payload)
		}
		if env.UserID != 42 || string(env.Message) != "hello ws" || env.Origin == "" {
			t.Fatalf("ws envelope = %+v", env)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("did not receive websocket broadcast message")
	}

	// Stop 幂等且不阻塞。
	b1.Stop()
	b1.Stop()
}
