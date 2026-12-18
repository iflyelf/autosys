package profeatures

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pkg/task_logger"
	"github.com/semaphoreui/semaphore/pro/pkg/haredis"
	proHA "github.com/semaphoreui/semaphore/pro/services/ha"
	proTasks "github.com/semaphoreui/semaphore/pro/services/tasks"
	coretasks "github.com/semaphoreui/semaphore/services/tasks"
	"github.com/semaphoreui/semaphore/util"
)

func newTestTaskStore(t *testing.T, srv *fakeRedis, nodeID string) (*proHA.Redis, *proTasks.RedisTaskStateStore) {
	t.Helper()
	haRedis := newTestHA(t, srv, func(cfg *util.HAConfig) { cfg.NodeID = nodeID })
	store := proTasks.NewTaskStateStore(haRedis)
	rs, ok := store.(*proTasks.RedisTaskStateStore)
	if !ok {
		t.Fatalf("NewTaskStateStore returned %T, want *RedisTaskStateStore", store)
	}
	return haRedis, rs
}

func haTaskRunner(id, projectID, templateID int, status task_logger.TaskStatus) *coretasks.TaskRunner {
	return &coretasks.TaskRunner{
		Task: db.Task{
			ID:         id,
			ProjectID:  projectID,
			TemplateID: templateID,
			Status:     status,
		},
		Username: "admin",
	}
}

func TestTaskStateStoreFactoryMemoryFallback(t *testing.T) {
	store := proTasks.NewTaskStateStore(nil)
	if _, ok := store.(*coretasks.MemoryTaskStateStore); !ok {
		t.Fatalf("NewTaskStateStore(nil) returned %T, want memory store", store)
	}
	store.Enqueue(haTaskRunner(1, 1, 1, task_logger.TaskWaitingStatus))
	if store.QueueLen() != 1 {
		t.Fatal("memory fallback store is not working")
	}
}

func TestRedisTaskStateStoreQueueAndOwnership(t *testing.T) {
	srv := newFakeRedis(t)
	haA, storeA := newTestTaskStore(t, srv, "node-a")
	_, storeB := newTestTaskStore(t, srv, "node-b")
	client := haA.RedisClient()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	tr1 := haTaskRunner(1, 10, 100, task_logger.TaskWaitingStatus)
	tr1.Alias = "alias-1"
	storeA.Enqueue(tr1)

	if storeB.QueueLen() != 1 {
		t.Fatalf("B QueueLen = %d, want 1 (shared queue)", storeB.QueueLen())
	}
	q := storeB.QueueGet(0)
	if q == nil || q.Task.ID != 1 || q.Task.ProjectID != 10 || q.Task.TemplateID != 100 {
		t.Fatalf("B QueueGet(0) = %+v", q)
	}
	rangeB := storeB.QueueRange()
	if len(rangeB) != 1 || rangeB[0].Task.ID != 1 || rangeB[0].Username != "admin" || rangeB[0].Alias != "alias-1" {
		t.Fatalf("B QueueRange = %+v", rangeB)
	}

	if !storeA.ClaimAndDequeue(1) {
		t.Fatal("A ClaimAndDequeue(1) should succeed")
	}
	if storeA.QueueLen() != 0 || storeB.QueueLen() != 0 {
		t.Fatalf("queue should be empty after claim: A=%d B=%d", storeA.QueueLen(), storeB.QueueLen())
	}
	if storeB.ClaimAndDequeue(1) {
		t.Fatal("second claim of task 1 should fail")
	}
	if storeA.RunningCount() != 1 || storeB.RunningCount() != 1 {
		t.Fatalf("running count A=%d B=%d, want 1", storeA.RunningCount(), storeB.RunningCount())
	}
	if owner, ok, err := client.Get(ctx, haredis.TaskClaimPrefix+"1"); err != nil || !ok || owner != "node-a" {
		t.Fatalf("claim key = %q ok=%v err=%v, want node-a", owner, ok, err)
	}
	if pttl, err := client.PTTL(ctx, haredis.TaskClaimPrefix+"1"); err != nil || pttl <= 0 {
		t.Fatalf("claim PTTL = %d err=%v, want > 0", pttl, err)
	}
	if owned := storeA.OwnedRunningRange(); len(owned) != 1 || owned[0].Task.ID != 1 {
		t.Fatalf("A OwnedRunningRange = %+v", owned)
	}
	if owned := storeB.OwnedRunningRange(); len(owned) != 0 {
		t.Fatalf("B OwnedRunningRange = %+v, want empty", owned)
	}
	if running := storeB.RunningRange(); len(running) != 1 || running[0].Task.ID != 1 {
		t.Fatalf("B RunningRange = %+v", running)
	}

	// 队列按值删除与按下标删除。
	storeB.Enqueue(haTaskRunner(2, 10, 100, task_logger.TaskWaitingStatus))
	storeB.Enqueue(haTaskRunner(3, 10, 100, task_logger.TaskWaitingStatus))
	storeA.DequeueByID(2)
	if storeB.QueueLen() != 1 || storeB.QueueGet(0).Task.ID != 3 {
		t.Fatalf("queue after DequeueByID(2) len=%d", storeB.QueueLen())
	}
	if err := storeB.DequeueAt(0); err != nil || storeB.QueueLen() != 0 {
		t.Fatalf("DequeueAt(0) err=%v len=%d", err, storeB.QueueLen())
	}
	if storeA.ClaimAndDequeue(999) {
		t.Fatal("claim unknown task should fail")
	}

	// 并发 ClaimAndDequeue 只能有一个节点成功。
	storeA.Enqueue(haTaskRunner(5, 10, 100, task_logger.TaskWaitingStatus))
	var wins atomicInt32
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		store := storeB
		if i%2 == 0 {
			store = storeA
		}
		go func(s *proTasks.RedisTaskStateStore) {
			defer wg.Done()
			if s.ClaimAndDequeue(5) {
				wins.add(1)
			}
		}(store)
	}
	wg.Wait()
	if wins.load() != 1 {
		t.Fatalf("concurrent ClaimAndDequeue successes = %d, want 1", wins.load())
	}
	if storeB.RunningCount() != 2 {
		t.Fatalf("RunningCount = %d, want 2", storeB.RunningCount())
	}

	snap := storeB.Snapshot()
	if len(snap.Queue) != 0 || len(snap.Running) != 2 {
		t.Fatalf("snapshot queue=%d running=%d", len(snap.Queue), len(snap.Running))
	}
	if len(snap.Claims) != 2 {
		t.Fatalf("snapshot claims = %v, want 2 entries", snap.Claims)
	}
	for _, rec := range snap.Running {
		if rec.NodeID == "" {
			t.Fatalf("running record missing NodeID: %+v", rec)
		}
	}
}

// atomicInt32 避免额外导入 sync/atomic 的小封装。
type atomicInt32 struct {
	mu sync.Mutex
	v  int
}

func (a *atomicInt32) add(n int) {
	a.mu.Lock()
	a.v += n
	a.mu.Unlock()
}

func (a *atomicInt32) load() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.v
}

func TestRedisTaskStateStoreAliasesActiveRuntimeAndBroadcast(t *testing.T) {
	srv := newFakeRedis(t)
	haA, storeA := newTestTaskStore(t, srv, "node-a")
	haB, storeB := newTestTaskStore(t, srv, "node-b")
	client := haA.RedisClient()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	runnerID := 7
	version := "v1"
	tr1 := haTaskRunner(1, 10, 100, task_logger.TaskRunningStatus)
	tr1.Alias = "my-alias"
	tr1.Task.RunnerID = &runnerID
	tr1.IncomingVersion = &version

	storeA.SetRunning(tr1)
	storeA.SetAlias("my-alias", tr1)
	storeA.AddActive(10, tr1)
	storeA.UpdateRuntimeFields(tr1)

	gotAlias := storeB.GetByAlias("my-alias")
	if gotAlias == nil || gotAlias.Task.ID != 1 || gotAlias.Username != "admin" || gotAlias.Alias != "my-alias" {
		t.Fatalf("B GetByAlias = %+v", gotAlias)
	}
	if active := storeB.GetActive(10); len(active) != 1 || active[0].Task.ID != 1 {
		t.Fatalf("B GetActive = %+v", active)
	}
	if storeB.ActiveCount(10) != 1 {
		t.Fatalf("B ActiveCount = %d", storeB.ActiveCount(10))
	}
	loaded := &coretasks.TaskRunner{Task: db.Task{ID: 1}}
	storeB.LoadRuntimeFields(loaded)
	if loaded.Username != "admin" || loaded.Alias != "my-alias" {
		t.Fatalf("loaded username=%q alias=%q", loaded.Username, loaded.Alias)
	}
	if loaded.Task.RunnerID == nil || *loaded.Task.RunnerID != 7 {
		t.Fatalf("loaded RunnerID = %v", loaded.Task.RunnerID)
	}
	if loaded.IncomingVersion == nil || *loaded.IncomingVersion != "v1" {
		t.Fatalf("loaded IncomingVersion = %v", loaded.IncomingVersion)
	}
	if _, ok, err := client.Get(ctx, haredis.TaskRuntimePrefix+"1"); err != nil || !ok {
		t.Fatalf("runtime key missing: ok=%v err=%v", ok, err)
	}

	snap := storeB.Snapshot()
	if snap.Aliases["my-alias"] != 1 {
		t.Fatalf("snapshot aliases = %+v", snap.Aliases)
	}
	if recs := snap.ActiveByProj[10]; len(recs) != 1 || recs[0].TaskID != 1 {
		t.Fatalf("snapshot active = %+v", snap.ActiveByProj)
	}

	storeA.RemoveActive(10, 1)
	if storeB.ActiveCount(10) != 0 {
		t.Fatal("RemoveActive did not remove shared active entry")
	}
	storeB.DeleteAlias("my-alias")
	if storeA.GetByAlias("my-alias") != nil {
		t.Fatal("DeleteAlias did not remove shared alias")
	}

	// finalize 跨节点互斥。
	if !storeA.TryFinalize(1) {
		t.Fatal("A TryFinalize should succeed")
	}
	if storeB.TryFinalize(1) {
		t.Fatal("B TryFinalize should fail while A holds lock")
	}
	storeA.DeleteFinalize(1)
	if !storeB.TryFinalize(1) {
		t.Fatal("B TryFinalize should succeed after delete")
	}
	storeB.DeleteFinalize(1)

	// claim 跨节点互斥。
	if !storeA.TryClaim(100) {
		t.Fatal("A TryClaim should succeed")
	}
	if storeB.TryClaim(100) {
		t.Fatal("B TryClaim should fail while A owns claim")
	}
	storeA.DeleteClaim(100)
	if !storeB.TryClaim(100) {
		t.Fatal("B TryClaim should succeed after A releases")
	}

	// 跨节点任务停止广播。
	stops := make(chan int, 1)
	storeB.SetTaskStopHandler(func(taskID int) {
		stops <- taskID
	})
	storeA.BroadcastTaskStop(55)
	select {
	case got := <-stops:
		if got != 55 {
			t.Fatalf("stop broadcast taskID = %d, want 55", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("did not receive task stop broadcast")
	}

	_ = haB
}

func TestRedisTaskStateStoreHydratorAndClearTasks(t *testing.T) {
	srv := newFakeRedis(t)
	haA, storeA := newTestTaskStore(t, srv, "node-a")
	_, storeB := newTestTaskStore(t, srv, "node-b")
	client := haA.RedisClient()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	hydratorCalled := false
	if err := storeB.Start(func(taskID int, projectID int) (*coretasks.TaskRunner, error) {
		hydratorCalled = true
		tr := haTaskRunner(taskID, projectID, 100, task_logger.TaskRunningStatus)
		tr.Username = ""
		tr.Template = db.Template{ID: 100, Name: "hydrated-template"}
		return tr, nil
	}); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	tr := haTaskRunner(1, 10, 100, task_logger.TaskWaitingStatus)
	tr.Username = "alice"
	tr.Alias = "al"
	storeA.Enqueue(tr)
	// 同一节点返回本地原始指针, 保留 Template/job 等运行时字段。
	if local := storeA.QueueGet(0); local != tr {
		t.Fatalf("local QueueGet should return original pointer: %p vs %p", local, tr)
	}
	// 另一个节点从 Redis 读取时通过 hydrator 重建 TaskRunner。
	got := storeB.QueueGet(0)
	if got == nil || got.Template.Name != "hydrated-template" {
		t.Fatalf("hydrated QueueGet = %+v", got)
	}
	if !hydratorCalled {
		t.Fatal("hydrator was not called")
	}
	if got.Username != "alice" || got.Alias != "al" {
		t.Fatalf("hydrator fallback runtime fields username=%q alias=%q", got.Username, got.Alias)
	}
	storeA.DequeueByID(1)

	// 构造各种记录后执行全量 ClearTasks。
	storeA.Enqueue(haTaskRunner(11, 10, 100, task_logger.TaskWaitingStatus))
	storeA.Enqueue(haTaskRunner(12, 10, 100, task_logger.TaskWaitingStatus))
	storeA.SetRunning(haTaskRunner(13, 10, 100, task_logger.TaskRunningStatus))
	storeA.AddActive(20, haTaskRunner(14, 20, 200, task_logger.TaskRunningStatus))
	storeA.SetAlias("a", haTaskRunner(15, 30, 300, task_logger.TaskRunningStatus))
	storeA.TryClaim(16)
	runtimeTask := haTaskRunner(17, 40, 400, task_logger.TaskRunningStatus)
	storeA.UpdateRuntimeFields(runtimeTask)

	res, err := storeA.ClearTasks(coretasks.ClearScope{
		Queue: true, Running: true, Active: true, Aliases: true, Claims: true, RuntimeFields: true,
	})
	if err != nil {
		t.Fatalf("ClearTasks failed: %v", err)
	}
	wantPerGroup := map[string]int{
		"queue": 2, "running": 1, "active": 1, "aliases": 1, "claims": 2, "runtime_fields": 1,
	}
	for group, want := range wantPerGroup {
		if res.PerGroup[group] != want {
			t.Fatalf("PerGroup[%q] = %d, want %d (all=%v)", group, res.PerGroup[group], want, res.PerGroup)
		}
	}
	wantDeleted := 0
	for _, n := range wantPerGroup {
		wantDeleted += n
	}
	if res.DeletedKeys != wantDeleted {
		t.Fatalf("DeletedKeys = %d, want %d", res.DeletedKeys, wantDeleted)
	}
	snap := storeA.Snapshot()
	if len(snap.Queue) != 0 || len(snap.Running) != 0 || len(snap.ActiveByProj) != 0 || len(snap.Aliases) != 0 || len(snap.Claims) != 0 {
		t.Fatalf("snapshot after clear = %+v", snap)
	}
	if exists, _ := client.Exists(ctx, haredis.TaskRuntimePrefix+"17"); exists != 0 {
		t.Fatal("runtime key not removed by ClearTasks")
	}

	// 空 scope 不清任何数据, 也不返回错误。
	storeA.Enqueue(haTaskRunner(21, 10, 100, task_logger.TaskWaitingStatus))
	res2, err := storeA.ClearTasks(coretasks.ClearScope{})
	if err != nil || res2.DeletedKeys != 0 {
		t.Fatalf("empty ClearTasks res=%+v err=%v", res2, err)
	}
	if storeA.QueueLen() != 1 {
		t.Fatal("empty ClearTasks should not remove queue entries")
	}
}
