package tasks

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pkg/task_logger"
	"github.com/semaphoreui/semaphore/pro/pkg/haredis"
	coretasks "github.com/semaphoreui/semaphore/services/tasks"
	"github.com/semaphoreui/semaphore/util"
	log "github.com/sirupsen/logrus"
)

const (
	taskStateOpTimeout    = 3 * time.Second
	taskClaimTTL          = 60 * time.Second
	taskClaimRenewEvery   = 15 * time.Second
	taskFinalizeLockTTL   = 2 * time.Minute
	taskStopSubscribeWait = 300 * time.Millisecond
)

// RedisTaskStateStore 是 HA 模式下由所有节点共享的 TaskStateStore 实现。
//
// 数据结构 (全部位于同一个 Redis DB):
//   - tasks:queue                 list,   等待队列 (task ID)
//   - tasks:running               hash,   taskID -> TaskRecord JSON
//   - tasks:records               hash,   taskID -> TaskRecord JSON (队列/运行/活跃/别名共用的元数据)
//   - tasks:aliases               hash,   alias -> taskID
//   - tasks:active:<projectID>    hash,   taskID -> TaskRecord JSON
//   - tasks:claim:<taskID>        string, 当前拥有该任务的 nodeID (带 TTL, 由所有者续期)
//   - tasks:finalize:<taskID>     string, 跨节点 finalize 互斥 SETNX 锁
//   - tasks:runtime:<taskID>      string, TaskRunner 运行时字段 JSON (UpdateRuntimeFields)
//
// 队列操作使用 Redis list 原子 LREM/SET NX, 保证多节点并发时一个任务只会被
// 一个节点领取; 任务被领取后 claim key 带 TTL, 节点心跳/claim 续期协程会定期
// 延长, 节点崩溃后 claim 过期, 由 OrphanCleaner 回收。
type RedisTaskStateStore struct {
	client *haredis.Client
	nodeID string

	mu          sync.RWMutex
	hydrator    coretasks.TaskRunnerHydrator
	stopHandler func(int)

	// 本地 TaskRunner 指针缓存: 本节点创建/领取的任务必须返回原始指针,
	// 以保留 job、dispatching、currentState 等非持久化运行时字段 (reconciler
	// 依赖 dispatching 判断任务是否仍有本地 goroutine, stop 流程依赖原始
	// job 能真正 kill 进程)。远端节点的任务仍从 Redis 记录 + hydrator 重建。
	localMu      sync.RWMutex
	localQueue   map[int]*coretasks.TaskRunner
	localRunning map[int]*coretasks.TaskRunner
	localActive  map[int]*coretasks.TaskRunner
	localAliases map[string]*coretasks.TaskRunner

	stopSubMu      sync.Mutex
	stopSubStarted bool
	stopSub        *haredis.Subscription

	bgOnce sync.Once
}

type taskRuntimeFields struct {
	RunnerID        *int    `json:"runner_id,omitempty"`
	Username        string  `json:"username,omitempty"`
	IncomingVersion *string `json:"incoming_version,omitempty"`
	Alias           string  `json:"alias,omitempty"`
}

var (
	_ coretasks.TaskStateStore      = (*RedisTaskStateStore)(nil)
	_ coretasks.TaskStateInspector  = (*RedisTaskStateStore)(nil)
	_ coretasks.TaskStopBroadcaster = (*RedisTaskStateStore)(nil)
)

func newRedisTaskStateStore(client *haredis.Client) *RedisTaskStateStore {
	return &RedisTaskStateStore{
		client:       client,
		nodeID:       resolveStoreNodeID(),
		localQueue:   make(map[int]*coretasks.TaskRunner),
		localRunning: make(map[int]*coretasks.TaskRunner),
		localActive:  make(map[int]*coretasks.TaskRunner),
		localAliases: make(map[string]*coretasks.TaskRunner),
	}
}

func resolveStoreNodeID() string {
	if util.Config != nil && util.Config.HA != nil {
		if util.Config.HA.NodeID == "" {
			util.InitHANodeID()
		}
		if util.Config.HA.NodeID != "" {
			return util.Config.HA.NodeID
		}
	}
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err == nil {
		return hex.EncodeToString(buf)
	}
	return strconv.FormatInt(time.Now().UnixNano(), 36)
}

// NodeID 返回该存储实例绑定的节点 ID (便于诊断/测试)。
func (s *RedisTaskStateStore) NodeID() string { return s.nodeID }

func (s *RedisTaskStateStore) localQueueRunner(taskID int) *coretasks.TaskRunner {
	s.localMu.RLock()
	tr := s.localQueue[taskID]
	s.localMu.RUnlock()
	if tr != nil && tr.Task.ID == taskID {
		return tr
	}
	return nil
}

func (s *RedisTaskStateStore) localRunningRunner(taskID int) *coretasks.TaskRunner {
	s.localMu.RLock()
	tr := s.localRunning[taskID]
	s.localMu.RUnlock()
	if tr != nil && tr.Task.ID == taskID {
		return tr
	}
	return nil
}

func (s *RedisTaskStateStore) localActiveRunner(taskID int) *coretasks.TaskRunner {
	s.localMu.RLock()
	tr := s.localActive[taskID]
	s.localMu.RUnlock()
	if tr != nil && tr.Task.ID == taskID {
		return tr
	}
	return nil
}

func (s *RedisTaskStateStore) localAnyRunner(taskID int) *coretasks.TaskRunner {
	if tr := s.localRunningRunner(taskID); tr != nil {
		return tr
	}
	if tr := s.localQueueRunner(taskID); tr != nil {
		return tr
	}
	return s.localActiveRunner(taskID)
}

// ---------------------------------------------------------------------------
// 基础工具
// ---------------------------------------------------------------------------

func (s *RedisTaskStateStore) opContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), taskStateOpTimeout)
}

func (s *RedisTaskStateStore) getHydrator() coretasks.TaskRunnerHydrator {
	s.mu.RLock()
	h := s.hydrator
	s.mu.RUnlock()
	return h
}

func recordFromRunner(t *coretasks.TaskRunner) coretasks.TaskRecord {
	if t == nil {
		return coretasks.TaskRecord{}
	}
	rec := coretasks.TaskRecord{
		TaskID:     t.Task.ID,
		ProjectID:  t.Task.ProjectID,
		TemplateID: t.Task.TemplateID,
		Status:     string(t.Task.Status),
		Username:   t.Username,
		Alias:      t.Alias,
	}
	if t.Task.RunnerID != nil {
		rec.RunnerID = *t.Task.RunnerID
	}
	return rec
}

func recordStatus(rec coretasks.TaskRecord) task_logger.TaskStatus {
	return task_logger.TaskStatus(rec.Status)
}

func marshalRecord(rec coretasks.TaskRecord) string {
	b, err := json.Marshal(rec)
	if err != nil {
		return "{}"
	}
	return string(b)
}

func parseRecord(raw string) (coretasks.TaskRecord, bool) {
	var rec coretasks.TaskRecord
	if err := json.Unmarshal([]byte(raw), &rec); err != nil {
		return coretasks.TaskRecord{}, false
	}
	return rec, true
}

func (s *RedisTaskStateStore) saveRecordAndMaybeRunning(ctx context.Context, rec coretasks.TaskRecord) {
	idStr := strconv.Itoa(rec.TaskID)
	payload := marshalRecord(rec)
	_ = s.client.HSet(ctx, haredis.TaskRecordsKey, map[string]string{idStr: payload})

	// 若任务当前在运行集合中, 同步更新 running 快照。
	if _, ok, err := s.client.HGet(ctx, haredis.TaskRunningKey, idStr); err == nil && ok {
		_ = s.client.HSet(ctx, haredis.TaskRunningKey, map[string]string{idStr: payload})
	}
	// 若任务在某个项目活跃集合中, 同步更新状态。
	if rec.ProjectID != 0 {
		activeKey := haredis.TaskActivePrefix + strconv.Itoa(rec.ProjectID)
		if _, ok, err := s.client.HGet(ctx, activeKey, idStr); err == nil && ok {
			_ = s.client.HSet(ctx, activeKey, map[string]string{idStr: payload})
		}
	}
}

func (s *RedisTaskStateStore) loadRecord(ctx context.Context, idStr string) (coretasks.TaskRecord, bool) {
	raw, ok, err := s.client.HGet(ctx, haredis.TaskRecordsKey, idStr)
	if err != nil || !ok {
		return coretasks.TaskRecord{}, false
	}
	return parseRecord(raw)
}

func (s *RedisTaskStateStore) loadAllRecords(ctx context.Context) map[string]coretasks.TaskRecord {
	res := make(map[string]coretasks.TaskRecord)
	items, err := s.client.HGetAll(ctx, haredis.TaskRecordsKey)
	if err != nil {
		return res
	}
	for field, raw := range items {
		if rec, ok := parseRecord(raw); ok {
			res[field] = rec
		}
	}
	return res
}

func (s *RedisTaskStateStore) hydrateRecord(rec coretasks.TaskRecord) *coretasks.TaskRunner {
	if rec.TaskID == 0 {
		return nil
	}
	if hydrator := s.getHydrator(); hydrator != nil && rec.ProjectID != 0 {
		if tr, err := hydrator(rec.TaskID, rec.ProjectID); err == nil && tr != nil {
			s.LoadRuntimeFields(tr)
			if tr.Username == "" {
				tr.Username = rec.Username
			}
			if tr.Alias == "" {
				tr.Alias = rec.Alias
			}
			return tr
		}
	}

	task := db.Task{
		ID:         rec.TaskID,
		ProjectID:  rec.ProjectID,
		TemplateID: rec.TemplateID,
		Status:     recordStatus(rec),
	}
	if rec.RunnerID != 0 {
		runnerID := rec.RunnerID
		task.RunnerID = &runnerID
	}
	tr := &coretasks.TaskRunner{
		Task:     task,
		Username: rec.Username,
		Alias:    rec.Alias,
	}
	s.LoadRuntimeFields(tr)
	if tr.Username == "" {
		tr.Username = rec.Username
	}
	if tr.Alias == "" {
		tr.Alias = rec.Alias
	}
	return tr
}

func (s *RedisTaskStateStore) hydrateRecords(recs []coretasks.TaskRecord) []*coretasks.TaskRunner {
	out := make([]*coretasks.TaskRunner, 0, len(recs))
	for _, rec := range recs {
		if tr := s.hydrateRecord(rec); tr != nil {
			out = append(out, tr)
		}
	}
	return out
}

func sortRecords(recs []coretasks.TaskRecord) {
	sort.Slice(recs, func(i, j int) bool { return recs[i].TaskID < recs[j].TaskID })
}

// ---------------------------------------------------------------------------
// 生命周期 & 后台协程
// ---------------------------------------------------------------------------

// Start 注入 hydrator, 启动 claim 续期与跨节点停止广播订阅。
func (s *RedisTaskStateStore) Start(hydrator coretasks.TaskRunnerHydrator) error {
	if s == nil || s.client == nil {
		return nil
	}
	s.mu.Lock()
	s.hydrator = hydrator
	s.mu.Unlock()

	s.bgOnce.Do(func() {
		go s.claimRenewLoop()
	})
	s.ensureStopSubscription()
	return nil
}

func (s *RedisTaskStateStore) claimRenewLoop() {
	ticker := time.NewTicker(taskClaimRenewEvery)
	defer ticker.Stop()
	for range ticker.C {
		if s.client.Closed() {
			return
		}
		s.renewOwnedClaims()
	}
}

func (s *RedisTaskStateStore) renewOwnedClaims() {
	ctx, cancel := s.opContext()
	defer cancel()
	records, err := s.client.HGetAll(ctx, haredis.TaskRunningKey)
	if err != nil {
		return
	}
	for field, raw := range records {
		rec, ok := parseRecord(raw)
		if !ok {
			continue
		}
		claimKey := haredis.TaskClaimPrefix + field
		cur, exists, err := s.client.Get(ctx, claimKey)
		if err != nil {
			continue
		}
		if exists {
			if cur == s.nodeID {
				_, _ = s.client.PExpire(ctx, claimKey, taskClaimTTL)
			}
			continue
		}
		if rec.NodeID == s.nodeID {
			_ = s.client.Set(ctx, claimKey, s.nodeID, taskClaimTTL)
		}
	}
}

func (s *RedisTaskStateStore) ensureStopSubscription() {
	if s == nil || s.client == nil {
		return
	}
	s.stopSubMu.Lock()
	if s.stopSubStarted {
		s.stopSubMu.Unlock()
		return
	}
	s.stopSubStarted = true
	s.stopSubMu.Unlock()

	// 同步完成首次订阅确认, 保证 SetTaskStopHandler/Start 返回后立刻
	// BroadcastTaskStop 的消息不会因为订阅尚未生效而丢失。
	ctx, cancel := context.WithTimeout(context.Background(), taskStateOpTimeout)
	sub, err := s.client.Subscribe(ctx, haredis.TaskStopChannel)
	cancel()
	if err == nil {
		s.stopSubMu.Lock()
		s.stopSub = sub
		s.stopSubMu.Unlock()
	}
	go s.stopSubLoop(sub)
}

func (s *RedisTaskStateStore) stopSubLoop(initial *haredis.Subscription) {
	sub := initial
	for {
		if s.client.Closed() {
			return
		}
		if sub == nil {
			ctx, cancel := context.WithTimeout(context.Background(), taskStateOpTimeout)
			var err error
			sub, err = s.client.Subscribe(ctx, haredis.TaskStopChannel)
			cancel()
			if err != nil {
				if s.client.Closed() {
					return
				}
				time.Sleep(taskStopSubscribeWait)
				continue
			}
			s.stopSubMu.Lock()
			s.stopSub = sub
			s.stopSubMu.Unlock()
		}

		for msg := range sub.Messages() {
			taskID, err := strconv.Atoi(msg.Payload)
			if err != nil {
				continue
			}
			s.mu.RLock()
			handler := s.stopHandler
			s.mu.RUnlock()
			if handler != nil {
				go handler(taskID)
			}
		}

		s.stopSubMu.Lock()
		if s.stopSub == sub {
			s.stopSub = nil
		}
		s.stopSubMu.Unlock()
		sub = nil

		if s.client.Closed() {
			return
		}
		time.Sleep(taskStopSubscribeWait)
	}
}

// BroadcastTaskStop 通过 Pub/Sub 通知所有节点停止指定任务 (fire-and-forget)。
func (s *RedisTaskStateStore) BroadcastTaskStop(taskID int) {
	if s == nil || s.client == nil || s.client.Closed() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := s.client.Publish(ctx, haredis.TaskStopChannel, strconv.Itoa(taskID)); err != nil && !s.client.Closed() {
		log.WithError(err).WithField("task_id", taskID).Warn("ha: broadcast task stop failed")
	}
}

// SetTaskStopHandler 注册收到其它节点停止广播时的回调。
func (s *RedisTaskStateStore) SetTaskStopHandler(handler func(taskID int)) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.stopHandler = handler
	s.mu.Unlock()
	s.ensureStopSubscription()
}

// ---------------------------------------------------------------------------
// Queue
// ---------------------------------------------------------------------------

func (s *RedisTaskStateStore) Enqueue(task *coretasks.TaskRunner) {
	if s == nil || s.client == nil || task == nil {
		return
	}
	ctx, cancel := s.opContext()
	defer cancel()
	rec := recordFromRunner(task)
	rec.NodeID = ""
	idStr := strconv.Itoa(rec.TaskID)
	s.localMu.Lock()
	s.localQueue[task.Task.ID] = task
	s.localMu.Unlock()
	_ = s.client.HSet(ctx, haredis.TaskRecordsKey, map[string]string{idStr: marshalRecord(rec)})
	if _, err := s.client.RPush(ctx, haredis.TaskQueueKey, idStr); err != nil && !s.client.Closed() {
		log.WithError(err).WithField("task_id", rec.TaskID).Warn("ha: failed to enqueue task")
	}
}

func (s *RedisTaskStateStore) DequeueAt(index int) error {
	if s == nil || s.client == nil || index < 0 {
		return nil
	}
	ctx, cancel := s.opContext()
	defer cancel()
	idStr, ok, err := s.client.LIndex(ctx, haredis.TaskQueueKey, int64(index))
	if err != nil || !ok {
		return nil
	}
	if taskID, err := strconv.Atoi(idStr); err == nil {
		s.localMu.Lock()
		delete(s.localQueue, taskID)
		s.localMu.Unlock()
	}
	_, _ = s.client.LRem(ctx, haredis.TaskQueueKey, 1, idStr)
	return nil
}

func (s *RedisTaskStateStore) QueueRange() []*coretasks.TaskRunner {
	if s == nil || s.client == nil {
		return []*coretasks.TaskRunner{}
	}
	ctx, cancel := s.opContext()
	defer cancel()
	ids, err := s.client.LRange(ctx, haredis.TaskQueueKey, 0, -1)
	if err != nil {
		return []*coretasks.TaskRunner{}
	}
	records := s.loadAllRecords(ctx)
	res := make([]*coretasks.TaskRunner, 0, len(ids))
	for _, idStr := range ids {
		taskID, err := strconv.Atoi(idStr)
		if err != nil {
			continue
		}
		if tr := s.localQueueRunner(taskID); tr != nil {
			res = append(res, tr)
			continue
		}
		rec, ok := records[idStr]
		if !ok {
			rec = coretasks.TaskRecord{TaskID: taskID, Status: string(task_logger.TaskWaitingStatus)}
		}
		if rec.TaskID == 0 {
			rec.TaskID = taskID
		}
		if tr := s.hydrateRecord(rec); tr != nil {
			res = append(res, tr)
		}
	}
	return res
}

func (s *RedisTaskStateStore) QueueGet(index int) *coretasks.TaskRunner {
	if s == nil || s.client == nil || index < 0 {
		return nil
	}
	ctx, cancel := s.opContext()
	defer cancel()
	idStr, ok, err := s.client.LIndex(ctx, haredis.TaskQueueKey, int64(index))
	if err != nil || !ok {
		return nil
	}
	taskID, err := strconv.Atoi(idStr)
	if err != nil {
		return nil
	}
	if tr := s.localQueueRunner(taskID); tr != nil {
		return tr
	}
	rec, found := s.loadRecord(ctx, idStr)
	if !found {
		rec = coretasks.TaskRecord{TaskID: taskID, Status: string(task_logger.TaskWaitingStatus)}
	}
	if rec.TaskID == 0 {
		rec.TaskID = taskID
	}
	return s.hydrateRecord(rec)
}

func (s *RedisTaskStateStore) QueueLen() int {
	if s == nil || s.client == nil {
		return 0
	}
	ctx, cancel := s.opContext()
	defer cancel()
	n, err := s.client.LLen(ctx, haredis.TaskQueueKey)
	if err != nil {
		return 0
	}
	return int(n)
}

func (s *RedisTaskStateStore) ClaimAndDequeue(taskID int) bool {
	if s == nil || s.client == nil {
		return false
	}
	ctx, cancel := s.opContext()
	defer cancel()
	idStr := strconv.Itoa(taskID)
	claimKey := haredis.TaskClaimPrefix + idStr
	ok, err := s.client.SetNX(ctx, claimKey, s.nodeID, taskClaimTTL)
	if err != nil || !ok {
		return false
	}
	removed, err := s.client.LRem(ctx, haredis.TaskQueueKey, 1, idStr)
	if err != nil {
		_, _ = s.client.Del(ctx, claimKey)
		return false
	}
	if removed == 0 {
		// 任务已不在队列中 (被别的节点领取或已删除): 释放刚拿到的 claim 并返回 false。
		_, _ = s.client.Del(ctx, claimKey)
		return false
	}

	// 与内存实现保持一致: 领取成功后任务进入 running 集合。
	rec, found := s.loadRecord(ctx, idStr)
	if !found {
		rec = coretasks.TaskRecord{
			TaskID: taskID,
			Status: string(task_logger.TaskWaitingStatus),
		}
	}
	rec.TaskID = taskID
	rec.NodeID = s.nodeID
	payload := marshalRecord(rec)
	_ = s.client.HSet(ctx, haredis.TaskRecordsKey, map[string]string{idStr: payload})
	_ = s.client.HSet(ctx, haredis.TaskRunningKey, map[string]string{idStr: payload})
	s.localMu.Lock()
	if ptr := s.localQueue[taskID]; ptr != nil {
		delete(s.localQueue, taskID)
		s.localRunning[taskID] = ptr
	}
	s.localMu.Unlock()
	return true
}

func (s *RedisTaskStateStore) DequeueByID(taskID int) {
	if s == nil || s.client == nil {
		return
	}
	ctx, cancel := s.opContext()
	defer cancel()
	s.localMu.Lock()
	delete(s.localQueue, taskID)
	s.localMu.Unlock()
	_, _ = s.client.LRem(ctx, haredis.TaskQueueKey, 1, strconv.Itoa(taskID))
}

// ---------------------------------------------------------------------------
// Running
// ---------------------------------------------------------------------------

func (s *RedisTaskStateStore) SetRunning(task *coretasks.TaskRunner) {
	if s == nil || s.client == nil || task == nil {
		return
	}
	ctx, cancel := s.opContext()
	defer cancel()
	idStr := strconv.Itoa(task.Task.ID)
	rec := recordFromRunner(task)
	rec.NodeID = s.nodeID
	payload := marshalRecord(rec)
	_ = s.client.HSet(ctx, haredis.TaskRecordsKey, map[string]string{idStr: payload})
	_ = s.client.HSet(ctx, haredis.TaskRunningKey, map[string]string{idStr: payload})
	_ = s.client.Set(ctx, haredis.TaskClaimPrefix+idStr, s.nodeID, taskClaimTTL)
	s.localMu.Lock()
	s.localRunning[task.Task.ID] = task
	s.localMu.Unlock()
}

func (s *RedisTaskStateStore) DeleteRunning(taskID int) {
	if s == nil || s.client == nil {
		return
	}
	s.localMu.Lock()
	delete(s.localRunning, taskID)
	s.localMu.Unlock()
	ctx, cancel := s.opContext()
	defer cancel()
	_, _ = s.client.HDel(ctx, haredis.TaskRunningKey, strconv.Itoa(taskID))
}

func (s *RedisTaskStateStore) runningRecords(ctx context.Context) []coretasks.TaskRecord {
	items, err := s.client.HGetAll(ctx, haredis.TaskRunningKey)
	if err != nil {
		return nil
	}
	recs := make([]coretasks.TaskRecord, 0, len(items))
	for field, raw := range items {
		rec, ok := parseRecord(raw)
		if !ok {
			taskID, err := strconv.Atoi(field)
			if err != nil {
				continue
			}
			rec = coretasks.TaskRecord{TaskID: taskID}
		}
		if rec.TaskID == 0 {
			if id, err := strconv.Atoi(field); err == nil {
				rec.TaskID = id
			}
		}
		recs = append(recs, rec)
	}
	sortRecords(recs)
	return recs
}

func (s *RedisTaskStateStore) runningRunners(ctx context.Context, ownedOnly bool) []*coretasks.TaskRunner {
	recs := s.runningRecords(ctx)
	res := make([]*coretasks.TaskRunner, 0, len(recs))
	for _, rec := range recs {
		if ownedOnly {
			owner, ok, err := s.client.Get(ctx, haredis.TaskClaimPrefix+strconv.Itoa(rec.TaskID))
			if err != nil || !ok || owner != s.nodeID {
				continue
			}
		}
		if tr := s.localRunningRunner(rec.TaskID); tr != nil {
			res = append(res, tr)
			continue
		}
		if tr := s.hydrateRecord(rec); tr != nil {
			res = append(res, tr)
		}
	}
	return res
}

func (s *RedisTaskStateStore) RunningRange() []*coretasks.TaskRunner {
	if s == nil || s.client == nil {
		return []*coretasks.TaskRunner{}
	}
	ctx, cancel := s.opContext()
	defer cancel()
	return s.runningRunners(ctx, false)
}

func (s *RedisTaskStateStore) RunningCount() int {
	if s == nil || s.client == nil {
		return 0
	}
	ctx, cancel := s.opContext()
	defer cancel()
	n, err := s.client.HLen(ctx, haredis.TaskRunningKey)
	if err != nil {
		return 0
	}
	return int(n)
}

// OwnedRunningRange 按 per-task claim 的值 (当前节点 nodeID) 过滤共享 running 集合。
// claim 过期/不存在的任务不属于任何节点, 交由 OrphanCleaner 处理。
func (s *RedisTaskStateStore) OwnedRunningRange() []*coretasks.TaskRunner {
	if s == nil || s.client == nil {
		return []*coretasks.TaskRunner{}
	}
	ctx, cancel := s.opContext()
	defer cancel()
	return s.runningRunners(ctx, true)
}

// ---------------------------------------------------------------------------
// Active by project
// ---------------------------------------------------------------------------

func (s *RedisTaskStateStore) AddActive(projectID int, task *coretasks.TaskRunner) {
	if s == nil || s.client == nil || task == nil {
		return
	}
	ctx, cancel := s.opContext()
	defer cancel()
	idStr := strconv.Itoa(task.Task.ID)
	rec := recordFromRunner(task)
	rec.NodeID = s.nodeID
	payload := marshalRecord(rec)
	s.localMu.Lock()
	s.localActive[task.Task.ID] = task
	s.localMu.Unlock()
	_ = s.client.HSet(ctx, haredis.TaskRecordsKey, map[string]string{idStr: payload})
	_ = s.client.HSet(ctx, haredis.TaskActivePrefix+strconv.Itoa(projectID), map[string]string{idStr: payload})
}

func (s *RedisTaskStateStore) RemoveActive(projectID int, taskID int) {
	if s == nil || s.client == nil {
		return
	}
	s.localMu.Lock()
	delete(s.localActive, taskID)
	s.localMu.Unlock()
	ctx, cancel := s.opContext()
	defer cancel()
	_, _ = s.client.HDel(ctx, haredis.TaskActivePrefix+strconv.Itoa(projectID), strconv.Itoa(taskID))
}

func (s *RedisTaskStateStore) GetActive(projectID int) []*coretasks.TaskRunner {
	if s == nil || s.client == nil {
		return []*coretasks.TaskRunner{}
	}
	ctx, cancel := s.opContext()
	defer cancel()
	items, err := s.client.HGetAll(ctx, haredis.TaskActivePrefix+strconv.Itoa(projectID))
	if err != nil {
		return []*coretasks.TaskRunner{}
	}
	recs := make([]coretasks.TaskRecord, 0, len(items))
	for field, raw := range items {
		rec, ok := parseRecord(raw)
		if !ok {
			if id, err := strconv.Atoi(field); err == nil {
				rec = coretasks.TaskRecord{TaskID: id, ProjectID: projectID}
			} else {
				continue
			}
		}
		if rec.ProjectID == 0 {
			rec.ProjectID = projectID
		}
		recs = append(recs, rec)
	}
	sortRecords(recs)
	out := make([]*coretasks.TaskRunner, 0, len(recs))
	for _, rec := range recs {
		if tr := s.localActiveRunner(rec.TaskID); tr != nil {
			out = append(out, tr)
			continue
		}
		if tr := s.hydrateRecord(rec); tr != nil {
			out = append(out, tr)
		}
	}
	return out
}

func (s *RedisTaskStateStore) ActiveCount(projectID int) int {
	if s == nil || s.client == nil {
		return 0
	}
	ctx, cancel := s.opContext()
	defer cancel()
	n, err := s.client.HLen(ctx, haredis.TaskActivePrefix+strconv.Itoa(projectID))
	if err != nil {
		return 0
	}
	return int(n)
}

// ---------------------------------------------------------------------------
// Aliases
// ---------------------------------------------------------------------------

func (s *RedisTaskStateStore) SetAlias(alias string, task *coretasks.TaskRunner) {
	if s == nil || s.client == nil || task == nil {
		return
	}
	ctx, cancel := s.opContext()
	defer cancel()
	idStr := strconv.Itoa(task.Task.ID)
	rec := recordFromRunner(task)
	// 保留已有记录里的节点归属, 避免别名映射把 running 任务的 owner 覆盖掉。
	if existing, ok := s.loadRecord(ctx, idStr); ok {
		rec.NodeID = existing.NodeID
	}
	_ = s.client.HSet(ctx, haredis.TaskRecordsKey, map[string]string{idStr: marshalRecord(rec)})
	_ = s.client.HSet(ctx, haredis.TaskAliasesKey, map[string]string{alias: idStr})
	s.localMu.Lock()
	s.localAliases[alias] = task
	s.localMu.Unlock()
}

func (s *RedisTaskStateStore) GetByAlias(alias string) *coretasks.TaskRunner {
	if s == nil || s.client == nil {
		return nil
	}
	ctx, cancel := s.opContext()
	defer cancel()
	idStr, ok, err := s.client.HGet(ctx, haredis.TaskAliasesKey, alias)
	if err != nil || !ok || idStr == "" {
		return nil
	}
	taskID, err := strconv.Atoi(idStr)
	if err != nil {
		return nil
	}
	s.localMu.RLock()
	localAlias := s.localAliases[alias]
	s.localMu.RUnlock()
	if localAlias != nil && localAlias.Task.ID == taskID {
		return localAlias
	}
	if local := s.localAnyRunner(taskID); local != nil {
		return local
	}
	rec, found := s.loadRecord(ctx, idStr)
	if !found {
		if raw, ok, err := s.client.HGet(ctx, haredis.TaskRunningKey, idStr); err == nil && ok {
			rec, found = parseRecord(raw)
		}
	}
	if !found {
		rec = coretasks.TaskRecord{TaskID: taskID, Alias: alias}
	}
	if rec.TaskID == 0 {
		rec.TaskID = taskID
	}
	if rec.Alias == "" {
		rec.Alias = alias
	}
	return s.hydrateRecord(rec)
}

func (s *RedisTaskStateStore) DeleteAlias(alias string) {
	if s == nil || s.client == nil {
		return
	}
	s.localMu.Lock()
	delete(s.localAliases, alias)
	s.localMu.Unlock()
	ctx, cancel := s.opContext()
	defer cancel()
	_, _ = s.client.HDel(ctx, haredis.TaskAliasesKey, alias)
}

// ---------------------------------------------------------------------------
// Claims & finalization
// ---------------------------------------------------------------------------

func (s *RedisTaskStateStore) TryClaim(taskID int) bool {
	if s == nil || s.client == nil {
		return false
	}
	ctx, cancel := s.opContext()
	defer cancel()
	ok, err := s.client.SetNX(ctx, haredis.TaskClaimPrefix+strconv.Itoa(taskID), s.nodeID, taskClaimTTL)
	if err != nil {
		return false
	}
	return ok
}

func (s *RedisTaskStateStore) DeleteClaim(taskID int) {
	if s == nil || s.client == nil {
		return
	}
	ctx, cancel := s.opContext()
	defer cancel()
	_, _ = s.client.Del(ctx, haredis.TaskClaimPrefix+strconv.Itoa(taskID))
}

func (s *RedisTaskStateStore) TryFinalize(taskID int) bool {
	if s == nil || s.client == nil {
		return false
	}
	ctx, cancel := s.opContext()
	defer cancel()
	ok, err := s.client.SetNX(ctx, haredis.TaskFinalizePrefix+strconv.Itoa(taskID), s.nodeID, taskFinalizeLockTTL)
	if err != nil {
		return false
	}
	return ok
}

func (s *RedisTaskStateStore) DeleteFinalize(taskID int) {
	if s == nil || s.client == nil {
		return
	}
	ctx, cancel := s.opContext()
	defer cancel()
	_, _ = s.client.Del(ctx, haredis.TaskFinalizePrefix+strconv.Itoa(taskID))
}

// ---------------------------------------------------------------------------
// Runtime fields
// ---------------------------------------------------------------------------

func (s *RedisTaskStateStore) UpdateRuntimeFields(task *coretasks.TaskRunner) {
	if s == nil || s.client == nil || task == nil {
		return
	}
	ctx, cancel := s.opContext()
	defer cancel()

	idStr := strconv.Itoa(task.Task.ID)
	fields := taskRuntimeFields{
		RunnerID:        task.Task.RunnerID,
		Username:        task.Username,
		IncomingVersion: task.IncomingVersion,
		Alias:           task.Alias,
	}
	if raw, err := json.Marshal(fields); err == nil {
		_ = s.client.Set(ctx, haredis.TaskRuntimePrefix+idStr, string(raw), 0)
	}

	rec := recordFromRunner(task)
	if existing, ok := s.loadRecord(ctx, idStr); ok {
		rec.NodeID = existing.NodeID
		if rec.ProjectID == 0 {
			rec.ProjectID = existing.ProjectID
		}
		if rec.TemplateID == 0 {
			rec.TemplateID = existing.TemplateID
		}
	}
	// 若任务仍在等待队列中, NodeID 保持未知。
	if inRunning, ok, err := s.client.HGet(ctx, haredis.TaskRunningKey, idStr); err == nil && ok {
		if parsed, ok := parseRecord(inRunning); ok && rec.NodeID == "" {
			rec.NodeID = parsed.NodeID
		}
	}
	s.saveRecordAndMaybeRunning(ctx, rec)
}

func (s *RedisTaskStateStore) LoadRuntimeFields(task *coretasks.TaskRunner) {
	if s == nil || s.client == nil || task == nil {
		return
	}
	ctx, cancel := s.opContext()
	defer cancel()
	raw, ok, err := s.client.Get(ctx, haredis.TaskRuntimePrefix+strconv.Itoa(task.Task.ID))
	if err != nil || !ok || raw == "" {
		return
	}
	var fields taskRuntimeFields
	if err := json.Unmarshal([]byte(raw), &fields); err != nil {
		return
	}
	if fields.RunnerID != nil {
		runnerID := *fields.RunnerID
		task.Task.RunnerID = &runnerID
	}
	if fields.Username != "" {
		task.Username = fields.Username
	}
	if fields.IncomingVersion != nil {
		v := *fields.IncomingVersion
		task.IncomingVersion = &v
	}
	if fields.Alias != "" {
		task.Alias = fields.Alias
	}
}

// ---------------------------------------------------------------------------
// TaskStateInspector: Snapshot / ClearTasks
// ---------------------------------------------------------------------------

func (s *RedisTaskStateStore) Snapshot() coretasks.TaskStateSnapshot {
	snap := coretasks.TaskStateSnapshot{
		Queue:        []coretasks.TaskRecord{},
		Running:      []coretasks.TaskRecord{},
		ActiveByProj: map[int][]coretasks.TaskRecord{},
		Aliases:      map[string]int{},
		Claims:       []int{},
	}
	if s == nil || s.client == nil {
		return snap
	}
	ctx, cancel := s.opContext()
	defer cancel()

	records := s.loadAllRecords(ctx)

	// Queue
	if ids, err := s.client.LRange(ctx, haredis.TaskQueueKey, 0, -1); err == nil {
		for _, idStr := range ids {
			taskID, err := strconv.Atoi(idStr)
			if err != nil {
				continue
			}
			rec, ok := records[idStr]
			if !ok {
				rec = coretasks.TaskRecord{TaskID: taskID, Status: string(task_logger.TaskWaitingStatus)}
			}
			if rec.TaskID == 0 {
				rec.TaskID = taskID
			}
			rec.NodeID = ""
			snap.Queue = append(snap.Queue, rec)
		}
	}

	// Running
	if items, err := s.client.HGetAll(ctx, haredis.TaskRunningKey); err == nil {
		for field, raw := range items {
			rec, ok := parseRecord(raw)
			if !ok {
				if id, err := strconv.Atoi(field); err == nil {
					rec = coretasks.TaskRecord{TaskID: id}
				} else {
					continue
				}
			}
			if rec.TaskID == 0 {
				if id, err := strconv.Atoi(field); err == nil {
					rec.TaskID = id
				}
			}
			if rec.NodeID == "" {
				if owner, ok, err := s.client.Get(ctx, haredis.TaskClaimPrefix+field); err == nil && ok {
					rec.NodeID = owner
				}
			}
			snap.Running = append(snap.Running, rec)
		}
		sort.Slice(snap.Running, func(i, j int) bool { return snap.Running[i].TaskID < snap.Running[j].TaskID })
	}

	// Active by project
	if keys, err := s.client.ScanKeys(ctx, haredis.TaskActivePrefix+"*"); err == nil {
		sort.Strings(keys)
		for _, key := range keys {
			projectID, err := strconv.Atoi(key[len(haredis.TaskActivePrefix):])
			if err != nil {
				continue
			}
			items, err := s.client.HGetAll(ctx, key)
			if err != nil {
				continue
			}
			recs := make([]coretasks.TaskRecord, 0, len(items))
			for field, raw := range items {
				rec, ok := parseRecord(raw)
				if !ok {
					if id, err := strconv.Atoi(field); err == nil {
						rec = coretasks.TaskRecord{TaskID: id, ProjectID: projectID}
					} else {
						continue
					}
				}
				if rec.TaskID == 0 {
					if id, err := strconv.Atoi(field); err == nil {
						rec.TaskID = id
					}
				}
				if rec.ProjectID == 0 {
					rec.ProjectID = projectID
				}
				recs = append(recs, rec)
			}
			sortRecords(recs)
			if len(recs) > 0 {
				snap.ActiveByProj[projectID] = recs
			}
		}
	}

	// Aliases
	if items, err := s.client.HGetAll(ctx, haredis.TaskAliasesKey); err == nil {
		for alias, idStr := range items {
			if id, err := strconv.Atoi(idStr); err == nil {
				snap.Aliases[alias] = id
			}
		}
	}

	// Claims
	if keys, err := s.client.ScanKeys(ctx, haredis.TaskClaimPrefix+"*"); err == nil {
		ids := make([]int, 0, len(keys))
		for _, key := range keys {
			if id, err := strconv.Atoi(key[len(haredis.TaskClaimPrefix):]); err == nil {
				ids = append(ids, id)
			}
		}
		sort.Ints(ids)
		snap.Claims = ids
	}

	return snap
}

func (s *RedisTaskStateStore) ClearTasks(scope coretasks.ClearScope) (coretasks.ClearResult, error) {
	res := coretasks.ClearResult{PerGroup: map[string]int{}}
	if s == nil || s.client == nil {
		return res, nil
	}
	ctx, cancel := s.opContext()
	defer cancel()

	if scope.Queue {
		s.localMu.Lock()
		s.localQueue = make(map[int]*coretasks.TaskRunner)
		s.localMu.Unlock()
		n, _ := s.client.LLen(ctx, haredis.TaskQueueKey)
		if n > 0 {
			_, _ = s.client.Del(ctx, haredis.TaskQueueKey)
		}
		res.PerGroup["queue"] = int(n)
		res.DeletedKeys += int(n)
	}
	if scope.Running {
		s.localMu.Lock()
		s.localRunning = make(map[int]*coretasks.TaskRunner)
		s.localMu.Unlock()
		n, _ := s.client.HLen(ctx, haredis.TaskRunningKey)
		if n > 0 {
			_, _ = s.client.Del(ctx, haredis.TaskRunningKey)
		}
		res.PerGroup["running"] = int(n)
		res.DeletedKeys += int(n)
	}
	if scope.Active {
		s.localMu.Lock()
		s.localActive = make(map[int]*coretasks.TaskRunner)
		s.localMu.Unlock()
		total := 0
		keys, _ := s.client.ScanKeys(ctx, haredis.TaskActivePrefix+"*")
		for _, key := range keys {
			n, _ := s.client.HLen(ctx, key)
			total += int(n)
			_, _ = s.client.Del(ctx, key)
		}
		res.PerGroup["active"] = total
		res.DeletedKeys += total
	}
	if scope.Aliases {
		s.localMu.Lock()
		s.localAliases = make(map[string]*coretasks.TaskRunner)
		s.localMu.Unlock()
		n, _ := s.client.HLen(ctx, haredis.TaskAliasesKey)
		if n > 0 {
			_, _ = s.client.Del(ctx, haredis.TaskAliasesKey)
		}
		res.PerGroup["aliases"] = int(n)
		res.DeletedKeys += int(n)
	}
	res.PerGroup["claims"] = 0
	if scope.Claims {
		keys, _ := s.client.ScanKeys(ctx, haredis.TaskClaimPrefix+"*")
		if len(keys) > 0 {
			_, _ = s.client.Del(ctx, keys...)
		}
		res.PerGroup["claims"] = len(keys)
		res.DeletedKeys += len(keys)
	}
	res.PerGroup["runtime_fields"] = 0
	if scope.RuntimeFields {
		keys, _ := s.client.ScanKeys(ctx, haredis.TaskRuntimePrefix+"*")
		if len(keys) > 0 {
			_, _ = s.client.Del(ctx, keys...)
		}
		res.PerGroup["runtime_fields"] = len(keys)
		res.DeletedKeys += len(keys)
	}
	return res, nil
}
