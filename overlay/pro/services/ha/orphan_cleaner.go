package ha

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pkg/task_logger"
	"github.com/semaphoreui/semaphore/pkg/tz"
	"github.com/semaphoreui/semaphore/pro/pkg/haredis"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	log "github.com/sirupsen/logrus"
)

const (
	orphanCleanInterval = 10 * time.Second
	orphanCleanTimeout  = 10 * time.Second
)

// taskStateRecord 与 services/tasks.TaskRecord 的 JSON 结构保持一致,
// 这样 ha 包无需 import services/tasks 也能读取共享任务状态。
type taskStateRecord struct {
	TaskID     int    `json:"task_id"`
	ProjectID  int    `json:"project_id"`
	TemplateID int    `json:"template_id"`
	Status     string `json:"status"`
	RunnerID   int    `json:"runner_id"`
	Username   string `json:"username"`
	Alias      string `json:"alias"`
	NodeID     string `json:"node_id"`
}

type orphanCleaner struct {
	client   *haredis.Client
	registry pro_interfaces.NodeRegistry
	store    db.Store
	nodeID   string

	mu      sync.Mutex
	running bool
	stopCh  chan struct{}
	doneCh  chan struct{}
}

func newOrphanCleaner(haRedis pro_interfaces.HARedis, registry pro_interfaces.NodeRegistry, store db.Store) OrphanCleaner {
	client, ok := clientOf(haRedis)
	if !ok {
		return nil
	}
	return &orphanCleaner{
		client:   client,
		registry: registry,
		store:    store,
		nodeID:   resolveNodeID(),
	}
}

var _ OrphanCleaner = (*orphanCleaner)(nil)

func (c *orphanCleaner) Start() {
	if c == nil || c.client == nil {
		return
	}
	c.mu.Lock()
	if c.running {
		c.mu.Unlock()
		return
	}
	c.running = true
	c.stopCh = make(chan struct{})
	c.doneCh = make(chan struct{})
	stopCh := c.stopCh
	c.mu.Unlock()

	// 立即扫描一次, 让启动后尽快回收上一次崩溃留下的孤儿任务。
	c.cleanOnce()

	go func() {
		defer close(c.doneCh)
		ticker := time.NewTicker(orphanCleanInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				c.cleanOnce()
			}
		}
	}()
}

func (c *orphanCleaner) Stop() {
	if c == nil {
		return
	}
	c.mu.Lock()
	if !c.running {
		c.mu.Unlock()
		return
	}
	c.running = false
	stopCh := c.stopCh
	doneCh := c.doneCh
	c.mu.Unlock()

	if stopCh != nil {
		close(stopCh)
	}
	if doneCh != nil {
		<-doneCh
	}
}

func (c *orphanCleaner) selfNodeID() string {
	if c.registry != nil && c.registry.NodeID() != "" {
		return c.registry.NodeID()
	}
	return c.nodeID
}

func (c *orphanCleaner) cleanOnce() {
	if c == nil || c.client == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), orphanCleanTimeout)
	defer cancel()

	liveNodes, err := readLiveNodes(ctx, c.client)
	if err != nil {
		if !c.client.Closed() {
			log.WithError(err).Warn("ha: orphan cleaner failed to read node heartbeats")
		}
		return
	}

	records, err := c.client.HGetAll(ctx, haredis.TaskRunningKey)
	if err != nil {
		if !c.client.Closed() {
			log.WithError(err).Warn("ha: orphan cleaner failed to read running tasks")
		}
		return
	}
	if len(records) == 0 {
		return
	}

	self := c.selfNodeID()
	for field, raw := range records {
		taskID, err := strconv.Atoi(field)
		if err != nil {
			continue
		}
		var rec taskStateRecord
		if err := json.Unmarshal([]byte(raw), &rec); err != nil {
			// 损坏的记录按字段里的 taskID 继续处理。
			rec.TaskID = taskID
		}
		if rec.TaskID == 0 {
			rec.TaskID = taskID
		}

		owner := rec.NodeID
		if owner == "" {
			owner, _, _ = c.client.Get(ctx, haredis.TaskClaimPrefix+strconv.Itoa(taskID))
		}
		if owner == self {
			continue
		}
		if owner != "" {
			if _, alive := liveNodes[owner]; alive {
				continue
			}
		}

		c.failOrphan(ctx, rec, owner)
	}
}

func (c *orphanCleaner) failOrphan(ctx context.Context, rec taskStateRecord, owner string) {
	taskID := rec.TaskID
	idStr := strconv.Itoa(taskID)

	// 与 TaskPool.FinalizeRemoteTask 共用 per-task finalize 锁, 避免多个节点的
	// orphan cleaner 或 cleaner 与 owner finalize 并发重复更新同一任务。
	finalizeKey := haredis.TaskFinalizePrefix + idStr
	locked, err := c.client.SetNX(ctx, finalizeKey, c.selfNodeID()+":"+randomToken(), 30*time.Second)
	if err != nil || !locked {
		return
	}
	defer func() { _, _ = c.client.Del(ctx, finalizeKey) }()

	log.WithFields(log.Fields{
		"context": "ha_orphan_cleaner",
		"task_id": taskID,
		"node_id": owner,
		"project": rec.ProjectID,
	}).Warn("ha: failing task owned by dead node")

	if c.store != nil {
		task, err := fetchOrphanTask(c.store, taskID, rec.ProjectID)
		if err == nil {
			if !task.Status.IsFinished() {
				now := tz.Now()
				if task.End == nil {
					task.End = &now
				}
				task.Status = task_logger.TaskFailStatus
				if task.Message == "" {
					task.Message = fmt.Sprintf("Orphaned task: owner node %q is not alive", owner)
				}
				if err = updateOrphanTask(c.store, task); err != nil {
					log.WithError(err).WithField("task_id", taskID).Error("ha: orphan cleaner failed to fail task in DB")
				}
			}
		} else if !errors.Is(err, db.ErrNotFound) {
			log.WithError(err).WithField("task_id", taskID).Warn("ha: orphan cleaner failed to load task from DB")
		}
	}

	// 释放 Redis 中的全部共享状态, 避免任务永远占用并发/运行槽位。
	_, _ = c.client.HDel(ctx, haredis.TaskRunningKey, idStr)
	_, _ = c.client.HDel(ctx, haredis.TaskRecordsKey, idStr)
	_, _ = c.client.LRem(ctx, haredis.TaskQueueKey, 1, idStr)
	_, _ = c.client.Del(ctx, haredis.TaskClaimPrefix+idStr, haredis.TaskFinalizePrefix+idStr, haredis.TaskRuntimePrefix+idStr)

	if rec.ProjectID != 0 {
		_, _ = c.client.HDel(ctx, haredis.TaskActivePrefix+strconv.Itoa(rec.ProjectID), idStr)
	}
	// 清理可能存在于其它项目 active hash 中的同 taskID 记录。
	if activeKeys, err := c.client.ScanKeys(ctx, haredis.TaskActivePrefix+"*"); err == nil {
		for _, key := range activeKeys {
			if rec.ProjectID != 0 && key == haredis.TaskActivePrefix+strconv.Itoa(rec.ProjectID) {
				continue
			}
			_, _ = c.client.HDel(ctx, key, idStr)
		}
	}
	if rec.Alias != "" {
		if cur, ok, err := c.client.HGet(ctx, haredis.TaskAliasesKey, rec.Alias); err == nil && ok && cur == idStr {
			_, _ = c.client.HDel(ctx, haredis.TaskAliasesKey, rec.Alias)
		}
	}
}

// fetchOrphanTask / updateOrphanTask 带 recover 保护: db.Store 是很大的接口,
// 测试替身常通过嵌入 nil 接口并只覆盖部分方法实现; 这里同时兼容只实现
// GetTaskByID 或只实现 GetTask 的替身, 避免孤儿清理 goroutine 因 panic 退出。
func fetchOrphanTask(store db.Store, taskID int, projectID int) (db.Task, error) {
	task, err := safeGetTaskByID(store, taskID)
	if err == nil {
		return task, nil
	}
	if projectID != 0 && (errors.Is(err, db.ErrNotFound) || err != nil) {
		if t2, err2 := safeGetTask(store, projectID, taskID); err2 == nil {
			return t2, nil
		}
	}
	return db.Task{}, err
}

func safeGetTaskByID(store db.Store, taskID int) (task db.Task, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("store.GetTaskByID panic: %v", r)
		}
	}()
	return store.GetTaskByID(taskID)
}

func safeGetTask(store db.Store, projectID int, taskID int) (task db.Task, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("store.GetTask panic: %v", r)
		}
	}()
	return store.GetTask(projectID, taskID)
}

func updateOrphanTask(store db.Store, task db.Task) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("store.UpdateTask panic: %v", r)
		}
	}()
	return store.UpdateTask(task)
}
