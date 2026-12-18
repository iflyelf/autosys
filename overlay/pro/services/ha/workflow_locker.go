package ha

import (
	"fmt"
	"sync"
	"time"

	"github.com/semaphoreui/semaphore/pro/pkg/haredis"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	log "github.com/sirupsen/logrus"
)

const (
	workflowRunLockTTL   = 30 * time.Second
	workflowStartLockTTL = 10 * time.Second
	workflowLockOpTO     = 3 * time.Second
)

type workflowRunLocker struct {
	client *haredis.Client
	nodeID string
}

func newWorkflowRunLocker(haRedis pro_interfaces.HARedis) pro_interfaces.WorkflowRunLocker {
	client, ok := clientOf(haRedis)
	if !ok {
		return nil
	}
	return &workflowRunLocker{
		client: client,
		nodeID: resolveNodeID(),
	}
}

var _ pro_interfaces.WorkflowRunLocker = (*workflowRunLocker)(nil)

func (l *workflowRunLocker) lock(key string, ttl time.Duration) (func(), bool) {
	if l == nil || l.client == nil {
		return nil, false
	}
	ctx, cancel := contextTimeout(workflowLockOpTO)
	defer cancel()

	token := l.nodeID + ":" + randomToken()
	ok, err := l.client.SetNX(ctx, key, token, ttl)
	if err != nil {
		log.WithError(err).WithField("lock_key", key).Warn("ha: workflow lock acquire failed")
		return nil, false
	}
	if !ok {
		return nil, false
	}

	var once sync.Once
	release := func() {
		once.Do(func() {
			rctx, rcancel := contextTimeout(workflowLockOpTO)
			defer rcancel()
			cur, exists, err := l.client.Get(rctx, key)
			if err != nil || !exists || cur != token {
				return
			}
			_, _ = l.client.Del(rctx, key)
		})
	}
	return release, true
}

func (l *workflowRunLocker) TryLockRun(projectID int, runID int) (func(), bool) {
	key := fmt.Sprintf("%s%d:%d", haredis.WorkflowRunLockPrefix, projectID, runID)
	return l.lock(key, workflowRunLockTTL)
}

func (l *workflowRunLocker) TryLockStart(projectID int, templateID int) (func(), bool) {
	key := fmt.Sprintf("%s%d:%d", haredis.WorkflowStartLockPrefix, projectID, templateID)
	return l.lock(key, workflowStartLockTTL)
}
