package ha

import (
	"strconv"
	"time"

	"github.com/semaphoreui/semaphore/pro/pkg/haredis"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	"github.com/semaphoreui/semaphore/services/schedules"
	log "github.com/sirupsen/logrus"
)

const (
	// scheduleDedupTTL 必须覆盖多个节点同时触发同一个 cron 时间点的窗口,
	// 同时又要小于最小调度周期 (cron 最小 1 分钟), 这样下一次触发可以重新
	// 获取锁。SchedulePool 调用 TryLockExecution 后不会显式释放, 所以不能
	// 使用过长 TTL。
	scheduleDedupTTL      = 15 * time.Second
	scheduleDedupOpTO     = 3 * time.Second
	scheduleDedupTokenTTL = scheduleDedupTTL
)

type scheduleDeduplicator struct {
	client *haredis.Client
	nodeID string
}

func newScheduleDeduplicator(haRedis pro_interfaces.HARedis) schedules.ScheduleDeduplicator {
	client, ok := clientOf(haRedis)
	if !ok {
		return nil
	}
	return &scheduleDeduplicator{
		client: client,
		nodeID: resolveNodeID(),
	}
}

var _ schedules.ScheduleDeduplicator = (*scheduleDeduplicator)(nil)

func (d *scheduleDeduplicator) TryLockExecution(scheduleID int) bool {
	if d == nil || d.client == nil {
		return false
	}
	ctx, cancel := contextTimeout(scheduleDedupOpTO)
	defer cancel()

	key := haredis.ScheduleLockPrefix + strconv.Itoa(scheduleID)
	owner := d.nodeID + ":" + randomToken()
	ok, err := d.client.SetNX(ctx, key, owner, scheduleDedupTokenTTL)
	if err != nil {
		log.WithError(err).WithField("schedule_id", scheduleID).Warn("ha: schedule dedup lock failed; skipping execution")
		return false
	}
	return ok
}
