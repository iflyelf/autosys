package ha

import (
	"github.com/semaphoreui/semaphore/api/sockets"
	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	"github.com/semaphoreui/semaphore/services/schedules"
)

// NodeRegistry manages node heartbeats and cluster membership tracking
// in HA mode. In active-active setups every Semaphore instance registers
// itself and periodically refreshes a heartbeat so other nodes can detect
// liveness.
type NodeRegistry interface {
	Start() error
	Stop()
	NodeCount() int
	NodeID() string
}

// OrphanCleaner periodically detects tasks whose owning node has died and
// marks them as failed so they do not remain stuck in "running" forever.
type OrphanCleaner interface {
	Start()
	Stop()
}

// ClusterInspector is the read surface for the Cluster Dashboard. It exposes
// cluster membership and Redis keyspace stats.
type ClusterInspector interface {
	// Nodes returns current cluster membership with heartbeat info.
	Nodes() ([]pro_interfaces.NodeInfo, error)
	// RedisInfo returns Redis server / keyspace stats and a key-group breakdown.
	RedisInfo() (pro_interfaces.RedisInfo, error)
}

// 以下工厂是开源版占位实现的 overlay 替换。
// 当 HA 未启用时, NewHARedis 返回 nil; 其余工厂在收到 nil 时同样返回 nil,
// 保持"nil 表示非 HA 模式"的上游调用契约。NewTaskStateStore 在 nil 时回退
// 到内存版存储 (见 pro/services/tasks)。

func NewNodeRegistry(haRedis pro_interfaces.HARedis) NodeRegistry {
	if haRedis == nil {
		return nil
	}
	return newNodeRegistry(haRedis)
}

func NewScheduleDeduplicator(haRedis pro_interfaces.HARedis) schedules.ScheduleDeduplicator {
	if haRedis == nil {
		return nil
	}
	return newScheduleDeduplicator(haRedis)
}

func NewWSBroadcaster(haRedis pro_interfaces.HARedis) sockets.Broadcaster {
	if haRedis == nil {
		return nil
	}
	return newWSBroadcaster(haRedis)
}

func NewOrphanCleaner(haRedis pro_interfaces.HARedis, registry pro_interfaces.NodeRegistry, store db.Store) OrphanCleaner {
	if haRedis == nil {
		return nil
	}
	return newOrphanCleaner(haRedis, registry, store)
}

func NewClusterInspector(haRedis pro_interfaces.HARedis) ClusterInspector {
	if haRedis == nil {
		return nil
	}
	return newClusterInspector(haRedis)
}

func NewWorkflowRunLocker(haRedis pro_interfaces.HARedis) pro_interfaces.WorkflowRunLocker {
	if haRedis == nil {
		return nil
	}
	return newWorkflowRunLocker(haRedis)
}

func NewAuditExportLeaser(haRedis pro_interfaces.HARedis) pro_interfaces.AuditExportLeaser {
	if haRedis == nil {
		return nil
	}
	return newAuditExportLeaser(haRedis)
}

func NewRunnerCache(haRedis pro_interfaces.HARedis) db.RunnerCache {
	if haRedis == nil {
		return nil
	}
	return newRunnerCache(haRedis)
}
