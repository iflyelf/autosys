// Package haredis 实现一个只依赖标准库的最小 RESP2 Redis 客户端。
//
// 说明: 上游开源版 go.mod 中没有 Redis 客户端依赖, 为了保持 overlay 机制
// "不改 go.mod / 跟随上游升级" 的约束, 这里自己实现所需的 RESP 协议子集、
// 连接池、TLS/AUTH/SELECT、Sentinel 主库发现与故障转移, 以及 Pub/Sub 订阅。
// 支持的命令覆盖 HA 组件实际用到的 PING/SET(NX/PX)/GET/DEL/EXISTS/PEXPIRE/
// INCR/HSET/HGET/HGETALL/HDEL/HLEN/LPUSH/RPUSH/LRANGE/LLEN/LINDEX/LREM/
// SCAN/KEYS/INFO/PUBLISH/SUBSCRIBE/SENTINEL 等。
package haredis

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Redis key 布局集中定义在这里, 保证 ha 包与 pro/services/tasks 包对
// 共享任务状态使用完全一致的前缀。
const (
	// NodeHeartbeatPrefix 节点心跳 key 前缀: ha:node:<nodeID>。
	NodeHeartbeatPrefix = "ha:node:"

	// WSChannel WebSocket 跨节点广播 Pub/Sub 频道。
	WSChannel = "ha:ws"

	// TaskStopChannel 跨节点强制停止任务 Pub/Sub 频道。
	TaskStopChannel = "tasks:stop"

	// TaskQueueKey 等待队列 (Redis list, 元素为 task ID)。
	TaskQueueKey = "tasks:queue"
	// TaskRunningKey 运行中任务集合 (Redis hash, field=taskID, value=TaskRecord JSON)。
	TaskRunningKey = "tasks:running"
	// TaskRecordsKey 任务元数据快照 (Redis hash, field=taskID, value=TaskRecord JSON)。
	TaskRecordsKey = "tasks:records"
	// TaskAliasesKey 任务别名映射 (Redis hash, field=alias, value=taskID)。
	TaskAliasesKey = "tasks:aliases"

	// TaskActivePrefix 项目活跃任务 (Redis hash, key=tasks:active:<projectID>)。
	TaskActivePrefix = "tasks:active:"
	// TaskClaimPrefix 任务所有权/启动 claim: tasks:claim:<taskID> = nodeID。
	TaskClaimPrefix = "tasks:claim:"
	// TaskFinalizePrefix 跨节点 finalize 互斥锁。
	TaskFinalizePrefix = "tasks:finalize:"
	// TaskRuntimePrefix 任务运行时字段快照。
	TaskRuntimePrefix = "tasks:runtime:"

	// WorkflowRunLockPrefix 工作流推进分布式锁。
	WorkflowRunLockPrefix = "ha:workflow:run:"
	// WorkflowStartLockPrefix 工作流创建分布式锁。
	WorkflowStartLockPrefix = "ha:workflow:start:"
	// ScheduleLockPrefix 定时计划/周期任务去重锁。
	ScheduleLockPrefix = "ha:schedule:lock:"
	// AuditLeasePrefix 审计导出目标租约。
	AuditLeasePrefix = "ha:audit:lease:"
	// RunnerCacheGenerationKey 共享 Runner 缓存失效代数。
	RunnerCacheGenerationKey = "ha:runner_cache:generation"
)

// ErrClosed 表示客户端已经关闭。
var ErrClosed = errors.New("haredis: client is closed")

// ServerError 是 Redis 返回的 -ERR 类型错误。
type ServerError struct {
	Msg string
}

func (e *ServerError) Error() string { return "redis: " + e.Msg }

// IsRetryable 返回该错误是否可能由主从切换/重启引起, 可以重试一次并重新发现主库。
func (e *ServerError) IsRetryable() bool {
	if e == nil {
		return false
	}
	for _, marker := range []string{"READONLY", "MASTERDOWN", "LOADING", "TRYAGAIN", "CLUSTERDOWN"} {
		if containsFold(e.Msg, marker) {
			return true
		}
	}
	return false
}

func containsFold(s, sub string) bool {
	if len(sub) == 0 {
		return true
	}
	if len(s) < len(sub) {
		return false
	}
	upper := func(b byte) byte {
		if b >= 'a' && b <= 'z' {
			return b - 'a' + 'A'
		}
		return b
	}
	for i := 0; i+len(sub) <= len(s); i++ {
		ok := true
		for j := 0; j < len(sub); j++ {
			if upper(s[i+j]) != upper(sub[j]) {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

// Options 描述一个 Redis / Redis Sentinel / Redis Cluster 连接。
type Options struct {
	// Addr 直接连接模式下的地址 host:port。
	Addr string
	// DB SELECT 的数据库编号。
	DB int
	// User / Pass ACL 或 requirepass 凭据 (数据节点)。
	User string
	Pass string
	// TLS 与跳过证书校验。
	TLS           bool
	TLSSkipVerify bool

	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	PoolSize     int

	// UseSentinel 为 true 时通过 Sentinel 查询 MasterName 的当前主库。
	UseSentinel   bool
	MasterName    string
	SentinelAddrs []string
	// SentinelUser / SentinelPass 连接 Sentinel 节点自身使用的凭据。
	SentinelUser string
	SentinelPass string

	// UseCluster 为 true 时以 Redis Cluster 方式连接, ClusterAddrs 为种子节点地址
	// (任意几个集群节点即可, 客户端通过 CLUSTER SLOTS 自动发现全部主节点并按槽位路由)。
	// 注意: Redis Cluster 只支持 0 号库, DB 会被忽略。
	UseCluster   bool
	ClusterAddrs []string
}

func (o Options) withDefaults() Options {
	if o.DialTimeout <= 0 {
		o.DialTimeout = 5 * time.Second
	}
	if o.ReadTimeout <= 0 {
		o.ReadTimeout = 5 * time.Second
	}
	if o.WriteTimeout <= 0 {
		o.WriteTimeout = 5 * time.Second
	}
	if o.PoolSize <= 0 {
		o.PoolSize = 16
	}
	if !o.UseSentinel && !o.UseCluster && o.Addr == "" {
		o.Addr = "127.0.0.1:6379"
	}
	if o.UseCluster {
		o.UseSentinel = false
	}
	return o
}

// DefaultContext 返回带默认超时的 context。
func DefaultContext(timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return context.WithTimeout(context.Background(), timeout)
}

// Describe 返回人类可读的后端描述, 用于日志和集群面板。
func (o Options) Describe() string {
	if o.UseCluster {
		first := ""
		if len(o.ClusterAddrs) > 0 {
			first = o.ClusterAddrs[0]
		}
		return fmt.Sprintf("cluster/%s(%d seeds)", first, len(o.ClusterAddrs))
	}
	if o.UseSentinel {
		first := ""
		if len(o.SentinelAddrs) > 0 {
			first = o.SentinelAddrs[0]
		}
		return fmt.Sprintf("sentinel/%s@%s", o.MasterName, first)
	}
	return o.Addr
}
