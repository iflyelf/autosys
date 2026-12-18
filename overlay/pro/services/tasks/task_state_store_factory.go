package tasks

import (
	"github.com/semaphoreui/semaphore/pro/pkg/haredis"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	coretasks "github.com/semaphoreui/semaphore/services/tasks"
)

type redisClientProvider interface {
	RedisClient() *haredis.Client
}

// NewTaskStateStore 在 HA 模式 (haRedis != nil 且提供底层 Redis 客户端) 下
// 返回 Redis 共享任务状态存储; 非 HA 模式保持原语义, 返回单机内存版。
func NewTaskStateStore(haRedis pro_interfaces.HARedis) coretasks.TaskStateStore {
	if haRedis == nil {
		return coretasks.NewMemoryTaskStateStore()
	}
	provider, ok := haRedis.(redisClientProvider)
	if !ok || provider.RedisClient() == nil {
		return coretasks.NewMemoryTaskStateStore()
	}
	return newRedisTaskStateStore(provider.RedisClient())
}
