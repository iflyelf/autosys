package ha

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"time"

	"github.com/semaphoreui/semaphore/pro/pkg/haredis"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	"github.com/semaphoreui/semaphore/util"
)

// Redis 是 pro_interfaces.HARedis 的 Redis 实现, 同时通过 RedisClient()
// 暴露底层客户端给同进程的 HA 组件 (任务状态存储、NodeRegistry、锁等)。
type Redis struct {
	client   *haredis.Client
	describe string
}

var _ pro_interfaces.HARedis = (*Redis)(nil)

// RedisClientProvider 由可提供具体 Redis 客户端的 HARedis 实现满足。
// pro/services/tasks 等包通过这个接口拿到共享连接, 避免依赖具体类型。
type RedisClientProvider interface {
	RedisClient() *haredis.Client
}

// RedisClient 实现 RedisClientProvider。
func (r *Redis) RedisClient() *haredis.Client {
	if r == nil {
		return nil
	}
	return r.client
}

// Ping 检查 Redis 后端可达。
func (r *Redis) Ping(ctx context.Context) error {
	if r == nil || r.client == nil {
		return haredis.ErrClosed
	}
	return r.client.Ping(ctx)
}

// Close 释放连接池和订阅。
func (r *Redis) Close() error {
	if r == nil || r.client == nil {
		return nil
	}
	return r.client.Close()
}

// Describe 返回可读的后端地址/拓扑描述。
func (r *Redis) Describe() string {
	if r != nil && r.describe != "" {
		return r.describe
	}
	if r != nil && r.client != nil {
		return r.client.Describe()
	}
	return ""
}

// OptionsFromConfig 把 util.HAConfig 转成 haredis.Options。导出的函数便于测试
// 或其它包构造指向同一后端的客户端。
func OptionsFromConfig(cfg *util.HAConfig) (haredis.Options, bool) {
	if cfg == nil {
		return haredis.Options{}, false
	}
	switch cfg.EngineType() {
	case util.HAEngineRedis:
		opt := haredis.Options{}
		if cfg.Redis != nil {
			opt.Addr = cfg.Redis.Addr
			opt.DB = cfg.Redis.DB
			opt.User = cfg.Redis.User
			opt.Pass = cfg.Redis.Pass
			opt.TLS = cfg.Redis.TLS
			opt.TLSSkipVerify = cfg.Redis.TLSSkipVerify
		}
		return opt, true
	case util.HAEngineRedisSentinel:
		opt := haredis.Options{UseSentinel: true}
		if cfg.RedisSentinel != nil {
			opt.MasterName = cfg.RedisSentinel.MasterName
			opt.SentinelAddrs = append([]string(nil), cfg.RedisSentinel.Addrs...)
			opt.SentinelUser = cfg.RedisSentinel.SentinelUser
			opt.SentinelPass = cfg.RedisSentinel.SentinelPass
			opt.DB = cfg.RedisSentinel.DB
			opt.User = cfg.RedisSentinel.User
			opt.Pass = cfg.RedisSentinel.Pass
			opt.TLS = cfg.RedisSentinel.TLS
			opt.TLSSkipVerify = cfg.RedisSentinel.TLSSkipVerify
		}
		return opt, true
	case util.HAEngineRedisCluster:
		opt := haredis.Options{UseCluster: true}
		if cfg.RedisCluster != nil {
			opt.ClusterAddrs = append([]string(nil), cfg.RedisCluster.Addrs...)
			opt.User = cfg.RedisCluster.User
			opt.Pass = cfg.RedisCluster.Pass
			opt.TLS = cfg.RedisCluster.TLS
			opt.TLSSkipVerify = cfg.RedisCluster.TLSSkipVerify
		}
		return opt, true
	default:
		return haredis.Options{}, false
	}
}

// NewHARedis 在 HA 启用时创建共享 Redis 客户端; 未启用时返回 nil,
// 表示非 HA (单机内存) 模式。
func NewHARedis() pro_interfaces.HARedis {
	if util.Config == nil || util.Config.HA == nil || !util.HAEnabled() {
		return nil
	}
	opts, ok := OptionsFromConfig(util.Config.HA)
	if !ok {
		return nil
	}
	client := haredis.New(opts)
	return &Redis{
		client:   client,
		describe: opts.Describe(),
	}
}

func clientOf(haRedis pro_interfaces.HARedis) (*haredis.Client, bool) {
	if haRedis == nil {
		return nil, false
	}
	if provider, ok := haRedis.(RedisClientProvider); ok {
		if c := provider.RedisClient(); c != nil {
			return c, true
		}
		return nil, false
	}
	return nil, false
}

// resolveNodeID 返回当前节点 ID: 优先使用配置 ha.node_id; 为空时按上游
// 约定生成并写回配置, 保证同进程内 NodeRegistry / ClusterInspector 等
// 组件看到同一个 ID。
func resolveNodeID() string {
	if util.Config != nil && util.Config.HA != nil {
		if util.Config.HA.NodeID == "" {
			util.InitHANodeID()
		}
		if util.Config.HA.NodeID != "" {
			return util.Config.HA.NodeID
		}
	}
	return randomHex(16)
}

func randomHex(nBytes int) string {
	if nBytes <= 0 {
		nBytes = 16
	}
	buf := make([]byte, nBytes)
	if _, err := rand.Read(buf); err != nil {
		// crypto/rand 失败极其罕见, 退化为时间戳保证非空即可。
		return hex.EncodeToString([]byte(time.Now().UTC().Format("20060102150405.000000000")))
	}
	return hex.EncodeToString(buf)
}

// contextTimeout 返回带超时的 context, 避免 Redis 暂时不可用时阻塞调用方。
func contextTimeout(d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		d = 5 * time.Second
	}
	return context.WithTimeout(context.Background(), d)
}

// randomToken 生成带前缀的随机 token, 用于锁/租约所有权校验。
func randomToken() string {
	return randomHex(16)
}
