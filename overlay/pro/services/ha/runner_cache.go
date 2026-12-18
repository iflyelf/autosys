package ha

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pkg/tz"
	"github.com/semaphoreui/semaphore/pro/pkg/haredis"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	log "github.com/sirupsen/logrus"
)

const runnerCacheOpTO = 2 * time.Second

type runnerCacheEntry struct {
	runner     db.Runner
	expires    time.Time
	generation uint64
}

// runnerCache 是 HA 模式下的 db.RunnerCache:
//   - 每个节点在本地内存缓存 runner, 认证轮询命中本地缓存即可;
//   - Redis 中保存一个全局失效代数 (ha:runner_cache:generation);
//   - Invalidate/Forget 递增代数并清空本节点缓存, 其它节点每次 Get 读取
//     当前代数, 发现代数变化即视为 miss, 因此失效立即可见, 不依赖 Pub/Sub
//     连接是否稳定, 也不需要额外的后台 goroutine;
//   - 所有后端错误 fail open: 当作 cache miss, 让调用方回源数据库。
type runnerCache struct {
	client *haredis.Client

	mu      sync.Mutex
	entries map[string]runnerCacheEntry
	now     func() time.Time
}

func newRunnerCache(haRedis pro_interfaces.HARedis) db.RunnerCache {
	client, ok := clientOf(haRedis)
	if !ok {
		return nil
	}
	return &runnerCache{
		client:  client,
		entries: make(map[string]runnerCacheEntry),
		now:     tz.Now,
	}
}

var _ db.RunnerCache = (*runnerCache)(nil)

func (c *runnerCache) currentGeneration() (uint64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), runnerCacheOpTO)
	defer cancel()
	raw, ok, err := c.client.Get(ctx, haredis.RunnerCacheGenerationKey)
	if err != nil {
		return 0, err
	}
	if !ok || raw == "" {
		return 0, nil
	}
	gen, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		// 损坏的代数按 0 处理并且视为后端错误, 让调用方回源数据库。
		return 0, err
	}
	return gen, nil
}

func (c *runnerCache) Get(token string) (runner db.Runner, generation uint64, ok bool) {
	if c == nil || c.client == nil {
		return db.Runner{}, 0, false
	}
	gen, err := c.currentGeneration()
	if err != nil {
		return db.Runner{}, 0, false
	}
	generation = gen

	c.mu.Lock()
	defer c.mu.Unlock()
	entry, found := c.entries[token]
	if !found {
		return db.Runner{}, generation, false
	}
	if entry.generation != generation || !c.now().Before(entry.expires) {
		delete(c.entries, token)
		return db.Runner{}, generation, false
	}
	return entry.runner, generation, true
}

func (c *runnerCache) Put(token string, runner db.Runner, generation uint64) {
	if c == nil || c.client == nil {
		return
	}
	gen, err := c.currentGeneration()
	if err != nil {
		return
	}
	if gen != generation {
		// 读取与写入之间发生过失效, 不要把过期数据写回缓存。
		return
	}
	c.mu.Lock()
	c.entries[token] = runnerCacheEntry{
		runner:     runner,
		expires:    c.now().Add(db.RunnerCacheTTL),
		generation: generation,
	}
	c.mu.Unlock()
}

func (c *runnerCache) Forget(token string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	delete(c.entries, token)
	c.mu.Unlock()
	if c.client == nil {
		return
	}
	// 通过递增共享代数让其它节点也丢弃该 token 的缓存; runner 修改很少发生,
	// 与 memoryRunnerCache 一样, 允许整体失效而不是维护 token->代数的映射。
	c.bumpGeneration()
}

func (c *runnerCache) Invalidate() {
	if c == nil {
		return
	}
	if c.client != nil {
		c.bumpGeneration()
	}
	c.mu.Lock()
	c.entries = make(map[string]runnerCacheEntry)
	c.mu.Unlock()
}

func (c *runnerCache) bumpGeneration() {
	ctx, cancel := context.WithTimeout(context.Background(), runnerCacheOpTO)
	defer cancel()
	if _, err := c.client.Incr(ctx, haredis.RunnerCacheGenerationKey); err != nil {
		if !c.client.Closed() {
			log.WithError(err).Warn("ha: runner cache invalidation broadcast failed")
		}
	}
	// 读取端仍然 fail open (Redis 读取失败返回 miss), 这里本地缓存由调用方
	// Invalidate 清空; Forget 也已在上面删除对应条目。
}
