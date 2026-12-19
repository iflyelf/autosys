package profeatures

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/semaphoreui/semaphore/pro/pkg/haredis"
	proha "github.com/semaphoreui/semaphore/pro/services/ha"
	"github.com/semaphoreui/semaphore/util"
)

// fakeRedisCluster 把多个 fakeRedis 节点组合成一个最小的 Redis Cluster:
// 每个节点只负责一段连续槽位, 非本节点负责的 key 返回 MOVED; 支持 CLUSTER SLOTS,
// 并可模拟一次性 ASK 重定向与第一次返回过期拓扑的场景。
type fakeRedisCluster struct {
	nodes        []*fakeRedis
	askOnce      map[string]string
	asked        map[string]int
	asking       map[*fakeConn]bool
	staleFirst   bool
	slotsCalls   int32
	movedReplies int32
	askReplies   int32
}

func newFakeRedisCluster(t *testing.T, n int) *fakeRedisCluster {
	t.Helper()
	cl := &fakeRedisCluster{
		askOnce: map[string]string{},
		asked:   map[string]int{},
		asking:  map[*fakeConn]bool{},
	}
	for i := 0; i < n; i++ {
		node := newFakeRedis(t)
		node.cluster = cl
		cl.nodes = append(cl.nodes, node)
	}
	return cl
}

func (cl *fakeRedisCluster) close() {
	for _, n := range cl.nodes {
		n.Close()
	}
}

func (cl *fakeRedisCluster) ownerForSlot(slot int) *fakeRedis {
	per := 16384 / len(cl.nodes)
	idx := slot / per
	if idx >= len(cl.nodes) {
		idx = len(cl.nodes) - 1
	}
	if idx < 0 {
		idx = 0
	}
	return cl.nodes[idx]
}

func hostPortOf(addr string) (string, int64) {
	h, p, err := net.SplitHostPort(addr)
	if err != nil {
		return addr, 0
	}
	port, _ := strconv.ParseInt(p, 10, 64)
	return h, port
}

func (cl *fakeRedisCluster) slotsArray() []any {
	per := 16384 / len(cl.nodes)
	entries := make([]any, 0, len(cl.nodes))
	for i, node := range cl.nodes {
		start := i * per
		end := (i+1)*per - 1
		if i == len(cl.nodes)-1 {
			end = 16383
		}
		host, port := hostPortOf(node.Addr())
		entries = append(entries, arrayReply{items: []any{
			int64(start), int64(end),
			arrayReply{items: []any{host, port, fmt.Sprintf("node-%d", i)}},
		}})
	}
	return entries
}

func clusterTestKeys(cmd string, args []string) []string {
	switch cmd {
	case "DEL", "UNLINK", "EXISTS", "MGET", "TOUCH":
		return args[1:]
	case "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO":
		if len(args) < 3 {
			return nil
		}
		n, err := strconv.Atoi(args[2])
		if err != nil || n <= 0 {
			return nil
		}
		end := 3 + n
		if end > len(args) {
			end = len(args)
		}
		return args[3:end]
	default:
		if len(args) >= 2 {
			return args[1:2]
		}
		return nil
	}
}

func (cl *fakeRedisCluster) intercept(c *fakeConn, s *fakeRedis, cmd string, args []string) (any, bool) {
	switch cmd {
	case "ASKING":
		cl.asking[c] = true
		return "OK", true
	case "CLUSTER":
		if len(args) >= 2 && strings.EqualFold(args[1], "SLOTS") {
			n := atomic.AddInt32(&cl.slotsCalls, 1)
			if cl.staleFirst && n == 1 {
				// 第一次返回过期拓扑: 全部槽位都指向 nodes[0]
				host, port := hostPortOf(cl.nodes[0].Addr())
				return arrayReply{items: []any{arrayReply{items: []any{
					int64(0), int64(16383),
					arrayReply{items: []any{host, port, "node-0"}},
				}}}}, true
			}
			return arrayReply{items: cl.slotsArray()}, true
		}
		return errors.New("ERR unknown subcommand"), true
	case "PING", "INFO", "SCAN", "KEYS", "SUBSCRIBE", "UNSUBSCRIBE", "PUBLISH", "AUTH",
		"SELECT", "CLIENT", "QUIT", "TIME", "DBSIZE", "CONFIG", "COMMAND":
		return nil, false
	}
	keys := clusterTestKeys(cmd, args)
	if len(keys) == 0 {
		return nil, false
	}
	// ASK 测试: 对指定 key 第一次请求返回 ASK 指向目标节点
	if target, ok := cl.askOnce[keys[0]]; ok && cl.asked[keys[0]] == 0 {
		cl.asked[keys[0]]++
		atomic.AddInt32(&cl.askReplies, 1)
		return fmt.Errorf("ASK %d %s", haredis.ClusterSlot(keys[0]), target), true
	}
	if cl.asking[c] {
		// ASKING 之后的命令由本节点直接处理
		delete(cl.asking, c)
		return nil, false
	}
	slot := haredis.ClusterSlot(keys[0])
	owner := cl.ownerForSlot(slot)
	if owner != s {
		atomic.AddInt32(&cl.movedReplies, 1)
		return fmt.Errorf("MOVED %d %s", slot, owner.Addr()), true
	}
	return nil, false
}

func clusterKeyForNode(t *testing.T, cl *fakeRedisCluster, nodeIdx int, prefix string) string {
	t.Helper()
	for n := 0; n < 200000; n++ {
		key := fmt.Sprintf("%s:%d", prefix, n)
		if cl.ownerForSlot(haredis.ClusterSlot(key)) == cl.nodes[nodeIdx] {
			return key
		}
	}
	t.Fatalf("cannot find key for node %d", nodeIdx)
	return ""
}

func TestHARedisCluster_RoutingRedirectsAndScan(t *testing.T) {
	cl := newFakeRedisCluster(t, 3)
	defer cl.close()
	for i, n := range cl.nodes {
		n.SetInfo(fmt.Sprintf("# Server\r\nredis_version:7.4.11\r\n# Memory\r\nused_memory:1000\r\n# Keyspace\r\ndb0:keys=%d,expires=0,avg_ttl=0\r\n", i+1))
	}
	// 第一次 CLUSTER SLOTS 返回过期拓扑, 验证 MOVED 后刷新并重新路由
	cl.staleFirst = true

	client := haredis.New(haredis.Options{UseCluster: true, ClusterAddrs: []string{cl.nodes[0].Addr()}})
	defer client.Close()
	ctx := context.Background()

	mustNoError(t, client.Ping(ctx))
	if !strings.HasPrefix(client.Describe(), "cluster/") {
		t.Fatalf("unexpected describe: %s", client.Describe())
	}

	keys := make([]string, 3)
	for i := range keys {
		keys[i] = clusterKeyForNode(t, cl, i, fmt.Sprintf("k%d", i))
	}
	for i, k := range keys {
		mustNoError(t, client.Set(ctx, k, "v"+strconv.Itoa(i), 0))
	}
	for i, k := range keys {
		v, ok, err := client.Get(ctx, k)
		mustNoError(t, err)
		if !ok || v != "v"+strconv.Itoa(i) {
			t.Fatalf("GET %s: got %q ok=%v", k, v, ok)
		}
	}
	if atomic.LoadInt32(&cl.movedReplies) == 0 {
		t.Fatal("expected at least one MOVED redirect with stale topology")
	}

	// 跨槽 DEL / EXISTS 自动拆分并按槽位求和
	n, err := client.Del(ctx, keys...)
	mustNoError(t, err)
	if n != 3 {
		t.Fatalf("cross-slot DEL want 3, got %d", n)
	}
	n, err = client.Exists(ctx, keys...)
	mustNoError(t, err)
	if n != 0 {
		t.Fatalf("cross-slot EXISTS want 0, got %d", n)
	}

	// 重新写入后跨节点 SCAN 合并、INFO 汇总 db0 keys
	for i, k := range keys {
		mustNoError(t, client.Set(ctx, k, "x"+strconv.Itoa(i), 0))
	}
	all, err := client.ScanKeys(ctx, "*")
	mustNoError(t, err)
	if len(all) != 3 {
		t.Fatalf("cluster SCAN want 3 keys, got %v", all)
	}
	info, err := client.Info(ctx, "")
	mustNoError(t, err)
	if !strings.Contains(info, "db0:keys=6,expires=0") {
		t.Fatalf("cluster INFO should sum db0 keys (1+2+3=6): %q", info)
	}
}

func TestHARedisCluster_AskRedirect(t *testing.T) {
	cl := newFakeRedisCluster(t, 3)
	defer cl.close()
	client := haredis.New(haredis.Options{UseCluster: true, ClusterAddrs: []string{cl.nodes[0].Addr()}})
	defer client.Close()
	ctx := context.Background()

	key := clusterKeyForNode(t, cl, 1, "ask")
	// 数据放在 ASK 目标节点上 (模拟迁移中的 key 位于目标节点)
	cl.nodes[2].mu.Lock()
	cl.nodes[2].strings[key] = fakeString{value: "ask-value"}
	cl.nodes[2].mu.Unlock()
	cl.askOnce[key] = cl.nodes[2].Addr()

	v, ok, err := client.Get(ctx, key)
	mustNoError(t, err)
	if !ok || v != "ask-value" {
		t.Fatalf("ASK redirect GET: got %q ok=%v", v, ok)
	}
	if atomic.LoadInt32(&cl.askReplies) == 0 {
		t.Fatal("expected an ASK redirect")
	}
}

func TestHARedisCluster_OptionsFromConfig(t *testing.T) {
	cl := newFakeRedisCluster(t, 2)
	defer cl.close()

	prev := util.Config
	t.Cleanup(func() { util.Config = prev })
	util.Config = &util.ConfigType{
		HA: &util.HAConfig{
			Enabled: true,
			Engine:  util.HAEngineRedisCluster,
			RedisCluster: &util.HARedisClusterConfig{
				Addrs: []string{cl.nodes[0].Addr(), cl.nodes[1].Addr()}, User: "u", Pass: "p",
			},
		},
	}

	opts, ok := proha.OptionsFromConfig(util.Config.HA)
	if !ok || !opts.UseCluster || len(opts.ClusterAddrs) != 2 || opts.User != "u" || opts.Pass != "p" {
		t.Fatalf("unexpected cluster options: %+v ok=%v", opts, ok)
	}
	red := proha.NewHARedis()
	if red == nil {
		t.Fatal("NewHARedis should return a client in cluster mode")
	}
	defer red.Close() //nolint:errcheck
	if !strings.HasPrefix(red.Describe(), "cluster/") {
		t.Fatalf("unexpected describe: %s", red.Describe())
	}
	ctx := context.Background()
	mustNoError(t, red.Ping(ctx))
}
