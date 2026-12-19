package haredis

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	clusterSlotCount = 16384
	// clusterTopoTTL 是拓扑缓存的有效期; 收到 MOVED/ASK 或 CLUSTERDOWN 时会立即刷新。
	clusterTopoTTL  = 30 * time.Second
	clusterMaxTries = 5
)

// clusterTopology 是 CLUSTER SLOTS 的解析结果: 槽位 → 主节点地址, 以及全部主节点列表。
type clusterTopology struct {
	slots   [clusterSlotCount]string
	masters []string
	updated time.Time
}

func (t *clusterTopology) addrForSlot(slot int) string {
	if t == nil || slot < 0 || slot >= clusterSlotCount {
		return ""
	}
	return t.slots[slot]
}

// clusterSlotKey 计算 key 所属的哈希槽 (CRC16/XMODEM, 支持 {hash tag})。
func clusterSlotKey(key string) int {
	tag := key
	if open := strings.IndexByte(key, '{'); open >= 0 {
		if closeIdx := strings.IndexByte(key[open+1:], '}'); closeIdx > 0 {
			tag = key[open+1 : open+1+closeIdx]
		}
	}
	var crc uint16
	for i := 0; i < len(tag); i++ {
		crc ^= uint16(tag[i]) << 8
		for b := 0; b < 8; b++ {
			if crc&0x8000 != 0 {
				crc = (crc << 1) ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return int(crc % clusterSlotCount)
}

// ClusterSlot 返回 key 所属的 Redis Cluster 哈希槽 (0..16383), 用于诊断与测试。
func ClusterSlot(key string) int {
	return clusterSlotKey(key)
}

func argString(v any) string {
	return string(argBytes(v))
}

// clusterCommandKeys 返回命令涉及的 key 列表 (按 Redis Cluster 规则)。
// 无 key 的命令 (PING/INFO/PUBLISH/...) 返回 nil。
func clusterCommandKeys(cmd string, args []any) []string {
	switch cmd {
	case "PING", "INFO", "CLUSTER", "SCAN", "KEYS", "PUBLISH", "SUBSCRIBE", "UNSUBSCRIBE",
		"PSUBSCRIBE", "PUNSUBSCRIBE", "AUTH", "HELLO", "SELECT", "ECHO", "TIME", "DBSIZE",
		"CONFIG", "CLIENT", "COMMAND", "SCRIPT", "FLUSHALL", "FLUSHDB", "RANDOMKEY",
		"LASTSAVE", "ROLE", "SENTINEL", "WAIT", "MULTI", "EXEC", "DISCARD", "READONLY",
		"READWRITE", "ASKING", "RESET", "QUIT", "SLAVEOF", "REPLICAOF", "SAVE", "BGSAVE":
		return nil
	case "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "FCALL", "FCALL_RO":
		if len(args) < 3 {
			return nil
		}
		n, err := strconv.Atoi(argString(args[2]))
		if err != nil || n <= 0 {
			return nil
		}
		end := 3 + n
		if end > len(args) {
			end = len(args)
		}
		keys := make([]string, 0, n)
		for _, a := range args[3:end] {
			keys = append(keys, argString(a))
		}
		return keys
	case "DEL", "UNLINK", "EXISTS", "MGET", "TOUCH":
		keys := make([]string, 0, len(args)-1)
		for _, a := range args[1:] {
			keys = append(keys, argString(a))
		}
		return keys
	default:
		if len(args) >= 2 {
			return []string{argString(args[1])}
		}
		return nil
	}
}

// clusterTopology 返回拓扑缓存; force 为 true 时强制重新向种子/已知主节点获取。
// 获取失败时若已有旧缓存则继续使用旧缓存。
func (c *Client) clusterTopology(ctx context.Context, force bool) (*clusterTopology, error) {
	c.clusterMu.Lock()
	topo := c.cluster
	fresh := topo != nil && !force && time.Since(topo.updated) < clusterTopoTTL
	c.clusterMu.Unlock()
	if fresh {
		return topo, nil
	}
	newTopo, err := c.fetchClusterTopology(ctx)
	if err != nil {
		if topo != nil {
			return topo, nil
		}
		return nil, err
	}
	c.clusterMu.Lock()
	c.cluster = newTopo
	c.clusterMu.Unlock()
	return newTopo, nil
}

func (c *Client) refreshClusterTopology(ctx context.Context) {
	_, _ = c.clusterTopology(ctx, true)
}

func (c *Client) fetchClusterTopology(ctx context.Context) (*clusterTopology, error) {
	seeds := make([]string, 0, len(c.opts.ClusterAddrs)+4)
	seen := map[string]bool{}
	add := func(addr string) {
		addr = strings.TrimSpace(addr)
		if addr != "" && !seen[addr] {
			seen[addr] = true
			seeds = append(seeds, addr)
		}
	}
	for _, s := range c.opts.ClusterAddrs {
		add(s)
	}
	c.clusterMu.Lock()
	if c.cluster != nil {
		for _, m := range c.cluster.masters {
			add(m)
		}
	}
	c.clusterMu.Unlock()
	if len(seeds) == 0 {
		return nil, errors.New("haredis: no cluster seed addresses configured")
	}

	var errs []string
	for _, seed := range seeds {
		cn, err := c.dial(ctx, seed, false, false)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", seed, err))
			continue
		}
		reply, err := c.execOnConn(ctx, cn, []any{"CLUSTER", "SLOTS"})
		cn.close()
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", seed, err))
			continue
		}
		topo, err := parseClusterSlots(reply, seed)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", seed, err))
			continue
		}
		return topo, nil
	}
	return nil, fmt.Errorf("haredis: cannot load cluster topology: %s", strings.Join(errs, "; "))
}

// parseClusterSlots 解析 CLUSTER SLOTS 回复; 空 host 表示使用询问节点的地址。
func parseClusterSlots(reply any, seedAddr string) (*clusterTopology, error) {
	entries, ok := reply.([]any)
	if !ok {
		return nil, fmt.Errorf("unexpected CLUSTER SLOTS reply %T", reply)
	}
	seedHost, _ := hostPort(seedAddr)
	topo := &clusterTopology{updated: time.Now()}
	seenMaster := map[string]bool{}
	for _, e := range entries {
		row, ok := e.([]any)
		if !ok || len(row) < 3 {
			continue
		}
		start, err1 := replyInt(row[0])
		end, err2 := replyInt(row[1])
		node, ok := row[2].([]any)
		if err1 != nil || err2 != nil || !ok || len(node) < 2 {
			continue
		}
		host, _ := replyString(node[0])
		port, err := replyInt(node[1])
		if err != nil || port <= 0 {
			continue
		}
		if host == "" {
			host = seedHost
		}
		addr := net.JoinHostPort(host, strconv.FormatInt(port, 10))
		for slot := start; slot <= end; slot++ {
			if slot >= 0 && slot < clusterSlotCount {
				topo.slots[slot] = addr
			}
		}
		if !seenMaster[addr] {
			seenMaster[addr] = true
			topo.masters = append(topo.masters, addr)
		}
	}
	if len(topo.masters) == 0 {
		return nil, errors.New("CLUSTER SLOTS returned no master nodes")
	}
	sort.Strings(topo.masters)
	return topo, nil
}

// rememberClusterSlot 用 MOVED 返回的地址更新单个槽位的映射。
func (c *Client) rememberClusterSlot(slot int, addr string) {
	if slot < 0 || slot >= clusterSlotCount || addr == "" {
		return
	}
	c.clusterMu.Lock()
	if c.cluster != nil {
		c.cluster.slots[slot] = addr
		found := false
		for _, m := range c.cluster.masters {
			if m == addr {
				found = true
				break
			}
		}
		if !found {
			c.cluster.masters = append(c.cluster.masters, addr)
			sort.Strings(c.cluster.masters)
		}
	}
	c.clusterMu.Unlock()
}

// parseClusterRedirect 解析 "MOVED <slot> <host>:<port>" / "ASK <slot> <host>:<port>"。
func parseClusterRedirect(msg, kind string) (slot int, addr string, ok bool) {
	fields := strings.Fields(msg)
	if len(fields) < 3 || !strings.EqualFold(fields[0], kind) {
		return 0, "", false
	}
	slotNum, err := strconv.Atoi(fields[1])
	if err != nil {
		return 0, "", false
	}
	return slotNum, fields[2], true
}

// acquireAddr 从连接池取一条指向 addr 的空闲连接, 没有则新建。
func (c *Client) acquireAddr(ctx context.Context, addr string) (*conn, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	for i := len(c.idle) - 1; i >= 0; i-- {
		if c.idle[i].addr == addr {
			cn := c.idle[i]
			c.idle = append(c.idle[:i], c.idle[i+1:]...)
			c.mu.Unlock()
			return cn, nil
		}
	}
	c.mu.Unlock()
	return c.dial(ctx, addr, false, false)
}

// clusterExecOnAddr 在指定节点上执行一条命令并回收连接。
func (c *Client) clusterExecOnAddr(ctx context.Context, addr string, args ...any) (any, error) {
	cn, err := c.acquireAddr(ctx, addr)
	if err != nil {
		return nil, err
	}
	reply, err := c.execOnConn(ctx, cn, args)
	if err != nil {
		var se *ServerError
		if errors.As(err, &se) {
			c.putIdle(cn)
			return nil, err
		}
		cn.close()
		return nil, err
	}
	c.putIdle(cn)
	return reply, nil
}

// clusterAnyAddr 返回一个可用于无 key 命令的节点地址 (主节点轮询)。
func (c *Client) clusterAnyAddr(ctx context.Context) (string, error) {
	topo, err := c.clusterTopology(ctx, false)
	if err != nil {
		return "", err
	}
	if len(topo.masters) == 0 {
		return "", errors.New("haredis: cluster has no master nodes")
	}
	idx := atomic.AddUint64(&c.clusterRR, 1) % uint64(len(topo.masters))
	return topo.masters[idx], nil
}

// doCluster 是 Redis Cluster 模式下的命令路由: 按 key 的哈希槽选择节点,
// 处理 MOVED/ASK 重定向、CLUSTERDOWN/网络错误时的拓扑刷新与重试。
func (c *Client) doCluster(ctx context.Context, args ...any) (any, error) {
	if len(args) == 0 {
		return nil, errors.New("haredis: empty command")
	}
	cmd := strings.ToUpper(argString(args[0]))
	keys := clusterCommandKeys(cmd, args)

	// 无 key 命令: 任意主节点执行
	if len(keys) == 0 {
		return c.doClusterKeyless(ctx, args...)
	}

	slot := clusterSlotKey(keys[0])
	for _, k := range keys[1:] {
		if clusterSlotKey(k) != slot {
			// 跨槽的多 key 命令: DEL/UNLINK/EXISTS/TOUCH 拆成逐 key 求和, MGET 逐 key 读取。
			switch cmd {
			case "DEL", "UNLINK", "EXISTS", "TOUCH":
				var total int64
				for _, k := range keys {
					subArgs := []any{args[0], k}
					reply, err := c.doCluster(ctx, subArgs...)
					if err != nil {
						return nil, err
					}
					n, err := replyInt(reply)
					if err != nil {
						return nil, err
					}
					total += n
				}
				return total, nil
			case "MGET":
				out := make([]any, 0, len(keys))
				for _, k := range keys {
					reply, err := c.doCluster(ctx, "GET", k)
					if err != nil {
						return nil, err
					}
					if reply == nil {
						out = append(out, nil)
					} else {
						out = append(out, reply)
					}
				}
				return out, nil
			}
			return nil, &ServerError{Msg: "CROSSSLOT Keys in request don't hash to the same slot"}
		}
	}

	var lastErr error
	askAddr := ""
	for attempt := 0; attempt < clusterMaxTries; attempt++ {
		addr := askAddr
		if addr == "" {
			topo, err := c.clusterTopology(ctx, false)
			if err != nil {
				return nil, err
			}
			addr = topo.addrForSlot(slot)
			if addr == "" {
				addr = topo.masters[0]
			}
		}

		cn, err := c.acquireAddr(ctx, addr)
		if err != nil {
			lastErr = err
			askAddr = ""
			if attempt == 0 {
				c.refreshClusterTopology(ctx)
				continue
			}
			return nil, err
		}
		if askAddr != "" {
			if _, err = c.execOnConn(ctx, cn, []any{"ASKING"}); err != nil {
				cn.close()
				lastErr = err
				askAddr = ""
				continue
			}
		}
		reply, err := c.execOnConn(ctx, cn, args)
		if err == nil {
			c.putIdle(cn)
			return reply, nil
		}

		var se *ServerError
		if errors.As(err, &se) {
			c.putIdle(cn)
			if movedSlot, movedAddr, ok := parseClusterRedirect(se.Msg, "MOVED"); ok {
				c.rememberClusterSlot(movedSlot, movedAddr)
				c.refreshClusterTopology(ctx)
				askAddr = ""
				lastErr = err
				continue
			}
			if _, askTarget, ok := parseClusterRedirect(se.Msg, "ASK"); ok {
				askAddr = askTarget
				lastErr = err
				continue
			}
			if se.IsRetryable() {
				lastErr = err
				askAddr = ""
				c.refreshClusterTopology(ctx)
				time.Sleep(time.Duration(attempt+1) * 20 * time.Millisecond)
				continue
			}
			return nil, err
		}

		cn.close()
		lastErr = err
		accept := isNetError(err)
		_ = accept
		askAddr = ""
		c.refreshClusterTopology(ctx)
		if !isNetError(err) && attempt > 0 {
			return nil, err
		}
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, errors.New("haredis: cluster command failed")
}

func (c *Client) doClusterKeyless(ctx context.Context, args ...any) (any, error) {
	cmd := strings.ToUpper(argString(args[0]))
	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		var addr string
		var err error
		if cmd == "PUBLISH" || cmd == "SPUBLISH" {
			// Redis Cluster 中普通 Pub/Sub 不会跨节点广播, 订阅与发布必须落在同一节点:
			// 订阅端 (resolveMaster) 固定使用排序后的第一个主节点, 发布端也发往同一节点。
			addr, err = c.resolveMaster(ctx)
		} else {
			addr, err = c.clusterAnyAddr(ctx)
		}
		if err != nil {
			lastErr = err
			c.refreshClusterTopology(ctx)
			continue
		}
		reply, err := c.clusterExecOnAddr(ctx, addr, args...)
		if err == nil {
			return reply, nil
		}
		lastErr = err
		var se *ServerError
		if errors.As(err, &se) {
			if se.IsRetryable() {
				c.refreshClusterTopology(ctx)
				continue
			}
			return nil, err
		}
		c.refreshClusterTopology(ctx)
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, errors.New("haredis: cluster command failed")
}

// clusterScanKeys 在每个主节点上执行 SCAN 并合并结果去重。
func (c *Client) clusterScanKeys(ctx context.Context, pattern string) ([]string, error) {
	topo, err := c.clusterTopology(ctx, false)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]struct{})
	for _, addr := range topo.masters {
		cursor := "0"
		for {
			reply, err := c.clusterExecOnAddr(ctx, addr, "SCAN", cursor, "MATCH", pattern, "COUNT", 500)
			if err != nil {
				return nil, err
			}
			arr, ok := reply.([]any)
			if !ok || len(arr) != 2 {
				return nil, fmt.Errorf("haredis: unexpected SCAN reply %T", reply)
			}
			cursor, _ = replyString(arr[0])
			keys, err := replyStrings(arr[1])
			if err != nil {
				return nil, err
			}
			for _, k := range keys {
				seen[k] = struct{}{}
			}
			if cursor == "" || cursor == "0" {
				break
			}
		}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out, nil
}

// clusterInfo 汇总所有主节点的 INFO: 内存/版本取第一个节点, db0 的 key 数量求和。
func (c *Client) clusterInfo(ctx context.Context, section string) (string, error) {
	topo, err := c.clusterTopology(ctx, false)
	if err != nil {
		return "", err
	}
	var first string
	var totalKeys, totalExpires int64
	for i, addr := range topo.masters {
		args := []any{"INFO"}
		if section != "" {
			args = append(args, section)
		}
		reply, err := c.clusterExecOnAddr(ctx, addr, args...)
		if err != nil {
			return "", err
		}
		text, ok := replyString(reply)
		if !ok {
			return "", fmt.Errorf("haredis: unexpected INFO reply %T", reply)
		}
		keys, expires := parseDB0Keys(text)
		totalKeys += keys
		totalExpires += expires
		if i == 0 {
			first = text
		}
	}
	// 用汇总值替换 db0 行, 并标记集群节点数
	var b strings.Builder
	for _, line := range strings.Split(first, "\n") {
		trimmed := strings.TrimSpace(strings.TrimSuffix(line, "\r"))
		if strings.HasPrefix(trimmed, "db0:") {
			continue
		}
		b.WriteString(line)
		if !strings.HasSuffix(line, "\n") {
			b.WriteString("\n")
		}
	}
	if section == "" || strings.EqualFold(section, "all") || strings.EqualFold(section, "keyspace") {
		fmt.Fprintf(&b, "db0:keys=%d,expires=%d,avg_ttl=0\r\n", totalKeys, totalExpires)
	}
	return b.String(), nil
}

func parseDB0Keys(info string) (keys, expires int64) {
	for _, line := range strings.Split(info, "\n") {
		line = strings.TrimSpace(strings.TrimSuffix(line, "\r"))
		if !strings.HasPrefix(line, "db0:keys=") {
			continue
		}
		for _, part := range strings.Split(strings.TrimPrefix(line, "db0:"), ",") {
			k, v, ok := strings.Cut(part, "=")
			if !ok {
				continue
			}
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				continue
			}
			switch k {
			case "keys":
				keys = n
			case "expires":
				expires = n
			}
		}
	}
	return keys, expires
}

// clusterKeysFallback 在集群所有主节点上执行 KEYS 并合并去重 (服务端不支持 SCAN 时)。
func (c *Client) clusterKeysFallback(ctx context.Context, pattern string) ([]string, error) {
	topo, err := c.clusterTopology(ctx, false)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]struct{})
	for _, addr := range topo.masters {
		reply, err := c.clusterExecOnAddr(ctx, addr, "KEYS", pattern)
		if err != nil {
			return nil, err
		}
		keys, err := replyStrings(reply)
		if err != nil {
			return nil, err
		}
		for _, k := range keys {
			seen[k] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out, nil
}
