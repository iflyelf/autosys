package ha

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/semaphoreui/semaphore/pro/pkg/haredis"
	"github.com/semaphoreui/semaphore/pro_interfaces"
)

type clusterInspector struct {
	client *haredis.Client
	addr   string
	selfID string
}

func newClusterInspector(haRedis pro_interfaces.HARedis) ClusterInspector {
	client, ok := clientOf(haRedis)
	if !ok {
		return nil
	}
	return &clusterInspector{
		client: client,
		addr:   haRedis.Describe(),
		selfID: resolveNodeID(),
	}
}

var _ ClusterInspector = (*clusterInspector)(nil)

// Nodes 读取所有 ha:node:<id> 心跳 key, 返回集群成员列表。
func (c *clusterInspector) Nodes() ([]pro_interfaces.NodeInfo, error) {
	if c == nil || c.client == nil {
		return nil, fmt.Errorf("ha: cluster inspector has no redis client")
	}
	ctx, cancel := contextTimeout(nodeRedisOpTimeout)
	defer cancel()

	keys, err := c.client.ScanKeys(ctx, haredis.NodeHeartbeatPrefix+"*")
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	nodes := make([]pro_interfaces.NodeInfo, 0, len(keys))
	for _, key := range keys {
		raw, ok, err := c.client.Get(ctx, key)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		hb, ok := parseNodeHeartbeat(raw)
		if !ok {
			continue
		}
		id := hb.NodeID
		if id == "" {
			id = strings.TrimPrefix(key, haredis.NodeHeartbeatPrefix)
		}
		if id == "" {
			continue
		}
		nodes = append(nodes, pro_interfaces.NodeInfo{
			NodeID:        id,
			LastHeartbeat: hb.LastHeartbeat,
			Alive:         hb.alive(now),
			IsSelf:        id == c.selfID,
			StartedAt:     hb.StartedAt,
			Version:       hb.Version,
		})
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].NodeID < nodes[j].NodeID })
	return nodes, nil
}

// RedisInfo 解析 Redis INFO 并用 SCAN 统计 keyspace 与 key 分组。
func (c *clusterInspector) RedisInfo() (pro_interfaces.RedisInfo, error) {
	info := pro_interfaces.RedisInfo{
		Addr:      c.addr,
		KeyGroups: map[string]int{},
	}
	if c == nil || c.client == nil {
		return info, fmt.Errorf("ha: cluster inspector has no redis client")
	}
	ctx, cancel := contextTimeout(nodeRedisOpTimeout)
	defer cancel()

	if err := c.client.Ping(ctx); err != nil {
		info.Connected = false
		return info, nil
	}
	info.Connected = true

	raw, err := c.client.Info(ctx, "")
	if err != nil {
		return info, err
	}
	applyRedisInfo(&info, raw)

	keys, err := c.client.ScanKeys(ctx, "*")
	if err != nil {
		return info, err
	}
	info.TotalKeys = len(keys)
	for _, key := range keys {
		info.KeyGroups[keyGroup(key)]++
	}
	return info, nil
}

func applyRedisInfo(info *pro_interfaces.RedisInfo, raw string) {
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(strings.TrimSuffix(line, "\r"))
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		idx := strings.IndexByte(line, ':')
		if idx <= 0 {
			continue
		}
		name := strings.TrimSpace(line[:idx])
		value := strings.TrimSpace(line[idx+1:])
		switch name {
		case "redis_version":
			info.Version = value
		case "used_memory":
			if n, err := strconv.ParseInt(value, 10, 64); err == nil {
				info.UsedMemoryBytes = n
			}
		case "used_memory_human":
			info.UsedMemory = value
		}
	}
	if info.UsedMemory == "" && info.UsedMemoryBytes > 0 {
		info.UsedMemory = humanBytes(info.UsedMemoryBytes)
	}
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%dB", n)
	}
	div, exp := int64(unit), 0
	for v := n / unit; v >= unit; v /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.2f%c", float64(n)/float64(div), "KMGTPE"[exp])
}

// keyGroup 按 key 的第一个冒号分段归类, 例如 tasks:queue / ha:node:x
// 分别归入 "tasks" 与 "ha"。
func keyGroup(key string) string {
	if key == "" {
		return "other"
	}
	if idx := strings.IndexByte(key, ':'); idx > 0 {
		return key[:idx]
	}
	return key
}
