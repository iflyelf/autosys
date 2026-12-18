package ha

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/semaphoreui/semaphore/pro/pkg/haredis"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	"github.com/semaphoreui/semaphore/util"
	log "github.com/sirupsen/logrus"
)

const (
	nodeHeartbeatInterval = 2 * time.Second
	nodeHeartbeatTTL      = 6 * time.Second
	nodeRedisOpTimeout    = 5 * time.Second
)

// nodeHeartbeat 是写入 ha:node:<id> 的 JSON 内容。字段名与需求/接口对齐:
// started_at / version / last_heartbeat, 额外附带 node_id 方便调试。
type nodeHeartbeat struct {
	NodeID        string    `json:"node_id,omitempty"`
	StartedAt     time.Time `json:"started_at"`
	Version       string    `json:"version"`
	LastHeartbeat time.Time `json:"last_heartbeat"`
}

func (h nodeHeartbeat) alive(now time.Time) bool {
	if h.LastHeartbeat.IsZero() {
		return false
	}
	age := now.Sub(h.LastHeartbeat)
	if age < 0 {
		age = -age
	}
	// TTL 之外再留一点时钟抖动余量, 但明显过期的记录视为掉线。
	return age <= nodeHeartbeatTTL+time.Second
}

func parseNodeHeartbeat(raw string) (nodeHeartbeat, bool) {
	var hb nodeHeartbeat
	if err := json.Unmarshal([]byte(raw), &hb); err != nil {
		return nodeHeartbeat{}, false
	}
	if hb.NodeID == "" && hb.StartedAt.IsZero() && hb.LastHeartbeat.IsZero() && hb.Version == "" {
		return nodeHeartbeat{}, false
	}
	return hb, true
}

func (h nodeHeartbeat) marshal() (string, error) {
	b, err := json.Marshal(h)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func heartbeatKey(nodeID string) string {
	return haredis.NodeHeartbeatPrefix + nodeID
}

type nodeRegistry struct {
	client    *haredis.Client
	nodeID    string
	version   string
	startedAt time.Time

	mu      sync.Mutex
	running bool
	stopCh  chan struct{}
	doneCh  chan struct{}
}

func newNodeRegistry(haRedis pro_interfaces.HARedis) NodeRegistry {
	client, ok := clientOf(haRedis)
	if !ok {
		return nil
	}
	return &nodeRegistry{
		client:    client,
		nodeID:    resolveNodeID(),
		version:   util.Version(),
		startedAt: time.Now().UTC(),
	}
}

var _ NodeRegistry = (*nodeRegistry)(nil)

func (r *nodeRegistry) NodeID() string { return r.nodeID }

func (r *nodeRegistry) Start() error {
	if r == nil || r.client == nil {
		return fmt.Errorf("ha: node registry has no redis client")
	}
	r.mu.Lock()
	if r.running {
		r.mu.Unlock()
		return nil
	}
	r.stopCh = make(chan struct{})
	r.doneCh = make(chan struct{})
	r.running = true
	r.mu.Unlock()

	// Start 时同步写入一次心跳, 保证 Start 返回后节点已经出现在集群里。
	if err := r.writeHeartbeat(); err != nil {
		r.mu.Lock()
		r.running = false
		close(r.doneCh)
		r.mu.Unlock()
		return err
	}

	go r.loop()
	return nil
}

func (r *nodeRegistry) loop() {
	defer close(r.doneCh)
	ticker := time.NewTicker(nodeHeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			if err := r.writeHeartbeat(); err != nil {
				if !errors.Is(err, haredis.ErrClosed) {
					log.WithError(err).WithField("node_id", r.nodeID).Warn("ha: failed to refresh node heartbeat")
				}
			}
		}
	}
}

func (r *nodeRegistry) writeHeartbeat() error {
	now := time.Now().UTC()
	hb := nodeHeartbeat{
		NodeID:        r.nodeID,
		StartedAt:     r.startedAt,
		Version:       r.version,
		LastHeartbeat: now,
	}
	payload, err := hb.marshal()
	if err != nil {
		return err
	}
	ctx, cancel := contextTimeout(nodeRedisOpTimeout)
	defer cancel()
	return r.client.Set(ctx, heartbeatKey(r.nodeID), payload, nodeHeartbeatTTL)
}

func (r *nodeRegistry) Stop() {
	if r == nil {
		return
	}
	r.mu.Lock()
	if !r.running {
		r.mu.Unlock()
		return
	}
	r.running = false
	stopCh := r.stopCh
	doneCh := r.doneCh
	r.mu.Unlock()

	if stopCh != nil {
		close(stopCh)
	}
	if doneCh != nil {
		<-doneCh
	}

	// 优雅退出时立即移除自己的心跳; 进程崩溃时则由 TTL 自动过期。
	ctx, cancel := contextTimeout(2 * time.Second)
	defer cancel()
	_, _ = r.client.Del(ctx, heartbeatKey(r.nodeID))
}

func (r *nodeRegistry) NodeCount() int {
	if r == nil || r.client == nil {
		return 0
	}
	ctx, cancel := contextTimeout(nodeRedisOpTimeout)
	defer cancel()
	keys, err := r.client.ScanKeys(ctx, haredis.NodeHeartbeatPrefix+"*")
	if err != nil {
		return 0
	}
	now := time.Now().UTC()
	alive := 0
	for _, key := range keys {
		raw, ok, err := r.client.Get(ctx, key)
		if err != nil || !ok {
			continue
		}
		hb, ok := parseNodeHeartbeat(raw)
		if !ok {
			continue
		}
		if hb.alive(now) {
			alive++
		}
	}
	return alive
}

// readLiveNodes 读取当前所有存活节点心跳 (供 ClusterInspector 和
// OrphanCleaner 共用)。返回的 map 以 nodeID 为键。
func readLiveNodes(ctx context.Context, client *haredis.Client) (map[string]nodeHeartbeat, error) {
	keys, err := client.ScanKeys(ctx, haredis.NodeHeartbeatPrefix+"*")
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	out := make(map[string]nodeHeartbeat)
	for _, key := range keys {
		raw, ok, err := client.Get(ctx, key)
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
			id = key[len(haredis.NodeHeartbeatPrefix):]
		}
		if hb.alive(now) {
			out[id] = hb
		}
	}
	return out, nil
}
