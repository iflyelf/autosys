package ha

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/semaphoreui/semaphore/api/sockets"
	"github.com/semaphoreui/semaphore/pro/pkg/haredis"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	log "github.com/sirupsen/logrus"
)

const wsBroadcastOpTO = 3 * time.Second

type wsEnvelope struct {
	Origin  string `json:"origin"`
	UserID  int    `json:"user_id"`
	Message []byte `json:"message"`
}

type wsBroadcaster struct {
	client *haredis.Client
	origin string

	mu      sync.Mutex
	started bool
	stopCh  chan struct{}
	doneCh  chan struct{}
	sub     *haredis.Subscription
}

func newWSBroadcaster(haRedis pro_interfaces.HARedis) sockets.Broadcaster {
	client, ok := clientOf(haRedis)
	if !ok {
		return nil
	}
	return &wsBroadcaster{
		client: client,
		origin: randomToken(),
	}
}

var _ sockets.Broadcaster = (*wsBroadcaster)(nil)

// deliverLocal 调用 sockets.LocalBroadcast 投递到本地连接。放到 goroutine 中
// 是为了避免本地 WebSocket hub 尚未启动时阻塞 Publish/订阅读循环。
func deliverLocal(userID int, msg []byte) {
	cp := append([]byte(nil), msg...)
	go sockets.LocalBroadcast(userID, cp)
}

func (b *wsBroadcaster) Start() {
	b.mu.Lock()
	if b.started {
		b.mu.Unlock()
		return
	}
	b.started = true
	b.stopCh = make(chan struct{})
	b.doneCh = make(chan struct{})
	stopCh := b.stopCh
	b.mu.Unlock()

	// 同步完成首次订阅确认, 保证 Start 返回后立即 Publish 的消息也能被
	// 本节点和其它节点收到。
	ctx, cancel := context.WithTimeout(context.Background(), wsBroadcastOpTO)
	sub, err := b.client.Subscribe(ctx, haredis.WSChannel)
	cancel()
	if err == nil && sub != nil {
		b.mu.Lock()
		b.sub = sub
		b.mu.Unlock()
	}

	go b.run(stopCh, sub)
}

func (b *wsBroadcaster) run(stopCh chan struct{}, sub *haredis.Subscription) {
	defer close(b.doneCh)
	for {
		if sub == nil {
			select {
			case <-stopCh:
				return
			default:
			}
			if b.client.Closed() {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), wsBroadcastOpTO)
			var err error
			sub, err = b.client.Subscribe(ctx, haredis.WSChannel)
			cancel()
			if err != nil {
				select {
				case <-stopCh:
					return
				case <-time.After(300 * time.Millisecond):
				}
				continue
			}
			b.mu.Lock()
			b.sub = sub
			b.mu.Unlock()
		}

		msgs := sub.Messages()
	readLoop:
		for {
			select {
			case <-stopCh:
				sub.Close()
				return
			case msg, ok := <-msgs:
				if !ok {
					break readLoop
				}
				var env wsEnvelope
				if err := json.Unmarshal([]byte(msg.Payload), &env); err != nil {
					continue
				}
				if env.Origin == b.origin {
					continue
				}
				deliverLocal(env.UserID, env.Message)
			}
		}
		sub.Close()
		b.mu.Lock()
		if b.sub == sub {
			b.sub = nil
		}
		b.mu.Unlock()
		sub = nil

		// Stop/Close 后不再重连。
		select {
		case <-stopCh:
			return
		default:
		}
		if b.client.Closed() {
			return
		}
		select {
		case <-stopCh:
			return
		case <-time.After(300 * time.Millisecond):
		}
	}
}

func (b *wsBroadcaster) Publish(userID int, msg []byte) {
	if b == nil {
		return
	}
	payload := append([]byte(nil), msg...)
	// 本地立即投递, 远端由各节点的订阅者收到 Pub/Sub 后调用 LocalBroadcast。
	deliverLocal(userID, payload)

	if b.client == nil || b.client.Closed() {
		return
	}
	env := wsEnvelope{Origin: b.origin, UserID: userID, Message: payload}
	raw, err := json.Marshal(env)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), wsBroadcastOpTO)
	defer cancel()
	if _, err = b.client.Publish(ctx, haredis.WSChannel, string(raw)); err != nil && !b.client.Closed() {
		log.WithError(err).Warn("ha: websocket broadcast publish failed")
	}
}

func (b *wsBroadcaster) Stop() {
	if b == nil {
		return
	}
	b.mu.Lock()
	if !b.started {
		b.mu.Unlock()
		return
	}
	b.started = false
	stopCh := b.stopCh
	doneCh := b.doneCh
	sub := b.sub
	b.sub = nil
	close(stopCh)
	b.mu.Unlock()

	if sub != nil {
		sub.Close()
	}
	if doneCh != nil {
		<-doneCh
	}
}
