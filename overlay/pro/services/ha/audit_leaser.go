package ha

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/semaphoreui/semaphore/pro/pkg/haredis"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	log "github.com/sirupsen/logrus"
)

const (
	auditLeaseTTL       = 10 * time.Second
	auditLeaseRenew     = 1 * time.Second
	auditLeaseOpTO      = 2 * time.Second
	auditLeaseKeyPrefix = haredis.AuditLeasePrefix
)

type auditExportLeaser struct {
	client *haredis.Client
	nodeID string
}

func newAuditExportLeaser(haRedis pro_interfaces.HARedis) pro_interfaces.AuditExportLeaser {
	client, ok := clientOf(haRedis)
	if !ok {
		return nil
	}
	return &auditExportLeaser{
		client: client,
		nodeID: resolveNodeID(),
	}
}

var _ pro_interfaces.AuditExportLeaser = (*auditExportLeaser)(nil)

func (l *auditExportLeaser) TryAcquire(ctx context.Context, destinationID string) (pro_interfaces.AuditExportLease, bool, error) {
	if l == nil || l.client == nil {
		return nil, false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	opCtx, cancel := context.WithTimeout(ctx, auditLeaseOpTO)
	defer cancel()

	key := auditLeaseKeyPrefix + destinationID
	token := l.nodeID + ":" + randomToken()
	ok, err := l.client.SetNX(opCtx, key, token, auditLeaseTTL)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, nil
	}

	lease := &auditExportLease{
		client: l.client,
		key:    key,
		token:  token,
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
		lost:   make(chan struct{}),
	}
	lease.valid.Store(true)
	go lease.renewLoop()
	return lease, true, nil
}

type auditExportLease struct {
	client *haredis.Client
	key    string
	token  string

	valid atomic.Bool

	stop        chan struct{}
	done        chan struct{}
	lost        chan struct{}
	loseOnce    sync.Once
	releaseOnce sync.Once
}

var _ pro_interfaces.AuditExportLease = (*auditExportLease)(nil)

func (l *auditExportLease) Lost() <-chan struct{} { return l.lost }

func (l *auditExportLease) markLost() {
	l.loseOnce.Do(func() {
		l.valid.Store(false)
		close(l.lost)
	})
}

func (l *auditExportLease) checkOwnership(ctx context.Context) bool {
	cur, exists, err := l.client.Get(ctx, l.key)
	if err != nil {
		return false
	}
	return exists && cur == l.token
}

func (l *auditExportLease) Valid() bool {
	if l == nil || !l.valid.Load() {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), auditLeaseOpTO)
	defer cancel()
	if !l.checkOwnership(ctx) {
		l.markLost()
		return false
	}
	return l.valid.Load()
}

func (l *auditExportLease) renewLoop() {
	defer close(l.done)
	ticker := time.NewTicker(auditLeaseRenew)
	defer ticker.Stop()
	for {
		select {
		case <-l.stop:
			return
		case <-ticker.C:
			if !l.valid.Load() {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), auditLeaseOpTO)
			cur, exists, err := l.client.Get(ctx, l.key)
			if err != nil {
				cancel()
				log.WithError(err).WithField("lease_key", l.key).Warn("ha: audit export lease renewal failed")
				l.markLost()
				return
			}
			if !exists || cur != l.token {
				cancel()
				l.markLost()
				return
			}
			ok, err := l.client.PExpire(ctx, l.key, auditLeaseTTL)
			cancel()
			if err != nil || !ok {
				if err != nil {
					log.WithError(err).WithField("lease_key", l.key).Warn("ha: audit export lease expire failed")
				}
				l.markLost()
				return
			}
		}
	}
}

func (l *auditExportLease) Release() {
	if l == nil {
		return
	}
	l.releaseOnce.Do(func() {
		l.markLost()
		close(l.stop)
		<-l.done

		ctx, cancel := context.WithTimeout(context.Background(), auditLeaseOpTO)
		defer cancel()
		// 只删除仍由自己持有的 key, 避免误删接管者的租约。
		if l.checkOwnership(ctx) {
			_, _ = l.client.Del(ctx, l.key)
		}
	})
}
