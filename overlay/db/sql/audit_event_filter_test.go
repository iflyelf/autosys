package sql

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/semaphoreui/semaphore/db"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func seedFilterEvents(t *testing.T, store *SqlDb) {
	t.Helper()
	mk := func(i int, mutate func(e *db.AuditEvent)) {
		e := fullAuditEvent()
		e.EventID = fmt.Sprintf("filter-%d", i)
		mutate(&e)
		_, err := store.CreateAuditEvent(context.Background(), e)
		require.NoError(t, err)
	}
	// seq 1..8
	mk(0, func(e *db.AuditEvent) { e.EventCode, e.Action, e.Outcome = "auth.login", "authenticate", "success" })
	mk(1, func(e *db.AuditEvent) {
		e.EventCode, e.Action, e.Outcome = "iam.role", "delete", "failure"
		e.ActorID, e.ActorName = "8", "bob"
	})
	mk(2, func(e *db.AuditEvent) {
		e.EventCode, e.Action, e.Outcome = "iam.role", "create", "success"
		e.ProjectID = nil
	})
	mk(3, func(e *db.AuditEvent) { e.EventCode, e.Action, e.Outcome = "auth.login", "authenticate", "failure" })
	mk(4, func(e *db.AuditEvent) {
		e.EventCode, e.Action, e.Outcome = "iam.role", "delete", "success"
		e.SourceIP = "192.0.2.9"
		e.ActorType, e.ActorID = "system", "0"
	})
	mk(5, func(e *db.AuditEvent) { e.TargetType, e.TargetID = "project", "42" })
	mk(6, func(e *db.AuditEvent) { e.Outcome = "failure" })
	mk(7, func(e *db.AuditEvent) { e.EventCode, e.Action = "runner.lifecycle", "register" })

	// 给较早的两行写入固定时间, 方便测时间范围
	old := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, seq := range []int{1, 2} {
		_, err := store.Sql().Exec(store.PrepareQuery("update audit_event set created = ? where seq = ?"), old.Add(time.Duration(seq)*time.Hour), seq)
		require.NoError(t, err)
	}
}

func filterSeqs(t *testing.T, store *SqlDb, f db.AuditEventFilter) []int64 {
	t.Helper()
	page, err := store.ListAuditEventsFiltered(context.Background(), f, 50)
	require.NoError(t, err)
	return pageSeqs(page)
}

func TestListAuditEventsFiltered_ByOutcomeAndKind(t *testing.T) {
	store := InitConfigCreateTestStore()
	seedFilterEvents(t, store)

	// 失败事件: seq 2, 4, 7
	assert.Equal(t, []int64{7, 4, 2}, filterSeqs(t, store, db.AuditEventFilter{Outcome: "failure"}))

	// iam.role/delete + iam.role/create: seq 2, 3, 5
	assert.Equal(t, []int64{5, 3, 2}, filterSeqs(t, store, db.AuditEventFilter{
		Kinds: []db.AuditEventKind{
			{EventCode: "iam.role", Action: "delete"},
			{EventCode: "iam.role", Action: "create"},
		},
	}))
}

func TestListAuditEventsFiltered_ByActorProjectTargetIP(t *testing.T) {
	store := InitConfigCreateTestStore()
	seedFilterEvents(t, store)

	assert.Equal(t, []int64{2}, filterSeqs(t, store, db.AuditEventFilter{User: "8"}))
	assert.Empty(t, filterSeqs(t, store, db.AuditEventFilter{User: "0"}), "系统操作不算用户")

	pid := 12
	assert.Equal(t, []int64{8, 7, 6, 5, 4, 2, 1}, filterSeqs(t, store, db.AuditEventFilter{ProjectID: &pid}))

	assert.Equal(t, []int64{6}, filterSeqs(t, store, db.AuditEventFilter{TargetType: "project"}))
	assert.Equal(t, []int64{6}, filterSeqs(t, store, db.AuditEventFilter{TargetID: "42"}))
	assert.Equal(t, []int64{5}, filterSeqs(t, store, db.AuditEventFilter{IP: "192.0.2.9"}))
}

func TestListAuditEventsFiltered_TimeRangeExclusiveEnd(t *testing.T) {
	store := InitConfigCreateTestStore()
	seedFilterEvents(t, store)

	from := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	to := time.Date(2026, 1, 1, 3, 0, 0, 0, time.UTC)

	// seq 1 (01:00) 与 seq 2 (02:00) 在范围内; 结束时间不包含
	assert.Equal(t, []int64{2, 1}, filterSeqs(t, store, db.AuditEventFilter{From: &from, To: &to}))

	from2 := time.Date(2026, 1, 1, 2, 0, 0, 0, time.UTC)
	assert.Equal(t, []int64{2}, filterSeqs(t, store, db.AuditEventFilter{From: &from2, To: &to}))
}

func TestListAuditEventsFiltered_PaginationAndAsc(t *testing.T) {
	store := InitConfigCreateTestStore()
	seedFilterEvents(t, store)

	// 失败事件共 3 条: seq 7, 4, 2 (新->旧)
	page, err := store.ListAuditEventsFiltered(context.Background(), db.AuditEventFilter{Outcome: "failure"}, 2)
	require.NoError(t, err)
	assert.Equal(t, []int64{7, 4}, pageSeqs(page))
	require.NotZero(t, page.Older)

	older, err := store.ListAuditEventsFiltered(context.Background(), db.AuditEventFilter{Outcome: "failure", Before: page.Older}, 2)
	require.NoError(t, err)
	assert.Equal(t, []int64{2}, pageSeqs(older))
	assert.Equal(t, int64(3), older.Newer, "after=3 继续向后翻能拿到上次的 7, 4")

	newer, err := store.ListAuditEventsFiltered(context.Background(), db.AuditEventFilter{Outcome: "failure", After: older.Newer}, 2)
	require.NoError(t, err)
	assert.Equal(t, []int64{7, 4}, pageSeqs(newer))

	// Asc 导出模式: 从 0 开始按 seq 升序分段读取
	got := []int64{}
	var after int64
	for {
		p, err := store.ListAuditEventsFiltered(context.Background(), db.AuditEventFilter{Outcome: "failure", Asc: true, After: after}, 2)
		require.NoError(t, err)
		if len(p.Events) == 0 {
			break
		}
		for _, e := range p.Events {
			got = append(got, e.Seq)
			after = e.Seq
		}
	}
	assert.Equal(t, []int64{2, 4, 7}, got)
}

func TestListAuditEventsFiltered_NoMatch(t *testing.T) {
	store := InitConfigCreateTestStore()
	seedFilterEvents(t, store)

	page, err := store.ListAuditEventsFiltered(context.Background(), db.AuditEventFilter{Outcome: "failure", IP: "203.0.113.1"}, 50)
	require.NoError(t, err)
	assert.Empty(t, page.Events)
	assert.Zero(t, page.Older)
	assert.Zero(t, page.Newer)
}
