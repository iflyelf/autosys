package db

import (
	"context"
	"time"
)

// AuditEventKind 是审计事件类型筛选条件, 对应前端 "event_code/action"。
type AuditEventKind struct {
	EventCode string
	Action    string
}

// AuditEventFilter 是审计日志的筛选条件, 零值字段表示不限制。
type AuditEventFilter struct {
	From       *time.Time
	To         *time.Time
	User       string
	ProjectID  *int
	Kinds      []AuditEventKind
	Outcome    string
	IP         string
	TargetType string
	TargetID   string

	// Before / After 为 seq 游标, 0 表示未设置。
	Before int64
	After  int64
	// Asc 为 true 时按 seq 升序读取 (用于导出), 否则按游标方向分页。
	Asc bool
}

// AuditEventFilterManager 是按条件查询审计日志的存储能力, 由 SQL 存储实现。
type AuditEventFilterManager interface {
	ListAuditEventsFiltered(ctx context.Context, filter AuditEventFilter, limit int) (AuditEventPage, error)
}
