package sql

import (
	"context"
	"slices"

	"github.com/Masterminds/squirrel"
	"github.com/semaphoreui/semaphore/db"
)

// applyAuditFilter 把筛选条件转成 squirrel 条件表达式。
func applyAuditFilter(q squirrel.SelectBuilder, f db.AuditEventFilter) squirrel.SelectBuilder {
	if f.From != nil {
		q = q.Where(squirrel.GtOrEq{"created": f.From.UTC()})
	}
	if f.To != nil {
		// 结束时间不包含, 与前端 "to 精确到分钟并 +1 分钟" 的语义一致
		q = q.Where(squirrel.Lt{"created": f.To.UTC()})
	}
	if f.User != "" {
		q = q.Where(squirrel.Eq{"actor_type": "user", "actor_id": f.User})
	}
	if f.ProjectID != nil {
		q = q.Where(squirrel.Eq{"project_id": *f.ProjectID})
	}
	if len(f.Kinds) > 0 {
		or := squirrel.Or{}
		for _, k := range f.Kinds {
			or = append(or, squirrel.Eq{"event_code": k.EventCode, "action": k.Action})
		}
		q = q.Where(or)
	}
	if f.Outcome != "" {
		q = q.Where(squirrel.Eq{"outcome": f.Outcome})
	}
	if f.IP != "" {
		q = q.Where(squirrel.Eq{"source_ip": f.IP})
	}
	if f.TargetType != "" {
		q = q.Where(squirrel.Eq{"target_type": f.TargetType})
	}
	if f.TargetID != "" {
		q = q.Where(squirrel.Eq{"target_id": f.TargetID})
	}
	return q
}

// ListAuditEventsFiltered 按筛选条件分页查询审计日志。
// 分页语义与 ListAuditEvents 一致: 默认最新在前; before 向前翻, after 向后翻并以升序读库后反转。
// Asc 模式 (导出用) 按 seq 升序返回 seq > After 的记录。
func (d *SqlDb) ListAuditEventsFiltered(ctx context.Context, f db.AuditEventFilter, limit int) (db.AuditEventPage, error) {
	var page db.AuditEventPage

	q := squirrel.Select("*").From("audit_event").Limit(uint64(limit + 1))
	q = applyAuditFilter(q, f)

	var before, after int64
	if f.Asc {
		// 导出: 升序游标
		if f.After > 0 {
			q = q.Where(squirrel.Gt{"seq": f.After})
		}
		q = q.OrderBy("seq asc")
	} else {
		before, after = f.Before, f.After
		switch {
		case after > 0:
			q = q.Where(squirrel.Gt{"seq": after}).OrderBy("seq asc")
		case before > 0:
			q = q.Where(squirrel.Lt{"seq": before}).OrderBy("seq desc")
		default:
			q = q.OrderBy("seq desc")
		}
	}

	query, args, err := q.ToSql()
	if err != nil {
		return page, err
	}
	var rows []db.AuditEvent
	if _, err = d.Sql().WithContext(ctx).Select(&rows, d.PrepareQuery(query), args...); err != nil {
		return page, err
	}

	more := len(rows) > limit
	if more {
		rows = rows[:limit]
	}

	if f.Asc {
		page.Events = rows
		return page, nil
	}

	if after > 0 {
		slices.Reverse(rows)
		page.Older = after + 1
		if more {
			page.Newer = rows[0].Seq
		}
		if len(rows) > 0 {
			page.Older = rows[len(rows)-1].Seq
		}
	} else {
		if more {
			page.Older = rows[len(rows)-1].Seq
		}
		if before > 0 {
			page.Newer = before - 1
		}
	}
	page.Events = rows
	return page, nil
}
