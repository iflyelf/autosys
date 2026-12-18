package api

import (
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/semaphoreui/semaphore/api/helpers"
	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pro/pkg/features"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	"github.com/semaphoreui/semaphore/services/audit"

	log "github.com/sirupsen/logrus"
)

const auditFilterPageSize = 50
const auditExportPageSize = 1000

// AuditController 提供审计日志的筛选分页与导出 (自研实现)。
type AuditController struct {
	store        db.Store
	subscription pro_interfaces.SubscriptionService
}

func NewAuditController(store db.Store, subscription pro_interfaces.SubscriptionService) *AuditController {
	return &AuditController{store: store, subscription: subscription}
}

// featuresEnabled 判断当前授权是否允许使用筛选/导出。
func (c *AuditController) featuresEnabled() bool {
	if c.subscription == nil {
		return false
	}
	plan, err := features.CurrentPlan(c.subscription)
	return err == nil && plan != ""
}

type auditFilteredPage struct {
	Events []audit.Envelope `json:"events"`
	Older  *int64           `json:"older"`
	Newer  *int64           `json:"newer"`
}

// GetEvents 按筛选条件返回一页审计事件 (与无筛选接口相同的分页结构)。
func (c *AuditController) GetEvents(w http.ResponseWriter, r *http.Request) {
	if !c.featuresEnabled() {
		helpers.WriteErrorStatus(w, "审计日志筛选功能未启用", http.StatusForbidden)
		return
	}
	filter, err := parseAuditFilter(r.URL.Query())
	if err != nil {
		helpers.WriteErrorStatus(w, err.Error(), http.StatusBadRequest)
		return
	}
	manager, ok := c.store.(db.AuditEventFilterManager)
	if !ok {
		helpers.WriteErrorStatus(w, "审计日志筛选当前存储不支持", http.StatusInternalServerError)
		return
	}
	limit := auditFilterPageSize
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 500 {
			helpers.WriteErrorStatus(w, "limit 必须在 1 到 500 之间", http.StatusBadRequest)
			return
		}
		limit = n
	}
	page, err := manager.ListAuditEventsFiltered(r.Context(), filter, limit)
	if err != nil {
		log.WithError(err).WithField("context", "audit_log").Error("Failed to read audit events")
		helpers.WriteErrorStatus(w, "Failed to read audit events", http.StatusInternalServerError)
		return
	}
	body := auditFilteredPage{Events: []audit.Envelope{}}
	for _, row := range page.Events {
		envelope, err := audit.EnvelopeFromRow(row)
		if err != nil {
			log.WithError(err).WithField("context", "audit_log").Error("Failed to read audit events")
			helpers.WriteErrorStatus(w, "Failed to read audit events", http.StatusInternalServerError)
			return
		}
		body.Events = append(body.Events, envelope)
	}
	if page.Older > 0 {
		body.Older = &page.Older
	}
	if page.Newer > 0 {
		body.Newer = &page.Newer
	}
	helpers.WriteJSON(w, http.StatusOK, body)
}

// ExportEvents 按筛选条件导出审计事件, format=csv 或 jsonl (默认 csv)。
func (c *AuditController) ExportEvents(w http.ResponseWriter, r *http.Request) {
	if !c.featuresEnabled() {
		helpers.WriteErrorStatus(w, "审计日志导出功能未启用", http.StatusForbidden)
		return
	}
	filter, err := parseAuditFilter(r.URL.Query())
	if err != nil {
		helpers.WriteErrorStatus(w, err.Error(), http.StatusBadRequest)
		return
	}
	format := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("format")))
	if format == "" {
		format = "csv"
	}
	if format != "csv" && format != "jsonl" {
		helpers.WriteErrorStatus(w, "format 只支持 csv 或 jsonl", http.StatusBadRequest)
		return
	}
	manager, ok := c.store.(db.AuditEventFilterManager)
	if !ok {
		helpers.WriteErrorStatus(w, "审计日志筛选当前存储不支持", http.StatusInternalServerError)
		return
	}

	filename := fmt.Sprintf("audit-events-%s.%s", time.Now().UTC().Format("20060102-150405"), format)
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, filename))
	if format == "csv" {
		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	} else {
		w.Header().Set("Content-Type", "application/x-ndjson; charset=utf-8")
	}
	w.WriteHeader(http.StatusOK)

	flusher, _ := w.(http.Flusher)
	var (
		cw     *csv.Writer
		offset int64
	)
	if format == "csv" {
		cw = csv.NewWriter(w)
		cw.UseCRLF = true
		_ = cw.Write(auditCSVHeader)
	}
	filter.Asc = true // 导出按 seq 升序
	filter.Before = 0

	for {
		pageFilter := filter
		pageFilter.After = offset
		page, err := manager.ListAuditEventsFiltered(r.Context(), pageFilter, auditExportPageSize)
		if err != nil {
			log.WithError(err).WithField("context", "audit_log").Error("Failed to export audit events")
			return
		}
		if len(page.Events) == 0 {
			break
		}
		for _, row := range page.Events {
			offset = row.Seq
			if format == "csv" {
				_ = cw.Write(auditCSVRow(row))
				continue
			}
			envelope, err := audit.EnvelopeFromRow(row)
			if err != nil {
				continue
			}
			data, err := json.Marshal(envelope)
			if err != nil {
				continue
			}
			_, _ = io.WriteString(w, string(data)+"\n")
		}
		if format == "csv" {
			cw.Flush()
		}
		if flusher != nil {
			flusher.Flush()
		}
		if len(page.Events) < auditExportPageSize {
			break
		}
	}
	if format == "csv" {
		cw.Flush()
	}
}

var auditCSVHeader = []string{
	"seq", "event_id", "timestamp", "schema_version", "category", "event_code", "type",
	"action", "outcome", "reason", "actor_type", "actor_id", "actor_name", "actor_auth",
	"actor_token_fingerprint", "source_ip", "user_agent", "target_type", "target_id",
	"target_name", "project_id", "request_id", "instance_id", "node_id", "metadata",
}

func auditCSVRow(e db.AuditEvent) []string {
	projectID := ""
	if e.ProjectID != nil {
		projectID = strconv.Itoa(*e.ProjectID)
	}
	return []string{
		strconv.FormatInt(e.Seq, 10),
		e.EventID,
		e.Created.UTC().Format(audit.TimestampLayout),
		e.SchemaVersion,
		e.Category,
		e.EventCode,
		e.Type,
		e.Action,
		e.Outcome,
		e.Reason,
		e.ActorType,
		e.ActorID,
		e.ActorName,
		e.ActorAuth,
		e.ActorTokenFingerprint,
		e.SourceIP,
		e.UserAgent,
		e.TargetType,
		e.TargetID,
		e.TargetName,
		projectID,
		e.RequestID,
		e.InstanceID,
		e.NodeID,
		e.Metadata,
	}
}

// parseAuditFilter 解析查询参数: from, to, user, project, kind(可重复),
// outcome, ip, target_type, target_id, before, after。
func parseAuditFilter(query url.Values) (db.AuditEventFilter, error) {
	var f db.AuditEventFilter

	for name := range query {
		switch name {
		case "before", "after", "from", "to", "user", "project", "kind",
			"outcome", "ip", "target_type", "target_id", "format", "limit":
		default:
			return f, fmt.Errorf("不支持的筛选参数: %s", name)
		}
	}

	if value := query.Get("from"); value != "" {
		t, err := parseAuditTime(value)
		if err != nil {
			return f, errors.New("from 不是有效的时间")
		}
		f.From = &t
	}
	if value := query.Get("to"); value != "" {
		t, err := parseAuditTime(value)
		if err != nil {
			return f, errors.New("to 不是有效的时间")
		}
		f.To = &t
	}
	if f.From != nil && f.To != nil && !f.From.Before(*f.To) {
		return f, errors.New("from 必须早于 to")
	}
	if value := query.Get("user"); value != "" {
		id, err := strconv.Atoi(value)
		if err != nil || id < 1 {
			return f, errors.New("user 必须是正整数")
		}
		f.User = strconv.Itoa(id)
	}
	if value := query.Get("project"); value != "" {
		id, err := strconv.Atoi(value)
		if err != nil || id < 1 {
			return f, errors.New("project 必须是正整数")
		}
		f.ProjectID = &id
	}
	if values, ok := query["kind"]; ok {
		for _, raw := range values {
			for _, item := range strings.Split(raw, ",") {
				item = strings.TrimSpace(item)
				if item == "" {
					continue
				}
				code, action, found := strings.Cut(item, "/")
				if !found || code == "" || action == "" {
					return f, fmt.Errorf("kind 格式应为 event_code/action: %s", item)
				}
				f.Kinds = append(f.Kinds, db.AuditEventKind{EventCode: code, Action: action})
			}
		}
	}
	if value := query.Get("outcome"); value != "" {
		if value != "success" && value != "failure" {
			return f, errors.New("outcome 只能是 success 或 failure")
		}
		f.Outcome = value
	}
	f.IP = query.Get("ip")
	f.TargetType = query.Get("target_type")
	f.TargetID = query.Get("target_id")

	for _, name := range []string{"before", "after"} {
		if len(query[name]) > 1 {
			return f, fmt.Errorf("%s 只能出现一次", name)
		}
	}
	if value := query.Get("before"); value != "" {
		v, err := strconv.ParseInt(value, 10, 64)
		if err != nil || v < 1 {
			return f, errors.New("before 必须是正整数")
		}
		f.Before = v
	}
	if value := query.Get("after"); value != "" {
		v, err := strconv.ParseInt(value, 10, 64)
		if err != nil || v < 1 || v == 9223372036854775807 {
			return f, errors.New("after 必须是正整数")
		}
		f.After = v
	}
	if f.Before > 0 && f.After > 0 {
		return f, errors.New("before 与 after 不能同时指定")
	}
	return f, nil
}

func parseAuditTime(value string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339Nano, value); err == nil {
		return t, nil
	}
	return time.Parse(time.RFC3339, value)
}
