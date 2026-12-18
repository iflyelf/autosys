package sql

import (
	"time"

	"github.com/semaphoreui/semaphore/db"
	coresql "github.com/semaphoreui/semaphore/db/sql"
)

// AnsibleTaskStoreImpl 保存任务摘要数据: 每台主机的执行统计与失败任务明细。
// 对应表: task__ansible_host / task__ansible_error。
type AnsibleTaskStoreImpl struct {
	db *coresql.SqlDb
}

func NewAnsibleTask(store db.Store) *AnsibleTaskStoreImpl {
	core, _ := store.(*coresql.SqlDb)
	return &AnsibleTaskStoreImpl{db: core}
}

func (d *AnsibleTaskStoreImpl) conn() *coresql.SqlDbConnection {
	return d.db.GetConnection()
}

func (d *AnsibleTaskStoreImpl) CreateAnsibleTaskHost(host db.AnsibleTaskHost) error {
	if host.Created.IsZero() {
		host.Created = time.Now().UTC()
	}
	_, err := d.conn().Insert("id",
		"insert into task__ansible_host (task_id, project_id, host, failed, ignored, changed, ok, rescued, skipped, unreachable) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
		host.TaskID, host.ProjectID, truncateText(host.Host, 250),
		host.Failed, host.Ignored, host.Changed, host.Ok, host.Rescued, host.Skipped, host.Unreachable)
	return err
}

func (d *AnsibleTaskStoreImpl) CreateAnsibleTaskError(taskErr db.AnsibleTaskError) error {
	if taskErr.Created.IsZero() {
		taskErr.Created = time.Now().UTC()
	}
	_, err := d.conn().Insert("id",
		"insert into task__ansible_error (task_id, project_id, host, task, error) values (?, ?, ?, ?, ?)",
		taskErr.TaskID, taskErr.ProjectID, truncateText(taskErr.Host, 250), truncateText(taskErr.Task, 250), truncateText(taskErr.Error, 1000))
	return err
}

func (d *AnsibleTaskStoreImpl) GetAnsibleTaskHosts(projectID int, taskID int) (res []db.AnsibleTaskHost, err error) {
	_, err = d.conn().SelectAll(&res,
		"select id, task_id, project_id, host, failed, ignored, changed, ok, rescued, skipped, unreachable from task__ansible_host where project_id = ? and task_id = ? order by id",
		projectID, taskID)
	return res, err
}

func (d *AnsibleTaskStoreImpl) GetAnsibleTaskErrors(projectID int, taskID int) (res []db.AnsibleTaskError, err error) {
	_, err = d.conn().SelectAll(&res,
		"select id, task_id, project_id, host, task, error from task__ansible_error where project_id = ? and task_id = ? order by id",
		projectID, taskID)
	return res, err
}

func truncateText(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max])
}
