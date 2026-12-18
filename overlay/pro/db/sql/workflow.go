package sql

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Masterminds/squirrel"
	"github.com/go-gorp/gorp/v3"
	"github.com/semaphoreui/semaphore/db"
	coresql "github.com/semaphoreui/semaphore/db/sql"
	"github.com/semaphoreui/semaphore/pkg/common_errors"
)

// WorkflowStoreImpl 是自研的 Workflow 存储实现 (SQL)。
// 对应表: project__workflow_template / _revision / _node / _edge / _run /
// _approval / _delay，节点的 task_params 存放在 project__task_params。
type WorkflowStoreImpl struct {
	db *coresql.SqlDb
}

func NewWorkflowStore(store db.Store) *WorkflowStoreImpl {
	core, _ := store.(*coresql.SqlDb)
	return &WorkflowStoreImpl{db: core}
}

func (d *WorkflowStoreImpl) conn() *coresql.SqlDbConnection {
	return d.db.GetConnection()
}

func timeArg(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UTC()
}

func timeValue(t time.Time) time.Time {
	return t.UTC()
}

func nullableInt(i *int) any {
	if i == nil {
		return nil
	}
	return *i
}

func parseWorkflowSurveyVars(raw *string) ([]db.SurveyVar, error) {
	vars := make([]db.SurveyVar, 0)
	if raw == nil || *raw == "" {
		return vars, nil
	}
	if err := json.Unmarshal([]byte(*raw), &vars); err != nil {
		return nil, err
	}
	if vars == nil {
		vars = make([]db.SurveyVar, 0)
	}
	return vars, nil
}

func parseNodeSurveyInputs(raw *string) ([]db.WorkflowNodeSurveyInput, error) {
	if raw == nil || *raw == "" {
		return nil, nil
	}
	var inputs []db.WorkflowNodeSurveyInput
	if err := json.Unmarshal([]byte(*raw), &inputs); err != nil {
		return nil, err
	}
	return inputs, nil
}

func parseEdgeInputMappings(raw *string) ([]db.WorkflowInputMapping, error) {
	if raw == nil || *raw == "" {
		return nil, nil
	}
	var mappings []db.WorkflowInputMapping
	if err := json.Unmarshal([]byte(*raw), &mappings); err != nil {
		return nil, err
	}
	if mappings == nil {
		mappings = make([]db.WorkflowInputMapping, 0)
	}
	return mappings, nil
}

// ---------- 读取图 ----------

func (d *WorkflowStoreImpl) loadNodesWithProject(projectID int, where string, args ...any) ([]db.WorkflowNode, error) {
	var nodes []db.WorkflowNode
	// inventory_id / environment_id / limit 是保留的旧列，模型中不再映射，显式列出字段避免 gorp 报错。
	query := "select id, workflow_template_id, revision_id, template_id, kind, convergence_mode, approval_timeout, approval_message, task_params_id, note, delay_seconds, survey_inputs, position_x, position_y from project__workflow_node where " + where + " order by id"
	if _, err := d.conn().SelectAll(&nodes, query, args...); err != nil {
		return nil, err
	}
	if nodes == nil {
		nodes = make([]db.WorkflowNode, 0)
	}
	for i := range nodes {
		inputs, err := parseNodeSurveyInputs(nodes[i].SurveyInputsJSON)
		if err != nil {
			return nil, err
		}
		nodes[i].SurveyInputs = inputs

		if nodes[i].TaskParamsID != nil {
			var tp db.TaskParams
			if err := d.conn().SelectOne(&tp,
				"select * from project__task_params where id=? and project_id=?",
				*nodes[i].TaskParamsID, projectID); err != nil {
				return nil, err
			}
			nodes[i].TaskParams = &tp
		}
	}
	return nodes, nil
}

func (d *WorkflowStoreImpl) loadEdges(where string, args ...any) ([]db.WorkflowEdge, error) {
	var edges []db.WorkflowEdge
	query := "select * from project__workflow_edge where " + where + " order by id"
	if _, err := d.conn().SelectAll(&edges, query, args...); err != nil {
		return nil, err
	}
	if edges == nil {
		edges = make([]db.WorkflowEdge, 0)
	}
	for i := range edges {
		mappings, err := parseEdgeInputMappings(edges[i].InputMappingsJSON)
		if err != nil {
			return nil, err
		}
		edges[i].InputMappings = mappings
	}
	return edges, nil
}

func (d *WorkflowStoreImpl) loadLastRun(workflow *db.WorkflowTemplate) error {
	var run db.WorkflowRun
	err := d.conn().SelectOne(&run,
		"select * from project__workflow_run where project_id=? and workflow_template_id=? order by id desc limit 1",
		workflow.ProjectID, workflow.ID)
	if errors.Is(err, db.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	workflow.LastRun = &run
	return nil
}

func (d *WorkflowStoreImpl) loadWorkflowGraph(workflow *db.WorkflowTemplate) error {
	var rev db.WorkflowRevision
	err := d.conn().SelectOne(&rev,
		"select * from project__workflow_revision where project_id=? and workflow_template_id=? order by `number` desc limit 1",
		workflow.ProjectID, workflow.ID)
	if errors.Is(err, db.ErrNotFound) {
		workflow.SurveyVars = make([]db.SurveyVar, 0)
		nodes, nerr := d.loadNodesWithProject(workflow.ProjectID,
			"workflow_template_id=? and revision_id is null", workflow.ID)
		if nerr != nil {
			return nerr
		}
		edges, eerr := d.loadEdges("workflow_template_id=? and revision_id is null", workflow.ID)
		if eerr != nil {
			return eerr
		}
		workflow.Nodes = nodes
		workflow.Edges = edges
		return nil
	}
	if err != nil {
		return err
	}

	workflow.RevisionID = rev.ID
	workflow.Revision = rev.Number
	surveyVars, err := parseWorkflowSurveyVars(rev.SurveyVarsJSON)
	if err != nil {
		return err
	}
	workflow.SurveyVars = surveyVars

	nodes, err := d.loadNodesWithProject(workflow.ProjectID, "revision_id=?", rev.ID)
	if err != nil {
		return err
	}
	edges, err := d.loadEdges("revision_id=?", rev.ID)
	if err != nil {
		return err
	}
	workflow.Nodes = nodes
	workflow.Edges = edges
	return nil
}

// ---------- 模板 CRUD ----------

func (d *WorkflowStoreImpl) GetWorkflowTemplates(projectID int, viewer *db.Viewer, params db.RetrieveQueryParams) (res []db.WorkflowTemplate, err error) {
	pp, err := params.Validate(db.WorkflowTemplateProps)
	if err != nil {
		return nil, err
	}

	q := squirrel.Select("wt.*").From("project__workflow_template wt").Where("wt.project_id=?", projectID)
	if viewer != nil && !viewer.Admin {
		where, args := coresql.VisibleWorkflowsWhere(projectID, viewer.UserID, "wt")
		q = q.Where(where, args...)
	}

	sortBy := pp.SortBy
	if sortBy == "" {
		sortBy = "name"
	}
	order := "ASC"
	if pp.SortInverted {
		order = "DESC"
	}
	q = q.OrderBy("wt." + sortBy + " " + order + ", wt.id ASC")
	if pp.Count > 0 {
		q = q.Limit(uint64(pp.Count))
	}
	if pp.Offset > 0 {
		q = q.Offset(uint64(pp.Offset))
	}

	query, args, err := q.ToSql()
	if err != nil {
		return nil, err
	}
	res = make([]db.WorkflowTemplate, 0)
	if _, err = d.conn().SelectAll(&res, query, args...); err != nil {
		return nil, err
	}
	for i := range res {
		if err = d.loadWorkflowGraph(&res[i]); err != nil {
			return nil, err
		}
		if err = d.loadLastRun(&res[i]); err != nil {
			return nil, err
		}
	}
	return res, nil
}

func (d *WorkflowStoreImpl) GetWorkflowTemplate(projectID int, workflowID int) (res db.WorkflowTemplate, err error) {
	err = d.conn().SelectOne(&res,
		"select * from project__workflow_template where project_id=? and id=?",
		projectID, workflowID)
	if err != nil {
		return res, err
	}
	if err = d.loadWorkflowGraph(&res); err != nil {
		return res, err
	}
	if err = d.loadLastRun(&res); err != nil {
		return res, err
	}
	return res, nil
}

func (d *WorkflowStoreImpl) insertRevisionTx(tx *gorp.Transaction, projectID int, workflowID int, number int, created time.Time, authorID *int, surveyVars []db.SurveyVar) (int, error) {
	var surveyJSON any
	if len(surveyVars) > 0 {
		b, err := json.Marshal(surveyVars)
		if err != nil {
			return 0, err
		}
		surveyJSON = string(b)
	}
	return d.conn().InsertTx(tx, "id",
		"insert into project__workflow_revision (project_id, workflow_template_id, `number`, created, created_by_user_id, survey_vars) values (?, ?, ?, ?, ?, ?)",
		projectID, workflowID, number, created.UTC(), nullableInt(authorID), surveyJSON)
}

func (d *WorkflowStoreImpl) insertTaskParamsTx(tx *gorp.Transaction, projectID int, params *db.TaskParams) (int, error) {
	tp := *params
	tp.ID = 0
	tp.ProjectID = projectID
	var paramsArg any
	if tp.Params != nil {
		paramsArg = tp.Params
	}
	return d.conn().InsertTx(tx, "id",
		"insert into project__task_params (project_id, environment, arguments, git_branch, message, version, inventory_id, params) values (?, ?, ?, ?, ?, ?, ?, ?)",
		projectID, tp.Environment, tp.Arguments, tp.GitBranch, tp.Message, tp.Version, tp.InventoryID, paramsArg)
}

func (d *WorkflowStoreImpl) insertGraphTx(tx *gorp.Transaction, projectID int, workflowID int, revisionID int, nodes []db.WorkflowNode, edges []db.WorkflowEdge) error {
	nodeIDMap := make(map[int]int, len(nodes))
	for _, node := range nodes {
		if _, exists := nodeIDMap[node.ID]; exists {
			return common_errors.NewValidationError(fmt.Sprintf("workflow node id %d is used more than once", node.ID))
		}

		var taskParamsID *int
		if node.TaskParams != nil {
			id, err := d.insertTaskParamsTx(tx, projectID, node.TaskParams)
			if err != nil {
				return err
			}
			taskParamsID = &id
		}

		var surveyInputs any
		if len(node.SurveyInputs) > 0 {
			b, err := json.Marshal(node.SurveyInputs)
			if err != nil {
				return err
			}
			surveyInputs = string(b)
		}

		newID, err := d.conn().InsertTx(tx, "id",
			"insert into project__workflow_node "+
				"(workflow_template_id, revision_id, template_id, kind, convergence_mode, approval_timeout, approval_message, note, task_params_id, delay_seconds, survey_inputs, position_x, position_y) "+
				"values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
			workflowID, revisionID, node.TemplateID, string(node.EffectiveKind()), string(node.EffectiveConvergenceMode()),
			node.ApprovalTimeout, node.ApprovalMessage, node.Note, taskParamsID, node.DelaySeconds, surveyInputs,
			node.PositionX, node.PositionY)
		if err != nil {
			return err
		}
		nodeIDMap[node.ID] = newID
	}

	for _, edge := range edges {
		sourceID, ok := nodeIDMap[edge.SourceNodeID]
		if !ok {
			return common_errors.NewValidationError(fmt.Sprintf("workflow edge source node %d does not exist", edge.SourceNodeID))
		}
		destID, ok := nodeIDMap[edge.DestinationNodeID]
		if !ok {
			return common_errors.NewValidationError(fmt.Sprintf("workflow edge destination node %d does not exist", edge.DestinationNodeID))
		}

		mode := edge.EffectiveInputMode()
		var mappings any
		if mode == db.WorkflowEdgeInputExplicit {
			list := edge.InputMappings
			if list == nil {
				list = make([]db.WorkflowInputMapping, 0)
			}
			b, err := json.Marshal(list)
			if err != nil {
				return err
			}
			mappings = string(b)
		}

		_, err := d.conn().InsertTx(tx, "id",
			"insert into project__workflow_edge (workflow_template_id, revision_id, source_node_id, destination_node_id, `condition`, input_mode, input_mappings) values (?, ?, ?, ?, ?, ?, ?)",
			workflowID, revisionID, sourceID, destID, string(edge.Condition), string(mode), mappings)
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *WorkflowStoreImpl) CreateWorkflowTemplate(workflow db.WorkflowTemplate) (res db.WorkflowTemplate, err error) {
	tx, err := d.conn().Begin()
	if err != nil {
		return res, err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC()
	workflowID, err := d.conn().InsertTx(tx, "id",
		"insert into project__workflow_template (project_id, name, description, start_version) values (?, ?, ?, ?)",
		workflow.ProjectID, workflow.Name, workflow.Description, workflow.StartVersion)
	if err != nil {
		return res, err
	}

	revisionID, err := d.insertRevisionTx(tx, workflow.ProjectID, workflowID, 1, now, workflow.RevisionAuthorID, workflow.SurveyVars)
	if err != nil {
		return res, err
	}
	if err = d.insertGraphTx(tx, workflow.ProjectID, workflowID, revisionID, workflow.Nodes, workflow.Edges); err != nil {
		return res, err
	}

	if err = tx.Commit(); err != nil {
		return res, err
	}
	return d.GetWorkflowTemplate(workflow.ProjectID, workflowID)
}

func (d *WorkflowStoreImpl) UpdateWorkflowTemplate(workflow db.WorkflowTemplate) (err error) {
	tx, err := d.conn().Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var existingID int
	err = tx.SelectOne(&existingID,
		d.db.PrepareQuery("select id from project__workflow_template where project_id=? and id=?"),
		workflow.ProjectID, workflow.ID)
	if err != nil {
		return mapNoRows(err)
	}

	if _, err = d.conn().ExecTx(tx,
		"update project__workflow_template set name=?, description=?, start_version=? where project_id=? and id=?",
		workflow.Name, workflow.Description, workflow.StartVersion, workflow.ProjectID, workflow.ID); err != nil {
		return err
	}

	var maxNumber int
	if err = tx.SelectOne(&maxNumber,
		d.db.PrepareQuery("select coalesce(max(`number`), 0) from project__workflow_revision where workflow_template_id=?"),
		workflow.ID); err != nil {
		return err
	}

	now := time.Now().UTC()
	revisionID, err := d.insertRevisionTx(tx, workflow.ProjectID, workflow.ID, maxNumber+1, now, workflow.RevisionAuthorID, workflow.SurveyVars)
	if err != nil {
		return err
	}
	if err = d.insertGraphTx(tx, workflow.ProjectID, workflow.ID, revisionID, workflow.Nodes, workflow.Edges); err != nil {
		return err
	}

	// 收集将被删除的旧节点(未引用 revision 以及旧版 revision_id 为空)的 task_params。
	var paramsIDs []int
	if _, err = tx.Select(&paramsIDs,
		d.db.PrepareQuery(`
			select n.task_params_id from project__workflow_node n
			where n.workflow_template_id = ?
			  and n.task_params_id is not null
			  and (
			    n.revision_id is null
			    or (n.revision_id <> ? and not exists (
			      select 1 from project__workflow_run r where r.revision_id = n.revision_id
			    ))
			  )
		`), workflow.ID, revisionID); err != nil {
		return err
	}

	// 旧版本数据(未关联 revision 的历史行)。
	if _, err = d.conn().ExecTx(tx,
		"delete from project__workflow_edge where workflow_template_id=? and revision_id is null", workflow.ID); err != nil {
		return err
	}
	if _, err = d.conn().ExecTx(tx,
		"delete from project__workflow_node where workflow_template_id=? and revision_id is null", workflow.ID); err != nil {
		return err
	}

	// 删除没有任何 run 引用的旧 revision，节点和边通过外键级联删除。
	if _, err = d.conn().ExecTx(tx, `
		delete from project__workflow_revision
		where workflow_template_id = ? and id <> ?
		  and not exists (
		    select 1 from project__workflow_run r where r.revision_id = project__workflow_revision.id
		  )
	`, workflow.ID, revisionID); err != nil {
		return err
	}

	for _, id := range paramsIDs {
		if _, err = d.conn().ExecTx(tx, "delete from project__task_params where id=? and project_id=?", id, workflow.ProjectID); err != nil {
			return err
		}
	}

	return tx.Commit()
}

func (d *WorkflowStoreImpl) DeleteWorkflowTemplate(projectID int, workflowID int) (err error) {
	tx, err := d.conn().Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var paramsIDs []int
	if _, err = tx.Select(&paramsIDs,
		d.db.PrepareQuery(`
			select n.task_params_id from project__workflow_node n
			where n.workflow_template_id = ? and n.task_params_id is not null
		`), workflowID); err != nil {
		return err
	}

	res, err := d.conn().ExecTx(tx,
		"delete from project__workflow_template where project_id=? and id=?", projectID, workflowID)
	if err != nil {
		return err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return db.ErrNotFound
	}

	for _, id := range paramsIDs {
		if _, err = d.conn().ExecTx(tx, "delete from project__task_params where id=? and project_id=?", id, projectID); err != nil {
			return err
		}
	}

	return tx.Commit()
}

// ---------- Revision ----------

func (d *WorkflowStoreImpl) GetWorkflowRevisions(projectID int, workflowID int) (res []db.WorkflowRevision, err error) {
	res = make([]db.WorkflowRevision, 0)
	if _, err = d.conn().SelectAll(&res,
		"select * from project__workflow_revision where project_id=? and workflow_template_id=? order by `number` desc, id desc",
		projectID, workflowID); err != nil {
		return nil, err
	}
	for i := range res {
		vars, perr := parseWorkflowSurveyVars(res[i].SurveyVarsJSON)
		if perr != nil {
			return nil, perr
		}
		res[i].SurveyVars = vars
		var count int
		if err = d.conn().SelectOne(&count,
			"select count(*) from project__workflow_run where project_id=? and revision_id=?",
			projectID, res[i].ID); err != nil {
			return nil, err
		}
		res[i].HasRuns = count > 0
	}
	return res, nil
}

func (d *WorkflowStoreImpl) GetWorkflowRevisionGraph(projectID int, revisionID int) (res db.WorkflowTemplate, err error) {
	var rev db.WorkflowRevision
	if err = d.conn().SelectOne(&rev,
		"select * from project__workflow_revision where project_id=? and id=?",
		projectID, revisionID); err != nil {
		return res, err
	}

	if err = d.conn().SelectOne(&res,
		"select * from project__workflow_template where project_id=? and id=?",
		projectID, rev.WorkflowTemplateID); err != nil {
		return res, err
	}

	res.RevisionID = rev.ID
	res.Revision = rev.Number
	vars, err := parseWorkflowSurveyVars(rev.SurveyVarsJSON)
	if err != nil {
		return res, err
	}
	res.SurveyVars = vars

	nodes, err := d.loadNodesWithProject(projectID, "revision_id=?", rev.ID)
	if err != nil {
		return res, err
	}
	edges, err := d.loadEdges("revision_id=?", rev.ID)
	if err != nil {
		return res, err
	}
	res.Nodes = nodes
	res.Edges = edges
	return res, nil
}

// ---------- Runs ----------

func validateRunParams(params db.RetrieveQueryParams) error {
	if params.Count < 0 {
		return common_errors.NewValidationError("count must be positive")
	}
	if params.Offset < 0 {
		return common_errors.NewValidationError("offset must be positive")
	}
	if params.Offset > 0 && params.Count <= 0 {
		return common_errors.NewValidationError("offset cannot be without limit")
	}
	return nil
}

func (d *WorkflowStoreImpl) GetWorkflowRuns(projectID int, workflowTemplateID int, params db.RetrieveQueryParams) (res []db.WorkflowRun, err error) {
	if err = validateRunParams(params); err != nil {
		return nil, err
	}
	res = make([]db.WorkflowRun, 0)
	query := "select * from project__workflow_run where project_id=? and workflow_template_id=? order by id desc"
	args := []any{projectID, workflowTemplateID}
	if params.Count > 0 {
		query += " limit ?"
		args = append(args, params.Count)
		if params.Offset > 0 {
			query += " offset ?"
			args = append(args, params.Offset)
		}
	}
	if _, err = d.conn().SelectAll(&res, query, args...); err != nil {
		return nil, err
	}
	return res, nil
}

func (d *WorkflowStoreImpl) GetWorkflowRun(projectID int, workflowTemplateID int, runID int) (res db.WorkflowRun, err error) {
	err = d.conn().SelectOne(&res,
		"select * from project__workflow_run where project_id=? and workflow_template_id=? and id=?",
		projectID, workflowTemplateID, runID)
	return res, err
}

func (d *WorkflowStoreImpl) GetWorkflowRunByID(projectID int, runID int) (res db.WorkflowRun, err error) {
	err = d.conn().SelectOne(&res,
		"select * from project__workflow_run where project_id=? and id=?",
		projectID, runID)
	return res, err
}

func (d *WorkflowStoreImpl) GetActiveWorkflowRuns() (res []db.WorkflowRun, err error) {
	res = make([]db.WorkflowRun, 0)
	_, err = d.conn().SelectAll(&res,
		"select * from project__workflow_run where status in (?, ?) order by id asc",
		db.WorkflowRunRunning, db.WorkflowRunApproval)
	if err != nil {
		return nil, err
	}
	return res, nil
}

func (d *WorkflowStoreImpl) CreateWorkflowRun(run db.WorkflowRun) (res db.WorkflowRun, err error) {
	id, err := d.conn().Insert("id",
		"insert into project__workflow_run (project_id, workflow_template_id, revision_id, status, version, environment, `start`, `end`, root_task_id) values (?, ?, ?, ?, ?, ?, ?, ?, ?)",
		run.ProjectID, run.WorkflowTemplateID, run.RevisionID, string(run.Status), run.Version, run.Environment,
		timeArg(run.Start), timeArg(run.End), run.RootTaskID)
	if err != nil {
		return run, err
	}
	res = run
	res.ID = id
	return res, nil
}

func (d *WorkflowStoreImpl) UpdateWorkflowRun(run db.WorkflowRun) error {
	res, err := d.conn().Exec(
		"update project__workflow_run set revision_id=?, status=?, version=?, environment=?, `start`=?, `end`=?, root_task_id=? where project_id=? and id=?",
		run.RevisionID, string(run.Status), run.Version, run.Environment, timeArg(run.Start), timeArg(run.End), run.RootTaskID,
		run.ProjectID, run.ID)
	if err != nil {
		return err
	}
	return ensureAffected(res, nil)
}

func (d *WorkflowStoreImpl) UpdateWorkflowRunStatusUnless(run db.WorkflowRun, excluded []db.WorkflowRunStatus) (ok bool, err error) {
	query := "update project__workflow_run set status=?, `end`=? where project_id=? and id=?"
	args := []any{string(run.Status), timeArg(run.End), run.ProjectID, run.ID}
	if len(excluded) > 0 {
		query += " and status not in ("
		for i, st := range excluded {
			if i > 0 {
				query += ", "
			}
			query += "?"
			args = append(args, string(st))
		}
		query += ")"
	}
	res, err := d.conn().Exec(query, args...)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func (d *WorkflowStoreImpl) SetWorkflowRunRootTask(projectID int, runID int, taskID int) (ok bool, err error) {
	res, err := d.conn().Exec(
		"update project__workflow_run set root_task_id=? where project_id=? and id=? and root_task_id is null",
		taskID, projectID, runID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// ---------- Approvals ----------

func (d *WorkflowStoreImpl) GetWorkflowApprovals(projectID int, runID int) (res []db.WorkflowApproval, err error) {
	res = make([]db.WorkflowApproval, 0)
	_, err = d.conn().SelectAll(&res,
		"select * from project__workflow_approval where project_id=? and workflow_run_id=? order by id",
		projectID, runID)
	if err != nil {
		return nil, err
	}
	return res, nil
}

func (d *WorkflowStoreImpl) GetWorkflowApproval(projectID int, runID int, nodeID int) (res db.WorkflowApproval, err error) {
	err = d.conn().SelectOne(&res,
		"select * from project__workflow_approval where project_id=? and workflow_run_id=? and workflow_node_id=? order by id desc limit 1",
		projectID, runID, nodeID)
	return res, err
}

func (d *WorkflowStoreImpl) CreateWorkflowApproval(approval db.WorkflowApproval) (res db.WorkflowApproval, err error) {
	if approval.Created.IsZero() {
		approval.Created = time.Now().UTC()
	}
	id, err := d.conn().Insert("id",
		"insert into project__workflow_approval (project_id, workflow_run_id, workflow_node_id, status, created, resolved, resolved_by_user_id) values (?, ?, ?, ?, ?, ?, ?)",
		approval.ProjectID, approval.WorkflowRunID, approval.WorkflowNodeID, string(approval.Status),
		timeValue(approval.Created), timeArg(approval.Resolved), approval.ResolvedByUserID)
	if err != nil {
		return approval, err
	}
	res = approval
	res.ID = id
	return res, nil
}

func (d *WorkflowStoreImpl) UpdateWorkflowApproval(approval db.WorkflowApproval) error {
	res, err := d.conn().Exec(
		"update project__workflow_approval set status=?, resolved=?, resolved_by_user_id=? where project_id=? and workflow_run_id=? and id=?",
		string(approval.Status), timeArg(approval.Resolved), approval.ResolvedByUserID,
		approval.ProjectID, approval.WorkflowRunID, approval.ID)
	if err != nil {
		return err
	}
	return ensureAffected(res, nil)
}

func (d *WorkflowStoreImpl) ResolveWorkflowApprovalIfPending(approval db.WorkflowApproval) (ok bool, err error) {
	res, err := d.conn().Exec(
		"update project__workflow_approval set status=?, resolved=?, resolved_by_user_id=? where project_id=? and workflow_run_id=? and id=? and status=?",
		string(approval.Status), timeArg(approval.Resolved), approval.ResolvedByUserID,
		approval.ProjectID, approval.WorkflowRunID, approval.ID, string(db.WorkflowApprovalPending))
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// ---------- Delays ----------

func (d *WorkflowStoreImpl) GetWorkflowDelays(projectID int, runID int) (res []db.WorkflowDelay, err error) {
	res = make([]db.WorkflowDelay, 0)
	_, err = d.conn().SelectAll(&res,
		"select * from project__workflow_delay where project_id=? and workflow_run_id=? order by id",
		projectID, runID)
	if err != nil {
		return nil, err
	}
	return res, nil
}

func (d *WorkflowStoreImpl) GetWorkflowDelay(projectID int, runID int, nodeID int) (res db.WorkflowDelay, err error) {
	err = d.conn().SelectOne(&res,
		"select * from project__workflow_delay where project_id=? and workflow_run_id=? and workflow_node_id=? order by id desc limit 1",
		projectID, runID, nodeID)
	return res, err
}

func (d *WorkflowStoreImpl) CreateWorkflowDelay(delay db.WorkflowDelay) (res db.WorkflowDelay, err error) {
	if delay.Created.IsZero() {
		delay.Created = time.Now().UTC()
	}
	id, err := d.conn().Insert("id",
		"insert into project__workflow_delay (project_id, workflow_run_id, workflow_node_id, status, resume_at, created, resolved) values (?, ?, ?, ?, ?, ?, ?)",
		delay.ProjectID, delay.WorkflowRunID, delay.WorkflowNodeID, string(delay.Status),
		timeValue(delay.ResumeAt), timeValue(delay.Created), timeArg(delay.Resolved))
	if err != nil {
		return delay, err
	}
	res = delay
	res.ID = id
	return res, nil
}

func (d *WorkflowStoreImpl) UpdateWorkflowDelay(delay db.WorkflowDelay) error {
	res, err := d.conn().Exec(
		"update project__workflow_delay set status=?, resume_at=?, resolved=? where project_id=? and workflow_run_id=? and id=?",
		string(delay.Status), timeValue(delay.ResumeAt), timeArg(delay.Resolved),
		delay.ProjectID, delay.WorkflowRunID, delay.ID)
	if err != nil {
		return err
	}
	return ensureAffected(res, nil)
}

func (d *WorkflowStoreImpl) ResolveWorkflowDelayIfWaiting(delay db.WorkflowDelay) (ok bool, err error) {
	res, err := d.conn().Exec(
		"update project__workflow_delay set status=?, resolved=? where project_id=? and workflow_run_id=? and id=? and status=?",
		string(delay.Status), timeArg(delay.Resolved),
		delay.ProjectID, delay.WorkflowRunID, delay.ID, string(db.WorkflowDelayWaiting))
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func (d *WorkflowStoreImpl) GetExpiredWorkflowDelays() (res []db.WorkflowDelay, err error) {
	var all []db.WorkflowDelay
	if _, err = d.conn().SelectAll(&all,
		"select * from project__workflow_delay where status=? order by resume_at, id",
		string(db.WorkflowDelayWaiting)); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	res = make([]db.WorkflowDelay, 0)
	for _, delay := range all {
		if !delay.ResumeAt.After(now) {
			res = append(res, delay)
		}
	}
	return res, nil
}

// ---------- Tasks ----------

func (d *WorkflowStoreImpl) GetWorkflowRunTasks(projectID int, runID int, params db.RetrieveQueryParams) ([]db.TaskWithTpl, error) {
	return d.db.GetWorkflowRunTasks(projectID, runID, params)
}

var _ db.WorkflowManager = (*WorkflowStoreImpl)(nil)
