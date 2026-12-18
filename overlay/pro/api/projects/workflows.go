package projects

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/semaphoreui/semaphore/api/helpers"
	"github.com/semaphoreui/semaphore/db"
	prodb "github.com/semaphoreui/semaphore/pro/db"
	"github.com/semaphoreui/semaphore/pro/pkg/features"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	"github.com/semaphoreui/semaphore/services/audit"
	log "github.com/sirupsen/logrus"
)

type workflowController struct {
	svc          pro_interfaces.WorkflowService
	workflowRepo db.WorkflowManager
}

func NewWorkflowController(svc pro_interfaces.WorkflowService, workflowRepo db.WorkflowManager) pro_interfaces.WorkflowController {
	return &workflowController{svc: svc, workflowRepo: workflowRepo}
}

func workflowFeatureEnabled(w http.ResponseWriter) bool {
	if !features.Enabled("workflows") {
		helpers.WriteErrorStatus(w, "Workflows feature is disabled", http.StatusForbidden)
		return false
	}
	return true
}

func requestStore(r *http.Request) (db.Store, bool) {
	v, ok := helpers.GetOkFromContext(r, "store")
	if !ok {
		return nil, false
	}
	store, ok := v.(db.Store)
	return store, ok
}

// fillWorkflowPermissions sets what the caller may do with each workflow: the
// project verbs from the request context plus the grants on the workflow.
func fillWorkflowPermissions(r *http.Request, workflows []db.WorkflowTemplate) error {
	if len(workflows) == 0 {
		return nil
	}
	user := helpers.UserFromContext(r)
	base, _ := helpers.GetFromContext(r, "permissions").(db.ProjectUserPermission)
	if user != nil && user.Admin {
		full := base | db.WorkflowGrantPermissions
		for i := range workflows {
			perms := full
			workflows[i].Permissions = &perms
		}
		return nil
	}

	grants := map[int]db.ProjectUserPermission{}
	if store, ok := requestStore(r); ok && user != nil {
		var err error
		grants, err = store.GetWorkflowGrantsForUser(workflows[0].ProjectID, user.ID)
		if err != nil {
			return err
		}
	}
	for i := range workflows {
		perms := base | grants[workflows[i].ID]
		workflows[i].Permissions = &perms
	}
	return nil
}

func fillOneWorkflowPermissions(r *http.Request, workflow *db.WorkflowTemplate) error {
	list := []db.WorkflowTemplate{*workflow}
	if err := fillWorkflowPermissions(r, list); err != nil {
		return err
	}
	workflow.Permissions = list[0].Permissions
	return nil
}

func (c *workflowController) GetWorkflows(w http.ResponseWriter, r *http.Request) {
	if !workflowFeatureEnabled(w) {
		return
	}
	project := helpers.GetFromContext(r, "project").(db.Project)
	user := helpers.UserFromContext(r)
	viewer := &db.Viewer{UserID: user.ID, Admin: user.Admin}
	workflows, err := c.workflowRepo.GetWorkflowTemplates(project.ID, viewer, helpers.QueryParams(r.URL))
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	if err = fillWorkflowPermissions(r, workflows); err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.WriteJSON(w, http.StatusOK, workflows)
}

func (c *workflowController) AddWorkflow(w http.ResponseWriter, r *http.Request) {
	if !workflowFeatureEnabled(w) {
		return
	}
	project := helpers.GetFromContext(r, "project").(db.Project)
	user := helpers.UserFromContext(r)

	var workflow db.WorkflowTemplate
	if !helpers.Bind(w, r, &workflow) {
		return
	}
	workflow.ID = 0
	workflow.ProjectID = project.ID
	workflow.Permissions = nil
	workflow.RevisionID = 0
	workflow.Revision = 0
	workflow.RevisionAuthorID = &user.ID
	workflow.LastRun = nil

	if store, ok := requestStore(r); ok {
		if err := prodb.ValidateWorkflowTemplate(store, workflow); err != nil {
			helpers.WriteError(w, err)
			return
		}
	}

	created, err := c.workflowRepo.CreateWorkflowTemplate(workflow)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	if err = fillOneWorkflowPermissions(r, &created); err != nil {
		helpers.WriteError(w, err)
		return
	}

	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:      audit.ResourceWorkflowCreate,
		Target:    audit.ResourceTarget(audit.TargetWorkflow, created.ID, created.Name),
		ProjectID: project.ID,
	})
	helpers.WriteJSON(w, http.StatusCreated, created)
}

func (c *workflowController) GetWorkflow(w http.ResponseWriter, r *http.Request) {
	if !workflowFeatureEnabled(w) {
		return
	}
	workflow := helpers.GetFromContext(r, "workflow").(db.WorkflowTemplate)
	if err := fillOneWorkflowPermissions(r, &workflow); err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.WriteJSON(w, http.StatusOK, workflow)
}

func (c *workflowController) UpdateWorkflow(w http.ResponseWriter, r *http.Request) {
	if !workflowFeatureEnabled(w) {
		return
	}
	old := helpers.GetFromContext(r, "workflow").(db.WorkflowTemplate)
	user := helpers.UserFromContext(r)

	var workflow db.WorkflowTemplate
	if !helpers.Bind(w, r, &workflow) {
		return
	}
	workflow.ID = old.ID
	workflow.ProjectID = old.ProjectID
	workflow.Permissions = nil
	workflow.RevisionID = 0
	workflow.Revision = 0
	workflow.RevisionAuthorID = &user.ID
	workflow.LastRun = nil

	if store, ok := requestStore(r); ok {
		if err := prodb.ValidateWorkflowTemplate(store, workflow); err != nil {
			helpers.WriteError(w, err)
			return
		}
	}
	if err := c.workflowRepo.UpdateWorkflowTemplate(workflow); err != nil {
		helpers.WriteError(w, err)
		return
	}

	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:      audit.ResourceWorkflowUpdate,
		Target:    audit.ResourceTarget(audit.TargetWorkflow, old.ID, workflow.Name),
		ProjectID: old.ProjectID,
	})
	w.WriteHeader(http.StatusNoContent)
}

func (c *workflowController) RemoveWorkflow(w http.ResponseWriter, r *http.Request) {
	if !workflowFeatureEnabled(w) {
		return
	}
	workflow := helpers.GetFromContext(r, "workflow").(db.WorkflowTemplate)
	if err := c.workflowRepo.DeleteWorkflowTemplate(workflow.ProjectID, workflow.ID); err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:      audit.ResourceWorkflowDelete,
		Target:    audit.ResourceTarget(audit.TargetWorkflow, workflow.ID, workflow.Name),
		ProjectID: workflow.ProjectID,
	})
	w.WriteHeader(http.StatusNoContent)
}

func (c *workflowController) GetWorkflowRevisions(w http.ResponseWriter, r *http.Request) {
	if !workflowFeatureEnabled(w) {
		return
	}
	project := helpers.GetFromContext(r, "project").(db.Project)
	workflow := helpers.GetFromContext(r, "workflow").(db.WorkflowTemplate)
	revisions, err := c.workflowRepo.GetWorkflowRevisions(project.ID, workflow.ID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	if revisions == nil {
		revisions = make([]db.WorkflowRevision, 0)
	}
	helpers.WriteJSON(w, http.StatusOK, revisions)
}

func (c *workflowController) GetWorkflowRevision(w http.ResponseWriter, r *http.Request) {
	if !workflowFeatureEnabled(w) {
		return
	}
	project := helpers.GetFromContext(r, "project").(db.Project)
	workflow := helpers.GetFromContext(r, "workflow").(db.WorkflowTemplate)
	revisionID, ok := helpers.GetIntParamOrAbort("revision_id", w, r)
	if !ok {
		return
	}
	graph, err := c.workflowRepo.GetWorkflowRevisionGraph(project.ID, revisionID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	if graph.ID != workflow.ID {
		helpers.WriteError(w, db.ErrNotFound)
		return
	}
	if err = fillOneWorkflowPermissions(r, &graph); err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.WriteJSON(w, http.StatusOK, graph)
}

func (c *workflowController) RunWorkflow(w http.ResponseWriter, r *http.Request) {
	if !workflowFeatureEnabled(w) {
		return
	}
	workflow := helpers.GetFromContext(r, "workflow").(db.WorkflowTemplate)
	user := helpers.UserFromContext(r)

	var params db.WorkflowRunParams
	if r.Body != nil {
		dec := json.NewDecoder(r.Body)
		if err := dec.Decode(&params); err != nil && !errors.Is(err, io.EOF) {
			helpers.WriteErrorStatus(w, "Bad request", http.StatusBadRequest)
			return
		}
	}

	run, err := c.svc.StartWorkflow(r.Context(), workflow, params, user)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.WriteJSON(w, http.StatusCreated, run)
}

func (c *workflowController) StopWorkflowRun(w http.ResponseWriter, r *http.Request) {
	if !workflowFeatureEnabled(w) {
		return
	}
	project := helpers.GetFromContext(r, "project").(db.Project)
	run := helpers.GetFromContext(r, "workflow_run").(db.WorkflowRun)
	user := helpers.UserFromContext(r)
	stopped, err := c.svc.StopWorkflowRun(project.ID, run.ID, user)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.WriteJSON(w, http.StatusOK, stopped)
}

func (c *workflowController) GetWorkflowRuns(w http.ResponseWriter, r *http.Request) {
	if !workflowFeatureEnabled(w) {
		return
	}
	project := helpers.GetFromContext(r, "project").(db.Project)
	workflow := helpers.GetFromContext(r, "workflow").(db.WorkflowTemplate)
	runs, err := c.workflowRepo.GetWorkflowRuns(project.ID, workflow.ID, helpers.QueryParams(r.URL))
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	if runs == nil {
		runs = make([]db.WorkflowRun, 0)
	}
	helpers.WriteJSON(w, http.StatusOK, runs)
}

type workflowRunNodeStatus struct {
	Node     db.WorkflowNode      `json:"node"`
	Task     *db.Task             `json:"task,omitempty"`
	Approval *db.WorkflowApproval `json:"approval,omitempty"`
	Delay    *db.WorkflowDelay    `json:"delay,omitempty"`
}

type workflowRunDetails struct {
	Run          db.WorkflowRun          `json:"run"`
	WorkflowName string                  `json:"workflow_name"`
	RevisionID   int                     `json:"revision_id,omitempty"`
	Revision     int                     `json:"revision,omitempty"`
	Nodes        []workflowRunNodeStatus `json:"nodes"`
	Edges        []db.WorkflowEdge       `json:"edges"`
}

func (c *workflowController) GetWorkflowRun(w http.ResponseWriter, r *http.Request) {
	if !workflowFeatureEnabled(w) {
		return
	}
	project := helpers.GetFromContext(r, "project").(db.Project)
	workflow := helpers.GetFromContext(r, "workflow").(db.WorkflowTemplate)
	run := helpers.GetFromContext(r, "workflow_run").(db.WorkflowRun)
	user := helpers.UserFromContext(r)

	// Lazy progression resolves approval timeouts/delay expiries on read.
	if c.svc != nil {
		if err := c.svc.ProgressWorkflowRun(project.ID, run.ID, user); err != nil {
			log.WithError(err).WithFields(log.Fields{
				"context": "workflow_api",
				"run_id":  run.ID,
			}).Warn("failed to progress workflow run on read")
		}
	}
	if fresh, err := c.workflowRepo.GetWorkflowRunByID(project.ID, run.ID); err == nil {
		run = fresh
	}

	var graph db.WorkflowTemplate
	var err error
	if run.RevisionID != 0 {
		graph, err = c.workflowRepo.GetWorkflowRevisionGraph(project.ID, run.RevisionID)
	} else {
		graph = workflow
	}
	if err != nil {
		helpers.WriteError(w, err)
		return
	}

	tasks, err := c.workflowRepo.GetWorkflowRunTasks(project.ID, run.ID, db.RetrieveQueryParams{})
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	taskByNode := make(map[int]*db.Task)
	for i := range tasks {
		if tasks[i].WorkflowNodeID == nil {
			continue
		}
		nodeID := *tasks[i].WorkflowNodeID
		if _, exists := taskByNode[nodeID]; !exists {
			taskByNode[nodeID] = &tasks[i].Task
		}
	}

	approvals, err := c.workflowRepo.GetWorkflowApprovals(project.ID, run.ID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	approvalByNode := make(map[int]*db.WorkflowApproval, len(approvals))
	for i := range approvals {
		approvalByNode[approvals[i].WorkflowNodeID] = &approvals[i]
	}

	delays, err := c.workflowRepo.GetWorkflowDelays(project.ID, run.ID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	delayByNode := make(map[int]*db.WorkflowDelay, len(delays))
	for i := range delays {
		delayByNode[delays[i].WorkflowNodeID] = &delays[i]
	}

	nodes := make([]workflowRunNodeStatus, 0, len(graph.Nodes))
	for _, node := range graph.Nodes {
		entry := workflowRunNodeStatus{Node: node}
		switch node.EffectiveKind() {
		case db.WorkflowNodeTaskKind:
			entry.Task = taskByNode[node.ID]
		case db.WorkflowNodeApprovalKind:
			entry.Approval = approvalByNode[node.ID]
		case db.WorkflowNodeDelayKind:
			entry.Delay = delayByNode[node.ID]
		}
		nodes = append(nodes, entry)
	}
	edges := graph.Edges
	if edges == nil {
		edges = make([]db.WorkflowEdge, 0)
	}

	revisionID := run.RevisionID
	if revisionID == 0 {
		revisionID = graph.RevisionID
	}
	revisionNumber := graph.Revision

	name := workflow.Name
	if name == "" {
		name = graph.Name
	}
	helpers.WriteJSON(w, http.StatusOK, workflowRunDetails{
		Run:          run,
		WorkflowName: name,
		RevisionID:   revisionID,
		Revision:     revisionNumber,
		Nodes:        nodes,
		Edges:        edges,
	})
}

func (c *workflowController) GetWorkflowRunArtifacts(w http.ResponseWriter, r *http.Request) {
	if !workflowFeatureEnabled(w) {
		return
	}
	project := helpers.GetFromContext(r, "project").(db.Project)
	run := helpers.GetFromContext(r, "workflow_run").(db.WorkflowRun)
	artifacts, err := c.svc.GetWorkflowRunArtifacts(project.ID, run.ID, nil)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	if artifacts == nil {
		artifacts = map[string]any{}
	}
	helpers.WriteJSON(w, http.StatusOK, artifacts)
}

func (c *workflowController) GetWorkflowApprovals(w http.ResponseWriter, r *http.Request) {
	if !workflowFeatureEnabled(w) {
		return
	}
	project := helpers.GetFromContext(r, "project").(db.Project)
	run := helpers.GetFromContext(r, "workflow_run").(db.WorkflowRun)
	approvals, err := c.workflowRepo.GetWorkflowApprovals(project.ID, run.ID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	if approvals == nil {
		approvals = make([]db.WorkflowApproval, 0)
	}
	helpers.WriteJSON(w, http.StatusOK, approvals)
}

func (c *workflowController) ResolveWorkflowApproval(w http.ResponseWriter, r *http.Request) {
	if !workflowFeatureEnabled(w) {
		return
	}
	project := helpers.GetFromContext(r, "project").(db.Project)
	workflow := helpers.GetFromContext(r, "workflow").(db.WorkflowTemplate)
	run := helpers.GetFromContext(r, "workflow_run").(db.WorkflowRun)
	user := helpers.UserFromContext(r)
	nodeID, ok := helpers.GetIntParamOrAbort("node_id", w, r)
	if !ok {
		return
	}

	var req struct {
		Status db.WorkflowApprovalStatus `json:"status"`
	}
	if !helpers.Bind(w, r, &req) {
		return
	}
	if req.Status == "" {
		helpers.WriteErrorStatus(w, "status is required", http.StatusBadRequest)
		return
	}

	approval, err := c.svc.ResolveWorkflowApproval(project.ID, workflow.ID, run.ID, nodeID, req.Status, user)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}

	kind := audit.WorkflowApprovalApprove
	if approval.Status == db.WorkflowApprovalRejected {
		kind = audit.WorkflowApprovalReject
	}
	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:      kind,
		Target:    audit.ResourceTarget(audit.TargetWorkflow, workflow.ID, workflow.Name),
		ProjectID: project.ID,
		Metadata:  audit.WorkflowApprovalMetadata{RunID: run.ID, NodeID: nodeID},
	})
	helpers.WriteJSON(w, http.StatusOK, approval)
}
