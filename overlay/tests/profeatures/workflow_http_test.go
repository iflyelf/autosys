package profeatures

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/semaphoreui/semaphore/api/helpers"
	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pkg/task_logger"
	proprojects "github.com/semaphoreui/semaphore/pro/api/projects"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	"github.com/semaphoreui/semaphore/services/audit"
	"github.com/semaphoreui/semaphore/services/audit/audittest"
)

type workflowHTTPFixture struct {
	workflowEngineFixture
	ctrl pro_interfaces.WorkflowController
}

func newWorkflowHTTPFixture(t *testing.T) workflowHTTPFixture {
	t.Helper()
	f := newWorkflowEngineFixture(t)
	return workflowHTTPFixture{
		workflowEngineFixture: f,
		ctrl:                  proprojects.NewWorkflowController(f.svc, f.store),
	}
}

func (f workflowHTTPFixture) request(t *testing.T, method string, body string, user db.User, perms db.ProjectUserPermission, workflow *db.WorkflowTemplate, run *db.WorkflowRun, vars map[string]string) (*http.Request, *audittest.Recorder) {
	t.Helper()
	rec := &audittest.Recorder{}
	r := httptest.NewRequest(method, "/api/project/"+strconv.Itoa(f.project.ID)+"/workflows", strings.NewReader(body))
	r = helpers.SetContextValue(r, "store", db.Store(f.core))
	r = helpers.SetContextValue(r, "user", &user)
	r = helpers.SetContextValue(r, "project", f.project)
	r = helpers.SetContextValue(r, "permissions", perms)
	r = helpers.SetContextValue(r, "audit", rec)
	if workflow != nil {
		r = helpers.SetContextValue(r, "workflow", *workflow)
	}
	if run != nil {
		r = helpers.SetContextValue(r, "workflow_run", *run)
	}
	if vars != nil {
		r = mux.SetURLVars(r, vars)
	}
	r = r.WithContext(audit.WithActor(r.Context(), audit.UserActor(user.ID, user.Username, audit.AuthSession, "")))
	return r, rec
}

func (f workflowHTTPFixture) loadWorkflow(t *testing.T, id int) db.WorkflowTemplate {
	t.Helper()
	wf, err := f.store.GetWorkflowTemplate(f.project.ID, id)
	mustNoError(t, err)
	return wf
}

func decodeJSONBody(t *testing.T, w *httptest.ResponseRecorder, out any) {
	t.Helper()
	if err := json.Unmarshal(w.Body.Bytes(), out); err != nil {
		t.Fatalf("response is not JSON: %v (%s)", err, w.Body.String())
	}
}

func TestWorkflowHTTP_CRUDAndRevisions(t *testing.T) {
	f := newWorkflowHTTPFixture(t)
	admin := mkUser(t, f.core, "admin", true)
	perms := db.CanReadProject

	body, err := json.Marshal(db.WorkflowTemplate{
		Name: "release-http",
		SurveyVars: []db.SurveyVar{
			{Name: "tag", Title: "Tag", DefaultValue: &db.SurveyVarDefaultValue{Values: []string{"v1"}}},
		},
		Nodes: []db.WorkflowNode{
			{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind, SurveyInputs: []db.WorkflowNodeSurveyInput{{Var: "image_tag", WorkflowVar: "tag"}}},
			{ID: 2, Kind: db.WorkflowNodeApprovalKind, ApprovalMessage: new("ok?")},
		},
		Edges: []db.WorkflowEdge{{SourceNodeID: 1, DestinationNodeID: 2, Condition: db.WorkflowEdgeOnSuccess}},
	})
	mustNoError(t, err)

	// invalid workflow is rejected before persistence
	badBody := `{"name":"bad","nodes":[]}`
	r, badRec := f.request(t, http.MethodPost, badBody, admin, perms, nil, nil, nil)
	w := httptest.NewRecorder()
	f.ctrl.AddWorkflow(w, r)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("invalid workflow should return 400, got %d: %s", w.Code, w.Body.String())
	}
	if len(badRec.All()) != 0 {
		t.Fatal("invalid workflow must not be audited as created")
	}

	// create
	r, rec := f.request(t, http.MethodPost, string(body), admin, perms, nil, nil, nil)
	w = httptest.NewRecorder()
	f.ctrl.AddWorkflow(w, r)
	if w.Code != http.StatusCreated {
		t.Fatalf("add workflow failed: %d %s", w.Code, w.Body.String())
	}
	var created db.WorkflowTemplate
	decodeJSONBody(t, w, &created)
	if created.ID == 0 || created.RevisionID == 0 || created.Revision != 1 || len(created.Nodes) != 2 || len(created.Edges) != 1 {
		t.Fatalf("unexpected created workflow: %+v", created)
	}
	if created.Permissions == nil || (*created.Permissions&db.CanRunWorkflows) == 0 {
		t.Fatalf("admin permissions should be filled: %+v", created.Permissions)
	}
	got, err := rec.Only(audit.ResourceWorkflowCreate)
	mustNoError(t, err)
	if got.Event.Target.Type != audit.TargetWorkflow || got.Event.ProjectID != f.project.ID {
		t.Fatalf("unexpected create audit event: %+v", got.Event)
	}

	// list
	r, _ = f.request(t, http.MethodGet, "", admin, perms, nil, nil, nil)
	w = httptest.NewRecorder()
	f.ctrl.GetWorkflows(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("get workflows failed: %d %s", w.Code, w.Body.String())
	}
	var list []db.WorkflowTemplate
	decodeJSONBody(t, w, &list)
	if len(list) != 1 || list[0].ID != created.ID || list[0].Permissions == nil {
		t.Fatalf("unexpected workflow list: %+v", list)
	}

	// get one
	wf := f.loadWorkflow(t, created.ID)
	r, _ = f.request(t, http.MethodGet, "", admin, perms, &wf, nil, map[string]string{"workflow_id": strconv.Itoa(wf.ID)})
	w = httptest.NewRecorder()
	f.ctrl.GetWorkflow(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("get workflow failed: %d %s", w.Code, w.Body.String())
	}
	var gotWF db.WorkflowTemplate
	decodeJSONBody(t, w, &gotWF)
	if gotWF.ID != created.ID || len(gotWF.Nodes) != 2 || gotWF.Permissions == nil {
		t.Fatalf("unexpected workflow detail: %+v", gotWF)
	}

	// start a run so revision 1 is pinned by a run
	r, _ = f.request(t, http.MethodPost, `{"environment":{"tag":"v9"}}`, admin, perms, &wf, nil, map[string]string{"workflow_id": strconv.Itoa(wf.ID)})
	w = httptest.NewRecorder()
	f.ctrl.RunWorkflow(w, r)
	if w.Code != http.StatusCreated {
		t.Fatalf("run workflow failed: %d %s", w.Code, w.Body.String())
	}
	var run db.WorkflowRun
	decodeJSONBody(t, w, &run)
	if run.Status != db.WorkflowRunRunning || run.RevisionID != created.RevisionID || run.Environment["tag"] != "v9" {
		t.Fatalf("unexpected run: %+v", run)
	}

	// update workflow -> revision 2, revision 1 survives because run pins it
	updatedBody, err := json.Marshal(db.WorkflowTemplate{
		Name:  "release-http-2",
		Nodes: []db.WorkflowNode{{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind}},
	})
	mustNoError(t, err)
	r, updateRec := f.request(t, http.MethodPut, string(updatedBody), admin, perms, &wf, nil, map[string]string{"workflow_id": strconv.Itoa(wf.ID)})
	w = httptest.NewRecorder()
	f.ctrl.UpdateWorkflow(w, r)
	if w.Code != http.StatusNoContent {
		t.Fatalf("update workflow failed: %d %s", w.Code, w.Body.String())
	}
	got, err = updateRec.Only(audit.ResourceWorkflowUpdate)
	mustNoError(t, err)
	if got.Event.Target.ID != strconv.Itoa(wf.ID) {
		t.Fatalf("unexpected update audit target: %+v", got.Event.Target)
	}

	current := f.loadWorkflow(t, created.ID)
	if current.Name != "release-http-2" || current.Revision != 2 || len(current.Nodes) != 1 {
		t.Fatalf("workflow was not updated to revision 2: %+v", current)
	}

	// revisions list
	r, _ = f.request(t, http.MethodGet, "", admin, perms, &current, nil, map[string]string{"workflow_id": strconv.Itoa(current.ID)})
	w = httptest.NewRecorder()
	f.ctrl.GetWorkflowRevisions(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("get revisions failed: %d %s", w.Code, w.Body.String())
	}
	var revisions []db.WorkflowRevision
	decodeJSONBody(t, w, &revisions)
	if len(revisions) != 2 || revisions[0].Number != 2 || !revisions[1].HasRuns {
		t.Fatalf("unexpected revisions: %+v", revisions)
	}

	// old revision graph
	r, _ = f.request(t, http.MethodGet, "", admin, perms, &current, nil, map[string]string{
		"workflow_id": strconv.Itoa(current.ID), "revision_id": strconv.Itoa(created.RevisionID),
	})
	w = httptest.NewRecorder()
	f.ctrl.GetWorkflowRevision(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("get revision failed: %d %s", w.Code, w.Body.String())
	}
	var oldGraph db.WorkflowTemplate
	decodeJSONBody(t, w, &oldGraph)
	if oldGraph.Revision != 1 || len(oldGraph.Nodes) != 2 || len(oldGraph.Edges) != 1 {
		t.Fatalf("unexpected old revision graph: %+v", oldGraph)
	}

	// revision from another workflow is hidden as not found
	otherWF := f.saveWorkflow(t, db.WorkflowTemplate{
		ProjectID: f.project.ID, Name: "other-http",
		Nodes: []db.WorkflowNode{{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind}},
	})
	r, _ = f.request(t, http.MethodGet, "", admin, perms, &current, nil, map[string]string{
		"workflow_id": strconv.Itoa(current.ID), "revision_id": strconv.Itoa(otherWF.RevisionID),
	})
	w = httptest.NewRecorder()
	f.ctrl.GetWorkflowRevision(w, r)
	if w.Code != http.StatusNotFound {
		t.Fatalf("foreign revision should be 404, got %d: %s", w.Code, w.Body.String())
	}

	// delete
	r, deleteRec := f.request(t, http.MethodDelete, "", admin, perms, &current, nil, map[string]string{"workflow_id": strconv.Itoa(current.ID)})
	w = httptest.NewRecorder()
	f.ctrl.RemoveWorkflow(w, r)
	if w.Code != http.StatusNoContent {
		t.Fatalf("delete workflow failed: %d %s", w.Code, w.Body.String())
	}
	got, err = deleteRec.Only(audit.ResourceWorkflowDelete)
	mustNoError(t, err)
	if got.Event.Target.Name != "release-http-2" {
		t.Fatalf("unexpected delete audit target: %+v", got.Event.Target)
	}
	if _, err = f.store.GetWorkflowTemplate(f.project.ID, current.ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("deleted workflow should be not found, got %v", err)
	}
}

func TestWorkflowHTTP_RunDetailsApprovalsArtifactsAndStop(t *testing.T) {
	f := newWorkflowHTTPFixture(t)
	user := mkUser(t, f.core, "runner", false)
	perms := db.WorkflowGrantPermissions

	wf := f.saveWorkflow(t, db.WorkflowTemplate{
		ProjectID: f.project.ID,
		Name:      "http-run",
		SurveyVars: []db.SurveyVar{
			{Name: "tag", Title: "Tag", DefaultValue: &db.SurveyVarDefaultValue{Values: []string{"v1"}}},
		},
		Nodes: []db.WorkflowNode{
			{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind, SurveyInputs: []db.WorkflowNodeSurveyInput{{Var: "image_tag", WorkflowVar: "tag"}}},
			{ID: 2, Kind: db.WorkflowNodeApprovalKind, ApprovalMessage: new("ship?")},
			{ID: 3, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind},
		},
		Edges: []db.WorkflowEdge{
			{SourceNodeID: 1, DestinationNodeID: 2, Condition: db.WorkflowEdgeOnSuccess},
			{SourceNodeID: 2, DestinationNodeID: 3, Condition: db.WorkflowEdgeOnSuccess},
		},
	})

	// start run via HTTP with empty body
	r, _ := f.request(t, http.MethodPost, "", user, perms, &wf, nil, map[string]string{"workflow_id": strconv.Itoa(wf.ID)})
	w := httptest.NewRecorder()
	f.ctrl.RunWorkflow(w, r)
	if w.Code != http.StatusCreated {
		t.Fatalf("run workflow failed: %d %s", w.Code, w.Body.String())
	}
	var run db.WorkflowRun
	decodeJSONBody(t, w, &run)
	rootTask := f.enqueuer.launchedTasks()[0]
	if rootTask.WorkflowRunID == nil || *rootTask.WorkflowRunID != run.ID {
		t.Fatalf("root task not bound to run: %+v", rootTask)
	}

	// complete root task with outputs -> approval pending
	setTaskArtifacts(t, f.core, rootTask.ID, `{"values":{"image_tag":"v2"}}`)
	rootTask = completeWorkflowTask(t, f.core, rootTask.ID, task_logger.TaskSuccessStatus)
	mustNoError(t, f.svc.HandleWorkflowTaskCompletion(rootTask))

	graph, err := f.store.GetWorkflowRevisionGraph(f.project.ID, run.RevisionID)
	mustNoError(t, err)
	approvalNodeID := graph.Nodes[1].ID
	approval, err := f.store.GetWorkflowApproval(f.project.ID, run.ID, approvalNodeID)
	mustNoError(t, err)

	// runs list
	r, _ = f.request(t, http.MethodGet, "", user, perms, &wf, nil, map[string]string{"workflow_id": strconv.Itoa(wf.ID)})
	w = httptest.NewRecorder()
	f.ctrl.GetWorkflowRuns(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("get runs failed: %d %s", w.Code, w.Body.String())
	}
	var runs []db.WorkflowRun
	decodeJSONBody(t, w, &runs)
	if len(runs) != 1 || runs[0].ID != run.ID {
		t.Fatalf("unexpected runs: %+v", runs)
	}

	// run details
	loadedRun, err := f.store.GetWorkflowRunByID(f.project.ID, run.ID)
	mustNoError(t, err)
	r, _ = f.request(t, http.MethodGet, "", user, perms, &wf, &loadedRun, map[string]string{
		"workflow_id": strconv.Itoa(wf.ID), "run_id": strconv.Itoa(run.ID),
	})
	w = httptest.NewRecorder()
	f.ctrl.GetWorkflowRun(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("get run details failed: %d %s", w.Code, w.Body.String())
	}
	var details struct {
		Run          db.WorkflowRun `json:"run"`
		WorkflowName string         `json:"workflow_name"`
		RevisionID   int            `json:"revision_id"`
		Revision     int            `json:"revision"`
		Nodes        []struct {
			Node     db.WorkflowNode      `json:"node"`
			Task     *db.Task             `json:"task"`
			Approval *db.WorkflowApproval `json:"approval"`
		} `json:"nodes"`
		Edges []db.WorkflowEdge `json:"edges"`
	}
	decodeJSONBody(t, w, &details)
	if details.Run.Status != db.WorkflowRunApproval || details.WorkflowName != "http-run" ||
		details.RevisionID != run.RevisionID || details.Revision != 1 || len(details.Nodes) != 3 || len(details.Edges) != 2 {
		t.Fatalf("unexpected run details: %+v", details)
	}
	if details.Nodes[0].Task == nil || details.Nodes[0].Task.Status != task_logger.TaskSuccessStatus {
		t.Fatalf("root node task missing in details: %+v", details.Nodes[0])
	}
	if details.Nodes[1].Approval == nil || details.Nodes[1].Approval.Status != db.WorkflowApprovalPending {
		t.Fatalf("approval missing in details: %+v", details.Nodes[1])
	}

	// approvals list
	r, _ = f.request(t, http.MethodGet, "", user, perms, &wf, &loadedRun, map[string]string{
		"workflow_id": strconv.Itoa(wf.ID), "run_id": strconv.Itoa(run.ID),
	})
	w = httptest.NewRecorder()
	f.ctrl.GetWorkflowApprovals(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("get approvals failed: %d %s", w.Code, w.Body.String())
	}
	var approvals []db.WorkflowApproval
	decodeJSONBody(t, w, &approvals)
	if len(approvals) != 1 || approvals[0].ID != approval.ID {
		t.Fatalf("unexpected approvals: %+v", approvals)
	}

	// merged artifacts
	r, _ = f.request(t, http.MethodGet, "", user, perms, &wf, &loadedRun, map[string]string{
		"workflow_id": strconv.Itoa(wf.ID), "run_id": strconv.Itoa(run.ID),
	})
	w = httptest.NewRecorder()
	f.ctrl.GetWorkflowRunArtifacts(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("get artifacts failed: %d %s", w.Code, w.Body.String())
	}
	var artifacts map[string]any
	decodeJSONBody(t, w, &artifacts)
	if artifacts["image_tag"] != "v2" {
		t.Fatalf("unexpected artifacts: %+v", artifacts)
	}

	// resolve approval -> launches downstream task
	r, resolveRec := f.request(t, http.MethodPost, `{"status":"approved"}`, user, perms, &wf, &loadedRun, map[string]string{
		"workflow_id": strconv.Itoa(wf.ID), "run_id": strconv.Itoa(run.ID), "node_id": strconv.Itoa(approvalNodeID),
	})
	w = httptest.NewRecorder()
	f.ctrl.ResolveWorkflowApproval(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("resolve approval failed: %d %s", w.Code, w.Body.String())
	}
	var resolved db.WorkflowApproval
	decodeJSONBody(t, w, &resolved)
	if resolved.Status != db.WorkflowApprovalApproved || resolved.ResolvedByUserID == nil || *resolved.ResolvedByUserID != user.ID {
		t.Fatalf("unexpected resolved approval: %+v", resolved)
	}
	got, err := resolveRec.Only(audit.WorkflowApprovalApprove)
	mustNoError(t, err)
	if got.Event.Metadata != (audit.WorkflowApprovalMetadata{RunID: run.ID, NodeID: approvalNodeID}) {
		t.Fatalf("unexpected approval audit metadata: %+v", got.Event.Metadata)
	}
	if len(f.enqueuer.launchedTasks()) != 2 {
		t.Fatalf("downstream task should be launched after approval, got %d", len(f.enqueuer.launchedTasks()))
	}
	nextTask := f.enqueuer.launchedTasks()[1]
	if env := taskEnvironmentMap(t, nextTask); env["image_tag"] != "v2" {
		t.Fatalf("downstream should inherit root output through approval: %+v", env)
	}
	// resolving again fails with 400
	r, _ = f.request(t, http.MethodPost, `{"status":"rejected"}`, user, perms, &wf, &loadedRun, map[string]string{
		"workflow_id": strconv.Itoa(wf.ID), "run_id": strconv.Itoa(run.ID), "node_id": strconv.Itoa(approvalNodeID),
	})
	w = httptest.NewRecorder()
	f.ctrl.ResolveWorkflowApproval(w, r)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("resolving twice should be 400, got %d: %s", w.Code, w.Body.String())
	}
	// invalid status fails
	r, _ = f.request(t, http.MethodPost, `{"status":"pending"}`, user, perms, &wf, &loadedRun, map[string]string{
		"workflow_id": strconv.Itoa(wf.ID), "run_id": strconv.Itoa(run.ID), "node_id": strconv.Itoa(approvalNodeID),
	})
	w = httptest.NewRecorder()
	f.ctrl.ResolveWorkflowApproval(w, r)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("invalid approval status should be 400, got %d: %s", w.Code, w.Body.String())
	}

	// complete downstream task -> run success
	nextTask = completeWorkflowTask(t, f.core, nextTask.ID, task_logger.TaskSuccessStatus)
	mustNoError(t, f.svc.HandleWorkflowTaskCompletion(nextTask))

	// second run: stop via HTTP
	r, _ = f.request(t, http.MethodPost, "", user, perms, &wf, nil, map[string]string{"workflow_id": strconv.Itoa(wf.ID)})
	w = httptest.NewRecorder()
	f.ctrl.RunWorkflow(w, r)
	if w.Code != http.StatusCreated {
		t.Fatalf("second run failed: %d %s", w.Code, w.Body.String())
	}
	var run2 db.WorkflowRun
	decodeJSONBody(t, w, &run2)
	r, _ = f.request(t, http.MethodPost, "", user, perms, &wf, &run2, map[string]string{
		"workflow_id": strconv.Itoa(wf.ID), "run_id": strconv.Itoa(run2.ID),
	})
	w = httptest.NewRecorder()
	f.ctrl.StopWorkflowRun(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("stop run failed: %d %s", w.Code, w.Body.String())
	}
	var stopped db.WorkflowRun
	decodeJSONBody(t, w, &stopped)
	if stopped.Status != db.WorkflowRunStopped || stopped.End == nil {
		t.Fatalf("unexpected stopped run: %+v", stopped)
	}
	if !f.enqueuer.wasStopped(run2.ID) {
		t.Fatal("enqueuer should be told to stop run tasks")
	}
}

func TestWorkflowHTTP_VisibilityPermissionsAndFeatureSwitch(t *testing.T) {
	f := newWorkflowHTTPFixture(t)
	wfA := f.saveWorkflow(t, db.WorkflowTemplate{
		ProjectID: f.project.ID, Name: "wf-a",
		Nodes: []db.WorkflowNode{{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind}},
	})
	wfB := f.saveWorkflow(t, db.WorkflowTemplate{
		ProjectID: f.project.ID, Name: "wf-b",
		Nodes: []db.WorkflowNode{{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind}},
	})

	member := mkUser(t, f.core, "member", false)
	role, err := f.core.CreateRole(db.Role{Slug: "member-role", Name: "member", ProjectID: &f.project.ID})
	mustNoError(t, err)
	mustNoError(t, f.core.CreateProjectUser(f.project.ID, member.ID, []int{role.ID}))
	_, err = f.core.CreateWorkflowRole(db.WorkflowRolePerm{
		ProjectID: f.project.ID, WorkflowID: wfA.ID, RoleID: role.ID, Permissions: db.CanReadProject | db.CanRunWorkflows,
	})
	mustNoError(t, err)

	r, _ := f.request(t, http.MethodGet, "", member, 0, nil, nil, nil)
	w := httptest.NewRecorder()
	f.ctrl.GetWorkflows(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("member list failed: %d %s", w.Code, w.Body.String())
	}
	var visible []db.WorkflowTemplate
	decodeJSONBody(t, w, &visible)
	if len(visible) != 1 || visible[0].ID != wfA.ID {
		t.Fatalf("member should see only granted workflow, got %+v", visible)
	}
	if visible[0].Permissions == nil || *visible[0].Permissions != (db.CanReadProject|db.CanRunWorkflows) {
		t.Fatalf("member permissions should include grant: %+v", visible[0].Permissions)
	}
	_ = wfB

	// disabled by deployment switch
	t.Setenv("AUTOSYS_FEATURES_DISABLED", "workflows")
	r, _ = f.request(t, http.MethodGet, "", member, 0, nil, nil, nil)
	w = httptest.NewRecorder()
	f.ctrl.GetWorkflows(w, r)
	if w.Code != http.StatusForbidden {
		t.Fatalf("disabled feature should return 403, got %d: %s", w.Code, w.Body.String())
	}
}

func TestWorkflowHTTP_ValidationAndEmptyBodies(t *testing.T) {
	f := newWorkflowHTTPFixture(t)
	user := mkUser(t, f.core, "user", false)
	wf := f.saveWorkflow(t, db.WorkflowTemplate{
		ProjectID: f.project.ID, Name: "empty-body",
		Nodes: []db.WorkflowNode{{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind}},
	})

	// malformed JSON body -> 400
	r, _ := f.request(t, http.MethodPost, `{"environment":`, user, db.WorkflowGrantPermissions, &wf, nil, map[string]string{"workflow_id": strconv.Itoa(wf.ID)})
	w := httptest.NewRecorder()
	f.ctrl.RunWorkflow(w, r)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("malformed run body should be 400, got %d", w.Code)
	}

	// missing workflow in AddWorkflow body -> 400 from validation (no store bypass)
	r, _ = f.request(t, http.MethodPost, `{"name":""}`, user, db.WorkflowGrantPermissions, nil, nil, nil)
	w = httptest.NewRecorder()
	f.ctrl.AddWorkflow(w, r)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("empty workflow name should be 400, got %d: %s", w.Code, w.Body.String())
	}

	// create workflow with default survey then run with invalid survey answer -> 400
	body, err := json.Marshal(db.WorkflowTemplate{
		ProjectID: f.project.ID, Name: "survey-http",
		SurveyVars: []db.SurveyVar{{Name: "tag", Title: "Tag", Required: true}},
		Nodes:      []db.WorkflowNode{{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind}},
	})
	mustNoError(t, err)
	r, _ = f.request(t, http.MethodPost, string(body), user, db.WorkflowGrantPermissions, nil, nil, nil)
	w = httptest.NewRecorder()
	f.ctrl.AddWorkflow(w, r)
	if w.Code != http.StatusCreated {
		t.Fatalf("create survey workflow failed: %d %s", w.Code, w.Body.String())
	}
	var created db.WorkflowTemplate
	decodeJSONBody(t, w, &created)
	r, _ = f.request(t, http.MethodPost, `{}`, user, db.WorkflowGrantPermissions, &created, nil, map[string]string{"workflow_id": strconv.Itoa(created.ID)})
	w = httptest.NewRecorder()
	f.ctrl.RunWorkflow(w, r)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("missing required survey answer should be 400, got %d: %s", w.Code, w.Body.String())
	}

	// task run with no body still works when survey has no required vars
	r, _ = f.request(t, http.MethodPost, "", user, db.WorkflowGrantPermissions, &wf, nil, map[string]string{"workflow_id": strconv.Itoa(wf.ID)})
	w = httptest.NewRecorder()
	f.ctrl.RunWorkflow(w, r)
	if w.Code != http.StatusCreated {
		t.Fatalf("empty body run should succeed, got %d: %s", w.Code, w.Body.String())
	}

}
