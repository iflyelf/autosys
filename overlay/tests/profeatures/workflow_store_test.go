package profeatures

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/semaphoreui/semaphore/db"
	coresql "github.com/semaphoreui/semaphore/db/sql"
	prodb "github.com/semaphoreui/semaphore/pro/db"
	prosql "github.com/semaphoreui/semaphore/pro/db/sql"
)

type workflowStoreFixture struct {
	core     *coresql.SqlDb
	store    *prosql.WorkflowStoreImpl
	project  db.Project
	other    db.Project
	repo     db.Repository
	template db.Template
}

func newWorkflowStoreFixture(t *testing.T) workflowStoreFixture {
	t.Helper()
	core := coresql.InitConfigCreateTestStore()
	project, err := core.CreateProject(db.Project{Name: "wf-project"})
	mustNoError(t, err)
	other, err := core.CreateProject(db.Project{Name: "other-project"})
	mustNoError(t, err)

	key, err := core.CreateAccessKey(db.AccessKey{ProjectID: &project.ID, Type: db.AccessKeyNone, Name: "none"})
	mustNoError(t, err)
	repo, err := core.CreateRepository(db.Repository{
		ProjectID: project.ID, Name: "repo", GitURL: "https://example.com/repo.git", GitBranch: "main", SSHKeyID: key.ID,
	})
	mustNoError(t, err)
	tpl, err := core.CreateTemplate(db.Template{
		ProjectID: project.ID, RepositoryID: repo.ID, Name: "deploy", Playbook: "site.yml", App: db.AppBash,
		SurveyVars: []db.SurveyVar{
			{Name: "image_tag", Title: "Image tag", Required: true},
			{Name: "replicas", Title: "Replicas", Type: db.SurveyVarInt, DefaultValue: &db.SurveyVarDefaultValue{Values: []string{"3"}}},
		},
	})
	mustNoError(t, err)

	return workflowStoreFixture{
		core: core, store: prosql.NewWorkflowStore(core), project: project, other: other, repo: repo, template: tpl,
	}
}

func sampleWorkflow(projectID int, templateID int) db.WorkflowTemplate {
	msg := "approve deploy"
	return db.WorkflowTemplate{
		ProjectID:    projectID,
		Name:         "release",
		Description:  new("Release workflow"),
		StartVersion: new("1.0.0"),
		SurveyVars: []db.SurveyVar{
			{Name: "tag", Title: "Tag"},
			{Name: "replicas", Title: "Replicas", Type: db.SurveyVarInt},
		},
		Nodes: []db.WorkflowNode{
			{
				ID:         1,
				TemplateID: templateID,
				Kind:       db.WorkflowNodeTaskKind,
				TaskParams: &db.TaskParams{
					Environment: `{"image_tag":"1.0"}`,
					Message:     "deploy",
					Params:      db.MapStringAnyField{"limit": []string{"web"}},
				},
				SurveyInputs: []db.WorkflowNodeSurveyInput{{Var: "image_tag", WorkflowVar: "tag"}},
				PositionX:    10,
				PositionY:    20,
			},
			{
				ID:              2,
				Kind:            db.WorkflowNodeApprovalKind,
				ApprovalTimeout: new(120),
				ApprovalMessage: &msg,
				PositionX:       200,
				PositionY:       20,
			},
			{
				ID:           3,
				Kind:         db.WorkflowNodeTaskKind,
				TemplateID:   templateID,
				DelaySeconds: nil,
				PositionX:    400,
				PositionY:    20,
			},
			{
				ID:           4,
				Kind:         db.WorkflowNodeDelayKind,
				DelaySeconds: new(30),
				PositionX:    300,
				PositionY:    120,
			},
			{
				ID:        5,
				Kind:      db.WorkflowNodeNoteKind,
				Note:      new("annotation"),
				PositionX: 50,
				PositionY: 150,
			},
		},
		Edges: []db.WorkflowEdge{
			{
				SourceNodeID:      1,
				DestinationNodeID: 2,
				Condition:         db.WorkflowEdgeOnSuccess,
			},
			{
				SourceNodeID:      2,
				DestinationNodeID: 3,
				Condition:         db.WorkflowEdgeOnSuccess,
				InputMode:         db.WorkflowEdgeInputExplicit,
				InputMappings: []db.WorkflowInputMapping{
					{Var: "image_tag", Key: "image_tag"},
				},
			},
			{
				SourceNodeID:      3,
				DestinationNodeID: 4,
				Condition:         db.WorkflowEdgeOnSuccess,
			},
		},
	}
}

func TestWorkflowStore_TemplateGraphRevisions(t *testing.T) {
	f := newWorkflowStoreFixture(t)
	created, err := f.store.CreateWorkflowTemplate(sampleWorkflow(f.project.ID, f.template.ID))
	mustNoError(t, err)

	if created.ID == 0 || created.RevisionID == 0 || created.Revision != 1 {
		t.Fatalf("unexpected revision metadata: %+v", created)
	}
	if len(created.Nodes) != 5 || len(created.Edges) != 3 {
		t.Fatalf("unexpected graph size: %d nodes, %d edges", len(created.Nodes), len(created.Edges))
	}
	if created.Nodes[0].Kind != db.WorkflowNodeTaskKind || created.Nodes[0].ConvergenceMode != db.WorkflowConvergenceAll {
		t.Fatalf("node defaults not persisted: %+v", created.Nodes[0])
	}
	if created.Nodes[0].TaskParams == nil || created.Nodes[0].TaskParams.Message != "deploy" {
		t.Fatalf("task params not loaded: %+v", created.Nodes[0].TaskParams)
	}
	if len(created.Nodes[0].SurveyInputs) != 1 || created.Nodes[0].SurveyInputs[0].WorkflowVar != "tag" {
		t.Fatalf("survey inputs not loaded: %+v", created.Nodes[0].SurveyInputs)
	}
	if created.Edges[0].InputMode != db.WorkflowEdgeInputByName {
		t.Fatalf("edge default input mode not persisted: %+v", created.Edges[0])
	}
	if created.Edges[1].InputMode != db.WorkflowEdgeInputExplicit || len(created.Edges[1].InputMappings) != 1 {
		t.Fatalf("explicit edge mappings not loaded: %+v", created.Edges[1])
	}
	// client node ids are remapped to fresh database ids, edges follow the remap.
	byClientID := map[int]int{1: created.Nodes[0].ID, 2: created.Nodes[1].ID}
	if created.Edges[0].SourceNodeID != byClientID[1] || created.Edges[0].DestinationNodeID != byClientID[2] {
		t.Fatalf("edge endpoints not remapped: %+v", created.Edges[0])
	}

	// survey vars and template metadata round trip
	if len(created.SurveyVars) != 2 || created.SurveyVars[0].Name != "tag" {
		t.Fatalf("survey vars not loaded: %+v", created.SurveyVars)
	}
	if created.StartVersion == nil || *created.StartVersion != "1.0.0" {
		t.Fatalf("start version not loaded: %+v", created.StartVersion)
	}

	// create a run pinning revision 1
	run, err := f.store.CreateWorkflowRun(db.WorkflowRun{
		ProjectID:          f.project.ID,
		WorkflowTemplateID: created.ID,
		RevisionID:         created.RevisionID,
		Status:             db.WorkflowRunRunning,
		Start:              new(time.Now().UTC()),
	})
	mustNoError(t, err)
	if run.ID == 0 {
		t.Fatal("run id not assigned")
	}

	// update creates revision 2 and keeps revision 1 because the run pins it.
	updated := sampleWorkflow(f.project.ID, f.template.ID)
	updated.ID = created.ID
	updated.Name = "release-2"
	updated.SurveyVars = nil
	updated.Nodes = []db.WorkflowNode{{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind}}
	updated.Edges = nil
	author := mkUser(t, f.core, "author", false)
	updated.RevisionAuthorID = &author.ID
	mustNoError(t, f.store.UpdateWorkflowTemplate(updated))

	current, err := f.store.GetWorkflowTemplate(f.project.ID, created.ID)
	mustNoError(t, err)
	if current.Name != "release-2" || current.Revision != 2 || len(current.Nodes) != 1 || len(current.Edges) != 0 {
		t.Fatalf("unexpected current revision: %+v", current)
	}
	if current.LastRun == nil || current.LastRun.ID != run.ID {
		t.Fatalf("last run not filled: %+v", current.LastRun)
	}
	if current.Nodes[0].ID == created.Nodes[0].ID {
		t.Fatal("new revision should have fresh node ids")
	}

	revs, err := f.store.GetWorkflowRevisions(f.project.ID, created.ID)
	mustNoError(t, err)
	if len(revs) != 2 {
		t.Fatalf("expected 2 surviving revisions, got %d", len(revs))
	}
	if revs[0].Number != 2 || revs[0].HasRuns {
		t.Fatalf("newest revision should be 2 without runs: %+v", revs[0])
	}
	if revs[1].Number != 1 || !revs[1].HasRuns {
		t.Fatalf("revision 1 should survive with has_runs: %+v", revs[1])
	}
	if revs[1].SurveyVars == nil || len(revs[1].SurveyVars) != 2 {
		t.Fatalf("revision 1 survey vars missing: %+v", revs[1].SurveyVars)
	}

	oldGraph, err := f.store.GetWorkflowRevisionGraph(f.project.ID, created.RevisionID)
	mustNoError(t, err)
	if oldGraph.Revision != 1 || len(oldGraph.Nodes) != 5 || len(oldGraph.Edges) != 3 {
		t.Fatalf("revision 1 graph changed: %+v", oldGraph)
	}

	// deleting the run allows revision 1 to be dropped on the next save.
	mustNoError(t, f.store.UpdateWorkflowRun(db.WorkflowRun{
		ID: run.ID, ProjectID: run.ProjectID, WorkflowTemplateID: run.WorkflowTemplateID,
		RevisionID: current.RevisionID, Status: db.WorkflowRunSuccess, Start: run.Start, End: new(time.Now().UTC()),
	}))
	// Run update doesn't delete old revision; it survives until next save.
	next := updated
	next.Name = "release-3"
	next.RevisionAuthorID = nil
	mustNoError(t, f.store.UpdateWorkflowTemplate(next))
	revs, err = f.store.GetWorkflowRevisions(f.project.ID, created.ID)
	mustNoError(t, err)
	if len(revs) != 2 {
		t.Fatalf("expected revisions 3 and 2 to survive, got %d: %+v", len(revs), revs)
	}
	if revs[0].Number != 3 || revs[1].Number != 2 {
		t.Fatalf("unexpected surviving revision numbers: %+v", revs)
	}
}

func TestWorkflowStore_VisibilityAndDelete(t *testing.T) {
	f := newWorkflowStoreFixture(t)
	a, err := f.store.CreateWorkflowTemplate(db.WorkflowTemplate{
		ProjectID: f.project.ID, Name: "a",
		Nodes: []db.WorkflowNode{{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind}},
	})
	mustNoError(t, err)
	_, err = f.store.CreateWorkflowTemplate(db.WorkflowTemplate{
		ProjectID: f.project.ID, Name: "b",
		Nodes: []db.WorkflowNode{{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind}},
	})
	mustNoError(t, err)

	reader := mkUser(t, f.core, "reader", false)
	guest := mkUser(t, f.core, "guest", false)
	role, err := f.core.CreateRole(db.Role{Slug: "wf-reader", Name: "wf-reader", ProjectID: &f.project.ID, Permissions: db.CanReadProject})
	mustNoError(t, err)
	mustNoError(t, f.core.CreateProjectUser(f.project.ID, reader.ID, []int{role.ID}))
	all, err := f.store.GetWorkflowTemplates(f.project.ID, &db.Viewer{UserID: reader.ID}, db.RetrieveQueryParams{})
	mustNoError(t, err)
	if len(all) != 2 {
		t.Fatalf("reader should see both workflows, got %d", len(all))
	}
	guestRole, err := f.core.CreateRole(db.Role{Slug: "grantee", Name: "grantee", ProjectID: &f.project.ID})
	mustNoError(t, err)
	mustNoError(t, f.core.CreateProjectUser(f.project.ID, guest.ID, []int{guestRole.ID}))
	_, err = f.core.CreateWorkflowRole(db.WorkflowRolePerm{
		ProjectID: f.project.ID, WorkflowID: a.ID, RoleID: guestRole.ID, Permissions: db.CanReadProject,
	})
	mustNoError(t, err)
	visible, err := f.store.GetWorkflowTemplates(f.project.ID, &db.Viewer{UserID: guest.ID}, db.RetrieveQueryParams{})
	mustNoError(t, err)
	if len(visible) != 1 || visible[0].ID != a.ID {
		t.Fatalf("grantee should see only granted workflow, got %+v", visible)
	}

	// delete removes template and its graph; task params are cleaned up.
	mustNoError(t, f.store.DeleteWorkflowTemplate(f.project.ID, a.ID))
	_, err = f.store.GetWorkflowTemplate(f.project.ID, a.ID)
	if !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("deleted workflow should be not found, got %v", err)
	}
	mustError(t, f.store.DeleteWorkflowTemplate(f.project.ID, a.ID), "deleting missing workflow")
}

func TestWorkflowStore_RunsApprovalsDelays(t *testing.T) {
	f := newWorkflowStoreFixture(t)
	wf, err := f.store.CreateWorkflowTemplate(sampleWorkflow(f.project.ID, f.template.ID))
	mustNoError(t, err)

	now := time.Now().UTC()
	run, err := f.store.CreateWorkflowRun(db.WorkflowRun{
		ProjectID: f.project.ID, WorkflowTemplateID: wf.ID, RevisionID: wf.RevisionID,
		Status: db.WorkflowRunRunning, Environment: db.MapStringAnyField{"tag": "v1"},
		Start: &now,
	})
	mustNoError(t, err)

	loaded, err := f.store.GetWorkflowRun(f.project.ID, wf.ID, run.ID)
	mustNoError(t, err)
	if loaded.Environment["tag"] != "v1" {
		t.Fatalf("run environment not round-tripped: %+v", loaded.Environment)
	}
	_, err = f.store.GetWorkflowRun(f.other.ID, wf.ID, run.ID)
	if !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("cross-project run should be not found, got %v", err)
	}

	rootTask, err := f.core.CreateTask(db.Task{
		ProjectID: f.project.ID, TemplateID: f.template.ID, WorkflowRunID: &run.ID, Created: time.Now(),
	}, 0)
	mustNoError(t, err)
	ok, err := f.store.SetWorkflowRunRootTask(f.project.ID, run.ID, rootTask.ID)
	mustNoError(t, err)
	if !ok {
		t.Fatal("first root task set should succeed")
	}
	secondTask, err := f.core.CreateTask(db.Task{
		ProjectID: f.project.ID, TemplateID: f.template.ID, WorkflowRunID: &run.ID, Created: time.Now(),
	}, 0)
	mustNoError(t, err)
	ok, err = f.store.SetWorkflowRunRootTask(f.project.ID, run.ID, secondTask.ID)
	mustNoError(t, err)
	if ok {
		t.Fatal("second root task set should be rejected")
	}

	// conditional status fence
	loaded.Status = db.WorkflowRunSuccess
	loaded.End = new(time.Now().UTC())
	ok, err = f.store.UpdateWorkflowRunStatusUnless(loaded, []db.WorkflowRunStatus{db.WorkflowRunStopped})
	mustNoError(t, err)
	if !ok {
		t.Fatal("status update should succeed when not excluded")
	}
	loaded.Status = db.WorkflowRunFailed
	ok, err = f.store.UpdateWorkflowRunStatusUnless(loaded, []db.WorkflowRunStatus{db.WorkflowRunSuccess})
	mustNoError(t, err)
	if ok {
		t.Fatal("status update must be skipped for excluded current status")
	}

	// active runs includes running/approval only
	active, err := f.store.GetActiveWorkflowRuns()
	mustNoError(t, err)
	for _, r := range active {
		if r.ID == run.ID {
			t.Fatal("finished run should not be active")
		}
	}
	run2, err := f.store.CreateWorkflowRun(db.WorkflowRun{
		ProjectID: f.project.ID, WorkflowTemplateID: wf.ID, RevisionID: wf.RevisionID,
		Status: db.WorkflowRunApproval, Start: &now,
	})
	mustNoError(t, err)
	active, err = f.store.GetActiveWorkflowRuns()
	mustNoError(t, err)
	found := false
	for _, r := range active {
		if r.ID == run2.ID {
			found = true
		}
	}
	if !found {
		t.Fatal("approval run should be active")
	}

	// approvals
	ap, err := f.store.CreateWorkflowApproval(db.WorkflowApproval{
		ProjectID: f.project.ID, WorkflowRunID: run2.ID, WorkflowNodeID: wf.Nodes[1].ID, Status: db.WorkflowApprovalPending,
	})
	mustNoError(t, err)
	gotAp, err := f.store.GetWorkflowApproval(f.project.ID, run2.ID, wf.Nodes[1].ID)
	mustNoError(t, err)
	if gotAp.ID != ap.ID || gotAp.Status != db.WorkflowApprovalPending {
		t.Fatalf("approval not loaded: %+v", gotAp)
	}
	resolver := mkUser(t, f.core, "resolver", false)
	gotAp.Status = db.WorkflowApprovalApproved
	gotAp.Resolved = new(time.Now().UTC())
	gotAp.ResolvedByUserID = &resolver.ID
	ok, err = f.store.ResolveWorkflowApprovalIfPending(gotAp)
	mustNoError(t, err)
	if !ok {
		t.Fatal("first approval resolve should succeed")
	}
	gotAp.Status = db.WorkflowApprovalRejected
	ok, err = f.store.ResolveWorkflowApprovalIfPending(gotAp)
	mustNoError(t, err)
	if ok {
		t.Fatal("second approval resolve must fail")
	}
	gotAp, err = f.store.GetWorkflowApproval(f.project.ID, run2.ID, wf.Nodes[1].ID)
	mustNoError(t, err)
	if gotAp.Status != db.WorkflowApprovalApproved || gotAp.ResolvedByUserID == nil || *gotAp.ResolvedByUserID != resolver.ID {
		t.Fatalf("resolved approval not persisted: %+v", gotAp)
	}

	// delays
	past := time.Now().UTC().Add(-time.Minute)
	future := time.Now().UTC().Add(time.Hour)
	d1, err := f.store.CreateWorkflowDelay(db.WorkflowDelay{
		ProjectID: f.project.ID, WorkflowRunID: run2.ID, WorkflowNodeID: wf.Nodes[3].ID, Status: db.WorkflowDelayWaiting, ResumeAt: past,
	})
	mustNoError(t, err)
	_, err = f.store.CreateWorkflowDelay(db.WorkflowDelay{
		ProjectID: f.project.ID, WorkflowRunID: run2.ID, WorkflowNodeID: wf.Nodes[2].ID, Status: db.WorkflowDelayWaiting, ResumeAt: future,
	})
	mustNoError(t, err)
	delays, err := f.store.GetWorkflowDelays(f.project.ID, run2.ID)
	mustNoError(t, err)
	if len(delays) != 2 {
		t.Fatalf("expected 2 delays, got %d", len(delays))
	}
	expired, err := f.store.GetExpiredWorkflowDelays()
	mustNoError(t, err)
	found = false
	for _, d := range expired {
		if d.ID == d1.ID {
			found = true
		}
	}
	if !found {
		t.Fatalf("past delay should be expired, got %+v", expired)
	}
	d1.Status = db.WorkflowDelaySuccess
	d1.Resolved = new(time.Now().UTC())
	ok, err = f.store.ResolveWorkflowDelayIfWaiting(d1)
	mustNoError(t, err)
	if !ok {
		t.Fatal("first delay resolve should succeed")
	}
	ok, err = f.store.ResolveWorkflowDelayIfWaiting(d1)
	mustNoError(t, err)
	if ok {
		t.Fatal("second delay resolve must fail")
	}
	// stopped delays are not expired
	otherDelay, err := f.store.GetWorkflowDelay(f.project.ID, run2.ID, wf.Nodes[2].ID)
	mustNoError(t, err)
	otherDelay.ResumeAt = past
	otherDelay.Status = db.WorkflowDelayStopped
	mustNoError(t, f.store.UpdateWorkflowDelay(otherDelay))
	expired, err = f.store.GetExpiredWorkflowDelays()
	mustNoError(t, err)
	for _, d := range expired {
		if d.ID == otherDelay.ID {
			t.Fatal("stopped delay must not be returned as expired")
		}
	}
}

func TestWorkflowStore_TasksAndValidationHelpers(t *testing.T) {
	f := newWorkflowStoreFixture(t)
	wf, err := f.store.CreateWorkflowTemplate(sampleWorkflow(f.project.ID, f.template.ID))
	mustNoError(t, err)
	run, err := f.store.CreateWorkflowRun(db.WorkflowRun{
		ProjectID: f.project.ID, WorkflowTemplateID: wf.ID, RevisionID: wf.RevisionID, Status: db.WorkflowRunRunning,
	})
	mustNoError(t, err)
	task, err := f.core.CreateTask(db.Task{
		ProjectID: f.project.ID, TemplateID: f.template.ID, WorkflowRunID: &run.ID,
		WorkflowNodeID: new(wf.Nodes[0].ID), Created: time.Now(),
	}, 0)
	mustNoError(t, err)
	tasks, err := f.store.GetWorkflowRunTasks(f.project.ID, run.ID, db.RetrieveQueryParams{})
	mustNoError(t, err)
	if len(tasks) != 1 || tasks[0].ID != task.ID {
		t.Fatalf("workflow run tasks not listed: %+v", tasks)
	}

	// validation: mirror of the editor rules
	valid := sampleWorkflow(f.project.ID, f.template.ID)
	if err := prodb.ValidateWorkflowTemplate(f.core, valid); err != nil {
		t.Fatalf("valid workflow rejected: %v", err)
	}
	bad := valid
	bad.Nodes = nil
	mustError(t, prodb.ValidateWorkflowTemplate(f.core, bad), "empty workflow")

	bad = valid
	bad.Nodes = []db.WorkflowNode{
		{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind},
		{ID: 2, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind},
	}
	bad.Edges = nil
	mustError(t, prodb.ValidateWorkflowTemplate(f.core, bad), "multiple roots")

	bad = valid
	bad.Edges = []db.WorkflowEdge{
		{SourceNodeID: 1, DestinationNodeID: 2, Condition: db.WorkflowEdgeOnSuccess},
		{SourceNodeID: 2, DestinationNodeID: 1, Condition: db.WorkflowEdgeOnSuccess},
	}
	mustError(t, prodb.ValidateWorkflowTemplate(f.core, bad), "cycle")

	bad = valid
	bad.Edges = []db.WorkflowEdge{
		{SourceNodeID: 1, DestinationNodeID: 2, Condition: db.WorkflowEdgeOnSuccess},
		{SourceNodeID: 2, DestinationNodeID: 3, Condition: db.WorkflowEdgeOnSuccess, InputMappings: []db.WorkflowInputMapping{{Var: "image_tag", Key: "image_tag"}}},
	}
	mustError(t, prodb.ValidateWorkflowTemplate(f.core, bad), "mappings on by_name edge")

	bad = valid
	bad.Edges = []db.WorkflowEdge{
		{SourceNodeID: 1, DestinationNodeID: 2, Condition: db.WorkflowEdgeOnSuccess, InputMode: db.WorkflowEdgeInputExplicit},
	}
	mustError(t, prodb.ValidateWorkflowTemplate(f.core, bad), "explicit mappings into approval node")

	bad = valid
	bad.Nodes = append([]db.WorkflowNode{}, valid.Nodes...)
	bad.Nodes[0].SurveyInputs = []db.WorkflowNodeSurveyInput{{Var: "image_tag", WorkflowVar: "missing"}}
	mustError(t, prodb.ValidateWorkflowTemplate(f.core, bad), "unknown workflow survey var")

	root, err := prodb.WorkflowRootNode(valid)
	mustNoError(t, err)
	if root.ID != 1 {
		t.Fatalf("root node should be 1, got %d", root.ID)
	}

	if !prodb.WorkflowConditionMatches("success", db.WorkflowEdgeOnSuccess) {
		t.Fatal("success should match on_success")
	}
	if prodb.WorkflowConditionMatches("error", db.WorkflowEdgeOnSuccess) {
		t.Fatal("error must not match on_success")
	}
	if !prodb.WorkflowConditionMatches("stopped", db.WorkflowEdgeAlways) {
		t.Fatal("stopped should match always")
	}
	if prodb.WorkflowConditionMatches("running", db.WorkflowEdgeAlways) {
		t.Fatal("running must not match")
	}

	// JSON shape: survey_vars always an array on loaded workflow, nil inputs omitted.
	raw, err := json.Marshal(wf)
	mustNoError(t, err)
	var doc map[string]any
	mustNoError(t, json.Unmarshal(raw, &doc))
	if _, ok := doc["survey_vars"]; !ok {
		t.Fatalf("survey_vars should be present: %s", raw)
	}
}
