package profeatures

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/semaphoreui/semaphore/db"
	coresql "github.com/semaphoreui/semaphore/db/sql"
	"github.com/semaphoreui/semaphore/pkg/common_errors"
	"github.com/semaphoreui/semaphore/pkg/task_logger"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	proserver "github.com/semaphoreui/semaphore/pro/services/server"
)

type fakeWorkflowEnqueuer struct {
	core *coresql.SqlDb

	mu       sync.Mutex
	launched []db.Task
	failed   []db.Task
	logs     map[int][]string
	stopped  []int
	triggers []string
	addErr   error
}

func newFakeWorkflowEnqueuer(core *coresql.SqlDb) *fakeWorkflowEnqueuer {
	return &fakeWorkflowEnqueuer{core: core, logs: map[int][]string{}}
}

func (f *fakeWorkflowEnqueuer) create(task db.Task, status task_logger.TaskStatus, userID *int, username string, projectID int) (db.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.addErr != nil {
		return db.Task{}, f.addErr
	}
	now := time.Now().UTC()
	task.Created = now
	task.Status = status
	task.UserID = userID
	if projectID != 0 {
		task.ProjectID = projectID
	}
	if status == task_logger.TaskFailStatus {
		task.Start = &now
		task.End = &now
	}
	created, err := f.core.CreateTask(task, 0)
	if err != nil {
		return db.Task{}, err
	}
	if status == task_logger.TaskFailStatus {
		f.failed = append(f.failed, created)
	} else {
		f.launched = append(f.launched, created)
	}
	return created, nil
}

func (f *fakeWorkflowEnqueuer) AddTask(task db.Task, userID *int, username string, projectID int, needAlias bool) (db.Task, error) {
	return f.create(task, task_logger.TaskWaitingStatus, userID, username, projectID)
}

func (f *fakeWorkflowEnqueuer) AddTaskFrom(ctx context.Context, trigger string, task db.Task, userID *int, username string, projectID int, needAlias bool) (db.Task, error) {
	f.mu.Lock()
	f.triggers = append(f.triggers, trigger)
	f.mu.Unlock()
	return f.create(task, task_logger.TaskWaitingStatus, userID, username, projectID)
}

func (f *fakeWorkflowEnqueuer) AddFailedTask(task db.Task, userID *int, username string, lines []string) (db.Task, error) {
	created, err := f.create(task, task_logger.TaskFailStatus, userID, username, task.ProjectID)
	if err != nil {
		return created, err
	}
	f.mu.Lock()
	f.logs[created.ID] = append(f.logs[created.ID], lines...)
	f.mu.Unlock()
	return created, nil
}

func (f *fakeWorkflowEnqueuer) LogTask(task db.Task, lines []string) {
	f.mu.Lock()
	f.logs[task.ID] = append(f.logs[task.ID], lines...)
	f.mu.Unlock()
}

func (f *fakeWorkflowEnqueuer) StopTasksByWorkflowRun(projectID int, runID int, forceStop bool) {
	f.mu.Lock()
	f.stopped = append(f.stopped, runID)
	f.mu.Unlock()
}

func (f *fakeWorkflowEnqueuer) launchedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.launched)
}

func (f *fakeWorkflowEnqueuer) launchedTasks() []db.Task {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]db.Task{}, f.launched...)
}

func (f *fakeWorkflowEnqueuer) failedTasks() []db.Task {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]db.Task{}, f.failed...)
}

func (f *fakeWorkflowEnqueuer) taskLogs(taskID int) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string{}, f.logs[taskID]...)
}

func (f *fakeWorkflowEnqueuer) wasStopped(runID int) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, id := range f.stopped {
		if id == runID {
			return true
		}
	}
	return false
}

type workflowEngineFixture struct {
	workflowStoreFixture
	enqueuer *fakeWorkflowEnqueuer
	svc      pro_interfaces.WorkflowService
}

func newWorkflowEngineFixture(t *testing.T) workflowEngineFixture {
	t.Helper()
	f := newWorkflowStoreFixture(t)
	// 引擎默认模板的 survey 变量都可选，避免无关测试因必填变量而失败。
	key, err := f.core.CreateAccessKey(db.AccessKey{ProjectID: &f.project.ID, Type: db.AccessKeyNone, Name: "engine-key"})
	mustNoError(t, err)
	repo, err := f.core.CreateRepository(db.Repository{
		ProjectID: f.project.ID, Name: "engine-repo", GitURL: "https://example.com/repo.git", GitBranch: "main", SSHKeyID: key.ID,
	})
	mustNoError(t, err)
	tpl, err := f.core.CreateTemplate(db.Template{
		ProjectID: f.project.ID, RepositoryID: repo.ID, Name: "engine-deploy", Playbook: "site.yml", App: db.AppBash,
		SurveyVars: []db.SurveyVar{
			{Name: "image_tag", Title: "Image tag"},
			{Name: "replicas", Title: "Replicas", Type: db.SurveyVarInt, DefaultValue: &db.SurveyVarDefaultValue{Values: []string{"3"}}},
		},
	})
	mustNoError(t, err)
	f.template = tpl
	enq := newFakeWorkflowEnqueuer(f.core)
	svc := proserver.NewWorkflowService(f.store, f.core, enq, nil)
	return workflowEngineFixture{workflowStoreFixture: f, enqueuer: enq, svc: svc}
}

func (f workflowEngineFixture) templateVars(t *testing.T, vars ...db.SurveyVar) db.Template {
	t.Helper()
	key, err := f.core.CreateAccessKey(db.AccessKey{ProjectID: &f.project.ID, Type: db.AccessKeyNone, Name: "key-" + time.Now().Format("150405.000000")})
	mustNoError(t, err)
	repo, err := f.core.CreateRepository(db.Repository{
		ProjectID: f.project.ID, Name: "repo-" + time.Now().Format("150405.000000"),
		GitURL: "https://example.com/repo.git", GitBranch: "main", SSHKeyID: key.ID,
	})
	mustNoError(t, err)
	tpl, err := f.core.CreateTemplate(db.Template{
		ProjectID: f.project.ID, RepositoryID: repo.ID, Name: "tpl-" + time.Now().Format("150405.000000"),
		Playbook: "site.yml", App: db.AppBash, SurveyVars: vars,
	})
	mustNoError(t, err)
	return tpl
}

func (f workflowEngineFixture) saveWorkflow(t *testing.T, wf db.WorkflowTemplate) db.WorkflowTemplate {
	t.Helper()
	saved, err := f.store.CreateWorkflowTemplate(wf)
	mustNoError(t, err)
	return saved
}

func completeWorkflowTask(t *testing.T, core *coresql.SqlDb, taskID int, status task_logger.TaskStatus) db.Task {
	t.Helper()
	task, err := core.GetTaskByID(taskID)
	mustNoError(t, err)
	now := time.Now().UTC()
	task.Status = status
	task.Start = &now
	task.End = &now
	mustNoError(t, core.UpdateTask(task))
	return task
}

func taskEnvironmentMap(t *testing.T, task db.Task) map[string]any {
	t.Helper()
	if task.Environment == "" {
		return map[string]any{}
	}
	var env map[string]any
	if err := json.Unmarshal([]byte(task.Environment), &env); err != nil {
		t.Fatalf("task environment is not JSON: %v (%q)", err, task.Environment)
	}
	return env
}

func setTaskArtifacts(t *testing.T, core *coresql.SqlDb, taskID int, artifacts string) {
	t.Helper()
	_, err := core.Sql().Exec("update task set artifacts=? where id=?", artifacts, taskID)
	mustNoError(t, err)
}

func TestWorkflowEngine_SequentialOutputsAndSurveyDefaults(t *testing.T) {
	f := newWorkflowEngineFixture(t)
	starter := mkUser(t, f.core, "starter", false)

	wf := f.saveWorkflow(t, db.WorkflowTemplate{
		ProjectID: f.project.ID,
		Name:      "sequential",
		SurveyVars: []db.SurveyVar{
			{Name: "tag", Title: "Tag", DefaultValue: &db.SurveyVarDefaultValue{Values: []string{"v1"}}},
			{Name: "replicas", Title: "Replicas", Type: db.SurveyVarInt, DefaultValue: &db.SurveyVarDefaultValue{Values: []string{"2"}}},
		},
		Nodes: []db.WorkflowNode{
			{
				ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind,
				SurveyInputs: []db.WorkflowNodeSurveyInput{{Var: "image_tag", WorkflowVar: "tag"}},
			},
			{ID: 2, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind},
		},
		Edges: []db.WorkflowEdge{{SourceNodeID: 1, DestinationNodeID: 2, Condition: db.WorkflowEdgeOnSuccess}},
	})

	run, err := f.svc.StartWorkflow(context.Background(), wf, db.WorkflowRunParams{
		Environment: db.MapStringAnyField{"tag": "v9", "ignored": "x"},
	}, &starter)
	mustNoError(t, err)
	if run.Status != db.WorkflowRunRunning {
		t.Fatalf("run should be running, got %s", run.Status)
	}
	if run.Environment["tag"] != "v9" || run.Environment["replicas"] != "2" {
		t.Fatalf("run environment unexpected: %+v", run.Environment)
	}
	if _, ok := run.Environment["ignored"]; ok {
		t.Fatalf("undeclared survey key must be dropped: %+v", run.Environment)
	}
	if len(f.enqueuer.launchedTasks()) != 1 {
		t.Fatalf("root task should be launched, got %d", len(f.enqueuer.launchedTasks()))
	}
	rootTask := f.enqueuer.launchedTasks()[0]
	if rootTask.UserID == nil || *rootTask.UserID != starter.ID {
		t.Fatalf("root task user not set: %+v", rootTask.UserID)
	}
	if rootTask.WorkflowRunID == nil || *rootTask.WorkflowRunID != run.ID || rootTask.WorkflowNodeID == nil {
		t.Fatalf("root task workflow fields missing: %+v", rootTask)
	}
	rootEnv := taskEnvironmentMap(t, rootTask)
	if rootEnv["image_tag"] != "v9" {
		t.Fatalf("root task should get workflow var binding: %+v", rootEnv)
	}
	if rootEnv["replicas"] != "3" {
		t.Fatalf("root task should get template default replicas 3: %+v", rootEnv)
	}
	if len(f.enqueuer.taskLogs(rootTask.ID)) == 0 {
		t.Fatal("input resolution should log where values came from")
	}
	runAfterStart, err := f.store.GetWorkflowRunByID(f.project.ID, run.ID)
	mustNoError(t, err)
	if runAfterStart.RootTaskID == nil || *runAfterStart.RootTaskID != rootTask.ID {
		t.Fatalf("root task id not recorded: %+v", runAfterStart.RootTaskID)
	}

	// root outputs image_tag; downstream by_name should pick it up and override default.
	setTaskArtifacts(t, f.core, rootTask.ID, `{"values":{"image_tag":"v2"}}`)
	rootTask = completeWorkflowTask(t, f.core, rootTask.ID, task_logger.TaskSuccessStatus)
	mustNoError(t, f.svc.HandleWorkflowTaskCompletion(rootTask))

	launched := f.enqueuer.launchedTasks()
	if len(launched) != 2 {
		t.Fatalf("downstream task should be launched, got %d", len(launched))
	}
	nextTask := launched[1]
	if nextTask.UserID == nil || *nextTask.UserID != starter.ID {
		t.Fatalf("downstream task should keep run user: %+v", nextTask.UserID)
	}
	nextEnv := taskEnvironmentMap(t, nextTask)
	if nextEnv["image_tag"] != "v2" {
		t.Fatalf("downstream should receive by_name output: %+v", nextEnv)
	}
	if nextEnv["replicas"] != "3" {
		t.Fatalf("downstream should keep default replicas: %+v", nextEnv)
	}

	nextTask = completeWorkflowTask(t, f.core, nextTask.ID, task_logger.TaskSuccessStatus)
	mustNoError(t, f.svc.HandleWorkflowTaskCompletion(nextTask))
	finished, err := f.store.GetWorkflowRunByID(f.project.ID, run.ID)
	mustNoError(t, err)
	if finished.Status != db.WorkflowRunSuccess || finished.End == nil {
		t.Fatalf("run should be success: %+v", finished)
	}

	// version minting with StartVersion
	savedVersioned := f.saveWorkflow(t, db.WorkflowTemplate{
		ProjectID: f.project.ID, Name: "versioned", StartVersion: new("1.2.0"),
		Nodes: []db.WorkflowNode{{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind}},
	})
	runV1, err := f.svc.StartWorkflow(context.Background(), savedVersioned, db.WorkflowRunParams{}, &starter)
	mustNoError(t, err)
	if runV1.Version == nil || *runV1.Version != "1.2.0" {
		t.Fatalf("first version should be 1.2.0, got %+v", runV1.Version)
	}
	var rootV1 db.Task
	for _, task := range f.enqueuer.launchedTasks() {
		if task.WorkflowRunID != nil && *task.WorkflowRunID == runV1.ID {
			rootV1 = task
		}
	}
	rootV1 = completeWorkflowTask(t, f.core, rootV1.ID, task_logger.TaskSuccessStatus)
	mustNoError(t, f.svc.HandleWorkflowTaskCompletion(rootV1))
	runV2, err := f.svc.StartWorkflow(context.Background(), savedVersioned, db.WorkflowRunParams{}, &starter)
	mustNoError(t, err)
	if runV2.Version == nil || *runV2.Version != "1.2.1" {
		t.Fatalf("second version should be 1.2.1, got %+v", runV2.Version)
	}
}

func TestWorkflowEngine_SurveyValidation(t *testing.T) {
	f := newWorkflowEngineFixture(t)
	starter := mkUser(t, f.core, "starter", false)
	wf := f.saveWorkflow(t, db.WorkflowTemplate{
		ProjectID: f.project.ID,
		Name:      "survey",
		SurveyVars: []db.SurveyVar{
			{Name: "tag", Title: "Tag", Required: true},
			{Name: "replicas", Title: "Replicas", Type: db.SurveyVarInt},
			{Name: "env", Title: "Env", Type: db.SurveyVarEnum, Values: []db.SurveyVarEnumValue{{Name: "Dev", Value: "dev"}, {Name: "Prod", Value: "prod"}}},
			{Name: "tags", Title: "Tags", Type: db.SurveyVarSelect, Values: []db.SurveyVarEnumValue{{Name: "A", Value: "a"}, {Name: "B", Value: "b"}}},
		},
		Nodes: []db.WorkflowNode{{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind}},
	})

	_, err := f.svc.StartWorkflow(context.Background(), wf, db.WorkflowRunParams{}, &starter)
	if err == nil {
		t.Fatal("required survey variable without value must fail")
	}
	var validation *common_errors.ValidationError
	if !errors.As(err, &validation) {
		t.Fatalf("expected validation error, got %T %v", err, err)
	}
	_, err = f.svc.StartWorkflow(context.Background(), wf, db.WorkflowRunParams{
		Environment: db.MapStringAnyField{"tag": "v1", "replicas": "abc"},
	}, &starter)
	if err == nil {
		t.Fatal("non-integer value for int variable must fail")
	}
	_, err = f.svc.StartWorkflow(context.Background(), wf, db.WorkflowRunParams{
		Environment: db.MapStringAnyField{"tag": "v1", "env": "qa"},
	}, &starter)
	if err == nil {
		t.Fatal("enum value outside list must fail")
	}
	_, err = f.svc.StartWorkflow(context.Background(), wf, db.WorkflowRunParams{
		Environment: db.MapStringAnyField{"tag": "v1", "tags": []any{"a", "z"}},
	}, &starter)
	if err == nil {
		t.Fatal("select value outside list must fail")
	}

	run, err := f.svc.StartWorkflow(context.Background(), wf, db.WorkflowRunParams{
		Environment: db.MapStringAnyField{"tag": "v1", "replicas": float64(4), "env": "prod", "tags": []any{"a", "b"}},
	}, &starter)
	mustNoError(t, err)
	if run.Environment["replicas"] != "4" {
		t.Fatalf("int normalized to decimal string: %+v", run.Environment)
	}
	tags, ok := run.Environment["tags"].([]any)
	if !ok || len(tags) != 2 || tags[0] != "a" || tags[1] != "b" {
		t.Fatalf("select normalized to string array: %+v", run.Environment["tags"])
	}
}

func TestWorkflowEngine_SuccessFailureBranchesAndFailedInputs(t *testing.T) {
	f := newWorkflowEngineFixture(t)
	starter := mkUser(t, f.core, "starter", false)
	wf := f.saveWorkflow(t, db.WorkflowTemplate{
		ProjectID: f.project.ID,
		Name:      "branches",
		Nodes: []db.WorkflowNode{
			{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind},
			{ID: 2, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind},
			{ID: 3, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind},
			{ID: 4, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind},
		},
		Edges: []db.WorkflowEdge{
			{SourceNodeID: 1, DestinationNodeID: 2, Condition: db.WorkflowEdgeOnSuccess},
			{SourceNodeID: 1, DestinationNodeID: 3, Condition: db.WorkflowEdgeOnFailure},
			{SourceNodeID: 3, DestinationNodeID: 4, Condition: db.WorkflowEdgeAlways},
		},
	})
	run, err := f.svc.StartWorkflow(context.Background(), wf, db.WorkflowRunParams{}, &starter)
	mustNoError(t, err)
	rootTask := f.enqueuer.launchedTasks()[0]
	// root fails: on_success branch must not launch, on_failure branch must.
	rootTask = completeWorkflowTask(t, f.core, rootTask.ID, task_logger.TaskFailStatus)
	mustNoError(t, f.svc.HandleWorkflowTaskCompletion(rootTask))
	launched := f.enqueuer.launchedTasks()
	if len(launched) != 2 {
		t.Fatalf("failure branch should launch one task, got %d tasks", len(launched))
	}
	failureTask := launched[1]
	if failureTask.WorkflowNodeID == nil {
		t.Fatal("failure task node id missing")
	}
	// node 2 is the first task node id in DB (ids assigned in order); node 3 is second.
	// Check graph node ids to be explicit.
	graph, err := f.store.GetWorkflowRevisionGraph(f.project.ID, run.RevisionID)
	mustNoError(t, err)
	// map by creation order: nodes inserted in input order [1,2,3,4]
	node2ID, node3ID, node4ID := graph.Nodes[1].ID, graph.Nodes[2].ID, graph.Nodes[3].ID
	if *failureTask.WorkflowNodeID != node3ID {
		t.Fatalf("expected on_failure node %d launched, got %d", node3ID, *failureTask.WorkflowNodeID)
	}
	_ = node2ID
	failureTask = completeWorkflowTask(t, f.core, failureTask.ID, task_logger.TaskSuccessStatus)
	mustNoError(t, f.svc.HandleWorkflowTaskCompletion(failureTask))
	launched = f.enqueuer.launchedTasks()
	if len(launched) != 3 {
		t.Fatalf("always edge should launch node 4, got %d", len(launched))
	}
	alwaysTask := launched[2]
	if *alwaysTask.WorkflowNodeID != node4ID {
		t.Fatalf("expected always node %d launched, got %d", node4ID, *alwaysTask.WorkflowNodeID)
	}
	alwaysTask = completeWorkflowTask(t, f.core, alwaysTask.ID, task_logger.TaskSuccessStatus)
	mustNoError(t, f.svc.HandleWorkflowTaskCompletion(alwaysTask))
	finished, err := f.store.GetWorkflowRunByID(f.project.ID, run.ID)
	mustNoError(t, err)
	if finished.Status != db.WorkflowRunFailed {
		t.Fatalf("run with failed task must be failed even after on_failure branch, got %s", finished.Status)
	}

	// Missing required input creates a failed task with a log line naming variable + source.
	requiredTpl := f.templateVars(t, db.SurveyVar{Name: "image_tag", Title: "Image tag", Required: true})
	wf2 := f.saveWorkflow(t, db.WorkflowTemplate{
		ProjectID: f.project.ID,
		Name:      "missing-input",
		Nodes: []db.WorkflowNode{
			{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind},
			{ID: 2, TemplateID: requiredTpl.ID, Kind: db.WorkflowNodeTaskKind},
		},
		Edges: []db.WorkflowEdge{{SourceNodeID: 1, DestinationNodeID: 2, Condition: db.WorkflowEdgeOnSuccess}},
	})
	run2, err := f.svc.StartWorkflow(context.Background(), wf2, db.WorkflowRunParams{}, &starter)
	mustNoError(t, err)
	_ = run2
	// complete root without artifacts -> second node requires image_tag (no default) -> failed task
	root2 := f.enqueuer.launchedTasks()[len(f.enqueuer.launchedTasks())-1]
	root2 = completeWorkflowTask(t, f.core, root2.ID, task_logger.TaskSuccessStatus)
	mustNoError(t, f.svc.HandleWorkflowTaskCompletion(root2))
	failed := f.enqueuer.failedTasks()
	if len(failed) != 1 {
		t.Fatalf("expected one failed task for missing input, got %d", len(failed))
	}
	logs := f.enqueuer.taskLogs(failed[0].ID)
	found := false
	for _, line := range logs {
		if containsAll(line, "image_tag", "Required") {
			found = true
		}
	}
	if !found {
		t.Fatalf("failed task log should name missing variable: %v", logs)
	}
}

func containsAll(s string, parts ...string) bool {
	for _, p := range parts {
		found := false
		for i := 0; i+len(p) <= len(s); i++ {
			if s[i:i+len(p)] == p {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func TestWorkflowEngine_ExplicitMappingCoercionAndPassThrough(t *testing.T) {
	f := newWorkflowEngineFixture(t)
	starter := mkUser(t, f.core, "starter", false)
	tpl := f.templateVars(t,
		db.SurveyVar{Name: "image_tag", Title: "Image tag"},
		db.SurveyVar{Name: "count", Title: "Count", Type: db.SurveyVarInt},
		db.SurveyVar{Name: "flag", Title: "Flag", Type: db.SurveyVarEnum, Values: []db.SurveyVarEnumValue{{Name: "On", Value: "on"}}},
	)
	wf := f.saveWorkflow(t, db.WorkflowTemplate{
		ProjectID: f.project.ID,
		Name:      "explicit",
		Nodes: []db.WorkflowNode{
			{ID: 1, TemplateID: tpl.ID, Kind: db.WorkflowNodeTaskKind},
			{ID: 2, Kind: db.WorkflowNodeApprovalKind},
			{ID: 3, TemplateID: tpl.ID, Kind: db.WorkflowNodeTaskKind},
		},
		Edges: []db.WorkflowEdge{
			{SourceNodeID: 1, DestinationNodeID: 2, Condition: db.WorkflowEdgeOnSuccess},
			{
				SourceNodeID: 2, DestinationNodeID: 3, Condition: db.WorkflowEdgeOnSuccess,
				InputMode: db.WorkflowEdgeInputExplicit,
				InputMappings: []db.WorkflowInputMapping{
					{Var: "image_tag", Key: "tag-out"},
					{Var: "count", Key: "count-out"},
					{Var: "flag", Key: "flag-out"},
				},
			},
		},
	})
	run, err := f.svc.StartWorkflow(context.Background(), wf, db.WorkflowRunParams{}, &starter)
	mustNoError(t, err)
	root := f.enqueuer.launchedTasks()[0]
	setTaskArtifacts(t, f.core, root.ID, `{"values":{"tag-out":"v5","count-out":42,"flag-out":"on"}}`)
	root = completeWorkflowTask(t, f.core, root.ID, task_logger.TaskSuccessStatus)
	mustNoError(t, f.svc.HandleWorkflowTaskCompletion(root))

	// approval node pending, run status approval
	afterRoot, err := f.store.GetWorkflowRunByID(f.project.ID, run.ID)
	mustNoError(t, err)
	if afterRoot.Status != db.WorkflowRunApproval {
		t.Fatalf("run should wait in approval, got %s", afterRoot.Status)
	}
	graph, err := f.store.GetWorkflowRevisionGraph(f.project.ID, run.RevisionID)
	mustNoError(t, err)
	approvalNodeID := graph.Nodes[1].ID
	approval, err := f.store.GetWorkflowApproval(f.project.ID, run.ID, approvalNodeID)
	mustNoError(t, err)
	if approval.Status != db.WorkflowApprovalPending {
		t.Fatalf("approval should be pending: %+v", approval)
	}
	approver := mkUser(t, f.core, "approver", false)
	resolved, err := f.svc.ResolveWorkflowApproval(f.project.ID, wf.ID, run.ID, approvalNodeID, db.WorkflowApprovalApproved, &approver)
	mustNoError(t, err)
	if resolved.Status != db.WorkflowApprovalApproved || resolved.ResolvedByUserID == nil || *resolved.ResolvedByUserID != approver.ID {
		t.Fatalf("approval resolution not recorded: %+v", resolved)
	}
	launched := f.enqueuer.launchedTasks()
	if len(launched) != 2 {
		t.Fatalf("task after approval should launch, got %d", len(launched))
	}
	next := launched[1]
	env := taskEnvironmentMap(t, next)
	if env["image_tag"] != "v5" || env["count"] != "42" || env["flag"] != "on" {
		t.Fatalf("explicit mappings/coercion through approval failed: %+v", env)
	}
	// resolving again must fail
	_, err = f.svc.ResolveWorkflowApproval(f.project.ID, wf.ID, run.ID, approvalNodeID, db.WorkflowApprovalRejected, &approver)
	if err == nil {
		t.Fatal("resolving an already resolved approval must fail")
	}
	next = completeWorkflowTask(t, f.core, next.ID, task_logger.TaskSuccessStatus)
	mustNoError(t, f.svc.HandleWorkflowTaskCompletion(next))
	finished, err := f.store.GetWorkflowRunByID(f.project.ID, run.ID)
	mustNoError(t, err)
	if finished.Status != db.WorkflowRunSuccess {
		t.Fatalf("run should succeed, got %s", finished.Status)
	}
}

func TestWorkflowEngine_ApprovalTimeoutAndStop(t *testing.T) {
	f := newWorkflowEngineFixture(t)
	starter := mkUser(t, f.core, "starter", false)
	wf := f.saveWorkflow(t, db.WorkflowTemplate{
		ProjectID: f.project.ID,
		Name:      "timeout",
		Nodes: []db.WorkflowNode{
			{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind},
			{ID: 2, Kind: db.WorkflowNodeApprovalKind, ApprovalTimeout: new(1), ApprovalMessage: new("ok?")},
		},
		Edges: []db.WorkflowEdge{{SourceNodeID: 1, DestinationNodeID: 2, Condition: db.WorkflowEdgeOnSuccess}},
	})
	run, err := f.svc.StartWorkflow(context.Background(), wf, db.WorkflowRunParams{}, &starter)
	mustNoError(t, err)
	root := f.enqueuer.launchedTasks()[0]
	root = completeWorkflowTask(t, f.core, root.ID, task_logger.TaskSuccessStatus)
	mustNoError(t, f.svc.HandleWorkflowTaskCompletion(root))
	graph, err := f.store.GetWorkflowRevisionGraph(f.project.ID, run.RevisionID)
	mustNoError(t, err)
	approvalNodeID := graph.Nodes[1].ID
	_, err = f.core.Sql().Exec("update project__workflow_approval set created=? where workflow_run_id=? and workflow_node_id=?",
		time.Now().UTC().Add(-10*time.Second), run.ID, approvalNodeID)
	mustNoError(t, err)
	mustNoError(t, f.svc.ProgressWorkflowRun(f.project.ID, run.ID, &starter))
	ap, err := f.store.GetWorkflowApproval(f.project.ID, run.ID, approvalNodeID)
	mustNoError(t, err)
	if ap.Status != db.WorkflowApprovalRejected || ap.Resolved == nil {
		t.Fatalf("approval timeout should reject approval: %+v", ap)
	}
	finished, err := f.store.GetWorkflowRunByID(f.project.ID, run.ID)
	mustNoError(t, err)
	if finished.Status != db.WorkflowRunFailed {
		t.Fatalf("run with rejected approval should fail, got %s", finished.Status)
	}

	// Stop path: running task is stopped, fence sets stopped, second stop is idempotent.
	wf2 := f.saveWorkflow(t, db.WorkflowTemplate{
		ProjectID: f.project.ID, Name: "stop",
		Nodes: []db.WorkflowNode{{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind}},
	})
	run2, err := f.svc.StartWorkflow(context.Background(), wf2, db.WorkflowRunParams{}, &starter)
	mustNoError(t, err)
	stopped, err := f.svc.StopWorkflowRun(f.project.ID, run2.ID, &starter)
	mustNoError(t, err)
	if stopped.Status != db.WorkflowRunStopped || stopped.End == nil {
		t.Fatalf("run should be stopped: %+v", stopped)
	}
	if !f.enqueuer.wasStopped(run2.ID) {
		t.Fatal("StopTasksByWorkflowRun should be called")
	}
	stoppedAgain, err := f.svc.StopWorkflowRun(f.project.ID, run2.ID, &starter)
	mustNoError(t, err)
	if stoppedAgain.Status != db.WorkflowRunStopped {
		t.Fatalf("stop should be idempotent: %+v", stoppedAgain)
	}
	// progress after stop must not relaunch anything
	before := f.enqueuer.launchedCount()
	mustNoError(t, f.svc.ProgressWorkflowRun(f.project.ID, run2.ID, &starter))
	if f.enqueuer.launchedCount() != before {
		t.Fatal("stopped run must not launch tasks")
	}
}

func TestWorkflowEngine_DelayAndReconciler(t *testing.T) {
	f := newWorkflowEngineFixture(t)
	starter := mkUser(t, f.core, "starter", false)
	wf := f.saveWorkflow(t, db.WorkflowTemplate{
		ProjectID: f.project.ID,
		Name:      "delay",
		Nodes: []db.WorkflowNode{
			{ID: 1, Kind: db.WorkflowNodeDelayKind, DelaySeconds: new(60)},
			{ID: 2, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind},
		},
		Edges: []db.WorkflowEdge{{SourceNodeID: 1, DestinationNodeID: 2, Condition: db.WorkflowEdgeOnSuccess}},
	})
	run, err := f.svc.StartWorkflow(context.Background(), wf, db.WorkflowRunParams{}, &starter)
	mustNoError(t, err)
	if run.Status != db.WorkflowRunRunning {
		t.Fatalf("delay run should be running: %s", run.Status)
	}
	if len(f.enqueuer.launchedTasks()) != 0 {
		t.Fatal("task after delay must wait")
	}
	graph, err := f.store.GetWorkflowRevisionGraph(f.project.ID, run.RevisionID)
	mustNoError(t, err)
	delayNodeID := graph.Nodes[0].ID
	dl, err := f.store.GetWorkflowDelay(f.project.ID, run.ID, delayNodeID)
	mustNoError(t, err)
	if dl.Status != db.WorkflowDelayWaiting {
		t.Fatalf("delay should wait: %+v", dl)
	}
	// expire the delay by updating resume_at in DB, then progress.
	_, err = f.core.Sql().Exec("update project__workflow_delay set resume_at=? where id=?",
		time.Now().UTC().Add(-time.Second), dl.ID)
	mustNoError(t, err)
	mustNoError(t, f.svc.ProgressWorkflowRun(f.project.ID, run.ID, &starter))
	dl, err = f.store.GetWorkflowDelay(f.project.ID, run.ID, delayNodeID)
	mustNoError(t, err)
	if dl.Status != db.WorkflowDelaySuccess || dl.Resolved == nil {
		t.Fatalf("delay should be resolved: %+v", dl)
	}
	if len(f.enqueuer.launchedTasks()) != 1 {
		t.Fatalf("task after delay should launch, got %d", len(f.enqueuer.launchedTasks()))
	}

	// Reconciler recovers a run whose task completion event was lost.
	wf2 := f.saveWorkflow(t, db.WorkflowTemplate{
		ProjectID: f.project.ID, Name: "recover",
		Nodes: []db.WorkflowNode{
			{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind},
			{ID: 2, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind},
		},
		Edges: []db.WorkflowEdge{{SourceNodeID: 1, DestinationNodeID: 2, Condition: db.WorkflowEdgeOnSuccess}},
	})
	run2, err := f.svc.StartWorkflow(context.Background(), wf2, db.WorkflowRunParams{}, &starter)
	mustNoError(t, err)
	_ = run2
	root2 := f.enqueuer.launchedTasks()[len(f.enqueuer.launchedTasks())-1]
	completeWorkflowTask(t, f.core, root2.ID, task_logger.TaskSuccessStatus) // no HandleWorkflowTaskCompletion
	reconciler := proserver.NewWorkflowReconciler(f.store, f.svc)
	if reconciler == nil {
		t.Fatal("reconciler should not be nil")
	}
	reconciler.Start()
	defer reconciler.Stop()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		count := 0
		for _, task := range f.enqueuer.launchedTasks() {
			if task.WorkflowRunID != nil && *task.WorkflowRunID == run2.ID {
				count++
			}
		}
		if count >= 2 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	count := 0
	for _, task := range f.enqueuer.launchedTasks() {
		if task.WorkflowRunID != nil && *task.WorkflowRunID == run2.ID {
			count++
		}
	}
	if count != 2 {
		t.Fatalf("reconciler should launch the next node, got %d tasks", count)
	}
	if proserver.NewWorkflowReconciler(nil, nil) != nil {
		t.Fatal("reconciler with nil deps should be nil")
	}
}

func TestWorkflowEngine_ArtifactsEndpoint(t *testing.T) {
	f := newWorkflowEngineFixture(t)
	starter := mkUser(t, f.core, "starter", false)
	wf := f.saveWorkflow(t, db.WorkflowTemplate{
		ProjectID: f.project.ID, Name: "artifacts",
		Nodes: []db.WorkflowNode{
			{ID: 1, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind},
			{ID: 2, TemplateID: f.template.ID, Kind: db.WorkflowNodeTaskKind},
		},
		Edges: []db.WorkflowEdge{{SourceNodeID: 1, DestinationNodeID: 2, Condition: db.WorkflowEdgeOnSuccess}},
	})
	run, err := f.svc.StartWorkflow(context.Background(), wf, db.WorkflowRunParams{}, &starter)
	mustNoError(t, err)
	root := f.enqueuer.launchedTasks()[0]
	setTaskArtifacts(t, f.core, root.ID, `{"values":{"a":1,"b":"x"}}`)
	completeWorkflowTask(t, f.core, root.ID, task_logger.TaskSuccessStatus)
	// second task directly in DB
	second, err := f.core.CreateTask(db.Task{
		ProjectID: f.project.ID, TemplateID: f.template.ID, WorkflowRunID: &run.ID,
		Status: task_logger.TaskSuccessStatus, Created: time.Now(),
	}, 0)
	mustNoError(t, err)
	setTaskArtifacts(t, f.core, second.ID, `{"values":{"b":"y","c":true}}`)
	third, err := f.core.CreateTask(db.Task{
		ProjectID: f.project.ID, TemplateID: f.template.ID, WorkflowRunID: &run.ID,
		Status: task_logger.TaskFailStatus, Created: time.Now(),
	}, 0)
	mustNoError(t, err)
	setTaskArtifacts(t, f.core, third.ID, `{"values":{"d":"ignored"}}`)

	merged, err := f.svc.GetWorkflowRunArtifacts(f.project.ID, run.ID, nil)
	mustNoError(t, err)
	if merged["b"] != "y" {
		t.Fatalf("later task should override earlier: %+v", merged)
	}
	if _, ok := merged["d"]; ok {
		t.Fatal("failed task artifacts must be ignored")
	}
	if _, ok := merged["a"]; !ok {
		t.Fatalf("earlier task outputs missing: %+v", merged)
	}
	filtered, err := f.svc.GetWorkflowRunArtifacts(f.project.ID, run.ID, &second.ID)
	mustNoError(t, err)
	if filtered["b"] != "x" {
		t.Fatalf("current task should be excluded: %+v", filtered)
	}
	_, err = f.svc.GetWorkflowRunArtifacts(f.project.ID, 999999, nil)
	if !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("missing run should be not found, got %v", err)
	}
}

