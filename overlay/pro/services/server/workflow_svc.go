package server

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pkg/common_errors"
	"github.com/semaphoreui/semaphore/pkg/task_logger"
	prodb "github.com/semaphoreui/semaphore/pro/db"
	"github.com/semaphoreui/semaphore/pro_interfaces"
)

const workflowTaskTrigger = "workflow"

var terminalWorkflowRunStatuses = []db.WorkflowRunStatus{
	db.WorkflowRunSuccess,
	db.WorkflowRunFailed,
	db.WorkflowRunStopped,
}

type workflowService struct {
	workflowRepo     db.WorkflowManager
	templateReceiver db.WorkflowTemplateValidationStore
	enqueuer         pro_interfaces.WorkflowTaskEnqueuer
	locker           pro_interfaces.WorkflowRunLocker
}

func NewWorkflowService(workflowRepo db.WorkflowManager, templateReceiver db.WorkflowTemplateValidationStore, enqueuer pro_interfaces.WorkflowTaskEnqueuer, locker pro_interfaces.WorkflowRunLocker) pro_interfaces.WorkflowService {
	if locker == nil {
		locker = newLocalWorkflowRunLocker()
	}
	return &workflowService{
		workflowRepo:     workflowRepo,
		templateReceiver: templateReceiver,
		enqueuer:         enqueuer,
		locker:           locker,
	}
}

// ---------- in-process locker fallback ----------

type localWorkflowRunLocker struct {
	mu     sync.Mutex
	runs   map[string]struct{}
	starts map[string]struct{}
}

func newLocalWorkflowRunLocker() *localWorkflowRunLocker {
	return &localWorkflowRunLocker{
		runs:   make(map[string]struct{}),
		starts: make(map[string]struct{}),
	}
}

func (l *localWorkflowRunLocker) tryLock(m map[string]struct{}, key string) (func(), bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, exists := m[key]; exists {
		return nil, false
	}
	m[key] = struct{}{}
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			delete(m, key)
			l.mu.Unlock()
		})
	}, true
}

func (l *localWorkflowRunLocker) TryLockRun(projectID int, runID int) (func(), bool) {
	return l.tryLock(l.runs, fmt.Sprintf("%d:%d", projectID, runID))
}

func (l *localWorkflowRunLocker) TryLockStart(projectID int, templateID int) (func(), bool) {
	return l.tryLock(l.starts, fmt.Sprintf("%d:%d", projectID, templateID))
}

func (s *workflowService) acquireStartLock(ctx context.Context, projectID int, templateID int) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if release, ok := s.locker.TryLockStart(projectID, templateID); ok {
			return release, nil
		}
		if time.Now().After(deadline) {
			return nil, common_errors.NewValidationError("workflow is busy, try again")
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (s *workflowService) acquireRunLock(projectID int, runID int) (func(), bool) {
	deadline := time.Now().Add(200 * time.Millisecond)
	for {
		if release, ok := s.locker.TryLockRun(projectID, runID); ok {
			return release, true
		}
		if time.Now().After(deadline) {
			return nil, false
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// ---------- launch helpers ----------

type workflowLaunchUser struct {
	id       *int
	username string
}

func launchUserFromUser(user *db.User) workflowLaunchUser {
	if user == nil {
		return workflowLaunchUser{}
	}
	id := user.ID
	return workflowLaunchUser{id: &id, username: user.Username}
}

type workflowLaunchContext struct {
	svc        *workflowService
	projectID  int
	run        *db.WorkflowRun
	graph      workflowGraphView
	resolver   *workflowInputResolver
	user       workflowLaunchUser
	rootTaskID *int
}

func buildWorkflowNodeTask(run db.WorkflowRun, node db.WorkflowNode, env string, isRoot bool, integrationID *int) db.Task {
	var task db.Task
	if node.TaskParams != nil {
		task = node.TaskParams.CreateTask(node.TemplateID)
	} else {
		task = db.Task{TemplateID: node.TemplateID, Params: db.MapStringAnyField{}}
	}
	task.ProjectID = run.ProjectID
	task.TemplateID = node.TemplateID
	runID := run.ID
	nodeID := node.ID
	task.WorkflowRunID = &runID
	task.WorkflowNodeID = &nodeID
	if isRoot && integrationID != nil {
		id := *integrationID
		task.IntegrationID = &id
	}
	if task.Params == nil {
		task.Params = db.MapStringAnyField{}
	} else {
		cloned := make(db.MapStringAnyField, len(task.Params))
		for k, v := range task.Params {
			cloned[k] = v
		}
		task.Params = cloned
	}
	task.Environment = env
	return task
}

func (s *workflowService) startWorkflowNode(ctx context.Context, lc *workflowLaunchContext, node db.WorkflowNode, isRoot bool, integrationID *int) (db.Task, error) {
	now := time.Now().UTC()
	switch node.EffectiveKind() {
	case db.WorkflowNodeApprovalKind:
		_, err := s.workflowRepo.CreateWorkflowApproval(db.WorkflowApproval{
			ProjectID:      lc.projectID,
			WorkflowRunID:  lc.run.ID,
			WorkflowNodeID: node.ID,
			Status:         db.WorkflowApprovalPending,
			Created:        now,
		})
		return db.Task{}, err

	case db.WorkflowNodeDelayKind:
		seconds := 0
		if node.DelaySeconds != nil {
			seconds = *node.DelaySeconds
		}
		_, err := s.workflowRepo.CreateWorkflowDelay(db.WorkflowDelay{
			ProjectID:      lc.projectID,
			WorkflowRunID:  lc.run.ID,
			WorkflowNodeID: node.ID,
			Status:         db.WorkflowDelayWaiting,
			ResumeAt:       now.Add(time.Duration(seconds) * time.Second),
			Created:        now,
		})
		return db.Task{}, err

	case db.WorkflowNodeNoteKind:
		return db.Task{}, nil
	}

	if s.enqueuer == nil {
		return db.Task{}, errors.New("workflow task enqueuer is not configured")
	}

	tpl, err := lc.resolver.getTemplate(node.TemplateID)
	if err != nil {
		return db.Task{}, err
	}
	resolution, err := lc.resolver.resolveTask(node, tpl)
	if err != nil {
		return db.Task{}, err
	}
	task := buildWorkflowNodeTask(*lc.run, node, resolution.environment, isRoot, integrationID)

	if len(resolution.failures) > 0 {
		lines := append(append([]string{}, resolution.lines...), resolution.failures...)
		newTask, err := s.enqueuer.AddFailedTask(task, lc.user.id, lc.user.username, lines)
		if err != nil {
			return db.Task{}, err
		}
		if isRoot && newTask.ID != 0 {
			_, _ = s.workflowRepo.SetWorkflowRunRootTask(lc.projectID, lc.run.ID, newTask.ID)
		}
		lc.resolver.tasksByNode[node.ID] = &newTask
		return newTask, nil
	}

	needAlias := tpl.App.NeedTaskAlias()
	var newTask db.Task
	if isRoot && ctx != nil {
		newTask, err = s.enqueuer.AddTaskFrom(ctx, workflowTaskTrigger, task, lc.user.id, lc.user.username, lc.projectID, needAlias)
	} else {
		newTask, err = s.enqueuer.AddTask(task, lc.user.id, lc.user.username, lc.projectID, needAlias)
	}
	if err != nil {
		return db.Task{}, err
	}
	if isRoot && newTask.ID != 0 {
		_, _ = s.workflowRepo.SetWorkflowRunRootTask(lc.projectID, lc.run.ID, newTask.ID)
	}
	if len(resolution.lines) > 0 {
		s.enqueuer.LogTask(newTask, resolution.lines)
	}
	lc.resolver.tasksByNode[node.ID] = &newTask
	return newTask, nil
}

// ---------- WorkflowService ----------

func (s *workflowService) StartWorkflow(ctx context.Context, workflow db.WorkflowTemplate, params db.WorkflowRunParams, user *db.User) (db.WorkflowRun, error) {
	if workflow.ID == 0 {
		return db.WorkflowRun{}, common_errors.NewValidationError("workflow id is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	if workflow.RevisionID == 0 || len(workflow.Nodes) == 0 {
		fresh, err := s.workflowRepo.GetWorkflowTemplate(workflow.ProjectID, workflow.ID)
		if err != nil {
			return db.WorkflowRun{}, err
		}
		workflow = fresh
	}

	if err := prodb.ValidateWorkflowTemplate(s.templateReceiver, workflow); err != nil {
		return db.WorkflowRun{}, err
	}

	environment, err := buildWorkflowRunEnvironment(workflow.SurveyVars, params.Environment)
	if err != nil {
		return db.WorkflowRun{}, err
	}

	releaseStart, err := s.acquireStartLock(ctx, workflow.ProjectID, workflow.ID)
	if err != nil {
		return db.WorkflowRun{}, err
	}
	defer releaseStart()

	var version *string
	if workflow.StartVersion != nil && strings.TrimSpace(*workflow.StartVersion) != "" {
		runs, err := s.workflowRepo.GetWorkflowRuns(workflow.ProjectID, workflow.ID, db.RetrieveQueryParams{Count: 1})
		if err != nil {
			return db.WorkflowRun{}, err
		}
		next := *workflow.StartVersion
		for _, r := range runs {
			if r.Version != nil && *r.Version != "" {
				next = db.GetNextBuildVersion(next, *r.Version)
				break
			}
		}
		version = &next
	}

	now := time.Now().UTC()
	run, err := s.workflowRepo.CreateWorkflowRun(db.WorkflowRun{
		ProjectID:          workflow.ProjectID,
		WorkflowTemplateID: workflow.ID,
		RevisionID:         workflow.RevisionID,
		Status:             db.WorkflowRunRunning,
		Version:            version,
		Environment:        environment,
		Start:              &now,
	})
	if err != nil {
		return run, err
	}

	root, err := prodb.WorkflowRootNode(workflow)
	if err != nil {
		end := time.Now().UTC()
		run.Status = db.WorkflowRunFailed
		run.End = &end
		_, _ = s.workflowRepo.UpdateWorkflowRunStatusUnless(run, terminalWorkflowRunStatuses)
		return run, err
	}

	graph := buildWorkflowGraphView(workflow)
	lc := &workflowLaunchContext{
		svc:       s,
		projectID: workflow.ProjectID,
		run:       &run,
		graph:     graph,
		resolver: &workflowInputResolver{
			svc:             s,
			projectID:       workflow.ProjectID,
			run:             run,
			graph:           graph,
			tasksByNode:     make(map[int]*db.Task),
			approvalsByNode: make(map[int]*db.WorkflowApproval),
			delaysByNode:    make(map[int]*db.WorkflowDelay),
			templates:       make(map[int]db.Template),
		},
		user: launchUserFromUser(user),
	}

	if _, err = s.startWorkflowNode(ctx, lc, root, true, params.IntegrationID); err != nil {
		end := time.Now().UTC()
		run.Status = db.WorkflowRunFailed
		run.End = &end
		_, _ = s.workflowRepo.UpdateWorkflowRunStatusUnless(run, terminalWorkflowRunStatuses)
		return run, err
	}

	if err = s.progressRun(workflow.ProjectID, run.ID, launchUserFromUser(user)); err != nil {
		return run, err
	}

	updated, err := s.workflowRepo.GetWorkflowRunByID(workflow.ProjectID, run.ID)
	if err != nil {
		return run, nil
	}
	return updated, nil
}

func (s *workflowService) ProgressWorkflowRun(projectID int, runID int, user *db.User) error {
	return s.progressRun(projectID, runID, launchUserFromUser(user))
}

func (s *workflowService) progressRun(projectID int, runID int, fallback workflowLaunchUser) error {
	release, ok := s.acquireRunLock(projectID, runID)
	if !ok {
		return nil
	}
	defer release()
	return s.progressLocked(projectID, runID, fallback)
}

func (s *workflowService) progressLocked(projectID int, runID int, fallback workflowLaunchUser) error {
	for i := 0; i < 10000; i++ {
		changed, err := s.progressOnce(projectID, runID, fallback)
		if err != nil {
			return err
		}
		if !changed {
			return nil
		}
	}
	return errors.New("workflow progression did not converge")
}

type workflowNodeOutcome int

const (
	workflowOutcomeActive workflowNodeOutcome = iota
	workflowOutcomeSuccess
	workflowOutcomeFailure
)

func workflowConditionMatchesOutcome(outcome workflowNodeOutcome, condition db.WorkflowEdgeCondition) bool {
	switch outcome {
	case workflowOutcomeSuccess:
		return condition == db.WorkflowEdgeOnSuccess || condition == db.WorkflowEdgeAlways
	case workflowOutcomeFailure:
		return condition == db.WorkflowEdgeOnFailure || condition == db.WorkflowEdgeAlways
	default:
		return false
	}
}

func resolveWorkflowLaunchUser(run db.WorkflowRun, allTasks []db.TaskWithTpl, fallback workflowLaunchUser) workflowLaunchUser {
	var rootUserID *int
	if run.RootTaskID != nil {
		for i := range allTasks {
			if allTasks[i].ID == *run.RootTaskID {
				rootUserID = allTasks[i].UserID
				break
			}
		}
	}
	if rootUserID == nil {
		var earliestID int
		for i := range allTasks {
			if allTasks[i].UserID == nil {
				continue
			}
			if rootUserID == nil || allTasks[i].ID < earliestID {
				uid := *allTasks[i].UserID
				rootUserID = &uid
				earliestID = allTasks[i].ID
			}
		}
	}
	if rootUserID != nil {
		uid := *rootUserID
		username := ""
		if fallback.id != nil && *fallback.id == uid {
			username = fallback.username
		}
		return workflowLaunchUser{id: &uid, username: username}
	}
	return fallback
}

func (s *workflowService) progressOnce(projectID int, runID int, fallback workflowLaunchUser) (bool, error) {
	run, err := s.workflowRepo.GetWorkflowRunByID(projectID, runID)
	if err != nil {
		return false, err
	}
	if run.Status.IsFinished() {
		return false, nil
	}

	var graph db.WorkflowTemplate
	if run.RevisionID != 0 {
		graph, err = s.workflowRepo.GetWorkflowRevisionGraph(projectID, run.RevisionID)
	} else {
		graph, err = s.workflowRepo.GetWorkflowTemplate(projectID, run.WorkflowTemplateID)
	}
	if err != nil {
		return false, err
	}
	view := buildWorkflowGraphView(graph)

	allTasks, err := s.workflowRepo.GetWorkflowRunTasks(projectID, run.ID, db.RetrieveQueryParams{})
	if err != nil {
		return false, err
	}
	tasksByNode := make(map[int]*db.Task)
	for i := range allTasks {
		if allTasks[i].WorkflowNodeID == nil {
			continue
		}
		nodeID := *allTasks[i].WorkflowNodeID
		if _, exists := tasksByNode[nodeID]; !exists {
			taskCopy := allTasks[i].Task
			tasksByNode[nodeID] = &taskCopy
		}
	}

	approvalsList, err := s.workflowRepo.GetWorkflowApprovals(projectID, run.ID)
	if err != nil {
		return false, err
	}
	approvalsByNode := make(map[int]*db.WorkflowApproval, len(approvalsList))
	for i := range approvalsList {
		approvalCopy := approvalsList[i]
		approvalsByNode[approvalCopy.WorkflowNodeID] = &approvalCopy
	}

	delaysList, err := s.workflowRepo.GetWorkflowDelays(projectID, run.ID)
	if err != nil {
		return false, err
	}
	delaysByNode := make(map[int]*db.WorkflowDelay, len(delaysList))
	for i := range delaysList {
		delayCopy := delaysList[i]
		delaysByNode[delayCopy.WorkflowNodeID] = &delayCopy
	}

	// Resolve approval timeouts and expired delays lazily.
	now := time.Now().UTC()
	changed := false
	for _, approval := range approvalsByNode {
		if approval.Status != db.WorkflowApprovalPending {
			continue
		}
		node, ok := view.nodesByID[approval.WorkflowNodeID]
		if !ok || node.EffectiveKind() != db.WorkflowNodeApprovalKind || node.ApprovalTimeout == nil || *node.ApprovalTimeout <= 0 {
			continue
		}
		deadline := approval.Created.Add(time.Duration(*node.ApprovalTimeout) * time.Second)
		if now.Before(deadline) {
			continue
		}
		upd := *approval
		upd.Status = db.WorkflowApprovalRejected
		resolvedAt := now
		upd.Resolved = &resolvedAt
		upd.ResolvedByUserID = nil
		ok, err := s.workflowRepo.ResolveWorkflowApprovalIfPending(upd)
		if err != nil {
			return false, err
		}
		if ok {
			approval.Status = upd.Status
			approval.Resolved = upd.Resolved
			approval.ResolvedByUserID = upd.ResolvedByUserID
			changed = true
		}
	}
	for _, delay := range delaysByNode {
		if delay.Status != db.WorkflowDelayWaiting || delay.ResumeAt.After(now) {
			continue
		}
		upd := *delay
		upd.Status = db.WorkflowDelaySuccess
		resolvedAt := now
		upd.Resolved = &resolvedAt
		ok, err := s.workflowRepo.ResolveWorkflowDelayIfWaiting(upd)
		if err != nil {
			return false, err
		}
		if ok {
			delay.Status = upd.Status
			delay.Resolved = upd.Resolved
			changed = true
		}
	}
	if changed {
		return true, nil
	}

	outcomes := make(map[int]workflowNodeOutcome)
	for _, node := range view.orderedNodes {
		switch node.EffectiveKind() {
		case db.WorkflowNodeTaskKind:
			if task := tasksByNode[node.ID]; task != nil {
				if task.Status.IsFinished() {
					if task.Status == task_logger.TaskSuccessStatus {
						outcomes[node.ID] = workflowOutcomeSuccess
					} else {
						outcomes[node.ID] = workflowOutcomeFailure
					}
				} else {
					outcomes[node.ID] = workflowOutcomeActive
				}
			}
		case db.WorkflowNodeApprovalKind:
			if ap := approvalsByNode[node.ID]; ap != nil {
				switch ap.Status {
				case db.WorkflowApprovalApproved:
					outcomes[node.ID] = workflowOutcomeSuccess
				case db.WorkflowApprovalRejected:
					outcomes[node.ID] = workflowOutcomeFailure
				default:
					outcomes[node.ID] = workflowOutcomeActive
				}
			}
		case db.WorkflowNodeDelayKind:
			if dl := delaysByNode[node.ID]; dl != nil {
				switch dl.Status {
				case db.WorkflowDelaySuccess:
					outcomes[node.ID] = workflowOutcomeSuccess
				case db.WorkflowDelayStopped:
					outcomes[node.ID] = workflowOutcomeFailure
				default:
					outcomes[node.ID] = workflowOutcomeActive
				}
			}
		}
	}

	// Fixed point of nodes that can never run because no inbound condition matches.
	dead := make(map[int]bool)
	var ready []db.WorkflowNode
	for {
		deadChanged := false
		ready = ready[:0]
		for _, node := range view.orderedNodes {
			if node.EffectiveKind() == db.WorkflowNodeNoteKind {
				continue
			}
			if _, started := outcomes[node.ID]; started {
				continue
			}
			if dead[node.ID] {
				continue
			}
			incoming := view.incoming[node.ID]
			if len(incoming) == 0 {
				ready = append(ready, node)
				continue
			}
			allResolved := true
			matched := false
			for _, edge := range incoming {
				out, started := outcomes[edge.SourceNodeID]
				if !started {
					if dead[edge.SourceNodeID] {
						continue
					}
					allResolved = false
					continue
				}
				if out == workflowOutcomeActive {
					allResolved = false
					continue
				}
				if workflowConditionMatchesOutcome(out, edge.Condition) {
					matched = true
				}
			}
			mode := node.EffectiveConvergenceMode()
			if mode == db.WorkflowConvergenceAny {
				if matched {
					ready = append(ready, node)
				} else if allResolved {
					dead[node.ID] = true
					deadChanged = true
				}
			} else {
				if allResolved {
					if matched {
						ready = append(ready, node)
					} else {
						dead[node.ID] = true
						deadChanged = true
					}
				}
			}
		}
		if !deadChanged {
			break
		}
	}

	launchUser := resolveWorkflowLaunchUser(run, allTasks, fallback)
	lc := &workflowLaunchContext{
		svc:       s,
		projectID: projectID,
		run:       &run,
		graph:     view,
		resolver: &workflowInputResolver{
			svc:             s,
			projectID:       projectID,
			run:             run,
			graph:           view,
			tasksByNode:     tasksByNode,
			approvalsByNode: approvalsByNode,
			delaysByNode:    delaysByNode,
			templates:       make(map[int]db.Template),
		},
		user:       launchUser,
		rootTaskID: run.RootTaskID,
	}

	launched := false
	for _, node := range ready {
		isRoot := len(view.incoming[node.ID]) == 0
		task, err := s.startWorkflowNode(context.Background(), lc, node, isRoot, nil)
		if err != nil {
			return false, err
		}
		switch node.EffectiveKind() {
		case db.WorkflowNodeTaskKind:
			if task.Status.IsFinished() {
				if task.Status == task_logger.TaskSuccessStatus {
					outcomes[node.ID] = workflowOutcomeSuccess
				} else {
					outcomes[node.ID] = workflowOutcomeFailure
				}
			} else {
				outcomes[node.ID] = workflowOutcomeActive
			}
			taskCopy := task
			lc.resolver.tasksByNode[node.ID] = &taskCopy
		default:
			outcomes[node.ID] = workflowOutcomeActive
		}
		launched = true
	}
	if launched {
		return true, nil
	}

	// No node launched: either the run is still in progress or it is finished.
	active := false
	for _, task := range allTasks {
		if !task.Status.IsFinished() {
			active = true
			break
		}
	}
	if !active {
		for _, outcome := range outcomes {
			if outcome == workflowOutcomeActive {
				active = true
				break
			}
		}
	}
	if !active && len(ready) > 0 {
		active = true
	}

	if active {
		desired := db.WorkflowRunRunning
		for _, ap := range approvalsByNode {
			if ap.Status == db.WorkflowApprovalPending {
				desired = db.WorkflowRunApproval
				break
			}
		}
		if run.Status != desired {
			run.Status = desired
			run.End = nil
			if _, err := s.workflowRepo.UpdateWorkflowRunStatusUnless(run, terminalWorkflowRunStatuses); err != nil {
				return false, err
			}
		}
		return false, nil
	}

	failed := false
	for _, task := range allTasks {
		if task.Status != task_logger.TaskSuccessStatus {
			failed = true
			break
		}
	}
	if !failed {
		for _, outcome := range outcomes {
			if outcome == workflowOutcomeFailure {
				failed = true
				break
			}
		}
	}
	status := db.WorkflowRunSuccess
	if failed {
		status = db.WorkflowRunFailed
	}
	end := time.Now().UTC()
	run.Status = status
	run.End = &end
	if _, err := s.workflowRepo.UpdateWorkflowRunStatusUnless(run, terminalWorkflowRunStatuses); err != nil {
		return false, err
	}
	return false, nil
}

func (s *workflowService) StopWorkflowRun(projectID int, runID int, user *db.User) (db.WorkflowRun, error) {
	run, err := s.workflowRepo.GetWorkflowRunByID(projectID, runID)
	if err != nil {
		return run, err
	}
	if run.Status.IsFinished() {
		return run, nil
	}

	end := time.Now().UTC()
	run.Status = db.WorkflowRunStopped
	run.End = &end
	ok, err := s.workflowRepo.UpdateWorkflowRunStatusUnless(run, terminalWorkflowRunStatuses)
	if err != nil {
		return run, err
	}
	if !ok {
		updated, getErr := s.workflowRepo.GetWorkflowRunByID(projectID, runID)
		if getErr != nil {
			return run, getErr
		}
		return updated, nil
	}

	// Resolve pending approvals/delays so the stopped run has no dangling steps.
	if approvals, err := s.workflowRepo.GetWorkflowApprovals(projectID, runID); err == nil {
		for _, ap := range approvals {
			if ap.Status != db.WorkflowApprovalPending {
				continue
			}
			upd := ap
			upd.Status = db.WorkflowApprovalRejected
			resolved := end
			upd.Resolved = &resolved
			if user != nil {
				uid := user.ID
				upd.ResolvedByUserID = &uid
			}
			_, _ = s.workflowRepo.ResolveWorkflowApprovalIfPending(upd)
		}
	}
	if delays, err := s.workflowRepo.GetWorkflowDelays(projectID, runID); err == nil {
		for _, dl := range delays {
			if dl.Status != db.WorkflowDelayWaiting {
				continue
			}
			upd := dl
			upd.Status = db.WorkflowDelayStopped
			resolved := end
			upd.Resolved = &resolved
			_, _ = s.workflowRepo.ResolveWorkflowDelayIfWaiting(upd)
		}
	}

	if s.enqueuer != nil {
		s.enqueuer.StopTasksByWorkflowRun(projectID, runID, true)
	}
	return run, nil
}

func (s *workflowService) ResolveWorkflowApproval(projectID int, workflowID int, runID int, nodeID int, status db.WorkflowApprovalStatus, user *db.User) (db.WorkflowApproval, error) {
	if status != db.WorkflowApprovalApproved && status != db.WorkflowApprovalRejected {
		return db.WorkflowApproval{}, common_errors.NewValidationError("workflow approval status must be approved or rejected")
	}
	if err := status.Validate(); err != nil {
		return db.WorkflowApproval{}, err
	}

	run, err := s.workflowRepo.GetWorkflowRun(projectID, workflowID, runID)
	if err != nil {
		return db.WorkflowApproval{}, err
	}
	if run.Status.IsFinished() {
		return db.WorkflowApproval{}, common_errors.NewValidationError("workflow run is already finished")
	}

	var graph db.WorkflowTemplate
	if run.RevisionID != 0 {
		graph, err = s.workflowRepo.GetWorkflowRevisionGraph(projectID, run.RevisionID)
	} else {
		graph, err = s.workflowRepo.GetWorkflowTemplate(projectID, workflowID)
	}
	if err != nil {
		return db.WorkflowApproval{}, err
	}
	var node *db.WorkflowNode
	for i := range graph.Nodes {
		if graph.Nodes[i].ID == nodeID {
			node = &graph.Nodes[i]
			break
		}
	}
	if node == nil {
		return db.WorkflowApproval{}, db.ErrNotFound
	}
	if node.EffectiveKind() != db.WorkflowNodeApprovalKind {
		return db.WorkflowApproval{}, common_errors.NewValidationError("workflow node is not an approval node")
	}

	approval, err := s.workflowRepo.GetWorkflowApproval(projectID, runID, nodeID)
	if err != nil {
		return db.WorkflowApproval{}, err
	}
	if approval.Status != db.WorkflowApprovalPending {
		return approval, common_errors.NewValidationError("workflow approval is already resolved")
	}

	now := time.Now().UTC()
	approval.Status = status
	approval.Resolved = &now
	if user != nil {
		uid := user.ID
		approval.ResolvedByUserID = &uid
	} else {
		approval.ResolvedByUserID = nil
	}
	ok, err := s.workflowRepo.ResolveWorkflowApprovalIfPending(approval)
	if err != nil {
		return approval, err
	}
	if !ok {
		return approval, common_errors.NewValidationError("workflow approval is already resolved")
	}

	if err = s.progressRun(projectID, runID, launchUserFromUser(user)); err != nil {
		return approval, err
	}
	return approval, nil
}

func (s *workflowService) HandleWorkflowTaskCompletion(task db.Task) error {
	if task.WorkflowRunID == nil {
		return nil
	}
	if !task.Status.IsFinished() {
		return nil
	}
	fallback := workflowLaunchUser{id: task.UserID}
	return s.progressRun(task.ProjectID, *task.WorkflowRunID, fallback)
}

func (s *workflowService) GetWorkflowRunArtifacts(projectID int, runID int, currentTaskID *int) (map[string]any, error) {
	if _, err := s.workflowRepo.GetWorkflowRunByID(projectID, runID); err != nil {
		return nil, err
	}
	tasks, err := s.workflowRepo.GetWorkflowRunTasks(projectID, runID, db.RetrieveQueryParams{})
	if err != nil {
		return nil, err
	}
	sort.SliceStable(tasks, func(i, j int) bool {
		return tasks[i].ID < tasks[j].ID
	})
	merged := make(map[string]any)
	for _, task := range tasks {
		if currentTaskID != nil && task.ID == *currentTaskID {
			continue
		}
		if task.Status != task_logger.TaskSuccessStatus {
			continue
		}
		values, err := parseWorkflowArtifacts(task.Artifacts)
		if err != nil {
			return nil, err
		}
		for k, v := range values {
			merged[k] = v
		}
	}
	return merged, nil
}
