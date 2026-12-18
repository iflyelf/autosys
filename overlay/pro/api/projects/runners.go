package projects

import (
	"net/http"

	"github.com/semaphoreui/semaphore/api/helpers"
	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pkg/tz"
	"github.com/semaphoreui/semaphore/pro/pkg/features"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	"github.com/semaphoreui/semaphore/services/audit"
	"github.com/semaphoreui/semaphore/services/server"
	"github.com/semaphoreui/semaphore/util"
	log "github.com/sirupsen/logrus"
)

type projectRunnerWithToken struct {
	db.Runner
	Token string `json:"token"`
}

// ProjectRunnerControllerImpl 提供项目级 Runner 的增删改查与运维操作。
// 项目 Runner 归属于某个项目 (runner.project_id), 只有该项目的成员可以看到和使用。
type ProjectRunnerControllerImpl struct {
	runnerService server.RunnerService
}

// NewProjectRunnerController creates a new ProjectRunnerController instance.
func NewProjectRunnerController(
	_ pro_interfaces.SubscriptionService,
	runnerService server.RunnerService,
) pro_interfaces.ProjectRunnerController {
	return &ProjectRunnerControllerImpl{runnerService: runnerService}
}

func projectRunnerEnabled(w http.ResponseWriter) bool {
	if !features.Enabled("project_runners") {
		helpers.WriteErrorStatus(w, "项目级 Runner 功能未启用", http.StatusForbidden)
		return false
	}
	return true
}

func projectRunnerProjectID(r *http.Request) int {
	project, ok := helpers.GetFromContext(r, "project").(db.Project)
	if !ok {
		return 0
	}
	return project.ID
}

func (c *ProjectRunnerControllerImpl) GetRunners(w http.ResponseWriter, r *http.Request) {
	projectID := projectRunnerProjectID(r)
	runners, err := helpers.Store(r).GetRunners(projectID, false, db.RunnerFilterIgnoreTags, nil)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	result := make([]db.Runner, 0, len(runners))
	result = append(result, runners...)

	now := tz.Now()
	offlineTimeout := util.Config.RunnersOfflineTimeout()
	for i := range result {
		result[i].Registered = result[i].IsRegistered()
		result[i].FillStatus(now, offlineTimeout)
	}
	helpers.WriteJSON(w, http.StatusOK, result)
}

func (c *ProjectRunnerControllerImpl) AddRunner(w http.ResponseWriter, r *http.Request) {
	if !projectRunnerEnabled(w) {
		return
	}
	projectID := projectRunnerProjectID(r)
	if projectID == 0 {
		helpers.WriteErrorStatus(w, "project is required", http.StatusBadRequest)
		return
	}
	var runner db.Runner
	if !helpers.Bind(w, r, &runner) {
		return
	}
	runner.ID = 0
	runner.ProjectID = &projectID

	newRunner, err := c.runnerService.CreateRunner(runner)
	if err != nil {
		log.Warn("Runner is not created: " + err.Error())
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:      audit.RunnerLifecycleCreate,
		Target:    audit.ResourceTarget(audit.TargetRunner, newRunner.ID, newRunner.Name),
		ProjectID: projectID,
	})
	helpers.WriteJSON(w, http.StatusCreated, projectRunnerWithToken{
		Runner: newRunner,
		Token:  newRunner.Token,
	})
}

// RunnerMiddleware 加载当前项目下的 Runner 并放入请求上下文。
func (c *ProjectRunnerControllerImpl) RunnerMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		runnerID, ok := helpers.GetIntParamOrAbort("runner_id", w, r)
		if !ok {
			return
		}
		projectID := projectRunnerProjectID(r)
		runner, err := helpers.Store(r).GetRunner(projectID, runnerID)
		if err != nil {
			helpers.WriteJSON(w, http.StatusNotFound, map[string]string{"error": "Runner not found"})
			return
		}
		next.ServeHTTP(w, helpers.SetContextValue(r, "runner", &runner))
	})
}

func (c *ProjectRunnerControllerImpl) GetRunner(w http.ResponseWriter, r *http.Request) {
	runner := helpers.GetFromContext(r, "runner").(*db.Runner)
	runner.Registered = runner.IsRegistered()
	runner.FillStatus(tz.Now(), util.Config.RunnersOfflineTimeout())
	helpers.WriteJSON(w, http.StatusOK, runner)
}

func (c *ProjectRunnerControllerImpl) UpdateRunner(w http.ResponseWriter, r *http.Request) {
	oldRunner := helpers.GetFromContext(r, "runner").(*db.Runner)
	var runner db.Runner
	if !helpers.Bind(w, r, &runner) {
		return
	}
	runner.ID = oldRunner.ID
	runner.ProjectID = oldRunner.ProjectID

	if err := helpers.Store(r).UpdateRunner(runner); err != nil {
		helpers.WriteErrorStatus(w, err.Error(), http.StatusBadRequest)
		return
	}
	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:      audit.RunnerLifecycleUpdate,
		Target:    audit.ResourceTarget(audit.TargetRunner, oldRunner.ID, runner.Name),
		ProjectID: projectRunnerProjectID(r),
	})
	w.WriteHeader(http.StatusNoContent)
}

func (c *ProjectRunnerControllerImpl) DeleteRunner(w http.ResponseWriter, r *http.Request) {
	runner := helpers.GetFromContext(r, "runner").(*db.Runner)
	projectID := projectRunnerProjectID(r)
	if err := helpers.Store(r).DeleteRunner(projectID, runner.ID); err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:      audit.RunnerLifecycleDelete,
		Target:    audit.ResourceTarget(audit.TargetRunner, runner.ID, runner.Name),
		ProjectID: projectID,
	})
	w.WriteHeader(http.StatusNoContent)
}

func (c *ProjectRunnerControllerImpl) SetRunnerActive(w http.ResponseWriter, r *http.Request) {
	runner := helpers.GetFromContext(r, "runner").(*db.Runner)
	var body struct {
		Active bool `json:"active"`
	}
	if !helpers.Bind(w, r, &body) {
		helpers.WriteErrorStatus(w, "Invalid request body", http.StatusBadRequest)
		return
	}
	changed := runner.Active != body.Active
	runner.Active = body.Active
	if err := helpers.Store(r).UpdateRunner(*runner); err != nil {
		helpers.WriteError(w, err)
		return
	}
	if changed {
		kind := audit.RunnerLifecycleDisable
		if body.Active {
			kind = audit.RunnerLifecycleEnable
		}
		helpers.Audit(r).Record(r.Context(), audit.Event{
			Kind:      kind,
			Target:    audit.ResourceTarget(audit.TargetRunner, runner.ID, runner.Name),
			ProjectID: projectRunnerProjectID(r),
		})
	}
	w.WriteHeader(http.StatusNoContent)
}

func (c *ProjectRunnerControllerImpl) ClearRunnerCache(w http.ResponseWriter, r *http.Request) {
	runner := helpers.GetFromContext(r, "runner").(*db.Runner)
	if err := helpers.Store(r).ClearRunnerCache(*runner); err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:      audit.RunnerCacheClear,
		Target:    audit.ResourceTarget(audit.TargetRunner, runner.ID, runner.Name),
		ProjectID: projectRunnerProjectID(r),
	})
	w.WriteHeader(http.StatusNoContent)
}

func (c *ProjectRunnerControllerImpl) GetRunnerTags(w http.ResponseWriter, r *http.Request) {
	tags, err := helpers.Store(r).GetRunnerTags(projectRunnerProjectID(r))
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	helpers.WriteJSON(w, http.StatusOK, tags)
}

func (c *ProjectRunnerControllerImpl) RegenerateRegistrationToken(w http.ResponseWriter, r *http.Request) {
	runner := helpers.GetFromContext(r, "runner").(*db.Runner)
	token, err := c.runnerService.RegenerateRegistrationToken(*runner)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:      audit.RunnerCredentialRotate,
		Target:    audit.ResourceTarget(audit.TargetRunner, runner.ID, runner.Name),
		ProjectID: projectRunnerProjectID(r),
	})
	helpers.WriteJSON(w, http.StatusOK, map[string]any{
		"registration_token": token,
		"runner_id":          runner.ID,
	})
}
