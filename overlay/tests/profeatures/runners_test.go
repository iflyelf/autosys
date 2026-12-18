package profeatures

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/semaphoreui/semaphore/api/helpers"
	"github.com/semaphoreui/semaphore/db"
	coresql "github.com/semaphoreui/semaphore/db/sql"
	proprojects "github.com/semaphoreui/semaphore/pro/api/projects"
	proserver "github.com/semaphoreui/semaphore/services/server"
)

func newRunnerRouter(core *coresql.SqlDb, p1, p2 db.Project) *mux.Router {
	svc := proserver.NewRunnerService(core)
	ctrl := proprojects.NewProjectRunnerController(nil, svc)

	router := mux.NewRouter()
	sub := router.PathPrefix("/api/project/{project_id}").Subrouter()
	sub.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			pid, _ := strconv.Atoi(mux.Vars(r)["project_id"])
			project := p1
			if pid == p2.ID {
				project = p2
			}
			r = helpers.SetContextValue(r, "project", project)
			r = helpers.SetContextValue(r, "store", db.Store(core))
			next.ServeHTTP(w, r)
		})
	})
	sub.HandleFunc("/runners", ctrl.GetRunners).Methods("GET")
	sub.HandleFunc("/runners", ctrl.AddRunner).Methods("POST")
	sub.HandleFunc("/runner_tags", ctrl.GetRunnerTags).Methods("GET")

	one := sub.PathPrefix("/runners").Subrouter()
	one.Use(ctrl.RunnerMiddleware)
	one.HandleFunc("/{runner_id}", ctrl.GetRunner).Methods("GET")
	one.HandleFunc("/{runner_id}", ctrl.UpdateRunner).Methods("PUT")
	one.HandleFunc("/{runner_id}", ctrl.DeleteRunner).Methods("DELETE")
	one.HandleFunc("/{runner_id}/active", ctrl.SetRunnerActive).Methods("POST")
	one.HandleFunc("/{runner_id}/registration-token", ctrl.RegenerateRegistrationToken).Methods("POST")
	one.HandleFunc("/{runner_id}/cache", ctrl.ClearRunnerCache).Methods("DELETE")
	return router
}

func TestProjectRunners_CRUDAndIsolation(t *testing.T) {
	core := coresql.InitConfigCreateTestStore()
	p1, err := core.CreateProject(db.Project{Name: "p1"})
	mustNoError(t, err)
	p2, err := core.CreateProject(db.Project{Name: "p2"})
	mustNoError(t, err)
	router := newRunnerRouter(core, p1, p2)

	base1 := "/api/project/" + strconv.Itoa(p1.ID)
	base2 := "/api/project/" + strconv.Itoa(p2.ID)

	// 创建项目 1 的 Runner (已注册模式, 返回认证 token)
	body := `{"name":"p1-runner","active":true,"registered":true,"max_parallel_tasks":2,"tags":["gpu","linux"]}`
	w := tfRequest(router, "POST", base1+"/runners", body, false)
	if w.Code != http.StatusCreated {
		t.Fatalf("POST runner want 201, got %d: %s", w.Code, w.Body.String())
	}
	var created struct {
		db.Runner
		Token string `json:"token"`
	}
	mustNoError(t, json.Unmarshal(w.Body.Bytes(), &created))
	if created.ID == 0 || created.Token == "" || created.ProjectID == nil || *created.ProjectID != p1.ID {
		t.Fatalf("unexpected created runner: %+v", created)
	}
	rid := strconv.Itoa(created.ID)

	// 项目 1 能看到; 项目 2 看不到
	w = tfRequest(router, "GET", base1+"/runners", "", false)
	var list []db.Runner
	mustNoError(t, json.Unmarshal(w.Body.Bytes(), &list))
	if len(list) != 1 || list[0].ID != created.ID {
		t.Fatalf("p1 should list its runner, got %+v", list)
	}
	w = tfRequest(router, "GET", base2+"/runners", "", false)
	mustNoError(t, json.Unmarshal(w.Body.Bytes(), &list))
	if len(list) != 0 {
		t.Fatalf("p2 should not see p1 runner, got %+v", list)
	}

	// 跨项目访问单个 Runner 返回 404
	w = tfRequest(router, "GET", base2+"/runners/"+rid, "", false)
	if w.Code != http.StatusNotFound {
		t.Fatalf("cross-project GET want 404, got %d", w.Code)
	}
	w = tfRequest(router, "DELETE", base2+"/runners/"+rid, "", false)
	if w.Code != http.StatusNotFound {
		t.Fatalf("cross-project DELETE want 404, got %d", w.Code)
	}

	// 更新名称与标签
	w = tfRequest(router, "PUT", base1+"/runners/"+rid, `{"name":"renamed","active":true,"max_parallel_tasks":3,"tags":["gpu"]}`, false)
	if w.Code != http.StatusNoContent {
		t.Fatalf("PUT runner want 204, got %d: %s", w.Code, w.Body.String())
	}
	w = tfRequest(router, "GET", base1+"/runners/"+rid, "", false)
	var got db.Runner
	mustNoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	if got.Name != "renamed" || !got.Active || len(got.Tags) != 1 || got.Tags[0] != "gpu" {
		t.Fatalf("unexpected runner after update: %+v", got)
	}

	// 停用
	w = tfRequest(router, "POST", base1+"/runners/"+rid+"/active", `{"active":false}`, false)
	if w.Code != http.StatusNoContent {
		t.Fatalf("deactivate want 204, got %d", w.Code)
	}
	w = tfRequest(router, "GET", base1+"/runners/"+rid, "", false)
	mustNoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	if got.Active {
		t.Fatalf("runner should be inactive: %+v", got)
	}

	// 标签列表包含 gpu, 且只统计项目 1
	w = tfRequest(router, "GET", base1+"/runner_tags", "", false)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"gpu"`) {
		t.Fatalf("tags want gpu, got %d: %s", w.Code, w.Body.String())
	}
	w = tfRequest(router, "GET", base2+"/runner_tags", "", false)
	if strings.Contains(w.Body.String(), `"gpu"`) {
		t.Fatalf("p2 tags should not include p1 runner tag: %s", w.Body.String())
	}

	// 重新生成注册令牌: 返回明文令牌, runner 回到未注册状态
	w = tfRequest(router, "POST", base1+"/runners/"+rid+"/registration-token", "", false)
	if w.Code != http.StatusOK {
		t.Fatalf("registration-token want 200, got %d: %s", w.Code, w.Body.String())
	}
	var reg struct {
		Token   string `json:"registration_token"`
		RunnerID int   `json:"runner_id"`
	}
	mustNoError(t, json.Unmarshal(w.Body.Bytes(), &reg))
	if reg.Token == "" || reg.RunnerID != created.ID {
		t.Fatalf("unexpected registration token response: %+v", reg)
	}
	w = tfRequest(router, "GET", base1+"/runners/"+rid, "", false)
	mustNoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	if got.Registered {
		t.Fatalf("runner should be unregistered after rotating token: %+v", got)
	}

	// 全局 Runner 不会出现在项目列表里, 也不能通过项目接口访问
	globalToken := db.GenerateRunnerToken()
	global, err := core.CreateRunner(db.Runner{Name: "global-runner", Active: true, Token: globalToken})
	mustNoError(t, err)
	gid := strconv.Itoa(global.ID)
	w = tfRequest(router, "GET", base1+"/runners", "", false)
	mustNoError(t, json.Unmarshal(w.Body.Bytes(), &list))
	if len(list) != 1 || list[0].ID == global.ID {
		t.Fatalf("project list must not contain global runner: %+v", list)
	}
	w = tfRequest(router, "GET", base1+"/runners/"+gid, "", false)
	if w.Code != http.StatusNotFound {
		t.Fatalf("global runner via project API want 404, got %d", w.Code)
	}

	// 删除
	w = tfRequest(router, "DELETE", base1+"/runners/"+rid, "", false)
	if w.Code != http.StatusNoContent {
		t.Fatalf("DELETE runner want 204, got %d", w.Code)
	}
	w = tfRequest(router, "GET", base1+"/runners/"+rid, "", false)
	if w.Code != http.StatusNotFound {
		t.Fatalf("deleted runner want 404, got %d", w.Code)
	}
}

func TestProjectRunners_UnregisteredAndCache(t *testing.T) {
	core := coresql.InitConfigCreateTestStore()
	p1, err := core.CreateProject(db.Project{Name: "p1"})
	mustNoError(t, err)
	router := newRunnerRouter(core, p1, db.Project{})
	base := "/api/project/" + strconv.Itoa(p1.ID)

	// 未注册模式: 不返回 token, 非 active
	w := tfRequest(router, "POST", base+"/runners", `{"name":"pending","registered":false}`, false)
	if w.Code != http.StatusCreated {
		t.Fatalf("POST unregistered runner want 201, got %d: %s", w.Code, w.Body.String())
	}
	var created struct {
		db.Runner
		Token string `json:"token"`
	}
	mustNoError(t, json.Unmarshal(w.Body.Bytes(), &created))
	if created.Token != "" || created.Registered {
		t.Fatalf("unregistered runner must have no token: %+v", created)
	}
	rid := strconv.Itoa(created.ID)

	// 清理缓存 token (未注册 runner 也可调用)
	w = tfRequest(router, "DELETE", base+"/runners/"+rid+"/cache", "", false)
	if w.Code != http.StatusNoContent {
		t.Fatalf("cache clear want 204, got %d: %s", w.Code, w.Body.String())
	}

	// 无效 body 返回 400
	w = tfRequest(router, "POST", base+"/runners", `{bad`, false)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("bad body want 400, got %d", w.Code)
	}
	// 不存在的 runner 返回 404
	w = tfRequest(router, "GET", base+"/runners/9999", "", false)
	if w.Code != http.StatusNotFound {
		t.Fatalf("missing runner want 404, got %d", w.Code)
	}
	// 停用接口非法 body
	w = tfRequest(router, "POST", base+"/runners/"+rid+"/active", `{bad`, false)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("bad active body want 400, got %d", w.Code)
	}
}
