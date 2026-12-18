package profeatures

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/semaphoreui/semaphore/api/helpers"
	"github.com/semaphoreui/semaphore/db"
	coresql "github.com/semaphoreui/semaphore/db/sql"
	proapi "github.com/semaphoreui/semaphore/pro/api"
	proprojects "github.com/semaphoreui/semaphore/pro/api/projects"
	prosql "github.com/semaphoreui/semaphore/pro/db/sql"
	tasksvc "github.com/semaphoreui/semaphore/services/tasks"
)

// plainEncryption 在测试里把 secret 当作明文 JSON 处理, 不依赖真实密钥配置。
type plainEncryption struct{}

func (plainEncryption) SerializeSecret(*db.AccessKey) error   { return nil }
func (plainEncryption) FillEnvironmentSecrets(*db.Environment, bool) error { return nil }
func (plainEncryption) DeleteSecret(*db.AccessKey) error      { return nil }
func (plainEncryption) RekeyAccessKeys(string) error          { return nil }
func (plainEncryption) CreateTaskSurveySecrets(int, int, string, time.Time) error { return nil }
func (plainEncryption) GetTaskSurveySecrets(int, int) (string, error) { return "", nil }
func (plainEncryption) DeleteTaskSurveySecrets(int, int) error { return nil }
func (plainEncryption) DeserializeSecret(key *db.AccessKey) error {
	if key == nil || key.Secret == nil {
		return nil
	}
	var lp db.LoginPassword
	if err := json.Unmarshal([]byte(*key.Secret), &lp); err != nil {
		return err
	}
	key.LoginPassword = lp
	return nil
}

type terraformFixture struct {
	core    *coresql.SqlDb
	store   *prosql.TerraformStoreImpl
	project db.Project
	inv     db.Inventory
	key     db.AccessKey
	alias   db.TerraformInventoryAlias
	ctrl    *proapi.TerraformController
}

const (
	tfLogin    = "tfuser"
	tfPassword = "tfpass"
	tfAlias    = "aliastest00000001"
)

func newTerraformFixture(t *testing.T) *terraformFixture {
	t.Helper()
	core := coresql.InitConfigCreateTestStore()
	store := prosql.NewTerraformStore(core)

	project, err := core.CreateProject(db.Project{Name: "tf"})
	mustNoError(t, err)
	secret := `{"login":"` + tfLogin + `","password":"` + tfPassword + `"}`
	key, err := core.CreateAccessKey(db.AccessKey{
		Name: "tf", Type: db.AccessKeyLoginPassword, ProjectID: &project.ID, Secret: &secret,
	})
	mustNoError(t, err)
	sshKeyID := key.ID
	inv, err := core.CreateInventory(db.Inventory{
		ProjectID: project.ID, Name: "ws", Type: db.InventoryTerraformWorkspace, Inventory: "default", SSHKeyID: &sshKeyID,
	})
	mustNoError(t, err)
	alias, err := store.CreateTerraformInventoryAlias(db.TerraformInventoryAlias{
		Alias: tfAlias, ProjectID: project.ID, InventoryID: inv.ID, AuthKeyID: key.ID,
	})
	mustNoError(t, err)

	return &terraformFixture{
		core: core, store: store, project: project, inv: inv, key: key, alias: alias,
		ctrl: proapi.NewTerraformController(plainEncryption{}, store, core),
	}
}

type fakeTaskPool struct {
	byAlias map[string]*tasksvc.TaskRunner
}

func (f *fakeTaskPool) GetTaskByAlias(alias string) *tasksvc.TaskRunner {
	return f.byAlias[alias]
}

func newTerraformRouter(ctrl *proapi.TerraformController, pool *fakeTaskPool) *mux.Router {
	router := mux.NewRouter()
	pub := router.PathPrefix("/api/terraform").Subrouter()
	pub.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if pool != nil {
				r = helpers.SetContextValue(r, "task_pool", pool)
			}
			next.ServeHTTP(w, r)
		})
	})
	pub.Use(ctrl.TerraformInventoryAliasMiddleware)
	pub.HandleFunc("/{alias}", ctrl.GetTerraformState).Methods("GET")
	pub.HandleFunc("/{alias}", ctrl.AddTerraformState).Methods("POST")
	pub.HandleFunc("/{alias}", ctrl.LockTerraformState).Methods("LOCK")
	pub.HandleFunc("/{alias}", ctrl.UnlockTerraformState).Methods("UNLOCK")
	return router
}

func tfRequest(router *mux.Router, method, target, body string, auth bool) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	if auth {
		req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(tfLogin+":"+tfPassword)))
	}
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	return w
}

func TestTerraformStore_AliasAndStates(t *testing.T) {
	f := newTerraformFixture(t)

	byAlias, err := f.store.GetTerraformInventoryAliasByAlias(tfAlias)
	mustNoError(t, err)
	if byAlias.ProjectID != f.project.ID || byAlias.InventoryID != f.inv.ID || byAlias.AuthKeyID != f.key.ID {
		t.Fatalf("unexpected alias: %+v", byAlias)
	}

	got, err := f.store.GetTerraformInventoryAlias(f.project.ID, f.inv.ID, tfAlias)
	mustNoError(t, err)
	if got.Alias != tfAlias {
		t.Fatalf("unexpected alias %+v", got)
	}
	_, err = f.store.GetTerraformInventoryAlias(f.project.ID, f.inv.ID, "missing")
	if !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("want ErrNotFound, got %v", err)
	}

	got.AuthKeyID = f.key.ID
	mustNoError(t, f.store.UpdateTerraformInventoryAlias(got))
	list, err := f.store.GetTerraformInventoryAliases(f.project.ID, f.inv.ID)
	mustNoError(t, err)
	if len(list) != 1 {
		t.Fatalf("want 1 alias, got %d", len(list))
	}

	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	s1, err := f.store.CreateTerraformInventoryState(db.TerraformInventoryState{ProjectID: f.project.ID, InventoryID: f.inv.ID, State: `{"serial":1}`, Created: base})
	mustNoError(t, err)
	time.Sleep(10 * time.Millisecond)
	s2, err := f.store.CreateTerraformInventoryState(db.TerraformInventoryState{ProjectID: f.project.ID, InventoryID: f.inv.ID, State: `{"serial":2}`, Created: base.Add(time.Hour)})
	mustNoError(t, err)
	if s1.ID == 0 || s2.ID == 0 || s1.ID == s2.ID {
		t.Fatalf("bad state ids: %d %d", s1.ID, s2.ID)
	}

	states, err := f.store.GetTerraformInventoryStates(f.project.ID, f.inv.ID, db.RetrieveQueryParams{})
	mustNoError(t, err)
	if len(states) != 2 || states[0].ID != s2.ID || states[1].ID != s1.ID {
		t.Fatalf("states should be newest first: %+v", states)
	}
	latest, err := f.store.GetTerraformInventoryStates(f.project.ID, f.inv.ID, db.RetrieveQueryParams{Count: 1})
	mustNoError(t, err)
	if len(latest) != 1 || latest[0].ID != s2.ID {
		t.Fatalf("unexpected latest: %+v", latest)
	}

	one, err := f.store.GetTerraformInventoryState(f.project.ID, f.inv.ID, s1.ID)
	mustNoError(t, err)
	if one.State != `{"serial":1}` {
		t.Fatalf("unexpected state: %+v", one)
	}

	cnt, err := f.store.GetTerraformStateCount()
	mustNoError(t, err)
	if cnt != 2 {
		t.Fatalf("want count 2, got %d", cnt)
	}

	mustNoError(t, f.store.DeleteTerraformInventoryState(f.project.ID, f.inv.ID, s1.ID))
	mustError(t, f.store.DeleteTerraformInventoryState(f.project.ID, f.inv.ID, s1.ID), "重复删除应报错")
	mustNoError(t, f.store.DeleteTerraformInventoryAlias(f.project.ID, f.inv.ID, tfAlias))
	_, err = f.store.GetTerraformInventoryAliasByAlias(tfAlias)
	if !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("alias should be deleted, got %v", err)
	}
}

func TestTerraformHTTP_RequiresBasicAuth(t *testing.T) {
	f := newTerraformFixture(t)
	router := newTerraformRouter(f.ctrl, nil)

	w := tfRequest(router, "GET", "/api/terraform/"+tfAlias, "", false)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("want 401 without auth, got %d: %s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Header().Get("WWW-Authenticate"), "Basic") {
		t.Fatalf("missing WWW-Authenticate header: %q", w.Header().Get("WWW-Authenticate"))
	}

	req := httptest.NewRequest("GET", "/api/terraform/"+tfAlias, nil)
	req.SetBasicAuth(tfLogin, "wrong")
	w = httptest.NewRecorder()
	router.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("want 401 with bad password, got %d", w.Code)
	}

	w = tfRequest(router, "GET", "/api/terraform/"+tfAlias, "", true)
	if w.Code != http.StatusNotFound {
		t.Fatalf("want 404 with no state yet, got %d", w.Code)
	}

	w = tfRequest(router, "GET", "/api/terraform/doesnotexist", "", true)
	if w.Code != http.StatusNotFound {
		t.Fatalf("want 404 for unknown alias, got %d", w.Code)
	}
}

func TestTerraformHTTP_StateLifecycle(t *testing.T) {
	f := newTerraformFixture(t)
	router := newTerraformRouter(f.ctrl, nil)
	url := "/api/terraform/" + tfAlias

	state1 := `{"version":4,"serial":1,"outputs":{}}`
	w := tfRequest(router, "POST", url, state1, true)
	if w.Code != http.StatusOK {
		t.Fatalf("POST state want 200, got %d: %s", w.Code, w.Body.String())
	}

	w = tfRequest(router, "GET", url, "", true)
	if w.Code != http.StatusOK || w.Body.String() != state1 {
		t.Fatalf("GET state want 200 with state, got %d: %q", w.Code, w.Body.String())
	}

	// 非法 JSON 被拒绝
	w = tfRequest(router, "POST", url, "not-json", true)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("invalid JSON should be 400, got %d", w.Code)
	}

	state2 := `{"version":4,"serial":2,"outputs":{}}`
	w = tfRequest(router, "POST", url, state2, true)
	if w.Code != http.StatusOK {
		t.Fatalf("second POST want 200, got %d", w.Code)
	}
	w = tfRequest(router, "GET", url, "", true)
	if w.Body.String() != state2 {
		t.Fatalf("GET should return latest state, got %q", w.Body.String())
	}

	states, err := f.store.GetTerraformInventoryStates(f.project.ID, f.inv.ID, db.RetrieveQueryParams{})
	mustNoError(t, err)
	if len(states) != 2 {
		t.Fatalf("want 2 state records, got %d", len(states))
	}
	if states[0].TaskID != nil {
		t.Fatalf("alias state should not carry task id: %+v", states[0].TaskID)
	}
}

func TestTerraformHTTP_Locking(t *testing.T) {
	f := newTerraformFixture(t)
	router := newTerraformRouter(f.ctrl, nil)
	url := "/api/terraform/" + tfAlias

	w := tfRequest(router, "LOCK", url, `{"ID":"lock-1","Operation":"OperationTypeApply"}`, true)
	if w.Code != http.StatusOK {
		t.Fatalf("LOCK want 200, got %d: %s", w.Code, w.Body.String())
	}

	// 已被他人持有时返回 423 + 当前锁信息
	w = tfRequest(router, "LOCK", url, `{"ID":"lock-2"}`, true)
	if w.Code != http.StatusLocked {
		t.Fatalf("second LOCK want 423, got %d", w.Code)
	}
	var held map[string]any
	mustNoError(t, json.Unmarshal(w.Body.Bytes(), &held))
	if held["ID"] != "lock-1" {
		t.Fatalf("423 body should carry holder lock info, got %v", held)
	}

	// 未带锁 ID 的状态提交被拒绝
	w = tfRequest(router, "POST", url, `{"serial":1}`, true)
	if w.Code != http.StatusLocked {
		t.Fatalf("POST without lock ID want 423, got %d", w.Code)
	}
	// 锁持有者提交成功
	w = tfRequest(router, "POST", url+"?ID=lock-1", `{"serial":1}`, true)
	if w.Code != http.StatusOK {
		t.Fatalf("POST with lock ID want 200, got %d: %s", w.Code, w.Body.String())
	}

	// 错误的 UNLOCK 不会释放
	w = tfRequest(router, "UNLOCK", url, `{"ID":"lock-2"}`, true)
	if w.Code != http.StatusConflict {
		t.Fatalf("UNLOCK with wrong ID want 409, got %d", w.Code)
	}
	w = tfRequest(router, "UNLOCK", url, `{"ID":"lock-1"}`, true)
	if w.Code != http.StatusOK {
		t.Fatalf("UNLOCK want 200, got %d", w.Code)
	}
	// 释放后不再需要锁 ID
	w = tfRequest(router, "POST", url, `{"serial":2}`, true)
	if w.Code != http.StatusOK {
		t.Fatalf("POST after unlock want 200, got %d", w.Code)
	}
}

func TestTerraformHTTP_TaskAlias(t *testing.T) {
	f := newTerraformFixture(t)
	taskID := 77
	invID := f.inv.ID
	// 状态表通过 task_id 外键指向 task 表, 这里先临时关闭外键约束插入一条最小任务记录
	_, err := f.core.Sql().Exec("PRAGMA foreign_keys = OFF")
	mustNoError(t, err)
	createdTask, err := f.core.CreateTask(db.Task{
		TemplateID: 0, ProjectID: f.project.ID, Status: "success", Playbook: "",
	}, 0)
	mustNoError(t, err)
	taskID = createdTask.ID
	_, err = f.core.Sql().Exec("PRAGMA foreign_keys = ON")
	mustNoError(t, err)
	pool := &fakeTaskPool{byAlias: map[string]*tasksvc.TaskRunner{
		"taskalias0000001": {
			Task:      db.Task{ID: taskID, ProjectID: f.project.ID, InventoryID: &invID},
			Inventory: f.inv,
		},
	}}
	router := newTerraformRouter(f.ctrl, pool)
	url := "/api/terraform/taskalias0000001"

	// 任务别名不需要 Basic 认证
	w := tfRequest(router, "POST", url, `{"serial":10}`, false)
	if w.Code != http.StatusOK {
		t.Fatalf("task alias POST want 200, got %d: %s", w.Code, w.Body.String())
	}
	w = tfRequest(router, "GET", url, "", false)
	if w.Code != http.StatusOK || w.Body.String() != `{"serial":10}` {
		t.Fatalf("task alias GET want state, got %d: %q", w.Code, w.Body.String())
	}

	states, err := f.store.GetTerraformInventoryStates(f.project.ID, f.inv.ID, db.RetrieveQueryParams{Count: 1})
	mustNoError(t, err)
	if len(states) != 1 || states[0].TaskID == nil || *states[0].TaskID != taskID {
		t.Fatalf("state should be linked to task %d: %+v", taskID, states)
	}

	w = tfRequest(router, "GET", "/api/terraform/unknowntaskalias000", "", false)
	if w.Code != http.StatusNotFound {
		t.Fatalf("unknown alias want 404, got %d", w.Code)
	}
	// 任务别名同样支持锁
	w = tfRequest(router, "LOCK", url, `{"ID":"tlock"}`, false)
	if w.Code != http.StatusOK {
		t.Fatalf("LOCK on task alias want 200, got %d", w.Code)
	}
	w = tfRequest(router, "UNLOCK", url, `{"ID":"tlock"}`, false)
	if w.Code != http.StatusOK {
		t.Fatalf("UNLOCK on task alias want 200, got %d", w.Code)
	}
}

func newTerraformProjectRouter(f *terraformFixture) *mux.Router {
	ctrl := proprojects.NewTerraformInventoryController(f.store)
	router := mux.NewRouter()
	sub := router.PathPrefix("/api/project/{project_id}").Subrouter()
	sub.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r = helpers.SetContextValue(r, "project", f.project)
			r = helpers.SetContextValue(r, "inventory", f.inv)
			next.ServeHTTP(w, r)
		})
	})
	base := "/inventory/{inventory_id}/terraform"
	sub.HandleFunc(base+"/aliases", ctrl.GetTerraformInventoryAliases).Methods("GET")
	sub.HandleFunc(base+"/aliases", ctrl.AddTerraformInventoryAlias).Methods("POST")
	sub.HandleFunc(base+"/aliases/{alias_id}", ctrl.GetTerraformInventoryAlias).Methods("GET")
	sub.HandleFunc(base+"/aliases/{alias_id}", ctrl.DeleteTerraformInventoryAlias).Methods("DELETE")
	sub.HandleFunc(base+"/aliases/{alias_id}", ctrl.SetTerraformInventoryAliasAccessKey).Methods("PUT")
	sub.HandleFunc(base+"/states", ctrl.GetTerraformInventoryStates).Methods("GET")
	sub.HandleFunc(base+"/states/latest", ctrl.GetTerraformInventoryLatestState).Methods("GET")
	sub.HandleFunc(base+"/states/{state_id}", ctrl.GetTerraformInventoryState).Methods("GET")
	sub.HandleFunc(base+"/states/{state_id}", ctrl.DeleteTerraformInventoryState).Methods("DELETE")
	return router
}

func TestTerraformInventoryAPI_AliasesAndStates(t *testing.T) {
	f := newTerraformFixture(t)
	router := newTerraformProjectRouter(f)
	prefix := "/api/project/1/inventory/1/terraform"

	// 列表: 包含夹具里的别名, 返回 id 与 url
	w := tfRequest(router, "GET", prefix+"/aliases", "", false)
	if w.Code != http.StatusOK {
		t.Fatalf("GET aliases want 200, got %d: %s", w.Code, w.Body.String())
	}
	var aliases []proprojects.TerraformAliasPublic
	mustNoError(t, json.Unmarshal(w.Body.Bytes(), &aliases))
	if len(aliases) != 1 || aliases[0].ID != tfAlias || !strings.HasSuffix(aliases[0].URL, "/api/terraform/"+tfAlias) || aliases[0].AuthKeyID != f.key.ID {
		t.Fatalf("unexpected aliases: %+v", aliases)
	}

	// 创建别名: 只需 auth_key_id, 服务端生成随机 id
	w = tfRequest(router, "POST", prefix+"/aliases", `{"auth_key_id":`+itoa(f.key.ID)+`}`, false)
	if w.Code != http.StatusCreated {
		t.Fatalf("POST alias want 201, got %d: %s", w.Code, w.Body.String())
	}
	// 缺少 auth_key_id 被拒绝
	w = tfRequest(router, "POST", prefix+"/aliases", `{}`, false)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("POST alias without auth_key_id want 400, got %d", w.Code)
	}

	w = tfRequest(router, "GET", prefix+"/aliases", "", false)
	aliases = nil
	mustNoError(t, json.Unmarshal(w.Body.Bytes(), &aliases))
	if len(aliases) != 2 {
		t.Fatalf("want 2 aliases, got %d", len(aliases))
	}
	newID := ""
	for _, a := range aliases {
		if a.ID != tfAlias {
			newID = a.ID
		}
	}
	if newID == "" {
		t.Fatal("new alias not found in list")
	}

	w = tfRequest(router, "GET", prefix+"/aliases/"+newID, "", false)
	if w.Code != http.StatusOK {
		t.Fatalf("GET alias want 200, got %d", w.Code)
	}
	var one proprojects.TerraformAliasPublic
	mustNoError(t, json.Unmarshal(w.Body.Bytes(), &one))
	if one.ID != newID || one.AuthKeyID != f.key.ID || !strings.HasSuffix(one.URL, "/api/terraform/"+newID) {
		t.Fatalf("unexpected alias: %+v", one)
	}

	w = tfRequest(router, "PUT", prefix+"/aliases/"+newID, `{"auth_key_id":`+itoa(f.key.ID)+`}`, false)
	if w.Code != http.StatusOK {
		t.Fatalf("PUT alias want 200, got %d: %s", w.Code, w.Body.String())
	}

	w = tfRequest(router, "DELETE", prefix+"/aliases/"+newID, "", false)
	if w.Code != http.StatusNoContent {
		t.Fatalf("DELETE alias want 204, got %d", w.Code)
	}
	w = tfRequest(router, "GET", prefix+"/aliases/"+newID, "", false)
	if w.Code != http.StatusNotFound {
		t.Fatalf("deleted alias should be 404, got %d", w.Code)
	}

	// 状态接口: 初始没有状态
	w = tfRequest(router, "GET", prefix+"/states/latest", "", false)
	if w.Code != http.StatusNotFound {
		t.Fatalf("latest without states want 404, got %d", w.Code)
	}
	w = tfRequest(router, "GET", prefix+"/states", "", false)
	if w.Code != http.StatusOK || strings.TrimSpace(w.Body.String()) != "[]" {
		t.Fatalf("states should be empty array, got %d: %s", w.Code, w.Body.String())
	}

	s1, err := f.store.CreateTerraformInventoryState(db.TerraformInventoryState{ProjectID: f.project.ID, InventoryID: f.inv.ID, State: `{"serial":1}`})
	mustNoError(t, err)
	time.Sleep(5 * time.Millisecond)
	s2, err := f.store.CreateTerraformInventoryState(db.TerraformInventoryState{ProjectID: f.project.ID, InventoryID: f.inv.ID, State: `{"serial":2}`})
	mustNoError(t, err)

	w = tfRequest(router, "GET", prefix+"/states", "", false)
	var states []db.TerraformInventoryState
	mustNoError(t, json.Unmarshal(w.Body.Bytes(), &states))
	if len(states) != 2 || states[0].ID != s2.ID {
		t.Fatalf("unexpected states: %+v", states)
	}

	w = tfRequest(router, "GET", prefix+"/states/latest", "", false)
	var latest db.TerraformInventoryState
	mustNoError(t, json.Unmarshal(w.Body.Bytes(), &latest))
	if latest.ID != s2.ID || latest.State != `{"serial":2}` {
		t.Fatalf("unexpected latest: %+v", latest)
	}

	w = tfRequest(router, "GET", prefix+"/states/"+itoa(s1.ID), "", false)
	var gotState db.TerraformInventoryState
	mustNoError(t, json.Unmarshal(w.Body.Bytes(), &gotState))
	if gotState.ID != s1.ID || gotState.State != `{"serial":1}` {
		t.Fatalf("unexpected state: %+v", gotState)
	}

	w = tfRequest(router, "DELETE", prefix+"/states/"+itoa(s1.ID), "", false)
	if w.Code != http.StatusNoContent {
		t.Fatalf("DELETE state want 204, got %d", w.Code)
	}
	w = tfRequest(router, "GET", prefix+"/states/"+itoa(s1.ID), "", false)
	if w.Code != http.StatusNotFound {
		t.Fatalf("deleted state should be 404, got %d", w.Code)
	}
}

func itoa(n int) string {
	return strconv.Itoa(n)
}
