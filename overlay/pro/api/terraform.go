package api

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/mux"
	"github.com/semaphoreui/semaphore/api/helpers"
	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pro/pkg/features"
	tasksvc "github.com/semaphoreui/semaphore/services/tasks"
	"github.com/semaphoreui/semaphore/services/server"
)

// maxTerraformStateSize 是一次状态提交的最大字节数 (32 MiB)。
const maxTerraformStateSize = 32 << 20

// terraformLockTTL 是锁在无心跳情况下的最长存活时间, 避免任务异常退出后工作区被永久锁住。
const terraformLockTTL = 30 * time.Minute

const terraformAccessContextKey = "terraform_access"

// terraformAccess 是经过中间件校验后放入请求上下文的访问信息。
type terraformAccess struct {
	ProjectID   int
	InventoryID int
	// TaskID 仅当请求来自正在运行的任务 (内部别名) 时非空
	TaskID *int
}

// TerraformController 实现 Terraform/OpenTofu HTTP backend 协议:
// GET 读取最新状态, POST 保存新状态, LOCK / UNLOCK 管理状态锁。
type TerraformController struct {
	encryptionServices server.AccessKeyEncryptionService
	terraformRepo      db.TerraformStore
	keyRepo            db.AccessKeyManager
}

func NewTerraformController(
	encryptionServices server.AccessKeyEncryptionService,
	terraformRepo db.TerraformStore,
	keyRepo db.AccessKeyManager,
) *TerraformController {
	return &TerraformController{
		encryptionServices: encryptionServices,
		terraformRepo:      terraformRepo,
		keyRepo:            keyRepo,
	}
}

// TerraformInventoryAliasMiddleware 解析 /api/terraform/{alias} 中的别名并校验访问权限。
// 别名有两类:
//  1. 持久化的工作区别名 (在 UI 中创建), 使用关联的 login_password 密钥做 HTTP Basic 认证;
//  2. 运行中任务的临时别名 (随机 32 位, 仅任务进程通过 TF_HTTP_ADDRESS 得知), 无需额外认证,
//     任务产生的状态会关联到该任务的 task_id。
func (c *TerraformController) TerraformInventoryAliasMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !features.Enabled("terraform_backend") {
			helpers.WriteErrorStatus(w, "Terraform HTTP backend 功能未启用", http.StatusForbidden)
			return
		}
		alias := mux.Vars(r)["alias"]
		if alias == "" {
			helpers.WriteErrorStatus(w, "alias is required", http.StatusNotFound)
			return
		}

		// 1) 持久化别名
		rec, err := c.terraformRepo.GetTerraformInventoryAliasByAlias(alias)
		if err == nil {
			if !c.authenticateAlias(w, r, rec) {
				return
			}
			access := terraformAccess{ProjectID: rec.ProjectID, InventoryID: rec.InventoryID}
			next.ServeHTTP(w, helpers.SetContextValue(r, terraformAccessContextKey, access))
			return
		}
		if !errors.Is(err, db.ErrNotFound) {
			helpers.WriteError(w, err)
			return
		}

		// 2) 任务临时别名
		access, ok := c.resolveTaskAlias(r, alias)
		if !ok {
			helpers.WriteErrorStatus(w, "alias not found", http.StatusNotFound)
			return
		}
		next.ServeHTTP(w, helpers.SetContextValue(r, terraformAccessContextKey, access))
	})
}

// taskAliasResolver 是任务池里按别名查找运行中任务的那部分能力, *tasksvc.TaskPool 实现了它。
type taskAliasResolver interface {
	GetTaskByAlias(alias string) *tasksvc.TaskRunner
}

func (c *TerraformController) resolveTaskAlias(r *http.Request, alias string) (terraformAccess, bool) {
	raw := helpers.GetFromContext(r, "task_pool")
	if raw == nil {
		return terraformAccess{}, false
	}
	pool, ok := raw.(taskAliasResolver)
	if !ok || pool == nil {
		return terraformAccess{}, false
	}
	runner := pool.GetTaskByAlias(alias)
	if runner == nil {
		return terraformAccess{}, false
	}
	projectID := runner.Task.ProjectID
	if projectID == 0 {
		projectID = runner.Template.ProjectID
	}
	inventoryID := runner.Inventory.ID
	if inventoryID == 0 && runner.Task.InventoryID != nil {
		inventoryID = *runner.Task.InventoryID
	}
	if inventoryID == 0 && runner.Template.InventoryID != nil {
		inventoryID = *runner.Template.InventoryID
	}
	if projectID == 0 || inventoryID == 0 {
		return terraformAccess{}, false
	}
	taskID := runner.Task.ID
	return terraformAccess{ProjectID: projectID, InventoryID: inventoryID, TaskID: &taskID}, true
}

// authenticateAlias 使用别名关联的 login_password 密钥校验 Basic 认证。
func (c *TerraformController) authenticateAlias(w http.ResponseWriter, r *http.Request, rec db.TerraformInventoryAlias) bool {
	key, err := c.keyRepo.GetAccessKey(rec.ProjectID, rec.AuthKeyID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			helpers.WriteErrorStatus(w, "alias credentials not found", http.StatusUnauthorized)
			return false
		}
		helpers.WriteError(w, err)
		return false
	}
	if c.encryptionServices != nil {
		if err = c.encryptionServices.DeserializeSecret(&key); err != nil {
			helpers.WriteErrorStatus(w, "cannot decrypt alias credentials", http.StatusInternalServerError)
			return false
		}
	}
	if key.Type != db.AccessKeyLoginPassword {
		helpers.WriteErrorStatus(w, "alias requires a login/password access key", http.StatusForbidden)
		return false
	}
	login, password, ok := r.BasicAuth()
	loginOK := subtle.ConstantTimeCompare([]byte(login), []byte(key.LoginPassword.Login)) == 1
	passwordOK := subtle.ConstantTimeCompare([]byte(password), []byte(key.LoginPassword.Password)) == 1
	if !ok || !loginOK || !passwordOK {
		w.Header().Set("WWW-Authenticate", `Basic realm="terraform"`)
		helpers.WriteErrorStatus(w, "authentication required", http.StatusUnauthorized)
		return false
	}
	return true
}

func terraformAccessFromContext(r *http.Request) (terraformAccess, bool) {
	access, ok := helpers.GetFromContext(r, terraformAccessContextKey).(terraformAccess)
	return access, ok
}

// ---------- 状态锁 ----------

// terraformLock 是 Terraform HTTP backend 协议里 LOCK 请求的 JSON 结构。
type terraformLock struct {
	ID        string `json:"ID"`
	Operation string `json:"Operation,omitempty"`
	Info      string `json:"Info,omitempty"`
	Who       string `json:"Who,omitempty"`
	Version   string `json:"Version,omitempty"`
	Created   string `json:"Created,omitempty"`
	Path      string `json:"Path,omitempty"`

	acquired time.Time
}

type terraformLockManager struct {
	mu    sync.Mutex
	locks map[string]terraformLock
}

var terraformLocks = &terraformLockManager{locks: map[string]terraformLock{}}

func terraformLockKey(access terraformAccess) string {
	return fmt.Sprintf("%d/%d", access.ProjectID, access.InventoryID)
}

// acquire 尝试获取工作区锁; 已被他人持有时返回当前锁与 false。
func (m *terraformLockManager) acquire(key string, lock terraformLock) (terraformLock, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	if existing, ok := m.locks[key]; ok && now.Sub(existing.acquired) < terraformLockTTL {
		return existing, false
	}
	lock.acquired = now
	m.locks[key] = lock
	return lock, true
}

func (m *terraformLockManager) release(key string, lockID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	existing, ok := m.locks[key]
	if !ok || (lockID != "" && existing.ID != lockID) {
		// 过期锁直接清理
		if ok && time.Since(existing.acquired) >= terraformLockTTL {
			delete(m.locks, key)
		}
		return false
	}
	delete(m.locks, key)
	return true
}

func (m *terraformLockManager) current(key string) (terraformLock, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	existing, ok := m.locks[key]
	if !ok {
		return terraformLock{}, false
	}
	if time.Since(existing.acquired) >= terraformLockTTL {
		delete(m.locks, key)
		return terraformLock{}, false
	}
	return existing, true
}

func writeTerraformLockConflict(w http.ResponseWriter, lock terraformLock) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusLocked)
	_ = json.NewEncoder(w).Encode(lock)
}

// checkTerraformLock 校验本次状态操作是否由锁持有者发起 (Terraform 持有锁时会在查询参数带上 ID)。
func checkTerraformLock(w http.ResponseWriter, r *http.Request, access terraformAccess) bool {
	lock, held := terraformLocks.current(terraformLockKey(access))
	if !held {
		return true
	}
	if r.URL.Query().Get("ID") == lock.ID {
		return true
	}
	writeTerraformLockConflict(w, lock)
	return false
}

// ---------- HTTP backend 协议处理 ----------

// GetTerraformState 返回工作区最新的状态文件内容。
func (c *TerraformController) GetTerraformState(w http.ResponseWriter, r *http.Request) {
	access, ok := terraformAccessFromContext(r)
	if !ok {
		helpers.WriteErrorStatus(w, "alias is required", http.StatusNotFound)
		return
	}
	states, err := c.terraformRepo.GetTerraformInventoryStates(access.ProjectID, access.InventoryID, db.RetrieveQueryParams{Count: 1})
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	if len(states) == 0 {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, states[0].State)
}

// AddTerraformState 保存一次新的状态提交 (作为状态历史的新记录)。
func (c *TerraformController) AddTerraformState(w http.ResponseWriter, r *http.Request) {
	access, ok := terraformAccessFromContext(r)
	if !ok {
		helpers.WriteErrorStatus(w, "alias is required", http.StatusNotFound)
		return
	}
	if !checkTerraformLock(w, r, access) {
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxTerraformStateSize+1))
	if err != nil {
		helpers.WriteErrorStatus(w, "cannot read state", http.StatusBadRequest)
		return
	}
	if len(body) > maxTerraformStateSize {
		helpers.WriteErrorStatus(w, "state is too large", http.StatusRequestEntityTooLarge)
		return
	}
	if len(strings.TrimSpace(string(body))) == 0 || !json.Valid(body) {
		helpers.WriteErrorStatus(w, "state is not valid JSON", http.StatusBadRequest)
		return
	}
	_, err = c.terraformRepo.CreateTerraformInventoryState(db.TerraformInventoryState{
		ProjectID:   access.ProjectID,
		InventoryID: access.InventoryID,
		TaskID:      access.TaskID,
		State:       string(body),
		Created:     time.Now().UTC(),
	})
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, `{}`)
}

func decodeTerraformLock(r *http.Request) (terraformLock, error) {
	var lock terraformLock
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return lock, err
	}
	if len(strings.TrimSpace(string(body))) == 0 {
		return lock, errors.New("empty lock body")
	}
	if err = json.Unmarshal(body, &lock); err != nil {
		return lock, err
	}
	if lock.ID == "" {
		return lock, errors.New("lock ID is required")
	}
	return lock, nil
}

// LockTerraformState 获取工作区状态锁; 已被锁定时返回 423 + 当前锁信息。
func (c *TerraformController) LockTerraformState(w http.ResponseWriter, r *http.Request) {
	access, ok := terraformAccessFromContext(r)
	if !ok {
		helpers.WriteErrorStatus(w, "alias is required", http.StatusNotFound)
		return
	}
	lock, err := decodeTerraformLock(r)
	if err != nil {
		helpers.WriteErrorStatus(w, err.Error(), http.StatusBadRequest)
		return
	}
	existing, acquired := terraformLocks.acquire(terraformLockKey(access), lock)
	if !acquired {
		writeTerraformLockConflict(w, existing)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(acquired)
}

// UnlockTerraformState 释放工作区状态锁 (只有锁 ID 匹配才释放)。
func (c *TerraformController) UnlockTerraformState(w http.ResponseWriter, r *http.Request) {
	access, ok := terraformAccessFromContext(r)
	if !ok {
		helpers.WriteErrorStatus(w, "alias is required", http.StatusNotFound)
		return
	}
	lock, err := decodeTerraformLock(r)
	if err != nil {
		helpers.WriteErrorStatus(w, err.Error(), http.StatusBadRequest)
		return
	}
	if !terraformLocks.release(terraformLockKey(access), lock.ID) {
		helpers.WriteErrorStatus(w, "lock does not exist or is held by another ID", http.StatusConflict)
		return
	}
	w.WriteHeader(http.StatusOK)
}
