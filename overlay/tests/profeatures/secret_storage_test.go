package profeatures

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/semaphoreui/semaphore/db"
	coresql "github.com/semaphoreui/semaphore/db/sql"
	proserver "github.com/semaphoreui/semaphore/pro/services/server"
)

type fakeTokenDecryptor struct{ token string }

func (f fakeTokenDecryptor) DeserializeSecret(key *db.AccessKey) error {
	key.String = f.token
	return nil
}

type fakeVault struct {
	mu     sync.Mutex
	token  string
	data   map[string]string
	server *httptest.Server
}

func newFakeVault(t *testing.T, token string) *fakeVault {
	t.Helper()
	v := &fakeVault{token: token, data: map[string]string{}}
	mux := http.NewServeMux()
	checkAuth := func(w http.ResponseWriter, r *http.Request) bool {
		if r.Header.Get("X-Vault-Token") != v.token {
			w.WriteHeader(http.StatusForbidden)
			return false
		}
		return true
	}
	mux.HandleFunc("/v1/secret/data/", func(w http.ResponseWriter, r *http.Request) {
		if !checkAuth(w, r) {
			return
		}
		p := strings.TrimPrefix(r.URL.Path, "/v1/secret/data/")
		v.mu.Lock()
		defer v.mu.Unlock()
		switch r.Method {
		case http.MethodPost:
			var body struct {
				Data map[string]string `json:"data"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			v.data[p] = body.Data["value"]
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"data":{}}`))
		case http.MethodGet:
			val, ok := v.data[p]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{"data": map[string]string{"value": val}},
			})
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
	mux.HandleFunc("/v1/secret/metadata/", func(w http.ResponseWriter, r *http.Request) {
		if !checkAuth(w, r) {
			return
		}
		p := strings.TrimPrefix(r.URL.Path, "/v1/secret/metadata/")
		v.mu.Lock()
		defer v.mu.Unlock()
		if r.Method == http.MethodDelete {
			delete(v.data, strings.TrimSuffix(p, "/"))
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.Method == http.MethodGet && r.URL.Query().Get("list") == "true" {
			prefix := p
			if prefix != "" && !strings.HasSuffix(prefix, "/") {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			children := map[string]bool{}
			for key := range v.data {
				if !strings.HasPrefix(key, prefix) {
					continue
				}
				rest := strings.TrimPrefix(key, prefix)
				if idx := strings.Index(rest, "/"); idx >= 0 {
					children[rest[:idx+1]] = true
				} else {
					children[rest] = true
				}
			}
			keys := make([]string, 0, len(children))
			for k := range children {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"keys": keys}})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
	v.server = httptest.NewServer(mux)
	t.Cleanup(v.server.Close)
	return v
}

func (v *fakeVault) get(path string) (string, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	val, ok := v.data[path]
	return val, ok
}

func (v *fakeVault) set(path, value string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.data[path] = value
}

func (v *fakeVault) remove(path string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	delete(v.data, path)
}

func setupVaultStorage(t *testing.T) (*coresql.SqlDb, *fakeVault, db.Project, db.SecretStorage) {
	t.Helper()
	core := coresql.InitConfigCreateTestStore()
	vault := newFakeVault(t, "root-token")
	project, err := core.CreateProject(db.Project{Name: "p"})
	mustNoError(t, err)
	storage, err := core.CreateSecretStorage(db.SecretStorage{
		ProjectID: project.ID,
		Name:      "vault",
		Type:      db.SecretStorageTypeVault,
		Params:    db.MapStringAnyField{"url": vault.server.URL, "mount": "secret"},
	})
	mustNoError(t, err)
	cred := "encrypted-token"
	_, err = core.CreateAccessKey(db.AccessKey{
		Name: "vault-token", Type: db.AccessKeyString, ProjectID: &project.ID,
		Owner: db.AccessKeySecretStorage, StorageID: &storage.ID, Secret: &cred,
	})
	mustNoError(t, err)
	return core, vault, project, storage
}

func TestVaultAccessKeySerializer(t *testing.T) {
	core, vault, project, storage := setupVaultStorage(t)
	decryptor := fakeTokenDecryptor{"root-token"}
	d := proserver.NewVaultAccessKeyDeserializer(core, core, decryptor)

	sourceType := db.AccessKeySourceStorageVault
	path := "app/db"
	key := db.AccessKey{
		Name: "db", Type: db.AccessKeyLoginPassword, ProjectID: &project.ID,
		SourceStorageID: &storage.ID, SourceStorageType: &sourceType, SourceStorageKey: &path,
		LoginPassword: db.LoginPassword{Login: "u", Password: "p"},
	}
	mustNoError(t, d.SerializeSecret(&key))
	if key.Secret != nil {
		t.Fatal("secret must not stay in local storage after writing to vault")
	}
	want := `{"login":"u","password":"p"}`
	if got, ok := vault.get("app/db"); !ok || got != want {
		t.Fatalf("vault value mismatch: %q", got)
	}
	got, err := d.DeserializeSecret(&key)
	mustNoError(t, err)
	if got != want {
		t.Fatalf("deserialize mismatch: %q", got)
	}

	// 删除幂等
	mustNoError(t, d.DeleteSecret(&key))
	mustNoError(t, d.DeleteSecret(&key))
	if _, err = d.DeserializeSecret(&key); err == nil {
		t.Fatal("deleted secret should not be readable")
	}

	// 未指定路径时自动生成
	key2 := db.AccessKey{
		Name: "token", Type: db.AccessKeyString, ProjectID: &project.ID, String: "s3cr3t",
		SourceStorageID: &storage.ID, SourceStorageType: &sourceType,
	}
	mustNoError(t, d.SerializeSecret(&key2))
	if key2.SourceStorageKey == nil || !strings.HasPrefix(*key2.SourceStorageKey, "semaphore/") {
		t.Fatalf("auto path not generated: %v", key2.SourceStorageKey)
	}
	got, err = d.DeserializeSecret(&key2)
	mustNoError(t, err)
	if got != "s3cr3t" {
		t.Fatalf("round trip mismatch: %q", got)
	}
}

func TestSecretStorage_GetStoragesAndRequiresSecret(t *testing.T) {
	core, _, project, storage := setupVaultStorage(t)
	proserver.StorageRequiresSecret(storage)
	if !proserver.StorageRequiresSecret(storage) {
		t.Fatal("vault storage requires a secret")
	}
	awsRole := db.SecretStorage{Type: db.SecretStorageTypeAwsSm, Params: db.MapStringAnyField{"use_iam_role": true}}
	if proserver.StorageRequiresSecret(awsRole) {
		t.Fatal("aws_sm with iam role must not require a secret")
	}
	awsKey := db.SecretStorage{Type: db.SecretStorageTypeAwsSm, Params: db.MapStringAnyField{"use_iam_role": false}}
	if !proserver.StorageRequiresSecret(awsKey) {
		t.Fatal("aws_sm with access key requires a secret")
	}
	list, err := proserver.GetSecretStorages(core, project.ID)
	mustNoError(t, err)
	if len(list) != 1 || list[0].ID != storage.ID {
		t.Fatalf("unexpected storages: %+v", list)
	}
}

func TestSecretStorage_SyncProjectAndEnvironment(t *testing.T) {
	core, vault, project, storage := setupVaultStorage(t)
	vault.set("kv/app/a", "va")
	vault.set("kv/app/b", "vb")
	vault.set("kv/app/sub/c", "vc")
	vault.set("kv/other/x", "vx")
	decryptor := fakeTokenDecryptor{"root-token"}

	sync := db.SecretSync{
		ProjectID: project.ID, StorageID: storage.ID, SyncEnabled: true,
		Paths: []db.SecretSyncPath{{Path: "kv/app", Prefix: "pre_", Separator: "_"}},
	}
	mustNoError(t, proserver.SyncSecrets(sync, core, core, decryptor))

	keys, err := core.GetAccessKeys(project.ID, db.GetAccessKeyOptions{IgnoreOwner: true, SourceStorageID: &storage.ID}, db.RetrieveQueryParams{})
	mustNoError(t, err)
	// 排除密钥库自身凭据
	byName := map[string]db.AccessKey{}
	for _, k := range keys {
		if k.Owner == db.AccessKeySecretStorage {
			continue
		}
		byName[k.Name] = k
	}
	if len(byName) != 3 {
		t.Fatalf("want 3 synced keys, got %d: %+v", len(byName), byName)
	}
	a, ok := byName["pre_a"]
	if !ok || !a.Synchronized || a.SourceStorageKey == nil || *a.SourceStorageKey != "kv/app/a" {
		t.Fatalf("unexpected synced key: %+v", a)
	}
	if _, ok = byName["pre_sub_c"]; !ok {
		t.Fatalf("nested secret should be flattened with separator: %+v", byName)
	}

	// 远端删除一个密钥后再同步, 本地同步条目随之删除
	vault.remove("kv/app/b")
	mustNoError(t, proserver.SyncSecrets(sync, core, core, decryptor))
	keys, err = core.GetAccessKeys(project.ID, db.GetAccessKeyOptions{IgnoreOwner: true, SourceStorageID: &storage.ID}, db.RetrieveQueryParams{})
	mustNoError(t, err)
	for _, k := range keys {
		if k.Name == "pre_b" {
			t.Fatalf("stale synced key should be removed: %+v", k)
		}
	}

	// 环境级同步: 生成 env. 前缀的环境变量密钥
	env, err := core.CreateEnvironment(db.Environment{ProjectID: project.ID, Name: "prod", JSON: "{}", ENV: nil})
	mustNoError(t, err)
	envSync := db.SecretSync{
		ProjectID: project.ID, StorageID: storage.ID, EnvironmentID: &env.ID, SyncEnabled: true,
		Paths: []db.SecretSyncPath{{Path: "kv/app", Prefix: "MY_"}},
	}
	mustNoError(t, proserver.SyncSecrets(envSync, core, core, decryptor))
	envKeys, err := core.GetAccessKeys(project.ID, db.GetAccessKeyOptions{Owner: db.AccessKeyEnvironment, EnvironmentID: &env.ID}, db.RetrieveQueryParams{})
	mustNoError(t, err)
	if len(envKeys) != 2 {
		t.Fatalf("want 2 env synced keys, got %d", len(envKeys))
	}
	found := false
	for _, k := range envKeys {
		if k.Name == "env.MY_a" && k.Synchronized {
			found = true
		}
	}
	if !found {
		t.Fatalf("env.MY_a not found in %+v", envKeys)
	}
}
