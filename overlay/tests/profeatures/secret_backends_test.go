package profeatures

import (
	"context"
	"encoding/json"
	"fmt"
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

func createStorageWithCredential(t *testing.T, core *coresql.SqlDb, projectID int, storageType db.SecretStorageType, params db.MapStringAnyField) db.SecretStorage {
	t.Helper()
	storage, err := core.CreateSecretStorage(db.SecretStorage{ProjectID: projectID, Name: string(storageType), Type: storageType, Params: params})
	mustNoError(t, err)
	cred := "encrypted-credential"
	_, err = core.CreateAccessKey(db.AccessKey{
		Name: "storage-cred", Type: db.AccessKeyString, ProjectID: &projectID,
		Owner: db.AccessKeySecretStorage, StorageID: &storage.ID, Secret: &cred,
	})
	mustNoError(t, err)
	return storage
}

// ---------- AWS Secrets Manager ----------

type fakeAwsSm struct {
	mu     sync.Mutex
	data   map[string]string
	server *httptest.Server
	sawSig bool
}

func newFakeAwsSm(t *testing.T) *fakeAwsSm {
	t.Helper()
	f := &fakeAwsSm{data: map[string]string{}}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=AKID/") {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Header.Get("X-Amz-Date") != "" {
			f.mu.Lock()
			f.sawSig = true
			f.mu.Unlock()
		}
		action := strings.TrimPrefix(r.Header.Get("X-Amz-Target"), "secretsmanager.")
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.mu.Lock()
		defer f.mu.Unlock()
		notFound := func() {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"__type":"ResourceNotFoundException","message":"not found"}`))
		}
		switch action {
		case "GetSecretValue":
			id, _ := body["SecretId"].(string)
			val, ok := f.data[id]
			if !ok {
				notFound()
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"SecretString": val})
		case "PutSecretValue":
			id, _ := body["SecretId"].(string)
			if _, ok := f.data[id]; !ok {
				notFound()
				return
			}
			f.data[id], _ = body["SecretString"].(string)
			_, _ = w.Write([]byte(`{}`))
		case "CreateSecret":
			name, _ := body["Name"].(string)
			f.data[name], _ = body["SecretString"].(string)
			_ = json.NewEncoder(w).Encode(map[string]any{"Name": name})
		case "DeleteSecret":
			id, _ := body["SecretId"].(string)
			if _, ok := f.data[id]; !ok {
				notFound()
				return
			}
			delete(f.data, id)
			_, _ = w.Write([]byte(`{}`))
		case "ListSecrets":
			var prefix string
			if filters, ok := body["Filters"].([]any); ok && len(filters) > 0 {
				if m, ok := filters[0].(map[string]any); ok {
					if values, ok := m["Values"].([]any); ok && len(values) > 0 {
						prefix, _ = values[0].(string)
					}
				}
			}
			var list []map[string]string
			for name := range f.data {
				if strings.HasPrefix(name, prefix) {
					list = append(list, map[string]string{"Name": name})
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"SecretList": list})
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(f.server.Close)
	return f
}

func TestAwsSmAccessKeySerializer(t *testing.T) {
	core := coresql.InitConfigCreateTestStore()
	aws := newFakeAwsSm(t)
	project, err := core.CreateProject(db.Project{Name: "p"})
	mustNoError(t, err)
	storage := createStorageWithCredential(t, core, project.ID, db.SecretStorageTypeAwsSm, db.MapStringAnyField{
		"region": "us-east-1", "endpoint_url": aws.server.URL, "access_key_id": "AKID", "use_iam_role": false,
	})
	d := proserver.NewAwsSmAccessKeyDeserializer(core, core, fakeTokenDecryptor{"SECRETKEY"})
	sourceType := db.AccessKeySourceStorageVault
	path := "app/aws-db"
	key := db.AccessKey{
		Name: "aws-db", Type: db.AccessKeyString, ProjectID: &project.ID, String: "top-secret",
		SourceStorageID: &storage.ID, SourceStorageType: &sourceType, SourceStorageKey: &path,
	}
	mustNoError(t, d.SerializeSecret(&key))
	if key.Secret != nil {
		t.Fatal("secret must not stay locally")
	}
	if aws.data["app/aws-db"] != "top-secret" {
		t.Fatalf("aws value mismatch: %q", aws.data["app/aws-db"])
	}
	got, err := d.DeserializeSecret(&key)
	mustNoError(t, err)
	if got != "top-secret" {
		t.Fatalf("deserialize mismatch: %q", got)
	}
	mustNoError(t, d.DeleteSecret(&key))
	if _, ok := aws.data["app/aws-db"]; ok {
		t.Fatal("secret should be deleted from AWS")
	}
	if _, err = d.DeserializeSecret(&key); err == nil {
		t.Fatal("deleted secret should not be readable")
	}
	// 写一个尚不存在的密钥走 CreateSecret 分支
	path2 := "app/new-secret"
	key2 := key
	key2.SourceStorageKey = &path2
	key2.String = "fresh"
	mustNoError(t, d.SerializeSecret(&key2))
	if aws.data["app/new-secret"] != "fresh" {
		t.Fatalf("create branch failed: %q", aws.data["app/new-secret"])
	}
	if !aws.sawSig {
		t.Fatal("request was not signed")
	}
}

// ---------- Azure Key Vault ----------

type fakeAzure struct {
	mu     sync.Mutex
	data   map[string]string
	server *httptest.Server
}

func newFakeAzure(t *testing.T) *fakeAzure {
	t.Helper()
	f := &fakeAzure{data: map[string]string{}}
	mux := http.NewServeMux()
	mux.HandleFunc("/tenant-1/oauth2/v2.0/token", func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if r.Form.Get("client_id") != "client" || r.Form.Get("client_secret") != "client-secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "azure-token", "expires_in": 3600})
	})
	mux.HandleFunc("/secrets", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer azure-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		var list []map[string]string
		for name := range f.data {
			list = append(list, map[string]string{"id": "https://vault/secrets/" + name})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"value": list})
	})
	mux.HandleFunc("/secrets/", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer azure-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		name := strings.TrimPrefix(r.URL.Path, "/secrets/")
		f.mu.Lock()
		defer f.mu.Unlock()
		switch r.Method {
		case http.MethodPut:
			var body struct {
				Value string `json:"value"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			f.data[name] = body.Value
			_ = json.NewEncoder(w).Encode(map[string]any{"value": body.Value})
		case http.MethodGet:
			val, ok := f.data[name]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"value": val})
		case http.MethodDelete:
			delete(f.data, name)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	return f
}

func TestAzureKvAccessKeySerializer(t *testing.T) {
	core := coresql.InitConfigCreateTestStore()
	azure := newFakeAzure(t)
	project, err := core.CreateProject(db.Project{Name: "p"})
	mustNoError(t, err)
	storage := createStorageWithCredential(t, core, project.ID, db.SecretStorageTypeAzureKv, db.MapStringAnyField{
		"vault_url": azure.server.URL, "tenant_id": "tenant-1", "client_id": "client",
		"authority_host": azure.server.URL,
	})
	d := proserver.NewAzureKvAccessKeyDeserializer(core, core, fakeTokenDecryptor{"client-secret"})
	sourceType := db.AccessKeySourceStorageVault
	path := "app/azure-db"
	key := db.AccessKey{
		Name: "azure-db", Type: db.AccessKeyLoginPassword, ProjectID: &project.ID,
		LoginPassword:  db.LoginPassword{Login: "u", Password: "p"},
		SourceStorageID: &storage.ID, SourceStorageType: &sourceType, SourceStorageKey: &path,
	}
	mustNoError(t, d.SerializeSecret(&key))
	want := `{"login":"u","password":"p"}`
	if azure.data["app-azure-db"] != want {
		t.Fatalf("azure value mismatch: %v", azure.data)
	}
	got, err := d.DeserializeSecret(&key)
	mustNoError(t, err)
	if got != want {
		t.Fatalf("deserialize mismatch: %q", got)
	}
	mustNoError(t, d.DeleteSecret(&key))
	if len(azure.data) != 0 {
		t.Fatalf("azure secret should be deleted: %v", azure.data)
	}
	// 列表按名称前缀返回相对名称
	azure.data["app-x"] = "1"
	azure.data["app-y"] = "2"
	azure.data["other-z"] = "3"
	keys, err := proserver.ListStorageSecrets(context.Background(), storage, "client-secret", "app")
	mustNoError(t, err)
	sort.Strings(keys)
	if strings.Join(keys, ",") != "app/x,app/y" {
		t.Fatalf("unexpected azure list: %v", keys)
	}
}

// ---------- Devolutions Server ----------

type fakeDvlsEntry struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Path    string `json:"path"`
	Type    string `json:"type"`
	SubType string `json:"subType"`
	Data    map[string]string `json:"data"`
}

type fakeDvls struct {
	mu      sync.Mutex
	entries map[string]*fakeDvlsEntry
	seq     int
	server  *httptest.Server
}

func newFakeDvls(t *testing.T) *fakeDvls {
	t.Helper()
	f := &fakeDvls{entries: map[string]*fakeDvlsEntry{}}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/login", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			AppKey    string `json:"appKey"`
			AppSecret string `json:"appSecret"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.AppKey != "app-key" || body.AppSecret != "app-secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"tokenId": "dvls-token"})
	})
	mux.HandleFunc("/api/v1/vault/vault-1/entry", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("tokenId") != "dvls-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		switch r.Method {
		case http.MethodGet:
			path := r.URL.Query().Get("path")
			nameFilter := r.URL.Query().Get("name")
			var list []*fakeDvlsEntry
			for _, e := range f.entries {
				if e.Path != path || (nameFilter != "" && !strings.Contains(e.Name, nameFilter)) {
					continue
				}
				cp := *e
				cp.Data = nil
				list = append(list, &cp)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"data": list, "totalCount": len(list)})
		case http.MethodPost:
			var body fakeDvlsEntry
			_ = json.NewDecoder(r.Body).Decode(&body)
			f.seq++
			body.ID = fmt.Sprintf("entry-%d", f.seq)
			cp := body
			f.entries[body.ID] = &cp
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": body.ID})
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
	mux.HandleFunc("/api/v1/vault/vault-1/entry/", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("tokenId") != "dvls-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		id := strings.TrimPrefix(r.URL.Path, "/api/v1/vault/vault-1/entry/")
		f.mu.Lock()
		defer f.mu.Unlock()
		entry, ok := f.entries[id]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		switch r.Method {
		case http.MethodGet:
			if r.URL.Query().Get("property") == "password" {
				_, _ = w.Write([]byte(entry.Data["password"]))
				return
			}
			_ = json.NewEncoder(w).Encode(entry)
		case http.MethodPatch:
			var body struct {
				Data map[string]string `json:"data"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			for k, v := range body.Data {
				entry.Data[k] = v
			}
			w.WriteHeader(http.StatusOK)
		case http.MethodDelete:
			delete(f.entries, id)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	return f
}

func TestDvlsAccessKeySerializer(t *testing.T) {
	core := coresql.InitConfigCreateTestStore()
	dvls := newFakeDvls(t)
	project, err := core.CreateProject(db.Project{Name: "p"})
	mustNoError(t, err)
	storage := createStorageWithCredential(t, core, project.ID, db.SecretStorageTypeDvls, db.MapStringAnyField{
		"url": dvls.server.URL, "vault_id": "vault-1", "app_key": "app-key",
	})
	d := proserver.NewDvlsAccessKeyDeserializer(core, core, fakeTokenDecryptor{"app-secret"})
	sourceType := db.AccessKeySourceStorageVault
	path := "folder/db"
	key := db.AccessKey{
		Name: "db", Type: db.AccessKeyString, ProjectID: &project.ID, String: "first",
		SourceStorageID: &storage.ID, SourceStorageType: &sourceType, SourceStorageKey: &path,
	}
	mustNoError(t, d.SerializeSecret(&key))
	if len(dvls.entries) != 1 {
		t.Fatalf("entry not created: %d", len(dvls.entries))
	}
	got, err := d.DeserializeSecret(&key)
	mustNoError(t, err)
	if got != "first" {
		t.Fatalf("dvls read mismatch: %q", got)
	}

	// 再次写入应更新已有条目
	key.String = "second"
	mustNoError(t, d.SerializeSecret(&key))
	if len(dvls.entries) != 1 {
		t.Fatalf("update must not create duplicate entry: %d", len(dvls.entries))
	}
	got, err = d.DeserializeSecret(&key)
	mustNoError(t, err)
	if got != "second" {
		t.Fatalf("dvls update mismatch: %q", got)
	}

	// 列表
	keys, err := proserver.ListStorageSecrets(context.Background(), storage, "app-secret", "folder")
	mustNoError(t, err)
	if len(keys) != 1 || keys[0] != "folder/db" {
		t.Fatalf("unexpected dvls list: %v", keys)
	}

	mustNoError(t, d.DeleteSecret(&key))
	if len(dvls.entries) != 0 {
		t.Fatalf("entry should be deleted: %d", len(dvls.entries))
	}
	// 删除不存在的条目是幂等的
	mustNoError(t, d.DeleteSecret(&key))
}
