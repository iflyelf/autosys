package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/semaphoreui/semaphore/db"
)

// DvlsStorageTokenDeserializer 解密密钥库自身的 Devolutions Server 应用密钥。
type DvlsStorageTokenDeserializer interface {
	DeserializeSecret(key *db.AccessKey) error
}

// DvlsAccessKeyDeserializer 把 access key 的明文存放到 Devolutions Server (DVLS) 的凭据条目中。
type DvlsAccessKeyDeserializer struct {
	externalStorageDeserializer
}

func NewDvlsAccessKeyDeserializer(
	accessKeyRepo db.AccessKeyManager,
	secretStorageRepo db.SecretStorageRepository,
	tokenDeserializer VaultStorageTokenDeserializer,
) *DvlsAccessKeyDeserializer {
	return &DvlsAccessKeyDeserializer{externalStorageDeserializer{
		accessKeyRepo:     accessKeyRepo,
		secretStorageRepo: secretStorageRepo,
		decryptor:         tokenDeserializer,
	}}
}

func (d *DvlsAccessKeyDeserializer) DeleteSecret(key *db.AccessKey) error {
	return d.deleteSecret(key)
}

func (d *DvlsAccessKeyDeserializer) SerializeSecret(key *db.AccessKey) error {
	return d.serialize(key)
}

func (d *DvlsAccessKeyDeserializer) DeserializeSecret(key *db.AccessKey) (string, error) {
	return d.deserialize(key)
}

// ---------- Devolutions Server 后端 ----------

type dvlsBackend struct {
	baseURL   string
	vaultID   string
	appKey    string
	appSecret string
	client    *http.Client

	mu    sync.Mutex
	token string
}

type dvlsEntry struct {
	ID      string         `json:"id"`
	Name    string         `json:"name"`
	Path    string         `json:"path"`
	Type    string         `json:"type"`
	SubType string         `json:"subType"`
	Data    map[string]any `json:"data"`
}

func newDvlsBackend(storage db.SecretStorage, appSecret string) (*dvlsBackend, error) {
	base := strings.TrimRight(storageParamString(storage, "url"), "/")
	vaultID := storageParamString(storage, "vault_id")
	appKey := storageParamString(storage, "app_key")
	if base == "" || vaultID == "" || appKey == "" {
		return nil, errors.New("dvls url, vault_id and app_key are required")
	}
	if appSecret == "" {
		return nil, errors.New("dvls app secret is required")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if storageParamBool(storage, "insecure_tls") {
		transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // 用户显式选择跳过证书校验
	}
	return &dvlsBackend{
		baseURL:   base,
		vaultID:   vaultID,
		appKey:    appKey,
		appSecret: appSecret,
		client:    &http.Client{Timeout: 30 * time.Second, Transport: transport},
	}, nil
}

func (b *dvlsBackend) login(ctx context.Context) (string, error) {
	body, err := json.Marshal(map[string]string{"appKey": b.appKey, "appSecret": b.appSecret})
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.baseURL+"/api/v1/login", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := b.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close() //nolint:errcheck
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("dvls login failed with status %d: %s", resp.StatusCode, shortBody(data))
	}
	var parsed struct {
		TokenID string `json:"tokenId"`
	}
	if err = json.Unmarshal(data, &parsed); err != nil || parsed.TokenID == "" {
		return "", errors.New("dvls login response has no tokenId")
	}
	return parsed.TokenID, nil
}

func (b *dvlsBackend) session(ctx context.Context, refresh bool) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.token != "" && !refresh {
		return b.token, nil
	}
	token, err := b.login(ctx)
	if err != nil {
		return "", err
	}
	b.token = token
	return token, nil
}

func (b *dvlsBackend) do(ctx context.Context, method string, apiPath string, body []byte, out any) (int, []byte, error) {
	for attempt := 0; attempt < 2; attempt++ {
		token, err := b.session(ctx, attempt > 0)
		if err != nil {
			return 0, nil, err
		}
		var reader io.Reader
		if body != nil {
			reader = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, b.baseURL+"/api/v1"+apiPath, reader)
		if err != nil {
			return 0, nil, err
		}
		req.Header.Set("tokenId", token)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := b.client.Do(req)
		if err != nil {
			return 0, nil, err
		}
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
		_ = resp.Body.Close()
		if readErr != nil {
			return resp.StatusCode, nil, readErr
		}
		if resp.StatusCode == http.StatusUnauthorized && attempt == 0 {
			continue
		}
		if resp.StatusCode >= 300 {
			return resp.StatusCode, data, fmt.Errorf("dvls %s %s failed with status %d: %s", method, apiPath, resp.StatusCode, shortBody(data))
		}
		if out != nil && len(data) > 0 {
			if err = json.Unmarshal(data, out); err != nil {
				return resp.StatusCode, data, err
			}
		}
		return resp.StatusCode, data, nil
	}
	return 0, nil, errors.New("dvls request failed after re-authentication")
}

func dvlsNormalizePath(p string) string {
	p = strings.ReplaceAll(p, "\\", "/")
	p = strings.Trim(p, "/")
	for strings.Contains(p, "//") {
		p = strings.ReplaceAll(p, "//", "/")
	}
	return p
}

// splitSecretPath 把 "folder/sub/name" 拆成目录与条目名。
func splitSecretPath(p string) (folder string, name string) {
	p = dvlsNormalizePath(p)
	if idx := strings.LastIndex(p, "/"); idx >= 0 {
		return p[:idx], p[idx+1:]
	}
	return "", p
}

// findEntry 按目录 + 名称查找条目。
func (b *dvlsBackend) findEntry(ctx context.Context, fullPath string) (*dvlsEntry, error) {
	folder, name := splitSecretPath(fullPath)
	if name == "" {
		return nil, errors.New("dvls entry name is required")
	}
	const pageSize = 100
	for page := 1; page <= 100; page++ {
		query := url.Values{}
		query.Set("path", folder)
		query.Set("exactPath", "true")
		query.Set("name", name)
		query.Set("pageNumber", fmt.Sprintf("%d", page))
		query.Set("pageSize", fmt.Sprintf("%d", pageSize))
		var parsed struct {
			Data       []dvlsEntry `json:"data"`
			TotalCount int         `json:"totalCount"`
		}
		_, _, err := b.do(ctx, http.MethodGet, "/vault/"+url.PathEscape(b.vaultID)+"/entry?"+query.Encode(), nil, &parsed)
		if err != nil {
			return nil, err
		}
		for i := range parsed.Data {
			entry := parsed.Data[i]
			if entry.Name == name && dvlsNormalizePath(entry.Path) == folder {
				return &entry, nil
			}
		}
		if len(parsed.Data) < pageSize || page*pageSize >= parsed.TotalCount {
			break
		}
	}
	return nil, nil
}

func (b *dvlsBackend) Get(ctx context.Context, path string) (string, error) {
	entry, err := b.findEntry(ctx, path)
	if err != nil {
		return "", err
	}
	if entry == nil {
		return "", fmt.Errorf("secret '%s' not found in Devolutions Server", path)
	}
	entryURL := "/vault/" + url.PathEscape(b.vaultID) + "/entry/" + url.PathEscape(entry.ID)
	// 优先只取 password 字段的原始值
	_, data, err := b.do(ctx, http.MethodGet, entryURL+"?property=password", nil, nil)
	if err == nil && len(data) > 0 && !json.Valid(data) {
		return string(data), nil
	}
	// 回退: 读取完整条目并取 data.password
	var full dvlsEntry
	if _, _, err = b.do(ctx, http.MethodGet, entryURL, nil, &full); err != nil {
		return "", err
	}
	if v, ok := full.Data["password"].(string); ok {
		return v, nil
	}
	for _, v := range full.Data {
		if s, ok := v.(string); ok {
			return s, nil
		}
	}
	return "", fmt.Errorf("secret '%s' has no readable value in Devolutions Server", path)
}

func (b *dvlsBackend) Set(ctx context.Context, path string, value string) error {
	entry, err := b.findEntry(ctx, path)
	if err != nil {
		return err
	}
	if entry != nil {
		body, err := json.Marshal(map[string]any{"data": map[string]any{"password": value}})
		if err != nil {
			return err
		}
		_, _, err = b.do(ctx, http.MethodPatch, "/vault/"+url.PathEscape(b.vaultID)+"/entry/"+url.PathEscape(entry.ID), body, nil)
		return err
	}
	folder, name := splitSecretPath(path)
	body, err := json.Marshal(map[string]any{
		"type":    "Credential",
		"subType": "Default",
		"name":    name,
		"path":    folder,
		"data":    map[string]any{"password": value},
	})
	if err != nil {
		return err
	}
	_, _, err = b.do(ctx, http.MethodPost, "/vault/"+url.PathEscape(b.vaultID)+"/entry", body, nil)
	return err
}

func (b *dvlsBackend) Delete(ctx context.Context, path string) error {
	entry, err := b.findEntry(ctx, path)
	if err != nil {
		return err
	}
	if entry == nil {
		return nil
	}
	_, _, err = b.do(ctx, http.MethodDelete, "/vault/"+url.PathEscape(b.vaultID)+"/entry/"+url.PathEscape(entry.ID), nil, nil)
	if err != nil && strings.Contains(err.Error(), "status 404") {
		return nil
	}
	return err
}

func (b *dvlsBackend) List(ctx context.Context, path string) ([]string, error) {
	folder := dvlsNormalizePath(path)
	const pageSize = 100
	var names []string
	for page := 1; page <= 100; page++ {
		query := url.Values{}
		query.Set("path", folder)
		query.Set("exactPath", "true")
		query.Set("pageNumber", fmt.Sprintf("%d", page))
		query.Set("pageSize", fmt.Sprintf("%d", pageSize))
		var parsed struct {
			Data       []dvlsEntry `json:"data"`
			TotalCount int         `json:"totalCount"`
		}
		_, _, err := b.do(ctx, http.MethodGet, "/vault/"+url.PathEscape(b.vaultID)+"/entry?"+query.Encode(), nil, &parsed)
		if err != nil {
			return nil, err
		}
		for _, entry := range parsed.Data {
			if entry.Type == "Folder" || strings.EqualFold(entry.SubType, "Folder") {
				names = append(names, entry.Name+"/")
				continue
			}
			names = append(names, entry.Name)
		}
		if len(parsed.Data) < pageSize || page*pageSize >= parsed.TotalCount {
			break
		}
	}
	return names, nil
}
