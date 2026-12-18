package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/semaphoreui/semaphore/db"
)

// VaultStorageTokenDeserializer 解密密钥库自身的 token (由加密服务实现)。
type VaultStorageTokenDeserializer interface {
	DeserializeSecret(key *db.AccessKey) error
}

// VaultAccessKeyDeserializer 把 access key 的明文存放到 HashiCorp Vault / OpenBao (KV v2, 兼容 KV v1)。
type VaultAccessKeyDeserializer struct {
	externalStorageDeserializer
}

func NewVaultAccessKeyDeserializer(
	accessKeyRepo db.AccessKeyManager,
	secretStorageRepo db.SecretStorageRepository,
	tokenDeserializer VaultStorageTokenDeserializer,
) *VaultAccessKeyDeserializer {
	return &VaultAccessKeyDeserializer{externalStorageDeserializer{
		accessKeyRepo:     accessKeyRepo,
		secretStorageRepo: secretStorageRepo,
		decryptor:         tokenDeserializer,
	}}
}

func (d *VaultAccessKeyDeserializer) DeleteSecret(key *db.AccessKey) error {
	return d.deleteSecret(key)
}

func (d *VaultAccessKeyDeserializer) SerializeSecret(key *db.AccessKey) error {
	return d.serialize(key)
}

func (d *VaultAccessKeyDeserializer) DeserializeSecret(key *db.AccessKey) (string, error) {
	return d.deserialize(key)
}

// ---------- Vault / OpenBao 后端 ----------

type vaultBackend struct {
	baseURL   string
	token     string
	mount     string
	namespace string
	client    *http.Client
}

func newVaultBackend(storage db.SecretStorage, token string) (*vaultBackend, error) {
	base := strings.TrimRight(storageParamString(storage, "url"), "/")
	if base == "" {
		return nil, errors.New("vault server url is required")
	}
	mount := strings.Trim(storageParamString(storage, "mount"), "/")
	if mount == "" {
		mount = "secret"
	}
	return &vaultBackend{
		baseURL:   base,
		token:     token,
		mount:     mount,
		namespace: storageParamString(storage, "namespace"),
		client:    &http.Client{Timeout: 30 * time.Second},
	}, nil
}

func (b *vaultBackend) do(ctx context.Context, method string, apiPath string, body []byte) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, b.baseURL+apiPath, reader)
	if err != nil {
		return 0, nil, err
	}
	if b.token != "" {
		req.Header.Set("X-Vault-Token", b.token)
	}
	if b.namespace != "" {
		req.Header.Set("X-Vault-Namespace", b.namespace)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := b.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close() //nolint:errcheck
	data, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, data, nil
}

// vaultExtractValue 从 KV v2 (data.data) 或 KV v1 (data) 响应中取出存放的值。
func vaultExtractValue(body []byte) (string, error) {
	var resp struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return "", fmt.Errorf("invalid vault response: %w", err)
	}
	raw := resp.Data
	// KV v2: {"data": {...}, "metadata": {...}}
	var v2 struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &v2); err == nil && len(v2.Data) > 0 {
		raw = v2.Data
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		return "", fmt.Errorf("invalid vault secret data: %w", err)
	}
	if value, ok := fields["value"].(string); ok {
		return value, nil
	}
	encoded, err := json.Marshal(fields)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func (b *vaultBackend) Get(ctx context.Context, path string) (string, error) {
	p := strings.Trim(path, "/")
	status, data, err := b.do(ctx, http.MethodGet, "/v1/"+b.mount+"/data/"+p, nil)
	if err != nil {
		return "", err
	}
	if status == http.StatusOK {
		return vaultExtractValue(data)
	}
	if status == http.StatusNotFound {
		// 回退 KV v1
		status, data, err = b.do(ctx, http.MethodGet, "/v1/"+b.mount+"/"+p, nil)
		if err != nil {
			return "", err
		}
		if status == http.StatusOK {
			return vaultExtractValue(data)
		}
	}
	if status == http.StatusNotFound {
		return "", fmt.Errorf("secret '%s' not found in vault", path)
	}
	return "", fmt.Errorf("vault returned status %d: %s", status, shortBody(data))
}

func (b *vaultBackend) Set(ctx context.Context, path string, value string) error {
	p := strings.Trim(path, "/")
	body, err := json.Marshal(map[string]any{"data": map[string]any{"value": value}})
	if err != nil {
		return err
	}
	status, data, err := b.do(ctx, http.MethodPost, "/v1/"+b.mount+"/data/"+p, body)
	if err != nil {
		return err
	}
	if status == http.StatusOK || status == http.StatusNoContent {
		return nil
	}
	if status == http.StatusNotFound {
		// 回退 KV v1: body 直接是 secret 字段
		v1Body, err := json.Marshal(map[string]any{"value": value})
		if err != nil {
			return err
		}
		status, data, err = b.do(ctx, http.MethodPost, "/v1/"+b.mount+"/"+p, v1Body)
		if err != nil {
			return err
		}
		if status == http.StatusOK || status == http.StatusNoContent {
			return nil
		}
	}
	return fmt.Errorf("vault write failed with status %d: %s", status, shortBody(data))
}

func (b *vaultBackend) Delete(ctx context.Context, path string) error {
	p := strings.Trim(path, "/")
	status, data, err := b.do(ctx, http.MethodDelete, "/v1/"+b.mount+"/metadata/"+p, nil)
	if err != nil {
		return err
	}
	if status == http.StatusOK || status == http.StatusNoContent || status == http.StatusNotFound {
		return nil
	}
	if status == http.StatusMethodNotAllowed || status == http.StatusBadRequest {
		// KV v1 删除路径
		status, data, err = b.do(ctx, http.MethodDelete, "/v1/"+b.mount+"/"+p, nil)
		if err != nil {
			return err
		}
		if status == http.StatusOK || status == http.StatusNoContent || status == http.StatusNotFound {
			return nil
		}
	}
	return fmt.Errorf("vault delete failed with status %d: %s", status, shortBody(data))
}

func (b *vaultBackend) List(ctx context.Context, path string) ([]string, error) {
	p := strings.Trim(path, "/")
	v2Path := "/v1/" + b.mount + "/metadata/"
	if p != "" {
		v2Path += p + "/"
	}
	status, data, err := b.do(ctx, http.MethodGet, v2Path+"?list=true", nil)
	if err != nil {
		return nil, err
	}
	if status == http.StatusNotFound {
		// 回退 KV v1
		v1Path := "/v1/" + b.mount + "/"
		if p != "" {
			v1Path += p + "/"
		}
		status, data, err = b.do(ctx, http.MethodGet, v1Path+"?list=true", nil)
		if err != nil {
			return nil, err
		}
	}
	if status == http.StatusNotFound {
		return nil, nil
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("vault list failed with status %d: %s", status, shortBody(data))
	}
	var resp struct {
		Data struct {
			Keys []string `json:"keys"`
		} `json:"data"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("invalid vault list response: %w", err)
	}
	return resp.Data.Keys, nil
}

func shortBody(data []byte) string {
	s := strings.TrimSpace(string(data))
	if len(s) > 300 {
		s = s[:300] + "..."
	}
	return s
}
