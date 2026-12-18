package server

import (
	"bytes"
	"context"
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

// AzureKvStorageTokenDeserializer 解密密钥库自身的 Azure 客户端密钥。
type AzureKvStorageTokenDeserializer interface {
	DeserializeSecret(key *db.AccessKey) error
}

// AzureKvAccessKeyDeserializer 把 access key 的明文存放到 Azure Key Vault。
type AzureKvAccessKeyDeserializer struct {
	externalStorageDeserializer
}

func NewAzureKvAccessKeyDeserializer(
	accessKeyRepo db.AccessKeyManager,
	secretStorageRepo db.SecretStorageRepository,
	tokenDeserializer AzureKvStorageTokenDeserializer,
) *AzureKvAccessKeyDeserializer {
	return &AzureKvAccessKeyDeserializer{externalStorageDeserializer{
		accessKeyRepo:     accessKeyRepo,
		secretStorageRepo: secretStorageRepo,
		decryptor:         tokenDeserializer,
	}}
}

func (d *AzureKvAccessKeyDeserializer) DeleteSecret(key *db.AccessKey) error {
	return d.deleteSecret(key)
}

func (d *AzureKvAccessKeyDeserializer) SerializeSecret(key *db.AccessKey) error {
	return d.serialize(key)
}

func (d *AzureKvAccessKeyDeserializer) DeserializeSecret(key *db.AccessKey) (string, error) {
	return d.deserialize(key)
}

// ---------- Azure Key Vault 后端 ----------

type azureKvBackend struct {
	vaultURL     string
	tenantID     string
	clientID     string
	clientSecret string
	// authorityHost 是 Azure AD 登录端点, 默认 https://login.microsoftonline.com
	authorityHost string
	client        *http.Client

	mu     sync.Mutex
	token  string
	expiry time.Time
}

func newAzureKvBackend(storage db.SecretStorage, clientSecret string) (*azureKvBackend, error) {
	vaultURL := strings.TrimRight(storageParamString(storage, "vault_url"), "/")
	tenantID := storageParamString(storage, "tenant_id")
	clientID := storageParamString(storage, "client_id")
	if vaultURL == "" || tenantID == "" || clientID == "" {
		return nil, errors.New("azure vault_url, tenant_id and client_id are required")
	}
	if clientSecret == "" {
		return nil, errors.New("azure client secret is required")
	}
	authorityHost := strings.TrimRight(storageParamString(storage, "authority_host"), "/")
	if authorityHost == "" {
		authorityHost = "https://login.microsoftonline.com"
	}
	return &azureKvBackend{
		vaultURL:      vaultURL,
		tenantID:      tenantID,
		clientID:      clientID,
		clientSecret:  clientSecret,
		authorityHost: authorityHost,
		client:        &http.Client{Timeout: 30 * time.Second},
	}, nil
}

func (b *azureKvBackend) accessToken(ctx context.Context) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.token != "" && time.Now().Before(b.expiry) {
		return b.token, nil
	}
	form := url.Values{}
	form.Set("grant_type", "client_credentials")
	form.Set("client_id", b.clientID)
	form.Set("client_secret", b.clientSecret)
	form.Set("scope", "https://vault.azure.net/.default")
	tokenURL := b.authorityHost + "/" + url.PathEscape(b.tenantID) + "/oauth2/v2.0/token"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := b.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close() //nolint:errcheck
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("azure token request failed with status %d: %s", resp.StatusCode, shortBody(data))
	}
	var parsed struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if err = json.Unmarshal(data, &parsed); err != nil {
		return "", fmt.Errorf("invalid azure token response: %w", err)
	}
	if parsed.AccessToken == "" {
		return "", errors.New("azure token response has no access_token")
	}
	b.token = parsed.AccessToken
	b.expiry = time.Now().Add(time.Duration(parsed.ExpiresIn)*time.Second - 60*time.Second)
	return b.token, nil
}

// azureSecretName 把任意路径转换成 Azure Key Vault 允许的密钥名 (字母数字与连字符)。
func azureSecretName(path string) string {
	var sb strings.Builder
	for _, r := range strings.Trim(path, "/") {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			sb.WriteRune(r)
		default:
			sb.WriteRune('-')
		}
	}
	name := strings.Trim(sb.String(), "-")
	if len(name) > 127 {
		name = name[:127]
	}
	return name
}

func (b *azureKvBackend) do(ctx context.Context, method string, requestURL string, body []byte) (int, []byte, error) {
	token, err := b.accessToken(ctx)
	if err != nil {
		return 0, nil, err
	}
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, requestURL, reader)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := b.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close() //nolint:errcheck
	data, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	return resp.StatusCode, data, err
}

func (b *azureKvBackend) Get(ctx context.Context, path string) (string, error) {
	name := azureSecretName(path)
	if name == "" {
		return "", fmt.Errorf("invalid azure secret name for path '%s'", path)
	}
	status, data, err := b.do(ctx, http.MethodGet, b.vaultURL+"/secrets/"+url.PathEscape(name)+"?api-version=7.4", nil)
	if err != nil {
		return "", err
	}
	if status == http.StatusNotFound {
		return "", fmt.Errorf("secret '%s' not found in Azure Key Vault", path)
	}
	if status != http.StatusOK {
		return "", fmt.Errorf("azure key vault returned status %d: %s", status, shortBody(data))
	}
	var parsed struct {
		Value string `json:"value"`
	}
	if err = json.Unmarshal(data, &parsed); err != nil {
		return "", fmt.Errorf("invalid azure secret response: %w", err)
	}
	return parsed.Value, nil
}

func (b *azureKvBackend) Set(ctx context.Context, path string, value string) error {
	name := azureSecretName(path)
	if name == "" {
		return fmt.Errorf("invalid azure secret name for path '%s'", path)
	}
	body, err := json.Marshal(map[string]any{"value": value})
	if err != nil {
		return err
	}
	status, data, err := b.do(ctx, http.MethodPut, b.vaultURL+"/secrets/"+url.PathEscape(name)+"?api-version=7.4", body)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("azure key vault write failed with status %d: %s", status, shortBody(data))
	}
	return nil
}

func (b *azureKvBackend) Delete(ctx context.Context, path string) error {
	name := azureSecretName(path)
	if name == "" {
		return nil
	}
	status, data, err := b.do(ctx, http.MethodDelete, b.vaultURL+"/secrets/"+url.PathEscape(name)+"?api-version=7.4", nil)
	if err != nil {
		return err
	}
	if status == http.StatusOK || status == http.StatusNoContent || status == http.StatusNotFound {
		return nil
	}
	return fmt.Errorf("azure key vault delete failed with status %d: %s", status, shortBody(data))
}

func (b *azureKvBackend) List(ctx context.Context, path string) ([]string, error) {
	prefix := azureSecretName(path)
	next := b.vaultURL + "/secrets?api-version=7.4&maxresults=25"
	var names []string
	for next != "" {
		status, data, err := b.do(ctx, http.MethodGet, next, nil)
		if err != nil {
			return nil, err
		}
		if status != http.StatusOK {
			return nil, fmt.Errorf("azure key vault list failed with status %d: %s", status, shortBody(data))
		}
		var parsed struct {
			Value []struct {
				ID string `json:"id"`
			} `json:"value"`
			NextLink string `json:"nextLink"`
		}
		if err = json.Unmarshal(data, &parsed); err != nil {
			return nil, fmt.Errorf("invalid azure list response: %w", err)
		}
		for _, item := range parsed.Value {
			u, err := url.Parse(item.ID)
			if err != nil {
				continue
			}
			parts := strings.Split(strings.Trim(u.Path, "/"), "/")
			if len(parts) == 0 {
				continue
			}
			name := parts[len(parts)-1]
			if prefix != "" {
				if !strings.HasPrefix(name, prefix+"-") && name != prefix {
					continue
				}
				name = strings.TrimPrefix(name, prefix)
				name = strings.TrimPrefix(name, "-")
				if name == "" {
					continue
				}
			}
			names = append(names, name)
		}
		next = parsed.NextLink
	}
	return names, nil
}
