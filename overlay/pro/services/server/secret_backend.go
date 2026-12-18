package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pkg/random"
)

// secretBackend 抽象一个外部密钥库的读写能力。
// 所有 access key 的明文 (字符串, 或 JSON 形式的 login_password / ssh 结构) 都作为字符串值存取。
type secretBackend interface {
	Get(ctx context.Context, path string) (string, error)
	Set(ctx context.Context, path string, value string) error
	Delete(ctx context.Context, path string) error
	// List 列出 path 下的直接子项, 子目录以 "/" 结尾 (与 Vault LIST 语义一致)
	List(ctx context.Context, path string) ([]string, error)
}

// storageTokenDeserializer 由加密服务实现, 用于解密密钥库自身的访问凭据。
type storageTokenDeserializer interface {
	DeserializeSecret(key *db.AccessKey) error
}

// externalStorageDeserializer 是外部密钥库序列化器的公共部分:
// 根据 access key 的 SourceStorageID 找到密钥库并构造对应的后端。
type externalStorageDeserializer struct {
	accessKeyRepo     db.AccessKeyManager
	secretStorageRepo db.SecretStorageRepository
	decryptor         storageTokenDeserializer
}

func storageParamString(storage db.SecretStorage, name string) string {
	if storage.Params == nil {
		return ""
	}
	if v, ok := storage.Params[name]; ok {
		if s, ok := v.(string); ok {
			return strings.TrimSpace(s)
		}
	}
	return ""
}

func storageParamBool(storage db.SecretStorage, name string) bool {
	if storage.Params == nil {
		return false
	}
	if v, ok := storage.Params[name]; ok {
		if b, ok := v.(bool); ok {
			return b
		}
	}
	return false
}

// storageCredential 返回密钥库自身的凭据 (owner=AccessKeySecretStorage 的 access key)。
func (d *externalStorageDeserializer) storageCredential(projectID int, storageID int) (string, error) {
	keys, err := d.accessKeyRepo.GetAccessKeys(projectID, db.GetAccessKeyOptions{
		Owner:     db.AccessKeySecretStorage,
		StorageID: &storageID,
	}, db.RetrieveQueryParams{})
	if err != nil {
		return "", err
	}
	if len(keys) == 0 {
		return "", errors.New("secret storage credential not found")
	}
	key := keys[0]
	if d.decryptor != nil {
		if err = d.decryptor.DeserializeSecret(&key); err != nil {
			return "", err
		}
	}
	return key.String, nil
}

// backendFor 根据 key 引用的密钥库构造后端。
func (d *externalStorageDeserializer) backendFor(key *db.AccessKey) (secretBackend, error) {
	if key.ProjectID == nil || key.SourceStorageID == nil {
		return nil, errors.New("secret storage is required for this key")
	}
	storage, err := d.secretStorageRepo.GetSecretStorage(*key.ProjectID, *key.SourceStorageID)
	if err != nil {
		return nil, err
	}
	token := ""
	if StorageRequiresSecret(storage) {
		token, err = d.storageCredential(*key.ProjectID, storage.ID)
		if err != nil {
			return nil, err
		}
	}
	return newSecretBackend(storage, token)
}

// encodeAccessKeySecret 把 access key 的明文字段编码为存储字符串 (与本地序列化器一致)。
func encodeAccessKeySecret(key *db.AccessKey) (string, error) {
	switch key.Type {
	case db.AccessKeyString:
		return key.String, nil
	case db.AccessKeySSH:
		if key.SshKey.PrivateKey == "" {
			if key.SshKey.Login != "" || key.SshKey.Passphrase != "" {
				return "", errors.New("invalid ssh key")
			}
			return "", nil
		}
		data, err := json.Marshal(key.SshKey)
		return string(data), err
	case db.AccessKeyLoginPassword:
		if key.LoginPassword.Password == "" {
			if key.LoginPassword.Login != "" {
				return "", errors.New("invalid password key")
			}
			return "", nil
		}
		data, err := json.Marshal(key.LoginPassword)
		return string(data), err
	case db.AccessKeyNone:
		return "", nil
	default:
		return "", errors.New("invalid access token type")
	}
}

func (d *externalStorageDeserializer) serialize(key *db.AccessKey) error {
	value, err := encodeAccessKeySecret(key)
	if err != nil {
		return err
	}
	backend, err := d.backendFor(key)
	if err != nil {
		return err
	}
	path := ""
	if key.SourceStorageKey != nil {
		path = strings.TrimSpace(*key.SourceStorageKey)
	}
	if path == "" {
		if key.ProjectID == nil {
			return errors.New("project is required for this key")
		}
		path = fmt.Sprintf("semaphore/%d/%s", *key.ProjectID, random.String(16))
		key.SourceStorageKey = &path
	}
	if err = backend.Set(context.Background(), path, value); err != nil {
		return err
	}
	// 外部密钥库保存后, 本地不再保留密文
	key.Secret = nil
	return nil
}

func (d *externalStorageDeserializer) deserialize(key *db.AccessKey) (string, error) {
	if key.SourceStorageKey == nil || strings.TrimSpace(*key.SourceStorageKey) == "" {
		return "", errors.New("source storage key is required")
	}
	backend, err := d.backendFor(key)
	if err != nil {
		return "", err
	}
	return backend.Get(context.Background(), *key.SourceStorageKey)
}

func (d *externalStorageDeserializer) deleteSecret(key *db.AccessKey) error {
	if key.SourceStorageKey == nil || strings.TrimSpace(*key.SourceStorageKey) == "" {
		return nil
	}
	backend, err := d.backendFor(key)
	if err != nil {
		return err
	}
	return backend.Delete(context.Background(), *key.SourceStorageKey)
}

// newSecretBackend 按密钥库类型构造后端实现。
func newSecretBackend(storage db.SecretStorage, token string) (secretBackend, error) {
	switch storage.Type {
	case db.SecretStorageTypeVault, db.SecretStorageTypeOpenBao:
		return newVaultBackend(storage, token)
	case db.SecretStorageTypeAwsSm:
		return newAwsSmBackend(storage, token)
	case db.SecretStorageTypeAzureKv:
		return newAzureKvBackend(storage, token)
	case db.SecretStorageTypeDvls:
		return newDvlsBackend(storage, token)
	default:
		return nil, fmt.Errorf("unsupported secret storage type '%s'", storage.Type)
	}
}

// ListStorageSecrets 递归列出密钥库中 path 下的全部密钥路径 (相对根部的完整路径)。
func ListStorageSecrets(ctx context.Context, storage db.SecretStorage, credential string, path string) ([]string, error) {
	backend, err := newSecretBackend(storage, credential)
	if err != nil {
		return nil, err
	}
	return listSecretsRecursive(ctx, backend, path)
}

// listSecretsRecursive 递归列出 path 下的全部密钥路径 (相对根部的完整路径)。
func listSecretsRecursive(ctx context.Context, backend secretBackend, path string) ([]string, error) {
	path = strings.Trim(path, "/")
	entries, err := backend.List(ctx, path)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, entry := range entries {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		if strings.HasSuffix(entry, "/") {
			child := entry
			if path != "" {
				child = path + "/" + entry
			}
			sub, err := listSecretsRecursive(ctx, backend, child)
			if err != nil {
				return nil, err
			}
			out = append(out, sub...)
			continue
		}
		full := entry
		if path != "" {
			full = path + "/" + entry
		}
		out = append(out, full)
	}
	return out, nil
}
