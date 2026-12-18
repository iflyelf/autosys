package server

import (
	"context"
	"errors"
	"strings"

	"github.com/semaphoreui/semaphore/db"
	log "github.com/sirupsen/logrus"
)

// GetSecretStorages 列出项目的密钥库 (存储层已填充同步状态等字段)。
func GetSecretStorages(repo db.SecretStorageRepository, projectID int) (storages []db.SecretStorage, err error) {
	storages, err = repo.GetSecretStorages(projectID)
	if storages == nil {
		storages = make([]db.SecretStorage, 0)
	}
	return storages, err
}

// StorageRequiresSecret 报告该密钥库是否需要保存访问凭据。
// AWS Secrets Manager 勾选 "Use IAM Role / Instance Profile" 时不需要在 Semaphore 中保存凭据。
func StorageRequiresSecret(storage db.SecretStorage) bool {
	if storage.Type == db.SecretStorageTypeAwsSm && storageParamBool(storage, "use_iam_role") {
		return false
	}
	return true
}

// syncTarget 描述同步结果要写入的位置: 项目密钥 (环境变量为空) 或某个变量组的密钥。
type syncTarget struct {
	projectID   int
	environment *int
	owner       db.AccessKeyOwner
	// namePrefix 是同步生成的 access key 名称前缀 (变量组环境变量为 "env.")
	namePrefix string
}

func sourceStorageTypeFor(storage db.SecretStorage) db.AccessKeySourceStorageType {
	// 所有外部密钥库统一使用 "vault" 作为来源类型, 具体后端由 storage.type 决定。
	return db.AccessKeySourceStorageVault
}

// SyncSecrets 把密钥库中配置路径下的密钥同步为项目的 access key (存储级同步)
// 或变量组的环境变量 (环境级同步)。同步生成的条目带有 Synchronized 标记, 远端删除后会随之删除。
func SyncSecrets(
	sync db.SecretSync,
	storageRepo db.SecretStorageRepository,
	accessKeyRepo db.AccessKeyManager,
	decryptor DvlsStorageTokenDeserializer,
) error {
	storage, err := storageRepo.GetSecretStorage(sync.ProjectID, sync.StorageID)
	if err != nil {
		return err
	}
	token := ""
	if StorageRequiresSecret(storage) {
		keys, err := accessKeyRepo.GetAccessKeys(sync.ProjectID, db.GetAccessKeyOptions{
			Owner:     db.AccessKeySecretStorage,
			StorageID: &storage.ID,
		}, db.RetrieveQueryParams{})
		if err != nil {
			return err
		}
		if len(keys) == 0 {
			return errors.New("secret storage credential not found")
		}
		key := keys[0]
		if decryptor != nil {
			if err = decryptor.DeserializeSecret(&key); err != nil {
				return err
			}
		}
		token = key.String
	}
	backend, err := newSecretBackend(storage, token)
	if err != nil {
		return err
	}
	ctx := context.Background()

	// 收集远端密钥: 本地名称 -> 远端完整路径
	desired := make(map[string]string)
	for _, sp := range sync.Paths {
		base := strings.Trim(sp.Path, "/")
		paths, err := listSecretsRecursive(ctx, backend, base)
		if err != nil {
			return err
		}
		for _, full := range paths {
			rel := full
			if base != "" {
				rel = strings.TrimPrefix(full, base+"/")
			}
			if sp.Separator != "" {
				rel = strings.ReplaceAll(rel, "/", sp.Separator)
			}
			name := sp.Prefix + rel
			if name == "" {
				continue
			}
			desired[name] = full
		}
	}

	target := syncTarget{projectID: sync.ProjectID}
	if sync.EnvironmentID != nil {
		target.environment = sync.EnvironmentID
		target.owner = db.AccessKeyEnvironment
		target.namePrefix = string(db.EnvironmentSecretEnv) + "."
	}

	return applySecretSync(sync, storage, target, desired, accessKeyRepo)
}

func applySecretSync(
	sync db.SecretSync,
	storage db.SecretStorage,
	target syncTarget,
	desired map[string]string,
	accessKeyRepo db.AccessKeyManager,
) error {
	options := db.GetAccessKeyOptions{
		IgnoreOwner:     true,
		SourceStorageID: &storage.ID,
	}
	if target.environment != nil {
		options.EnvironmentID = target.environment
	}
	existing, err := accessKeyRepo.GetAccessKeys(target.projectID, options, db.RetrieveQueryParams{})
	if err != nil {
		return err
	}

	sourceType := sourceStorageTypeFor(storage)
	existingByName := make(map[string]db.AccessKey)
	for _, key := range existing {
		if !key.Synchronized {
			continue
		}
		// 只处理本同步目标范围内的条目
		if target.environment == nil && key.EnvironmentID != nil {
			continue
		}
		if target.environment != nil && (key.EnvironmentID == nil || *key.EnvironmentID != *target.environment) {
			continue
		}
		existingByName[key.Name] = key
	}

	// 新增或更新
	for name, fullPath := range desired {
		keyName := target.namePrefix + name
		path := fullPath
		if old, ok := existingByName[keyName]; ok {
			delete(existingByName, keyName)
			if old.SourceStorageKey != nil && *old.SourceStorageKey == path {
				continue
			}
			old.SourceStorageKey = &path
			old.OverrideSecret = true
			old.IgnorePlain = true
			old.Type = db.AccessKeyString
			old.Secret = nil
			if err = accessKeyRepo.UpdateAccessKey(old); err != nil {
				return err
			}
			continue
		}
		projectID := target.projectID
		newKey := db.AccessKey{
			Name:              keyName,
			Type:              db.AccessKeyString,
			ProjectID:         &projectID,
			Owner:             target.owner,
			EnvironmentID:     target.environment,
			SourceStorageID:   &storage.ID,
			SourceStorageKey:  &path,
			SourceStorageType: &sourceType,
			Synchronized:      true,
			IgnorePlain:       true,
		}
		if _, err = accessKeyRepo.CreateAccessKey(newKey); err != nil {
			return err
		}
	}

	// 删除远端已不存在的同步条目
	for _, stale := range existingByName {
		if err = accessKeyRepo.DeleteAccessKey(target.projectID, stale.ID); err != nil && !errors.Is(err, db.ErrNotFound) {
			return err
		}
	}

	log.WithFields(log.Fields{
		"project_id":     sync.ProjectID,
		"storage_id":     sync.StorageID,
		"environment_id": sync.EnvironmentID,
		"synced":         len(desired),
		"removed":        len(existingByName),
	}).Debug("secret storage sync finished")
	return nil
}
