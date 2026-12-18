package server

import (
	"strings"

	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	"github.com/semaphoreui/semaphore/util"
)

// RoleSyncServiceImpl 在登录时把用户在 IdP 中的组同步为项目角色映射结果。
type RoleSyncServiceImpl struct {
	mappings db.RoleMappingStore
}

func NewRoleSyncService(mappings db.RoleMappingStore) pro_interfaces.RoleSyncService {
	return &RoleSyncServiceImpl{mappings: mappings}
}

// groupsClaimName 返回 OIDC provider 配置中声明的组 claim 名称, 未配置时使用默认值 "groups"。
func groupsClaimName(provider string) string {
	if util.Config != nil && util.Config.OidcProviders != nil {
		if p, ok := util.Config.OidcProviders[provider]; ok && strings.TrimSpace(p.GroupsClaim) != "" {
			return strings.TrimSpace(p.GroupsClaim)
		}
	}
	return "groups"
}

// extractGroups 把 claim 值转成组列表; 类型不合法时返回 ErrGroupsClaim。
func extractGroups(value any) ([]string, error) {
	switch v := value.(type) {
	case nil:
		return []string{}, nil
	case []string:
		return v, nil
	case []any:
		groups := make([]string, 0, len(v))
		for _, item := range v {
			s, ok := item.(string)
			if !ok {
				return nil, pro_interfaces.ErrGroupsClaim
			}
			groups = append(groups, s)
		}
		return groups, nil
	case string:
		if strings.TrimSpace(v) == "" {
			return []string{}, nil
		}
		// 部分 IdP 把多组拼成一个空格分隔的字符串
		return strings.Fields(v), nil
	default:
		return nil, pro_interfaces.ErrGroupsClaim
	}
}

// SyncLoginRoles 从 OIDC 登录 claims 中读取组并同步映射角色。
// claims 中没有组 claim 时不做任何变更 (provider 可能未下发组信息)。
func (s *RoleSyncServiceImpl) SyncLoginRoles(userID int, provider string, claims map[string]any) ([]db.MappedRole, []db.MappedRole, error) {
	value, ok := claims[groupsClaimName(provider)]
	if !ok {
		return nil, nil, nil
	}
	groups, err := extractGroups(value)
	if err != nil {
		return nil, nil, err
	}
	return s.SyncGroupRoles(userID, provider, groups)
}

// SyncGroupRoles 让用户的映射角色与其组列表一致。
// groups 为 nil 表示 provider 不读取组信息, 不做变更; 空列表表示移除该 provider 的全部映射角色。
func (s *RoleSyncServiceImpl) SyncGroupRoles(userID int, provider string, groups []string) ([]db.MappedRole, []db.MappedRole, error) {
	if groups == nil {
		return nil, nil, nil
	}
	if s.mappings == nil {
		return nil, nil, nil
	}
	return s.mappings.SyncMappedRoles(userID, provider, groups)
}
