package profeatures

import (
	"errors"
	"reflect"
	"testing"

	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	proserver "github.com/semaphoreui/semaphore/pro/services/server"
	"github.com/semaphoreui/semaphore/util"
)

type fakeMappingStore struct {
	called   bool
	provider string
	groups   []string
}

func (f *fakeMappingStore) GetRoleMappings() ([]db.RoleMapping, error) { return nil, nil }
func (f *fakeMappingStore) CreateRoleMapping(m db.RoleMapping) (db.RoleMapping, error) {
	return m, nil
}
func (f *fakeMappingStore) DeleteRoleMapping(id int) (db.RoleMapping, []db.MappedRole, error) {
	return db.RoleMapping{}, nil, nil
}
func (f *fakeMappingStore) SyncMappedRoles(userID int, provider string, groups []string) ([]db.MappedRole, []db.MappedRole, error) {
	f.called, f.provider, f.groups = true, provider, groups
	return []db.MappedRole{{Provider: provider}}, nil, nil
}

func TestRoleSync_LoginRoles(t *testing.T) {
	prev := util.Config
	t.Cleanup(func() { util.Config = prev })
	util.Config = &util.ConfigType{
		OidcProviders: map[string]util.OidcProvider{
			"okta": {GroupsClaim: "roles"},
		},
	}

	t.Run("缺少组 claim 时不改变映射", func(t *testing.T) {
		store := &fakeMappingStore{}
		svc := proserver.NewRoleSyncService(store)
		_, _, err := svc.SyncLoginRoles(1, "oidc", map[string]any{"sub": "x"})
		mustNoError(t, err)
		if store.called {
			t.Fatal("SyncMappedRoles must not be called when the claim is absent")
		}
	})

	t.Run("数组形式的组", func(t *testing.T) {
		store := &fakeMappingStore{}
		svc := proserver.NewRoleSyncService(store)
		added, removed, err := svc.SyncLoginRoles(1, "oidc", map[string]any{"groups": []any{"devs", "ops"}})
		mustNoError(t, err)
		if !store.called || store.provider != "oidc" {
			t.Fatalf("expected sync call, got %+v", store)
		}
		if !reflect.DeepEqual(store.groups, []string{"devs", "ops"}) {
			t.Fatalf("unexpected groups: %v", store.groups)
		}
		if len(added) != 1 || len(removed) != 0 {
			t.Fatalf("unexpected diff: %d/%d", len(added), len(removed))
		}
	})

	t.Run("空数组会移除全部映射角色", func(t *testing.T) {
		store := &fakeMappingStore{}
		svc := proserver.NewRoleSyncService(store)
		_, _, err := svc.SyncLoginRoles(1, "oidc", map[string]any{"groups": []any{}})
		mustNoError(t, err)
		if !store.called || store.groups == nil || len(store.groups) != 0 {
			t.Fatalf("expected sync with empty non-nil groups, got %+v", store)
		}
	})

	t.Run("字符串形式的组", func(t *testing.T) {
		store := &fakeMappingStore{}
		svc := proserver.NewRoleSyncService(store)
		_, _, err := svc.SyncLoginRoles(1, "oidc", map[string]any{"groups": "devs ops"})
		mustNoError(t, err)
		if !reflect.DeepEqual(store.groups, []string{"devs", "ops"}) {
			t.Fatalf("unexpected groups: %v", store.groups)
		}
	})

	t.Run("组 claim 类型非法时返回 ErrGroupsClaim", func(t *testing.T) {
		store := &fakeMappingStore{}
		svc := proserver.NewRoleSyncService(store)
		_, _, err := svc.SyncLoginRoles(1, "oidc", map[string]any{"groups": 42})
		if !errors.Is(err, pro_interfaces.ErrGroupsClaim) {
			t.Fatalf("want ErrGroupsClaim, got %v", err)
		}
		if store.called {
			t.Fatal("SyncMappedRoles must not be called on malformed claim")
		}
	})

	t.Run("provider 配置的 groups_claim", func(t *testing.T) {
		store := &fakeMappingStore{}
		svc := proserver.NewRoleSyncService(store)
		_, _, err := svc.SyncLoginRoles(1, "okta", map[string]any{"roles": []any{"admins"}, "groups": []any{"ignored"}})
		mustNoError(t, err)
		if !reflect.DeepEqual(store.groups, []string{"admins"}) {
			t.Fatalf("expected configured claim, got %v", store.groups)
		}
	})
}

func TestRoleSync_GroupRolesNilMeansNoChange(t *testing.T) {
	store := &fakeMappingStore{}
	svc := proserver.NewRoleSyncService(store)
	_, _, err := svc.SyncGroupRoles(1, "ldap", nil)
	mustNoError(t, err)
	if store.called {
		t.Fatal("nil groups must not trigger a sync")
	}
}
