package profeatures

import (
	"testing"

	"github.com/semaphoreui/semaphore/db"
	coresql "github.com/semaphoreui/semaphore/db/sql"
	prosql "github.com/semaphoreui/semaphore/pro/db/sql"
)

func TestRoleMappingStore_CRUDAndSync(t *testing.T) {
	core := coresql.InitConfigCreateTestStore()
	store := prosql.NewRoleMappingStore(core)
	project, err := core.CreateProject(db.Project{Name: "demo"})
	mustNoError(t, err)
	project2, err := core.CreateProject(db.Project{Name: "other"})
	mustNoError(t, err)
	owner := sharedRole(t, core, "owner")
	guest := sharedRole(t, core, "guest")
	u := mkUser(t, core, "alice", false)

	m1, err := store.CreateRoleMapping(db.RoleMapping{Provider: "oidc", Group: "devs", ProjectID: project.ID, RoleID: owner.ID})
	mustNoError(t, err)
	if m1.ID == 0 || m1.ProjectName != "demo" || m1.RoleSlug != "owner" || m1.RoleName != "Owner" || m1.Created.IsZero() {
		t.Fatalf("unexpected mapping: %+v", m1)
	}

	m2, err := store.CreateRoleMapping(db.RoleMapping{Provider: "oidc", Group: "ops", ProjectID: project.ID, RoleID: guest.ID})
	mustNoError(t, err)

	_, err = store.CreateRoleMapping(db.RoleMapping{Provider: "oidc", Group: "devs", ProjectID: project.ID, RoleID: owner.ID})
	mustError(t, err, "重复映射应被拒绝")

	projectRole, err := core.CreateRole(db.Role{Slug: "custom", Name: "Custom", ProjectID: &project2.ID, Permissions: db.CanReadProject})
	mustNoError(t, err)
	_, err = store.CreateRoleMapping(db.RoleMapping{Provider: "oidc", Group: "x", ProjectID: project.ID, RoleID: projectRole.ID})
	mustError(t, err, "其他项目的角色应被拒绝")

	list, err := store.GetRoleMappings()
	mustNoError(t, err)
	if len(list) != 2 {
		t.Fatalf("want 2 mappings, got %d", len(list))
	}

	added, removed, err := store.SyncMappedRoles(u.ID, "oidc", []string{"devs"})
	mustNoError(t, err)
	if len(added) != 1 || len(removed) != 0 {
		t.Fatalf("want 1 added 0 removed, got %d/%d", len(added), len(removed))
	}
	if added[0].MappingID != m1.ID || added[0].Username != "alice" || added[0].RoleSlug != "owner" ||
		added[0].RolePermissions != owner.Permissions || added[0].ProjectID != project.ID {
		t.Fatalf("unexpected added: %+v", added[0])
	}

	// 幂等
	added, removed, err = store.SyncMappedRoles(u.ID, "oidc", []string{"devs"})
	mustNoError(t, err)
	if len(added) != 0 || len(removed) != 0 {
		t.Fatalf("second sync should be a no-op, got %d/%d", len(added), len(removed))
	}

	// 换成 ops: 加 m2 去 m1
	added, removed, err = store.SyncMappedRoles(u.ID, "oidc", []string{"ops"})
	mustNoError(t, err)
	if len(added) != 1 || added[0].MappingID != m2.ID || len(removed) != 1 || removed[0].MappingID != m1.ID {
		t.Fatalf("unexpected diff: added=%+v removed=%+v", added, removed)
	}

	// 其他 provider 的同步不影响 oidc 的映射
	added, removed, err = store.SyncMappedRoles(u.ID, "ldap", []string{"whatever"})
	mustNoError(t, err)
	if len(added) != 0 || len(removed) != 0 {
		t.Fatalf("other provider must not touch oidc mappings, got %d/%d", len(added), len(removed))
	}

	// 删除映射时一并返回被收回的分配
	deleted, assigned, err := store.DeleteRoleMapping(m2.ID)
	mustNoError(t, err)
	if deleted.ID != m2.ID || len(assigned) != 1 || assigned[0].UserID != u.ID || assigned[0].RoleSlug != "guest" {
		t.Fatalf("unexpected delete result: %+v %+v", deleted, assigned)
	}
	_, assigned, err = store.DeleteRoleMapping(m2.ID)
	mustError(t, err, "重复删除应报错")
	if len(assigned) != 0 {
		t.Fatalf("deleted mapping should have no assignments, got %d", len(assigned))
	}

	// 空组列表移除全部映射角色
	_, _, err = store.SyncMappedRoles(u.ID, "oidc", []string{"devs"})
	mustNoError(t, err)
	added, removed, err = store.SyncMappedRoles(u.ID, "oidc", []string{})
	mustNoError(t, err)
	if len(added) != 0 || len(removed) != 1 || removed[0].MappingID != m1.ID {
		t.Fatalf("empty groups should remove everything, got added=%d removed=%d", len(added), len(removed))
	}
}
