package profeatures

import (
	"errors"
	"testing"

	"github.com/semaphoreui/semaphore/db"
	coresql "github.com/semaphoreui/semaphore/db/sql"
	prosql "github.com/semaphoreui/semaphore/pro/db/sql"
)

func newGlobalRoleTestStore(t *testing.T) (*prosql.GlobalRoleStoreImpl, *coresql.SqlDb) {
	t.Helper()
	core := coresql.InitConfigCreateTestStore()
	return prosql.NewGlobalRoleStore(core), core
}

func TestGlobalRoleStore_CRUD(t *testing.T) {
	store, _ := newGlobalRoleTestStore(t)

	_, err := store.CreateGlobalRole(db.GlobalRole{Slug: "bad slug!", Name: "Bad", Permissions: db.CanReadGlobalAudit})
	mustError(t, err, "非法 slug 应被拒绝")

	_, err = store.CreateGlobalRole(db.GlobalRole{Slug: "auditor", Name: "", Permissions: db.CanReadGlobalAudit})
	mustError(t, err, "空名称应被拒绝")

	r, err := store.CreateGlobalRole(db.GlobalRole{Slug: "auditor", Name: "Auditor", Permissions: db.CanReadGlobalAudit})
	mustNoError(t, err)
	if r.ID == 0 {
		t.Fatal("created role must have an ID")
	}

	_, err = store.CreateGlobalRole(db.GlobalRole{Slug: "auditor", Name: "Dup", Permissions: db.CanReadGlobalAudit})
	mustError(t, err, "重复 slug 应被拒绝")

	roles, err := store.GetGlobalRoles()
	mustNoError(t, err)
	if len(roles) != 1 {
		t.Fatalf("want 1 role, got %d", len(roles))
	}

	got, err := store.GetGlobalRole(r.ID)
	mustNoError(t, err)
	if got.Slug != "auditor" || got.Permissions != db.CanReadGlobalAudit {
		t.Fatalf("unexpected role: %+v", got)
	}

	mustNoError(t, store.UpdateGlobalRole(db.GlobalRole{
		ID: r.ID, Slug: "ignored", Name: "Auditor 2", Permissions: db.CanReadGlobalAudit | db.CanManageGlobalSystem,
	}))
	got, err = store.GetGlobalRole(r.ID)
	mustNoError(t, err)
	if got.Name != "Auditor 2" || got.Slug != "auditor" {
		t.Fatalf("update should change name only, got %+v", got)
	}
	if got.Permissions != db.CanReadGlobalAudit|db.CanManageGlobalSystem {
		t.Fatalf("permissions not updated: %v", got.Permissions)
	}

	err = store.UpdateGlobalRole(db.GlobalRole{ID: 9999, Name: "x"})
	if !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("want ErrNotFound, got %v", err)
	}

	mustNoError(t, store.DeleteGlobalRole(r.ID))
	_, err = store.GetGlobalRole(r.ID)
	if !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("want ErrNotFound after delete, got %v", err)
	}
}

func TestGlobalRoleStore_AssignmentsAndEffectivePermissions(t *testing.T) {
	store, core := newGlobalRoleTestStore(t)
	alice := mkUser(t, core, "alice", false)
	admin := mkUser(t, core, "root", true)
	carol := mkUser(t, core, "carol", false)

	role, err := store.CreateGlobalRole(db.GlobalRole{
		Slug: "ops", Name: "Ops", Permissions: db.CanReadGlobalAudit | db.CanManageGlobalSystem,
	})
	mustNoError(t, err)

	perms, err := store.GetEffectiveGlobalPermissions(carol.ID)
	mustNoError(t, err)
	if perms != 0 {
		t.Fatalf("plain user should have no permission, got %v", perms)
	}

	a, err := store.CreateGlobalRoleAssignment(alice.ID, role.ID)
	mustNoError(t, err)
	if a.ID == 0 || a.UserID != alice.ID || a.RoleID != role.ID || a.Username != "alice" ||
		a.RoleSlug != "ops" || a.RoleName != "Ops" ||
		a.GlobalPermissions != db.CanReadGlobalAudit|db.CanManageGlobalSystem {
		t.Fatalf("unexpected assignment: %+v", a)
	}

	_, err = store.CreateGlobalRoleAssignment(alice.ID, role.ID)
	mustError(t, err, "重复分配应被拒绝")
	_, err = store.CreateGlobalRoleAssignment(9999, role.ID)
	if !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("want ErrNotFound for missing user, got %v", err)
	}

	list, err := store.GetGlobalRoleAssignments(alice.ID)
	mustNoError(t, err)
	if len(list) != 1 {
		t.Fatalf("want 1 assignment, got %d", len(list))
	}
	holders, err := store.GetGlobalRoleHolders(role.ID)
	mustNoError(t, err)
	if len(holders) != 1 {
		t.Fatalf("want 1 holder, got %d", len(holders))
	}
	one, err := store.GetGlobalRoleAssignment(alice.ID, a.ID)
	mustNoError(t, err)
	if one.ID != a.ID {
		t.Fatalf("unexpected assignment %+v", one)
	}
	_, err = store.GetGlobalRoleAssignment(carol.ID, a.ID)
	if !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("want ErrNotFound for other user's assignment, got %v", err)
	}

	perms, err = store.GetEffectiveGlobalPermissions(alice.ID)
	mustNoError(t, err)
	if perms != db.CanReadGlobalAudit|db.CanManageGlobalSystem {
		t.Fatalf("unexpected effective permissions: %v", perms)
	}
	perms, err = store.GetEffectiveGlobalPermissions(admin.ID)
	mustNoError(t, err)
	if perms != db.AllGlobalPermissions {
		t.Fatalf("admin should have all permissions, got %v", perms)
	}

	if err = store.DeleteGlobalRole(role.ID); !errors.Is(err, db.ErrGlobalRoleAssigned) {
		t.Fatalf("want ErrGlobalRoleAssigned, got %v", err)
	}

	mustNoError(t, store.DeleteGlobalRoleAssignment(alice.ID, a.ID))
	perms, err = store.GetEffectiveGlobalPermissions(alice.ID)
	mustNoError(t, err)
	if perms != 0 {
		t.Fatalf("permissions should be revoked, got %v", perms)
	}
	mustError(t, store.DeleteGlobalRoleAssignment(alice.ID, a.ID), "重复删除应报错")

	_, err = store.CreateGlobalRoleAssignment(alice.ID, role.ID)
	mustNoError(t, err)
	removed, err := store.DeleteGlobalRoleWithAssignments(role.ID)
	mustNoError(t, err)
	if len(removed) != 1 || removed[0].UserID != alice.ID {
		t.Fatalf("unexpected removed assignments: %+v", removed)
	}
	_, err = store.GetGlobalRole(role.ID)
	if !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("role should be gone, got %v", err)
	}
}

func TestGlobalRoleStore_KeepsLastAdministrator(t *testing.T) {
	store, core := newGlobalRoleTestStore(t)
	// 实例里没有 admin 标记用户, 只有一个通过全局角色获得管理权限的用户
	u := mkUser(t, core, "manager", false)
	role, err := store.CreateGlobalRole(db.GlobalRole{
		Slug: "user-admin", Name: "User Admin", Permissions: db.CanManageGlobalRoles | db.CanManageGlobalUsers,
	})
	mustNoError(t, err)
	a, err := store.CreateGlobalRoleAssignment(u.ID, role.ID)
	mustNoError(t, err)

	err = store.UpdateGlobalRole(db.GlobalRole{ID: role.ID, Name: role.Name, Permissions: db.CanManageGlobalUsers})
	if !errors.Is(err, db.ErrLastGlobalAdministrator) {
		t.Fatalf("want ErrLastGlobalAdministrator on update, got %v", err)
	}
	got, _ := store.GetGlobalRole(role.ID)
	if got.Permissions != db.CanManageGlobalRoles|db.CanManageGlobalUsers {
		t.Fatalf("refused update must not apply, got %+v", got)
	}

	if err = store.DeleteGlobalRoleAssignment(u.ID, a.ID); !errors.Is(err, db.ErrLastGlobalAdministrator) {
		t.Fatalf("want ErrLastGlobalAdministrator on unassign, got %v", err)
	}
	list, _ := store.GetGlobalRoleAssignments(u.ID)
	if len(list) != 1 {
		t.Fatalf("assignment must be kept, got %d", len(list))
	}

	_, err = store.DeleteGlobalRoleWithAssignments(role.ID)
	if !errors.Is(err, db.ErrLastGlobalAdministrator) {
		t.Fatalf("want ErrLastGlobalAdministrator on role delete, got %v", err)
	}
	if _, err = store.GetGlobalRole(role.ID); err != nil {
		t.Fatalf("refused delete must not apply: %v", err)
	}

	// 有其他管理员时允许修改
	_ = mkUser(t, core, "root", true)
	mustNoError(t, store.UpdateGlobalRole(db.GlobalRole{ID: role.ID, Name: role.Name, Permissions: db.CanManageGlobalUsers}))
}
