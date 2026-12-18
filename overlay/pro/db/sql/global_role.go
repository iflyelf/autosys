package sql

import (
	stdsql "database/sql"
	"errors"

	"github.com/go-gorp/gorp/v3"
	"github.com/semaphoreui/semaphore/db"
	coresql "github.com/semaphoreui/semaphore/db/sql"
	"github.com/semaphoreui/semaphore/pkg/common_errors"
)

// GlobalRoleStoreImpl 是自研的全局角色存储实现 (SQL)。
// 全局角色授予实例级权限, 与项目角色分表存放; 对应表: global_role / user__global_role / global_role_state。
type GlobalRoleStoreImpl struct {
	db *coresql.SqlDb
}

func NewGlobalRoleStore(store db.Store) *GlobalRoleStoreImpl {
	core, _ := store.(*coresql.SqlDb)
	return &GlobalRoleStoreImpl{db: core}
}

func (s *GlobalRoleStoreImpl) conn() *coresql.SqlDbConnection {
	return s.db.GetConnection()
}

func (s *GlobalRoleStoreImpl) count(query string, args ...any) (int, error) {
	n, err := s.db.Sql().SelectInt(s.db.PrepareQuery(query), args...)
	return int(n), err
}

const globalRoleAssignmentSelect = `
	select a.id, a.user_id, a.role_id, u.username,
	       r.slug as role_slug, r.name as role_name, r.permissions as global_permissions
	from user__global_role a
	join ` + "`user`" + ` u on u.id = a.user_id
	join global_role r on r.id = a.role_id`

// countAdministrators 统计当前管理员: admin 标记用户 + 持有 CanManageGlobalRoles 全局角色的用户。
func (s *GlobalRoleStoreImpl) countAdministrators(q gorp.SqlExecutor) (int, error) {
	var n int
	err := q.SelectOne(&n, s.db.PrepareQuery(`
		select count(distinct u.id)
		from `+"`user`"+` u
		left join user__global_role a on a.user_id = u.id
		left join global_role r on r.id = a.role_id
		where u.admin = true or (r.permissions & ?) <> 0
	`), int64(db.CanManageGlobalRoles))
	return n, err
}

func (s *GlobalRoleStoreImpl) lockState(tx *gorp.Transaction) error {
	return s.db.LockAdministratorState(tx)
}

func (s *GlobalRoleStoreImpl) GetGlobalRoles() (roles []db.GlobalRole, err error) {
	_, err = s.conn().SelectAll(&roles, "select * from global_role order by name, id")
	return roles, err
}

func (s *GlobalRoleStoreImpl) GetGlobalRole(roleID int) (role db.GlobalRole, err error) {
	err = s.conn().SelectOne(&role, "select * from global_role where id = ?", roleID)
	return role, err
}

func (s *GlobalRoleStoreImpl) CreateGlobalRole(role db.GlobalRole) (db.GlobalRole, error) {
	if err := db.ValidateGlobalRole(role, true); err != nil {
		return role, err
	}
	taken, err := s.count("select count(*) from global_role where lower(slug) = lower(?)", role.Slug)
	if err != nil {
		return role, err
	}
	if taken > 0 {
		return role, &common_errors.ValidationError{Message: "Global role slug is taken"}
	}
	role.ID, err = s.conn().Insert("id",
		"insert into global_role (slug, name, permissions) values (?, ?, ?)",
		role.Slug, role.Name, role.Permissions)
	return role, err
}

func (s *GlobalRoleStoreImpl) UpdateGlobalRole(role db.GlobalRole) error {
	if err := db.ValidateGlobalRole(role, false); err != nil {
		return err
	}
	tx, err := s.conn().Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if err = s.lockState(tx); err != nil {
		return err
	}
	before, err := s.countAdministrators(tx)
	if err != nil {
		return err
	}
	res, err := s.conn().ExecTx(tx, "update global_role set name = ?, permissions = ? where id = ?",
		role.Name, role.Permissions, role.ID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return db.ErrNotFound
	}
	after, err := s.countAdministrators(tx)
	if err != nil {
		return err
	}
	if before > 0 && after == 0 {
		return db.ErrLastGlobalAdministrator
	}
	return tx.Commit()
}

func (s *GlobalRoleStoreImpl) DeleteGlobalRole(roleID int) error {
	tx, err := s.conn().Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if err = s.lockState(tx); err != nil {
		return err
	}
	var role db.GlobalRole
	if err = tx.SelectOne(&role, s.db.PrepareQuery("select * from global_role where id = ?"), roleID); err != nil {
		return mapNoRows(err)
	}
	var holders int
	if err = tx.SelectOne(&holders, s.db.PrepareQuery("select count(*) from user__global_role where role_id = ?"), roleID); err != nil {
		return err
	}
	if holders > 0 {
		return db.ErrGlobalRoleAssigned
	}
	res, err := s.conn().ExecTx(tx, "delete from global_role where id = ?", roleID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return db.ErrNotFound
	}
	return tx.Commit()
}

func (s *GlobalRoleStoreImpl) DeleteGlobalRoleWithAssignments(roleID int) ([]db.GlobalRoleAssignment, error) {
	var assigned []db.GlobalRoleAssignment
	tx, err := s.conn().Begin()
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	if err = s.lockState(tx); err != nil {
		return nil, err
	}
	var role db.GlobalRole
	if err = tx.SelectOne(&role, s.db.PrepareQuery("select * from global_role where id = ?"), roleID); err != nil {
		return nil, mapNoRows(err)
	}
	before, err := s.countAdministrators(tx)
	if err != nil {
		return nil, err
	}
	if _, err = tx.Select(&assigned, s.db.PrepareQuery(globalRoleAssignmentSelect+" where a.role_id = ? order by u.username"), roleID); err != nil {
		return nil, err
	}
	if _, err = s.conn().ExecTx(tx, "delete from user__global_role where role_id = ?", roleID); err != nil {
		return nil, err
	}
	if _, err = s.conn().ExecTx(tx, "delete from global_role where id = ?", roleID); err != nil {
		return nil, err
	}
	after, err := s.countAdministrators(tx)
	if err != nil {
		return nil, err
	}
	if before > 0 && after == 0 {
		return nil, db.ErrLastGlobalAdministrator
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return assigned, nil
}

func (s *GlobalRoleStoreImpl) GetGlobalRoleHolders(roleID int) (res []db.GlobalRoleAssignment, err error) {
	_, err = s.conn().SelectAll(&res, globalRoleAssignmentSelect+" where a.role_id = ? order by u.username, a.id", roleID)
	return res, err
}

func (s *GlobalRoleStoreImpl) GetGlobalRoleAssignments(userID int) (res []db.GlobalRoleAssignment, err error) {
	_, err = s.conn().SelectAll(&res, globalRoleAssignmentSelect+" where a.user_id = ? order by r.name, a.id", userID)
	return res, err
}

func (s *GlobalRoleStoreImpl) GetGlobalRoleAssignment(userID int, assignmentID int) (res db.GlobalRoleAssignment, err error) {
	err = s.conn().SelectOne(&res, globalRoleAssignmentSelect+" where a.user_id = ? and a.id = ?", userID, assignmentID)
	return res, err
}

func (s *GlobalRoleStoreImpl) CreateGlobalRoleAssignment(userID int, roleID int) (res db.GlobalRoleAssignment, err error) {
	tx, err := s.conn().Begin()
	if err != nil {
		return res, err
	}
	defer func() { _ = tx.Rollback() }()

	if err = s.lockState(tx); err != nil {
		return res, err
	}
	var n int
	if err = tx.SelectOne(&n, s.db.PrepareQuery("select count(*) from `user` where id = ?"), userID); err != nil {
		return res, err
	}
	if n == 0 {
		return res, db.ErrNotFound
	}
	var role db.GlobalRole
	if err = tx.SelectOne(&role, s.db.PrepareQuery("select * from global_role where id = ?"), roleID); err != nil {
		return res, mapNoRows(err)
	}
	if err = tx.SelectOne(&n, s.db.PrepareQuery("select count(*) from user__global_role where user_id = ? and role_id = ?"), userID, roleID); err != nil {
		return res, err
	}
	if n > 0 {
		return res, &common_errors.ValidationError{Message: "User already has this global role"}
	}
	if _, err = s.conn().InsertTx(tx, "", "insert into user__global_role (user_id, role_id) values (?, ?)", userID, roleID); err != nil {
		return res, err
	}
	if err = tx.SelectOne(&res, s.db.PrepareQuery(globalRoleAssignmentSelect+" where a.user_id = ? and a.role_id = ?"), userID, roleID); err != nil {
		return res, mapNoRows(err)
	}
	if err = tx.Commit(); err != nil {
		return res, err
	}
	return res, nil
}

func (s *GlobalRoleStoreImpl) DeleteGlobalRoleAssignment(userID int, assignmentID int) error {
	tx, err := s.conn().Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if err = s.lockState(tx); err != nil {
		return err
	}
	var assignment db.GlobalRoleAssignment
	if err = tx.SelectOne(&assignment, s.db.PrepareQuery(globalRoleAssignmentSelect+" where a.user_id = ? and a.id = ?"), userID, assignmentID); err != nil {
		return mapNoRows(err)
	}
	before, err := s.countAdministrators(tx)
	if err != nil {
		return err
	}
	res, err := s.conn().ExecTx(tx, "delete from user__global_role where user_id = ? and id = ?", userID, assignmentID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return db.ErrNotFound
	}
	after, err := s.countAdministrators(tx)
	if err != nil {
		return err
	}
	if before > 0 && after == 0 {
		return db.ErrLastGlobalAdministrator
	}
	return tx.Commit()
}

func (s *GlobalRoleStoreImpl) GetEffectiveGlobalPermissions(userID int) (db.GlobalPermission, error) {
	var admin bool
	if err := s.conn().SelectOne(&admin, "select admin from `user` where id = ?", userID); err != nil {
		return 0, err
	}
	if admin {
		return db.AllGlobalPermissions, nil
	}
	var perms []int64
	if _, err := s.conn().SelectAll(&perms,
		"select r.permissions from user__global_role a join global_role r on r.id = a.role_id where a.user_id = ?", userID); err != nil {
		return 0, err
	}
	var result db.GlobalPermission
	for _, p := range perms {
		result |= db.GlobalPermission(p)
	}
	return result, nil
}

// mapNoRows 把 database/sql 的 ErrNoRows 统一为 db.ErrNotFound (事务内直接 SelectOne 时用)。
func mapNoRows(err error) error {
	if errors.Is(err, stdsql.ErrNoRows) {
		return db.ErrNotFound
	}
	return err
}
