package sql

import (
	"strings"
	"time"

	"github.com/semaphoreui/semaphore/db"
	coresql "github.com/semaphoreui/semaphore/db/sql"
	"github.com/semaphoreui/semaphore/pkg/common_errors"
)

// RoleMappingStoreImpl 是自研的 IdP 组 → 项目角色映射存储实现 (SQL)。
// 对应表: group_role_mapping (映射定义) / project__user_mapped_role (用户通过映射获得的角色)。
type RoleMappingStoreImpl struct {
	db *coresql.SqlDb
}

func NewRoleMappingStore(store db.Store) *RoleMappingStoreImpl {
	core, _ := store.(*coresql.SqlDb)
	return &RoleMappingStoreImpl{db: core}
}

func (s *RoleMappingStoreImpl) conn() *coresql.SqlDbConnection {
	return s.db.GetConnection()
}

const roleMappingSelect = `
	select m.id, m.provider, m.group_name, m.project_id, m.role_id, m.created,
	       p.name as project_name, r.slug as role_slug, r.name as role_name
	from group_role_mapping m
	join project p on p.id = m.project_id
	join ` + "`role`" + ` r on r.id = m.role_id`

const mappedRoleSelect = `
	select mr.project_id, mr.user_id, u.username, mr.mapping_id,
	       m.provider, m.group_name, m.role_id,
	       r.slug as role_slug, r.name as role_name, r.permissions as role_permissions
	from project__user_mapped_role mr
	join group_role_mapping m on m.id = mr.mapping_id
	join ` + "`role`" + ` r on r.id = m.role_id
	join ` + "`user`" + ` u on u.id = mr.user_id`

func (s *RoleMappingStoreImpl) GetRoleMappings() (res []db.RoleMapping, err error) {
	_, err = s.conn().SelectAll(&res, roleMappingSelect+" order by p.name, m.group_name, r.name, m.id")
	return res, err
}

func (s *RoleMappingStoreImpl) getRoleMapping(q interface {
	SelectOne(any, string, ...any) error
}, id int) (res db.RoleMapping, err error) {
	err = q.SelectOne(&res, s.db.PrepareQuery(roleMappingSelect+" where m.id = ?"), id)
	return res, mapNoRows(err)
}

func (s *RoleMappingStoreImpl) CreateRoleMapping(mapping db.RoleMapping) (db.RoleMapping, error) {
	if strings.TrimSpace(mapping.Provider) == "" {
		return mapping, &common_errors.ValidationError{Message: "Provider is required"}
	}
	if strings.TrimSpace(mapping.Group) == "" {
		return mapping, &common_errors.ValidationError{Message: "Group is required"}
	}
	if mapping.ProjectID < 1 {
		return mapping, &common_errors.ValidationError{Message: "Project is required"}
	}
	conn := s.conn()

	var n int
	if err := conn.SelectOne(&n, conn.PrepareQuery("select count(*) from project where id = ?"), mapping.ProjectID); err != nil {
		return mapping, err
	}
	if n == 0 {
		return mapping, db.ErrNotFound
	}
	// 角色必须属于该项目或为共享角色
	if err := conn.SelectOne(&n, conn.PrepareQuery(
		"select count(*) from `role` where id = ? and (project_id is null or project_id = ?)"), mapping.RoleID, mapping.ProjectID); err != nil {
		return mapping, err
	}
	if n == 0 {
		return mapping, &common_errors.ValidationError{Message: "Role does not belong to the project"}
	}
	if err := conn.SelectOne(&n, conn.PrepareQuery(
		"select count(*) from group_role_mapping where provider = ? and group_name = ? and project_id = ? and role_id = ?"),
		mapping.Provider, mapping.Group, mapping.ProjectID, mapping.RoleID); err != nil {
		return mapping, err
	}
	if n > 0 {
		return mapping, &common_errors.ValidationError{Message: "Mapping already exists"}
	}

	mapping.Created = time.Now().UTC()
	id, err := conn.Insert("id", `insert into group_role_mapping (provider, group_name, project_id, role_id, created) values (?, ?, ?, ?, ?)`,
		mapping.Provider, mapping.Group, mapping.ProjectID, mapping.RoleID, mapping.Created)
	if err != nil {
		return mapping, err
	}
	mapping.ID = id
	res, err := s.getRoleMapping(conn, id)
	if err != nil {
		return mapping, err
	}
	return res, nil
}

func (s *RoleMappingStoreImpl) DeleteRoleMapping(mappingID int) (db.RoleMapping, []db.MappedRole, error) {
	var mapping db.RoleMapping
	var assigned []db.MappedRole

	tx, err := s.conn().Begin()
	if err != nil {
		return mapping, nil, err
	}
	defer func() { _ = tx.Rollback() }()

	if err = tx.SelectOne(&mapping, s.db.PrepareQuery(roleMappingSelect+" where m.id = ?"), mappingID); err != nil {
		return mapping, nil, mapNoRows(err)
	}
	if _, err = tx.Select(&assigned, s.db.PrepareQuery(mappedRoleSelect+" where mr.mapping_id = ? order by mr.project_id, u.username"), mappingID); err != nil {
		return mapping, nil, err
	}
	res, err := s.conn().ExecTx(tx, "delete from project__user_mapped_role where mapping_id = ?", mappingID)
	if err != nil {
		return mapping, nil, err
	}
	_ = res
	if _, err = s.conn().ExecTx(tx, "delete from group_role_mapping where id = ?", mappingID); err != nil {
		return mapping, nil, err
	}
	if err = tx.Commit(); err != nil {
		return mapping, nil, err
	}
	return mapping, assigned, nil
}

// SyncMappedRoles 让用户通过该 provider 获得的映射角色与给定组集合完全一致:
// 新增匹配到但尚未分配的映射, 移除已不再匹配的映射。返回两个差集。
func (s *RoleMappingStoreImpl) SyncMappedRoles(userID int, provider string, groups []string) (added []db.MappedRole, removed []db.MappedRole, err error) {
	tx, err := s.conn().Begin()
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = tx.Rollback() }()

	type desiredRow struct {
		MappingID       int                   `db:"mapping_id"`
		ProjectID       int                   `db:"project_id"`
		GroupName       string                `db:"group_name"`
		Provider        string                `db:"provider"`
		RoleID          int                   `db:"role_id"`
		RoleSlug        string                `db:"role_slug"`
		RoleName        string                `db:"role_name"`
		RolePermissions db.ProjectUserPermission `db:"role_permissions"`
	}

	var current []db.MappedRole
	if _, err = tx.Select(&current, s.db.PrepareQuery(mappedRoleSelect+" where mr.user_id = ? and m.provider = ? order by mr.mapping_id"), userID, provider); err != nil {
		return nil, nil, err
	}

	var username string
	if err = tx.SelectOne(&username, s.db.PrepareQuery("select username from `user` where id = ?"), userID); err != nil {
		return nil, nil, mapNoRows(err)
	}

	var desired []desiredRow
	if len(groups) > 0 {
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(groups)), ",")
		args := make([]any, 0, len(groups)+1)
		args = append(args, provider)
		for _, g := range groups {
			args = append(args, g)
		}
		query := `
			select m.id as mapping_id, m.project_id, m.group_name, m.provider, m.role_id,
			       r.slug as role_slug, r.name as role_name, r.permissions as role_permissions
			from group_role_mapping m
			join ` + "`role`" + ` r on r.id = m.role_id
			where m.provider = ? and m.group_name in (` + placeholders + `)`
		if _, err = tx.Select(&desired, s.db.PrepareQuery(query), args...); err != nil {
			return nil, nil, err
		}
	}

	currentByMapping := make(map[int]db.MappedRole, len(current))
	for _, m := range current {
		currentByMapping[m.MappingID] = m
	}
	desiredByMapping := make(map[int]desiredRow, len(desired))
	for _, d := range desired {
		desiredByMapping[d.MappingID] = d
	}

	for _, d := range desired {
		if _, ok := currentByMapping[d.MappingID]; ok {
			continue
		}
		if _, err = s.conn().ExecTx(tx, "insert into project__user_mapped_role (project_id, user_id, mapping_id) values (?, ?, ?)",
			d.ProjectID, userID, d.MappingID); err != nil {
			return nil, nil, err
		}
		added = append(added, db.MappedRole{
			ProjectID:       d.ProjectID,
			UserID:          userID,
			Username:        username,
			MappingID:       d.MappingID,
			Provider:        d.Provider,
			Group:           d.GroupName,
			RoleID:          d.RoleID,
			RoleSlug:        d.RoleSlug,
			RoleName:        d.RoleName,
			RolePermissions: d.RolePermissions,
		})
	}
	for _, m := range current {
		if _, ok := desiredByMapping[m.MappingID]; ok {
			continue
		}
		if _, err = s.conn().ExecTx(tx, "delete from project__user_mapped_role where project_id = ? and user_id = ? and mapping_id = ?",
			m.ProjectID, userID, m.MappingID); err != nil {
			return nil, nil, err
		}
		m.Username = username
		removed = append(removed, m)
	}

	if err = tx.Commit(); err != nil {
		return nil, nil, err
	}
	return added, removed, nil
}
