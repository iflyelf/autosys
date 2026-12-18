package sql

import (
	"database/sql"
	"time"

	"github.com/Masterminds/squirrel"
	"github.com/semaphoreui/semaphore/db"
	coresql "github.com/semaphoreui/semaphore/db/sql"
)

// TerraformStoreImpl 是自研的 Terraform 库存(别名 + 状态历史)存储实现。
// 对应表: project__terraform_inventory_alias / project__terraform_inventory_state。
type TerraformStoreImpl struct {
	db *coresql.SqlDb
}

func NewTerraformStore(store db.Store) *TerraformStoreImpl {
	core, _ := store.(*coresql.SqlDb)
	return &TerraformStoreImpl{db: core}
}

func (s *TerraformStoreImpl) conn() *coresql.SqlDbConnection {
	return s.db.GetConnection()
}

func ensureAffected(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return db.ErrNotFound
	}
	return nil
}

// ---------- 别名 ----------

func (s *TerraformStoreImpl) CreateTerraformInventoryAlias(alias db.TerraformInventoryAlias) (res db.TerraformInventoryAlias, err error) {
	_, err = s.conn().Insert("",
		"insert into project__terraform_inventory_alias (alias, project_id, inventory_id, auth_key_id) values (?, ?, ?, ?)",
		alias.Alias, alias.ProjectID, alias.InventoryID, alias.AuthKeyID)
	if err != nil {
		return alias, err
	}
	res = alias
	return res, nil
}

func (s *TerraformStoreImpl) GetTerraformInventoryAliasByAlias(alias string) (res db.TerraformInventoryAlias, err error) {
	err = s.conn().SelectOne(&res,
		"select * from project__terraform_inventory_alias where alias = ?", alias)
	return res, err
}

func (s *TerraformStoreImpl) GetTerraformInventoryAlias(projectID int, inventoryID int, aliasID string) (res db.TerraformInventoryAlias, err error) {
	err = s.conn().SelectOne(&res,
		"select * from project__terraform_inventory_alias where alias = ? and project_id = ? and inventory_id = ?",
		aliasID, projectID, inventoryID)
	return res, err
}

func (s *TerraformStoreImpl) GetTerraformInventoryAliases(projectID, inventoryID int) (res []db.TerraformInventoryAlias, err error) {
	_, err = s.conn().SelectAll(&res,
		"select * from project__terraform_inventory_alias where project_id = ? and inventory_id = ? order by alias",
		projectID, inventoryID)
	return res, err
}

func (s *TerraformStoreImpl) UpdateTerraformInventoryAlias(alias db.TerraformInventoryAlias) error {
	return ensureAffected(s.conn().Exec(
		"update project__terraform_inventory_alias set auth_key_id = ? where alias = ? and project_id = ? and inventory_id = ?",
		alias.AuthKeyID, alias.Alias, alias.ProjectID, alias.InventoryID))
}

func (s *TerraformStoreImpl) DeleteTerraformInventoryAlias(projectID int, inventoryID int, aliasID string) error {
	return ensureAffected(s.conn().Exec(
		"delete from project__terraform_inventory_alias where alias = ? and project_id = ? and inventory_id = ?",
		aliasID, projectID, inventoryID))
}

// ---------- 状态历史 ----------

func (s *TerraformStoreImpl) CreateTerraformInventoryState(state db.TerraformInventoryState) (res db.TerraformInventoryState, err error) {
	if state.Created.IsZero() {
		state.Created = time.Now().UTC()
	}
	state.ID, err = s.conn().Insert("id",
		"insert into project__terraform_inventory_state (project_id, inventory_id, state, created, task_id) values (?, ?, ?, ?, ?)",
		state.ProjectID, state.InventoryID, state.State, state.Created, state.TaskID)
	if err != nil {
		return state, err
	}
	res = state
	return res, nil
}

func (s *TerraformStoreImpl) GetTerraformInventoryState(projectID int, inventoryID int, stateID int) (res db.TerraformInventoryState, err error) {
	err = s.conn().SelectOne(&res,
		"select * from project__terraform_inventory_state where id = ? and project_id = ? and inventory_id = ?",
		stateID, projectID, inventoryID)
	return res, err
}

// GetTerraformInventoryStates 按创建时间倒序返回某工作区(库存)的状态历史。
func (s *TerraformStoreImpl) GetTerraformInventoryStates(projectID, inventoryID int, params db.RetrieveQueryParams) (res []db.TerraformInventoryState, err error) {
	q := squirrel.Select("*").From("project__terraform_inventory_state").
		Where(squirrel.Eq{"project_id": projectID, "inventory_id": inventoryID}).
		OrderBy("created desc", "id desc")
	if params.Count > 0 {
		q = q.Limit(uint64(params.Count))
	}
	if params.Offset > 0 {
		q = q.Offset(uint64(params.Offset))
	}
	query, args, err := q.ToSql()
	if err != nil {
		return nil, err
	}
	_, err = s.conn().SelectAll(&res, query, args...)
	return res, err
}

func (s *TerraformStoreImpl) DeleteTerraformInventoryState(projectID int, inventoryID int, stateID int) error {
	return ensureAffected(s.conn().Exec(
		"delete from project__terraform_inventory_state where id = ? and project_id = ? and inventory_id = ?",
		stateID, projectID, inventoryID))
}

func (s *TerraformStoreImpl) GetTerraformStateCount() (count int, err error) {
	err = s.conn().SelectOne(&count, "select count(*) from project__terraform_inventory_state")
	return count, err
}
