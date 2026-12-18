package factory

import (
	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pro/db/sql"
)

func NewTerraformStore(store db.Store) db.TerraformStore {
	return sql.NewTerraformStore(store)
}

func NewAnsibleTaskRepository(store db.Store) db.AnsibleTaskRepository {
	return sql.NewAnsibleTask(store)
}

func NewWorkflowStore(store db.Store) db.WorkflowManager {
	return sql.NewWorkflowStore(store)
}

func NewGlobalRoleStore(store db.Store) db.GlobalRoleStore {
	return sql.NewGlobalRoleStore(store)
}

func NewRoleMappingStore(store db.Store) db.RoleMappingStore {
	return sql.NewRoleMappingStore(store)
}
