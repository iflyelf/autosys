package projects

import (
	"net/http"

	"github.com/gorilla/mux"
	"github.com/semaphoreui/semaphore/api/helpers"
	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pkg/common_errors"
	"github.com/semaphoreui/semaphore/pkg/random"
	"github.com/semaphoreui/semaphore/pro/pkg/features"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	"github.com/semaphoreui/semaphore/util"
)

// terraformInventoryController 提供 Terraform/OpenTofu 工作区的 HTTP backend 别名与状态历史 API。
type terraformInventoryController struct {
	terraformRepo db.TerraformStore
}

func NewTerraformInventoryController(terraformRepo db.TerraformStore) pro_interfaces.TerraformInventoryController {
	return &terraformInventoryController{terraformRepo: terraformRepo}
}

func terraformFeatureEnabled(w http.ResponseWriter) bool {
	if !features.Enabled("terraform_backend") {
		helpers.WriteErrorStatus(w, "Terraform HTTP backend 功能未启用", http.StatusForbidden)
		return false
	}
	return true
}

type TerraformAliasPublic struct {
	ID          string `json:"id"`
	URL         string `json:"url"`
	ProjectID   int    `json:"project_id"`
	InventoryID int    `json:"inventory_id"`
	AuthKeyID   int    `json:"auth_key_id"`
}

func toTerraformAliasResponse(a db.TerraformInventoryAlias) TerraformAliasPublic {
	return TerraformAliasPublic{
		ID:          a.Alias,
		URL:         util.GetPublicAliasURL("terraform", a.Alias),
		ProjectID:   a.ProjectID,
		InventoryID: a.InventoryID,
		AuthKeyID:   a.AuthKeyID,
	}
}

// terraformInventoryFromContext 取出 InventoryMiddleware 放入的 project / inventory。
func terraformInventoryFromContext(w http.ResponseWriter, r *http.Request) (db.Project, db.Inventory, bool) {
	project, ok := helpers.GetFromContext(r, "project").(db.Project)
	if !ok {
		helpers.WriteErrorStatus(w, "project is required", http.StatusBadRequest)
		return project, db.Inventory{}, false
	}
	inventory, ok := helpers.GetFromContext(r, "inventory").(db.Inventory)
	if !ok {
		helpers.WriteErrorStatus(w, "inventory is required", http.StatusBadRequest)
		return project, inventory, false
	}
	return project, inventory, true
}

func terraformAliasID(r *http.Request) string {
	return mux.Vars(r)["alias_id"]
}

func (c *terraformInventoryController) GetTerraformInventoryAliases(w http.ResponseWriter, r *http.Request) {
	if !terraformFeatureEnabled(w) {
		return
	}
	project, inventory, ok := terraformInventoryFromContext(w, r)
	if !ok {
		return
	}
	aliases, err := c.terraformRepo.GetTerraformInventoryAliases(project.ID, inventory.ID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	res := make([]TerraformAliasPublic, 0, len(aliases))
	for _, a := range aliases {
		res = append(res, toTerraformAliasResponse(a))
	}
	helpers.WriteJSON(w, http.StatusOK, res)
}

func (c *terraformInventoryController) AddTerraformInventoryAlias(w http.ResponseWriter, r *http.Request) {
	if !terraformFeatureEnabled(w) {
		return
	}
	project, inventory, ok := terraformInventoryFromContext(w, r)
	if !ok {
		return
	}
	var body struct {
		AuthKeyID int `json:"auth_key_id"`
	}
	if !helpers.Bind(w, r, &body) {
		return
	}
	if body.AuthKeyID < 1 {
		helpers.WriteError(w, &common_errors.ValidationError{Message: "auth_key_id is required"})
		return
	}
	created, err := c.terraformRepo.CreateTerraformInventoryAlias(db.TerraformInventoryAlias{
		Alias:       random.String(16),
		ProjectID:   project.ID,
		InventoryID: inventory.ID,
		AuthKeyID:   body.AuthKeyID,
	})
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.WriteJSON(w, http.StatusCreated, toTerraformAliasResponse(created))
}

func (c *terraformInventoryController) GetTerraformInventoryAlias(w http.ResponseWriter, r *http.Request) {
	if !terraformFeatureEnabled(w) {
		return
	}
	project, inventory, ok := terraformInventoryFromContext(w, r)
	if !ok {
		return
	}
	alias, err := c.terraformRepo.GetTerraformInventoryAlias(project.ID, inventory.ID, terraformAliasID(r))
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.WriteJSON(w, http.StatusOK, toTerraformAliasResponse(alias))
}

func (c *terraformInventoryController) DeleteTerraformInventoryAlias(w http.ResponseWriter, r *http.Request) {
	if !terraformFeatureEnabled(w) {
		return
	}
	project, inventory, ok := terraformInventoryFromContext(w, r)
	if !ok {
		return
	}
	if err := c.terraformRepo.DeleteTerraformInventoryAlias(project.ID, inventory.ID, terraformAliasID(r)); err != nil {
		helpers.WriteError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (c *terraformInventoryController) SetTerraformInventoryAliasAccessKey(w http.ResponseWriter, r *http.Request) {
	if !terraformFeatureEnabled(w) {
		return
	}
	project, inventory, ok := terraformInventoryFromContext(w, r)
	if !ok {
		return
	}
	var body struct {
		AuthKeyID int `json:"auth_key_id"`
	}
	if !helpers.Bind(w, r, &body) {
		return
	}
	if body.AuthKeyID < 1 {
		helpers.WriteError(w, &common_errors.ValidationError{Message: "auth_key_id is required"})
		return
	}
	alias, err := c.terraformRepo.GetTerraformInventoryAlias(project.ID, inventory.ID, terraformAliasID(r))
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	alias.AuthKeyID = body.AuthKeyID
	if err = c.terraformRepo.UpdateTerraformInventoryAlias(alias); err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.WriteJSON(w, http.StatusOK, toTerraformAliasResponse(alias))
}

func (c *terraformInventoryController) GetTerraformInventoryStates(w http.ResponseWriter, r *http.Request) {
	if !terraformFeatureEnabled(w) {
		return
	}
	project, inventory, ok := terraformInventoryFromContext(w, r)
	if !ok {
		return
	}
	states, err := c.terraformRepo.GetTerraformInventoryStates(project.ID, inventory.ID, helpers.QueryParams(r.URL))
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	if states == nil {
		states = []db.TerraformInventoryState{}
	}
	helpers.WriteJSON(w, http.StatusOK, states)
}

// GetTerraformInventoryLatestState 返回工作区最新一次的状态记录 (列表按时间倒序第一个)。
func (c *terraformInventoryController) GetTerraformInventoryLatestState(w http.ResponseWriter, r *http.Request) {
	if !terraformFeatureEnabled(w) {
		return
	}
	project, inventory, ok := terraformInventoryFromContext(w, r)
	if !ok {
		return
	}
	states, err := c.terraformRepo.GetTerraformInventoryStates(project.ID, inventory.ID, db.RetrieveQueryParams{Count: 1})
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	if len(states) == 0 {
		helpers.WriteErrorStatus(w, "No state found", http.StatusNotFound)
		return
	}
	helpers.WriteJSON(w, http.StatusOK, states[0])
}

func (c *terraformInventoryController) GetTerraformInventoryState(w http.ResponseWriter, r *http.Request) {
	if !terraformFeatureEnabled(w) {
		return
	}
	project, inventory, ok := terraformInventoryFromContext(w, r)
	if !ok {
		return
	}
	stateID, ok := helpers.GetIntParamOrAbort("state_id", w, r)
	if !ok {
		return
	}
	state, err := c.terraformRepo.GetTerraformInventoryState(project.ID, inventory.ID, stateID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.WriteJSON(w, http.StatusOK, state)
}

func (c *terraformInventoryController) DeleteTerraformInventoryState(w http.ResponseWriter, r *http.Request) {
	if !terraformFeatureEnabled(w) {
		return
	}
	project, inventory, ok := terraformInventoryFromContext(w, r)
	if !ok {
		return
	}
	stateID, ok := helpers.GetIntParamOrAbort("state_id", w, r)
	if !ok {
		return
	}
	if err := c.terraformRepo.DeleteTerraformInventoryState(project.ID, inventory.ID, stateID); err != nil {
		helpers.WriteError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
