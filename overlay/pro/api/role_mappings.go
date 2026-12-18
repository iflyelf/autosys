package api

import (
	"net/http"
	"strings"

	"github.com/semaphoreui/semaphore/api/helpers"
	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pkg/common_errors"
	"github.com/semaphoreui/semaphore/pro/pkg/features"
	"github.com/semaphoreui/semaphore/services/audit"
)

// RoleMappingsController 提供 IdP 组 → 项目角色映射的 API。
type RoleMappingsController struct {
	mappingStore db.RoleMappingStore
	store        db.Store
}

func NewRoleMappingsController(mappingStore db.RoleMappingStore, store db.Store) *RoleMappingsController {
	return &RoleMappingsController{
		mappingStore: mappingStore,
		store:        store,
	}
}

func (c *RoleMappingsController) GetMappings(w http.ResponseWriter, r *http.Request) {
	mappings, err := c.mappingStore.GetRoleMappings()
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	if mappings == nil {
		mappings = []db.RoleMapping{}
	}
	helpers.WriteJSON(w, http.StatusOK, mappings)
}

func (c *RoleMappingsController) AddMapping(w http.ResponseWriter, r *http.Request) {
	if !features.Enabled("custom_roles_management") {
		helpers.WriteError(w, errRoleFeatureDisabled)
		return
	}
	var body struct {
		Provider  string `json:"provider"`
		Group     string `json:"group"`
		ProjectID int    `json:"project_id"`
		Role      string `json:"role"`
	}
	if !helpers.Bind(w, r, &body) {
		return
	}
	body.Provider = strings.TrimSpace(body.Provider)
	body.Group = strings.TrimSpace(body.Group)
	body.Role = strings.TrimSpace(body.Role)
	if body.Provider == "" {
		helpers.WriteError(w, &common_errors.ValidationError{Message: "Provider is required"})
		return
	}
	if body.Group == "" {
		helpers.WriteError(w, &common_errors.ValidationError{Message: "Group is required"})
		return
	}
	if body.ProjectID < 1 {
		helpers.WriteError(w, &common_errors.ValidationError{Message: "Project is required"})
		return
	}
	if body.Role == "" {
		helpers.WriteError(w, &common_errors.ValidationError{Message: "Role is required"})
		return
	}

	role, err := c.store.GetProjectOrSharedRoleBySlug(body.ProjectID, body.Role)
	if err != nil {
		if err == db.ErrNotFound {
			helpers.WriteError(w, &common_errors.ValidationError{Message: "Role not found in project"})
			return
		}
		helpers.WriteError(w, err)
		return
	}

	created, err := c.mappingStore.CreateRoleMapping(db.RoleMapping{
		Provider:  body.Provider,
		Group:     body.Group,
		ProjectID: body.ProjectID,
		RoleID:    role.ID,
	})
	if err != nil {
		helpers.WriteError(w, err)
		return
	}

	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:   audit.IAMRoleMappingCreate,
		Target: audit.ResourceTarget(audit.TargetRoleMapping, created.ID, created.Group),
		Metadata: audit.RoleMappingMetadata{
			Provider: created.Provider,
			Group:    created.Group,
			Role:     audit.RoleRef{ID: role.ID, Slug: role.Slug},
		},
	})
	helpers.WriteJSON(w, http.StatusCreated, created)
}

func (c *RoleMappingsController) DeleteMapping(w http.ResponseWriter, r *http.Request) {
	if !features.Enabled("custom_roles_management") {
		helpers.WriteError(w, errRoleFeatureDisabled)
		return
	}
	mappingID, ok := helpers.GetIntParamOrAbort("mapping_id", w, r)
	if !ok {
		return
	}
	deleted, assigned, err := c.mappingStore.DeleteRoleMapping(mappingID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}

	rec := helpers.Audit(r)
	rec.Record(r.Context(), audit.Event{
		Kind:   audit.IAMRoleMappingDelete,
		Target: audit.ResourceTarget(audit.TargetRoleMapping, deleted.ID, deleted.Group),
		Metadata: audit.RoleMappingMetadata{
			Provider: deleted.Provider,
			Group:    deleted.Group,
			Role:     audit.RoleRef{ID: deleted.RoleID, Slug: deleted.RoleSlug},
		},
	})
	for _, m := range assigned {
		rec.Record(r.Context(), audit.NewMappedRoleEvent(audit.IAMMappedRoleRemove, m, audit.MappedRoleCauseMappingDeleted))
	}
	w.WriteHeader(http.StatusNoContent)
}
