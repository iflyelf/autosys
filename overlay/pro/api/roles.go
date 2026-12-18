package api

import (
	"net/http"

	"github.com/gorilla/mux"
	"github.com/semaphoreui/semaphore/api/helpers"
	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pkg/common_errors"
	"github.com/semaphoreui/semaphore/pro/pkg/features"
	"github.com/semaphoreui/semaphore/services/audit"
)

// RolesController 提供项目角色 / 共享角色 (项目级权限) 的 CRUD。
type RolesController struct {
	roleRepo db.RoleRepository
}

func NewRolesController(roleRepo db.RoleRepository) *RolesController {
	return &RolesController{
		roleRepo: roleRepo,
	}
}

var errRoleFeatureDisabled = common_errors.NewUserErrorS("角色管理功能未启用 (AUTOSYS_FEATURES_DISABLED)")

func roleSlug(r *http.Request) string {
	return mux.Vars(r)["role_slug"]
}

func roleMetadata(slug string, permissions db.ProjectUserPermission) audit.RoleMetadata {
	return audit.RoleMetadata{Slug: slug, Permissions: audit.PermissionNames(permissions)}
}

// writeRoleDeleteConflict 返回 409 与影响范围, 前端据此弹出"连同分配一起删除"的确认框。
func writeRoleDeleteConflict(w http.ResponseWriter, impact db.RoleImpact) {
	helpers.WriteJSON(w, http.StatusConflict, map[string]any{
		"error":  "role is assigned",
		"impact": impact,
	})
}

func roleImpactEmpty(impact db.RoleImpact) bool {
	return impact.Members == 0 && impact.Projects == 0 && impact.TemplateGrants == 0 &&
		impact.WorkflowGrants == 0 && impact.Mappings == 0
}

func (c *RolesController) GetGlobalRole(w http.ResponseWriter, r *http.Request) {
	role, err := c.roleRepo.GetSharedRoleBySlug(roleSlug(r))
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.WriteJSON(w, http.StatusOK, role)
}

// GetRoles 列出共享角色(内置角色 + 自定义共享角色)。
func (c *RolesController) GetRoles(w http.ResponseWriter, r *http.Request) {
	roles, err := c.roleRepo.GetSharedRoles()
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	if roles == nil {
		roles = []db.Role{}
	}
	helpers.WriteJSON(w, http.StatusOK, roles)
}

func (c *RolesController) AddRole(w http.ResponseWriter, r *http.Request) {
	if !features.Enabled("custom_roles_management") {
		helpers.WriteError(w, errRoleFeatureDisabled)
		return
	}
	var role db.Role
	if !helpers.Bind(w, r, &role) {
		return
	}
	role.ID = 0
	role.ProjectID = nil
	role.Scope = 0
	role.Builtin = false
	if err := db.ValidateRole(role, true); err != nil {
		helpers.WriteError(w, err)
		return
	}
	created, err := c.roleRepo.CreateRole(role)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:     audit.IAMRoleCreate,
		Target:   audit.ResourceTarget(audit.TargetRole, created.ID, created.Slug),
		Metadata: roleMetadata(created.Slug, created.Permissions),
	})
	helpers.WriteJSON(w, http.StatusCreated, created)
}

func (c *RolesController) UpdateRole(w http.ResponseWriter, r *http.Request) {
	if !features.Enabled("custom_roles_management") {
		helpers.WriteError(w, errRoleFeatureDisabled)
		return
	}
	existing, err := c.roleRepo.GetSharedRoleBySlug(roleSlug(r))
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	if existing.Builtin {
		helpers.WriteError(w, &common_errors.ValidationError{Message: "Built-in roles cannot be edited"})
		return
	}
	var input db.Role
	if !helpers.Bind(w, r, &input) {
		return
	}
	input.ID = existing.ID
	input.Slug = existing.Slug
	input.ProjectID = existing.ProjectID
	input.Builtin = existing.Builtin
	if err = db.ValidateRole(input, false); err != nil {
		helpers.WriteError(w, err)
		return
	}
	if err = c.roleRepo.UpdateRole(input); err != nil {
		helpers.WriteError(w, err)
		return
	}
	updated, err := c.roleRepo.GetSharedRoleBySlug(existing.Slug)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:     audit.IAMRoleUpdate,
		Target:   audit.ResourceTarget(audit.TargetRole, updated.ID, updated.Slug),
		Metadata: roleMetadata(updated.Slug, updated.Permissions),
	})
	helpers.WriteJSON(w, http.StatusOK, updated)
}

func (c *RolesController) DeleteRole(w http.ResponseWriter, r *http.Request) {
	if !features.Enabled("custom_roles_management") {
		helpers.WriteError(w, errRoleFeatureDisabled)
		return
	}
	c.deleteRole(w, r, nil)
}

// GetProjectRoles 列出项目自定义角色 (不含共享角色)。
func (c *RolesController) GetProjectRoles(w http.ResponseWriter, r *http.Request) {
	projectID, ok := helpers.GetIntParamOrAbort("project_id", w, r)
	if !ok {
		return
	}
	roles, err := c.roleRepo.GetProjectRoles(projectID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	if roles == nil {
		roles = []db.Role{}
	}
	helpers.WriteJSON(w, http.StatusOK, roles)
}

// GetProjectAndSharedRoles 返回项目可用角色: 内置角色 + 共享自定义角色 + 项目自定义角色。
func (c *RolesController) GetProjectAndSharedRoles(w http.ResponseWriter, r *http.Request) {
	projectID, ok := helpers.GetIntParamOrAbort("project_id", w, r)
	if !ok {
		return
	}
	shared, err := c.roleRepo.GetSharedRoles()
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	projectRoles, err := c.roleRepo.GetProjectRoles(projectID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	roles := make([]db.Role, 0, len(shared)+len(projectRoles))
	roles = append(roles, shared...)
	roles = append(roles, projectRoles...)
	helpers.WriteJSON(w, http.StatusOK, roles)
}

func (c *RolesController) AddProjectRole(w http.ResponseWriter, r *http.Request) {
	if !features.Enabled("custom_roles_management") {
		helpers.WriteError(w, errRoleFeatureDisabled)
		return
	}
	projectID, ok := helpers.GetIntParamOrAbort("project_id", w, r)
	if !ok {
		return
	}
	var role db.Role
	if !helpers.Bind(w, r, &role) {
		return
	}
	role.ID = 0
	role.ProjectID = &projectID
	role.Scope = projectID
	role.Builtin = false
	if err := db.ValidateRole(role, true); err != nil {
		helpers.WriteError(w, err)
		return
	}
	created, err := c.roleRepo.CreateRole(role)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:     audit.IAMProjectRoleDefinitionCreate,
		Target:   audit.ResourceTarget(audit.TargetRole, created.ID, created.Slug),
		Metadata: roleMetadata(created.Slug, created.Permissions),
	})
	helpers.WriteJSON(w, http.StatusCreated, created)
}

func (c *RolesController) GetProjectRole(w http.ResponseWriter, r *http.Request) {
	projectID, ok := helpers.GetIntParamOrAbort("project_id", w, r)
	if !ok {
		return
	}
	role, err := c.roleRepo.GetProjectRole(projectID, roleSlug(r))
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.WriteJSON(w, http.StatusOK, role)
}

func (c *RolesController) UpdateProjectRole(w http.ResponseWriter, r *http.Request) {
	if !features.Enabled("custom_roles_management") {
		helpers.WriteError(w, errRoleFeatureDisabled)
		return
	}
	projectID, ok := helpers.GetIntParamOrAbort("project_id", w, r)
	if !ok {
		return
	}
	existing, err := c.roleRepo.GetProjectRole(projectID, roleSlug(r))
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	if existing.Builtin {
		helpers.WriteError(w, &common_errors.ValidationError{Message: "Built-in roles cannot be edited"})
		return
	}
	var input db.Role
	if !helpers.Bind(w, r, &input) {
		return
	}
	input.ID = existing.ID
	input.Slug = existing.Slug
	input.ProjectID = existing.ProjectID
	input.Scope = existing.Scope
	input.Builtin = existing.Builtin
	if err = db.ValidateRole(input, false); err != nil {
		helpers.WriteError(w, err)
		return
	}
	if err = c.roleRepo.UpdateRole(input); err != nil {
		helpers.WriteError(w, err)
		return
	}
	updated, err := c.roleRepo.GetProjectRole(projectID, existing.Slug)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:     audit.IAMProjectRoleDefinitionUpdate,
		Target:   audit.ResourceTarget(audit.TargetRole, updated.ID, updated.Slug),
		Metadata: roleMetadata(updated.Slug, updated.Permissions),
	})
	helpers.WriteJSON(w, http.StatusOK, updated)
}

func (c *RolesController) DeleteProjectRole(w http.ResponseWriter, r *http.Request) {
	if !features.Enabled("custom_roles_management") {
		helpers.WriteError(w, errRoleFeatureDisabled)
		return
	}
	projectID, ok := helpers.GetIntParamOrAbort("project_id", w, r)
	if !ok {
		return
	}
	existing, err := c.roleRepo.GetProjectRole(projectID, roleSlug(r))
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	c.deleteRole(w, r, &existing)
}

// deleteRole 删除自定义角色(共享或项目)。已指定 existing 时直接使用。
// 不带 ?force=true 且角色仍被使用时返回 409 + impact; 带 force 时连同分配一起删除。
func (c *RolesController) deleteRole(w http.ResponseWriter, r *http.Request, existing *db.Role) {
	if existing == nil {
		role, err := c.roleRepo.GetSharedRoleBySlug(roleSlug(r))
		if err != nil {
			helpers.WriteError(w, err)
			return
		}
		existing = &role
	}
	if existing.Builtin {
		helpers.WriteError(w, &common_errors.ValidationError{Message: "Built-in roles cannot be deleted"})
		return
	}
	assigned, err := c.roleRepo.GetRoleAssignments(existing.ID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	impact := assigned.Impact()
	force := r.URL.Query().Get("force") == "true"
	if !force {
		if !roleImpactEmpty(impact) {
			writeRoleDeleteConflict(w, impact)
			return
		}
		if err = c.roleRepo.DeleteRole(existing.ID); err != nil {
			helpers.WriteError(w, err)
			return
		}
	} else {
		if _, err = c.roleRepo.DeleteRoleWithAssignments(existing.ID, true); err != nil {
			helpers.WriteError(w, err)
			return
		}
	}

	kind := audit.IAMProjectRoleDefinitionDelete
	if existing.ProjectID == nil {
		kind = audit.IAMRoleDelete
	}
	meta := audit.RoleDeleteMetadata{Slug: existing.Slug}
	if force && !roleImpactEmpty(impact) {
		meta.Impact = &impact
	}
	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:     kind,
		Target:   audit.ResourceTarget(audit.TargetRole, existing.ID, existing.Slug),
		Metadata: meta,
	})
	helpers.WriteJSON(w, http.StatusOK, map[string]any{"impact": impact})
}
