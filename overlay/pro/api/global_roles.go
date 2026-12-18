package api

import (
	"net/http"

	"github.com/semaphoreui/semaphore/api/helpers"
	"github.com/semaphoreui/semaphore/db"
	"github.com/semaphoreui/semaphore/pro/pkg/features"
	"github.com/semaphoreui/semaphore/pro_interfaces"
	"github.com/semaphoreui/semaphore/services/audit"
)

// GlobalRolesController 提供全局角色(实例级权限)及其分配的 API。
type GlobalRolesController struct {
	globalRoles  db.GlobalRoleStore
	store        db.Store
	subscription pro_interfaces.SubscriptionService
}

func NewGlobalRolesController(globalRoles db.GlobalRoleStore, store db.Store, subscription pro_interfaces.SubscriptionService) *GlobalRolesController {
	return &GlobalRolesController{
		globalRoles:  globalRoles,
		store:        store,
		subscription: subscription,
	}
}

func (c *GlobalRolesController) enabled() bool {
	if c.subscription == nil {
		return false
	}
	plan, err := features.CurrentPlan(c.subscription)
	if err != nil || plan == "" {
		return false
	}
	return features.GetFeatures(nil, plan).GlobalRolesManagement
}

func (c *GlobalRolesController) refuseIfDisabled(w http.ResponseWriter) bool {
	if c.enabled() {
		return false
	}
	helpers.WriteErrorStatus(w, "全局角色功能未启用", http.StatusForbidden)
	return true
}

func (c *GlobalRolesController) GetGlobalPermissionCatalog(w http.ResponseWriter, r *http.Request) {
	helpers.WriteJSON(w, http.StatusOK, db.GlobalPermissionCatalog())
}

func (c *GlobalRolesController) GetGlobalRoles(w http.ResponseWriter, r *http.Request) {
	if c.refuseIfDisabled(w) {
		return
	}
	roles, err := c.globalRoles.GetGlobalRoles()
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	if roles == nil {
		roles = []db.GlobalRole{}
	}
	helpers.WriteJSON(w, http.StatusOK, roles)
}

func (c *GlobalRolesController) GetGlobalRole(w http.ResponseWriter, r *http.Request) {
	if c.refuseIfDisabled(w) {
		return
	}
	roleID, ok := helpers.GetIntParamOrAbort("role_id", w, r)
	if !ok {
		return
	}
	role, err := c.globalRoles.GetGlobalRole(roleID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.WriteJSON(w, http.StatusOK, role)
}

func (c *GlobalRolesController) AddGlobalRole(w http.ResponseWriter, r *http.Request) {
	if c.refuseIfDisabled(w) {
		return
	}
	var role db.GlobalRole
	if !helpers.Bind(w, r, &role) {
		return
	}
	role.ID = 0
	created, err := c.globalRoles.CreateGlobalRole(role)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:   audit.IAMGlobalRoleCreate,
		Target: audit.ResourceTarget(audit.TargetGlobalRole, created.ID, created.Slug),
		Metadata: audit.RoleMetadata{
			Slug:        created.Slug,
			Permissions: audit.GlobalPermissionNames(created.Permissions),
		},
	})
	helpers.WriteJSON(w, http.StatusCreated, created)
}

func (c *GlobalRolesController) UpdateGlobalRole(w http.ResponseWriter, r *http.Request) {
	if c.refuseIfDisabled(w) {
		return
	}
	roleID, ok := helpers.GetIntParamOrAbort("role_id", w, r)
	if !ok {
		return
	}
	existing, err := c.globalRoles.GetGlobalRole(roleID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	var input db.GlobalRole
	if !helpers.Bind(w, r, &input) {
		return
	}
	input.ID = existing.ID
	input.Slug = existing.Slug
	if err = c.globalRoles.UpdateGlobalRole(input); err != nil {
		helpers.WriteError(w, err)
		return
	}
	updated, err := c.globalRoles.GetGlobalRole(roleID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:   audit.IAMGlobalRoleUpdate,
		Target: audit.ResourceTarget(audit.TargetGlobalRole, updated.ID, updated.Slug),
		Metadata: audit.RoleMetadata{
			Slug:        updated.Slug,
			Permissions: audit.GlobalPermissionNames(updated.Permissions),
		},
	})
	helpers.WriteJSON(w, http.StatusOK, updated)
}

func (c *GlobalRolesController) DeleteGlobalRole(w http.ResponseWriter, r *http.Request) {
	if c.refuseIfDisabled(w) {
		return
	}
	roleID, ok := helpers.GetIntParamOrAbort("role_id", w, r)
	if !ok {
		return
	}
	existing, err := c.globalRoles.GetGlobalRole(roleID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	force := r.URL.Query().Get("force") == "true"
	meta := audit.RoleDeleteMetadata{Slug: existing.Slug}

	if force {
		assigned, err := c.globalRoles.DeleteGlobalRoleWithAssignments(roleID)
		if err != nil {
			helpers.WriteError(w, err)
			return
		}
		if len(assigned) > 0 {
			impact := db.RoleImpact{Members: len(assigned)}
			meta.Impact = &impact
		}
	} else {
		holders, err := c.globalRoles.GetGlobalRoleHolders(roleID)
		if err != nil {
			helpers.WriteError(w, err)
			return
		}
		if len(holders) > 0 {
			writeRoleDeleteConflict(w, db.RoleImpact{Members: len(holders)})
			return
		}
		if err = c.globalRoles.DeleteGlobalRole(roleID); err != nil {
			helpers.WriteError(w, err)
			return
		}
	}

	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:     audit.IAMGlobalRoleDelete,
		Target:   audit.ResourceTarget(audit.TargetGlobalRole, existing.ID, existing.Slug),
		Metadata: meta,
	})
	helpers.WriteJSON(w, http.StatusOK, map[string]any{})
}

func (c *GlobalRolesController) GetGlobalRoleAssignments(w http.ResponseWriter, r *http.Request) {
	if c.refuseIfDisabled(w) {
		return
	}
	userID, ok := helpers.GetIntParamOrAbort("user_id", w, r)
	if !ok {
		return
	}
	assignments, err := c.globalRoles.GetGlobalRoleAssignments(userID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	if assignments == nil {
		assignments = []db.GlobalRoleAssignment{}
	}
	helpers.WriteJSON(w, http.StatusOK, assignments)
}

func (c *GlobalRolesController) AddGlobalRoleAssignment(w http.ResponseWriter, r *http.Request) {
	if c.refuseIfDisabled(w) {
		return
	}
	userID, ok := helpers.GetIntParamOrAbort("user_id", w, r)
	if !ok {
		return
	}
	var body struct {
		RoleID int `json:"role_id" binding:"required"`
	}
	if !helpers.Bind(w, r, &body) {
		return
	}
	assigned, err := c.globalRoles.CreateGlobalRoleAssignment(userID, body.RoleID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:   audit.IAMGlobalRoleAssign,
		Target: audit.UserTarget(assigned.UserID, assigned.Username),
		Metadata: audit.GlobalRoleMetadata{
			Role:              audit.RoleRef{ID: assigned.RoleID, Slug: assigned.RoleSlug},
			GlobalPermissions: audit.GlobalPermissionNames(assigned.GlobalPermissions),
		},
	})
	helpers.WriteJSON(w, http.StatusCreated, assigned)
}

func (c *GlobalRolesController) DeleteGlobalRoleAssignment(w http.ResponseWriter, r *http.Request) {
	if c.refuseIfDisabled(w) {
		return
	}
	userID, ok := helpers.GetIntParamOrAbort("user_id", w, r)
	if !ok {
		return
	}
	assignmentID, ok := helpers.GetIntParamOrAbort("assignment_id", w, r)
	if !ok {
		return
	}
	assigned, err := c.globalRoles.GetGlobalRoleAssignment(userID, assignmentID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	if err = c.globalRoles.DeleteGlobalRoleAssignment(userID, assignmentID); err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.Audit(r).Record(r.Context(), audit.Event{
		Kind:   audit.IAMGlobalRoleUnassign,
		Target: audit.UserTarget(assigned.UserID, assigned.Username),
		Metadata: audit.GlobalRoleMetadata{
			Role:              audit.RoleRef{ID: assigned.RoleID, Slug: assigned.RoleSlug},
			GlobalPermissions: audit.GlobalPermissionNames(assigned.GlobalPermissions),
		},
	})
	w.WriteHeader(http.StatusNoContent)
}

func (c *GlobalRolesController) GetEffectiveGlobalPermissions(w http.ResponseWriter, r *http.Request) {
	if c.refuseIfDisabled(w) {
		return
	}
	userID, ok := helpers.GetIntParamOrAbort("user_id", w, r)
	if !ok {
		return
	}
	user, err := c.store.GetUser(userID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	assignments, err := c.globalRoles.GetGlobalRoleAssignments(userID)
	if err != nil {
		helpers.WriteError(w, err)
		return
	}
	helpers.WriteJSON(w, http.StatusOK, db.ExplainEffectiveGlobalPermissions(user.Admin, assignments))
}
