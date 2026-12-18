package profeatures

import (
	"testing"

	"github.com/semaphoreui/semaphore/db"
	coresql "github.com/semaphoreui/semaphore/db/sql"
)

func mustNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func mustError(t *testing.T, err error, what string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error: %s", what)
	}
}

func mkUser(t *testing.T, core *coresql.SqlDb, username string, admin bool) db.User {
	t.Helper()
	u, err := core.CreateUserWithoutPassword(db.User{
		Username: username, Name: username, Email: username + "@example.com", Admin: admin,
	})
	mustNoError(t, err)
	return u
}

func sharedRole(t *testing.T, core *coresql.SqlDb, slug string) db.Role {
	t.Helper()
	role, err := core.GetSharedRoleBySlug(slug)
	mustNoError(t, err)
	return role
}
