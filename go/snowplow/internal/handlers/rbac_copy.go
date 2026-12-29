package handlers

import (
	"context"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	rbacv1 "k8s.io/api/rbac/v1"
)

// CachedBinding is the binding the cache holds, for the audit record of a write
// to it (audit.SetBindingReader). It answers from memory only: with the cache
// off, not synced, or holding something else than the typed object, there is no
// copy, and the record says that it is not known.
func CachedBinding(ctx context.Context, resource, namespace, name string) *audit.BindingCopy {
	switch b := cachedRBAC(ctx, resource, namespace, name).(type) {
	case *rbacv1.RoleBinding:
		return &audit.BindingCopy{UID: string(b.UID), ResourceVersion: b.ResourceVersion, RoleRef: b.RoleRef, Subjects: b.Subjects}
	case *rbacv1.ClusterRoleBinding:
		return &audit.BindingCopy{UID: string(b.UID), ResourceVersion: b.ResourceVersion, RoleRef: b.RoleRef, Subjects: b.Subjects}
	}
	return nil
}

// CachedRole is CachedBinding for a role.
func CachedRole(ctx context.Context, resource, namespace, name string) *audit.RoleCopy {
	switch r := cachedRBAC(ctx, resource, namespace, name).(type) {
	case *rbacv1.Role:
		return &audit.RoleCopy{UID: string(r.UID), ResourceVersion: r.ResourceVersion, Rules: r.Rules}
	case *rbacv1.ClusterRole:
		return &audit.RoleCopy{UID: string(r.UID), ResourceVersion: r.ResourceVersion, Rules: r.Rules}
	}
	return nil
}

// cachedRBAC is the object the RBAC watch holds, nil when there is no watch.
func cachedRBAC(ctx context.Context, resource, namespace, name string) any {
	rw := cache.Global()
	if rw == nil || rw.IsPassthrough() {
		return nil
	}
	obj, ok := rw.GetTypedObject(ctx, rbacv1.SchemeGroupVersion.WithResource(resource), namespace, name)
	if !ok {
		return nil
	}
	return obj
}
