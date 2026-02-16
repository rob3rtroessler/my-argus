# argus-app/backend/rbac.py
"""
Role-Based Access Control (RBAC) for Argus API.
"""
import inspect
from functools import wraps
from typing import List, Optional
from fastapi import HTTPException

from backend.dependencies import User


def requires_role(
    allow: Optional[List[str]] = None,
    deny: Optional[List[str]] = None
):
    """
    Decorator for role-based access control.
    
    Args:
        allow: List of allowed roles (if specified, user must have one of these)
        deny: List of denied roles (user must NOT have any of these)
    
    Logic:
        1. Check if user's role is in deny list → 403
        2. Check if allow list exists AND user's role is NOT in it → 403
        3. Require "users" group as baseline (Phase 3 security)
        4. Grant access
    
    Usage:
        @requires_role(allow=["admin", "analyst"])
        async def internal_only(...):
            ...
        
        @requires_role(deny=["customer"])
        async def no_external_customers(...):
            ...
        
        @requires_role(allow=["admin"], deny=["data_scientist"])
        async def admin_only_not_data_science(...):
            ...
        
        @requires_role()  # No restrictions, but requires "users" group
        async def public_endpoint(...):
            ...
    
    Note: Will be enhanced in the future with more granular checks
    """
    allow_set = set(allow or [])
    deny_set = set(deny or [])
    
    def decorator(handler):
        @wraps(handler)
        async def wrapper(*args, user: User = None, **kwargs):
            # User should be injected via Depends(get_current_user)
            if user is None:
                raise HTTPException(401, "Authentication required")
            
            # Log RBAC check for debugging
            print(f"[RBAC] User: {user.email}, Role: {user.role}")
            
            # Check 1: Is user's role in the deny list?
            if user.role in deny_set:
                print(f"[RBAC] ✗ Access DENIED: Role '{user.role}' is explicitly denied")
                raise HTTPException(
                    403, 
                    f"Access denied: Role '{user.role}' is not allowed to access this resource"
                )
            
            # Check 2: If allow list specified, user's role must be in it
            if allow_set and user.role not in allow_set:
                print(f"[RBAC] ✗ Access DENIED: Role '{user.role}' not in allowed roles {allow_set}")
                raise HTTPException(
                    403,
                    f"Access denied: Role '{user.role}' lacks permission for this resource"
                )
            
            # Check 3: For Phase 3, require "users" group as baseline security
            # (This ensures only authenticated internal users can access)
            if "users" not in user.groups:
                print(f"[RBAC] ✗ Access DENIED: User lacks 'users' group. Has: {user.groups}")
                raise HTTPException(
                    403,
                    f"Access denied: User lacks required authentication group"
                )
            
            # All checks passed!
            print(f"[RBAC] ✓ Access GRANTED for {user.email} (role: {user.role})")
            return await handler(*args, user=user, **kwargs)
        
        # Preserve FastAPI signature for dependency injection
        wrapper.__signature__ = inspect.signature(handler)
        return wrapper
    return decorator
