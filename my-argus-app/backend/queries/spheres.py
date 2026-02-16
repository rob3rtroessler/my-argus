# my-argus-app/backend/queries/spheres.py
"""SQL queries for Spheres and Scopes."""

CATALOG = "dev"
SCHEMA = "spheres"

# Table references
SPHERES_TABLE = f"{CATALOG}.{SCHEMA}.bronze_spheres"
SPHERE_MEMBERS_TABLE = f"{CATALOG}.{SCHEMA}.bronze_sphere_members"
SCOPES_TABLE = f"{CATALOG}.{SCHEMA}.bronze_scopes"
SCOPE_MEMBERS_TABLE = f"{CATALOG}.{SCHEMA}.bronze_scope_members"

# Related tables
TASKS_TABLE = f"{CATALOG}.tasks.bronze_tasks"


# ============================================
# SPHERES QUERIES
# ============================================

def get_spheres_query(user_id: int) -> tuple[str, dict]:
    """
    Get all spheres accessible by user (owned or shared).
    Returns spheres where user is a member with any role.
    """
    sql = f"""
        SELECT 
            s.sphere_id,
            s.name,
            s.description,
            s.color,
            s.icon,
            s.ai_principles,
            s.ai_voice,
            s.ai_priority_weight,
            s.gmail_label_name,
            s.is_archived,
            s.created_at,
            s.updated_at,
            sm.role,
            s.created_by
        FROM {SPHERES_TABLE} s
        INNER JOIN {SPHERE_MEMBERS_TABLE} sm ON s.sphere_id = sm.sphere_id
        WHERE sm.user_id = :user_id
          AND (s.is_archived IS NULL OR s.is_archived = false)
        ORDER BY s.ai_priority_weight DESC NULLS LAST, s.name ASC
    """
    return sql, {"user_id": user_id}


def get_sphere_by_id_query(sphere_id: str, user_id: int) -> tuple[str, dict]:
    """Get single sphere by ID (if user has access)."""
    sql = f"""
        SELECT 
            s.sphere_id,
            s.name,
            s.description,
            s.color,
            s.icon,
            s.ai_principles,
            s.ai_voice,
            s.ai_priority_weight,
            s.gmail_label_name,
            s.is_archived,
            s.created_at,
            s.updated_at,
            sm.role,
            s.created_by
        FROM {SPHERES_TABLE} s
        INNER JOIN {SPHERE_MEMBERS_TABLE} sm ON s.sphere_id = sm.sphere_id
        WHERE s.sphere_id = :sphere_id AND sm.user_id = :user_id
    """
    return sql, {"sphere_id": sphere_id, "user_id": user_id}


# ============================================
# SCOPES QUERIES
# ============================================

def get_scopes_query(user_id: int, sphere_id: str = None) -> tuple[str, dict]:
    """
    Get all scopes accessible by user.
    Optionally filter by sphere_id.
    A user can access a scope if:
    - They are a member of the scope, OR
    - They are a member of the parent sphere (inherited access)
    """
    sql = f"""
        SELECT DISTINCT
            sc.scope_id,
            sc.sphere_id,
            sc.name,
            sc.full_name,
            sc.description,
            sc.color,
            sc.icon,
            sc.ai_principles,
            sc.ai_voice,
            sc.ai_priority_weight,
            sc.gmail_label_name,
            sc.is_archived,
            sc.created_at,
            sc.updated_at,
            sc.created_by,
            COALESCE(scm.role, sm.role) as role,
            s.name as sphere_name,
            s.color as sphere_color,
            s.icon as sphere_icon
        FROM {SCOPES_TABLE} sc
        INNER JOIN {SPHERES_TABLE} s ON sc.sphere_id = s.sphere_id
        LEFT JOIN {SCOPE_MEMBERS_TABLE} scm ON sc.scope_id = scm.scope_id AND scm.user_id = :user_id
        LEFT JOIN {SPHERE_MEMBERS_TABLE} sm ON sc.sphere_id = sm.sphere_id AND sm.user_id = :user_id
        WHERE (scm.user_id = :user_id OR sm.user_id = :user_id)
          AND (sc.is_archived IS NULL OR sc.is_archived = false)
    """
    params = {"user_id": user_id}
    
    if sphere_id:
        sql += " AND sc.sphere_id = :sphere_id"
        params["sphere_id"] = sphere_id
    
    # Order by sphere name then scope name - use aliases since SELECT uses them
    sql += " ORDER BY sphere_name ASC, sc.name ASC"
    
    return sql, params


def get_scope_by_id_query(scope_id: str, user_id: int) -> tuple[str, dict]:
    """Get single scope by ID (if user has access)."""
    sql = f"""
        SELECT 
            sc.scope_id,
            sc.sphere_id,
            sc.name,
            sc.full_name,
            sc.description,
            sc.color,
            sc.icon,
            sc.ai_principles,
            sc.ai_voice,
            sc.ai_priority_weight,
            sc.gmail_label_name,
            sc.is_archived,
            sc.created_at,
            sc.updated_at,
            sc.created_by,
            COALESCE(scm.role, sm.role) as role,
            s.name as sphere_name,
            s.color as sphere_color,
            s.icon as sphere_icon
        FROM {SCOPES_TABLE} sc
        INNER JOIN {SPHERES_TABLE} s ON sc.sphere_id = s.sphere_id
        LEFT JOIN {SCOPE_MEMBERS_TABLE} scm ON sc.scope_id = scm.scope_id AND scm.user_id = :user_id
        LEFT JOIN {SPHERE_MEMBERS_TABLE} sm ON sc.sphere_id = sm.sphere_id AND sm.user_id = :user_id
        WHERE sc.scope_id = :scope_id
          AND (scm.user_id = :user_id OR sm.user_id = :user_id)
    """
    return sql, {"scope_id": scope_id, "user_id": user_id}


def get_scopes_for_sphere_query(sphere_id: str, user_id: int) -> tuple[str, dict]:
    """Get all scopes under a specific sphere."""
    return get_scopes_query(user_id, sphere_id=sphere_id)


# ============================================
# CREATE/UPDATE QUERIES
# ============================================

def create_sphere_query(
    sphere_id: str,
    name: str,
    description: str,
    color: str,
    icon: str,
    user_id: int,
    ai_priority_weight: float = 0.5,
    gmail_label_name: str = None,
) -> tuple[str, dict]:
    """
    Create a new sphere.
    Returns the INSERT SQL and params.
    """
    sql = f"""
        INSERT INTO {SPHERES_TABLE} (
            sphere_id,
            name,
            description,
            color,
            icon,
            ai_priority_weight,
            gmail_label_name,
            is_archived,
            created_by,
            created_at,
            updated_at
        ) VALUES (
            :sphere_id,
            :name,
            :description,
            :color,
            :icon,
            :ai_priority_weight,
            :gmail_label_name,
            false,
            :user_id,
            current_timestamp(),
            current_timestamp()
        )
    """
    return sql, {
        "sphere_id": sphere_id,
        "name": name,
        "description": description,
        "color": color,
        "icon": icon,
        "ai_priority_weight": ai_priority_weight,
        "gmail_label_name": gmail_label_name,
        "user_id": user_id,
    }


def add_sphere_member_query(
    sphere_id: str,
    user_id: int,
    role: str = "owner",
) -> tuple[str, dict]:
    """
    Add a user as a member of a sphere.
    """
    sql = f"""
        INSERT INTO {SPHERE_MEMBERS_TABLE} (
            sphere_id,
            user_id,
            role,
            created_at
        ) VALUES (
            :sphere_id,
            :user_id,
            :role,
            current_timestamp()
        )
    """
    return sql, {
        "sphere_id": sphere_id,
        "user_id": user_id,
        "role": role,
    }


# ============================================
# SCOPE CREATE/UPDATE QUERIES
# ============================================

def create_scope_query(
    scope_id: str,
    sphere_id: str,
    name: str,
    description: str,
    color: str,
    user_id: int,
    full_name: str = None,
    ai_priority_weight: float = 0.5,
    gmail_label_name: str = None,
) -> tuple[str, dict]:
    """
    Create a new scope under a sphere.
    """
    sql = f"""
        INSERT INTO {SCOPES_TABLE} (
            scope_id,
            sphere_id,
            name,
            full_name,
            description,
            color,
            ai_priority_weight,
            gmail_label_name,
            is_archived,
            created_by,
            created_at,
            updated_at
        ) VALUES (
            :scope_id,
            :sphere_id,
            :name,
            :full_name,
            :description,
            :color,
            :ai_priority_weight,
            :gmail_label_name,
            false,
            :user_id,
            current_timestamp(),
            current_timestamp()
        )
    """
    return sql, {
        "scope_id": scope_id,
        "sphere_id": sphere_id,
        "name": name,
        "full_name": full_name,
        "description": description,
        "color": color,
        "ai_priority_weight": ai_priority_weight,
        "gmail_label_name": gmail_label_name,
        "user_id": user_id,
    }


def add_scope_member_query(
    scope_id: str,
    user_id: int,
    role: str = "owner",
) -> tuple[str, dict]:
    """
    Add a user as a member of a scope.
    """
    sql = f"""
        INSERT INTO {SCOPE_MEMBERS_TABLE} (
            scope_id,
            user_id,
            role,
            created_at
        ) VALUES (
            :scope_id,
            :user_id,
            :role,
            current_timestamp()
        )
    """
    return sql, {
        "scope_id": scope_id,
        "user_id": user_id,
        "role": role,
    }


# ============================================
# STATS QUERIES
# ============================================

def get_scope_stats_query(user_id: int) -> tuple[str, dict]:
    """
    Get task counts per scope for the user.
    Returns: scope_id, total_tasks, open_tasks, completed_tasks
    """
    sql = f"""
        SELECT 
            t.scope_id,
            COUNT(*) as total_tasks,
            SUM(CASE WHEN t.status != 'completed' AND t.status != 'cancelled' THEN 1 ELSE 0 END) as open_tasks,
            SUM(CASE WHEN t.status = 'completed' THEN 1 ELSE 0 END) as completed_tasks
        FROM {TASKS_TABLE} t
        WHERE t.user_id = :user_id
          AND t.scope_id IS NOT NULL
        GROUP BY t.scope_id
    """
    return sql, {"user_id": user_id}


def get_sphere_stats_query(user_id: int) -> tuple[str, dict]:
    """
    Get task counts per sphere for the user.
    Returns: sphere_id, total_tasks, open_tasks, completed_tasks
    """
    sql = f"""
        SELECT 
            t.sphere_id,
            COUNT(*) as total_tasks,
            SUM(CASE WHEN t.status != 'completed' AND t.status != 'cancelled' THEN 1 ELSE 0 END) as open_tasks,
            SUM(CASE WHEN t.status = 'completed' THEN 1 ELSE 0 END) as completed_tasks
        FROM {TASKS_TABLE} t
        WHERE t.user_id = :user_id
          AND t.sphere_id IS NOT NULL
        GROUP BY t.sphere_id
    """
    return sql, {"user_id": user_id}
