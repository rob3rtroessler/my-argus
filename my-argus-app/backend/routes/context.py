"""
Context Items API Routes

Handles CRUD operations for user context items:
- Values (highest order - who do I want to be)
- Principles (general guiding principles)
- Intentions (goals - what do I want to achieve)
- Reasoning (how do I approach problems)
- Style (what style do I apply)
"""

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from typing import Optional, List
from datetime import datetime
import uuid

from backend.dependencies import get_database, get_current_user, Database, User

router = APIRouter(prefix="/context", tags=["context"])

# Valid context item types in hierarchy order
CONTEXT_TYPES = ['value', 'principle', 'intention', 'reasoning', 'style']


class ContextItemCreate(BaseModel):
    type: str
    title: str
    content: Optional[str] = None
    examples: Optional[List[str]] = None
    scope_ids: Optional[List[str]] = None
    priority: Optional[int] = 0
    is_active: Optional[bool] = True


class ContextItemUpdate(BaseModel):
    type: Optional[str] = None
    title: Optional[str] = None
    content: Optional[str] = None
    examples: Optional[List[str]] = None
    scope_ids: Optional[List[str]] = None
    priority: Optional[int] = None
    is_active: Optional[bool] = None


@router.get("/types/hierarchy")
def get_context_types():
    """Get the context type hierarchy with descriptions."""
    return {
        "types": [
            {
                "type": "value",
                "order": 1,
                "label": "Values",
                "description": "Highest order - Who do I want to be?",
                "question": "What kind of person do I aspire to be?"
            },
            {
                "type": "principle",
                "order": 2,
                "label": "Principles",
                "description": "General guiding principles",
                "question": "What rules guide my decisions?"
            },
            {
                "type": "intention",
                "order": 3,
                "label": "Intentions",
                "description": "Goals - What do I want to achieve?",
                "question": "What outcomes am I working toward?"
            },
            {
                "type": "reasoning",
                "order": 4,
                "label": "Reasoning",
                "description": "The how - How do I approach problems?",
                "question": "What mental models do I use?"
            },
            {
                "type": "style",
                "order": 5,
                "label": "Style",
                "description": "The second part of how - What style do I apply?",
                "question": "How do I communicate and work?"
            }
        ]
    }


@router.get("")
def list_context_items(
    type: Optional[str] = None,
    is_active: Optional[bool] = None,
    db: Database = Depends(get_database),
    user: User = Depends(get_current_user)
):
    """List all context items for the user, optionally filtered by type."""
    conditions = ["user_id = %s"]
    params = [user.user_id]
    
    if type:
        if type not in CONTEXT_TYPES:
            raise HTTPException(status_code=400, detail=f"Invalid type. Must be one of: {CONTEXT_TYPES}")
        conditions.append("type = %s")
        params.append(type)
    
    if is_active is not None:
        conditions.append("is_active = %s")
        params.append(is_active)
    
    where_clause = " AND ".join(conditions)
    
    sql = f"""
        SELECT id, type, title, content, examples, scope_ids, priority, is_active, created_at, updated_at
        FROM context_items
        WHERE {where_clause}
        ORDER BY 
            CASE type 
                WHEN 'value' THEN 1
                WHEN 'principle' THEN 2
                WHEN 'intention' THEN 3
                WHEN 'reasoning' THEN 4
                WHEN 'style' THEN 5
            END,
            priority ASC,
            created_at ASC
    """
    
    return db.fetch_all(sql, tuple(params))


@router.get("/{item_id}")
def get_context_item(
    item_id: str,
    db: Database = Depends(get_database),
    user: User = Depends(get_current_user)
):
    """Get a specific context item by ID."""
    sql = """
        SELECT id, type, title, content, examples, scope_ids, priority, is_active, created_at, updated_at
        FROM context_items
        WHERE id = %s AND user_id = %s
    """
    
    row = db.fetch_one(sql, (item_id, user.user_id))
    
    if not row:
        raise HTTPException(status_code=404, detail="Context item not found")
    
    return row


@router.post("")
def create_context_item(
    item: ContextItemCreate,
    db: Database = Depends(get_database),
    user: User = Depends(get_current_user)
):
    """Create a new context item."""
    if item.type not in CONTEXT_TYPES:
        raise HTTPException(status_code=400, detail=f"Invalid type. Must be one of: {CONTEXT_TYPES}")
    
    item_id = f"ctx_{uuid.uuid4().hex[:12]}"
    
    sql = """
        INSERT INTO context_items (id, user_id, type, title, content, examples, scope_ids, priority, is_active)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        RETURNING id, type, title, content, examples, scope_ids, priority, is_active, created_at, updated_at
    """
    
    params = (
        item_id,
        user.user_id,
        item.type,
        item.title,
        item.content,
        item.examples,
        item.scope_ids or [],
        item.priority or 0,
        item.is_active if item.is_active is not None else True,
    )
    
    return db.insert_returning(sql, params)


@router.patch("/{item_id}")
def update_context_item(
    item_id: str,
    updates: ContextItemUpdate,
    db: Database = Depends(get_database),
    user: User = Depends(get_current_user)
):
    """Update a context item."""
    if updates.type and updates.type not in CONTEXT_TYPES:
        raise HTTPException(status_code=400, detail=f"Invalid type. Must be one of: {CONTEXT_TYPES}")
    
    # Build update fields dynamically
    set_parts = []
    params = []
    
    if updates.type is not None:
        set_parts.append("type = %s")
        params.append(updates.type)
    if updates.title is not None:
        set_parts.append("title = %s")
        params.append(updates.title)
    if updates.content is not None:
        set_parts.append("content = %s")
        params.append(updates.content)
    if updates.examples is not None:
        set_parts.append("examples = %s")
        params.append(updates.examples)
    if updates.scope_ids is not None:
        set_parts.append("scope_ids = %s")
        params.append(updates.scope_ids)
    if updates.priority is not None:
        set_parts.append("priority = %s")
        params.append(updates.priority)
    if updates.is_active is not None:
        set_parts.append("is_active = %s")
        params.append(updates.is_active)
    
    if not set_parts:
        raise HTTPException(status_code=400, detail="No fields to update")
    
    set_parts.append("updated_at = CURRENT_TIMESTAMP")
    
    # Add WHERE params at the end
    params.extend([item_id, user.user_id])
    
    sql = f"""
        UPDATE context_items
        SET {', '.join(set_parts)}
        WHERE id = %s AND user_id = %s
        RETURNING id, type, title, content, examples, scope_ids, priority, is_active, created_at, updated_at
    """
    
    row = db.insert_returning(sql, tuple(params))
    
    if not row:
        raise HTTPException(status_code=404, detail="Context item not found")
    
    return row


@router.delete("/{item_id}")
def delete_context_item(
    item_id: str,
    db: Database = Depends(get_database),
    user: User = Depends(get_current_user)
):
    """Delete a context item."""
    sql = """
        DELETE FROM context_items
        WHERE id = %s AND user_id = %s
        RETURNING id
    """
    
    row = db.insert_returning(sql, (item_id, user.user_id))
    
    if not row:
        raise HTTPException(status_code=404, detail="Context item not found")
    
    return {"deleted": True, "id": item_id}
