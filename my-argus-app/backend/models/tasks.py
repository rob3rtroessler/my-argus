# my-argus-app/backend/models/tasks.py
"""Pydantic models for Tasks."""
from typing import Optional, List
from datetime import date, datetime
from pydantic import BaseModel, Field


class TaskBase(BaseModel):
    """Base task fields for create/update."""
    title: str
    description: Optional[str] = None
    status: str = "pending"  # pending, in_progress, completed, cancelled
    priority: Optional[str] = "medium"  # low, medium, high, urgent
    estimated_minutes: Optional[int] = None
    energy_level: Optional[str] = None  # high_focus, medium, low_energy
    
    # Classification
    sphere_id: Optional[str] = None
    scope_id: Optional[str] = None
    
    # Scheduling
    due_date: Optional[datetime] = None  # Full datetime for deadline with time
    scheduled_start: Optional[datetime] = None
    scheduled_end: Optional[datetime] = None
    recurrence_rule: Optional[str] = None
    
    # Dependencies
    parent_task_id: Optional[str] = None
    blocked_by_task_ids: Optional[List[str]] = None
    
    # Related items
    related_message_ids: Optional[List[str]] = None
    related_note_ids: Optional[List[str]] = None
    related_event_ids: Optional[List[str]] = None
    
    # AI & Optimization
    ai_generated: Optional[bool] = False
    ai_reasoning: Optional[str] = None
    optimization_status: Optional[str] = "manual_init"  # manual_init, ai_optimized, manual_override, ai_acknowledged
    reasoning_history: Optional[List[dict]] = None  # Array of change records
    last_ai_optimization_at: Optional[datetime] = None
    
    # Metadata
    tags: Optional[List[str]] = None
    source: Optional[str] = "manual"  # manual, email, calendar, ai
    source_id: Optional[str] = None


class TaskCreate(TaskBase):
    """Task creation model."""
    pass


class TaskUpdate(BaseModel):
    """Task update model - all fields optional."""
    title: Optional[str] = None
    description: Optional[str] = None
    status: Optional[str] = None
    priority: Optional[str] = None
    estimated_minutes: Optional[int] = None
    energy_level: Optional[str] = None
    sphere_id: Optional[str] = None
    scope_id: Optional[str] = None
    due_date: Optional[datetime] = None  # Full datetime for deadline with time
    scheduled_start: Optional[datetime] = None
    scheduled_end: Optional[datetime] = None
    recurrence_rule: Optional[str] = None
    parent_task_id: Optional[str] = None
    blocked_by_task_ids: Optional[List[str]] = None
    related_message_ids: Optional[List[str]] = None
    related_note_ids: Optional[List[str]] = None
    related_event_ids: Optional[List[str]] = None
    ai_generated: Optional[bool] = None
    ai_reasoning: Optional[str] = None
    optimization_status: Optional[str] = None
    reasoning_history: Optional[List[dict]] = None
    last_ai_optimization_at: Optional[datetime] = None
    tags: Optional[List[str]] = None


class Task(TaskBase):
    """Full task model with DB fields."""
    task_id: str
    user_id: int
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    
    # Joined fields (optional, from views)
    sphere_name: Optional[str] = None
    scope_name: Optional[str] = None
    
    class Config:
        from_attributes = True
