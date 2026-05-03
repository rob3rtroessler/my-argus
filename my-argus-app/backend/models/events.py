# my-argus-app/backend/models/events.py
"""Pydantic models for Events - aligned with 005_partitioned_entities.sql schema."""
from typing import Optional, List
from datetime import datetime
from pydantic import BaseModel


class EventCreate(BaseModel):
    """Event creation model - only fields that exist in the database."""
    title: str
    description: Optional[str] = None
    location: Optional[str] = None
    
    # Timing
    start_time: datetime
    end_time: Optional[datetime] = None
    is_all_day: Optional[bool] = False
    timezone: Optional[str] = None
    recurrence_rule: Optional[str] = None
    
    # Classification
    sphere_id: Optional[str] = None
    scope_id: Optional[str] = None
    
    # Type & Status
    event_type: Optional[str] = "event"
    status: Optional[str] = "confirmed"
    
    # Google Calendar (optional, for synced events)
    gcal_id: Optional[str] = None
    
    # Classification metadata
    classification_source: Optional[str] = None


class EventUpdate(BaseModel):
    """Event update model - all fields optional."""
    title: Optional[str] = None
    description: Optional[str] = None
    location: Optional[str] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    is_all_day: Optional[bool] = None
    timezone: Optional[str] = None
    recurrence_rule: Optional[str] = None
    sphere_id: Optional[str] = None
    scope_id: Optional[str] = None
    event_type: Optional[str] = None
    status: Optional[str] = None
    classification_source: Optional[str] = None


class Event(BaseModel):
    """Full event model with DB fields."""
    event_id: str
    user_id: int
    scope_id: str
    
    # Core content
    title: str
    description: Optional[str] = None
    location: Optional[str] = None
    
    # Classification
    sphere_id: Optional[str] = None
    
    # Timing
    start_time: datetime
    end_time: Optional[datetime] = None
    is_all_day: Optional[bool] = False
    timezone: Optional[str] = None
    recurrence_rule: Optional[str] = None
    
    # Type & Status
    event_type: Optional[str] = "event"
    status: Optional[str] = "confirmed"
    
    # Google Calendar
    gcal_id: Optional[str] = None
    gcal_etag: Optional[str] = None
    gcal_html_link: Optional[str] = None
    gcal_status: Optional[str] = None
    gcal_organizer: Optional[dict] = None
    gcal_attendees: Optional[List[dict]] = None
    gcal_reminders: Optional[dict] = None
    gcal_last_synced: Optional[datetime] = None
    
    # Argus State
    argus_status: Optional[str] = "active"
    archived_at: Optional[datetime] = None
    deleted_at: Optional[datetime] = None
    
    # Classification metadata
    classification_source: Optional[str] = None
    classification_confidence: Optional[float] = None
    classified_at: Optional[datetime] = None
    ai_suggested_sphere_id: Optional[str] = None
    ai_suggested_scope_id: Optional[str] = None
    
    # Provenance
    created_by_decision_id: Optional[str] = None
    source: Optional[str] = None
    source_id: Optional[str] = None
    
    # Timestamps
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None
    
    # Joined fields (from queries)
    sphere_name: Optional[str] = None
    sphere_color: Optional[str] = None
    scope_name: Optional[str] = None
    scope_full_name: Optional[str] = None
    scope_color: Optional[str] = None
    
    class Config:
        from_attributes = True
