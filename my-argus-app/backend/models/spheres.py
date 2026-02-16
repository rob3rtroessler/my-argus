# my-argus-app/backend/models/spheres.py
"""Pydantic models for Spheres and Scopes."""
from typing import Optional
from datetime import datetime
from pydantic import BaseModel, Field


class SphereBase(BaseModel):
    """Base sphere fields."""
    name: str
    description: Optional[str] = None
    color: Optional[str] = None
    icon: Optional[str] = None
    ai_principles: Optional[str] = None  # JSON string
    ai_voice: Optional[str] = None  # JSON string
    ai_priority_weight: Optional[float] = None
    gmail_label_name: Optional[str] = None
    is_archived: Optional[bool] = False


class Sphere(SphereBase):
    """Full sphere model with DB fields."""
    sphere_id: str = Field(alias="sphere_id")
    created_by: Optional[int] = None
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None
    role: Optional[str] = None  # From membership join
    
    # Frontend compatibility - map sphere_id to id
    @property
    def id(self) -> str:
        return self.sphere_id
    
    class Config:
        from_attributes = True
        populate_by_name = True


class ScopeBase(BaseModel):
    """Base scope fields."""
    name: str
    sphere_id: str
    full_name: Optional[str] = None
    description: Optional[str] = None
    color: Optional[str] = None
    icon: Optional[str] = None
    ai_principles: Optional[str] = None  # JSON string
    ai_voice: Optional[str] = None  # JSON string
    ai_priority_weight: Optional[float] = None
    gmail_label_name: Optional[str] = None
    is_archived: Optional[bool] = False


class Scope(ScopeBase):
    """Full scope model with DB fields."""
    scope_id: str = Field(alias="scope_id")
    created_by: Optional[int] = None
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None
    role: Optional[str] = None  # From membership join
    
    # Joined from sphere
    sphere_name: Optional[str] = None
    sphere_color: Optional[str] = None
    sphere_icon: Optional[str] = None
    
    # Frontend compatibility - map scope_id to id
    @property
    def id(self) -> str:
        return self.scope_id
    
    class Config:
        from_attributes = True
        populate_by_name = True
