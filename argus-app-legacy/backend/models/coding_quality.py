# argus-app/backend/models/coding_quality.py
"""
Pydantic models for Coding Quality API endpoints.
Includes models for rule IDs, case summaries, and comments.
"""
from typing import Optional, List, Any, Literal
from pydantic import BaseModel, Field, field_validator
from datetime import datetime

from backend.models.common import StandardEnvelope, TimingInfo


class CodingQualityRuleIdRow(BaseModel):
    """Single rule ID with metadata."""
    rule_id: Optional[str] = None
    case_count: Optional[int] = None
    service_line_count: Optional[int] = None
    service_lines: Optional[List[str]] = None
    earliest_date: Optional[str] = None  # Date as ISO string
    latest_date: Optional[str] = None    # Date as ISO string


class CodingQualityRuleIdsFilters(BaseModel):
    """Filters applied to the rule_ids query."""
    health_system: Optional[str] = None


class CodingQualityRuleIdsResponse(StandardEnvelope):
    """Response envelope for /api/coding_quality/rule_ids."""
    mode: str = Field(..., description="Authentication mode (local or app)")
    filters: CodingQualityRuleIdsFilters
    rows: List[dict]  # Keep as dict for now to match existing behavior
    timing: TimingInfo


class CodingQualitySummaryFilters(BaseModel):
    """Filters applied to the summary query."""
    rule_id: str
    health_system: Optional[str] = None
    limit: Optional[int] = None


class CodingQualitySummaryResponse(StandardEnvelope):
    """Response envelope for /api/coding_quality/summary."""
    mode: str = Field(..., description="Authentication mode (local or app)")
    filters: CodingQualitySummaryFilters
    rows: List[dict]  # Keep as dict - complex nested structure
    timing: TimingInfo


# =============================================================================
# Comments Models
# =============================================================================

class CommentRow(BaseModel):
    """
    Represents a single row from the silver_coding_quality_case_comments table.
    Maps directly to the database schema.
    """
    comment_id: int = Field(..., description="Auto-generated unique identifier")
    case_id: str = Field(..., description="Unique identifier for the coding quality case")
    user_email: str = Field(..., description="Email of the user who created the comment")
    comment_location: Literal["GENERAL", "ICD", "CPT", "MODIFIER"] = Field(
        ..., 
        description="Location of the comment (GENERAL, ICD, CPT, or MODIFIER)"
    )
    code_value: Optional[str] = Field(
        None, 
        description="Specific code value (e.g., R41.82) - NULL for GENERAL comments"
    )
    comment_text: str = Field(..., description="The actual comment text")
    created_at: datetime = Field(..., description="Timestamp when the comment was created")
    updated_at: Optional[datetime] = Field(None, description="Timestamp when the comment was last updated")
    is_deleted: bool = Field(default=False, description="Soft delete flag")
    deleted_at: Optional[datetime] = Field(None, description="Timestamp when the comment was soft deleted")


class CommentCreate(BaseModel):
    """
    Request body for creating a new comment.
    User email is automatically injected from the authenticated user.
    """
    case_id: str = Field(..., description="Unique identifier for the coding quality case")
    comment_location: Literal["GENERAL", "ICD", "CPT", "MODIFIER"] = Field(
        ..., 
        description="Location of the comment (GENERAL, ICD, CPT, or MODIFIER)"
    )
    code_value: Optional[str] = Field(
        None, 
        description="Specific code value (e.g., R41.82) - Required for ICD/CPT/MODIFIER, NULL for GENERAL"
    )
    comment_text: str = Field(
        ..., 
        min_length=1, 
        max_length=5000,
        description="The comment text (1-5000 characters)"
    )

    @field_validator('comment_text')
    @classmethod
    def validate_comment_text(cls, v: str) -> str:
        """Ensure comment text is not empty or just whitespace."""
        if not v or not v.strip():
            raise ValueError("Comment text cannot be empty or whitespace only")
        return v.strip()

    @field_validator('code_value')
    @classmethod
    def validate_code_value_for_location(cls, v: Optional[str], info) -> Optional[str]:
        """
        Validate that code_value is:
        - NULL for GENERAL comments
        - NOT NULL for ICD/CPT/MODIFIER comments
        """
        location = info.data.get('comment_location')
        
        if location == 'GENERAL' and v is not None:
            raise ValueError("code_value must be NULL for GENERAL comments")
        
        if location in ['ICD', 'CPT', 'MODIFIER'] and not v:
            raise ValueError(f"code_value is required for {location} comments")
        
        return v


class CommentUpdate(BaseModel):
    """
    Request body for updating an existing comment (future feature).
    Only the comment text can be updated.
    """
    comment_text: str = Field(
        ..., 
        min_length=1, 
        max_length=5000,
        description="The updated comment text (1-5000 characters)"
    )

    @field_validator('comment_text')
    @classmethod
    def validate_comment_text(cls, v: str) -> str:
        """Ensure comment text is not empty or just whitespace."""
        if not v or not v.strip():
            raise ValueError("Comment text cannot be empty or whitespace only")
        return v.strip()


class CommentsResponse(StandardEnvelope):
    """
    Standard API response for comments endpoints.
    Extends StandardEnvelope with comments-specific data.
    """
    rows: List[CommentRow] = Field(default_factory=list, description="List of comment rows")


class CommentCreateResponse(BaseModel):
    """
    Response after successfully creating a comment.
    Returns the created comment with its auto-generated comment_id.
    """
    comment_id: int = Field(..., description="Auto-generated unique identifier of the created comment")
    case_id: str = Field(..., description="Case ID the comment belongs to")
    user_email: str = Field(..., description="Email of the user who created the comment")
    comment_location: str = Field(..., description="Location of the comment")
    code_value: Optional[str] = Field(None, description="Code value if applicable")
    comment_text: str = Field(..., description="The comment text")
    created_at: datetime = Field(..., description="Timestamp when created")
    request_id: str = Field(..., description="Request ID for tracking")


# =============================================================================
# Kaleidoscope Configuration Models
# =============================================================================

class ConfigRow(BaseModel):
    """
    Represents a single row from the silver_coding_quality_configs table.
    Maps directly to the database schema.
    """
    config_id: int = Field(..., description="Auto-generated unique identifier")
    config_name: str = Field(..., description="Display name of the configuration")
    config_description: Optional[str] = Field(None, description="Short description")
    user_email: str = Field(..., description="Email of the user who created the config")
    rule_id: Optional[str] = Field(None, description="Specific rule ID this applies to (NULL if global)")
    is_global: bool = Field(default=False, description="If true, applies to all rule IDs")
    is_public: bool = Field(default=False, description="If true, visible to all users")
    config_json: str = Field(..., description="Full configuration as JSON string")
    created_at: datetime = Field(..., description="Timestamp when created")
    updated_at: Optional[datetime] = Field(None, description="Timestamp when last updated")
    is_deleted: bool = Field(default=False, description="Soft delete flag")
    deleted_at: Optional[datetime] = Field(None, description="Timestamp when soft deleted")


class ConfigCreate(BaseModel):
    """
    Request body for creating a new configuration.
    User email is automatically injected from the authenticated user.
    """
    config_name: str = Field(
        ..., 
        min_length=1, 
        max_length=200,
        description="Display name of the configuration"
    )
    config_description: Optional[str] = Field(
        None, 
        max_length=1000,
        description="Short description of what this configuration shows"
    )
    rule_id: Optional[str] = Field(
        None, 
        description="Specific rule ID this applies to (NULL for global)"
    )
    is_global: bool = Field(
        default=False, 
        description="If true, applies to all rule IDs"
    )
    is_public: bool = Field(
        default=False, 
        description="If true, visible to all users; if false, only creator can see"
    )
    config_json: str = Field(
        ..., 
        description="Full configuration as JSON string"
    )

    @field_validator('config_name')
    @classmethod
    def validate_config_name(cls, v: str) -> str:
        """Ensure config name is not empty or just whitespace."""
        if not v or not v.strip():
            raise ValueError("Configuration name cannot be empty or whitespace only")
        return v.strip()

    @field_validator('config_json')
    @classmethod
    def validate_config_json(cls, v: str) -> str:
        """Ensure config_json is valid JSON."""
        import json
        try:
            json.loads(v)
        except json.JSONDecodeError as e:
            raise ValueError(f"config_json must be valid JSON: {e}")
        return v


class ConfigUpdate(BaseModel):
    """
    Request body for updating an existing configuration.
    All fields are optional - only provided fields will be updated.
    """
    config_name: Optional[str] = Field(
        None, 
        min_length=1, 
        max_length=200,
        description="Updated display name"
    )
    config_description: Optional[str] = Field(
        None, 
        max_length=1000,
        description="Updated description"
    )
    is_global: Optional[bool] = Field(
        None, 
        description="Updated global flag"
    )
    is_public: Optional[bool] = Field(
        None, 
        description="Updated public flag"
    )
    config_json: Optional[str] = Field(
        None, 
        description="Updated configuration JSON"
    )

    @field_validator('config_name')
    @classmethod
    def validate_config_name(cls, v: Optional[str]) -> Optional[str]:
        """Ensure config name is not empty or just whitespace."""
        if v is not None and not v.strip():
            raise ValueError("Configuration name cannot be empty or whitespace only")
        return v.strip() if v else v

    @field_validator('config_json')
    @classmethod
    def validate_config_json(cls, v: Optional[str]) -> Optional[str]:
        """Ensure config_json is valid JSON if provided."""
        if v is not None:
            import json
            try:
                json.loads(v)
            except json.JSONDecodeError as e:
                raise ValueError(f"config_json must be valid JSON: {e}")
        return v


class ConfigsResponse(StandardEnvelope):
    """
    Standard API response for configurations endpoints.
    Extends StandardEnvelope with configs-specific data.
    """
    rows: List[ConfigRow] = Field(default_factory=list, description="List of configuration rows")


class ConfigCreateResponse(BaseModel):
    """
    Response after successfully creating a configuration.
    Returns the created config with its auto-generated config_id.
    """
    config_id: int = Field(..., description="Auto-generated unique identifier")
    config_name: str = Field(..., description="Display name")
    config_description: Optional[str] = Field(None, description="Description")
    user_email: str = Field(..., description="Email of the creator")
    rule_id: Optional[str] = Field(None, description="Rule ID if not global")
    is_global: bool = Field(..., description="Global flag")
    is_public: bool = Field(..., description="Public flag")
    created_at: datetime = Field(..., description="Timestamp when created")
    request_id: str = Field(..., description="Request ID for tracking")

