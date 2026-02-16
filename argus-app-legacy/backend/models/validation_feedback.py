# argus-app/backend/models/validation_feedback.py
"""
Pydantic models for Customer Validation Feedback API endpoints.
Handles feedback (agree/disagree) on constitution case codes with history tracking.
"""
from typing import Optional, List, Literal
from pydantic import BaseModel, Field, field_validator
from datetime import datetime


class ValidationFeedbackRow(BaseModel):
    """
    Represents a single feedback entry from the validation_case_feedback table.
    Maps directly to the database schema.
    """
    feedback_id: str = Field(..., description="UUID primary key")
    case_id: str = Field(..., description="Reference to constitution case")
    code_value: str = Field(..., description="The CPT/ICD/Modifier code, or 'CASE' for case-level")
    code_type: Literal["CPT", "ICD", "MODIFIER", "CASE"] = Field(
        ..., 
        description="Type of code (CPT, ICD, MODIFIER, or CASE for case-level)"
    )
    feedback_type: Literal["agree", "disagree", "note"] = Field(
        ..., 
        description="User's feedback (agree, disagree, or note for case-level)"
    )
    comment: Optional[str] = Field(
        None, 
        description="Optional comment text"
    )
    user_email: str = Field(..., description="Email of user who submitted")
    tenant: Optional[str] = Field(None, description="Customer/tenant for RBAC")
    is_current: bool = Field(
        default=True, 
        description="TRUE = latest/active feedback, FALSE = historical"
    )
    created_at: datetime = Field(..., description="When feedback was submitted")
    superseded_at: Optional[datetime] = Field(
        None, 
        description="When this feedback was replaced (NULL if current)"
    )


class ValidationFeedbackCreate(BaseModel):
    """
    Request body for creating/updating feedback on a code.
    When submitted, any existing current feedback is moved to history.
    For case-level notes, use code_value='CASE', code_type='CASE', feedback_type='note'.
    """
    case_id: str = Field(..., description="Reference to constitution case")
    code_value: str = Field(..., description="The CPT/ICD/Modifier code, or 'CASE' for case-level")
    code_type: Literal["CPT", "ICD", "MODIFIER", "CASE"] = Field(
        ..., 
        description="Type of code (CPT, ICD, MODIFIER, or CASE for case-level)"
    )
    feedback_type: Literal["agree", "disagree", "note"] = Field(
        ..., 
        description="User's feedback (agree, disagree, or note for case-level)"
    )
    comment: Optional[str] = Field(
        None, 
        max_length=5000,
        description="Optional comment (max 5000 characters)"
    )

    @field_validator('comment')
    @classmethod
    def validate_comment(cls, v: Optional[str]) -> Optional[str]:
        """Strip whitespace from comment if provided."""
        if v is not None:
            v = v.strip()
            if not v:
                return None
        return v


class ValidationFeedbackUpdate(BaseModel):
    """
    Request body for updating an existing feedback entry.
    Only comment can be updated (feedback_type change requires new submission).
    """
    comment: Optional[str] = Field(
        None, 
        max_length=5000,
        description="Updated comment text"
    )

    @field_validator('comment')
    @classmethod
    def validate_comment(cls, v: Optional[str]) -> Optional[str]:
        """Strip whitespace from comment if provided."""
        if v is not None:
            v = v.strip()
            if not v:
                return None
        return v


class ValidationFeedbackResponse(BaseModel):
    """
    Response for feedback endpoints.
    """
    success: bool = Field(default=True)
    feedback: Optional[ValidationFeedbackRow] = Field(
        None, 
        description="The created/updated feedback entry"
    )
    request_id: str = Field(..., description="Request ID for tracking")


class ValidationFeedbackListResponse(BaseModel):
    """
    Response for listing feedback entries (current + history).
    """
    success: bool = Field(default=True)
    current: Optional[ValidationFeedbackRow] = Field(
        None, 
        description="Current/active feedback (if any)"
    )
    history: List[ValidationFeedbackRow] = Field(
        default_factory=list, 
        description="Historical feedback entries"
    )
    request_id: str = Field(..., description="Request ID for tracking")


class CaseFeedbackSummary(BaseModel):
    """
    Summary of feedback for a single case (used in case list).
    """
    case_id: str = Field(..., description="Case ID")
    feedback_count: int = Field(default=0, description="Total feedback entries")
    current_feedback_type: Optional[Literal["agree", "disagree", "note"]] = Field(
        None, 
        description="Current feedback status (if any)"
    )
    has_current_feedback: bool = Field(
        default=False, 
        description="Whether there is current feedback"
    )


class CaseFeedbackSummaryResponse(BaseModel):
    """
    Response for bulk feedback summary (for case list).
    """
    success: bool = Field(default=True)
    summaries: List[CaseFeedbackSummary] = Field(
        default_factory=list, 
        description="Feedback summaries per case"
    )
    request_id: str = Field(..., description="Request ID for tracking")

