# argus-app/backend/services/coding_quality_service.py
"""
Business logic for Coding Quality domain.
Includes rule IDs, case summaries, and comments.
"""
from typing import Any, Optional
from fastapi import HTTPException

from backend.queries.coding_quality import (
    get_rule_ids,
    get_rule_id_cases,
    get_comments,
    insert_comment,
    get_comment_by_id,
    update_comment as update_comment_query,
    soft_delete_comment as soft_delete_comment_query,
    get_slicer_data,
)
from backend.models.coding_quality import (
    CodingQualityRuleIdsResponse,
    CodingQualityRuleIdsFilters,
    CodingQualitySummaryResponse,
    CodingQualitySummaryFilters,
    CommentsResponse,
    CommentCreate,
    CommentUpdate,
    CommentCreateResponse,
    CommentRow,
)
from backend.dependencies import User
from backend.config import settings


class CodingQualityService:
    """Service layer for Coding Quality business logic."""

    @staticmethod
    async def get_rule_ids(
        connection: Any,  # dbsql connection (no public type available)
        user: User,
        auth_mode: str,
        health_system: Optional[str] = None,
    ) -> CodingQualityRuleIdsResponse:
        """
        Get list of available rule IDs with metadata.
        
        Args:
            connection: Active Databricks SQL connection
            user: Current authenticated user
            auth_mode: Authentication mode ("local" or "app")
            health_system: Optional health system filter
            
        Returns:
            CodingQualityRuleIdsResponse with rows and timing
        """
        # Apply business rules
        # TODO: Implement health_system scoping for external customers (Phase 3)
        
        # Execute query
        rows, timing = await get_rule_ids(
            connection=connection,
            health_system=health_system,
        )
        
        # Build response
        filters = CodingQualityRuleIdsFilters(
            health_system=health_system or None,
        )
        
        return CodingQualityRuleIdsResponse(
            mode=auth_mode,
            filters=filters,
            rows=rows,
            timing=timing,
        )

    @staticmethod
    async def get_rule_id_cases(
        connection: Any,  # dbsql connection (no public type available)
        user: User,
        auth_mode: str,
        rule_id: str,
        health_system: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> CodingQualitySummaryResponse:
        """
        Get all cases for a specific rule ID.
        
        Args:
            connection: Active Databricks SQL connection
            user: Current authenticated user
            auth_mode: Authentication mode ("local" or "app")
            rule_id: Rule ID to filter cases (required)
            health_system: Optional health system filter
            limit: Optional row limit (capped by settings.MAX_ROWS)
            
        Returns:
            CodingQualitySummaryResponse with rows and timing
        """
        # Validate required parameter
        if not rule_id or not rule_id.strip():
            raise HTTPException(400, "Missing required parameter: rule_id")
        
        # Apply business rules
        # TODO: Implement health_system scoping for external customers (Phase 3)
        
        # Cap limit to prevent DoS
        effective_limit = None
        if limit:
            effective_limit = min(limit, settings.MAX_ROWS)
        
        # Execute query
        rows, timing = await get_rule_id_cases(
            connection=connection,
            rule_id=rule_id.strip(),
            health_system=health_system,
            limit=effective_limit,
        )
        
        # Build response
        filters = CodingQualitySummaryFilters(
            rule_id=rule_id.strip(),
            health_system=health_system or None,
            limit=effective_limit,
        )
        
        return CodingQualitySummaryResponse(
            mode=auth_mode,
            filters=filters,
            rows=rows,
            timing=timing,
        )

    # =========================================================================
    # Comments Service Methods
    # =========================================================================

    @staticmethod
    async def get_comments(
        connection: Any,  # dbsql connection (no public type available)
        user: User,
        auth_mode: str,
        request_id: str,
        case_id: Optional[str] = None,
        rule_id: Optional[str] = None,
        comment_location: Optional[str] = None,
        code_value: Optional[str] = None,
    ) -> CommentsResponse:
        """
        Get comments for a specific case OR all cases in a rule, optionally filtered by location and code.
        
        Args:
            connection: Active Databricks SQL connection
            user: Current authenticated user
            auth_mode: Authentication mode ("local" or "app")
            request_id: Request ID for tracking
            case_id: Unique identifier for the coding quality case (required if rule_id not set)
            rule_id: Rule ID to filter comments (optional, fetches all for rule)
            comment_location: Optional filter for location (GENERAL, ICD, CPT, MODIFIER)
            code_value: Optional filter for specific code (e.g., R41.82)
            
        Returns:
            CommentsResponse with rows and timing
        """
        # Validate required parameter
        if not case_id and not rule_id:
             raise HTTPException(400, "Missing required parameter: either case_id or rule_id must be provided")

        if case_id and not case_id.strip():
            raise HTTPException(400, "Invalid case_id parameter")

        if rule_id and not rule_id.strip():
            raise HTTPException(400, "Invalid rule_id parameter")
        
        # Validate comment_location if provided
        if comment_location and comment_location not in ['GENERAL', 'ICD', 'CPT', 'MODIFIER']:
            raise HTTPException(
                400, 
                f"Invalid comment_location: {comment_location}. Must be one of: GENERAL, ICD, CPT, MODIFIER"
            )
        
        # Validate that code_value is only provided with a specific location
        if code_value and not comment_location:
            raise HTTPException(
                400,
                "code_value can only be provided when comment_location is specified"
            )
        
        # Apply business rules
        # TODO: Implement health_system scoping for external customers (Phase 3)
        # For now, all authenticated users can see all comments
        
        # Execute query
        rows, timing = await get_comments(
            connection=connection,
            case_id=case_id.strip() if case_id else None,
            rule_id=rule_id.strip() if rule_id else None,
            comment_location=comment_location,
            code_value=code_value,
        )
        
        # Convert to CommentRow models for type safety
        comment_rows = [CommentRow(**row) for row in rows]
        
        # Build response
        filters = {}
        if case_id:
            filters["case_id"] = case_id.strip()
        if rule_id:
             filters["rule_id"] = rule_id.strip()
        if comment_location:
            filters["location"] = comment_location
        if code_value:
            filters["code_value"] = code_value
        
        return CommentsResponse(
            mode=auth_mode,
            timing=timing,
            filters=filters,
            request_id=request_id,
            rows=comment_rows,
        )

    @staticmethod
    async def create_comment(
        connection: Any,  # dbsql connection (no public type available)
        user: User,
        auth_mode: str,
        request_id: str,
        comment_data: CommentCreate,
    ) -> CommentCreateResponse:
        """
        Create a new comment on a coding quality case.
        
        Args:
            connection: Active Databricks SQL connection
            user: Current authenticated user (email will be auto-injected)
            auth_mode: Authentication mode ("local" or "app")
            request_id: Request ID for tracking
            comment_data: Comment data from request body (validated by Pydantic)
            
        Returns:
            CommentCreateResponse with created comment details
            
        Note:
            - user_email is automatically set from the authenticated user
            - Pydantic validation ensures comment_text is not empty
            - Pydantic validation ensures code_value logic (NULL for GENERAL, NOT NULL for others)
        """
        # Apply business rules
        # TODO: Implement health_system scoping for external customers (Phase 3)
        # For now, all authenticated users can comment on all cases
        
        # Additional validation: Ensure comment_text is not too long (already in Pydantic, but double-check)
        if len(comment_data.comment_text) > 5000:
            raise HTTPException(
                400,
                "Comment text exceeds maximum length of 5000 characters"
            )
        
        # Execute query with user's email
        created_comment, timing = await insert_comment(
            connection=connection,
            case_id=comment_data.case_id,
            user_email=user.email,  # Auto-inject from authenticated user
            comment_location=comment_data.comment_location,
            comment_text=comment_data.comment_text,
            code_value=comment_data.code_value,
        )
        
        # Build response
        return CommentCreateResponse(
            comment_id=created_comment['comment_id'],
            case_id=created_comment['case_id'],
            user_email=created_comment['user_email'],
            comment_location=created_comment['comment_location'],
            code_value=created_comment.get('code_value'),
            comment_text=created_comment['comment_text'],
            created_at=created_comment['created_at'],
            request_id=request_id,
        )
    
    @staticmethod
    async def update_comment(
        connection,
        user: User,
        comment_id: int,
        comment_data: CommentUpdate,
        auth_mode: str,
        request_id: str,
    ) -> CommentRow:
        """
        Update an existing comment's text.
        
        Business Rules:
            - Only the comment owner can update their comment
            - Cannot update soft-deleted comments
            - Comment text must be valid (Pydantic validation)
        
        Args:
            connection: Databricks SQL connection
            user: Authenticated user making the request
            comment_id: ID of the comment to update
            comment_data: CommentUpdate containing new comment_text
            auth_mode: Authentication mode (local/app)
            request_id: Request ID for tracking
            
        Returns:
            CommentRow: Updated comment data
            
        Raises:
            HTTPException: 404 if comment not found or already deleted
            HTTPException: 403 if user doesn't own the comment
            HTTPException: 400 if validation fails
        """
        # Fetch the existing comment (including deleted ones for proper error handling)
        existing_comment, _ = await get_comment_by_id(
            connection=connection,
            comment_id=comment_id
        )
        
        # Check if comment exists
        if not existing_comment:
            raise HTTPException(
                status_code=404,
                detail=f"Comment {comment_id} not found"
            )
        
        # Check if comment is already deleted
        if existing_comment.get('is_deleted', 0) == 1:
            raise HTTPException(
                status_code=404,
                detail=f"Comment {comment_id} has been deleted and cannot be updated"
            )
        
        # Check ownership: only the owner can update their comment
        if existing_comment['user_email'] != user.email:
            raise HTTPException(
                status_code=403,
                detail=f"You do not have permission to update this comment. Only the comment owner ({existing_comment['user_email']}) can edit it."
            )
        
        # Additional validation: Ensure comment_text is not too long
        if len(comment_data.comment_text) > 5000:
            raise HTTPException(
                status_code=400,
                detail="Comment text exceeds maximum length of 5000 characters"
            )
        
        # Execute update
        updated_comment, timing = await update_comment_query(
            connection=connection,
            comment_id=comment_id,
            comment_text=comment_data.comment_text
        )
        
        # Convert to CommentRow model
        return CommentRow(**updated_comment)
    
    @staticmethod
    async def delete_comment(
        connection,
        user: User,
        comment_id: int,
        auth_mode: str,
        request_id: str,
    ) -> dict:
        """
        Soft delete an existing comment.
        
        Business Rules:
            - Only the comment owner can delete their comment
            - Cannot delete already soft-deleted comments
            - Soft delete sets is_deleted=1 and deleted_at timestamp
        
        Args:
            connection: Databricks SQL connection
            user: Authenticated user making the request
            comment_id: ID of the comment to delete
            auth_mode: Authentication mode (local/app)
            request_id: Request ID for tracking
            
        Returns:
            dict: Success message with request_id
            
        Raises:
            HTTPException: 404 if comment not found or already deleted
            HTTPException: 403 if user doesn't own the comment
        """
        # Fetch the existing comment (including deleted ones for proper error handling)
        existing_comment, _ = await get_comment_by_id(
            connection=connection,
            comment_id=comment_id
        )
        
        # Check if comment exists
        if not existing_comment:
            raise HTTPException(
                status_code=404,
                detail=f"Comment {comment_id} not found"
            )
        
        # Check if comment is already deleted
        if existing_comment.get('is_deleted', 0) == 1:
            raise HTTPException(
                status_code=404,
                detail=f"Comment {comment_id} has already been deleted"
            )
        
        # Check ownership: only the owner can delete their comment
        if existing_comment['user_email'] != user.email:
            raise HTTPException(
                status_code=403,
                detail=f"You do not have permission to delete this comment. Only the comment owner ({existing_comment['user_email']}) can delete it."
            )
        
        # Execute soft delete
        success, timing = await soft_delete_comment_query(
            connection=connection,
            comment_id=comment_id
        )
        
        if not success:
            raise HTTPException(
                status_code=500,
                detail=f"Failed to delete comment {comment_id}"
            )
        
        # Return success message
        return {
            "success": True,
            "message": f"Comment {comment_id} deleted successfully",
            "request_id": request_id,
        }
    
    @staticmethod
    async def get_slicer_data(
        connection: Any,  # dbsql connection
        user: User,
        auth_mode: str,
        rule_id: str,
        health_system: Optional[str] = None,
    ):
        """
        Get slicer data for bar chart visualization.
        
        Args:
            connection: Active Databricks SQL connection
            user: Current authenticated user
            auth_mode: Authentication mode ("local" or "app")
            rule_id: Rule ID to filter by (required)
            health_system: Optional health system filter
            
        Returns:
            Dict with rows and metadata
        """
        # Validate rule_id is provided
        if not rule_id or not rule_id.strip():
            raise HTTPException(
                status_code=400,
                detail="rule_id is required"
            )
        
        # Execute query
        rows, timing = await get_slicer_data(
            connection=connection,
            rule_id=rule_id.strip(),
            health_system=health_system
        )
        
        # Build response
        return {
            "rows": rows,
            "row_count": len(rows),
            "timing": timing,
            "filters": {
                "rule_id": rule_id.strip(),
                "health_system": health_system
            },
            "user": user.email,
            "auth_mode": auth_mode,
        }

    # =========================================================================
    # Kaleidoscope Configuration Methods
    # =========================================================================

    @staticmethod
    async def get_configs(
        connection: Any,
        user: User,
        auth_mode: str,
        request_id: str,
        rule_id: Optional[str] = None,
        include_global: bool = True,
    ) -> "ConfigsResponse":
        """
        Get configurations visible to the current user.
        
        Args:
            connection: Active Databricks SQL connection
            user: Current authenticated user
            auth_mode: Authentication mode
            request_id: Request ID for tracking
            rule_id: Optional rule ID to filter by
            include_global: If True, include global configs
            
        Returns:
            ConfigsResponse with list of configs
        """
        from backend.models.coding_quality import ConfigsResponse, ConfigRow
        from backend.queries.coding_quality import get_configs as get_configs_query
        
        # Execute query
        rows, timing = await get_configs_query(
            connection=connection,
            user_email=user.email,
            rule_id=rule_id.strip() if rule_id else None,
            include_global=include_global,
            include_public=True,  # Always include public configs
        )
        
        # Convert to ConfigRow models
        config_rows = [ConfigRow(**row) for row in rows]
        
        # Build response
        filters = {}
        if rule_id:
            filters["rule_id"] = rule_id.strip()
        filters["include_global"] = include_global
        
        return ConfigsResponse(
            mode=auth_mode,
            timing=timing,
            filters=filters,
            request_id=request_id,
            rows=config_rows,
        )

    @staticmethod
    async def create_config(
        connection: Any,
        user: User,
        auth_mode: str,
        request_id: str,
        config_data: "ConfigCreate",
    ) -> "ConfigCreateResponse":
        """
        Create a new configuration.
        
        Args:
            connection: Active Databricks SQL connection
            user: Current authenticated user (email auto-injected)
            auth_mode: Authentication mode
            request_id: Request ID for tracking
            config_data: Config data from request body
            
        Returns:
            ConfigCreateResponse with created config details
        """
        from backend.models.coding_quality import ConfigCreateResponse
        from backend.queries.coding_quality import insert_config
        
        # Execute query
        created_config, timing = await insert_config(
            connection=connection,
            config_name=config_data.config_name,
            user_email=user.email,
            config_json=config_data.config_json,
            config_description=config_data.config_description,
            rule_id=config_data.rule_id,
            is_global=config_data.is_global,
            is_public=config_data.is_public,
        )
        
        # Build response
        return ConfigCreateResponse(
            config_id=created_config['config_id'],
            config_name=created_config['config_name'],
            config_description=created_config.get('config_description'),
            user_email=created_config['user_email'],
            rule_id=created_config.get('rule_id'),
            is_global=created_config['is_global'],
            is_public=created_config['is_public'],
            created_at=created_config['created_at'],
            request_id=request_id,
        )

    @staticmethod
    async def update_config(
        connection: Any,
        user: User,
        config_id: int,
        config_data: "ConfigUpdate",
        auth_mode: str,
        request_id: str,
    ) -> "ConfigRow":
        """
        Update an existing configuration.
        
        Business Rules:
            - Only the config owner can update it
            - Cannot update deleted configs
            
        Args:
            connection: Databricks SQL connection
            user: Authenticated user
            config_id: ID of config to update
            config_data: ConfigUpdate with new values
            auth_mode: Authentication mode
            request_id: Request ID
            
        Returns:
            ConfigRow: Updated config data
            
        Raises:
            HTTPException: 404 if not found, 403 if not owner
        """
        from backend.models.coding_quality import ConfigRow
        from backend.queries.coding_quality import get_config_by_id, update_config_query
        
        # Fetch existing config
        existing_config, _ = await get_config_by_id(
            connection=connection,
            config_id=config_id
        )
        
        if not existing_config:
            raise HTTPException(
                status_code=404,
                detail=f"Configuration {config_id} not found"
            )
        
        if existing_config.get('is_deleted', 0) == 1:
            raise HTTPException(
                status_code=404,
                detail=f"Configuration {config_id} has been deleted"
            )
        
        # Check ownership
        if existing_config['user_email'] != user.email:
            raise HTTPException(
                status_code=403,
                detail=f"You do not have permission to update this configuration"
            )
        
        # Execute update
        updated_config, timing = await update_config_query(
            connection=connection,
            config_id=config_id,
            config_name=config_data.config_name,
            config_description=config_data.config_description,
            is_global=config_data.is_global,
            is_public=config_data.is_public,
            config_json=config_data.config_json,
        )
        
        return ConfigRow(**updated_config)

    @staticmethod
    async def delete_config(
        connection: Any,
        user: User,
        config_id: int,
        auth_mode: str,
        request_id: str,
    ) -> dict:
        """
        Soft delete a configuration.
        
        Business Rules:
            - Only the config owner can delete it
            - Cannot delete already deleted configs
            
        Args:
            connection: Databricks SQL connection
            user: Authenticated user
            config_id: ID of config to delete
            auth_mode: Authentication mode
            request_id: Request ID
            
        Returns:
            dict: Success message
            
        Raises:
            HTTPException: 404 if not found, 403 if not owner
        """
        from backend.queries.coding_quality import get_config_by_id, delete_config_query
        
        # Fetch existing config
        existing_config, _ = await get_config_by_id(
            connection=connection,
            config_id=config_id
        )
        
        if not existing_config:
            raise HTTPException(
                status_code=404,
                detail=f"Configuration {config_id} not found"
            )
        
        if existing_config.get('is_deleted', 0) == 1:
            raise HTTPException(
                status_code=404,
                detail=f"Configuration {config_id} has already been deleted"
            )
        
        # Check ownership
        if existing_config['user_email'] != user.email:
            raise HTTPException(
                status_code=403,
                detail=f"You do not have permission to delete this configuration"
            )
        
        # Execute soft delete
        success, timing = await delete_config_query(
            connection=connection,
            config_id=config_id
        )
        
        if not success:
            raise HTTPException(
                status_code=500,
                detail=f"Failed to delete configuration {config_id}"
            )
        
        return {
            "success": True,
            "message": f"Configuration {config_id} deleted successfully",
            "request_id": request_id,
        }

    # =========================================================================
    # EXCLUSION RULES
    # =========================================================================

    @staticmethod
    async def get_exclusion_rules(
        connection: Any,
        rule_id: str,
        include_disabled: bool = False,
    ) -> dict:
        """
        Get exclusion rules for a sample.
        
        Args:
            connection: Databricks SQL connection
            rule_id: The sample/dataset rule_id
            include_disabled: Include disabled rules
            
        Returns:
            dict with rows and timing
        """
        from backend.queries.coding_quality import get_exclusion_rules as get_rules_query
        
        rows, timing = await get_rules_query(
            connection=connection,
            rule_id=rule_id,
            include_disabled=include_disabled,
        )
        
        return {
            "rows": rows,
            "timing": timing,
        }

    @staticmethod
    async def create_exclusion_rule(
        connection: Any,
        user: User,
        rule_id: str,
        rule_name: str,
        conditions: list,
        logic: str = "AND",
    ) -> dict:
        """
        Create a new exclusion rule.
        
        Args:
            connection: Databricks SQL connection
            user: Current user
            rule_id: The sample/dataset rule_id
            rule_name: Name for the rule
            conditions: List of condition objects
            logic: 'AND' or 'OR'
            
        Returns:
            Created rule object
        """
        from backend.queries.coding_quality import create_exclusion_rule as create_rule_query
        
        if not rule_id:
            raise HTTPException(status_code=400, detail="rule_id is required")
        if not rule_name:
            raise HTTPException(status_code=400, detail="rule_name is required")
        if not conditions or len(conditions) == 0:
            raise HTTPException(status_code=400, detail="At least one condition is required")
        
        row, timing = await create_rule_query(
            connection=connection,
            rule_id=rule_id,
            rule_name=rule_name,
            conditions=conditions,
            logic=logic,
            user_email=user.email,
        )
        
        return {
            "rule": row,
            "timing": timing,
        }

    @staticmethod
    async def update_exclusion_rule(
        connection: Any,
        rule_id_pk: int,
        updates: dict,
    ) -> dict:
        """
        Update an exclusion rule.
        
        Args:
            connection: Databricks SQL connection
            rule_id_pk: Primary key of the rule
            updates: Fields to update
            
        Returns:
            Updated rule object
        """
        from backend.queries.coding_quality import update_exclusion_rule as update_rule_query
        
        row, timing = await update_rule_query(
            connection=connection,
            rule_id_pk=rule_id_pk,
            updates=updates,
        )
        
        return {
            "rule": row,
            "timing": timing,
        }

    @staticmethod
    async def delete_exclusion_rule(
        connection: Any,
        rule_id_pk: int,
    ) -> dict:
        """
        Soft delete an exclusion rule.
        
        Args:
            connection: Databricks SQL connection
            rule_id_pk: Primary key of the rule
            
        Returns:
            Success message
        """
        from backend.queries.coding_quality import delete_exclusion_rule as delete_rule_query
        
        success, timing = await delete_rule_query(
            connection=connection,
            rule_id_pk=rule_id_pk,
        )
        
        return {
            "success": success,
            "timing": timing,
        }

