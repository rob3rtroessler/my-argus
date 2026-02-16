# argus-app/backend/services/em_patterns_service.py
"""
Business logic for EM Patterns domain.
"""
from typing import Dict, Any, Optional
from databricks import sql as dbsql

from backend.queries.em_patterns import (
    get_em_patterns,
    get_em_patterns_by_provider,
)
from backend.models.em_patterns import (
    EMPatternResponse,
    EMPatternFilters,
    EMProviderResponse,
    EMProviderFilters,
)
from backend.dependencies import User
from backend.config import settings


class EMPatternsService:
    """Service layer for EM Patterns business logic."""

    @staticmethod
    async def get_patterns(
        connection: Any,  # dbsql connection (no public type available)
        user: User,
        auth_mode: str,
        health_system: Optional[str] = None,
        provider: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> EMPatternResponse:
        """
        Get EM patterns data with applied filters and business rules.
        
        Args:
            connection: Active Databricks SQL connection
            user: Current authenticated user
            auth_mode: Authentication mode ("local" or "app")
            health_system: Optional health system filter
            provider: Optional provider filter
            limit: Optional row limit (capped by settings.MAX_ROWS)
            
        Returns:
            EMPatternResponse with rows and timing
        """
        # Apply business rules
        # TODO: Implement health_system scoping for external customers (Phase 3)
        
        # Cap limit to prevent DoS
        effective_limit = None
        if limit:
            effective_limit = min(limit, settings.MAX_ROWS)
        
        # Execute query
        rows, timing = await get_em_patterns(
            connection=connection,
            provider=provider,
            limit=effective_limit,
        )
        
        # Build response
        filters = EMPatternFilters(
            health_system=health_system or None,
            provider=provider or None,
            limit=effective_limit,
        )
        
        return EMPatternResponse(
            mode=auth_mode,
            filters=filters,
            rows=rows,
            timing=timing,
        )

    @staticmethod
    async def get_by_provider(
        connection: Any,  # dbsql connection (no public type available)
        user: User,
        auth_mode: str,
        health_system: Optional[str] = None,
        provider_id: Optional[str] = None,
    ) -> EMProviderResponse:
        """
        Get EM patterns data grouped by provider.
        
        Args:
            connection: Active Databricks SQL connection
            user: Current authenticated user
            auth_mode: Authentication mode ("local" or "app")
            health_system: Optional health system filter (LIKE search)
            provider_id: Optional provider ID filter (exact match)
            
        Returns:
            EMProviderResponse with rows and timing
        """
        # Apply business rules
        # TODO: Implement health_system scoping for external customers (Phase 3)
        
        # Execute query
        rows, timing, sql_text, params = await get_em_patterns_by_provider(
            connection=connection,
            health_system=health_system,
            provider_id=provider_id,
        )
        
        # Build response
        filters = EMProviderFilters(
            health_system=health_system or None,
            provider_id=provider_id or None,
        )
        
        return EMProviderResponse(
            mode=auth_mode,
            filters=filters,
            rows=rows,
            timing=timing,
            sql={"text": sql_text, "params": params},
        )

