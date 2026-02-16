# argus-app/backend/services/em_analytics_service.py
"""
Business logic for E/M Analytics domain.
Supports multiple health systems (HFHS, MGB).
"""
from typing import Any, Optional

from backend.queries.em_analytics import (
    get_em_patterns_raw,
    get_em_summary_stats,
    get_em_filter_options,
    get_em_data_sources,
    get_em_benchmark,
)


class EMAnalyticsService:
    """Service layer for E/M Analytics business logic."""

    @staticmethod
    async def get_patterns_raw(
        connection: Any,
        health_system: str = "HFHS",
        limit: Optional[int] = None,
    ) -> dict:
        """
        Get raw EM patterns data for client-side aggregation.
        
        Args:
            connection: Databricks SQL connection
            health_system: Health system to query (HFHS, MGB)
            limit: Optional row limit
            
        Returns:
            dict with rows and timing
        """
        rows, timing = await get_em_patterns_raw(
            connection=connection,
            health_system=health_system,
            limit=limit,
        )
        
        return {
            "rows": rows,
            "timing": timing,
            "health_system": health_system,
        }

    @staticmethod
    async def get_summary(
        connection: Any,
        health_system: str = "HFHS",
    ) -> dict:
        """
        Get summary statistics for EM patterns.
        
        Args:
            connection: Databricks SQL connection
            health_system: Health system to query (HFHS, MGB)
            
        Returns:
            dict with stats and timing
        """
        stats, timing = await get_em_summary_stats(
            connection=connection,
            health_system=health_system,
        )
        
        return {
            "stats": stats,
            "timing": timing,
            "health_system": health_system,
        }

    @staticmethod
    async def get_filter_options(
        connection: Any,
        health_system: str = "HFHS",
    ) -> dict:
        """
        Get filter options for dropdowns.
        
        Args:
            connection: Databricks SQL connection
            health_system: Health system to query (HFHS, MGB)
            
        Returns:
            dict with options and timing
        """
        options, timing = await get_em_filter_options(
            connection=connection,
            health_system=health_system,
        )
        
        return {
            "options": options,
            "timing": timing,
            "health_system": health_system,
        }

    @staticmethod
    async def get_data_sources(
        connection: Any,
    ) -> dict:
        """
        Get available data sources (health systems) with summary stats.
        
        Args:
            connection: Databricks SQL connection
            
        Returns:
            dict with sources list and timing
        """
        sources, timing = await get_em_data_sources(
            connection=connection,
        )
        
        return {
            "sources": sources,
            "timing": timing,
        }

    @staticmethod
    async def get_benchmark(
        connection: Any,
        specialty: Optional[str] = None,
        subcategory: Optional[str] = None,
    ) -> dict:
        """
        Get CMS benchmark data for E/M billing patterns.
        
        Args:
            connection: Databricks SQL connection
            specialty: Optional filter by CMS specialty
            subcategory: Optional filter by E/M subcategory
            
        Returns:
            dict with rows and timing
        """
        rows, timing = await get_em_benchmark(
            connection=connection,
            specialty=specialty,
            subcategory=subcategory,
        )
        
        return {
            "rows": rows,
            "timing": timing,
        }
