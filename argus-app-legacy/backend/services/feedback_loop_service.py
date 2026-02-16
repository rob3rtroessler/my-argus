# argus-app/backend/services/feedback_loop_service.py
"""
Service layer for Feedback Loop (FBL) domain.
Orchestrates query execution and response formatting.
"""
from typing import Any, Optional, List
import logging

from backend.dependencies import User
from backend.models.feedback_loop import (
    IngestionHistoryResponse,
    CodesetSummaryResponse,
    CodesetDetailResponse,
    ThresholdsResponse,
    TimingInfo,
)
from backend.queries import feedback_loop as fbl_queries

logger = logging.getLogger(__name__)


class FeedbackLoopService:
    """Service class for Feedback Loop operations."""
    
    # -------------------------------------------------------------------------
    # Ingestion History (Batch-Level)
    # -------------------------------------------------------------------------
    
    @staticmethod
    async def get_ingestion_history(
        connection: Any,
        user: User,
        auth_mode: str,
        hs: Optional[List[str]] = None,
        sl: Optional[List[str]] = None,
        ifd_start: Optional[str] = None,
        ifd_end: Optional[str] = None,
    ) -> IngestionHistoryResponse:
        """Fetch batch-level summary for Ingestion & Summary tile."""
        logger.info(f"[FBL] ingestion_history: user={user.email} hs={hs} sl={sl}")
        
        rows, timing = await fbl_queries.get_ingestion_history(
            connection=connection,
            hs=hs,
            sl=sl,
            ifd_start=ifd_start,
            ifd_end=ifd_end,
        )
        
        logger.info(f"[FBL] ingestion_history: {len(rows)} rows in {timing['total_ms']}ms")
        
        return IngestionHistoryResponse(
            data=rows,
            filters={"hs": hs, "sl": sl, "ifd_start": ifd_start, "ifd_end": ifd_end},
            timing=TimingInfo(**timing),
        )
    
    # -------------------------------------------------------------------------
    # Codeset Summary (Labelset-Level)
    # -------------------------------------------------------------------------
    
    @staticmethod
    async def get_codeset_summary(
        connection: Any,
        user: User,
        auth_mode: str,
        hs: str,
        sl: str,
        match_category: Optional[str] = None,
        batch_dates: Optional[List[str]] = None,
        limit: int = 10000,
    ) -> CodesetSummaryResponse:
        """Fetch labelset-level aggregations for Codeset Explorer tile."""
        logger.info(f"[FBL] codeset_summary: user={user.email} hs={hs} sl={sl} match_category={match_category}")
        
        rows, timing = await fbl_queries.get_codeset_summary(
            connection=connection,
            hs=hs,
            sl=sl,
            match_category=match_category,
            batch_dates=batch_dates,
            limit=limit,
        )
        
        logger.info(f"[FBL] codeset_summary: {len(rows)} rows in {timing['total_ms']}ms")
        
        return CodesetSummaryResponse(
            data=rows,
            filters={
                "hs": hs, 
                "sl": sl, 
                "match_category": match_category,
                "batch_dates": batch_dates,
                "limit": limit,
            },
            timing=TimingInfo(**timing),
        )
    
    # -------------------------------------------------------------------------
    # Thresholds (for confidence contextualization)
    # -------------------------------------------------------------------------
    
    @staticmethod
    async def get_thresholds(
        connection: Any,
        user: User,
        auth_mode: str,
        hs: str,
        sl: str,
        category: Optional[str] = None,
    ) -> ThresholdsResponse:
        """Fetch threshold configuration for confidence visualization."""
        logger.info(f"[FBL] thresholds: user={user.email} hs={hs} sl={sl} category={category}")
        
        rows, timing = await fbl_queries.get_thresholds(
            connection=connection,
            hs=hs,
            sl=sl,
            category=category,
        )
        
        logger.info(f"[FBL] thresholds: {len(rows)} rows in {timing['total_ms']}ms")
        
        return ThresholdsResponse(
            data=rows,
            filters={"hs": hs, "sl": sl, "category": category},
            timing=TimingInfo(**timing),
        )
    
    # -------------------------------------------------------------------------
    # Codeset Detail (Case-Level)
    # -------------------------------------------------------------------------
    
    @staticmethod
    async def get_codeset_detail(
        connection: Any,
        user: User,
        auth_mode: str,
        hs: str,
        sl: str,
        cpt: str,
        icd: str,
        batch_dates: List[str],
        case_status: str = "Manual",
    ) -> CodesetDetailResponse:
        """Fetch case-level data for Codeset Detail tile."""
        logger.info(f"[FBL] codeset_detail: user={user.email} hs={hs} sl={sl} cpt={cpt} dates={batch_dates}")
        
        rows, timing = await fbl_queries.get_codeset_detail(
            connection=connection,
            hs=hs,
            sl=sl,
            cpt=cpt,
            icd=icd,
            batch_dates=batch_dates,
            case_status=case_status,
        )
        
        logger.info(f"[FBL] codeset_detail: {len(rows)} rows in {timing['total_ms']}ms")
        
        return CodesetDetailResponse(
            data=rows,
            filters={
                "hs": hs, 
                "sl": sl, 
                "cpt": cpt, 
                "icd": icd, 
                "batch_dates": batch_dates,
                "case_status": case_status,
            },
            timing=TimingInfo(**timing),
        )
