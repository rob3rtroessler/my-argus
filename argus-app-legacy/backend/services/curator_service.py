# argus-app/backend/services/curator_service.py
"""
Service layer for Curator domain.
Orchestrates query execution, user scoping, and response formatting.
"""
from typing import Any, Optional, List, Dict
from datetime import datetime
import logging
import uuid

from backend.dependencies import User
from backend.models.curator import (
    ColumnsResponse,
    ColumnInfo,
    DistributionResponse,
    DistributionValue,
    AggregateResponse,
    CasesResponse,
    TicketsListResponse,
    TicketResponse,
    TicketSummary,
    TicketDetail,
    BasketItem,
    TimingInfo,
)
from backend.queries import curator as curator_queries

logger = logging.getLogger(__name__)


# =============================================================================
# In-Memory Ticket Store (temporary - replace with DB later)
# =============================================================================
_tickets_store: Dict[str, Dict[str, Any]] = {}


def _generate_ticket_id() -> str:
    """Generate a ticket ID in format TKT-YYYY-NNN."""
    year = datetime.now().year
    # Find next number for this year
    existing = [t for t in _tickets_store.values() if t["ticket_id"].startswith(f"TKT-{year}")]
    next_num = len(existing) + 1
    return f"TKT-{year}-{next_num:03d}"


class CuratorService:
    """Service class for Curator operations."""
    
    # -------------------------------------------------------------------------
    # Columns (metadata)
    # -------------------------------------------------------------------------
    
    @staticmethod
    def get_columns(user: User) -> ColumnsResponse:
        """Get available columns for hierarchy building."""
        logger.info(f"[Curator] get_columns: user={user.email}")
        
        columns_data = curator_queries.get_columns()
        columns = [ColumnInfo(**c) for c in columns_data]
        
        return ColumnsResponse(columns=columns)
    
    # -------------------------------------------------------------------------
    # Distributions (for Hierarchy Builder Modal)
    # -------------------------------------------------------------------------
    
    @staticmethod
    async def get_distributions(
        connection: Any,
        user: User,
        columns: Optional[List[str]] = None,
        filters: Optional[Dict[str, List[str]]] = None,
        date_from: Optional[str] = None,
        date_to: Optional[str] = None,
        limit: int = 100,
    ) -> DistributionResponse:
        """Fetch column value distributions for hierarchy builder."""
        logger.info(f"[Curator] get_distributions: user={user.email} columns={columns}")
        
        # Apply user scoping
        scoped_filters = CuratorService._apply_user_scope(filters or {}, user)
        
        distributions, metadata, timing = await curator_queries.get_distributions(
            connection=connection,
            columns=columns,
            filters=scoped_filters,
            date_from=date_from,
            date_to=date_to,
            limit=limit,
        )
        
        # Convert to response model
        dist_response = {
            col: [DistributionValue(**v) for v in values]
            for col, values in distributions.items()
        }
        
        logger.info(f"[Curator] get_distributions: {timing['row_count']} values in {timing['total_ms']}ms")
        
        return DistributionResponse(
            distributions=dist_response,
            metadata=metadata,
            timing=TimingInfo(**timing),
        )
    
    # -------------------------------------------------------------------------
    # Aggregate (for Sunburst)
    # -------------------------------------------------------------------------
    
    @staticmethod
    async def get_aggregate(
        connection: Any,
        user: User,
        group_by: List[str],
        filters: Optional[Dict[str, List[str]]] = None,
        date_from: Optional[str] = None,
        date_to: Optional[str] = None,
        limit: int = 10000,
    ) -> AggregateResponse:
        """Fetch hierarchical aggregated data for sunburst."""
        logger.info(f"[Curator] get_aggregate: user={user.email} group_by={group_by}")
        
        # Apply user scoping
        scoped_filters = CuratorService._apply_user_scope(filters or {}, user)
        
        data, metadata, timing = await curator_queries.get_aggregate(
            connection=connection,
            group_by=group_by,
            filters=scoped_filters,
            date_from=date_from,
            date_to=date_to,
            limit=limit,
        )
        
        logger.info(f"[Curator] get_aggregate: {len(data)} rows in {timing['total_ms']}ms")
        
        return AggregateResponse(
            data=data,
            metadata=metadata,
            timing=TimingInfo(**timing),
        )
    
    # -------------------------------------------------------------------------
    # Hierarchy (from Gold Table - PRIMARY data source)
    # -------------------------------------------------------------------------
    
    @staticmethod
    async def get_hierarchy(
        connection: Any,
        user: User,
        level: int = 0,
        filters: Optional[Dict[str, List[str]]] = None,
    ) -> Dict[str, Any]:
        """
        Fetch pre-aggregated hierarchy data from the gold table.
        
        This is the PRIMARY data source for the Sunburst and Hierarchy Builder.
        The gold table (gold_argus_curator_hierarchy) has pre-calculated:
          - case_count at every level
          - child_counts_json (distribution of children)
          - percentage_of_parent
          - preview_uci_list (sample case IDs)
          - top_codesets_json (top CPT+ICD combinations)
        """
        logger.info(f"[Curator] get_hierarchy: user={user.email} level={level} filters={filters}")
        
        import time
        t0 = time.perf_counter()
        
        # Apply user scoping
        scoped_filters = CuratorService._apply_user_scope(filters or {}, user)
        
        # Query the gold table
        nodes, metadata = await curator_queries.get_hierarchy(
            connection=connection,
            level=level,
            filters=scoped_filters,
        )
        
        timing_ms = (time.perf_counter() - t0) * 1000
        logger.info(f"[Curator] get_hierarchy: {len(nodes)} nodes at level {level} in {timing_ms:.2f}ms")
        
        return {
            "nodes": nodes,
            "metadata": metadata,
            "timing": {
                "query_ms": timing_ms,
                "total_ms": timing_ms,
                "row_count": len(nodes),
            },
        }
    
    # -------------------------------------------------------------------------
    # Cases (for Case List sampling)
    # -------------------------------------------------------------------------
    
    @staticmethod
    async def get_cases(
        connection: Any,
        user: User,
        filters: Optional[Dict[str, List[str]]] = None,
        date_from: Optional[str] = None,
        date_to: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
        sample_random: bool = False,
    ) -> CasesResponse:
        """Fetch case-level data for case list tile."""
        logger.info(f"[Curator] get_cases: user={user.email} limit={limit} offset={offset} random={sample_random}")
        
        # Apply user scoping
        scoped_filters = CuratorService._apply_user_scope(filters or {}, user)
        
        cases, pagination, timing = await curator_queries.get_cases(
            connection=connection,
            filters=scoped_filters,
            date_from=date_from,
            date_to=date_to,
            limit=limit,
            offset=offset,
            sample_random=sample_random,
        )
        
        logger.info(f"[Curator] get_cases: {len(cases)} cases in {timing['total_ms']}ms")
        
        return CasesResponse(
            cases=cases,
            pagination=pagination,
            timing=TimingInfo(**timing),
        )
    
    # -------------------------------------------------------------------------
    # Tickets
    # -------------------------------------------------------------------------
    
    @staticmethod
    def list_tickets(user: User, status: Optional[str] = None) -> TicketsListResponse:
        """List tickets for the current user."""
        logger.info(f"[Curator] list_tickets: user={user.email} status={status}")
        
        import time
        t0 = time.perf_counter()
        
        # Filter tickets by user (CMX users see all, customers see only their health systems)
        tickets = []
        for ticket_data in _tickets_store.values():
            # Check access
            if user.role != "cmx_user":
                # Customer users only see their health systems
                ticket_hs = set(ticket_data.get("health_systems", []))
                user_hs = set(user.effective_scope.get("health_systems", []))
                if not ticket_hs.intersection(user_hs):
                    continue
            
            # Filter by status if specified
            if status and ticket_data.get("status") != status:
                continue
            
            tickets.append(TicketSummary(
                ticket_id=ticket_data["ticket_id"],
                status=ticket_data["status"],
                created_by=ticket_data["created_by"],
                created_at=ticket_data["created_at"],
                updated_at=ticket_data["updated_at"],
                item_count=len(ticket_data.get("items", [])),
                total_cases=sum(item.get("sample_count", 0) for item in ticket_data.get("items", [])),
                health_systems=ticket_data.get("health_systems", []),
            ))
        
        # Sort by updated_at descending
        tickets.sort(key=lambda t: t.updated_at, reverse=True)
        
        timing_ms = (time.perf_counter() - t0) * 1000
        
        return TicketsListResponse(
            tickets=tickets,
            timing=TimingInfo(
                query_ms=timing_ms,
                serialize_ms=0,
                total_ms=timing_ms,
                row_count=len(tickets),
            ),
        )
    
    @staticmethod
    def get_ticket(ticket_id: str, user: User) -> TicketResponse:
        """Get a single ticket by ID."""
        logger.info(f"[Curator] get_ticket: user={user.email} ticket_id={ticket_id}")
        
        import time
        t0 = time.perf_counter()
        
        ticket_data = _tickets_store.get(ticket_id)
        if not ticket_data:
            raise ValueError(f"Ticket not found: {ticket_id}")
        
        # Check access
        if user.role != "cmx_user":
            ticket_hs = set(ticket_data.get("health_systems", []))
            user_hs = set(user.effective_scope.get("health_systems", []))
            if not ticket_hs.intersection(user_hs):
                raise ValueError(f"Access denied to ticket: {ticket_id}")
        
        ticket = TicketDetail(
            ticket_id=ticket_data["ticket_id"],
            status=ticket_data["status"],
            created_by=ticket_data["created_by"],
            created_at=ticket_data["created_at"],
            updated_at=ticket_data["updated_at"],
            submitted_at=ticket_data.get("submitted_at"),
            items=[BasketItem(**item) for item in ticket_data.get("items", [])],
            metadata=ticket_data.get("metadata"),
        )
        
        timing_ms = (time.perf_counter() - t0) * 1000
        
        return TicketResponse(
            ticket=ticket,
            timing=TimingInfo(
                query_ms=timing_ms,
                serialize_ms=0,
                total_ms=timing_ms,
                row_count=1,
            ),
        )
    
    @staticmethod
    def create_ticket(user: User, items: List[Dict[str, Any]], metadata: Optional[Dict[str, Any]] = None) -> TicketResponse:
        """Create a new ticket."""
        logger.info(f"[Curator] create_ticket: user={user.email} items={len(items)}")
        
        import time
        t0 = time.perf_counter()
        
        ticket_id = _generate_ticket_id()
        now = datetime.now()
        
        # Extract health systems from items
        health_systems = list(set(item.get("health_system_code", "") for item in items if item.get("health_system_code")))
        
        ticket_data = {
            "ticket_id": ticket_id,
            "status": "submitted",  # Tickets are submitted immediately to CQA
            "created_by": user.email,
            "created_at": now,
            "updated_at": now,
            "submitted_at": now,
            "items": items,
            "metadata": metadata,
            "health_systems": health_systems,
        }
        
        _tickets_store[ticket_id] = ticket_data
        
        ticket = TicketDetail(
            ticket_id=ticket_data["ticket_id"],
            status=ticket_data["status"],
            created_by=ticket_data["created_by"],
            created_at=ticket_data["created_at"],
            updated_at=ticket_data["updated_at"],
            submitted_at=ticket_data.get("submitted_at"),
            items=[BasketItem(**item) for item in items],
            metadata=metadata,
        )
        
        timing_ms = (time.perf_counter() - t0) * 1000
        
        logger.info(f"[Curator] create_ticket: created {ticket_id} with {len(items)} items")
        
        return TicketResponse(
            ticket=ticket,
            timing=TimingInfo(
                query_ms=timing_ms,
                serialize_ms=0,
                total_ms=timing_ms,
                row_count=1,
            ),
        )
    
    # -------------------------------------------------------------------------
    # User Scoping
    # -------------------------------------------------------------------------
    
    @staticmethod
    def _apply_user_scope(
        filters: Dict[str, List[str]],
        user: User,
    ) -> Dict[str, List[str]]:
        """Apply user's effective scope to filters."""
        scoped = dict(filters)
        
        # Customer users are scoped to their health systems
        if user.role != "cmx_user" and user.effective_scope:
            user_hs = user.effective_scope.get("health_systems", [])
            if user_hs:
                # Intersect with user's health systems
                if "health_system_code" in scoped:
                    scoped["health_system_code"] = [
                        h for h in scoped["health_system_code"]
                        if h.upper() in [x.upper() for x in user_hs]
                    ]
                else:
                    scoped["health_system_code"] = user_hs
        
        return scoped

