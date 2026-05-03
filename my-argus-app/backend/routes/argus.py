"""
Argus API Routes - AI Optimization Endpoints (PostgreSQL version)

Multi-step flow:
1. POST /api/argus/runs - Create run (saves to DB)
2. POST /api/argus/runs/{id}/execute - Run AI optimization (non-streaming)
3. POST /api/argus/runs/{id}/stream - Run AI optimization with SSE streaming
4. GET /api/argus/runs/{id} - Get run with decisions
5. POST /api/argus/decisions/{id}/action - Accept/reject a decision
"""

import json
import logging
import re
import time
import uuid
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Union
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from backend.services import argus_service


def _sanitize_datetime(dt_string: str) -> Optional[str]:
    """
    Sanitize and validate a datetime string from AI output.
    
    Fixes common AI errors like:
    - Invalid hours (24:30 -> next day 00:30)
    - Invalid minutes (60+ -> rollover to next hour)
    
    Returns None if the string is unparseable.
    """
    if not dt_string:
        return None
    
    try:
        # Try parsing as-is first
        parsed = datetime.fromisoformat(dt_string.replace('Z', '+00:00'))
        return parsed.isoformat()
    except ValueError:
        pass
    
    # Try to fix common issues like "24:30" hours
    # Pattern: YYYY-MM-DDTHH:MM:SS
    match = re.match(r'(\d{4}-\d{2}-\d{2})T(\d{2}):(\d{2}):?(\d{2})?', dt_string)
    if match:
        date_part = match.group(1)
        hours = int(match.group(2))
        minutes = int(match.group(3))
        seconds = int(match.group(4) or 0)
        
        # Fix invalid hours/minutes
        extra_days = 0
        if hours >= 24:
            extra_days = hours // 24
            hours = hours % 24
        if minutes >= 60:
            hours += minutes // 60
            minutes = minutes % 60
            if hours >= 24:
                extra_days += hours // 24
                hours = hours % 24
        
        try:
            base_date = datetime.fromisoformat(date_part)
            if extra_days > 0:
                base_date = base_date + timedelta(days=extra_days)
            
            fixed = base_date.replace(hour=hours, minute=minutes, second=seconds)
            logger.info(f"[Argus] Fixed invalid datetime '{dt_string}' -> '{fixed.isoformat()}'")
            return fixed.isoformat()
        except ValueError:
            pass
    
    logger.warning(f"[Argus] Could not parse datetime: {dt_string}")
    return None
from backend.dependencies import get_db_connection, get_current_user, User
from backend.queries.exec import run_sql, run_sql_insert, run_sql_returning
from backend.queries import argus as argus_queries

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/argus", tags=["argus"])


# =============================================================================
# HELPER: Get user_id from User object
# =============================================================================

async def _get_user_id(conn, user: User) -> int:
    """Look up user_id from email/username."""
    result = await run_sql(
        conn,
        "SELECT user_id FROM users WHERE username = %(username)s",
        {"username": "robert"}  # TODO: Map from user.email
    )
    if not result:
        raise HTTPException(404, "User not found in database")
    return result[0]["user_id"]


# =============================================================================
# REQUEST/RESPONSE MODELS
# =============================================================================

class CreateRunRequest(BaseModel):
    """Request to create a new run."""
    session: Dict[str, Any]  # Contains run metadata (id, startedAt)
    user_context: Optional[Dict[str, Any]] = None
    scopes: List[Dict[str, Any]]
    optimization_queue: Dict[str, Any]
    change_log: Optional[List[Dict[str, Any]]] = None
    
    class Config:
        extra = "allow"


class RunResponse(BaseModel):
    """Response after creating a run."""
    run_id: str
    status: str
    message: str


class ExecuteRequest(BaseModel):
    """Request to execute AI optimization (context included)."""
    context: Dict[str, Any]


class Decision(BaseModel):
    """A single AI decision."""
    decision_id: str
    action: str
    entity_type: str
    entity_id: Optional[Union[str, int]] = None
    scope_id: Optional[Union[str, int]] = None
    certainty: float
    reasoning_summary: str
    entity: Dict[str, Any]
    changes: List[Dict[str, Any]]


class ExecuteResponse(BaseModel):
    """Response from optimization execution."""
    run_id: str
    status: str
    decisions: List[Decision]
    session_summary: str
    warnings: List[str]
    usage: Optional[Dict[str, Any]] = None
    
    class Config:
        extra = "allow"


class DecisionActionRequest(BaseModel):
    """Request to accept/reject a decision."""
    action: str  # accepted, rejected, modified
    modified_entity: Optional[Dict[str, Any]] = None
    feedback: Optional[str] = None


# =============================================================================
# ENDPOINTS
# =============================================================================

@router.post("/runs", response_model=RunResponse)
async def create_run(
    request: CreateRunRequest,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Step 1: Create a new Argus run and save to database.
    This is fast and allows tracking before the slow AI call.
    """
    try:
        user_id = await _get_user_id(conn, user)
        # Always generate a fresh UUID for each run (session ID is for tracking, not the PK)
        run_id = str(uuid.uuid4())
        session_id = request.session.get("id")  # Keep reference to session for audit
        
        # Extract counts for quick analytics
        opt_queue = request.optimization_queue or {}
        task_count = sum(len(s.get("all_tasks", [])) for s in request.scopes)
        event_count = sum(len(s.get("all_events", [])) for s in request.scopes)
        message_count = sum(len(s.get("all_messages", [])) for s in request.scopes)
        opt_count = (
            len(opt_queue.get("task_ids", [])) +
            len(opt_queue.get("event_ids", [])) +
            len(opt_queue.get("message_ids", []))
        )
        
        # Build input context (full request as JSON - the source of truth)
        input_context = json.dumps({
            "run_id": run_id,  # Include run_id for reference
            "session_id": session_id,  # Session this run came from
            "session": request.session,
            "user_context": request.user_context,
            "scopes": request.scopes,
            "optimization_queue": request.optimization_queue,
            "change_log": request.change_log or [],
        }, default=str)
        
        # Save run to database
        sql, params = argus_queries.create_run_query(
            run_id=run_id,
            user_id=user_id,
            input_context=input_context,
            task_count=task_count,
            event_count=event_count,
            message_count=message_count,
            optimization_count=opt_count,
        )
        await run_sql(conn, sql, params)
        
        logger.info(f"[Argus] Created run {run_id} with {task_count} tasks, {opt_count} to optimize")
        
        return RunResponse(
            run_id=run_id,
            status="created",
            message=f"Run created with {task_count} tasks and {opt_count} items to optimize"
        )
        
    except Exception as e:
        logger.error(f"[Argus] Failed to create run: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to create run: {str(e)}")


@router.post("/runs/{run_id}/execute", response_model=ExecuteResponse)
async def execute_optimization(
    run_id: str,
    request: ExecuteRequest,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Step 2: Execute AI optimization for a run.
    This is the slow step that calls the AI.
    """
    start_time = time.time()
    
    try:
        user_id = await _get_user_id(conn, user)
        
        # Call the Argus AI service
        logger.info(f"[Argus] Starting AI optimization for run {run_id}")
        result = await argus_service.optimize(request.context)
        
        elapsed_ms = int((time.time() - start_time) * 1000)
        
        # Extract usage info
        usage = result.get("_usage", {})
        decisions = result.get("decisions", [])
        response_id = str(uuid.uuid4())
        
        # 1. Update run with AI call metadata
        sql, params = argus_queries.update_run_completed_query(
            run_id=run_id,
            ai_model="gpt-4o",
            prompt_tokens=usage.get("prompt_tokens", 0),
            completion_tokens=usage.get("completion_tokens", 0),
            total_tokens=usage.get("total_tokens", 0),
            estimated_cost_usd=usage.get("estimated_cost_usd", 0),
            ai_response_time_ms=elapsed_ms,
        )
        await run_sql_insert(conn, sql, params)
        
        # 2. Create response record (raw AI output)
        sql, params = argus_queries.create_response_query(
            response_id=response_id,
            run_id=run_id,
            user_id=user_id,
            raw_response=json.dumps(result, default=str),
            session_summary=result.get("session_summary", ""),
            warnings=result.get("warnings", []),
            decision_count=len(decisions),
        )
        await run_sql(conn, sql, params)
        
        # 3. Create decision records
        transformed_decisions = []
        for decision in decisions:
            # Parse entity_json string back to object
            entity_json_str = decision.get("entity_json", "{}")
            try:
                proposed_entity = json.loads(entity_json_str) if isinstance(entity_json_str, str) else entity_json_str
            except json.JSONDecodeError:
                proposed_entity = {}
            
            # Transform changes from old_value/new_value to from/to for frontend
            raw_changes = decision.get("changes", [])
            transformed_changes = [
                {
                    "field": c.get("field"),
                    "from": c.get("old_value"),
                    "to": c.get("new_value"),
                }
                for c in raw_changes
            ]
            
            # Make decision_id unique by appending a short UUID suffix
            base_id = decision.get("decision_id") or "decision"
            unique_decision_id = f"{base_id}_{uuid.uuid4().hex[:8]}"
            
            decision_sql, decision_params = argus_queries.create_decision_query(
                decision_id=unique_decision_id,
                run_id=run_id,
                response_id=response_id,
                user_id=user_id,
                action=decision.get("action", "optimize"),
                entity_type=decision.get("entity_type", "task"),
                entity_id=decision.get("entity_id"),
                scope_id=decision.get("scope_id"),
                certainty=decision.get("certainty", 0.5),
                reasoning_summary=decision.get("reasoning_summary", ""),
                proposed_entity=proposed_entity,
                changes=transformed_changes,
            )
            await run_sql(conn, decision_sql, decision_params)
            
            transformed_decisions.append({
                "decision_id": unique_decision_id,
                "action": decision.get("action"),
                "entity_type": decision.get("entity_type"),
                "entity_id": decision.get("entity_id"),
                "scope_id": decision.get("scope_id"),
                "certainty": decision.get("certainty"),
                "reasoning_summary": decision.get("reasoning_summary"),
                "entity": proposed_entity,
                "changes": transformed_changes,
            })
        
        logger.info(f"[Argus] Completed run {run_id}: {len(transformed_decisions)} decisions in {elapsed_ms}ms")
        
        return ExecuteResponse(
            run_id=run_id,
            status="completed",
            decisions=transformed_decisions,
            session_summary=result.get("session_summary", ""),
            warnings=result.get("warnings", []),
            usage=usage,
        )
        
    except Exception as e:
        logger.error(f"[Argus] Optimization failed for run {run_id}: {e}")
        
        # Update run as failed
        try:
            sql, params = argus_queries.update_run_failed_query(run_id, str(e))
            await run_sql_insert(conn, sql, params)
        except:
            pass
        
        raise HTTPException(status_code=500, detail=f"AI optimization failed: {str(e)}")


@router.post("/runs/{run_id}/stream")
async def stream_optimization(
    run_id: str,
    request: ExecuteRequest,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Stream AI optimization with real-time thinking via Server-Sent Events.
    """
    start_time = time.time()
    
    async def event_generator():
        """Generate SSE events from the optimization stream."""
        user_id = None
        try:
            # Get user ID
            result = await run_sql(
                conn,
                "SELECT user_id FROM users WHERE username = %(username)s",
                {"username": "robert"}
            )
            if not result:
                yield f"event: error\ndata: {json.dumps({'message': 'User not found'})}\n\n"
                return
            user_id = result[0]["user_id"]
            
            # Stream the AI response
            complete_result = None
            async for event in argus_service.optimize_stream(request.context):
                event_type = event.get("type", "unknown")
                
                if event_type == "thinking":
                    yield f"event: thinking\ndata: {json.dumps({'content': event['content']})}\n\n"
                    
                elif event_type == "complete":
                    complete_result = event
                    
                elif event_type == "error":
                    yield f"event: error\ndata: {json.dumps({'message': event['message']})}\n\n"
                    
                    try:
                        sql, params = argus_queries.update_run_failed_query(run_id, event['message'])
                        await run_sql_insert(conn, sql, params)
                    except:
                        pass
                    return
            
            if complete_result:
                elapsed_ms = int((time.time() - start_time) * 1000)
                
                # Save to database
                usage = complete_result.get("_usage", {})
                decisions = complete_result.get("decisions", [])
                response_id = str(uuid.uuid4())
                
                # 1. Update run
                sql, params = argus_queries.update_run_completed_query(
                    run_id=run_id,
                    ai_model=usage.get("model", "claude-sonnet"),
                    prompt_tokens=usage.get("prompt_tokens", 0),
                    completion_tokens=usage.get("completion_tokens", 0),
                    total_tokens=usage.get("total_tokens", 0),
                    estimated_cost_usd=usage.get("estimated_cost_usd", 0),
                    ai_response_time_ms=elapsed_ms,
                )
                await run_sql_insert(conn, sql, params)
                
                # 2. Create response record
                sql, params = argus_queries.create_response_query(
                    response_id=response_id,
                    run_id=run_id,
                    user_id=user_id,
                    raw_response=json.dumps(complete_result, default=str),
                    session_summary=complete_result.get("session_summary", ""),
                    warnings=complete_result.get("warnings", []),
                    decision_count=len(decisions),
                )
                await run_sql(conn, sql, params)
                
                # 3. Create decision records
                transformed_decisions = []
                for decision in decisions:
                    entity = decision.get("entity", {})
                    if isinstance(entity, str):
                        try:
                            entity = json.loads(entity)
                        except:
                            entity = {}
                    
                    raw_changes = decision.get("changes", [])
                    transformed_changes = []
                    for c in raw_changes:
                        transformed_changes.append({
                            "field": c.get("field"),
                            "from": c.get("from") or c.get("old_value"),
                            "to": c.get("to") or c.get("new_value"),
                        })
                    
                    # Make decision_id unique by appending a short UUID suffix
                    base_id = decision.get("decision_id") or "decision"
                    unique_decision_id = f"{base_id}_{uuid.uuid4().hex[:8]}"
                    
                    decision_sql, decision_params = argus_queries.create_decision_query(
                        decision_id=unique_decision_id,
                        run_id=run_id,
                        response_id=response_id,
                        user_id=user_id,
                        action=decision.get("action", "optimize"),
                        entity_type=decision.get("entity_type", "task"),
                        entity_id=decision.get("entity_id"),
                        scope_id=decision.get("scope_id"),
                        certainty=decision.get("certainty", 0.5),
                        reasoning_summary=decision.get("reasoning_summary", ""),
                        proposed_entity=entity,
                        changes=transformed_changes,
                    )
                    await run_sql(conn, decision_sql, decision_params)
                    
                    transformed_decisions.append({
                        "decision_id": unique_decision_id,
                        "action": decision.get("action"),
                        "entity_type": decision.get("entity_type"),
                        "entity_id": decision.get("entity_id"),
                        "scope_id": decision.get("scope_id"),
                        "certainty": decision.get("certainty"),
                        "reasoning_summary": decision.get("reasoning_summary"),
                        "entity": entity,
                        "changes": transformed_changes,
                    })
                
                # Yield the complete result
                complete_data = {
                    'run_id': run_id,
                    'status': 'completed',
                    'decisions': transformed_decisions,
                    'session_summary': complete_result.get('session_summary', ''),
                    'warnings': complete_result.get('warnings', []),
                    'usage': usage,
                }
                yield f"event: complete\ndata: {json.dumps(complete_data, default=str)}\n\n"
                
                logger.info(f"[Argus] Stream completed run {run_id}: {len(transformed_decisions)} decisions in {elapsed_ms}ms")
                
        except Exception as e:
            logger.error(f"[Argus] Stream error for run {run_id}: {e}")
            yield f"event: error\ndata: {json.dumps({'message': str(e)})}\n\n"
            
            try:
                sql, params = argus_queries.update_run_failed_query(run_id, str(e))
                await run_sql_insert(conn, sql, params)
            except:
                pass
    
    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        }
    )


@router.post("/decisions/{decision_id}/action")
async def action_decision(
    decision_id: str,
    request: DecisionActionRequest,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Step 3: Accept, reject, or modify a decision.
    If accepted, actually applies the change.
    """
    try:
        user_id = await _get_user_id(conn, user)
        applied = False
        applied_entity_id = None
        
        # If accepting, we need to apply the change
        if request.action == 'accepted':
            # First, fetch the decision
            decision_sql = """
                SELECT action, entity_type, entity_id, scope_id, proposed_entity, 
                       run_id, reasoning_summary
                FROM decisions
                WHERE decision_id = %(decision_id)s AND user_id = %(user_id)s
            """
            decisions = await run_sql(conn, decision_sql, {"decision_id": decision_id, "user_id": user_id})
            
            if decisions:
                decision = decisions[0]
                decision_action = decision.get("action")
                entity_type = decision.get("entity_type")
                entity_id = decision.get("entity_id")
                scope_id = decision.get("scope_id")
                run_id = decision.get("run_id")
                reasoning = decision.get("reasoning_summary")
                
                # Parse proposed_entity (PostgreSQL JSONB returns dict directly)
                proposed = decision.get("proposed_entity")
                if isinstance(proposed, str):
                    proposed = json.loads(proposed)
                
                entity = request.modified_entity or proposed or {}
                
                # Apply based on action and entity type
                if entity_type == 'task':
                    if decision_action == 'create':
                        applied_entity_id = await _create_task(
                            conn, user_id, scope_id, entity,
                            source_decision_id=decision_id,
                            source_run_id=run_id,
                            ai_reasoning=reasoning
                        )
                        applied = True
                        logger.info(f"[Argus] Created task {applied_entity_id} from decision {decision_id}")
                        
                    elif decision_action == 'optimize' and entity_id:
                        await _update_task(
                            conn, user_id, entity_id, entity,
                            source_decision_id=decision_id,
                            source_run_id=run_id,
                            ai_reasoning=reasoning
                        )
                        applied = True
                        applied_entity_id = entity_id
                        logger.info(f"[Argus] Updated task {entity_id} from decision {decision_id}")
                        
                    elif decision_action == 'archive' and entity_id:
                        await _archive_task(
                            conn, user_id, entity_id,
                            source_decision_id=decision_id,
                            source_run_id=run_id,
                            ai_reasoning=reasoning
                        )
                        applied = True
                        applied_entity_id = entity_id
                        logger.info(f"[Argus] Archived task {entity_id} from decision {decision_id}")
                
                elif entity_type == 'event':
                    if decision_action == 'create' or decision_action == 'create_event':
                        applied_entity_id = await _create_event(
                            conn, user_id, scope_id, entity,
                            source_decision_id=decision_id,
                            source_run_id=run_id,
                            ai_reasoning=reasoning
                        )
                        applied = True
                        logger.info(f"[Argus] Created event {applied_entity_id} from decision {decision_id}")
                        
                    elif decision_action == 'optimize' and entity_id:
                        await _update_event(
                            conn, user_id, entity_id, entity,
                            source_decision_id=decision_id,
                            source_run_id=run_id,
                            ai_reasoning=reasoning
                        )
                        applied = True
                        applied_entity_id = entity_id
                        logger.info(f"[Argus] Updated event {entity_id} from decision {decision_id}")
                
                elif entity_type == 'message':
                    if decision_action == 'optimize' and entity_id:
                        await _update_message(
                            conn, user_id, entity_id, entity,
                            source_decision_id=decision_id,
                            source_run_id=run_id,
                            ai_reasoning=reasoning
                        )
                        applied = True
                        applied_entity_id = entity_id
                        logger.info(f"[Argus] Updated message {entity_id} from decision {decision_id}")
                    
                    elif decision_action == 'draft_response' and entity_id:
                        # Save draft response to message
                        logger.info(f"[Argus] draft_response entity data: {entity}")
                        applied_entity_id = await _save_draft_response(
                            conn, user_id, entity_id, entity,
                            source_decision_id=decision_id,
                            source_run_id=run_id
                        )
                        applied = True
                        logger.info(f"[Argus] Saved draft response for message {entity_id} from decision {decision_id}")
                    
                    elif decision_action == 'extract_tasks' and entity_id:
                        # Extract tasks from message - creates multiple tasks
                        task_ids = await _extract_tasks_from_message(
                            conn, user_id, entity_id, entity,
                            source_decision_id=decision_id,
                            source_run_id=run_id
                        )
                        applied = True
                        applied_entity_id = entity_id  # Keep original message ID
                        logger.info(f"[Argus] Extracted {len(task_ids)} tasks from message {entity_id}")
                    
                    elif decision_action == 'flag_message' and entity_id:
                        # Flag message for attention
                        await _flag_message(
                            conn, user_id, entity_id, entity,
                            source_decision_id=decision_id
                        )
                        applied = True
                        applied_entity_id = entity_id
                        logger.info(f"[Argus] Flagged message {entity_id} from decision {decision_id}")
        
        # Update decision record
        sql, params = argus_queries.update_decision_action_query(
            decision_id=decision_id,
            user_id=user_id,
            user_action=request.action,
            user_modified_entity=request.modified_entity,
            user_feedback=request.feedback,
        )
        await run_sql(conn, sql, params)
        
        # If applied, also mark as applied
        if applied:
            apply_sql = """
                UPDATE decisions
                SET applied = true, 
                    applied_at = CURRENT_TIMESTAMP,
                    entity_id = COALESCE(entity_id, %(applied_entity_id)s)
                WHERE decision_id = %(decision_id)s
            """
            await run_sql_insert(conn, apply_sql, {
                "decision_id": decision_id,
                "applied_entity_id": str(applied_entity_id) if applied_entity_id else None
            })
        
        logger.info(f"[Argus] Decision {decision_id} marked as {request.action}, applied={applied}")
        
        return {
            "status": "ok", 
            "decision_id": decision_id, 
            "action": request.action,
            "applied": applied,
            "entity_id": applied_entity_id,
        }
        
    except Exception as e:
        logger.error(f"[Argus] Failed to action decision {decision_id}: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# =============================================================================
# HELPER FUNCTIONS - Apply decisions to actual entities
# =============================================================================

async def _create_task(
    conn, 
    user_id: int, 
    scope_id, 
    entity: dict,
    source_decision_id: str = None,
    source_run_id: str = None,
    ai_reasoning: str = None
) -> str:
    """Create a new task from an AI decision with full source tracking."""
    import uuid
    from backend.services import changelog_service
    
    # Helper to get value from entity (supports both camelCase and snake_case)
    def get_field(camel, snake, default=None):
        return entity.get(camel) or entity.get(snake) or default
    
    # Get and sanitize datetime fields
    due_date = get_field("dueDate", "due_date")
    scheduled_start = get_field("scheduledStart", "scheduled_start")
    scheduled_end = get_field("scheduledEnd", "scheduled_end")
    
    # Sanitize datetime fields to fix AI errors like "24:30"
    if scheduled_start and isinstance(scheduled_start, str) and 'T' in scheduled_start:
        scheduled_start = _sanitize_datetime(scheduled_start)
    if scheduled_end and isinstance(scheduled_end, str) and 'T' in scheduled_end:
        scheduled_end = _sanitize_datetime(scheduled_end)
    
    # Generate task_id (required for partitioned table)
    task_id = f"task_{uuid.uuid4().hex[:12]}"
    
    # Normalize priority to match DB constraint: urgent, high, normal, low
    priority_map = {"medium": "normal", "p1": "urgent", "p2": "high", "p3": "normal", "p4": "low"}
    raw_priority = entity.get("priority", "normal")
    normalized_priority = priority_map.get(raw_priority, raw_priority)
    
    # Build task dict
    task = {
        "task_id": task_id,
        "scope_id": str(scope_id) if scope_id else "_unclassified",
        "title": entity.get("title", "Untitled Task"),
        "description": entity.get("description"),
        "status": entity.get("status", "pending"),
        "priority": normalized_priority,
        "energy_level": get_field("energyLevel", "energy_level", "medium"),
        "due_date": due_date,
        "scheduled_start": scheduled_start,
        "scheduled_end": scheduled_end,
        "estimated_minutes": get_field("estimatedMinutes", "estimated_minutes"),
        "source": "argus_decision" if source_decision_id else "manual",
        "source_id": source_decision_id,
        "ai_generated": True if source_decision_id else False,
        "ai_reasoning": ai_reasoning or get_field("aiReasoning", "ai_reasoning"),
        "optimization_status": "ai_optimized" if source_decision_id else "manual_init",
    }
    # Remove None values (but keep task_id and scope_id)
    task = {k: v for k, v in task.items() if v is not None or k in ("task_id", "scope_id")}
    
    # Build SQL
    columns = ", ".join(task.keys())
    placeholders = ", ".join(f"%({k})s" for k in task.keys())
    
    sql = f"""
        INSERT INTO tasks ({columns}, user_id, created_at)
        VALUES ({placeholders}, %(user_id)s, CURRENT_TIMESTAMP)
        RETURNING task_id
    """
    params = {**task, "user_id": user_id}
    
    result = await run_sql_returning(conn, sql, params)
    
    # Log to unified changelog (non-blocking)
    if result:
        try:
            await changelog_service.log_create(
                conn=conn,
                user_id=user_id,
                entity_type="task",
                entity_id=str(task_id),
                change_source="argus-ai",
                entity_data=task,
                reasoning=ai_reasoning,
                decision_id=source_decision_id,
                run_id=source_run_id,
            )
        except Exception as e:
            logger.warning(f"[Argus] Failed to log changelog for task create: {e}")
    
    return task_id


async def _update_task(
    conn, 
    user_id: int, 
    task_id, 
    entity: dict,
    source_decision_id: str = None,
    source_run_id: str = None,
    ai_reasoning: str = None
):
    """Update an existing task from an AI decision with changelog tracking."""
    from backend.services import changelog_service
    
    # Get existing task for changelog
    get_sql = """
        SELECT * FROM tasks WHERE task_id = %(task_id)s AND user_id = %(user_id)s
    """
    existing = await run_sql(conn, get_sql, {"task_id": task_id, "user_id": user_id})
    existing_task = existing[0] if existing else {}
    
    # Build update query dynamically
    updates = {}
    field_map = {
        "title": "title",
        "description": "description", 
        "status": "status",
        "priority": "priority",
        "energy_level": "energy_level",
        "due_date": "due_date",
        "scheduled_start": "scheduled_start",
        "scheduled_end": "scheduled_end",
        "estimated_minutes": "estimated_minutes",
        "energyLevel": "energy_level",
        "dueDate": "due_date",
        "scheduledStart": "scheduled_start",
        "scheduledEnd": "scheduled_end",
        "estimatedMinutes": "estimated_minutes",
    }
    
    for entity_field, db_field in field_map.items():
        if entity_field in entity and entity[entity_field] is not None:
            if db_field not in updates:
                value = entity[entity_field]
                # Sanitize datetime fields to fix AI errors like "24:30"
                if db_field in ("scheduled_start", "scheduled_end", "due_date"):
                    if isinstance(value, str) and 'T' in value:
                        value = _sanitize_datetime(value)
                        if value is None:
                            continue  # Skip invalid datetime
                updates[db_field] = value
    
    if source_decision_id:
        updates["optimization_status"] = "ai_optimized"
        if ai_reasoning:
            updates["ai_reasoning"] = ai_reasoning
    
    if updates:
        # Build old/new values for changelog (excluding internal fields)
        old_values = {}
        new_values = {}
        for field, new_val in updates.items():
            if field in ("optimization_status", "ai_reasoning"):
                continue
            old_val = existing_task.get(field)
            if isinstance(old_val, (date, datetime)):
                old_val = str(old_val)
            if old_val != new_val:
                old_values[field] = old_val
                new_values[field] = new_val
        
        set_clauses = [f"{k} = %({k})s" for k in updates.keys()]
        sql = f"""
            UPDATE tasks
            SET {', '.join(set_clauses)}, updated_at = CURRENT_TIMESTAMP
            WHERE task_id = %(task_id)s AND user_id = %(user_id)s
        """
        params = {**updates, "task_id": task_id, "user_id": user_id}
        await run_sql_insert(conn, sql, params)
        
        # Log to unified changelog (non-blocking)
        if new_values:
            try:
                await changelog_service.log_update(
                    conn=conn,
                    user_id=user_id,
                    entity_type="task",
                    entity_id=str(task_id),
                    change_source="argus-ai",
                    old_values=old_values,
                    new_values=new_values,
                    reasoning=ai_reasoning,
                    decision_id=source_decision_id,
                    run_id=source_run_id,
                )
            except Exception as e:
                logger.warning(f"[Argus] Failed to log changelog for task update: {e}")
        
        logger.info(f"[Argus] Updated task {task_id} with fields: {list(updates.keys())}")


async def _archive_task(
    conn, 
    user_id: int, 
    task_id,
    source_decision_id: str = None,
    source_run_id: str = None,
    ai_reasoning: str = None
):
    """Archive a task (set status to 'cancelled') with changelog tracking."""
    from backend.services import changelog_service
    
    # Get old status for changelog
    get_sql = "SELECT status FROM tasks WHERE task_id = %(task_id)s AND user_id = %(user_id)s"
    existing = await run_sql(conn, get_sql, {"task_id": task_id, "user_id": user_id})
    old_status = existing[0].get("status") if existing else None
    
    sql = """
        UPDATE tasks
        SET status = 'cancelled', updated_at = CURRENT_TIMESTAMP
        WHERE task_id = %(task_id)s AND user_id = %(user_id)s
    """
    await run_sql_insert(conn, sql, {"task_id": task_id, "user_id": user_id})
    
    # Log to changelog (non-blocking)
    try:
        await changelog_service.log_update(
            conn=conn,
            user_id=user_id,
            entity_type="task",
            entity_id=str(task_id),
            change_source="argus-ai" if source_decision_id else "manual",
            old_values={"status": old_status},
            new_values={"status": "cancelled"},
            reasoning=ai_reasoning or "Task archived",
            decision_id=source_decision_id,
            run_id=source_run_id,
        )
    except Exception as e:
        logger.warning(f"[Argus] Failed to log changelog for task archive: {e}")


async def _update_event(
    conn, 
    user_id: int, 
    event_id: str, 
    entity: dict,
    source_decision_id: str = None,
    source_run_id: str = None,
    ai_reasoning: str = None
):
    """Update an existing event from an AI decision with changelog tracking."""
    from backend.services import changelog_service
    
    # Get existing event for changelog
    get_sql = """
        SELECT * FROM events WHERE event_id = %(event_id)s AND user_id = %(user_id)s
    """
    existing = await run_sql(conn, get_sql, {"event_id": event_id, "user_id": user_id})
    if not existing:
        logger.warning(f"[Argus] Event {event_id} not found for update")
        return
    
    existing_event = existing[0]
    
    # Field mapping (camelCase from AI -> snake_case for DB)
    field_map = {
        "title": "title",
        "description": "description", 
        "location": "location",
        "status": "status",
        "sphere_id": "sphere_id",
        "scope_id": "scope_id",
        "start_time": "start_time",
        "end_time": "end_time",
        "startTime": "start_time",
        "endTime": "end_time",
        "sphereId": "sphere_id",
        "scopeId": "scope_id",
    }
    
    updates = {}
    old_values = {}
    new_values = {}
    
    for entity_field, db_field in field_map.items():
        if entity_field in entity and entity[entity_field] is not None:
            if db_field not in updates:
                new_val = entity[entity_field]
                old_val = existing_event.get(db_field)
                
                # Convert datetime for comparison
                if isinstance(old_val, (date, datetime)):
                    old_val = str(old_val)
                
                if old_val != new_val:
                    updates[db_field] = new_val
                    old_values[db_field] = old_val
                    new_values[db_field] = new_val
    
    if not updates:
        logger.info(f"[Argus] No changes for event {event_id}")
        return
    
    # Handle scope_id change (requires partition move)
    old_scope_id = existing_event.get("scope_id")
    new_scope_id = updates.get("scope_id", old_scope_id)
    scope_changed = old_scope_id != new_scope_id
    
    if scope_changed:
        # Delete from old partition, insert into new
        await run_sql(conn, 
            "DELETE FROM events WHERE event_id = %(event_id)s AND user_id = %(user_id)s AND scope_id = %(scope_id)s",
            {"event_id": event_id, "user_id": user_id, "scope_id": old_scope_id}
        )
        
        # Merge updates into existing
        for k, v in updates.items():
            existing_event[k] = v
        existing_event["updated_at"] = datetime.utcnow()
        
        # Remove non-column fields
        for jf in ["sphere_name", "sphere_color", "scope_name", "scope_full_name", "scope_color"]:
            existing_event.pop(jf, None)
        
        columns = list(existing_event.keys())
        placeholders = ", ".join(f"%({c})s" for c in columns)
        
        await run_sql(conn,
            f"INSERT INTO events ({', '.join(columns)}) VALUES ({placeholders})",
            existing_event
        )
    else:
        # Simple update
        set_clauses = [f"{k} = %({k})s" for k in updates.keys()]
        sql = f"""
            UPDATE events
            SET {', '.join(set_clauses)}, updated_at = CURRENT_TIMESTAMP
            WHERE event_id = %(event_id)s AND user_id = %(user_id)s
        """
        params = {**updates, "event_id": event_id, "user_id": user_id}
        await run_sql_insert(conn, sql, params)
    
    # Log to changelog (non-blocking)
    if new_values:
        try:
            await changelog_service.log_update(
                conn=conn,
                user_id=user_id,
                entity_type="event",
                entity_id=event_id,
                change_source="argus-ai",
                old_values=old_values,
                new_values=new_values,
                reasoning=ai_reasoning,
                decision_id=source_decision_id,
                run_id=source_run_id,
            )
        except Exception as e:
            logger.warning(f"[Argus] Failed to log changelog for event update: {e}")
    
    logger.info(f"[Argus] Updated event {event_id} with fields: {list(updates.keys())}")


async def _update_message(
    conn, 
    user_id: int, 
    message_id: str, 
    entity: dict,
    source_decision_id: str = None,
    source_run_id: str = None,
    ai_reasoning: str = None
):
    """Update an existing message from an AI decision with changelog tracking."""
    from backend.services import changelog_service
    
    # Get existing message
    get_sql = """
        SELECT * FROM messages WHERE message_id = %(message_id)s AND user_id = %(user_id)s
    """
    existing = await run_sql(conn, get_sql, {"message_id": message_id, "user_id": user_id})
    if not existing:
        logger.warning(f"[Argus] Message {message_id} not found for update")
        return
    
    existing_msg = existing[0]
    
    # Field mapping - messages typically get classified/reclassified
    field_map = {
        "sphere_id": "sphere_id",
        "scope_id": "scope_id",
        "priority": "priority",
        "is_read": "is_read",
        "is_starred": "is_starred",
        "sphereId": "sphere_id",
        "scopeId": "scope_id",
        "isRead": "is_read",
        "isStarred": "is_starred",
    }
    
    updates = {}
    old_values = {}
    new_values = {}
    
    for entity_field, db_field in field_map.items():
        if entity_field in entity and entity[entity_field] is not None:
            if db_field not in updates:
                new_val = entity[entity_field]
                old_val = existing_msg.get(db_field)
                if old_val != new_val:
                    updates[db_field] = new_val
                    old_values[db_field] = old_val
                    new_values[db_field] = new_val
    
    if not updates:
        logger.info(f"[Argus] No changes for message {message_id}")
        return
    
    # Handle scope_id change (requires partition move)
    old_scope_id = existing_msg.get("scope_id")
    new_scope_id = updates.get("scope_id", old_scope_id)
    scope_changed = old_scope_id != new_scope_id
    
    if scope_changed:
        # Delete from old partition
        await run_sql(conn,
            "DELETE FROM messages WHERE message_id = %(message_id)s AND user_id = %(user_id)s AND scope_id = %(scope_id)s",
            {"message_id": message_id, "user_id": user_id, "scope_id": old_scope_id}
        )
        
        # Merge updates
        for k, v in updates.items():
            existing_msg[k] = v
        existing_msg["classification_source"] = "argus_ai"
        existing_msg["classified_at"] = datetime.utcnow()
        existing_msg["classified_by"] = source_decision_id
        existing_msg["updated_at"] = datetime.utcnow()
        
        # Handle JSONB columns
        from psycopg2.extras import Json
        jsonb_columns = ['gmail_raw_headers', 'ai_action_items', 'ai_key_dates', 'ai_entities', 'tags']
        for col in jsonb_columns:
            if col in existing_msg and existing_msg[col] is not None and isinstance(existing_msg[col], (dict, list)):
                existing_msg[col] = Json(existing_msg[col])
        
        columns = list(existing_msg.keys())
        placeholders = ", ".join(f"%({c})s" for c in columns)
        
        await run_sql(conn,
            f"INSERT INTO messages ({', '.join(columns)}) VALUES ({placeholders})",
            existing_msg
        )
    else:
        # Simple update
        set_clauses = [f"{k} = %({k})s" for k in updates.keys()]
        sql = f"""
            UPDATE messages
            SET {', '.join(set_clauses)}, updated_at = CURRENT_TIMESTAMP
            WHERE message_id = %(message_id)s AND user_id = %(user_id)s
        """
        params = {**updates, "message_id": message_id, "user_id": user_id}
        await run_sql_insert(conn, sql, params)
    
    # Log to changelog (non-blocking)
    if new_values:
        try:
            await changelog_service.log_update(
                conn=conn,
                user_id=user_id,
                entity_type="message",
                entity_id=message_id,
                change_source="argus-ai",
                old_values=old_values,
                new_values=new_values,
                reasoning=ai_reasoning,
                decision_id=source_decision_id,
                run_id=source_run_id,
            )
        except Exception as e:
            logger.warning(f"[Argus] Failed to log changelog for message update: {e}")
    
    logger.info(f"[Argus] Updated message {message_id} with fields: {list(updates.keys())}")


@router.get("/decisions")
async def get_all_decisions(
    limit: int = 100,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """Get all decisions for the current user (pending, accepted, rejected)."""
    try:
        user_id = await _get_user_id(conn, user)
        
        sql, params = argus_queries.get_all_decisions_query(user_id, limit)
        decisions = await run_sql(conn, sql, params)
        
        # Parse JSON fields for each decision
        for d in decisions:
            if d.get("proposed_entity") and isinstance(d["proposed_entity"], str):
                try:
                    d["proposed_entity"] = json.loads(d["proposed_entity"])
                except:
                    pass
            if d.get("changes") and isinstance(d["changes"], str):
                try:
                    d["changes"] = json.loads(d["changes"])
                except:
                    pass
        
        return {"decisions": decisions, "count": len(decisions)}
        
    except Exception as e:
        logger.error(f"[Argus] Failed to get all decisions: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/decisions/pending")
async def get_pending_decisions(
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """Get all pending decisions for the current user."""
    try:
        user_id = await _get_user_id(conn, user)
        
        sql, params = argus_queries.get_pending_decisions_query(user_id)
        decisions = await run_sql(conn, sql, params)
        
        # Parse JSON fields for each decision (PostgreSQL JSONB may already return dicts)
        for d in decisions:
            if d.get("proposed_entity") and isinstance(d["proposed_entity"], str):
                try:
                    d["proposed_entity"] = json.loads(d["proposed_entity"])
                except:
                    pass
            if d.get("changes") and isinstance(d["changes"], str):
                try:
                    d["changes"] = json.loads(d["changes"])
                except:
                    pass
        
        return {"decisions": decisions, "count": len(decisions)}
        
    except Exception as e:
        logger.error(f"[Argus] Failed to get pending decisions: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/runs")
async def list_runs(
    limit: int = 50,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """Get all runs for the current user."""
    try:
        user_id = await _get_user_id(conn, user)
        
        sql, params = argus_queries.get_recent_runs_query(user_id, limit)
        runs = await run_sql(conn, sql, params)
        
        return {"runs": runs}
        
    except Exception as e:
        logger.error(f"[Argus] Failed to list runs: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/runs/{run_id}")
async def get_run(
    run_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """Get run details including decisions."""
    try:
        user_id = await _get_user_id(conn, user)
        
        sql, params = argus_queries.get_run_query(run_id, user_id)
        runs = await run_sql(conn, sql, params)
        
        if not runs:
            raise HTTPException(404, "Run not found")
        
        run = runs[0]
        
        sql, params = argus_queries.get_run_decisions_query(run_id, user_id)
        decisions = await run_sql(conn, sql, params)
        
        return {
            "run": run,
            "decisions": decisions,
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"[Argus] Failed to get run {run_id}: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/health")
async def health():
    """Check if Argus service is configured and ready."""
    from backend.config import settings
    
    claude_ok = bool(settings.claude_api_key)
    openai_ok = bool(settings.openai_api_key)
    
    return {
        "status": "ok" if (claude_ok or openai_ok) else "not_configured",
        "claude_configured": claude_ok,
        "openai_configured": openai_ok,
        "preferred_provider": "claude" if claude_ok else ("openai" if openai_ok else None),
    }


# =============================================================================
# NEW ACTION HELPERS - Events and Messages
# =============================================================================

async def _create_event(
    conn, 
    user_id: int, 
    scope_id, 
    entity: dict,
    source_decision_id: str = None,
    source_run_id: str = None,
    ai_reasoning: str = None
) -> str:
    """Create a new event from an AI decision."""
    import uuid
    from backend.services import changelog_service
    
    # Helper to get value from entity (supports both camelCase and snake_case)
    def get_field(camel, snake, default=None):
        return entity.get(camel) or entity.get(snake) or default
    
    # Generate event_id
    event_id = f"event_{uuid.uuid4().hex[:12]}"
    
    # Build event dict
    event = {
        "event_id": event_id,
        "scope_id": str(scope_id) if scope_id else "_unclassified",
        "title": entity.get("title", "Untitled Event"),
        "description": entity.get("description"),
        "start_time": get_field("start", "start_time"),
        "end_time": get_field("end", "end_time"),
        "event_type": get_field("eventType", "event_type", "event"),
        "location": entity.get("location"),
        "is_all_day": get_field("isAllDay", "is_all_day", False),
        "source": "argus_decision" if source_decision_id else "manual",
        "source_id": source_decision_id,
        "ai_generated": True if source_decision_id else False,
    }
    
    # Remove None values (but keep event_id and scope_id)
    event = {k: v for k, v in event.items() if v is not None or k in ("event_id", "scope_id")}
    
    # Build SQL
    columns = ", ".join(event.keys())
    placeholders = ", ".join(f"%({k})s" for k in event.keys())
    
    sql = f"""
        INSERT INTO events ({columns}, user_id, created_at)
        VALUES ({placeholders}, %(user_id)s, CURRENT_TIMESTAMP)
        RETURNING event_id
    """
    params = {**event, "user_id": user_id}
    
    result = await run_sql_returning(conn, sql, params)
    
    # Log to changelog
    if result:
        try:
            await changelog_service.log_create(
                conn=conn,
                user_id=user_id,
                entity_type="event",
                entity_id=str(event_id),
                change_source="argus-ai",
                entity_data=event,
                reasoning=ai_reasoning,
                decision_id=source_decision_id,
                run_id=source_run_id,
            )
        except Exception as e:
            logger.warning(f"[Argus] Failed to log changelog for event create: {e}")
    
    return event_id


async def _save_draft_response(
    conn, 
    user_id: int, 
    message_id: str, 
    entity: dict,
    source_decision_id: str = None,
    source_run_id: str = None
) -> str:
    """Save a draft response for a message."""
    import uuid
    
    logger.info(f"[Argus] _save_draft_response called with entity: {entity}")
    
    # Extract draft info from entity - try multiple possible locations
    draft_subject = entity.get("subject", "") or entity.get("draft_subject", "")
    draft_body = entity.get("body", "") or entity.get("draft_body", "") or entity.get("response", "")
    draft_tone = entity.get("tone", "professional")
    suggested_send_time = entity.get("suggested_send_time")
    
    logger.info(f"[Argus] Extracted - subject: {draft_subject[:50] if draft_subject else 'empty'}, body length: {len(draft_body)}, tone: {draft_tone}")
    
    # Store in message_drafts table (or a JSON field on the message)
    # For now, update the message with draft info
    sql = """
        UPDATE messages
        SET 
            draft_response = %(draft_response)s,
            draft_response_created_at = CURRENT_TIMESTAMP,
            draft_response_source = 'argus_decision',
            updated_at = CURRENT_TIMESTAMP
        WHERE message_id = %(message_id)s 
          AND user_id = %(user_id)s
        RETURNING message_id
    """
    
    draft_response = {
        "subject": draft_subject,
        "body": draft_body,
        "tone": draft_tone,
        "suggested_send_time": suggested_send_time,
        "decision_id": source_decision_id,
    }
    
    # Use json.dumps for JSONB - psycopg2 handles the conversion
    params = {
        "message_id": message_id,
        "user_id": user_id,
        "draft_response": json.dumps(draft_response),
    }
    
    try:
        result = await run_sql_returning(conn, sql, params)
        logger.info(f"[Argus] Saved draft response for message {message_id}: {result}")
        return message_id if result else None
    except Exception as e:
        logger.error(f"[Argus] Failed to save draft response for {message_id}: {e}")
        # The draft_response column might not exist - log but don't fail
        return message_id


async def _extract_tasks_from_message(
    conn, 
    user_id: int, 
    message_id: str, 
    entity: dict,
    source_decision_id: str = None,
    source_run_id: str = None
) -> list:
    """Extract and create tasks from a message's action items."""
    import uuid
    from backend.services import changelog_service
    
    action_items = entity.get("action_items_extracted", [])
    if not action_items:
        action_items = entity.get("tasks", [])
    
    created_task_ids = []
    scope_id = entity.get("scopeId") or entity.get("scope_id") or "_unclassified"
    
    for item in action_items:
        if isinstance(item, str):
            # Simple string task
            task_title = item
            task_data = {"title": task_title}
        else:
            # Full task object
            task_data = item
        
        task_id = f"task_{uuid.uuid4().hex[:12]}"
        
        task = {
            "task_id": task_id,
            "scope_id": str(scope_id),
            "title": task_data.get("title", "Extracted Task"),
            "description": task_data.get("description"),
            "status": "pending",
            "priority": task_data.get("priority", "normal"),
            "due_date": task_data.get("due_date"),
            "related_message_ids": [message_id],
            "source": "argus_extract",
            "source_id": source_decision_id,
            "ai_generated": True,
        }
        
        # Remove None values
        task = {k: v for k, v in task.items() if v is not None or k in ("task_id", "scope_id")}
        
        # Handle array field
        if "related_message_ids" in task:
            from psycopg2.extras import Json
            task["related_message_ids"] = task["related_message_ids"]
        
        columns = ", ".join(task.keys())
        placeholders = ", ".join(f"%({k})s" for k in task.keys())
        
        sql = f"""
            INSERT INTO tasks ({columns}, user_id, created_at)
            VALUES ({placeholders}, %(user_id)s, CURRENT_TIMESTAMP)
            RETURNING task_id
        """
        params = {**task, "user_id": user_id}
        
        try:
            result = await run_sql_returning(conn, sql, params)
            if result:
                created_task_ids.append(task_id)
                
                # Log to changelog
                try:
                    await changelog_service.log_create(
                        conn=conn,
                        user_id=user_id,
                        entity_type="task",
                        entity_id=str(task_id),
                        change_source="argus-ai",
                        entity_data=task,
                        reasoning=f"Extracted from message {message_id}",
                        decision_id=source_decision_id,
                        run_id=source_run_id,
                    )
                except Exception as e:
                    logger.warning(f"[Argus] Failed to log changelog for extracted task: {e}")
        except Exception as e:
            logger.warning(f"[Argus] Failed to create extracted task: {e}")
    
    return created_task_ids


async def _flag_message(
    conn, 
    user_id: int, 
    message_id: str, 
    entity: dict,
    source_decision_id: str = None
):
    """Flag a message for attention (urgent, needs response, etc.)."""
    
    flag_type = entity.get("flag_type", "needs_attention")
    flag_reason = entity.get("reason") or entity.get("reasoning_summary", "")
    
    # Update message with flag
    sql = """
        UPDATE messages
        SET 
            needs_response = CASE WHEN %(flag_type)s = 'needs_response' THEN true ELSE needs_response END,
            priority = CASE WHEN %(flag_type)s = 'urgent' THEN 'high' ELSE priority END,
            is_pinned = CASE WHEN %(flag_type)s = 'important' THEN true ELSE is_pinned END,
            updated_at = CURRENT_TIMESTAMP
        WHERE message_id = %(message_id)s 
          AND user_id = %(user_id)s
        RETURNING message_id
    """
    
    params = {
        "message_id": message_id,
        "user_id": user_id,
        "flag_type": flag_type,
    }
    
    try:
        await run_sql_returning(conn, sql, params)
    except Exception as e:
        logger.warning(f"[Argus] Failed to flag message: {e}")
