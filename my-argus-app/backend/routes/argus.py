"""
Argus API Routes - AI Optimization Endpoints

Multi-step flow:
1. POST /api/argus/runs - Create run (saves to DB)
2. POST /api/argus/runs/{id}/execute - Run AI optimization (non-streaming)
3. POST /api/argus/runs/{id}/stream - Run AI optimization with SSE streaming
4. GET /api/argus/runs/{id} - Get run with decisions
5. POST /api/argus/decisions/{id}/action - Accept/reject a decision
"""

import json
import logging
import time
import uuid
from typing import Any, Dict, List, Optional, Union
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from backend.services import argus_service
from backend.dependencies import get_db_connection, get_current_user, User
from backend.queries.exec import run_sql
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
        "SELECT user_id FROM dev.users.bronze_users WHERE username = :username",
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
    
    Changes are stored as JSON in the run record (not separate table).
    """
    try:
        user_id = await _get_user_id(conn, user)
        run_id = request.session.get("id") or str(uuid.uuid4())
        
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
    This is the slow step that calls OpenAI.
    
    Creates:
    - bronze_response record (raw AI output)
    - bronze_decision records (parsed decisions)
    - Updates bronze_run with AI metadata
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
        await run_sql(conn, sql, params)
        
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
        
        # 3. Create decision records (parsed from response)
        # Also transform decisions for frontend (entity_json -> entity, old_value/new_value -> from/to)
        transformed_decisions = []
        for decision in decisions:
            # Parse entity_json string back to object
            entity_json_str = decision.get("entity_json", "{}")
            try:
                proposed_entity = json.loads(entity_json_str) if isinstance(entity_json_str, str) else entity_json_str
            except json.JSONDecodeError:
                proposed_entity = {}
                logger.warning(f"[Argus] Failed to parse entity_json for decision {decision.get('decision_id')}")
            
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
            
            decision_sql, decision_params = argus_queries.create_decision_query(
                decision_id=decision.get("decision_id") or str(uuid.uuid4()),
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
            
            # Build transformed decision for response
            transformed_decisions.append({
                "decision_id": decision.get("decision_id"),
                "action": decision.get("action"),
                "entity_type": decision.get("entity_type"),
                "entity_id": decision.get("entity_id"),
                "scope_id": decision.get("scope_id"),
                "certainty": decision.get("certainty"),
                "reasoning_summary": decision.get("reasoning_summary"),
                "entity": proposed_entity,  # Parsed object for frontend
                "changes": transformed_changes,  # from/to format for frontend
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
            await run_sql(conn, sql, params)
        except:
            pass  # Don't fail on cleanup
        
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
    
    Event types:
    - thinking: {"content": "AI thinking text..."}
    - complete: {full result with decisions}
    - error: {"message": "error description"}
    """
    start_time = time.time()
    
    async def event_generator():
        """Generate SSE events from the optimization stream."""
        user_id = None
        try:
            # Get user ID (we have to do this inside the generator)
            result = await run_sql(
                conn,
                "SELECT user_id FROM dev.users.bronze_users WHERE username = :username",
                {"username": "robert"}  # TODO: Map from user.email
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
                    # Don't yield complete yet - save to DB first
                    
                elif event_type == "error":
                    yield f"event: error\ndata: {json.dumps({'message': event['message']})}\n\n"
                    
                    # Update run as failed
                    try:
                        sql, params = argus_queries.update_run_failed_query(run_id, event['message'])
                        await run_sql(conn, sql, params)
                    except:
                        pass
                    return
            
            if complete_result:
                elapsed_ms = int((time.time() - start_time) * 1000)
                
                # Save to database
                usage = complete_result.get("_usage", {})
                decisions = complete_result.get("decisions", [])
                response_id = str(uuid.uuid4())
                
                # 1. Update run with AI call metadata
                sql, params = argus_queries.update_run_completed_query(
                    run_id=run_id,
                    ai_model=usage.get("model", "claude-3-5-sonnet"),
                    prompt_tokens=usage.get("prompt_tokens", 0),
                    completion_tokens=usage.get("completion_tokens", 0),
                    total_tokens=usage.get("total_tokens", 0),
                    estimated_cost_usd=usage.get("estimated_cost_usd", 0),
                    ai_response_time_ms=elapsed_ms,
                )
                await run_sql(conn, sql, params)
                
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
                    # Handle entity (could be object or string)
                    entity = decision.get("entity", {})
                    if isinstance(entity, str):
                        try:
                            entity = json.loads(entity)
                        except:
                            entity = {}
                    
                    # Handle changes (could have from/to or old_value/new_value)
                    raw_changes = decision.get("changes", [])
                    transformed_changes = []
                    for c in raw_changes:
                        transformed_changes.append({
                            "field": c.get("field"),
                            "from": c.get("from") or c.get("old_value"),
                            "to": c.get("to") or c.get("new_value"),
                        })
                    
                    decision_sql, decision_params = argus_queries.create_decision_query(
                        decision_id=decision.get("decision_id") or str(uuid.uuid4()),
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
                        "decision_id": decision.get("decision_id"),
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
            
            # Update run as failed
            try:
                sql, params = argus_queries.update_run_failed_query(run_id, str(e))
                await run_sql(conn, sql, params)
            except:
                pass
    
    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",  # Disable nginx buffering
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
    
    If accepted, actually applies the change:
    - create → inserts new entity
    - optimize → updates existing entity
    - archive → marks entity as archived
    """
    try:
        user_id = await _get_user_id(conn, user)
        applied = False
        applied_entity_id = None
        
        # If accepting, we need to apply the change
        if request.action == 'accepted':
            # First, fetch the decision to get the proposed entity
            decision_sql = f"""
                SELECT action, entity_type, entity_id, scope_id, proposed_entity, 
                       run_id, reasoning_summary
                FROM {argus_queries.DECISION_TABLE}
                WHERE decision_id = :decision_id AND user_id = :user_id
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
                
                # Parse proposed_entity
                proposed = decision.get("proposed_entity")
                if isinstance(proposed, str):
                    proposed = json.loads(proposed)
                
                # Use modified entity if provided, otherwise use proposed
                entity = request.modified_entity or proposed or {}
                
                # Apply based on action and entity type
                if entity_type == 'task':
                    if decision_action == 'create':
                        # Create new task with source tracking
                        applied_entity_id = await _create_task(
                            conn, user_id, scope_id, entity,
                            source_decision_id=decision_id,
                            source_run_id=run_id,
                            ai_reasoning=reasoning
                        )
                        applied = True
                        logger.info(f"[Argus] Created task {applied_entity_id} from decision {decision_id}")
                        
                    elif decision_action == 'optimize' and entity_id:
                        # Update existing task with AI tracking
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
                        # Archive task (set status to archived)
                        await _archive_task(conn, user_id, entity_id)
                        applied = True
                        applied_entity_id = entity_id
                        logger.info(f"[Argus] Archived task {entity_id} from decision {decision_id}")
                
                # TODO: Add support for events, messages when those tables exist
        
        # Update decision record
        sql, params = argus_queries.update_decision_action_query(
            decision_id=decision_id,
            user_id=user_id,
            user_action=request.action,
            user_modified_entity=request.modified_entity,
            user_feedback=request.feedback,
        )
        await run_sql(conn, sql, params)
        
        # If applied, also mark as applied and store the created entity_id
        if applied:
            apply_sql = f"""
                UPDATE {argus_queries.DECISION_TABLE}
                SET applied = true, 
                    applied_at = current_timestamp(),
                    entity_id = COALESCE(entity_id, :applied_entity_id)
                WHERE decision_id = :decision_id
            """
            await run_sql(conn, apply_sql, {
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
) -> int:
    """Create a new task from an AI decision with full source tracking."""
    from backend.queries import tasks as task_queries
    
    # Helper to get value from entity (supports both camelCase and snake_case)
    def get_field(camel, snake, default=None):
        return entity.get(camel) or entity.get(snake) or default
    
    # Build task dict matching the query expectations
    task = {
        "scope_id": int(scope_id) if scope_id else None,
        "title": entity.get("title", "Untitled Task"),
        "description": entity.get("description"),
        "status": entity.get("status", "pending"),
        "priority": entity.get("priority", "medium"),
        "energy_level": get_field("energyLevel", "energy_level", "medium"),
        "due_date": get_field("dueDate", "due_date"),
        "scheduled_start": get_field("scheduledStart", "scheduled_start"),
        "scheduled_end": get_field("scheduledEnd", "scheduled_end"),
        "estimated_minutes": get_field("estimatedMinutes", "estimated_minutes"),
        # Source tracking - links back to the Argus decision
        "source": "argus_decision" if source_decision_id else "manual",
        "source_id": source_decision_id,  # Decision ID for traceability
        "ai_generated": True if source_decision_id else False,
        "ai_reasoning": ai_reasoning or get_field("aiReasoning", "ai_reasoning"),
        "optimization_status": "ai_optimized" if source_decision_id else "manual_init",
    }
    # Remove None values
    task = {k: v for k, v in task.items() if v is not None}
    
    sql, params = task_queries.create_task_query(user_id=user_id, task=task)
    await run_sql(conn, sql, params)
    logger.info(f"[Argus] Created task with source={task.get('source')}, decision={source_decision_id}")
    
    # Get the created task ID (query the latest task for this user)
    get_id_sql = """
        SELECT task_id FROM dev.tasks.bronze_tasks 
        WHERE user_id = :user_id 
        ORDER BY created_at DESC 
        LIMIT 1
    """
    result = await run_sql(conn, get_id_sql, {"user_id": user_id})
    
    if result and len(result) > 0:
        return result[0].get("task_id")
    return None


async def _update_task(
    conn, 
    user_id: int, 
    task_id, 
    entity: dict,
    source_decision_id: str = None,
    source_run_id: str = None,
    ai_reasoning: str = None
):
    """Update an existing task from an AI decision with history tracking."""
    from datetime import datetime
    
    # Build update query dynamically based on what fields are in entity
    # Map both camelCase (from AI) and snake_case to DB column names
    updates = {}
    field_map = {
        # snake_case -> db column
        "title": "title",
        "description": "description", 
        "status": "status",
        "priority": "priority",
        "energy_level": "energy_level",
        "due_date": "due_date",
        "scheduled_start": "scheduled_start",
        "scheduled_end": "scheduled_end",
        "estimated_minutes": "estimated_minutes",
        # camelCase -> db column (AI often returns these)
        "energyLevel": "energy_level",
        "dueDate": "due_date",
        "scheduledStart": "scheduled_start",
        "scheduledEnd": "scheduled_end",
        "estimatedMinutes": "estimated_minutes",
    }
    
    for entity_field, db_field in field_map.items():
        if entity_field in entity and entity[entity_field] is not None:
            # Don't overwrite if we already have this db_field from another key
            if db_field not in updates:
                updates[db_field] = entity[entity_field]
    
    # If this is from an AI decision, update AI tracking fields
    if source_decision_id:
        updates["optimization_status"] = "ai_optimized"
        if ai_reasoning:
            updates["ai_reasoning"] = ai_reasoning
        
        # Get current reasoning_history to append to it
        get_history_sql = """
            SELECT reasoning_history FROM dev.tasks.bronze_tasks
            WHERE task_id = :task_id AND user_id = :user_id
        """
        result = await run_sql(conn, get_history_sql, {"task_id": int(task_id), "user_id": user_id})
        
        current_history = []
        if result and len(result) > 0:
            history_val = result[0].get("reasoning_history")
            if history_val:
                if isinstance(history_val, str):
                    try:
                        current_history = json.loads(history_val)
                    except:
                        current_history = []
                elif isinstance(history_val, list):
                    current_history = history_val
        
        # Create new history entry
        new_entry = {
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "source": "argus",
            "decision_id": source_decision_id,
            "run_id": source_run_id,
            "reasoning": ai_reasoning,
            "changes": {k: v for k, v in updates.items() if k not in ["optimization_status", "ai_reasoning"]}
        }
        current_history.append(new_entry)
        updates["reasoning_history"] = json.dumps(current_history)
    
    if updates:
        set_clauses = [f"{k} = :{k}" for k in updates.keys()]
        sql = f"""
            UPDATE dev.tasks.bronze_tasks
            SET {', '.join(set_clauses)}, updated_at = current_timestamp()
            WHERE task_id = :task_id AND user_id = :user_id
        """
        params = {**updates, "task_id": int(task_id), "user_id": user_id}
        await run_sql(conn, sql, params)
        logger.info(f"[Argus] Updated task {task_id} with fields: {list(updates.keys())} (AI decision: {source_decision_id})")


async def _archive_task(conn, user_id: int, task_id):
    """Archive a task (set status to 'archived')."""
    sql = """
        UPDATE dev.tasks.bronze_tasks
        SET status = 'archived', updated_at = current_timestamp()
        WHERE task_id = :task_id AND user_id = :user_id
    """
    await run_sql(conn, sql, {"task_id": int(task_id), "user_id": user_id})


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
        
        # Get run
        sql, params = argus_queries.get_run_query(run_id, user_id)
        runs = await run_sql(conn, sql, params)
        
        if not runs:
            raise HTTPException(404, "Run not found")
        
        run = runs[0]
        
        # Get decisions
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
