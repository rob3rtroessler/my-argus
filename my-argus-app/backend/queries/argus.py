# my-argus-app/backend/queries/argus.py
"""SQL queries for Argus AI runs, responses, and decisions."""

import json
from typing import Any, Dict, List, Optional

CATALOG = "dev"
SCHEMA = "decisions"
RUN_TABLE = f"{CATALOG}.{SCHEMA}.bronze_run"
RESPONSE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_response"
DECISION_TABLE = f"{CATALOG}.{SCHEMA}.bronze_decision"


# =============================================================================
# RUN QUERIES
# =============================================================================

def create_run_query(
    run_id: str,
    user_id: int,
    input_context: str,
    task_count: int,
    event_count: int,
    message_count: int,
    optimization_count: int
) -> tuple:
    """Create a new run record."""
    sql = f"""
        INSERT INTO {RUN_TABLE} (
            run_id, user_id, status, started_at, created_at,
            input_context,
            task_count, event_count, message_count, optimization_count
        ) VALUES (
            :run_id, :user_id, 'processing', current_timestamp(), current_timestamp(),
            :input_context,
            :task_count, :event_count, :message_count, :optimization_count
        )
    """
    params = {
        "run_id": run_id,
        "user_id": user_id,
        "input_context": input_context,
        "task_count": task_count,
        "event_count": event_count,
        "message_count": message_count,
        "optimization_count": optimization_count,
    }
    return sql, params


def update_run_completed_query(
    run_id: str,
    ai_model: str,
    prompt_tokens: int,
    completion_tokens: int,
    total_tokens: int,
    estimated_cost_usd: float,
    ai_response_time_ms: int
) -> tuple:
    """Update run after AI call completes (response content goes to bronze_response)."""
    sql = f"""
        UPDATE {RUN_TABLE}
        SET 
            status = 'completed',
            completed_at = current_timestamp(),
            ai_model = :ai_model,
            prompt_tokens = :prompt_tokens,
            completion_tokens = :completion_tokens,
            total_tokens = :total_tokens,
            estimated_cost_usd = :estimated_cost_usd,
            ai_response_time_ms = :ai_response_time_ms,
            updated_at = current_timestamp()
        WHERE run_id = :run_id
    """
    params = {
        "run_id": run_id,
        "ai_model": ai_model,
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
        "total_tokens": total_tokens,
        "estimated_cost_usd": estimated_cost_usd,
        "ai_response_time_ms": ai_response_time_ms,
    }
    return sql, params


def update_run_failed_query(run_id: str, error_message: str) -> tuple:
    """Update run if AI call fails."""
    sql = f"""
        UPDATE {RUN_TABLE}
        SET 
            status = 'failed',
            completed_at = current_timestamp(),
            error_message = :error_message,
            updated_at = current_timestamp()
        WHERE run_id = :run_id
    """
    return sql, {"run_id": run_id, "error_message": error_message}


def get_run_query(run_id: str, user_id: int) -> tuple:
    """Get a single run by ID with response data."""
    sql = f"""
        SELECT 
            r.*,
            resp.session_summary,
            resp.decision_count,
            resp.warnings
        FROM {RUN_TABLE} r
        LEFT JOIN {RESPONSE_TABLE} resp ON r.run_id = resp.run_id
        WHERE r.run_id = :run_id AND r.user_id = :user_id
    """
    return sql, {"run_id": run_id, "user_id": user_id}


def get_recent_runs_query(user_id: int, limit: int = 50) -> tuple:
    """Get recent runs for a user with response summaries."""
    sql = f"""
        SELECT DISTINCT
            r.run_id,
            r.user_id,
            r.status,
            r.started_at,
            r.completed_at,
            r.task_count,
            r.event_count,
            r.message_count,
            r.optimization_count,
            r.ai_model,
            r.prompt_tokens,
            r.completion_tokens,
            r.total_tokens,
            r.estimated_cost_usd,
            r.ai_response_time_ms,
            r.error_message,
            r.created_at,
            resp.session_summary,
            resp.decision_count
        FROM {RUN_TABLE} r
        LEFT JOIN {RESPONSE_TABLE} resp ON r.run_id = resp.run_id
        WHERE r.user_id = :user_id
        ORDER BY r.created_at DESC
        LIMIT {limit}
    """
    return sql, {"user_id": user_id}


# =============================================================================
# RESPONSE QUERIES
# =============================================================================

def create_response_query(
    response_id: str,
    run_id: str,
    user_id: int,
    raw_response: str,
    session_summary: str,
    warnings: List[str],
    decision_count: int
) -> tuple:
    """Create an AI response record."""
    sql = f"""
        INSERT INTO {RESPONSE_TABLE} (
            response_id, run_id, user_id,
            raw_response, session_summary, warnings, decision_count,
            received_at, created_at
        ) VALUES (
            :response_id, :run_id, :user_id,
            :raw_response, :session_summary, :warnings, :decision_count,
            current_timestamp(), current_timestamp()
        )
    """
    params = {
        "response_id": response_id,
        "run_id": run_id,
        "user_id": user_id,
        "raw_response": raw_response,
        "session_summary": session_summary,
        "warnings": warnings,
        "decision_count": decision_count,
    }
    return sql, params


def get_response_query(run_id: str, user_id: int) -> tuple:
    """Get response for a run."""
    sql = f"""
        SELECT * FROM {RESPONSE_TABLE}
        WHERE run_id = :run_id AND user_id = :user_id
    """
    return sql, {"run_id": run_id, "user_id": user_id}


# =============================================================================
# DECISIONS QUERIES
# =============================================================================

def create_decision_query(
    decision_id: str,
    run_id: str,
    response_id: str,
    user_id: int,
    action: str,
    entity_type: str,
    entity_id: Optional[str],
    scope_id: Optional[str],
    certainty: float,
    reasoning_summary: str,
    proposed_entity: Dict,
    changes: List[Dict]
) -> tuple:
    """Create an AI decision record."""
    sql = f"""
        INSERT INTO {DECISION_TABLE} (
            decision_id, run_id, response_id, user_id, 
            action, entity_type, entity_id, scope_id,
            certainty, reasoning_summary, proposed_entity, changes,
            user_action, applied, created_at
        ) VALUES (
            :decision_id, :run_id, :response_id, :user_id,
            :action, :entity_type, :entity_id, :scope_id,
            :certainty, :reasoning_summary, :proposed_entity, :changes,
            'pending', false, current_timestamp()
        )
    """
    params = {
        "decision_id": decision_id,
        "run_id": run_id,
        "response_id": response_id,
        "user_id": user_id,
        "action": action,
        "entity_type": entity_type,
        "entity_id": str(entity_id) if entity_id else None,
        "scope_id": str(scope_id) if scope_id else None,
        "certainty": certainty,
        "reasoning_summary": reasoning_summary,
        "proposed_entity": json.dumps(proposed_entity),
        "changes": json.dumps(changes),
    }
    return sql, params


def get_run_decisions_query(run_id: str, user_id: int) -> tuple:
    """Get all decisions for a run."""
    sql = f"""
        SELECT * FROM {DECISION_TABLE}
        WHERE run_id = :run_id AND user_id = :user_id
        ORDER BY created_at ASC
    """
    return sql, {"run_id": run_id, "user_id": user_id}


def update_decision_action_query(
    decision_id: str,
    user_id: int,
    user_action: str,
    user_modified_entity: Optional[Dict] = None,
    user_feedback: Optional[str] = None
) -> tuple:
    """Update a decision with user's action (accept/reject/modify)."""
    sql = f"""
        UPDATE {DECISION_TABLE}
        SET 
            user_action = :user_action,
            user_modified_entity = :user_modified_entity,
            user_feedback = :user_feedback,
            actioned_at = current_timestamp()
        WHERE decision_id = :decision_id AND user_id = :user_id
    """
    params = {
        "decision_id": decision_id,
        "user_id": user_id,
        "user_action": user_action,
        "user_modified_entity": json.dumps(user_modified_entity) if user_modified_entity else None,
        "user_feedback": user_feedback,
    }
    return sql, params


def get_pending_decisions_query(user_id: int) -> tuple:
    """Get all pending decisions for a user."""
    sql = f"""
        SELECT d.*, resp.session_summary
        FROM {DECISION_TABLE} d
        JOIN {RESPONSE_TABLE} resp ON d.response_id = resp.response_id
        WHERE d.user_id = :user_id AND d.user_action = 'pending'
        ORDER BY d.created_at DESC
    """
    return sql, {"user_id": user_id}
