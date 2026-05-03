# my-argus-app/backend/queries/argus.py
"""SQL queries for Argus AI runs, responses, and decisions - PostgreSQL version."""

import json
from typing import Any, Dict, List, Optional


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
    sql = """
        INSERT INTO runs (
            run_id, user_id, status, started_at, created_at,
            input_context,
            task_count, event_count, message_count, optimization_count
        ) VALUES (
            %(run_id)s, %(user_id)s, 'processing', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP,
            %(input_context)s,
            %(task_count)s, %(event_count)s, %(message_count)s, %(optimization_count)s
        )
        RETURNING *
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
    """Update run after AI call completes (response content goes to responses table)."""
    sql = """
        UPDATE runs
        SET 
            status = 'completed',
            completed_at = CURRENT_TIMESTAMP,
            ai_model = %(ai_model)s,
            prompt_tokens = %(prompt_tokens)s,
            completion_tokens = %(completion_tokens)s,
            total_tokens = %(total_tokens)s,
            estimated_cost_usd = %(estimated_cost_usd)s,
            ai_response_time_ms = %(ai_response_time_ms)s,
            updated_at = CURRENT_TIMESTAMP
        WHERE run_id = %(run_id)s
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
    sql = """
        UPDATE runs
        SET 
            status = 'failed',
            completed_at = CURRENT_TIMESTAMP,
            error_message = %(error_message)s,
            updated_at = CURRENT_TIMESTAMP
        WHERE run_id = %(run_id)s
    """
    return sql, {"run_id": run_id, "error_message": error_message}


def get_run_query(run_id: str, user_id: int) -> tuple:
    """Get a single run by ID with response data."""
    sql = """
        SELECT 
            r.*,
            resp.session_summary,
            resp.decision_count,
            resp.warnings
        FROM runs r
        LEFT JOIN responses resp ON r.run_id = resp.run_id
        WHERE r.run_id = %(run_id)s AND r.user_id = %(user_id)s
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
        FROM runs r
        LEFT JOIN responses resp ON r.run_id = resp.run_id
        WHERE r.user_id = %(user_id)s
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
    sql = """
        INSERT INTO responses (
            response_id, run_id, user_id,
            raw_response, session_summary, warnings, decision_count,
            received_at, created_at
        ) VALUES (
            %(response_id)s, %(run_id)s, %(user_id)s,
            %(raw_response)s, %(session_summary)s, %(warnings)s, %(decision_count)s,
            CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
        )
        RETURNING *
    """
    params = {
        "response_id": response_id,
        "run_id": run_id,
        "user_id": user_id,
        "raw_response": raw_response,
        "session_summary": session_summary,
        "warnings": warnings,  # PostgreSQL can handle native arrays
        "decision_count": decision_count,
    }
    return sql, params


def get_response_query(run_id: str, user_id: int) -> tuple:
    """Get response for a run."""
    sql = """
        SELECT * FROM responses
        WHERE run_id = %(run_id)s AND user_id = %(user_id)s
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
    sql = """
        INSERT INTO decisions (
            decision_id, run_id, response_id, user_id, 
            action, entity_type, entity_id, scope_id,
            certainty, reasoning_summary, proposed_entity, changes,
            user_action, applied, created_at
        ) VALUES (
            %(decision_id)s, %(run_id)s, %(response_id)s, %(user_id)s,
            %(action)s, %(entity_type)s, %(entity_id)s, %(scope_id)s,
            %(certainty)s, %(reasoning_summary)s, %(proposed_entity)s, %(changes)s,
            'pending', false, CURRENT_TIMESTAMP
        )
        RETURNING *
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
    sql = """
        SELECT * FROM decisions
        WHERE run_id = %(run_id)s AND user_id = %(user_id)s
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
    sql = """
        UPDATE decisions
        SET 
            user_action = %(user_action)s,
            user_modified_entity = %(user_modified_entity)s,
            user_feedback = %(user_feedback)s,
            actioned_at = CURRENT_TIMESTAMP
        WHERE decision_id = %(decision_id)s AND user_id = %(user_id)s
        RETURNING *
    """
    params = {
        "decision_id": decision_id,
        "user_id": user_id,
        "user_action": user_action,
        "user_modified_entity": json.dumps(user_modified_entity) if user_modified_entity else None,
        "user_feedback": user_feedback,
    }
    return sql, params


def mark_decision_applied_query(decision_id: str, entity_id: str = None) -> tuple:
    """Mark a decision as applied."""
    sql = """
        UPDATE decisions
        SET 
            applied = true,
            applied_at = CURRENT_TIMESTAMP,
            entity_id = COALESCE(%(entity_id)s, entity_id)
        WHERE decision_id = %(decision_id)s
        RETURNING *
    """
    return sql, {"decision_id": decision_id, "entity_id": entity_id}


def get_pending_decisions_query(user_id: int) -> tuple:
    """Get all pending decisions for a user."""
    sql = """
        SELECT d.*, resp.session_summary
        FROM decisions d
        JOIN responses resp ON d.response_id = resp.response_id
        WHERE d.user_id = %(user_id)s AND d.user_action = 'pending'
        ORDER BY d.created_at DESC
    """
    return sql, {"user_id": user_id}


def get_all_decisions_query(user_id: int, limit: int = 100) -> tuple:
    """Get all decisions for a user (pending, accepted, rejected)."""
    sql = """
        SELECT d.*, resp.session_summary
        FROM decisions d
        JOIN responses resp ON d.response_id = resp.response_id
        WHERE d.user_id = %(user_id)s
        ORDER BY d.created_at DESC
        LIMIT %(limit)s
    """
    return sql, {"user_id": user_id, "limit": limit}


def get_decision_by_id_query(decision_id: str, user_id: int) -> tuple:
    """Get a single decision by ID."""
    sql = """
        SELECT d.*, resp.session_summary
        FROM decisions d
        JOIN responses resp ON d.response_id = resp.response_id
        WHERE d.decision_id = %(decision_id)s AND d.user_id = %(user_id)s
    """
    return sql, {"decision_id": decision_id, "user_id": user_id}
