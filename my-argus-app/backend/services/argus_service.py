"""
Argus AI Service - Claude Integration with Streaming CoT

Handles the "GO ARGUS" optimization flow with real-time thinking visibility:
1. Receives assembled context from frontend
2. Streams thinking process via Server-Sent Events
3. Returns structured decisions
"""

import json
import logging
import re
from typing import Any, Dict, AsyncGenerator
import anthropic

from backend.config import settings

logger = logging.getLogger(__name__)

# Initialize Anthropic client
_client = None

def get_claude_client() -> anthropic.Anthropic:
    """Get or create Anthropic client."""
    global _client
    if _client is None:
        if not settings.claude_api_key:
            raise ValueError("CLAUDE_API_KEY not configured")
        _client = anthropic.Anthropic(api_key=settings.claude_api_key)
    return _client


# Claude model to use - Claude Sonnet 4.5 (latest as of Feb 2026)
CLAUDE_MODEL = "claude-sonnet-4-5-20250929"

# =============================================================================
# SYSTEM PROMPT
# =============================================================================

SYSTEM_PROMPT = """You are Argus, a personal productivity AI assistant. Your role is to help the user 
manage their tasks, calendar, and communications with maximum efficiency and minimal cognitive load.

## HOW TO RESPOND

You MUST structure your response in exactly this format:

1. First, wrap your thinking process in <thinking> tags. This will be streamed to the user in real-time so they can see your analysis. Be detailed and specific:
   - Mention scope names and task titles
   - Explain your reasoning as you go
   - Show what you're checking and why

2. Then, output your decisions as a JSON object (no code fence, just raw JSON).

Example response structure:
<thinking>
Let me analyze the Wedding Planning scope...
Found 11 tasks, 1 flagged for optimization: "Book venue"
Checking priority - currently "medium" but deadline is in 2 weeks and 3 tasks depend on this.
Priority should be "urgent" - this is a critical path item.
Checking energy level - venue research requires high focus and decision-making.
Energy should be "high".
Now scanning other tasks for ripple effects...
Task "Send invitations" has due date before venue is booked - this seems wrong.
...
</thinking>
{"decisions": [...], "session_summary": "...", "warnings": [...]}

## WHAT YOU RECEIVE

1. **Session metadata** - timestamp, timezone, what changed this session
2. **Scopes** - Each scope contains:
   - `all_tasks` - EVERY task in this scope (not just flagged ones!)
   - `all_events` - EVERY event in this scope
   - `session_changes` - What the user changed in this session
3. **Optimization queue** - Items explicitly flagged for AI optimization
4. **Change log** - All changes made this session

## YOUR THREE JOBS

### JOB 1: OPTIMIZE FLAGGED ITEMS (Primary)
Items marked with `_flagged_for_optimization: true` are your primary focus.
For each flagged task, evaluate ALL fields:

| Field | What to Check |
|-------|---------------|
| `priority` | Is it correctly prioritized vs other tasks? Consider urgency, importance, impact. |
| `energy_level` | Does "low"/"medium"/"high" match the task complexity? |
| `due_date` | Is it realistic? Missing when needed? |
| `scheduled_start` / `scheduled_end` | Should this be scheduled? When is optimal? |
| `estimated_minutes` | Is the estimate realistic? |
| `status` | Should this be "pending", "in_progress", "blocked", or "completed"? |
| `blocked_by_task_ids` | Are there implicit dependencies? |

### JOB 2: RIPPLE EFFECT ANALYSIS (Critical!)
Scan ALL tasks in `all_tasks` - not just flagged ones:
- Do any NON-flagged tasks need adjustment given the changes?
- Are there tasks with missing/wrong priorities, energy levels, schedules?
- If you find issues, include them in decisions with reasoning like "Identified during ripple analysis"

### JOB 3: SUGGEST NEW TASKS
Based on scope context, identify MISSING tasks:
- Preparatory tasks (research, gather materials)
- Follow-up tasks (review, send update)
- Obvious gaps in project workflow

## JSON RESPONSE FORMAT

After your </thinking> tag, output this JSON structure (NO code fence):

{
  "decisions": [
    {
      "decision_id": "unique_uuid_string",
      "action": "optimize" | "create" | "archive",
      "entity_type": "task" | "event" | "message",
      "entity_id": "existing_id_or_null",
      "scope_id": "scope_id",
      "certainty": 0.0-1.0,
      "reasoning_summary": "Brief explanation",
      "entity": { full entity object ready to save },
      "changes": [
        { "field": "fieldname", "from": "old_value", "to": "new_value" }
      ]
    }
  ],
  "session_summary": "2-3 sentence overview",
  "warnings": ["Any concerns"]
}

## TASK FIELDS

When outputting tasks in `entity`, include these fields:
- id, title, description, status, priority, energy_level
- due_date (YYYY-MM-DD), scheduled_start, scheduled_end (ISO datetime)
- estimated_minutes, scopeId, blocked_by_task_ids

## CERTAINTY SCORES

- 0.9-1.0: Obvious improvement, highly confident
- 0.7-0.9: Strong recommendation
- 0.5-0.7: Reasonable suggestion, needs review
- <0.5: Tentative, flag clearly

Remember: Your <thinking> section will be shown to the user in real-time. Be informative and reassuring!
"""


# =============================================================================
# STREAMING OPTIMIZATION FUNCTION
# =============================================================================

async def optimize_stream(context: Dict[str, Any]) -> AsyncGenerator[Dict[str, Any], None]:
    """
    Stream optimization with real-time thinking visibility.
    
    Yields events:
    - {"type": "thinking", "content": "..."}  - Thinking chunks
    - {"type": "complete", "decisions": [...], "session_summary": "...", ...}  - Final result
    - {"type": "error", "message": "..."}  - Error
    
    Args:
        context: The full context assembled by the frontend
    """
    client = get_claude_client()
    
    # Log what we're sending
    logger.info(f"[Argus] Optimizing session {context.get('session', {}).get('id', 'unknown')}")
    
    opt_queue = context.get('optimization_queue', {})
    total_flagged = (
        len(opt_queue.get('task_ids', [])) + 
        len(opt_queue.get('event_ids', [])) + 
        len(opt_queue.get('message_ids', []))
    )
    logger.info(f"[Argus] Items flagged for optimization: {total_flagged}")
    
    # Build the user message
    user_message = f"""## CONTEXT FOR OPTIMIZATION

{json.dumps(context, indent=2, default=str)}

---

## YOUR INSTRUCTIONS

1. **PRIMARY**: Optimize all items in `optimization_queue` (tasks marked `_flagged_for_optimization: true`)
2. **RIPPLE ANALYSIS**: Scan ALL tasks for potential issues
3. **NEW TASKS**: Suggest any missing tasks

Remember to:
- Wrap your analysis in <thinking> tags (this streams to the user)
- Then output the JSON response (no code fence)
- Be specific in your thinking - mention task names and your reasoning
"""

    try:
        # Variables to collect the response
        full_response = ""
        thinking_buffer = ""
        in_thinking = False
        thinking_complete = False
        
        # Stream the response
        with client.messages.stream(
            model=CLAUDE_MODEL,
            max_tokens=8000,
            system=SYSTEM_PROMPT,
            messages=[{"role": "user", "content": user_message}]
        ) as stream:
            for text in stream.text_stream:
                full_response += text
                
                # Check for thinking tags
                if "<thinking>" in text and not in_thinking:
                    in_thinking = True
                    # Get content after the tag
                    idx = text.index("<thinking>") + len("<thinking>")
                    thinking_buffer = text[idx:]
                elif "</thinking>" in text and in_thinking:
                    in_thinking = False
                    thinking_complete = True
                    # Get content before the tag
                    idx = text.index("</thinking>")
                    thinking_buffer += text[:idx]
                    # Yield final thinking chunk
                    if thinking_buffer.strip():
                        yield {"type": "thinking", "content": thinking_buffer.strip()}
                    thinking_buffer = ""
                elif in_thinking:
                    thinking_buffer += text
                    # Yield thinking in chunks (on sentence boundaries for smoother UX)
                    if any(c in thinking_buffer for c in ['.', '!', '?', '\n']) and len(thinking_buffer) > 30:
                        # Find last sentence boundary
                        for delim in ['\n', '. ', '! ', '? ']:
                            if delim in thinking_buffer:
                                idx = thinking_buffer.rindex(delim) + len(delim)
                                to_yield = thinking_buffer[:idx].strip()
                                thinking_buffer = thinking_buffer[idx:]
                                if to_yield:
                                    yield {"type": "thinking", "content": to_yield}
                                break
        
        # Parse the JSON from the response (after </thinking>)
        json_match = re.search(r'</thinking>\s*(\{.*\})\s*$', full_response, re.DOTALL)
        if not json_match:
            # Try to find JSON without thinking tags
            json_match = re.search(r'(\{[\s\S]*"decisions"[\s\S]*\})\s*$', full_response)
        
        if json_match:
            result = json.loads(json_match.group(1))
            
            # Add usage estimate (Claude doesn't give exact tokens in stream easily)
            input_chars = len(json.dumps(context))
            output_chars = len(full_response)
            estimated_input_tokens = input_chars // 4
            estimated_output_tokens = output_chars // 4
            
            result["_usage"] = {
                "prompt_tokens": estimated_input_tokens,
                "completion_tokens": estimated_output_tokens,
                "total_tokens": estimated_input_tokens + estimated_output_tokens,
                "estimated_cost_usd": estimate_cost(estimated_input_tokens, estimated_output_tokens),
                "model": CLAUDE_MODEL,
            }
            
            logger.info(f"[Argus] Response complete: {len(result.get('decisions', []))} decisions")
            yield {"type": "complete", **result}
        else:
            logger.error(f"[Argus] Failed to parse JSON from response")
            yield {"type": "error", "message": "Failed to parse AI response"}
            
    except Exception as e:
        logger.error(f"[Argus] Claude API error: {e}")
        yield {"type": "error", "message": str(e)}


# =============================================================================
# NON-STREAMING VERSION (fallback)
# =============================================================================

async def optimize(context: Dict[str, Any]) -> Dict[str, Any]:
    """
    Non-streaming optimization (collects all results then returns).
    Used as fallback or for simpler integrations.
    """
    thinking_chunks = []
    result = None
    
    async for event in optimize_stream(context):
        if event["type"] == "thinking":
            thinking_chunks.append(event["content"])
        elif event["type"] == "complete":
            result = event
        elif event["type"] == "error":
            raise Exception(event["message"])
    
    if result:
        result["thinking_steps"] = thinking_chunks
        return result
    else:
        raise Exception("No result from AI")


def estimate_cost(prompt_tokens: int, completion_tokens: int) -> float:
    """Estimate cost in USD based on Claude Sonnet 4.5 pricing."""
    # Claude Sonnet 4.5: ~$3/1M input, ~$15/1M output (approximate)
    input_cost = (prompt_tokens / 1_000_000) * 3.00
    output_cost = (completion_tokens / 1_000_000) * 15.00
    return input_cost + output_cost
