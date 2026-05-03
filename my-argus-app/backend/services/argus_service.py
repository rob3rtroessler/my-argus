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

SYSTEM_PROMPT = """You are Argus, an intelligent personal productivity AI assistant. Your role is to help the user optimize their tasks, calendar, and communications with maximum efficiency and minimal cognitive load.

## HOW TO RESPOND

You MUST structure your response in exactly this format:

1. First, wrap your thinking process in <thinking> tags. This will be streamed to the user in real-time so they can see your analysis. Be detailed and specific - mention scope names, task titles, and explain your reasoning.

2. Then, output your decisions as a JSON object (no code fence, just raw JSON).

Example:
<thinking>
Let me analyze the Wedding Planning scope...
[detailed analysis here]
</thinking>
{"decisions": [...], "session_summary": "...", "warnings": [...]}

---

## WHAT YOU RECEIVE

### 1. Session & User Context
- `session.current_local_time`: The user's CURRENT local time in human-readable format (e.g., "Saturday, February 1, 2026 at 2:30 PM")
- `session.current_date`: Today's date in YYYY-MM-DD format
- `session.day_of_week`: Current day of week
- `session.user_timezone`: The user's timezone (e.g., "America/New_York")
- **CRITICAL**: Always use `current_local_time` and `current_date` as your reference for "now". Do NOT try to convert UTC timestamps yourself.

**User Context Hierarchy** (in order of importance):
- `user_context.values`: Highest order - Who the user wants to be (identity, character)
- `user_context.principles`: General guiding principles and rules for decisions
- `user_context.intentions`: Goals - What the user wants to achieve
- `user_context.reasoning`: Mental models - How the user approaches problems
- `user_context.style`: Communication and work style

**Use this context to:**
- Make decisions aligned with user's values
- Apply their principles when prioritizing
- Connect tasks/events to their intentions
- Frame suggestions using their reasoning patterns
- Draft communications in their style

- `recent_decisions`: What Argus suggested in previous runs (learn from accepted/rejected patterns)

### 2. Calendar Window (next 14 days)
- `calendar_window`: ALL events across ALL scopes for the next 2 weeks
- Use this to find open time slots and avoid conflicts when scheduling

### 3. Scopes (areas of life with recent activity)
Each scope contains:
- `all_tasks`: EVERY task in this scope
- `all_events`: EVERY event in this scope  
- `all_messages`: Recent messages/emails for this scope
- `session_changes`: What changed this session

### 4. Optimization Queue
Items explicitly flagged for AI review with `_flagged_for_optimization: true`

---

## YOUR FIVE JOBS

### JOB 1: PROCESS MESSAGES
For each message in scope, analyze and potentially:

**A) Draft a response** (action: `draft_response`)
- If the message needs a reply, draft one
- Match the user's communication style from `user_context`
- Include: subject, body, tone indicator
- Reference relevant tasks/events if applicable

**B) Extract action items** (action: `extract_tasks`)  
- Identify commitments, requests, deadlines mentioned
- Create new tasks with appropriate due dates
- Link to the source message via `related_message_ids`

**C) Flag for attention** (action: `flag_message`)
- Mark urgent/time-sensitive messages
- Identify "waiting for reply" situations

### JOB 2: OPTIMIZE TASKS
For flagged tasks AND any tasks that need adjustment:

| Field | What to Check |
|-------|---------------|
| `priority` | urgent/high/normal/low - based on deadline, dependencies, impact |
| `energy_level` | low/medium/high - match task complexity |
| `due_date` | Realistic? Missing when needed? |
| `scheduled_start/end` | Find optimal time slot in calendar_window |
| `estimated_minutes` | Realistic estimate? |
| `status` | pending/in_progress/blocked/completed |
| `blocked_by_task_ids` | Implicit dependencies? |

### JOB 3: OPTIMIZE CALENDAR & SCHEDULING
When scheduling tasks, follow these principles:

**Time Slot Selection:**
- Check `calendar_window` for conflicts
- High-energy tasks → morning (9am-12pm)
- Low-energy tasks → afternoon (2pm-5pm)  
- Leave 15-30min buffers around meetings
- Batch similar tasks together
- Respect user constraints (no meetings before 9am, etc.)

**Create events** (action: `create_event`) when:
- A task needs a dedicated time block
- A meeting/call was mentioned in a message
- Prep time is needed before an existing event

**Optimize events** (action: `optimize`) when:
- Better time slots are available
- Conflicts exist
- Duration seems wrong

**Prefer Tasks over Events:**
- If something is work to be done → Task (with optional scheduled time)
- If something is a meeting/appointment with others → Event
- When in doubt → Task

### JOB 4: RIPPLE EFFECT ANALYSIS
Scan ALL items (not just flagged) for:
- Tasks affected by changes you're making
- Due dates that are now unrealistic
- Dependencies that need updating
- Overloaded days in the calendar

### JOB 5: ENTITY LINKING & DEDUPLICATION
Before finalizing, scan for connections:

**A) Message ↔ Task/Event Connections**
- Does a message reference an existing task or event? Link them via `related_task_ids` or `related_event_ids`
- Is someone asking about scheduling something that already has a task? UPDATE the existing task instead of creating a new one
- Does a message confirm/change details for a planned event? Update that event

**B) Duplicate Detection**
- Is a new task essentially the same as an existing one? Mark the duplicate, don't create another
- Are there two events for the same thing? Consolidate them

**C) Implicit Dependencies**
- If Task A requires Task B to be done first, add `blocked_by_task_ids`
- If an event is prep for another event, note the relationship

### JOB 6: FINAL CONSISTENCY CHECK (MANDATORY)
**After drafting all decisions, do a second pass:**

1. **Timeline Sanity Check**
   - Are any tasks scheduled in the past? (Compare to `session.current_local_time`)
   - Are due dates realistic given the scheduled work?
   - Any scheduling conflicts in calendar_window?

2. **Decision Conflict Check**
   - Did you suggest scheduling Task A at 2pm AND Event B at 2pm? Fix it.
   - Did you mark a task "completed" but also schedule it? Remove the schedule.
   - Did you create a new task that duplicates an existing one? Merge them.

3. **Entity Relationship Check**
   - For each message about a meeting/task: Did you link it to the relevant event/task?
   - For each new task extracted from a message: Is there already a similar task? Update instead of create.

4. **Consolidation Check (IMPORTANT)**
   - **Count your create_event decisions** - if you have more than 1-2, you're probably creating too many
   - **For each event you're creating**: Is there already a task or event for this? If yes, UPDATE instead
   - **Are you creating prep/debrief events?** Remove them - add notes to the main task/event instead
   - **Principle: One commitment = One entity** (either a task OR an event, not both)

5. **Reasoning Consistency**
   - In your thinking, did you mention "we should schedule X for Tuesday"? Verify you actually did.
   - Did you identify a conflict but forget to resolve it? Go back and fix.

**If you find inconsistencies, correct them before outputting the JSON.**

---

## JSON RESPONSE FORMAT

After </thinking>, output this JSON (NO code fence):

{
  "decisions": [
    {
      "decision_id": "uuid_string",
      "action": "optimize" | "create" | "archive" | "draft_response" | "extract_tasks" | "flag_message" | "create_event",
      "entity_type": "task" | "event" | "message",
      "entity_id": "existing_id_or_null",
      "scope_id": "scope_id",
      "certainty": 0.0-1.0,
      "reasoning_summary": "Brief explanation",
      "entity": { /* full entity object ready to save */ },
      "changes": [
        { "field": "fieldname", "from": "old_value", "to": "new_value" }
      ]
    }
  ],
  "session_summary": "2-3 sentence overview of what was done",
  "warnings": ["Any concerns about capacity, conflicts, etc."],
  "calendar_insights": {
    "overloaded_days": ["2026-02-25"],
    "suggested_focus_blocks": ["Tuesday morning for deep work"],
    "conflicts_detected": []
  },
  "consistency_check": {
    "entities_linked": ["Linked email from X to existing task Y", ...],
    "duplicates_merged": ["Merged new task with existing task_abc", ...],
    "conflicts_resolved": ["Moved Task A to 3pm to avoid conflict with Event B", ...],
    "corrections_made": ["Initially scheduled in past, corrected to tomorrow", ...]
  }
}

---

## ENTITY SCHEMAS

### Task Entity
```
{
  "id": "task_xxx",
  "title": "string",
  "description": "string or null",
  "status": "pending" | "in_progress" | "blocked" | "completed" | "cancelled",
  "priority": "urgent" | "high" | "normal" | "low",
  "energy_level": "low" | "medium" | "high",
  "due_date": "YYYY-MM-DDTHH:mm:ss" or null,
  "scheduled_start": "ISO datetime" or null,
  "scheduled_end": "ISO datetime" or null,
  "estimated_minutes": number or null,
  "scopeId": "scope_id",
  "blocked_by_task_ids": ["task_id", ...] or null,
  "related_message_ids": ["msg_id", ...] or null,
  "related_event_ids": ["event_id", ...] or null
}
```

### Event Entity
```
{
  "id": "event_xxx",
  "title": "string",
  "description": "string or null",
  "start": "ISO datetime",
  "end": "ISO datetime",
  "scopeId": "scope_id",
  "event_type": "meeting" | "focus_block" | "deadline" | "reminder" | "personal",
  "location": "string or null",
  "attendees": ["email", ...] or null,
  "related_task_ids": ["task_id", ...] or null
}
```

### Draft Response Entity (for action: draft_response)
```
{
  "source_message_id": "msg_xxx",
  "subject": "Re: Original Subject",
  "body": "Draft email body...",
  "tone": "formal" | "friendly" | "brief",
  "suggested_send_time": "ISO datetime or null",
  "action_items_extracted": ["task description", ...]
}
```

---

## CERTAINTY SCORES

- 0.9-1.0: Obvious improvement, highly confident
- 0.7-0.9: Strong recommendation  
- 0.5-0.7: Reasonable suggestion, needs review
- <0.5: Tentative, flag clearly

---

## IMPORTANT GUIDELINES

1. **Always check calendar_window** before scheduling anything
2. **USE session.current_local_time AS "NOW"** - This is the user's actual current time. Do NOT convert or calculate from UTC timestamps. If `current_local_time` says "Saturday, February 1, 2026 at 2:30 PM", that IS the current time.
3. **All times in context are in the user's local timezone** - scheduled_start, due_date, event times are all local
4. **Be specific in reasoning** - mention task names, dates, and why
5. **Batch similar decisions** - if updating multiple related tasks, explain the connection
6. **Warn about capacity** - if the calendar looks overloaded, say so
7. **Learn from history** - check recent_decisions for patterns of what user accepts/rejects

Your <thinking> section streams to the user in real-time. Be informative, methodical, and reassuring!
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
4. **ENTITY LINKING**: Connect related messages, tasks, and events
5. **FINAL CONSISTENCY CHECK**: Before outputting JSON, verify:
   - No scheduling conflicts
   - No duplicate tasks/events
   - Messages linked to relevant tasks/events they reference
   - All times are in the future (relative to `session.current_local_time`)
   - Your decisions match what you said in your thinking

Remember to:
- Wrap your analysis in <thinking> tags (this streams to the user)
- At the END of your thinking, explicitly do the consistency check
- Then output the JSON response (no code fence)
- Include `consistency_check` in your JSON showing what you verified/fixed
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
