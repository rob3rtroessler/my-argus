# my-argus-app/backend/routes/decisions.py
"""
Decisions routes: AI-powered decision reasoning.
"""
import random
from datetime import datetime
from fastapi import APIRouter
from pydantic import BaseModel
from typing import Optional, List

router = APIRouter(prefix="/api/decisions", tags=["decisions"])


class DecisionReasoningRequest(BaseModel):
    decisionId: str
    type: str
    sourceType: str
    sourceId: str
    scopeId: Optional[str] = None


class Factor(BaseModel):
    label: str
    value: str
    weight: str  # 'high', 'medium', 'low'


class ReasoningResponse(BaseModel):
    summary: str
    factors: List[Factor]
    context: List[str]
    recommendation: str
    confidence: float


@router.post("/reasoning", response_model=ReasoningResponse)
async def get_decision_reasoning(request: DecisionReasoningRequest):
    """
    Generate AI reasoning for a decision.
    
    In a production system, this would:
    1. Fetch the source item (task, message, event, note)
    2. Gather related context (scope info, related items, history)
    3. Call an LLM to generate contextual reasoning
    4. Return structured reasoning with confidence scores
    
    For now, returns mock reasoning based on decision type.
    """
    
    reasoning_templates = {
        'reschedule': {
            'summary': 'This task has exceeded its original deadline and requires attention to maintain project momentum.',
            'factors': [
                Factor(label='Days Overdue', value=f'{random.randint(1, 7)} days', weight='high'),
                Factor(label='Task Priority', value=random.choice(['High', 'Medium', 'Low']), weight='medium'),
                Factor(label='Scope Activity', value='Active', weight='low'),
                Factor(label='Dependencies', value='None blocking', weight='low'),
            ],
            'context': [
                'The task was originally scheduled but completion was not logged.',
                'Your calendar shows availability tomorrow morning between 9-11 AM.',
                'Rescheduling will update all linked items and notifications.',
                'Similar tasks in this scope have an average completion time of 45 minutes.',
            ],
            'recommendation': 'Rescheduling to tomorrow will keep this task visible and prevent further delay. Consider breaking it into smaller subtasks if it keeps getting postponed, or evaluate if the task is still relevant.',
            'confidence': 0.85,
        },
        'schedule': {
            'summary': 'This task is due today and would benefit from dedicated time blocking to ensure completion.',
            'factors': [
                Factor(label='Due Date', value='Today', weight='high'),
                Factor(label='Estimated Duration', value=f'{random.randint(15, 90)} min', weight='medium'),
                Factor(label='Calendar Availability', value='Open slots found', weight='medium'),
                Factor(label='Focus Time Needed', value='Yes', weight='low'),
            ],
            'context': [
                'You have open time slots this afternoon between 2-4 PM.',
                'This task requires focused attention without interruptions.',
                'Blocking dedicated time increases completion likelihood by 3x.',
                'Your energy levels are typically higher in the morning for this type of work.',
            ],
            'recommendation': 'Time blocking converts intentions into commitments. Scheduling this task will help ensure it gets done today and prevents the cognitive load of keeping it in working memory.',
            'confidence': 0.92,
        },
        'reply': {
            'summary': 'This message appears to require a response based on sender relationship and content analysis.',
            'factors': [
                Factor(label='Sender Relationship', value='Known contact', weight='high'),
                Factor(label='Message Age', value='Recent', weight='medium'),
                Factor(label='Contains Question', value='Likely', weight='high'),
                Factor(label='Urgency Indicators', value=random.choice(['Low', 'Medium', 'High']), weight='medium'),
            ],
            'context': [
                'The message contains question marks indicating a response is expected.',
                'Your typical response time to this sender is within 24 hours.',
                'Related context from your notes could help craft a better response.',
                'A draft response can be generated based on your communication style.',
            ],
            'recommendation': 'Responding within 24 hours maintains good communication practices. If a full response needs more time, consider sending a quick acknowledgment with an expected timeline.',
            'confidence': 0.78,
        },
        'prepare': {
            'summary': 'Upcoming event would benefit from preparation time to maximize effectiveness.',
            'factors': [
                Factor(label='Time Until Event', value='< 6 hours', weight='high'),
                Factor(label='Event Duration', value=f'{random.randint(30, 120)} min', weight='medium'),
                Factor(label='Related Notes', value=f'{random.randint(2, 8)} available', weight='low'),
                Factor(label='Attendees', value=f'{random.randint(2, 6)} people', weight='low'),
            ],
            'context': [
                'Reviewing related notes and agenda items improves meeting effectiveness.',
                'You have context from previous meetings with these participants.',
                'Preparation typically leads to shorter, more productive meetings.',
                'Key discussion points can be pre-identified from your task list.',
            ],
            'recommendation': 'Spending 10-15 minutes reviewing context before meetings leads to more productive discussions and better outcomes. Consider what you want to accomplish and any questions to ask.',
            'confidence': 0.88,
        },
        'extract': {
            'summary': 'Recent note activity suggests potential action items that should be captured as explicit tasks.',
            'factors': [
                Factor(label='Note Recency', value='Last 3 days', weight='high'),
                Factor(label='Content Analysis', value='Action words detected', weight='high'),
                Factor(label='Note Length', value='Substantial', weight='medium'),
                Factor(label='Linked Scopes', value='Yes', weight='low'),
            ],
            'context': [
                'The note contains language patterns suggesting commitments or to-dos.',
                'Converting implicit tasks to explicit ones improves follow-through by 40%.',
                'Extracted tasks can be linked to the source note for reference.',
                'AI can suggest task titles based on the note content.',
            ],
            'recommendation': 'Notes often contain implicit action items that benefit from explicit task creation. This ensures nothing falls through the cracks and maintains a complete picture of your commitments.',
            'confidence': 0.72,
        },
    }
    
    template = reasoning_templates.get(request.type, {
        'summary': 'This decision was surfaced based on your current context and priorities.',
        'factors': [
            Factor(label='Relevance', value='High', weight='high'),
            Factor(label='Timing', value='Appropriate', weight='medium'),
        ],
        'context': [
            'This item needs your attention based on timing and priority.',
            'Taking action now will help maintain progress.',
        ],
        'recommendation': 'Review and decide based on your current priorities and available time.',
        'confidence': 0.7,
    })
    
    # Add slight randomization to confidence to make it feel more dynamic
    confidence = template['confidence'] + (random.random() - 0.5) * 0.1
    confidence = max(0.5, min(0.98, confidence))
    
    return ReasoningResponse(
        summary=template['summary'],
        factors=template['factors'],
        context=template['context'],
        recommendation=template['recommendation'],
        confidence=round(confidence, 2),
    )
