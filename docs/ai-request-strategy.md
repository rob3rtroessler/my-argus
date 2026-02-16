# AI Request Strategy

## Vision

Argus operates on an **on-demand assistant model**:
- No background jobs or scheduled processing
- User triggers a workflow with one click: **"Send Assistant to Work"**
- A guided overlay walks through the process step-by-step
- Every session ends with a fresh set of **Decisions** to act on

The assistant is like a personal briefing that:
1. Catches you up on what's new
2. Processes through items that need attention
3. Presents clear decisions for your input

---

## The "Send to Work" Workflow

### Trigger
Single button click: **"Start Session"** or **"Send Assistant"**

### Step 1: Intake - What's New?

```
┌─────────────────────────────────────────────────────────────┐
│  📥 INTAKE                                          Step 1/5 │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  Since your last session (2 days ago):                      │
│                                                             │
│  📧 Messages     12 new emails, 3 texts                     │
│  📝 Notes         2 notes created                           │
│  ✓  Tasks         4 tasks added, 2 completed                │
│  📅 Calendar      3 new events                              │
│                                                             │
│  ─────────────────────────────────────────────────────────  │
│                                                             │
│  Would you like to review the new items?                    │
│                                                             │
│           [Skip to Processing]    [Review New Items]        │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### Step 2: Classification - Organize the New

```
┌─────────────────────────────────────────────────────────────┐
│  🏷️  CLASSIFICATION                                 Step 2/5 │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  Classifying 12 new emails...                               │
│  ████████████░░░░░░░░░░░░░░░░░░  8/12                       │
│                                                             │
│  ─────────────────────────────────────────────────────────  │
│                                                             │
│  ✓ 8 emails auto-classified                                 │
│  ⚠ 4 emails need your input:                                │
│                                                             │
│  "RE: Venue final payment"                                  │
│  → Wedding (78%) or Finances (71%)?                         │
│  [Wedding] [Finances] [Both] [Neither]                      │
│                                                             │
│  "Team offsite planning"                                    │
│  → Work (85%) - Looks good?                                 │
│  [Confirm] [Change]                                         │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### Step 3: Processing - What Happened?

```
┌─────────────────────────────────────────────────────────────┐
│  🔄 PROCESSING                                      Step 3/5 │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  What decisions were made?                                  │
│                                                             │
│  ✓ You approved 3 decisions last session:                   │
│    • Scheduled "Call florist" for Monday 2pm                │
│    • Drafted reply to Sarah about menu                      │
│    • Rescheduled overdue "Book photographer"                │
│                                                             │
│  Results:                                                   │
│    • Calendar event created ✓                               │
│    • Email draft ready for review ✓                         │
│    • Task moved to Thursday ✓                               │
│                                                             │
│  ─────────────────────────────────────────────────────────  │
│                                                             │
│  2 items need follow-up:                                    │
│    • Sarah replied to your draft - needs response           │
│    • Photographer not yet confirmed                         │
│                                                             │
│                                          [Continue →]       │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### Step 4: Analysis - Build Context

```
┌─────────────────────────────────────────────────────────────┐
│  🧠 ANALYSIS                                        Step 4/5 │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  Building context for each sphere...                        │
│                                                             │
│  💍 Wedding                                                 │
│     5 unanswered emails, 2 overdue tasks                    │
│     "Venue payment due in 3 days"                           │
│                                                             │
│  💼 Work                                                    │
│     3 threads need replies                                  │
│     Quarterly review prep incomplete                        │
│                                                             │
│  🏃 Health                                                  │
│     All clear ✓                                             │
│                                                             │
│  ─────────────────────────────────────────────────────────  │
│                                                             │
│  Ready to generate decisions?                               │
│                                                             │
│           [Adjust Priorities]    [Generate Decisions →]     │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### Step 5: Decisions - Your Action Items

```
┌─────────────────────────────────────────────────────────────┐
│  ⚡ DECISIONS                                        Step 5/5 │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  Here's what needs your attention:                          │
│                                                             │
│  URGENT (3)                                                 │
│  ┌─────────────────────────────────────────────────────┐   │
│  │ 💍 Pay venue deposit?                    [Yes] [No] │   │
│  │    Due in 3 days, $2,500                            │   │
│  └─────────────────────────────────────────────────────┘   │
│  ┌─────────────────────────────────────────────────────┐   │
│  │ 💼 Reply to Sarah about menu?            [Yes] [No] │   │
│  │    Draft ready for review                           │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
│  RECOMMENDED (5)                                            │
│  ...                                                        │
│                                                             │
│  ─────────────────────────────────────────────────────────  │
│  [Save & Exit]                    [Process All Decisions]   │
└─────────────────────────────────────────────────────────────┘
```

### The Loop

After processing decisions, the cycle can repeat:
- Approved actions may generate new items
- New items need classification
- Classification enables new decisions
- **Decisions are always the end state**

```
    ┌──────────────┐
    │   TRIGGER    │ ← "Send to Work" button
    └──────┬───────┘
           ▼
    ┌──────────────┐
    │   INTAKE     │ ← What's new?
    └──────┬───────┘
           ▼
    ┌──────────────┐
    │ CLASSIFY     │ ← Organize new items
    └──────┬───────┘
           ▼
    ┌──────────────┐
    │  PROCESS     │ ← What happened since last time?
    └──────┬───────┘
           ▼
    ┌──────────────┐
    │  ANALYZE     │ ← Build context per scope
    └──────┬───────┘
           ▼
    ┌──────────────┐
    │  DECISIONS   │ ← Present actionable choices
    └──────┬───────┘
           │
           ▼
    [User makes decisions]
           │
           ▼
    [Actions execute] ──────┐
           │                │
           ▼                │ (new items created)
    ┌──────────────┐        │
    │     END      │        │
    └──────────────┘        │
           ▲                │
           └────────────────┘
```

---

## Core Problem

To take any meaningful action, we need **complete context**. But context has dependencies:

```
Raw Data (emails, calendar, notes)
       ↓
Classification (labeling, scope assignment)
       ↓  
Enriched Context (relationships, priorities, timelines)
       ↓
Action-Ready State (can now draft, schedule, decide)
```

**Example**: To draft a reply in the "Wedding" scope, we need:
- The email thread itself (high weight)
- All other emails in Wedding scope (medium weight) 
- BUT those emails need to BE labeled as Wedding first
- Wedding scope principles, styles, intentions (high weight)
- Related tasks, calendar events (lower weight)

If emails aren't classified, we have **incomplete context** and may miss important information or give wrong advice.

---

## The Orchestrator Pattern

### System State Awareness

The orchestrator maintains awareness of:

```typescript
interface SystemState {
  // Classification completeness per module
  classification: {
    messages: {
      total: number;
      labeled: number;
      uncertain: Message[];  // needs human input
      lastRun: Date;
    };
    // similar for tasks, notes, etc.
  };
  
  // Context readiness per scope
  scopes: {
    [scopeId: string]: {
      messagesComplete: boolean;
      tasksComplete: boolean;
      notesComplete: boolean;
      lastContextBuild: Date;
      contextHash: string;  // detect if rebuild needed
    };
  };
  
  // Global readiness
  ready: {
    forEmailDrafting: boolean;
    forCalendarPlanning: boolean;
    forTaskBrainstorming: boolean;
    // etc.
  };
}
```

### Dependency Graph

```
                    ┌─────────────────┐
                    │  Raw Messages   │
                    └────────┬────────┘
                             │
                    ┌────────▼────────┐
                    │  Classification │ ◄── Batch operation
                    │  (Scope Labels) │     (not real-time)
                    └────────┬────────┘
                             │
        ┌────────────────────┼────────────────────┐
        │                    │                    │
┌───────▼───────┐   ┌───────▼───────┐   ┌───────▼───────┐
│ Wedding Scope │   │  Work Scope   │   │ Health Scope  │
│    Context    │   │    Context    │   │    Context    │
└───────┬───────┘   └───────┬───────┘   └───────┬───────┘
        │                    │                    │
        └────────────────────┼────────────────────┘
                             │
                    ┌────────▼────────┐
                    │   Orchestrator  │
                    │   (Full State)  │
                    └────────┬────────┘
                             │
        ┌────────────────────┼────────────────────┐
        │                    │                    │
┌───────▼───────┐   ┌───────▼───────┐   ┌───────▼───────┐
│ Draft Emails  │   │ Plan Calendar │   │ Brainstorm    │
│ (Thread Focus)│   │ (All Scopes)  │   │ (Scope Focus) │
└───────────────┘   └───────────────┘   └───────────────┘
```

---

## Classification Strategy

### The Labeling Problem

New emails arrive constantly. We can't:
- ❌ Call AI for every incoming email (expensive, slow)
- ❌ Ignore unlabeled emails (incomplete context)
- ❌ Require manual labeling (defeats the purpose)

### Proposed Solution: Batch Classification with Confidence

**Phase 1: Batch Classification Run**
```python
# Run periodically OR on-demand before major actions
def classify_unclassified_messages():
    unclassified = get_messages_without_scope()
    
    # Batch classify with confidence scores
    results = ai.classify_batch(
        messages=unclassified,
        available_scopes=get_all_scopes(),
        return_confidence=True
    )
    
    for msg, classification in results:
        if classification.confidence > 0.85:
            # Auto-apply label
            apply_scope(msg, classification.scope)
        else:
            # Queue for human review
            queue_uncertain(msg, classification)
```

**Phase 2: Handle Uncertainty**
```
┌─────────────────────────────────────────────────────┐
│  Uncertain Classifications (3)                      │
├─────────────────────────────────────────────────────┤
│  "Venue deposit reminder"                           │
│  → Wedding (72%) or Finances (65%)                  │
│  [Wedding] [Finances] [Both] [Skip]                 │
├─────────────────────────────────────────────────────┤
│  "Quarterly review notes"                           │
│  → Work (68%) or Personal Development (54%)         │
│  [Work] [Personal Dev] [Both] [Skip]                │
└─────────────────────────────────────────────────────┘
```

**Phase 3: Learning from Corrections**
- Store human corrections
- Use as few-shot examples for future classification
- Improve confidence thresholds per scope

---

## Context Weighting

### Task-Specific Context Profiles

Different actions need different context emphasis:

```typescript
interface ContextProfile {
  name: string;
  weights: {
    // Source weights (what to include)
    currentThread: number;      // The specific item being acted on
    scopeMessages: number;      // Other messages in same scope
    scopeTasks: number;         // Tasks in same scope
    scopeCalendar: number;      // Events in same scope
    scopeNotes: number;         // Notes in same scope
    scopePrinciples: number;    // Principles, styles, intentions
    crossScopeContext: number;  // Other scopes' influence
    globalPrinciples: number;   // Global rules/styles
    
    // Temporal weights (decay function)
    recencyDecay: 'linear' | 'exponential' | 'none';
    recencyHalfLife: number;    // days
  };
}
```

### Example Profiles

**Email Reply Profile**
```typescript
const emailReplyProfile: ContextProfile = {
  name: 'email_reply',
  weights: {
    currentThread: 1.0,         // CRITICAL - the email being replied to
    scopeMessages: 0.6,         // Important - other emails in scope
    scopeTasks: 0.3,            // Relevant - any related tasks
    scopeCalendar: 0.2,         // Useful - upcoming related events
    scopeNotes: 0.4,            // Important - relevant notes/decisions
    scopePrinciples: 0.8,       // HIGH - communication style matters
    crossScopeContext: 0.1,     // Low - stay focused
    globalPrinciples: 0.5,      // Medium - general communication rules
    recencyDecay: 'exponential',
    recencyHalfLife: 7,         // Recent emails matter more
  }
};
```

**Calendar Planning Profile**
```typescript
const calendarPlanningProfile: ContextProfile = {
  name: 'calendar_planning',
  weights: {
    currentThread: 0.0,         // N/A
    scopeMessages: 0.2,         // Low - just for deadline awareness
    scopeTasks: 0.9,            // CRITICAL - what needs to be scheduled
    scopeCalendar: 1.0,         // CRITICAL - existing commitments
    scopeNotes: 0.3,            // Medium - relevant context
    scopePrinciples: 0.7,       // Important - scheduling preferences
    crossScopeContext: 0.8,     // HIGH - need full picture
    globalPrinciples: 0.9,      // HIGH - time management philosophy
    recencyDecay: 'none',       // All deadlines matter equally
    recencyHalfLife: 0,
  }
};
```

**Task Brainstorming Profile**
```typescript
const taskBrainstormProfile: ContextProfile = {
  name: 'task_brainstorm',
  weights: {
    currentThread: 0.0,
    scopeMessages: 0.4,         // Medium - what's being discussed
    scopeTasks: 0.8,            // High - what's already planned
    scopeCalendar: 0.3,         // Medium - upcoming commitments
    scopeNotes: 0.9,            // HIGH - goals, ideas, intentions
    scopePrinciples: 1.0,       // CRITICAL - what matters in this scope
    crossScopeContext: 0.2,     // Low - focus on this scope
    globalPrinciples: 0.6,      // Medium - overall life goals
    recencyDecay: 'linear',
    recencyHalfLife: 30,        // Longer view for planning
  }
};
```

---

## API Design

### Orchestrator Endpoints

```
POST /api/orchestrator/status
  → Returns current system state (classification completeness, etc.)

POST /api/orchestrator/classify
  → Triggers batch classification for specified modules
  → Returns: { classified: number, uncertain: Message[], duration: ms }

POST /api/orchestrator/resolve-uncertain
  → Human provides classification for uncertain items
  → Triggers context rebuild for affected scopes

POST /api/orchestrator/build-context
  → Builds/refreshes context for specified scope(s)
  → Returns: { scope: string, itemCount: number, hash: string }
```

### Action Endpoints (use context profiles)

```
POST /api/actions/draft-reply
  body: { messageId, scopeId }
  → Uses emailReplyProfile to gather weighted context
  → Returns: { draft: string, confidence: number, contextUsed: Summary }

POST /api/actions/plan-calendar
  body: { scopeIds: string[] | 'all', dateRange }
  → Uses calendarPlanningProfile
  → Returns: { suggestions: CalendarBlock[], reasoning: string }

POST /api/actions/brainstorm-tasks
  body: { scopeId }
  → Uses taskBrainstormProfile
  → Returns: { suggestions: Task[], reasoning: string }

POST /api/actions/summarize-inbox
  body: { scopeId? }
  → Custom profile (high message weight, low task weight)
  → Returns: { summary: string, actionItems: string[], patterns: string[] }
```

### Context Assembly Flow

```python
async def execute_action(action_type: str, params: dict):
    # 1. Check system readiness
    state = await get_system_state()
    if not state.ready[action_type]:
        return {
            "error": "incomplete_context",
            "missing": get_missing_dependencies(action_type),
            "suggestion": "Run classification first"
        }
    
    # 2. Get appropriate context profile
    profile = get_context_profile(action_type)
    
    # 3. Assemble weighted context
    context = await assemble_context(
        profile=profile,
        scope_id=params.get('scopeId'),
        focus_item=params.get('focusItem')
    )
    
    # 4. Execute AI action with assembled context
    result = await ai.execute(
        action=action_type,
        context=context,
        params=params
    )
    
    return result
```

---

## Open Questions

### 1. Real-time vs Batch Trade-offs
- How often to run classification? (hourly? daily? on-demand?)
- Should high-priority senders get real-time classification?
- Cost/latency budget for classification runs?

### 2. Uncertainty Handling
- What confidence threshold for auto-classification? (85%? 90%?)
- How to handle items that could belong to multiple scopes?
- When to ask user vs. make a best guess?

### 3. Context Caching
- How long to cache assembled context?
- How to detect when context is stale?
- Should we pre-build context for likely actions?

### 4. Progressive Enhancement
- Can we take "partial confidence" actions?
- E.g., draft email even if 2 messages are unclassified, but flag lower confidence?

### 5. Learning & Adaptation
- How do we learn from user corrections?
- Should profiles adapt per-user or per-scope?
- How to measure if our weights are optimal?

---

## Implementation Phases

### Phase 1: Foundation
- [ ] System state tracking (classification completeness)
- [ ] Basic batch classification endpoint
- [ ] Uncertainty queue UI
- [ ] Manual context profile selection

### Phase 2: Weighted Context
- [ ] Implement context profiles
- [ ] Context assembly with weights
- [ ] Recency decay calculations
- [ ] Context caching layer

### Phase 3: Smart Orchestration
- [ ] Dependency checking before actions
- [ ] Automatic "run classification first" suggestions
- [ ] Progressive enhancement (partial confidence)
- [ ] Pre-emptive context building

### Phase 4: Learning
- [ ] Store classification corrections
- [ ] Few-shot learning for classification
- [ ] Profile weight optimization
- [ ] Per-scope model fine-tuning

---

## Notes & Ideas

*Add thoughts here as we iterate...*

- The orchestrator is like a "readiness checker" - before any action, it verifies dependencies are met
- Think of context profiles like "camera lenses" - same scene, different focus
- Classification is the "foundation" - everything else builds on it
- Uncertainty handling is a UX problem as much as an AI problem

---

## Next Iteration Questions

To get more specific, let's answer these:

### Intake Step
- What exactly counts as "new"? Since last session? Last 24h?
- Do we show counts only, or expandable previews?
- Can user mark things as "seen but not processed"?

### Classification Step
- What's the minimum confidence for auto-classify? (80%? 90%?)
- How do we handle multi-scope items? (show both? primary + secondary?)
- Should we learn from corrections? (few-shot examples)
- Can user skip classification and come back later?

### Processing Step
- How do we track "decisions made" vs "actions completed"?
- What if an action failed? (email didn't send, API error)
- Do we show a timeline of what happened?

### Analysis Step  
- What metrics per scope? (urgency score? completeness?)
- Can user adjust scope priorities before generating decisions?
- Should we surface "patterns" or "insights"? ("You've been neglecting Health")

### Decisions Step
- How to prioritize? Urgency? Scope? Type?
- Can user defer a decision? ("Ask me tomorrow")
- What happens to declined decisions? (dismissed? asked again later?)
- Should decisions have deadlines? ("Decide by Friday or auto-decline")

### The Overlay UX
- Can user jump between steps? Or strictly linear?
- Should there be a "summary" at the end?
- Can they pause mid-session and resume?
- Progress indicator? Time estimate?

---

## Session State Model

```typescript
interface WorkSession {
  id: string;
  startedAt: Date;
  lastSessionAt: Date;
  
  // Step tracking
  currentStep: 'intake' | 'classify' | 'process' | 'analyze' | 'decisions';
  stepsCompleted: string[];
  
  // Intake results
  intake: {
    newMessages: number;
    newNotes: number;
    newTasks: number;
    newEvents: number;
    reviewed: boolean;
  };
  
  // Classification results
  classification: {
    autoClassified: number;
    needsInput: ClassificationRequest[];
    resolved: ClassificationResult[];
    skipped: string[];
  };
  
  // Processing results
  processing: {
    previousDecisions: Decision[];
    actionsCompleted: Action[];
    actionsFailed: Action[];
    needsFollowUp: FollowUp[];
  };
  
  // Analysis results
  analysis: {
    scopeSummaries: ScopeSummary[];
    insights: Insight[];
    priorityAdjustments: PriorityChange[];
  };
  
  // Final decisions
  decisions: {
    generated: Decision[];
    approved: string[];
    declined: string[];
    deferred: string[];
  };
  
  // Session outcome
  completedAt?: Date;
  summary?: SessionSummary;
}
```

---

## Minimal First Implementation

For v0.1, let's simplify:

### Step 1: Intake (read-only)
- Show counts of new items since last session
- No interaction, just awareness
- [Continue]

### Step 2: Classify (interactive)
- Run classification on unclassified messages
- Show uncertain ones for human input
- [Continue when done]

### Step 3: Summary (read-only)
- Show what actions were taken from last session
- List any failures or follow-ups needed
- [Continue]

### Step 4: Decisions (interactive)
- Generate and display decisions
- User approves/declines
- [Finish]

We can add Analysis step and more sophisticated features in v0.2+.

