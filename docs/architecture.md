# Argus: Architecture & Vision

## 1. Vision

**Argus is a personal operating system for life** — an AI brain that watches your inputs (email, calendar, messages), organizes them into shareable life domains called **buckets**, and helps you act through simple **Yes/No decisions**.

Unlike task managers or smart inboxes, Argus:
- Reasons across *all* your inputs simultaneously
- Ties every decision to your **long-term goals** and **weekly priorities**
- Surfaces complexity as binary choices you can handle in seconds
- Treats buckets as **shareable primitives** — enabling shared goals, shared agents, and opt-in attention from others

---

## 2. The Problem

| Problem | Today's Reality |
|---------|-----------------|
| **Information overload** | Emails, events, and obligations pile up with no unified view |
| **Decision fatigue** | Constant micro-decisions drain cognitive resources |
| **Goal drift** | Daily actions disconnect from long-term intentions |
| **Tool fragmentation** | Email, calendar, todos — all siloed, none reasoning together |
| **No shared coordination** | Groups (families, teams, communities) lack lightweight AI-assisted coordination |
| **Broken attention economy** | Platforms sell your attention; you have no control over who reaches you or in what context |

---

## 3. Core Concept: Buckets

Everything in Argus is organized into **buckets** — bounded life domains with their own context, goals, and rules.

**Examples:**
- `work/codametrix` — your job
- `teaching/cs109` — a course you teach
- `fitness/climbing` — a hobby
- `neighborhood/soccer-pickup` — a shared community bucket

**What a bucket contains:**
- Emails, calendar events, tasks
- Goals (personal or shared)
- Notification policies and routing rules
- Members (for shared buckets)

**Bucket visibility:**
| Type | Description |
|------|-------------|
| **Private** | Just you |
| **Shared** | Invited members (family, team, group) |
| **Open to Explore** | You consent to receive relevant suggestions from external agents |

**Why this matters:**
- Buckets are the **unit of sharing** — share a bucket, share its agent
- Buckets are the **unit of attention control** — open a bucket to opt into context-aware outreach
- Buckets enable a **consent-based attention marketplace** where businesses target contexts, not people

---

## 4. Core Principles

**1. Buckets first**
All inputs are classified into buckets. All reasoning happens within bucket context. This mirrors how humans actually think about their lives.

**2. Yes/No decision surface**
The brain is complex; the interface is simple. Every output is a binary choice:
- "Send this draft?" → Yes/No
- "Block 2 hours for deep work?" → Yes/No
- "Accept this event?" → Yes/No

**3. Goals drive decisions**
Every suggestion references your hierarchy: `Long-term goals → Weekly priorities → This decision`. No action happens without context.

**4. Shared buckets, shared agents**
A bucket can have multiple members. The agent serves everyone. Communities get AI coordination for free.

**5. Opt-in attention**
You control which buckets are "open." External agents (businesses, communities) can only reach you through buckets you've explicitly opened. You own your attention.

**6. Brain in the lakehouse**
Databricks stores everything: data, decisions, models, history. Clients are thin. Intelligence lives server-side.

**7. Privacy by design**
Your data lives in your infrastructure. Third-party services are replaceable. You can always export or delete.

---

## 5. System Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     DATABRICKS LAKEHOUSE                        │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐          │
│  │ Data Layer   │  │ Brain        │  │ Models       │          │
│  │ - Emails     │  │ - Classify   │  │ - Bucket     │          │
│  │ - Events     │  │ - Prioritize │  │   routing    │          │
│  │ - Buckets    │  │ - Suggest    │  │ - Response   │          │
│  │ - Goals      │  │ - Plan       │  │   drafting   │          │
│  │ - Decisions  │  │              │  │ - Urgency    │          │
│  └──────────────┘  └──────────────┘  └──────────────┘          │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                      GATEWAY API (FastAPI)                      │
│  - Gmail/Calendar OAuth & ingestion                             │
│  - Suggestion queue (what to say next)                          │
│  - Decision capture (yes/no responses)                          │
│  - Bucket/goal CRUD                                             │
│  - External agent integration (for open buckets)                │
└─────────────────────────────────────────────────────────────────┘
                              │
              ┌───────────────┴───────────────┐
              ▼                               ▼
┌──────────────────────────────┐    ┌──────────────────────────┐
│    MOBILE APP (iOS)          │    │    WEB APP (Control)     │
│  - Voice-first               │    │  - Bucket management     │
│  - Yes/No taps               │    │  - Goal setting          │
│  - TTS suggestions           │    │  - Weekly planning       │
│  - Push notifications        │    │  - Decision history      │
└──────────────────────────────┘    └──────────────────────────┘
```

---

## 6. Key Flows

### Email arrives
1. Ingest → Databricks
2. Classify → Bucket(s)
3. Score → Urgency vs. goals & weekly priorities
4. Decide → Archive / Queue reply / Draft response
5. Notify → Push Yes/No to phone if important

### Weekly planning
1. System proposes priorities based on calendar, backlog, goals
2. User reviews and approves/edits
3. All decisions for the week reference this plan

### Shared bucket notification
1. Event added to shared bucket (e.g., `neighborhood/soccer-pickup`)
2. All members receive notification through their own agent
3. Each user sees it in their context, with their own Yes/No

### External agent suggestion (open bucket)
1. User marks `fitness/climbing` as "open to explore"
2. Climbing gym's agent sends suggestion: "Comp this Saturday"
3. User's agent presents it: "Add to calendar? [Yes/No]"
4. User never gave away their email — just opened a context

---

## 7. Data Model (Simplified)

```
Bucket
├── id, name, category
├── owner_id (NULL for community buckets)
├── members[] (user_id, role: owner|admin|member)
├── visibility: private | shared | open
├── goals[]
├── routing_rules[]
└── notification_policy

User
├── id, email
├── buckets[] (owned + member-of)
├── long_term_goals[]
├── general_priorities[]
└── current_weekly_plan

Suggestion
├── id, user_id, bucket_id
├── source: internal | shared | external
├── content (text for TTS)
├── action_type: approve_draft | add_event | confirm | etc.
├── status: pending | approved | rejected | snoozed
└── timestamp
```

---

## 8. Why This Wins

| For Users | For Communities | For Businesses |
|-----------|-----------------|----------------|
| One brain across all life domains | Lightweight shared coordination | Reach people who *want* to hear from you |
| Decisions tied to goals | Shared agents serve everyone | Target contexts, not demographics |
| Simple Yes/No interface | No group chat noise | Higher intent, better conversion |
| You own your attention | AI handles the logistics | Consent-based, not intrusive |

---

## 9. North Star Metrics

- **Decisions processed per user per week** — are we reducing cognitive load?
- **Goal-alignment score** — do weekly actions match stated goals?
- **Shared buckets created** — is the network growing?
- **Open bucket opt-ins** — are users trusting the attention model?
- **Suggestion acceptance rate** — is the brain getting smarter?

