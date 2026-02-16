# Argus: Architecture & Vision (Original)

## 01 – Vision and System Overview

### 1. Vision

Build a personal operating system for life: a system that:

- Watches your email, calendar, and other inputs in real time.
- Understands your world organized into "buckets" (Work, Tutor role, Teaching, Fitness, etc.).
- Helps you act on those buckets by:
  - Classifying new emails/events.
  - Proposing concrete decisions (yes/no).
  - Suggesting time allocations, responses, and next actions.
- Always reasons in the context of your long-term goals, general priorities, and weekly focus.
- Talks to you via an iPhone app that can speak and receive lightweight confirmations.

This is not "just another task manager" or "email client with smart replies". It's a central brain (Databricks lakehouse + logic) that coordinates everything and a thin client (phone app) that is your ambient, always-with-you interface.

### 2. Core User Picture

Primary user: single, high-context power user (you):

**Multiple roles / identities, e.g.:**
- Work (CodaMetrix / Data / ML)
- Academic (Teaching, Course prep, Students)
- Residential Tutor / House roles
- Fitness / health (workouts, climbing, etc.)
- Personal (social life, finances, home)

**High volume of:**
- Emails (work + private)
- Calendar events and recurring commitments
- Limited attention; lots of context-switching.

**Strong preference for:**
- Explicit reasoning and logs
- Long-term consistency (goals → weekly focus → daily actions)
- Tools that you can control and extend yourself.

### 3. High-Level Concept

#### 3.1 Buckets

The system revolves around domain buckets:

**Examples:**
- work / CodaMetrix
- teaching / CS109
- tutor / Leverett
- fitness / workouts
- house / finance
- personal / relationships

Each bucket can contain:
- Emails
- Calendar events
- Tasks / projects
- Notes / goals

Buckets let the system reason like:

> "This email is about CS109, which sits in your teaching bucket, and your weekly priorities say 'Finish grading & lecture prep' is high. You likely want to respond quickly and maybe allocate a focus block."

#### 3.2 Long-Term Goals, Priorities, Weekly Focus

To make useful decisions, the brain must know:

**Long-term goals** – multi-month themes, e.g.:
- "Stabilize Data Sourcing Initiative"
- "Protect 2 evenings/week for Sherry & personal life"
- "Maintain 3x/week workouts"

**General priorities** – standing rules:
- Work vs teaching vs tutor role vs personal.
- Time-of-day preferences (e.g., evenings are not for work emails unless critical).

**Weekly priorities** – refreshed every week:
- Proposed by the system (based on goals + obligations + backlog).
- Reviewed/approved/edited by you.
- Act as a "goal stack" for the decision engine.

This gives the system a decision frame for each suggestion.

---

## 02 – Problem the System Solves

### Information overload
- Many emails, calendar events, and implicit obligations.
- Hard to see how they map onto what you actually care about.

### Decision fatigue
- Constant micro-decisions: "Do I respond now?", "Do I schedule time?", "Is this important?"
- You want a system that packages decisions into simple "Yes / No" prompts.

### Misalignment with goals
- Day-to-day decisions drift away from long-term intentions.
- No tool that consistently ties incoming stimuli (emails/events) to stated goals.

### Fragmentation
- Email client does its own thing.
- Calendar is separate.
- To-do apps are isolated.
- No single place that sees all of it at once and reasons across.

---

## 03 – Core Principles

**Buckets first**
Everything is understood in terms of buckets and roles. This is how you live your life; the system should match that.

**Yes/No decision surface**
The brain can be complex, but the interface for you should be mostly:
- "Is this email draft good?" → Yes/No
- "Should I add this block to your calendar?" → Yes/No
- "Should I treat this as a new project?" → Yes/No

**Context-rich decisions**
Decisions must be made with:
- Full email thread context.
- Related events.
- Bucket context.
- Goals and priorities.

**Brain in the Lakehouse**
Databricks is the source of truth for:
- Data (emails, events, buckets, goals, decisions).
- History of decisions, approvals, and outcomes.
- Models that classify and recommend actions.

**Thin, opinionated clients**
- Phone app: voice-first, instant, minimal UI.
- Web "life control" app: rich control surface for setting goals, buckets, rules, and reviewing history.

**User approval for key actions**
The assistant proposes; you approve:
- Draft emails (and over time possibly auto-send for low-risk buckets).
- Calendar allocations.
- New buckets or reclassification rules.
- Weekly plans and major priority shifts.

**Privacy + ownership**
- Data lives in your infrastructure (Databricks).
- Third-party services are used carefully and are replaceable (TTS, mobile push, etc.).

---

## 04 – System Overview

### 4.1 Components

#### Databricks Lakehouse (Brain & Memory)

**Stores:**
- Raw and normalized emails and events.
- Buckets, goals, priorities.
- Notification / suggestion queue.
- History of decisions and actions.

**Runs:**
- Classification models (emails → buckets).
- Policy logic (what to notify, when).
- Weekly summary & planning jobs.

#### Orchestration / Gateway API

Lightweight service (e.g. FastAPI) between:
- Databricks and the outside world.

**Responsibilities:**
- Auth with Gmail/Calendar APIs.
- Ingest new emails/events into Databricks.
- Expose simple, stable HTTP endpoints for clients:
  - Fetch "next thing to say".
  - Send back approvals/denials.
  - CRUD for buckets, goals, priorities (for the web app).

#### Life Control Web App

Rich UI for:
- Managing buckets (create, rename, merge, delete).
- Writing & editing long-term goals and general priorities.
- Weekly planning workflows (assistant proposes, you edit, then approve).
- Reviewing:
  - Email classifications.
  - Suggested actions.
  - Notification history & decisions.

**Views:**
- "Bucket dashboard" (for each role/bucket).
- "Weekly plan" / "Today" view.
- "Brain logs" (what decisions the system made/attempted).

#### iPhone App (Voice Assistant)

Lives on your phone; eventually App Store-ready.

**Core features:**
- Connects to gateway API.
- Fetches suggestions (what the brain wants to tell you).
- Reads them out loud via Text-to-Speech (TTS).
- Offers simple yes/no actions:
  - Approve email draft.
  - Approve calendar block.
  - Snooze/ignore for now.

**Modes:**
- Manual: open the app and press a button ("What do I need to know?").
- Event-driven (later): can be triggered by push notifications from the gateway.

---

## 05 – Core Concepts & Flows

### 5.1 Buckets

Each bucket has:

**Metadata:**
- Name, category (work / teaching / personal / health).
- Importance weighting.
- Typical working hours, preferred response times.

**Rules:**
- Email routing rules (by sender, domain, keywords).
- Event routing rules (by calendar, title patterns).
- Notification policies (what gets surfaced and how aggressively).

**Goals & Projects:**
- Goals specific to that bucket.
- Active projects/tasks.

Buckets provide the structural backbone for classification and prioritization.

### 5.2 Goals & Priorities Engine

#### Long-Term Goals

Free-text narratives converted into structured goals:
- Target areas (work/relationship/health/etc).
- Desired outcomes and approximate timelines.
- Stored centrally; used as reference for all future planning.

#### General Priorities

Standing rules like:
- "Work > teaching, except during exam week."
- "No high-intensity work after 9pm."
- "Health is non-negotiable: workouts must be preserved unless emergencies."

#### Weekly Priorities

On a fixed weekly cadence:
- System proposes weekly priorities based on:
  - Deadlines in calendar.
  - Backlog of tasks/emails.
  - Long-term goals.
- You approve/edit.
- This weekly plan is then referenced by:
  - Email triage decisions.
  - Calendar allocation suggestions.

### 5.3 Email & Event Flows

#### Email Flow:

1. New email arrives.
2. Integration service ingests & writes to Databricks.
3. Brain:
   - Classifies email into a bucket (or multiple).
   - Determines relevance vs noise (spam, newsletters, low-priority).
   - Uses current weekly priorities and goals to set action:
     - Ignore / archive.
     - "Need reply" (with urgency).
     - "Add to project backlog."
   - Optionally drafts a suggested response.
4. Notification decision:
   - If high-importance:
     - Create a notification entry:
       - Text summary (for speech).
       - Suggested action (yes/no).
   - If low-importance:
     - Possibly batch into a digest.

#### Calendar Flow:

1. New/updated calendar event.
2. Ingest into Databricks.
3. Brain:
   - Classifies event into a bucket.
   - Checks for conflicts and over-allocation vs weekly priorities.
   - Suggests:
     - "Accept & block prep time?"
     - "Decline, conflicts with higher-priority goal?"
     - "Move to a different slot?"
4. Notification:
   - For upcoming events:
     - Spoken reminders with context ("This event is part of your 'Tutor' bucket and lines up with your weekly goal of X.").
   - For event proposals or suggested blocks:
     - Yes/No decisions ("Should I block 90 minutes tomorrow morning to work on [project]?").

### 5.4 Decision Interface: Yes / No

To keep things manageable and trainable over time, all major output from the system should be framed as a binary decision:

- Approve / Reject email drafts.
- Allocate / Don't allocate time blocks.
- Mark as important / Not important for future rules.
- Adopt / Reject weekly plan modifications.

This has several benefits:
- Easy to do on a phone (voice or tap).
- Easy to log and learn from.
- Easy to build incremental automation:
  - "For low-stakes buckets, auto-approve up to different thresholds based on history."
