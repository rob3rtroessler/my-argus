# My-Argus Migration Plan: Operating System for Life

## Executive Summary

This document outlines the creation of **my-argus-app** — a personal operating system for life — by reusing the architecture and patterns from `argus-app-legacy/` (a Databricks-powered data explainability app built for work).

**my-argus-app** will be an AI brain that organizes your inputs (email, calendar, messages) into **buckets**, ties them to your **goals**, and helps you act through simple **Yes/No decisions**.

## Source: argus-app-legacy (Work App)

The existing app provides a solid foundation with:

- **FastAPI Backend**: Clean layered architecture (routes → services → queries → models)
- **React Frontend**: Modular tile-based dashboard with react-grid-layout
- **Databricks Integration**: OBO token auth, SQL connector, connection pooling
- **Design System**: Reusable tiles, grid system, accent colors, responsive layouts

### What We Keep

| Component | Why It's Valuable |
|-----------|-------------------|
| `TileWrapper.jsx` | Generic tile container with header, accent colors, edit mode, rename, settings dropdown |
| `GridContainer.jsx` | react-grid-layout wrapper with 12-column grid, persistence, edit mode |
| `DashboardLayout.jsx` | Shell with topbar, tabs, user section (needs rebranding) |
| Core CSS (sections 1-3) | Design tokens, topbar, grid/tile system |
| Backend architecture | FastAPI + dependencies + Databricks connection patterns |
| Query execution (`exec.py`) | Async SQL runner with JSON serialization |

### What We Remove

| Component | Reason |
|-----------|--------|
| All existing modules | `coding-quality`, `curator`, `em-analytics`, `feedback-loop`, `quality-report` — work-specific |
| Module-specific CSS | Sections 4-8 in `index.css` — data flow badges, curator router, etc. |
| Work-specific routes | `/api/coding-quality/*`, `/api/em-patterns/*` |
| Health system assets | All brand/logo assets except core shell |

---

## Target State (my-argus-app)

### Core Concepts

1. **Buckets** — Bounded life domains (work, teaching, fitness, personal)
2. **Goals** — Long-term intentions tied to buckets
3. **Weekly Priorities** — System-proposed, user-approved weekly focus
4. **Yes/No Decisions** — Simple binary interface for all actions

### System Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     DATABRICKS LAKEHOUSE                        │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐          │
│  │ Data Layer   │  │ Brain        │  │ Jobs         │          │
│  │ - Emails     │  │ - Classify   │  │ - Gmail sync │          │
│  │ - Events     │  │ - Prioritize │  │ - Calendar   │          │
│  │ - Buckets    │  │ - Suggest    │  │   sync       │          │
│  │ - Goals      │  │              │  │ - Weekly     │          │
│  │ - Decisions  │  │              │  │   planning   │          │
│  └──────────────┘  └──────────────┘  └──────────────┘          │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                      GATEWAY API (FastAPI)                      │
│  - Gmail/Calendar OAuth (via service account)                   │
│  - Suggestion queue (what to say next)                          │
│  - Decision capture (yes/no responses)                          │
│  - Bucket/goal CRUD                                             │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                    WEB APP (Life Control)                       │
│  - Bucket management                                            │
│  - Goal setting & weekly planning                               │
│  - Calendar view with bucket context                            │
│  - Decision history & brain logs                                │
└─────────────────────────────────────────────────────────────────┘
```

---

## Migration Phases

| Phase | Focus | Deliverable |
|-------|-------|-------------|
| **Phase 1** | Core Shell | Stripped-down app with clean CSS, empty shell, rebranded |
| **Phase 2** | Databricks Plumbing | Working connection to Databricks, health check endpoints |
| **Phase 3** | Calendar Module | First module with dummy data, bucket-aware calendar tile |
| **Phase 4** | Google Calendar Integration | Databricks jobs to sync Google Calendar, real data flow |

---

## Directory Structure (Target)

```
my-argus-app/
├── app.py                    # FastAPI entry point
├── app.yaml                  # Databricks Apps config
├── requirements.txt
├── backend/
│   ├── __init__.py
│   ├── config.py             # Settings
│   ├── dependencies.py       # Auth, DB connection
│   ├── models/
│   │   ├── __init__.py
│   │   ├── common.py         # Shared models
│   │   ├── bucket.py         # Bucket models
│   │   ├── goal.py           # Goal/priority models
│   │   ├── calendar.py       # Calendar event models
│   │   └── decision.py       # Decision/suggestion models
│   ├── routes/
│   │   ├── __init__.py
│   │   ├── core.py           # Health, user info
│   │   ├── buckets.py        # Bucket CRUD
│   │   ├── goals.py          # Goals & priorities
│   │   ├── calendar.py       # Calendar events
│   │   └── decisions.py      # Suggestions & decisions
│   ├── services/
│   │   └── ... (business logic)
│   └── queries/
│       ├── exec.py           # SQL execution
│       └── ... (domain queries)
├── frontend/
│   ├── src/
│   │   ├── App.jsx
│   │   ├── main.jsx
│   │   ├── index.css         # Trimmed core CSS only
│   │   ├── components/
│   │   │   └── layout/       # TileWrapper, GridContainer
│   │   ├── layouts/
│   │   │   └── DashboardLayout.jsx
│   │   ├── modules/
│   │   │   └── calendar/     # First module
│   │   │       ├── api/
│   │   │       ├── components/
│   │   │       ├── constants/
│   │   │       └── context/
│   │   ├── pages/
│   │   │   └── CalendarPage.jsx
│   │   └── services/
│   │       └── api.js
│   └── ...
└── sql/
    ├── schema/
    │   ├── buckets.sql
    │   ├── goals.sql
    │   ├── calendar_events.sql
    │   └── decisions.sql
    └── jobs/
        └── google_calendar_sync.py
```

---

## Success Criteria

### Phase 1 Complete When:
- [ ] App builds and runs with clean shell
- [ ] Topbar rebranded to "MY-ARGUS"
- [ ] No work-specific code remaining
- [ ] CSS reduced to ~300 lines (core only)

### Phase 2 Complete When:
- [ ] `/api/health` returns Databricks connection status
- [ ] `/api/me` returns user info from Databricks
- [ ] Tables created for buckets, goals, calendar_events, decisions

### Phase 3 Complete When:
- [ ] Calendar page with grid layout
- [ ] Calendar tile showing dummy events
- [ ] Events visually tagged with bucket colors
- [ ] Basic bucket filter in header

### Phase 4 Complete When:
- [ ] Databricks job syncs Google Calendar every 15 min
- [ ] Events classified into buckets (rule-based initially)
- [ ] Real events appear in calendar tile
- [ ] Manual bucket reassignment works

---

## Next Steps

1. Read **[Phase 1: Core Shell](./01-phase-1-core-shell.md)** for detailed implementation steps
2. Create new `my-argus-app/` folder (copy patterns from `argus-app-legacy/`)
3. Execute phase 1 checklist
