# Argus Documentation Index

> **For AI/Agentic Systems:** This file is the entry point to Argus documentation.
> Scan this registry to find relevant documents, then load specific files as needed.

---

## Concepts

| Document | Description |
|----------|-------------|
| [concepts.md](./concepts/concepts.md) | Core terminology, mental models, tech stack |

---

## Architecture

| Document | Description |
|----------|-------------|
| [backend.md](./architecture/backend.md) | API routes, services, middleware |
| [database.md](./architecture/database.md) | Schema, local/cloud setup, backup & recovery |
| [frontend.md](./architecture/frontend.md) | React components, data flow, API services |

---

## Reasoning

| Document | Description |
|----------|-------------|
| [reasoning-pipeline.md](./reasoning/reasoning-pipeline.md) | AI flow: context → runs → decisions → history |

---

## Style

| Document | Description |
|----------|-------------|
| [style.md](./style/style.md) | Colors, typography, spacing, components |

---

## Modules

| Document | Description |
|----------|-------------|
| [messages.md](./modules/messages.md) | Email inbox, Gmail sync, classification rules |
| [calendar.md](./modules/calendar.md) | Events, Google Calendar sync |
| [tasks.md](./modules/tasks.md) | Task management, scheduling |
| [notes.md](./modules/notes.md) | Freeform notes, linked documents |
| [context.md](./modules/context.md) | Spheres and scopes management |
| [argus-runs.md](./modules/argus-runs.md) | AI optimization flow, session tracking, decisions |

---

## Features

| Document | Description |
|----------|-------------|
| [entity-history.md](./features/entity-history.md) | Audit trail system for all entity changes |

---

## Quick Reference

```bash
# Start backend
cd my-argus-app && source .venv/bin/activate && uvicorn app:app --reload --port 8000

# Start frontend
cd my-argus-app/frontend && npm run dev

# Start database
docker-compose up -d
```
