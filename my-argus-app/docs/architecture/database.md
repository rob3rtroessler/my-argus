# Database Architecture

This document describes the database setup for Argus across different environments.

---

## Overview

| Environment | Database | Purpose |
|-------------|----------|---------|
| Local Dev | Docker PostgreSQL | Individual developer testing |
| Shared Dev | Cloud SQL | Team collaboration & integration testing |
| Production | Cloud SQL | Live user data |

---

## Current Setup: Local Development

Each developer runs their own PostgreSQL instance via Docker.

### Architecture

```
┌─────────────────────────────────────────────────┐
│              Developer's Machine                │
│                                                 │
│  ┌─────────────┐     ┌─────────────────────┐   │
│  │   Frontend  │     │      Backend        │   │
│  │  (Vite Dev) │────▶│     (FastAPI)       │   │
│  │  :5173      │     │      :8000          │   │
│  └─────────────┘     └──────────┬──────────┘   │
│                                 │              │
│                                 ▼              │
│                      ┌─────────────────────┐   │
│                      │     PostgreSQL      │   │
│                      │   (Docker :5432)    │   │
│                      │                     │   │
│                      │  Container: argus-  │   │
│                      │    postgres         │   │
│                      └─────────────────────┘   │
│                                 │              │
│                                 ▼              │
│                      ┌─────────────────────┐   │
│                      │   Docker Volume     │   │
│                      │ argus_postgres_data │   │
│                      └─────────────────────┘   │
└─────────────────────────────────────────────────┘
```

### Configuration

**docker-compose.yml:**
```yaml
services:
  postgres:
    image: postgres:15-alpine
    container_name: argus-postgres
    environment:
      POSTGRES_USER: argus
      POSTGRES_PASSWORD: argus_dev_password
      POSTGRES_DB: argus
    ports:
      - "5432:5432"
    volumes:
      - argus_postgres_data:/var/lib/postgresql/data

volumes:
  argus_postgres_data:
```

**Environment Variables (.env):**
```bash
DB_HOST=localhost
DB_PORT=5432
DB_NAME=argus
DB_USER=argus
DB_PASSWORD=argus_dev_password
```

### Commands

```bash
# Start database
docker-compose up -d

# Initialize schema (first time only)
docker exec -i argus-postgres psql -U argus -d argus < db/schema.sql

# Connect to database
docker exec -it argus-postgres psql -U argus -d argus

# View logs
docker logs argus-postgres

# Stop database (preserves data)
docker-compose down

# Reset database (deletes all data)
docker-compose down -v
docker-compose up -d
docker exec -i argus-postgres psql -U argus -d argus < db/schema.sql
```

### Pros & Cons

| Pros | Cons |
|------|------|
| Fully isolated | No shared data between developers |
| Can break things freely | Need to create test data manually |
| Works offline | Divergent data states |
| Fast (local) | |

---

## Co-Development Setup: Shared Cloud Database

Multiple developers connect to a single cloud database for integration testing.

### Architecture

```
┌───────────────────┐     ┌───────────────────┐
│   Developer 1     │     │   Developer 2     │
│                   │     │                   │
│ Frontend :5173    │     │ Frontend :5173    │
│ Backend  :8000    │     │ Backend  :8000    │
└─────────┬─────────┘     └─────────┬─────────┘
          │                         │
          │      Internet           │
          └────────────┬────────────┘
                       │
                       ▼
          ┌─────────────────────────┐
          │   Google Cloud SQL      │
          │      PostgreSQL 15      │
          │                         │
          │   Instance: argus-dev   │
          │   Region: us-central1   │
          └─────────────────────────┘
```

### Google Cloud SQL Setup

#### 1. Create Instance

```bash
# Via gcloud CLI
gcloud sql instances create argus-dev \
  --database-version=POSTGRES_15 \
  --tier=db-f1-micro \
  --region=us-central1 \
  --storage-size=10GB \
  --storage-type=SSD
```

Or via Console:
1. Go to [Cloud SQL](https://console.cloud.google.com/sql)
2. Create Instance → PostgreSQL
3. Choose PostgreSQL 15
4. Instance ID: `argus-dev`
5. Machine type: `db-f1-micro` (cheapest, ~$10/month)
6. Region: Pick closest to your team
7. Storage: 10GB SSD

#### 2. Create Database & User

```bash
# Connect to instance
gcloud sql connect argus-dev --user=postgres

# In psql:
CREATE DATABASE argus;
CREATE USER argus WITH PASSWORD 'your-secure-password-here';
GRANT ALL PRIVILEGES ON DATABASE argus TO argus;
\c argus
GRANT ALL ON SCHEMA public TO argus;
```

#### 3. Configure Network Access

**Option A: Authorized Networks (simpler)**
- Cloud SQL → Instance → Connections → Authorized Networks
- Add each developer's IP address
- Or add `0.0.0.0/0` for any IP (less secure, use strong password)

**Option B: Cloud SQL Proxy (more secure)**
```bash
# Download proxy
curl -o cloud-sql-proxy https://storage.googleapis.com/cloud-sql-connectors/cloud-sql-proxy/v2.8.0/cloud-sql-proxy.darwin.amd64
chmod +x cloud-sql-proxy

# Run proxy (connects localhost:5432 to Cloud SQL)
./cloud-sql-proxy --port 5432 PROJECT_ID:REGION:argus-dev
```

#### 4. Initialize Schema

```bash
# Direct connection (if IP authorized)
PGPASSWORD='your-password' psql -h <CLOUD_SQL_IP> -U argus -d argus < db/schema.sql

# Or via proxy
PGPASSWORD='your-password' psql -h localhost -U argus -d argus < db/schema.sql
```

#### 5. Developer Configuration

Each developer's `.env`:
```bash
# Direct connection
DB_HOST=<CLOUD_SQL_IP>
DB_PORT=5432
DB_NAME=argus
DB_USER=argus
DB_PASSWORD=your-secure-password

# Or if using Cloud SQL Proxy
DB_HOST=localhost
DB_PORT=5432
DB_NAME=argus
DB_USER=argus
DB_PASSWORD=your-secure-password
```

### Best Practices for Shared Dev

1. **Use feature branches** - Avoid schema conflicts
2. **Communicate** - Let team know before major data changes
3. **Seed data scripts** - Create reproducible test data
4. **Separate user accounts** - Consider `user_id` per developer for isolation

### Estimated Costs (Google Cloud SQL)

| Tier | vCPU | RAM | Cost/Month |
|------|------|-----|------------|
| db-f1-micro | Shared | 0.6 GB | ~$10 |
| db-g1-small | Shared | 1.7 GB | ~$30 |
| db-custom-1-3840 | 1 | 3.75 GB | ~$50 |

*Plus storage: ~$0.17/GB/month for SSD*

---

## Production Setup: Full Deployment

### Architecture

```
                    ┌─────────────────────────────────────┐
                    │           Google Cloud              │
                    │                                     │
┌──────────┐        │  ┌─────────────────────────────┐   │
│  Users   │───────▶│  │     Cloud Load Balancer    │   │
│ (HTTPS)  │        │  │         (HTTPS)            │   │
└──────────┘        │  └──────────────┬──────────────┘   │
                    │                 │                  │
                    │     ┌───────────┴───────────┐      │
                    │     ▼                       ▼      │
                    │  ┌──────────────┐  ┌────────────┐  │
                    │  │ Cloud Storage│  │  Cloud Run │  │
                    │  │   (Static)   │  │  (Backend) │  │
                    │  │              │  │            │  │
                    │  │ React Build  │  │  FastAPI   │  │
                    │  │ index.html   │  │  Uvicorn   │  │
                    │  │ assets/      │  │            │  │
                    │  └──────────────┘  └─────┬──────┘  │
                    │                          │         │
                    │                          ▼         │
                    │              ┌─────────────────┐   │
                    │              │   Cloud SQL     │   │
                    │              │  PostgreSQL 15  │   │
                    │              │                 │   │
                    │              │ Private IP      │   │
                    │              │ (VPC only)      │   │
                    │              └─────────────────┘   │
                    │                                    │
                    │  ┌─────────────────────────────┐   │
                    │  │     Secret Manager          │   │
                    │  │                             │   │
                    │  │ - DB_PASSWORD               │   │
                    │  │ - CLAUDE_API_KEY            │   │
                    │  │ - GOOGLE_CLIENT_SECRET      │   │
                    │  └─────────────────────────────┘   │
                    │                                    │
                    └────────────────────────────────────┘
```

### Tech Stack

| Component | Service | Purpose |
|-----------|---------|---------|
| **Frontend Hosting** | Cloud Storage + Cloud CDN | Static React build |
| **Backend** | Cloud Run | Serverless FastAPI containers |
| **Database** | Cloud SQL (PostgreSQL 15) | Primary data store |
| **Secrets** | Secret Manager | API keys, passwords |
| **DNS** | Cloud DNS | Custom domain |
| **SSL** | Managed Certificates | HTTPS |
| **Monitoring** | Cloud Monitoring | Logs, alerts, metrics |

### Alternative: Single App Engine Deployment

Simpler setup where App Engine serves both frontend and backend:

```
┌──────────┐        ┌─────────────────────────────────┐
│  Users   │───────▶│         App Engine              │
│ (HTTPS)  │        │                                 │
└──────────┘        │  ┌───────────────────────────┐  │
                    │  │       FastAPI App         │  │
                    │  │                           │  │
                    │  │  /api/*  → Backend routes │  │
                    │  │  /*      → Static React   │  │
                    │  │           (from /dist)    │  │
                    │  └─────────────┬─────────────┘  │
                    │                │                │
                    │                ▼                │
                    │        ┌─────────────┐         │
                    │        │  Cloud SQL  │         │
                    │        │ PostgreSQL  │         │
                    │        └─────────────┘         │
                    └─────────────────────────────────┘
```

### Production Database Configuration

```bash
# Cloud SQL production instance
gcloud sql instances create argus-prod \
  --database-version=POSTGRES_15 \
  --tier=db-custom-2-4096 \
  --region=us-central1 \
  --storage-size=50GB \
  --storage-type=SSD \
  --storage-auto-increase \
  --backup-start-time=03:00 \
  --enable-point-in-time-recovery \
  --availability-type=regional \
  --no-assign-ip  # Private IP only
```

**Production best practices:**
- Private IP only (no public access)
- Automated backups
- Point-in-time recovery enabled
- High availability (regional)
- Connection via Cloud SQL Connector or VPC

### Estimated Production Costs

| Service | Specification | Cost/Month |
|---------|--------------|------------|
| Cloud SQL | db-custom-2-4096, 50GB | ~$100 |
| Cloud Run | 1 vCPU, 512MB, light usage | ~$10-30 |
| Cloud Storage | 1GB static files | ~$0.03 |
| Cloud CDN | 10GB egress | ~$1 |
| Secret Manager | 5 secrets | ~$0.50 |
| **Total** | | **~$115-135/month** |

*Costs scale with usage. Light MVP usage could be under $50/month.*

---

## Schema Management

### Current Schema

The complete database schema is in `db/schema.sql`. Key tables:

| Table | Purpose |
|-------|---------|
| `users` | User accounts |
| `connected_accounts` | Google OAuth tokens |
| `spheres` | Life domains (Work, Personal, etc.) |
| `scopes` | Projects within spheres |
| `tasks` | Todo items |
| `events` | Calendar events |
| `messages` | Synced emails |
| `context_items` | Values, principles, intentions |
| `runs`, `responses`, `decisions` | Argus AI history |

### Schema Changes

For the MVP phase, we modify `schema.sql` directly:

1. Edit `db/schema.sql`
2. Reset local database: `docker-compose down -v && docker-compose up -d`
3. Re-run schema: `docker exec -i argus-postgres psql -U argus -d argus < db/schema.sql`

**Post-MVP**, we'll implement proper migrations:
- Alembic (Python) or Flyway (standalone)
- Versioned migration files
- Automatic tracking of applied migrations

---

## Backup & Recovery

We provide shell scripts (`.sh` files) for common database operations. These are simple text files containing terminal commands that run in sequence.

### Available Scripts

Located in `scripts/` directory:

| Script | Purpose | Usage |
|--------|---------|-------|
| `backup.sh` | Create a database backup | `./scripts/backup.sh` |
| `restore.sh` | Restore from a backup file | `./scripts/restore.sh <file>` |
| `reset.sh` | Reset to fresh empty database | `./scripts/reset.sh` |

### Backup

```bash
# Create timestamped backup
./scripts/backup.sh
# Creates: backups/backup_20260201_143000.sql

# Create named backup
./scripts/backup.sh my-save-point
# Creates: backups/my-save-point.sql
```

**What it does:**
1. Runs `pg_dump` inside the Docker container
2. Exports all tables, data, and schema to a `.sql` file
3. Shows row counts for verification

### Restore

```bash
# List available backups
./scripts/restore.sh

# Restore specific backup
./scripts/restore.sh backups/backup_20260201_143000.sql
```

**What it does:**
1. Confirms before overwriting (safety prompt)
2. Drops and recreates the database
3. Imports all data from the backup file

### Reset (Fresh Start)

```bash
# Interactive reset (prompts for backup first)
./scripts/reset.sh

# Force reset without prompts
./scripts/reset.sh --force
```

**What it does:**
1. Optionally creates a backup first
2. Drops all tables and data
3. Re-runs `db/schema.sql` for fresh empty tables

### Manual Commands

If you prefer running commands directly:

```bash
# Backup (raw command)
docker exec argus-postgres pg_dump -U argus argus > backup.sql

# Restore (raw command)
docker exec -i argus-postgres psql -U argus -d argus < backup.sql

# Connect to database interactively
docker exec -it argus-postgres psql -U argus -d argus
```

### Backup Storage

- Backups are stored in `backups/` directory
- This folder is gitignored (backups contain user data)
- Keep important backups somewhere safe (cloud storage, external drive)

### Cloud SQL Backups

For Cloud SQL (shared dev or production):

```bash
# Create manual backup
gcloud sql backups create --instance=argus-prod

# List backups
gcloud sql backups list --instance=argus-prod

# Restore from backup
gcloud sql backups restore BACKUP_ID --restore-instance=argus-prod
```

Cloud SQL also has automatic daily backups configured.

---

## Connection Strings

### Local Development
```
postgresql://argus:argus_dev_password@localhost:5432/argus
```

### Cloud SQL (Direct)
```
postgresql://argus:PASSWORD@CLOUD_SQL_IP:5432/argus
```

### Cloud SQL (Via Proxy)
```
postgresql://argus:PASSWORD@localhost:5432/argus
```

### Cloud Run (Socket)
```
postgresql://argus:PASSWORD@/argus?host=/cloudsql/PROJECT:REGION:INSTANCE
```
