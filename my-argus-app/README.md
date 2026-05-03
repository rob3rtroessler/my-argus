# Argus - Personal Operating System for Life

Argus is an AI-powered personal productivity system that helps you organize tasks, events, emails, and life domains with intelligent optimization.

## Tech Stack

| Component | Technology |
|-----------|------------|
| **Backend** | FastAPI (Python 3.9+) |
| **Frontend** | React 18 + Vite |
| **Database** | PostgreSQL 15 |
| **Auth** | Google OAuth 2.0 |
| **AI** | Claude (Anthropic) |

## Prerequisites

- **Docker** - For running PostgreSQL
- **Python 3.9+** - Backend runtime
- **Node.js 18+** - Frontend build tools
- **Google Cloud Project** (optional) - For Gmail/Calendar integration
- **Claude API Key** - For AI optimization features

## Quick Start

### 1. Clone and Setup

```bash
cd my-argus-app
```

### 2. Start PostgreSQL Database

```bash
docker-compose up -d
```

This starts a PostgreSQL 15 container on port 5432 with:
- Database: `argus`
- User: `argus`
- Password: `argus_dev_password`

### 3. Initialize Database Schema

```bash
docker exec -i argus-postgres psql -U argus -d argus < db/schema.sql
```

This creates all tables, indexes, and a default user for development.

### 4. Setup Python Environment

```bash
# Create virtual environment
python3 -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

### 5. Configure Environment Variables

Create a `.env` file in the project root:

```bash
# Database (defaults work with docker-compose)
DB_HOST=localhost
DB_PORT=5432
DB_NAME=argus
DB_USER=argus
DB_PASSWORD=argus_dev_password

# AI (required for Argus optimization)
CLAUDE_API_KEY=sk-ant-...

# Google OAuth (optional - for Gmail/Calendar sync)
GOOGLE_CLIENT_ID=your-client-id.apps.googleusercontent.com
GOOGLE_CLIENT_SECRET=your-client-secret
GOOGLE_REDIRECT_URI=http://localhost:8000/api/auth/google/callback
```

### 6. Start Backend Server

```bash
source .venv/bin/activate
uvicorn app:app --reload --port 8000
```

The API will be available at `http://localhost:8000`

### 7. Setup Frontend

```bash
cd frontend
npm install
npm run dev
```

The frontend will be available at `http://localhost:5173`

## Development Mode

For local development, run both servers:

**Terminal 1 - Backend:**
```bash
source .venv/bin/activate
uvicorn app:app --reload --port 8000
```

**Terminal 2 - Frontend:**
```bash
cd frontend
npm run dev
```

The Vite dev server proxies `/api` requests to the backend automatically.

## Production Build

```bash
# Build frontend
cd frontend
npm run build

# The built files go to frontend/dist/
# FastAPI serves them automatically when present
```

Then run just the backend:
```bash
uvicorn app:app --host 0.0.0.0 --port 8000
```

## Google OAuth Setup (Optional)

To enable Gmail/Calendar integration:

1. Go to [Google Cloud Console](https://console.cloud.google.com/)
2. Create a new project or select existing
3. Enable these APIs:
   - Gmail API
   - Google Calendar API
   - Google Drive API
4. Configure OAuth consent screen
5. Create OAuth 2.0 credentials (Web application)
6. Add authorized redirect URI: `http://localhost:8000/api/auth/google/callback`
7. Copy Client ID and Secret to your `.env` file

## Project Structure

```
my-argus-app/
├── app.py                 # FastAPI application entry point
├── backend/
│   ├── routes/            # API endpoints
│   ├── services/          # Business logic
│   ├── models/            # Pydantic models
│   ├── queries/           # SQL query helpers
│   ├── config.py          # Settings & env vars
│   └── dependencies.py    # FastAPI dependencies
├── frontend/
│   ├── src/
│   │   ├── components/    # React components
│   │   ├── pages/         # Page components
│   │   ├── services/      # API clients
│   │   └── context/       # React context providers
│   ├── package.json
│   └── vite.config.js
├── db/
│   └── schema.sql         # Complete database schema
├── docker-compose.yml     # PostgreSQL container
├── requirements.txt       # Python dependencies
└── .env                   # Environment variables (create this)
```

## Key Features

- **Spheres & Scopes** - Organize life into domains (spheres) and projects (scopes)
- **Tasks** - Task management with scheduling, priorities, and dependencies
- **Events** - Calendar integration with Google Calendar sync
- **Messages** - Gmail integration with AI classification
- **Argus AI** - Intelligent optimization that analyzes your tasks, events, and emails

## API Documentation

Once running, visit:
- Swagger UI: `http://localhost:8000/docs`
- ReDoc: `http://localhost:8000/redoc`

## Reset Database (Development)

To start fresh with a clean database:

```bash
# Stop and remove the container (deletes all data)
docker-compose down -v

# Start fresh
docker-compose up -d

# Re-initialize schema
docker exec -i argus-postgres psql -U argus -d argus < db/schema.sql
```

## Troubleshooting

### Database connection fails
```bash
# Check if PostgreSQL container is running
docker ps

# View container logs
docker logs argus-postgres

# Restart container
docker-compose down && docker-compose up -d
```

### Frontend can't reach backend
- Ensure backend is running on port 8000
- Check Vite proxy config in `frontend/vite.config.js`

### Google OAuth not working
- Verify redirect URI matches exactly (including http vs https)
- Check that required APIs are enabled in Google Cloud Console
- Ensure credentials are correctly copied to `.env`

## License

Private - All rights reserved
