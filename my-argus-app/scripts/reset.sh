#!/bin/bash
# =============================================================================
# Argus Database Reset Script
# =============================================================================
# Resets the database to a fresh state with empty schema.
# Optionally creates a backup first.
#
# Usage:
#   ./scripts/reset.sh           # Reset with backup prompt
#   ./scripts/reset.sh --force   # Reset without prompts (no backup)
# =============================================================================

FORCE=false
if [ "$1" == "--force" ]; then
    FORCE=true
fi

if [ "$FORCE" == false ]; then
    echo "⚠️  This will DELETE all data and reset to empty schema."
    echo ""
    read -p "Create a backup first? (Y/n) " -n 1 -r
    echo ""
    
    if [[ ! $REPLY =~ ^[Nn]$ ]]; then
        ./scripts/backup.sh "pre-reset_$(date +%Y%m%d_%H%M%S)"
        echo ""
    fi
    
    read -p "Proceed with reset? (y/N) " -n 1 -r
    echo ""
    
    if [[ ! $REPLY =~ ^[Yy]$ ]]; then
        echo "Cancelled."
        exit 0
    fi
fi

echo "🔄 Resetting database..."

# Drop and recreate database
docker exec argus-postgres psql -U argus -d postgres -c "
    SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = 'argus' AND pid <> pg_backend_pid();
" > /dev/null 2>&1

docker exec argus-postgres dropdb -U argus argus 2>/dev/null
docker exec argus-postgres createdb -U argus argus

# Apply fresh schema
docker exec -i argus-postgres psql -U argus -d argus < db/schema.sql

if [ $? -eq 0 ]; then
    echo "✅ Database reset to fresh state!"
else
    echo "❌ Reset failed!"
    exit 1
fi
