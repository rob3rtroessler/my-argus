#!/bin/bash
# =============================================================================
# Argus Database Restore Script
# =============================================================================
# Usage:
#   ./scripts/restore.sh backups/backup_20260201_143000.sql
#   ./scripts/restore.sh backups/my-backup.sql
# =============================================================================

BACKUP_FILE="$1"

if [ -z "$BACKUP_FILE" ]; then
    echo "Usage: ./scripts/restore.sh <backup-file>"
    echo ""
    echo "Available backups:"
    ls -lh backups/*.sql 2>/dev/null || echo "  No backups found in ./backups/"
    exit 1
fi

if [ ! -f "$BACKUP_FILE" ]; then
    echo "❌ Backup file not found: $BACKUP_FILE"
    exit 1
fi

echo "⚠️  This will REPLACE all current data with the backup."
echo "    Backup file: $BACKUP_FILE"
echo ""
read -p "Are you sure? (y/N) " -n 1 -r
echo ""

if [[ ! $REPLY =~ ^[Yy]$ ]]; then
    echo "Cancelled."
    exit 0
fi

echo "🔄 Restoring database..."

# Drop and recreate database to ensure clean state
docker exec argus-postgres psql -U argus -d postgres -c "
    SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = 'argus' AND pid <> pg_backend_pid();
" > /dev/null 2>&1

docker exec argus-postgres dropdb -U argus argus 2>/dev/null
docker exec argus-postgres createdb -U argus argus

# Restore from backup
docker exec -i argus-postgres psql -U argus -d argus < "$BACKUP_FILE"

if [ $? -eq 0 ]; then
    echo "✅ Database restored successfully!"
    echo ""
    echo "📊 Restored data:"
    docker exec argus-postgres psql -U argus -d argus -t -c "
        SELECT 'spheres: ' || COUNT(*) FROM spheres
        UNION ALL SELECT 'scopes: ' || COUNT(*) FROM scopes
        UNION ALL SELECT 'tasks: ' || COUNT(*) FROM tasks
        UNION ALL SELECT 'events: ' || COUNT(*) FROM events
        UNION ALL SELECT 'messages: ' || COUNT(*) FROM messages
        UNION ALL SELECT 'context_items: ' || COUNT(*) FROM context_items
        UNION ALL SELECT 'decisions: ' || COUNT(*) FROM decisions;
    "
else
    echo "❌ Restore failed!"
    exit 1
fi
