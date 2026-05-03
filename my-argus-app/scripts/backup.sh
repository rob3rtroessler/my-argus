#!/bin/bash
# =============================================================================
# Argus Database Backup Script
# =============================================================================
# Usage:
#   ./scripts/backup.sh              # Creates timestamped backup
#   ./scripts/backup.sh my-backup    # Creates named backup
# =============================================================================

BACKUP_DIR="./backups"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
BACKUP_NAME="${1:-backup_$TIMESTAMP}"
BACKUP_FILE="$BACKUP_DIR/$BACKUP_NAME.sql"

# Create backups directory if it doesn't exist
mkdir -p "$BACKUP_DIR"

echo "🔄 Backing up Argus database..."

# Dump the database
docker exec argus-postgres pg_dump -U argus argus > "$BACKUP_FILE"

if [ $? -eq 0 ]; then
    # Get file size
    SIZE=$(ls -lh "$BACKUP_FILE" | awk '{print $5}')
    echo "✅ Backup created: $BACKUP_FILE ($SIZE)"
    
    # Show row counts
    echo ""
    echo "📊 Data backed up:"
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
    echo "❌ Backup failed!"
    exit 1
fi
