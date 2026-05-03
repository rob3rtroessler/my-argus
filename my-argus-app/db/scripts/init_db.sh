#!/bin/bash
# Initialize the database with migrations and seeds
# Usage: ./init_db.sh

set -e

DB_HOST="${DB_HOST:-localhost}"
DB_PORT="${DB_PORT:-5432}"
DB_NAME="${DB_NAME:-argus}"
DB_USER="${DB_USER:-argus}"

echo "🗄️  Initializing Argus database..."
echo "   Host: $DB_HOST:$DB_PORT"
echo "   Database: $DB_NAME"
echo ""

# Wait for Postgres to be ready
echo "⏳ Waiting for PostgreSQL..."
until PGPASSWORD=$PGPASSWORD psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" -c '\q' 2>/dev/null; do
    sleep 1
done
echo "✓ PostgreSQL is ready"
echo ""

# Run migrations
echo "📦 Running migrations..."
for f in ../migrations/*.sql; do
    echo "   → $(basename $f)"
    PGPASSWORD=$PGPASSWORD psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" -f "$f"
done
echo "✓ Migrations complete"
echo ""

# Run seeds
echo "🌱 Running seeds..."
for f in ../seeds/*.sql; do
    echo "   → $(basename $f)"
    PGPASSWORD=$PGPASSWORD psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" -f "$f"
done
echo "✓ Seeds complete"
echo ""

echo "🎉 Database initialized successfully!"
