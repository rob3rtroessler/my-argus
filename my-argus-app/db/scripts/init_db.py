#!/usr/bin/env python3
"""
Initialize the Argus database with migrations and seeds.

Usage:
    python init_db.py              # Use defaults from .env
    python init_db.py --reset      # Drop and recreate all tables
"""

import os
import sys
import argparse
from pathlib import Path

# Add parent to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

import psycopg2
from dotenv import load_dotenv

# Load environment
load_dotenv(Path(__file__).parent.parent.parent / '.env')


def get_connection():
    """Create database connection from environment variables."""
    return psycopg2.connect(
        host=os.getenv('DB_HOST', 'localhost'),
        port=os.getenv('DB_PORT', '5432'),
        dbname=os.getenv('DB_NAME', 'argus'),
        user=os.getenv('DB_USER', 'argus'),
        password=os.getenv('DB_PASSWORD', 'argus_dev_password')
    )


def run_sql_file(conn, filepath: Path, description: str = None):
    """Execute a SQL file."""
    desc = description or filepath.name
    print(f"   → {desc}")
    
    sql = filepath.read_text()
    with conn.cursor() as cur:
        cur.execute(sql)
    conn.commit()


def reset_database(conn):
    """Drop all tables (careful!)."""
    print("⚠️  Resetting database (dropping all tables)...")
    
    # Drop in reverse dependency order
    tables = [
        'decisions', 'responses', 'runs',
        'messages',
        'tasks',
        'related_scopes', 'related_spheres', 'scope_sphere_relations',
        'scope_members', 'scopes',
        'sphere_members', 'spheres',
        'user_email_accounts', 'users'
    ]
    
    with conn.cursor() as cur:
        # Drop views first
        cur.execute("""
            SELECT viewname FROM pg_views 
            WHERE schemaname = 'public'
        """)
        views = cur.fetchall()
        for (view,) in views:
            cur.execute(f'DROP VIEW IF EXISTS {view} CASCADE')
            print(f"   Dropped view: {view}")
        
        # Drop tables
        for table in tables:
            cur.execute(f'DROP TABLE IF EXISTS {table} CASCADE')
            print(f"   Dropped: {table}")
    
    conn.commit()
    print("✓ Database reset complete\n")


def main():
    parser = argparse.ArgumentParser(description='Initialize Argus database')
    parser.add_argument('--reset', action='store_true', help='Drop and recreate all tables')
    parser.add_argument('--migrations-only', action='store_true', help='Run migrations only (no seeds)')
    parser.add_argument('--seeds-only', action='store_true', help='Run seeds only (no migrations)')
    args = parser.parse_args()
    
    db_dir = Path(__file__).parent.parent
    migrations_dir = db_dir / 'migrations'
    seeds_dir = db_dir / 'seeds'
    
    print("🗄️  Initializing Argus database...")
    print(f"   Host: {os.getenv('DB_HOST', 'localhost')}:{os.getenv('DB_PORT', '5432')}")
    print(f"   Database: {os.getenv('DB_NAME', 'argus')}")
    print()
    
    try:
        conn = get_connection()
        print("✓ Connected to PostgreSQL\n")
        
        if args.reset:
            reset_database(conn)
        
        if not args.seeds_only:
            print("📦 Running migrations...")
            for sql_file in sorted(migrations_dir.glob('*.sql')):
                run_sql_file(conn, sql_file)
            print("✓ Migrations complete\n")
        
        if not args.migrations_only:
            print("🌱 Running seeds...")
            for sql_file in sorted(seeds_dir.glob('*.sql')):
                run_sql_file(conn, sql_file)
            print("✓ Seeds complete\n")
        
        conn.close()
        print("🎉 Database initialized successfully!")
        
    except psycopg2.OperationalError as e:
        print(f"❌ Connection failed: {e}")
        print("\nMake sure PostgreSQL is running:")
        print("   docker-compose up -d")
        sys.exit(1)
    except Exception as e:
        print(f"❌ Error: {e}")
        sys.exit(1)


if __name__ == '__main__':
    main()
