import sqlite3
import json
import os
from pathlib import Path

DB_PATH = Path("manatuabon.db")
JSON_PATH = Path("memory.json")

def init_db(db_path: str | Path = DB_PATH):
    db_path = Path(db_path)
    print(f"Initializing SQL Database at {db_path}...")
    conn = sqlite3.connect(str(db_path))
    c = conn.cursor()

    # 2. Memories Table (For autonomous agent observations)
    c.execute('''
        CREATE TABLE IF NOT EXISTS memories (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT,
            content TEXT,
            concept_tags TEXT,
            significance INTEGER DEFAULT 1,
            domain_tags TEXT
        )
    ''')

    # 3. Simulations Table (For the Colab execution queue)
    c.execute('''
        CREATE TABLE IF NOT EXISTS simulations (
            id TEXT PRIMARY KEY,
            queued_at TEXT,
            parameters TEXT,
            status TEXT
        )
    ''')

    # 4. Metadata Table (For Danny's persona mapping, journey, and stats)
    c.execute('''
        CREATE TABLE IF NOT EXISTS metadata (
            key TEXT PRIMARY KEY,
            value TEXT
        )
    ''')

    # 6. Ingestion Dead Letter Queue (files that repeatedly fail parsing)
    c.execute('''
        CREATE TABLE IF NOT EXISTS dead_letters (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            filename TEXT NOT NULL,
            error TEXT,
            attempts INTEGER NOT NULL DEFAULT 1,
            first_seen TEXT NOT NULL,
            last_seen TEXT NOT NULL
        )
    ''')
    
    # 8. High-Energy Transients (Phase 19)
    c.execute('''
        CREATE TABLE IF NOT EXISTS transients (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            source TEXT NOT NULL,           -- 'Swift/BAT', 'Fermi/LAT', 'MAXI/GSC'
            target TEXT NOT NULL,           -- 'Sgr A*', 'Sgr B2', etc.
            flux REAL,
            error REAL,
            energy_band TEXT,               -- e.g., '15-50 keV'
            timestamp TEXT NOT NULL
        )
    ''')

    # 10. Persistent chat history for the journal UI
    c.execute('''
        CREATE TABLE IF NOT EXISTS chat_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT,
            timestamp TEXT NOT NULL,
            role TEXT NOT NULL,
            content TEXT NOT NULL,
            metadata TEXT
        )
    ''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS chat_sessions (
            session_id TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL,
            archived_at TEXT,
            message_count INTEGER NOT NULL DEFAULT 0,
            summary_id INTEGER,
            rollover_reason TEXT
        )
    ''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS chat_session_summaries (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT NOT NULL,
            created_at TEXT NOT NULL,
            first_message_at TEXT,
            last_message_at TEXT,
            message_count INTEGER NOT NULL,
            summary TEXT NOT NULL,
            metadata TEXT
        )
    ''')

    c.execute('''
        CREATE INDEX IF NOT EXISTS idx_chat_history_session
        ON chat_history (session_id, id)
    ''')

    c.execute('''
        CREATE INDEX IF NOT EXISTS idx_chat_sessions_status
        ON chat_sessions (status, created_at)
    ''')

    # 11. MAST queue for JWST/HST archive jobs
    c.execute('''
        CREATE TABLE IF NOT EXISTS mast_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            target_name TEXT NOT NULL,
            queued_at TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            attempts INTEGER NOT NULL DEFAULT 0,
            last_run TEXT
        )
    ''')

    # 12. Radio queue for ALMA/SETI work
    c.execute('''
        CREATE TABLE IF NOT EXISTS radio_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            target_name TEXT NOT NULL,
            target_type TEXT NOT NULL,
            queued_at TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending'
        )
    ''')

    c.execute("UPDATE mast_queue SET status='running' WHERE status='processing'")
    c.execute("UPDATE mast_queue SET status='done' WHERE status='completed'")
    c.execute("UPDATE radio_queue SET status='done' WHERE status='completed'")
    c.execute("UPDATE simulations SET status='done' WHERE status='completed'")
    c.execute("UPDATE simulations SET status='running' WHERE status='processing'")

    # Align radio_queue schema with mast_queue (add retry columns)
    radio_cols = {row[1] for row in c.execute("PRAGMA table_info(radio_queue)").fetchall()}
    if "attempts" not in radio_cols:
        c.execute("ALTER TABLE radio_queue ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0")
    if "last_run" not in radio_cols:
        c.execute("ALTER TABLE radio_queue ADD COLUMN last_run TEXT")

    # Align simulations schema (add retry columns)
    sim_cols = {row[1] for row in c.execute("PRAGMA table_info(simulations)").fetchall()}
    if "attempts" not in sim_cols:
        c.execute("ALTER TABLE simulations ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0")
    if "last_run" not in sim_cols:
        c.execute("ALTER TABLE simulations ADD COLUMN last_run TEXT")

    chat_columns = {row[1] for row in c.execute("PRAGMA table_info(chat_history)").fetchall()}
    if "session_id" not in chat_columns:
        c.execute("ALTER TABLE chat_history ADD COLUMN session_id TEXT")
    if "metadata" not in chat_columns:
        c.execute("ALTER TABLE chat_history ADD COLUMN metadata TEXT")

    memory_columns = {row[1] for row in c.execute("PRAGMA table_info(memories)").fetchall()}
    memory_migrations = {
        "domain_tags": "ALTER TABLE memories ADD COLUMN domain_tags TEXT",
        "source_trust": "ALTER TABLE memories ADD COLUMN source_trust REAL DEFAULT 0.30",
        "details": "ALTER TABLE memories ADD COLUMN details TEXT",
    }
    for column_name, migration_sql in memory_migrations.items():
        if column_name not in memory_columns:
            c.execute(migration_sql)

    conn.commit()
    return conn

def migrate_data(conn, json_path: str | Path = JSON_PATH):
    json_path = Path(json_path)
    if not json_path.exists():
        print(f"No {json_path} found to migrate.")
        return

    print("Migrating historic data from JSON to SQL...")
    with open(json_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    c = conn.cursor()

    # Migrate Metadata
    for key in ["identity", "journey", "manatuabon_stats"]:
        if key in data:
            c.execute('INSERT OR REPLACE INTO metadata (key, value) VALUES (?, ?)', 
                      (key, json.dumps(data[key], ensure_ascii=False)))

    # Migrate Agent Memories
    memories = data.get("agent_memories", [])
    for m in memories:
        c.execute('''
            INSERT INTO memories (timestamp, content, concept_tags)
            VALUES (?, ?, ?)
        ''', (
            m.get("timestamp"), m.get("content"), json.dumps(m.get("concept_tags", []))
        ))
        
    # Migrate Simulation Queue
    # simulation_queue entries may be plain strings (legacy) or dicts (structured)
    sims = data.get("simulation_queue", [])
    for s in sims:
        if isinstance(s, str):
            # Legacy format: bare string is the simulation name, no id/params yet
            c.execute('''
                INSERT OR IGNORE INTO simulations (id, queued_at, parameters, status)
                VALUES (?, ?, ?, ?)
            ''', (
                None, None, json.dumps({"name": s}), "pending"
            ))
        else:
            c.execute('''
                INSERT OR IGNORE INTO simulations (id, queued_at, parameters, status)
                VALUES (?, ?, ?, ?)
            ''', (
                s.get("sim_id"), s.get("requested_at"), json.dumps(s.get("parameters", {})), s.get("status", "pending")
            ))

    conn.commit()
    print("✅ Migration Complete! manatuabon.db is ready.")

def ensure_runtime_db(db_path: str | Path = DB_PATH, json_path: str | Path = JSON_PATH, migrate: bool = False):
    """Ensure runtime tables exist and optionally migrate legacy JSON data."""
    conn = init_db(db_path)
    if migrate:
        migrate_data(conn, json_path)
    return conn

if __name__ == "__main__":
    connection = ensure_runtime_db(migrate=True)
    connection.close()
