"""Near real-time hard-delete sync: Mongo change stream -> PostgreSQL delete.

Preview: python delete_listener.py --env uat
Delete:  python delete_listener.py --env uat --apply
Replay:  python delete_listener.py --env uat --since-minutes 360   (preview past deletes)

Long-running process (systemd service on the server). It watches the Mongo
database's change stream for delete events and removes the matching PG rows
within seconds, instead of waiting for the nightly delete_reconciliation.py.

Mongo is only read: the change stream is a read (aggregate $changeStream),
plus a find on _id to confirm the document is really gone. The built-in
`read` role is enough; nothing is ever written to Mongo. Requires a replica
set or Atlas (standalone mongod has no change streams).

PostgreSQL deletes reuse delete_reconciliation: same table mapping, same
parent/child plan (plan_table), same archive into deleted_records_archive,
same table locks. Only ids confirmed missing in Mongo (checked twice) are
deleted, so a stray event can never remove a live row.

Default is preview: it logs which PG rows would be deleted and writes nothing
anywhere (no archive table, no resume token). With --apply the resume token
is saved in .sync_state/ after each committed batch, so a restart continues
where it stopped. If the listener was down longer than the Mongo oplog
window, the token is lost: it logs an error and restarts from now; the
nightly reconciliation stays scheduled as the safety net for such gaps and
for the rare case where a fetching run read a document just before it was
deleted and wrote it back just after. Analytics pick up the change at the
fetching runner's next refresh.
"""

import argparse
import json
import logging
import os
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT_ROOT))

from bson import Timestamp, json_util
from dotenv import load_dotenv
import psycopg2
from psycopg2 import sql
from pymongo import MongoClient, ReadPreference
from pymongo.errors import OperationFailure, PyMongoError

from delete_reconciliation import (
    _archive_and_delete, _ensure_archive_table, _missing_ids, _relation,
    plan_table, select_reconciliation_tables,
)

logger = logging.getLogger("delete_listener")
STATE_DIR = PROJECT_ROOT / ".sync_state"
CHANGE_STREAM_HISTORY_LOST = 286
WATCHED_OPERATIONS = ["delete", "drop", "rename", "dropDatabase", "invalidate"]


class DeleteListener:
    def __init__(self, name, mongo_uri, mongo_db_name, pg_params, *, dry_run=True,
                 flush_seconds=5, max_pending=500, plan_refresh_seconds=1800, since_minutes=None):
        self.name = name
        self.mongo_uri = mongo_uri
        self.mongo_db_name = mongo_db_name
        self.pg_params = pg_params
        self.dry_run = dry_run
        self.flush_seconds = flush_seconds
        self.max_pending = max_pending
        self.plan_refresh_seconds = plan_refresh_seconds
        self.since_minutes = since_minutes
        self.state_file = STATE_DIR / f"delete_listener_{name}.json"
        self.pg_conn = None
        self.mongo_db = None
        self.plans = {}            # collection_name -> (table, children)
        self.plans_loaded_at = 0
        self.pending = {}          # collection_name -> set(ids)
        self.pending_since = None
        self.stats = {"events": 0, "deleted": 0, "would_delete": 0, "not_in_pg": 0}

    # ---------- resume token (apply mode only) ----------
    def load_token(self):
        if self.dry_run or not self.state_file.exists():
            return None
        try:
            return json_util.loads(self.state_file.read_text())["resume_token"]
        except (ValueError, KeyError, OSError):
            logger.warning("Unreadable resume token %s; starting from now", self.state_file)
            return None

    def save_token(self, token):
        if self.dry_run or token is None:
            return
        STATE_DIR.mkdir(exist_ok=True)
        tmp = self.state_file.with_suffix(".tmp")
        tmp.write_text(json_util.dumps({"resume_token": token, "saved_at": time.time()}))
        os.replace(tmp, self.state_file)

    def clear_token(self):
        if not self.dry_run and self.state_file.exists():
            self.state_file.unlink()

    # ---------- connections ----------
    def pg(self):
        if self.pg_conn is None or self.pg_conn.closed:
            self.pg_conn = psycopg2.connect(connect_timeout=10, **self.pg_params)
        return self.pg_conn

    def load_plans(self):
        """collection -> (table, children), via the nightly job's own selection."""
        import common_sync as cs

        collection_map, ambiguous = {}, set()
        for collection in self.mongo_db.list_collection_names():
            key = collection.lower().replace("_", "")
            if key in collection_map:
                ambiguous.add(key)
            collection_map[key] = collection
        for key in ambiguous:
            logger.warning("Ambiguous normalized collection name %s; its table is skipped", key)
            del collection_map[key]
        conn = self.pg()
        plans = {}
        with conn:
            with conn.cursor() as cursor:
                tables = select_reconciliation_tables(
                    conn, collection_map, cs.get_tables_list(conn, exclude_tables=cs.EXCLUDE_TABLES))
                for table in tables:
                    try:
                        collection_name, children = plan_table(cursor, table, collection_map)
                    except ValueError as e:
                        logger.warning("[%s] Not watched: %s", table, e)
                        continue
                    if collection_name in plans:
                        logger.warning("[%s] Not watched: collection %s already maps to %s",
                                       table, collection_name, plans[collection_name][0])
                        continue
                    plans[collection_name] = (table, children)
        self.plans = plans
        self.plans_loaded_at = time.monotonic()
        logger.info("%s: watching deletes on %d collections: %s",
                    self.name, len(plans), ", ".join(f"{c}->{t}" for c, (t, _) in sorted(plans.items())))

    # ---------- event handling ----------
    def handle(self, change):
        op = change["operationType"]
        coll = change.get("ns", {}).get("coll")
        if op != "delete":
            # Collection drop/rename or database drop: never mass-delete PG
            # from a stream event; the nightly reconciliation handles it.
            logger.warning("%s: Mongo %s on %s ignored (left to nightly reconciliation)",
                           self.name, op, coll or self.mongo_db_name)
            return
        self.stats["events"] += 1
        if coll not in self.plans:
            logger.debug("Delete on unmapped collection %s ignored", coll)
            return
        doc_id = change["documentKey"]["_id"]
        lag = time.time() - change["clusterTime"].time if "clusterTime" in change else 0
        logger.info("%s: Mongo delete %s._id=%s (lag %.1fs)", self.name, coll, doc_id, lag)
        self.pending.setdefault(coll, set()).add(str(doc_id))
        if self.pending_since is None:
            self.pending_since = time.monotonic()

    def should_flush(self):
        if not self.pending:
            return False
        count = sum(len(ids) for ids in self.pending.values())
        return count >= self.max_pending or time.monotonic() - self.pending_since >= self.flush_seconds

    def flush(self):
        """Delete pending ids in PG; one transaction per table. Raises on failure
        (pending stays, so the batch is retried and the token is not advanced)."""
        conn = self.pg()
        for coll in sorted(self.pending):
            ids = sorted(self.pending[coll])
            table, children = self.plans[coll]
            collection = self.mongo_db[coll].with_options(read_preference=ReadPreference.PRIMARY)
            deleted = 0
            with conn:
                with conn.cursor() as cursor:
                    cursor.execute("SET LOCAL lock_timeout = '5s'")
                    cursor.execute("SET LOCAL statement_timeout = '30s'")
                    if not self.dry_run:
                        for target in sorted({table, *(child for child, _ in children)}):
                            cursor.execute(sql.SQL("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE")
                                           .format(_relation(target)))
                    cursor.execute(sql.SQL("SELECT id FROM {} WHERE id = ANY(%s)")
                                   .format(_relation(table)), (ids,))
                    in_pg = [row[0] for row in cursor.fetchall()]
                    missing = _missing_ids(collection, in_pg) if in_pg else []
                    if missing:
                        missing = _missing_ids(collection, missing)
                    if missing and not self.dry_run:
                        _ensure_archive_table(cursor)
                        deleted = _archive_and_delete(cursor, table, children, missing, self.name)
            self.stats["not_in_pg"] += len(ids) - len(in_pg)
            if self.dry_run:
                self.stats["would_delete"] += len(missing)
            self.stats["deleted"] += deleted
            back_in_mongo = sorted(set(in_pg) - set(missing))
            logger.info("%s: [%s] %s events=%d in_pg=%d %s=%d children=%s%s ids=%s",
                        self.name, table, "DRY RUN" if self.dry_run else "APPLY",
                        len(ids), len(in_pg), "would_delete" if self.dry_run else "deleted",
                        len(missing) if self.dry_run else deleted,
                        [child for child, _ in children] or "-",
                        f" still_in_mongo={back_in_mongo}" if back_in_mongo else "",
                        missing[:10])
            del self.pending[coll]
        self.pending_since = None

    # ---------- main loop ----------
    def run_stream(self):
        token = self.load_token()
        start_at = None
        if self.since_minutes:
            # One-off replay from the oplog (first connect only); overrides the token.
            token, start_at = None, Timestamp(int(time.time() - self.since_minutes * 60), 0)
            self.since_minutes = None
        logger.info("%s: opening change stream (%s, %s)", self.name,
                    f"replay from {time.ctime(start_at.time)}" if start_at
                    else "resume from saved token" if token else "starting from now",
                    "DRY RUN - nothing is written" if self.dry_run else "APPLY")
        pipeline = [{"$match": {"operationType": {"$in": WATCHED_OPERATIONS}}}]
        with self.mongo_db.watch(pipeline, resume_after=token, start_at_operation_time=start_at,
                                 max_await_time_ms=1000) as stream:
            last_stats = time.monotonic()
            while stream.alive:
                change = stream.try_next()
                if change is not None:
                    self.handle(change)
                if self.should_flush() or (change is None and self.pending):
                    self.flush()
                if not self.pending:
                    # Everything up to here is applied; also advances on idle
                    # streams so the token never falls out of the oplog window.
                    self.save_token(stream.resume_token)
                if time.monotonic() - self.plans_loaded_at >= self.plan_refresh_seconds and not self.pending:
                    self.load_plans()
                if time.monotonic() - last_stats >= 600:
                    logger.info("%s: alive, stats=%s", self.name, self.stats)
                    last_stats = time.monotonic()

    def run_forever(self):
        backoff = 5
        while True:
            try:
                with MongoClient(self.mongo_uri, serverSelectionTimeoutMS=10000,
                                 connectTimeoutMS=10000) as client:
                    self.mongo_db = client[self.mongo_db_name]
                    self.load_plans()
                    self.run_stream()
                    backoff = 5
            except KeyboardInterrupt:
                logger.info("%s: stopped, stats=%s", self.name, self.stats)
                return
            except OperationFailure as e:
                if e.code == CHANGE_STREAM_HISTORY_LOST:
                    logger.error("%s: resume token is older than the oplog; deletes in the gap are "
                                 "left to nightly reconciliation. Restarting from now.", self.name)
                    self.clear_token()
                    self.pending.clear()
                    self.pending_since = None
                    continue
                if e.code == 40573 or "replica set" in str(e).lower():
                    raise RuntimeError("Change streams need a replica set / Atlas Mongo") from e
                logger.exception("%s: Mongo error; retrying in %ss", self.name, backoff)
            except (PyMongoError, psycopg2.Error):
                logger.exception("%s: connection error; retrying in %ss (pending kept)",
                                 self.name, backoff)
                if self.pg_conn is not None and not self.pg_conn.closed:
                    try:
                        self.pg_conn.rollback()
                    except psycopg2.Error:
                        self.pg_conn.close()
            time.sleep(backoff)
            backoff = min(backoff * 2, 300)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--env", choices=("uat", "saas"), required=True)
    parser.add_argument("--apply", action="store_true", help="Archive and delete in PG (default: preview only)")
    parser.add_argument("--flush-seconds", type=float, default=5)
    parser.add_argument("--since-minutes", type=float,
                        help="Replay deletes from this many minutes ago (oplog window permitting)")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()
    load_dotenv(PROJECT_ROOT / ".env")
    import common_sync  # noqa: F401  (configures logging like the other jobs)
    logging.getLogger().setLevel(logging.DEBUG if args.verbose else logging.INFO)
    logging.getLogger("pymongo").setLevel(logging.WARNING)
    suffix = args.env.upper()
    mongo_uri, mongo_db = os.getenv(f"MONGO_URI_{suffix}"), os.getenv(f"MONGO_DB_{suffix}")
    pg_database = os.getenv(f"PG_DATABASE_{suffix}")
    if not mongo_uri or not mongo_db or not pg_database:
        parser.error(f"MONGO_URI_{suffix}, MONGO_DB_{suffix} and PG_DATABASE_{suffix} are required")
    DeleteListener(
        args.env, mongo_uri, mongo_db,
        dict(host=os.getenv(f"PG_HOST_{suffix}", "localhost"),
             port=os.getenv(f"PG_PORT_{suffix}", "5432"), database=pg_database,
             user=os.getenv(f"PG_USER_{suffix}", "postgres"),
             password=os.getenv(f"PG_PASSWORD_{suffix}")),
        dry_run=not args.apply, flush_seconds=args.flush_seconds,
        since_minutes=args.since_minutes,
    ).run_forever()


if __name__ == "__main__":
    main()
