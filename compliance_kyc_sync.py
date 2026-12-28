"""Compliance / KYC module tables.

SAAS has all of them (sql/compliance_kyc_tables.sql, run on SAAS Postgres only);
UAT has only risk_profiles (ticket-3256).
Each table has the same name as its Mongo collection and is synced by the
generic sync_collection (camelCase -> snake_case, nested objects/arrays -> jsonb).

Tables are picked from Postgres by name prefix (every KYC / Risk collection is
kyc_* or risk_*), so a new table only needs its CREATE TABLE, no code change.
run_migration calls this for every environment; the standard table loop skips
these tables. A table that does not exist in an environment is not synced there.

One-time full (initial) sync of only these tables, SAAS:
    python compliance_kyc_sync.py
It takes the saas lock, so it cannot overlap a scheduled saas run, and it does
not run branches, other tables or the Postgres report refresh.
"""
import os
import logging

logger = logging.getLogger(__name__)

COMPLIANCE_KYC_PREFIXES = ("kyc_", "risk_")

# Filled by their own custom sync in common_sync (no Mongo collection of that name).
CUSTOM_SYNCED_TABLES = {"risk_settings"}


def is_compliance_kyc_table(table_name):
    return table_name.startswith(COMPLIANCE_KYC_PREFIXES)


def sync_compliance_kyc_tables(mongo_db, pg_conn, tables_list, mongo_collections_map,
                               default_cron_query, branch_to_org, org_to_branch):
    # Imported here: common_sync imports this module at load time.
    from common_sync import sync_collection

    for table_name in tables_list:
        if not is_compliance_kyc_table(table_name) or table_name in CUSTOM_SYNCED_TABLES:
            continue
        collection_name = mongo_collections_map.get(table_name.lower().replace("_", ""))
        if not collection_name:
            # e.g. risk_monitoring_cursors: the ERP creates it on first use.
            logger.info(f"  [{table_name}] Mongo collection not found, skipped.")
            continue
        # sync_collection rolls back and logs its own errors, so one table
        # cannot stop the rest.
        sync_collection(
            mongo_db, pg_conn,
            table_name, collection_name,
            default_cron_query, branch_to_org, org_to_branch,
        )


def run_initial_sync():
    """Full sync of every kyc_* / risk_* table from SAAS Mongo to SAAS Postgres."""
    import common_sync as sync
    from pymongo import MongoClient
    import psycopg2

    lock_file = sync.get_lock_file("saas")
    mongo_client = None
    pg_conn = None
    lock_acquired = False
    previous_initial_run = sync.INITIAL_RUN
    previous_instance = sync._CURRENT_INSTANCE

    sync._CURRENT_INSTANCE = "saas-kyc-initial"
    try:
        sync.acquire_lock(lock_file)
        lock_acquired = True

        mongo_client = MongoClient(
            os.getenv("MONGO_URI_SAAS"), datetime_conversion="DATETIME_AUTO",
            serverSelectionTimeoutMS=10000, connectTimeoutMS=10000, socketTimeoutMS=300000,
        )
        mongo_db = mongo_client[os.getenv("MONGO_DB_SAAS")]
        mongo_collections_map = {n.lower().replace("_", ""): n for n in mongo_db.list_collection_names()}

        pg_conn = psycopg2.connect(
            host=os.getenv("PG_HOST_SAAS", "localhost"),
            port=int(os.getenv("PG_PORT_SAAS", 5432)),
            database=os.getenv("PG_DATABASE_SAAS"),
            user=os.getenv("PG_USER_SAAS", "postgres"),
            password=os.getenv("PG_PASSWORD_SAAS"),
            connect_timeout=10,
        )

        tables_list = sync.get_tables_list(pg_conn, exclude_tables=sync.EXCLUDE_TABLES)
        kyc_tables = [t for t in tables_list if is_compliance_kyc_table(t)]
        if not kyc_tables:
            raise RuntimeError("No kyc_* / risk_* tables in SAAS Postgres; run sql/compliance_kyc_tables.sql first")

        branch_to_org, org_to_branch = sync.build_relationship_maps(pg_conn)

        # sync_collection reads the whole Mongo collection when INITIAL_RUN is set.
        sync.INITIAL_RUN = True
        logger.info(f"Starting compliance / KYC initial sync ({len(kyc_tables)} tables)...")
        sync_compliance_kyc_tables(mongo_db, pg_conn, kyc_tables, mongo_collections_map,
                                   {}, branch_to_org, org_to_branch)
        logger.info("Compliance / KYC initial sync finished.")
    finally:
        if pg_conn is not None:
            pg_conn.close()
        if mongo_client is not None:
            mongo_client.close()
        if lock_acquired:
            sync.release_lock(lock_file)
        sync.INITIAL_RUN = previous_initial_run
        sync._CURRENT_INSTANCE = previous_instance


if __name__ == "__main__":
    run_initial_sync()
