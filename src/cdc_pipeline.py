import psycopg2
from psycopg2.extras import LogicalReplicationConnection, execute_values, DictCursor
import re

SOURCE_DSN = "postgresql://postgres:secretpassword@localhost:5432/source_db"
TARGET_DSN = "postgresql://postgres:secretpassword@localhost:5433/target_db"
REPLICATION_DSN = SOURCE_DSN + "?replication=database"

SLOT_NAME = "cdc_slot"

merchants_cache = {}

ALLOWED_TX_COLS = {
    'transaction_id', 'merchant_id', 'channel', 'card_bin', 'amount',
    'fee_amount', 'status', 'merchant_province', 'merchant_risk_level',
    'created_at', 'updated_at'
}

def mask_phone(val):
    if not val or val == 'null':
        return None
    digits = ''.join(filter(str.isdigit, str(val)))
    return "*" * (len(digits) - 4) + digits[-4:] if len(digits) > 4 else val

def mask_national_id(val):
    return mask_phone(val)

def rebuild_marts(cur_tgt):
    print("Building Gold/Mart tables from Silver layer (fact_transactions)...")
    cur_tgt.execute("""
        TRUNCATE TABLE analytics.mart_daily_kpi, analytics.mart_monthly_merchant, analytics.mart_daily_mcc_fee;

        INSERT INTO analytics.mart_daily_kpi
            (tx_date, channel, merchant_province, merchant_risk_level,
             total_tx_count, success_tx_count, success_amount, total_fee_amount)
        SELECT
            created_at::date,
            COALESCE(channel, 'UNKNOWN'),
            COALESCE(merchant_province, 'UNKNOWN'),
            COALESCE(merchant_risk_level, 'UNKNOWN'),
            COUNT(*),
            COUNT(*) FILTER (WHERE status = 'SUCCESS'),
            COALESCE(SUM(amount) FILTER (WHERE status = 'SUCCESS'), 0),
            COALESCE(SUM(fee_amount), 0)
        FROM analytics.fact_transactions
        GROUP BY 1, 2, 3, 4;

        INSERT INTO analytics.mart_monthly_merchant
            (tx_month, merchant_id, channel, merchant_province,
             success_tx_count, success_amount)
        SELECT
            DATE_TRUNC('month', created_at)::date,
            merchant_id,
            COALESCE(channel, 'UNKNOWN'),
            COALESCE(merchant_province, 'UNKNOWN'),
            COUNT(*),
            COALESCE(SUM(amount), 0)
        FROM analytics.fact_transactions
        WHERE status = 'SUCCESS'
        GROUP BY 1, 2, 3, 4;

        INSERT INTO analytics.mart_daily_mcc_fee
            (tx_date, channel, merchant_province, mcc, total_fee_amount)
        SELECT
            t.created_at::date,
            COALESCE(t.channel, 'UNKNOWN'),
            COALESCE(t.merchant_province, 'UNKNOWN'),
            COALESCE(m.mcc, '0000'),
            COALESCE(SUM(t.fee_amount), 0)
        FROM analytics.fact_transactions t
        LEFT JOIN analytics.dim_merchants m ON t.merchant_id = m.merchant_id
        GROUP BY 1, 2, 3, 4;

        ANALYZE analytics.mart_daily_kpi;
        ANALYZE analytics.mart_monthly_merchant;
        ANALYZE analytics.mart_daily_mcc_fee;
    """)
    print("Gold/Mart tables built successfully!")

def update_marts_incremental(cur_tgt, created_at, merchant_id, channel, province, risk_level, mcc, status, amount, fee_amount, sign):
    """
    Incremental delta update for Mart tables.
    sign = +1 for adding a row, sign = -1 for reversing an old/deleted row.
    """
    ch = channel or 'UNKNOWN'
    prov = province or 'UNKNOWN'
    risk = risk_level or 'UNKNOWN'
    mcc_val = mcc or '0000'
    amt = int(amount or 0)
    fee = int(fee_amount or 0)
    is_success = 1 if status == 'SUCCESS' else 0

    d_total = sign * 1
    d_succ = sign * is_success
    d_amt = sign * (amt if is_success else 0)
    d_fee = sign * fee

    cur_tgt.execute("""
        INSERT INTO analytics.mart_daily_kpi
            (tx_date, channel, merchant_province, merchant_risk_level,
             total_tx_count, success_tx_count, success_amount, total_fee_amount)
        VALUES ((%s::timestamptz)::date, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (tx_date, channel, merchant_province, merchant_risk_level)
        DO UPDATE SET
            total_tx_count   = analytics.mart_daily_kpi.total_tx_count + EXCLUDED.total_tx_count,
            success_tx_count = analytics.mart_daily_kpi.success_tx_count + EXCLUDED.success_tx_count,
            success_amount   = analytics.mart_daily_kpi.success_amount + EXCLUDED.success_amount,
            total_fee_amount = analytics.mart_daily_kpi.total_fee_amount + EXCLUDED.total_fee_amount;
    """, (created_at, ch, prov, risk, d_total, d_succ, d_amt, d_fee))

    if d_succ != 0 or d_amt != 0:
        cur_tgt.execute("""
            INSERT INTO analytics.mart_monthly_merchant
                (tx_month, merchant_id, channel, merchant_province,
                 success_tx_count, success_amount)
            VALUES (DATE_TRUNC('month', %s::timestamptz)::date, %s, %s, %s, %s, %s)
            ON CONFLICT (tx_month, merchant_id, channel, merchant_province)
            DO UPDATE SET
                success_tx_count = analytics.mart_monthly_merchant.success_tx_count + EXCLUDED.success_tx_count,
                success_amount   = analytics.mart_monthly_merchant.success_amount + EXCLUDED.success_amount;
        """, (created_at, merchant_id, ch, prov, d_succ, d_amt))

    cur_tgt.execute("""
        INSERT INTO analytics.mart_daily_mcc_fee
            (tx_date, channel, merchant_province, mcc, total_fee_amount)
        VALUES ((%s::timestamptz)::date, %s, %s, %s, %s)
        ON CONFLICT (tx_date, channel, merchant_province, mcc)
        DO UPDATE SET
            total_fee_amount = analytics.mart_daily_mcc_fee.total_fee_amount + EXCLUDED.total_fee_amount;
    """, (created_at, ch, prov, mcc_val, d_fee))

def run_initial_snapshot():
    print("Starting Initial Snapshot check...")
    conn_src = psycopg2.connect(SOURCE_DSN)
    conn_tgt = psycopg2.connect(TARGET_DSN)
    conn_tgt.autocommit = False

    cur_src = conn_src.cursor(cursor_factory=DictCursor)
    cur_tgt = conn_tgt.cursor()

    print("Loading Merchants into Cache & Dim table...")
    cur_src.execute("SELECT * FROM core.merchants;")
    merchants = cur_src.fetchall()

    tgt_merchants = []
    for m in merchants:
        merchants_cache[m['merchant_id']] = {
            'province': m['province'],
            'risk_level': m['risk_level'],
            'mcc': m['mcc']
        }
        tgt_merchants.append((
            m['merchant_id'], m['name'], m['mcc'], m['province'], m['risk_level'],
            mask_national_id(m['owner_national_id']), mask_phone(m['owner_mobile']), m['updated_at']
        ))

    execute_values(cur_tgt, """
        INSERT INTO analytics.dim_merchants
        (merchant_id, name, mcc, province, risk_level, owner_national_id, owner_mobile, updated_at)
        VALUES %s ON CONFLICT (merchant_id) DO NOTHING;
    """, tgt_merchants)
    conn_tgt.commit()

    cur_tgt.execute("SELECT EXISTS (SELECT 1 FROM analytics.fact_transactions LIMIT 1);")
    fact_exists = cur_tgt.fetchone()[0]

    if not fact_exists:
        print("Snapshotting Transactions (Batch processing 5M records)...")
        cur_src.execute("SELECT * FROM core.transactions;")

        batch_size = 50000
        while True:
            tx_batch = cur_src.fetchmany(batch_size)
            if not tx_batch:
                break

            tgt_tx = []
            for tx in tx_batch:
                m_id = tx['merchant_id']
                m_info = merchants_cache.get(m_id, {'province': None, 'risk_level': None, 'mcc': None})
                tgt_tx.append((
                    tx['transaction_id'], tx['merchant_id'], tx['channel'], tx['card_bin'],
                    tx['amount'], tx['fee_amount'], tx['status'],
                    m_info['province'], m_info['risk_level'],
                    tx['created_at'], tx['updated_at']
                ))

            execute_values(cur_tgt, """
                INSERT INTO analytics.fact_transactions
                (transaction_id, merchant_id, channel, card_bin, amount, fee_amount, status,
                 merchant_province, merchant_risk_level, created_at, updated_at)
                VALUES %s ON CONFLICT (transaction_id) DO NOTHING;
            """, tgt_tx)
            conn_tgt.commit()
            print(f"Processed batch of {len(tgt_tx)} transactions...")
    else:
        print("fact_transactions already populated; skipping 5M batch copy.")

    cur_tgt.execute("SELECT EXISTS (SELECT 1 FROM analytics.mart_daily_kpi LIMIT 1);")
    mart_exists = cur_tgt.fetchone()[0]
    if not mart_exists:
        rebuild_marts(cur_tgt)
        conn_tgt.commit()
    else:
        print("Mart tables already populated.")

    conn_src.close()
    conn_tgt.close()
    print("Initial Snapshot Completed!")

def parse_logical_message(msg_payload):
    match = re.match(r"table (.+?)\.(.+?): (INSERT|UPDATE|DELETE): (.*)", msg_payload)
    if not match:
        return None

    schema, table, op, cols_str = match.groups()
    data = {}
    col_matches = re.finditer(r"(\w+)\[.*?\]:(?:'(.*?)'|([^ ]+))", cols_str)
    for m in col_matches:
        val = m.group(2) if m.group(2) is not None else m.group(3)
        data[m.group(1)] = None if val == 'null' else val

    return {'schema': schema, 'table': table, 'op': op, 'data': data}

def consume_cdc():
    print("Starting CDC Consumer (Listening for real-time changes)...")
    conn_rep = psycopg2.connect(REPLICATION_DSN, connection_factory=LogicalReplicationConnection)
    cur_rep = conn_rep.cursor()

    conn_tgt = psycopg2.connect(TARGET_DSN)
    conn_tgt.autocommit = False
    cur_tgt = conn_tgt.cursor()

    try:
        cur_rep.create_replication_slot(SLOT_NAME, output_plugin='test_decoding')
        print(f"Created replication slot: {SLOT_NAME}")
    except psycopg2.errors.DuplicateObject:
        print(f"Replication slot {SLOT_NAME} already exists.")

    run_initial_snapshot()

    def process_msg(msg):
        parsed = parse_logical_message(msg.payload)
        if not parsed or parsed['schema'] != 'core':
            msg.cursor.send_feedback(flush_lsn=msg.data_start)
            return

        op = parsed['op']
        table = parsed['table']
        data = parsed['data']

        try:
            if table == 'merchants':
                m_id = data.get('merchant_id')
                if op in ('INSERT', 'UPDATE') and m_id:
                    merchants_cache[int(m_id)] = {
                        'province': data.get('province'),
                        'risk_level': data.get('risk_level'),
                        'mcc': data.get('mcc')
                    }
                    cur_tgt.execute("""
                        INSERT INTO analytics.dim_merchants
                        (merchant_id, name, mcc, province, risk_level, owner_national_id, owner_mobile, updated_at)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (merchant_id) DO UPDATE SET
                            name=EXCLUDED.name, mcc=EXCLUDED.mcc, province=EXCLUDED.province,
                            risk_level=EXCLUDED.risk_level,
                            owner_national_id=EXCLUDED.owner_national_id,
                            owner_mobile=EXCLUDED.owner_mobile,
                            updated_at=EXCLUDED.updated_at
                    """, (
                        m_id, data.get('name'), data.get('mcc'), data.get('province'), data.get('risk_level'),
                        mask_national_id(data.get('owner_national_id')), mask_phone(data.get('owner_mobile')), data.get('updated_at')
                    ))
                elif op == 'DELETE' and m_id:
                    cur_tgt.execute("DELETE FROM analytics.dim_merchants WHERE merchant_id = %s", (m_id,))

            elif table == 'transactions':
                t_id = data.get('transaction_id')
                if t_id:
                    cur_tgt.execute("""
                        SELECT t.created_at, t.merchant_id, t.channel, t.merchant_province,
                               t.merchant_risk_level, m.mcc, t.status, t.amount, t.fee_amount
                        FROM analytics.fact_transactions t
                        LEFT JOIN analytics.dim_merchants m ON t.merchant_id = m.merchant_id
                        WHERE t.transaction_id = %s
                    """, (t_id,))
                    old_row = cur_tgt.fetchone()

                    if op in ('INSERT', 'UPDATE'):
                        m_id = int(data.get('merchant_id', 0))
                        m_info = merchants_cache.get(m_id, {'province': None, 'risk_level': None, 'mcc': None})

                        if old_row:
                            update_marts_incremental(cur_tgt, *old_row, sign=-1)
                            data['merchant_province'] = old_row[3]
                            data['merchant_risk_level'] = old_row[4]
                        else:
                            data['merchant_province'] = m_info['province']
                            data['merchant_risk_level'] = m_info['risk_level']

                        clean_data = {k: v for k, v in data.items() if k in ALLOWED_TX_COLS}
                        cols = list(clean_data.keys())
                        vals = list(clean_data.values())
                        placeholders = ', '.join(['%s'] * len(cols))
                        updates = ', '.join([
                            f"{c}=EXCLUDED.{c}" for c in cols
                            if c not in ('transaction_id', 'merchant_province', 'merchant_risk_level')
                        ])

                        cur_tgt.execute(f"""
                            INSERT INTO analytics.fact_transactions ({', '.join(cols)})
                            VALUES ({placeholders})
                            ON CONFLICT (transaction_id) DO UPDATE SET {updates}
                        """, vals)

                        update_marts_incremental(
                            cur_tgt,
                            clean_data.get('created_at'), m_id, clean_data.get('channel'),
                            clean_data.get('merchant_province'), clean_data.get('merchant_risk_level'),
                            m_info.get('mcc'), clean_data.get('status'),
                            clean_data.get('amount'), clean_data.get('fee_amount'),
                            sign=+1
                        )
                        print(f"Applied {op} to transaction {t_id} (+ incremental Marts)")

                    elif op == 'DELETE':
                        if old_row:
                            update_marts_incremental(cur_tgt, *old_row, sign=-1)
                        cur_tgt.execute("DELETE FROM analytics.fact_transactions WHERE transaction_id = %s", (t_id,))
                        print(f"Applied HARD DELETE to transaction {t_id} (+ incremental Marts)")

            conn_tgt.commit()

        except Exception as e:
            conn_tgt.rollback()
            print(f"Error processing CDC event (rolled back): {e}")

        msg.cursor.send_feedback(flush_lsn=msg.data_start)

    print("Starting replication stream. Press Ctrl+C to stop.")
    cur_rep.start_replication(slot_name=SLOT_NAME, decode=True)
    try:
        cur_rep.consume_stream(process_msg)
    except KeyboardInterrupt:
        print("Stopping CDC...")
        cur_rep.close()
        conn_rep.close()
        conn_tgt.close()

if __name__ == '__main__':
    consume_cdc()