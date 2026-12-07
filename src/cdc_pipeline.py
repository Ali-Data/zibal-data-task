import psycopg2
from psycopg2.extras import LogicalReplicationConnection, execute_values
import re
import time

SOURCE_DSN = "postgresql://postgres:secretpassword@localhost:5432/source_db"
TARGET_DSN = "postgresql://postgres:secretpassword@localhost:5433/target_db"
# کانکشن مخصوص Logical Replication
REPLICATION_DSN = SOURCE_DSN + "?replication=database"

SLOT_NAME = "cdc_slot"

merchants_cache = {}

ALLOWED_TX_COLS = {'transaction_id', 'merchant_id', 'channel', 'card_bin', 'amount', 
                   'fee_amount', 'status', 'merchant_province', 'merchant_risk_level', 
                   'created_at', 'updated_at'}

def mask_phone(val):
    if not val or val == 'null': return None
    digits = ''.join(filter(str.isdigit, str(val)))
    return "*" * (len(digits) - 4) + digits[-4:] if len(digits) > 4 else val

def mask_national_id(val):
    return mask_phone(val)

def run_initial_snapshot():
    print("Starting Initial Snapshot...")
    conn_src = psycopg2.connect(SOURCE_DSN)
    conn_tgt = psycopg2.connect(TARGET_DSN)
    conn_tgt.autocommit = True
    
    cur_src = conn_src.cursor(cursor_factory=psycopg2.extras.DictCursor)
    cur_tgt = conn_tgt.cursor()

    print("Snapshotting Merchants...")
    cur_src.execute("SELECT * FROM core.merchants;")
    merchants = cur_src.fetchall()
    
    tgt_merchants = []
    for m in merchants:
        merchants_cache[m['merchant_id']] = {'province': m['province'], 'risk_level': m['risk_level']}
        
        tgt_merchants.append((
            m['merchant_id'], m['name'], m['mcc'], m['province'], m['risk_level'],
            mask_national_id(m['owner_national_id']), mask_phone(m['owner_mobile']), m['updated_at']
        ))
        
    execute_values(cur_tgt, """
        INSERT INTO analytics.dim_merchants 
        (merchant_id, name, mcc, province, risk_level, owner_national_id, owner_mobile, updated_at)
        VALUES %s ON CONFLICT (merchant_id) DO NOTHING;
    """, tgt_merchants)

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
            m_info = merchants_cache.get(m_id, {'province': None, 'risk_level': None})
            
            tgt_tx.append((
                tx['transaction_id'], tx['merchant_id'], tx['channel'], tx['card_bin'],
                tx['amount'], tx['fee_amount'], tx['status'], 
                m_info['province'], m_info['risk_level'], # فیلدهای دنرمالایز شده
                tx['created_at'], tx['updated_at']
            ))
            
        execute_values(cur_tgt, """
            INSERT INTO analytics.fact_transactions 
            (transaction_id, merchant_id, channel, card_bin, amount, fee_amount, status, 
             merchant_province, merchant_risk_level, created_at, updated_at)
            VALUES %s ON CONFLICT (transaction_id) DO NOTHING;
        """, tgt_tx)
        print(f"Processed batch of {len(tgt_tx)} transactions...")

    conn_src.close()
    conn_tgt.close()
    print("Initial Snapshot Completed!")

def parse_logical_message(msg_payload):
    """
    Parsing the output of the test_decoding plugin
    Example: table core.merchants: INSERT: merchant_id[bigint]:1 name[text]:'A'
    """
    match = re.match(r"table (.+?)\.(.+?): (INSERT|UPDATE|DELETE): (.*)", msg_payload)
    if not match: return None
    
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
    conn_tgt.autocommit = True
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
                    merchants_cache[int(m_id)] = {'province': data.get('province'), 'risk_level': data.get('risk_level')}
                    
                    cur_tgt.execute("""
                        INSERT INTO analytics.dim_merchants 
                        (merchant_id, name, mcc, province, risk_level, owner_national_id, owner_mobile, updated_at)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (merchant_id) DO UPDATE SET 
                        name=EXCLUDED.name, mcc=EXCLUDED.mcc, province=EXCLUDED.province, 
                        risk_level=EXCLUDED.risk_level, updated_at=EXCLUDED.updated_at
                    """, (
                        m_id, data.get('name'), data.get('mcc'), data.get('province'), data.get('risk_level'),
                        mask_national_id(data.get('owner_national_id')), mask_phone(data.get('owner_mobile')), data.get('updated_at')
                    ))
                elif op == 'DELETE' and m_id:
                    cur_tgt.execute("DELETE FROM analytics.dim_merchants WHERE merchant_id = %s", (m_id,))
                    
            elif table == 'transactions':
                t_id = data.get('transaction_id')
                if op in ('INSERT', 'UPDATE') and t_id:
                    m_id = int(data.get('merchant_id', 0))
                    m_info = merchants_cache.get(m_id, {'province': None, 'risk_level': None})
                    data['merchant_province'] = m_info['province']
                    data['merchant_risk_level'] = m_info['risk_level']
                    
                    clean_data = {k: v for k, v in data.items() if k in ALLOWED_TX_COLS}
                    
                    cols = list(clean_data.keys())
                    vals = list(clean_data.values())
                    placeholders = ', '.join(['%s'] * len(cols))
                    updates = ', '.join([f"{c}=EXCLUDED.{c}" for c in cols if c != 'transaction_id'])
                    
                    query = f"""
                        INSERT INTO analytics.fact_transactions ({', '.join(cols)})
                        VALUES ({placeholders})
                        ON CONFLICT (transaction_id) DO UPDATE SET {updates}
                    """
                    cur_tgt.execute(query, vals)
                    print(f"Applied {op} to transaction {t_id}")
                    
                elif op == 'DELETE' and t_id:
                    cur_tgt.execute("DELETE FROM analytics.fact_transactions WHERE transaction_id = %s", (t_id,))
                    print(f"Applied HARD DELETE to transaction {t_id}")

        except Exception as e:
            print(f"Error processing CDC event: {e}")
            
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