import psycopg2
import time

SOURCE_DSN = "postgresql://postgres:secretpassword@localhost:5432/source_db"

def init_source_db():
    print("Connecting to Source Database...")
    conn = psycopg2.connect(SOURCE_DSN)
    conn.autocommit = True
    cur = conn.cursor()

    print("Creating schema and tables...")
    cur.execute("""
        CREATE SCHEMA IF NOT EXISTS core;

        CREATE TABLE IF NOT EXISTS core.merchants (
            merchant_id BIGSERIAL PRIMARY KEY,
            name TEXT,
            mcc VARCHAR(4),
            province TEXT,
            risk_level TEXT,
            owner_national_id VARCHAR(10),
            owner_mobile VARCHAR(11),
            updated_at TIMESTAMPTZ DEFAULT now()
        );

        CREATE TABLE IF NOT EXISTS core.transactions (
            transaction_id BIGSERIAL PRIMARY KEY,
            merchant_id BIGINT REFERENCES core.merchants(merchant_id),
            channel TEXT,
            card_bin VARCHAR(6),
            amount BIGINT,
            fee_amount BIGINT,
            status TEXT,
            created_at TIMESTAMPTZ,
            updated_at TIMESTAMPTZ
        );
    """)

    print("Generating 2,000 Merchants (this is fast)...")
    cur.execute("""
        TRUNCATE TABLE core.transactions, core.merchants RESTART IDENTITY CASCADE;
        
        INSERT INTO core.merchants (name, mcc, province, risk_level, owner_national_id, owner_mobile, updated_at)
        SELECT 
            'Merchant_' || id,
            LPAD((random() * 9999)::int::text, 4, '0'),
            (ARRAY['Tehran', 'Isfahan', 'Shiraz', 'Mashhad', 'Tabriz'])[floor(random() * 5 + 1)],
            (ARRAY['LOW', 'MEDIUM', 'HIGH'])[floor(random() * 3 + 1)],
            LPAD((random() * 9999999999)::bigint::text, 10, '0'),
            '09' || LPAD((random() * 999999999)::int::text, 9, '0'),
            now() - (random() * interval '180 days')
        FROM generate_series(1, 2000) AS id;
    """)

    print("Generating 5,000,000 Transactions (this might take 10-30 seconds)...")
    cur.execute("""
        INSERT INTO core.transactions (merchant_id, channel, card_bin, amount, fee_amount, status, created_at, updated_at)
        SELECT 
            floor(random() * 2000 + 1)::bigint,
            (ARRAY['POS', 'IPG', 'QR'])[floor(random() * 3 + 1)],
            LPAD((random() * 999999)::int::text, 6, '0'),
            (floor(random() * 1000 + 1) * 10000)::bigint,
            (floor(random() * 10 + 1) * 1000)::bigint,
            (ARRAY['SUCCESS', 'SUCCESS', 'SUCCESS', 'SUCCESS', 'SUCCESS', 'SUCCESS', 'SUCCESS', 'SUCCESS', 'FAILED', 'REVERSED'])[floor(random() * 10 + 1)],
            now() - (random() * interval '180 days'),
            now() - (random() * interval '180 days')
        FROM generate_series(1, 5000000) AS id;
    """)

    
    cur.execute("UPDATE core.transactions SET updated_at = created_at WHERE updated_at < created_at;")

    print("Checking counts...")
    cur.execute("SELECT count(*) FROM core.merchants;")
    print(f"Merchants count: {cur.fetchone()[0]}")
    
    cur.execute("SELECT count(*) FROM core.transactions;")
    print(f"Transactions count: {cur.fetchone()[0]}")

    cur.close()
    conn.close()
    print("Database initialization completed successfully!")

if __name__ == "__main__":
    start_time = time.time()
    init_source_db()
    print(f"Total execution time: {round(time.time() - start_time, 2)} seconds")