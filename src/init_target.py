import psycopg2

TARGET_DSN = "postgresql://postgres:secretpassword@localhost:5433/target_db"

def init_target_db():
    print("Connecting to Target Database...")
    conn = psycopg2.connect(TARGET_DSN)
    conn.autocommit = True
    cur = conn.cursor()

    print("Creating analytics schema, Silver (Dim/Fact), and Gold (Mart) tables...")
    cur.execute("""
        CREATE SCHEMA IF NOT EXISTS analytics;

        CREATE TABLE IF NOT EXISTS analytics.dim_merchants (
            merchant_id BIGINT PRIMARY KEY,
            name TEXT,
            mcc VARCHAR(4),
            province TEXT,
            risk_level TEXT,
            owner_national_id VARCHAR(255),
            owner_mobile VARCHAR(255),
            updated_at TIMESTAMPTZ
        );

        CREATE TABLE IF NOT EXISTS analytics.fact_transactions (
            transaction_id BIGINT PRIMARY KEY,
            merchant_id BIGINT,
            channel TEXT,
            card_bin VARCHAR(6),
            amount BIGINT,
            fee_amount BIGINT,
            status TEXT,
            merchant_province TEXT,
            merchant_risk_level TEXT,
            created_at TIMESTAMPTZ,
            updated_at TIMESTAMPTZ
        );

        CREATE INDEX IF NOT EXISTS idx_fact_tx_created_at ON analytics.fact_transactions(created_at);
        CREATE INDEX IF NOT EXISTS idx_fact_tx_status ON analytics.fact_transactions(status);
        CREATE INDEX IF NOT EXISTS idx_fact_tx_merchant_id ON analytics.fact_transactions(merchant_id);

        CREATE TABLE IF NOT EXISTS analytics.mart_daily_kpi (
            tx_date DATE NOT NULL,
            channel TEXT NOT NULL,
            merchant_province TEXT NOT NULL,
            merchant_risk_level TEXT NOT NULL,
            total_tx_count BIGINT NOT NULL DEFAULT 0,
            success_tx_count BIGINT NOT NULL DEFAULT 0,
            success_amount BIGINT NOT NULL DEFAULT 0,
            total_fee_amount BIGINT NOT NULL DEFAULT 0,
            PRIMARY KEY (tx_date, channel, merchant_province, merchant_risk_level)
        );

        CREATE TABLE IF NOT EXISTS analytics.mart_monthly_merchant (
            tx_month DATE NOT NULL,
            merchant_id BIGINT NOT NULL,
            channel TEXT NOT NULL,
            merchant_province TEXT NOT NULL,
            success_tx_count BIGINT NOT NULL DEFAULT 0,
            success_amount BIGINT NOT NULL DEFAULT 0,
            PRIMARY KEY (tx_month, merchant_id, channel, merchant_province)
        );

        CREATE TABLE IF NOT EXISTS analytics.mart_daily_mcc_fee (
            tx_date DATE NOT NULL,
            channel TEXT NOT NULL,
            merchant_province TEXT NOT NULL,
            mcc VARCHAR(4) NOT NULL,
            total_fee_amount BIGINT NOT NULL DEFAULT 0,
            PRIMARY KEY (tx_date, channel, merchant_province, mcc)
        );
    """)

    print("Target Database initialized successfully!")
    cur.close()
    conn.close()

if __name__ == "__main__":
    init_target_db()