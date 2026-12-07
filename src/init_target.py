import psycopg2

# پورت 5433 مربوط به دیتابیس Target است که در docker-compose تعریف کردیم
TARGET_DSN = "postgresql://postgres:secretpassword@localhost:5433/target_db"

def init_target_db():
    print("Connecting to Target Database...")
    conn = psycopg2.connect(TARGET_DSN)
    conn.autocommit = True
    cur = conn.cursor()

    print("Creating analytics schema and tables...")
    cur.execute("""
        CREATE SCHEMA IF NOT EXISTS analytics;

        -- جدول بُعد پذیرندگان (Dim Merchants)
        -- نگهداری آخرین وضعیت پذیرنده با داده‌های حساسِ ماسک‌شده
        CREATE TABLE IF NOT EXISTS analytics.dim_merchants (
            merchant_id BIGINT PRIMARY KEY,
            name TEXT,
            mcc VARCHAR(4),
            province TEXT,
            risk_level TEXT,
            owner_national_id VARCHAR(255), -- طول بیشتر برای ذخیره حالت هش/ماسک شده
            owner_mobile VARCHAR(255),
            updated_at TIMESTAMPTZ
        );

        -- جدول فکت تراکنش‌ها (Fact Transactions)
        -- دنرمالایز شده برای حفظ تاریخچه (دارای فیلد استان و سطح ریسک در لحظه ثبت)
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

        --Creating essential indexes to optimize Metabase speed
        CREATE INDEX IF NOT EXISTS idx_fact_tx_created_at ON analytics.fact_transactions(created_at);
        CREATE INDEX IF NOT EXISTS idx_fact_tx_status ON analytics.fact_transactions(status);
        CREATE INDEX IF NOT EXISTS idx_fact_tx_merchant_id ON analytics.fact_transactions(merchant_id);
    """)

    print("Target Database initialized for analytics successfully!")
    cur.close()
    conn.close()

if __name__ == "__main__":
    init_target_db()