import psycopg2
from datetime import date

SOURCE_DSN = "postgresql://postgres:secretpassword@localhost:5432/source_db"
TARGET_DSN = "postgresql://postgres:secretpassword@localhost:5433/target_db"

def run_data_quality_tests():
    print(f"--- Running Data Quality & Reconciliation Tests for {date.today()} ---")
    
    conn_src = psycopg2.connect(SOURCE_DSN)
    conn_tgt = psycopg2.connect(TARGET_DSN)
    cur_src = conn_src.cursor()
    cur_tgt = conn_tgt.cursor()

    # 1. تست یکپارچگی (Reconciliation): مقایسه مجموع مبلغ و تعداد تراکنش‌های موفق
    cur_src.execute("SELECT count(*), sum(amount) FROM core.transactions WHERE status = 'SUCCESS';")
    src_count, src_sum = cur_src.fetchone()

    cur_tgt.execute("SELECT count(*), sum(amount) FROM analytics.fact_transactions WHERE status = 'SUCCESS';")
    tgt_count, tgt_sum = cur_tgt.fetchone()

    print("\n1. Reconciliation Test (SUCCESS Transactions):")
    print(f"Source DB -> Count: {src_count}, Total Amount: {src_sum}")
    print(f"Target DB -> Count: {tgt_count}, Total Amount: {tgt_sum}")
    
    if src_count == tgt_count and src_sum == tgt_sum:
        print("✅ PASS: Source and Target data are perfectly synced.")
    else:
        print("❌ FAIL: Data mismatch detected!")

    # 2. تست مقادیر مجاز (Data Validation) برای کانال‌های پرداخت
    cur_tgt.execute("SELECT DISTINCT channel FROM analytics.fact_transactions;")
    channels = [row[0] for row in cur_tgt.fetchall()]
    valid_channels = {'POS', 'IPG', 'QR'}
    
    print("\n2. Allowed Values Test (Channel):")
    if all(c in valid_channels for c in channels):
         print(f"✅ PASS: All channels are valid {channels}.")
    else:
         print(f"❌ FAIL: Invalid channels found: {set(channels) - valid_channels}")

    cur_src.close()
    cur_tgt.close()
    conn_src.close()
    conn_tgt.close()

if __name__ == '__main__':
    run_data_quality_tests()