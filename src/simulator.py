import psycopg2
import time
import random

SOURCE_DSN = "postgresql://postgres:secretpassword@localhost:5432/source_db"

def simulate_changes():
    conn = psycopg2.connect(SOURCE_DSN)
    conn.autocommit = True
    cur = conn.cursor()
    
    print("Simulator started. Sending changes to Source DB...")
    
    while True:
        try:
            # 1. درج تراکنش PENDING جدید
            m_id = random.randint(1, 2000)
            amount = random.randint(10, 100) * 10000
            cur.execute("""
                INSERT INTO core.transactions (merchant_id, channel, card_bin, amount, fee_amount, status, created_at, updated_at)
                VALUES (%s, 'IPG', '123456', %s, 1000, 'PENDING', now(), now())
                RETURNING transaction_id;
            """, (m_id, amount))
            t_id = cur.fetchone()[0]
            print(f"Inserted PENDING tx {t_id}")
            
            time.sleep(2)
            
            # 2. آپدیت تراکنش به SUCCESS
            cur.execute("""
                UPDATE core.transactions SET status = 'SUCCESS', updated_at = now() 
                WHERE transaction_id = %s;
            """, (t_id,))
            print(f"Updated tx {t_id} to SUCCESS")
            
            time.sleep(1)
            
            # 3. ایجاد یک Hard Delete (برای اثبات قدرت Logical Replication)
            cur.execute("DELETE FROM core.transactions WHERE transaction_id = %s;", (t_id,))
            print(f"Hard Deleted tx {t_id}")
            
            # 4. تغییر سطح ریسک یک مرچنت تصادفی
            risk = random.choice(['LOW', 'MEDIUM', 'HIGH'])
            cur.execute("UPDATE core.merchants SET risk_level = %s, updated_at = now() WHERE merchant_id = %s;", (risk, m_id))
            print(f"Updated Merchant {m_id} risk to {risk}")
            
            time.sleep(3)
            
        except Exception as e:
            print(f"Error in simulator: {e}")
            time.sleep(2)

if __name__ == '__main__':
    simulate_changes()