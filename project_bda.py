import os
import time
import random
import threading
import pandas as pd
import pymongo
import mysql.connector
from concurrent.futures import ThreadPoolExecutor

#MySql Connection

MYSQL_CONFIG = {
    "host":     os.environ.get("MYSQL_HOST", "localhost"),
    "user":     os.environ.get("MYSQL_USER", "root"),
    "password": os.environ.get("MYSQL_PASSWORD", ""),
    "database": os.environ.get("MYSQL_DATABASE", "amazon"),
}
MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017/")

#Connection helpers

def get_conn(autocommit=False):
    return mysql.connector.connect(**MYSQL_CONFIG, autocommit=autocommit)

def get_mongo():
    client = pymongo.MongoClient(MONGO_URI)
    return client, client["amazon"]

# Goal 1 - Data Setup 

def goal1_setup(csv_path="data/reviews_com_cidades.csv"):
    print("\n GOAL 1 - Data Setup ")

    df = pd.read_csv(csv_path)
    df["Time"] = pd.to_datetime(df["Time"], unit="s")

    # MySQL
    conn = mysql.connector.connect(
        host=MYSQL_CONFIG["host"],
        user=MYSQL_CONFIG["user"],
        password=MYSQL_CONFIG["password"],
    )
    cur = conn.cursor()
    cur.execute("CREATE DATABASE IF NOT EXISTS amazon")
    cur.execute("USE amazon")
    cur.execute("""
        CREATE TABLE IF NOT EXISTS Users (
            UserId VARCHAR(255) PRIMARY KEY,
            ProfileName VARCHAR(255),
            Cidade VARCHAR(255)
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS Products (
            ProductId VARCHAR(255) PRIMARY KEY
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS Reviews (
            Id VARCHAR(255) PRIMARY KEY,
            UserId VARCHAR(255),
            ProductId VARCHAR(255),
            Score INT,
            HelpfulnessNumerator INT,
            HelpfulnessDenominator INT,
            Time DATETIME,
            FOREIGN KEY (UserId) REFERENCES Users(UserId),
            FOREIGN KEY (ProductId) REFERENCES Products(ProductId)
        )
    """)
    cur.executemany(
        "INSERT IGNORE INTO Users (UserId, ProfileName, Cidade) VALUES (%s, %s, %s)",
        df[["UserId", "ProfileName", "Cidade"]].drop_duplicates().values.tolist()
    )
    cur.executemany(
        "INSERT IGNORE INTO Products (ProductId) VALUES (%s)",
        df[["ProductId"]].drop_duplicates().values.tolist()
    )
    cur.executemany(
        "INSERT IGNORE INTO Reviews (Id, UserId, ProductId, Score, HelpfulnessNumerator, HelpfulnessDenominator, Time) VALUES (%s,%s,%s,%s,%s,%s,%s)",
        df[["Id","UserId","ProductId","Score","HelpfulnessNumerator","HelpfulnessDenominator","Time"]].values.tolist()
    )
    conn.commit()
    cur.close()
    conn.close()
    print("MySQL: done.")

    # MongoDB
    client, mongodb = get_mongo()
    user_docs = []
    for user_id, group in df.groupby("UserId"):
        user_docs.append({
            "UserId": user_id,
            "ProfileName": group["ProfileName"].iloc[0],
            "Cidade": group["Cidade"].iloc[0],
            "review_history": group[["ProductId", "Score", "Text", "Time"]].to_dict("records"),
        })
    mongodb["UserPreferences"].insert_many(user_docs)

    product_reviews = (
        df.groupby("ProductId")
        .apply(lambda x: x[["UserId", "Score", "Text", "Time"]].to_dict("records"))
        .reset_index(name="reviews")
    )
    product_reviews["average_score"] = df.groupby("ProductId")["Score"].mean().values
    mongodb["ProductDetails"].insert_many(product_reviews.to_dict("records"))
    client.close()
    print("MongoDB: done.")

# Goal 2 - Queries 

def goal2_queries(user_id="#oc-R18XETRRZHQVPE"):
    print("\n=== GOAL 2 - Queries ===")
    conn = get_conn(autocommit=True)
    cur = conn.cursor()
    client, mongodb = get_mongo()

    # Top 10 products
    cur.execute("""
        SELECT ProductId, AVG(Score) AS avg_score, COUNT(*) AS total_reviews
        FROM Reviews
        GROUP BY ProductId
        HAVING AVG(Score) >= 4
        ORDER BY avg_score DESC, total_reviews DESC
        LIMIT 10
    """)
    print("\nTop 10 produtos melhor avaliados:")
    for row in cur.fetchall():
        print(" ", row)

    # Top 5 cities
    cur.execute("""
        SELECT u.Cidade, AVG(r.Score) AS avg_score, COUNT(r.Id) AS total_reviews
        FROM Users u JOIN Reviews r ON u.UserId = r.UserId
        GROUP BY u.Cidade
        ORDER BY total_reviews DESC
        LIMIT 5
    """)
    print("\nTop 5 cidades com mais reviews:")
    for row in cur.fetchall():
        print(" ", row)

    # Global recommendations
    cur.execute("""
        SELECT ProductId FROM Reviews
        GROUP BY ProductId HAVING AVG(Score) >= 4.2
        ORDER BY AVG(Score) DESC LIMIT 10
    """)
    top_products = [r[0] for r in cur.fetchall()]
    user_data = mongodb["UserPreferences"].find_one(
        {"UserId": user_id}, {"review_history.ProductId": 1, "_id": 0}
    )
    reviewed = {p["ProductId"] for p in user_data["review_history"]} if user_data else set()
    print(f"\nRecomendações globais para {user_id}: {[p for p in top_products if p not in reviewed]}")

    # City-based recommendations
    cur.execute("SELECT Cidade FROM Users WHERE UserId = %s", (user_id,))
    city = cur.fetchone()[0]
    cur.execute("""
        SELECT r.ProductId, AVG(r.Score) AS avg_score, COUNT(*) AS total_reviews
        FROM Users u JOIN Reviews r ON u.UserId = r.UserId
        WHERE u.Cidade = %s
        GROUP BY r.ProductId
        ORDER BY avg_score DESC, total_reviews DESC
        LIMIT 5
    """, (city,))
    city_top = [r[0] for r in cur.fetchall()]
    print(f"\nRecomendações por cidade ({city}): {[p for p in city_top if p not in reviewed]}")

    cur.close()
    conn.close()
    client.close()

# Goal 3 - Concurrency 

results_lock = threading.Lock()
read_times, write_times, errors_log = [], [], []

def _simulate_read(user_id):
    start = time.time()
    try:
        conn = get_conn(autocommit=True)
        cur = conn.cursor(buffered=True)
        cur.execute("SELECT ProductId FROM Reviews GROUP BY ProductId HAVING AVG(Score) >= 4.0 ORDER BY COUNT(*) DESC LIMIT 20")
        top = [r[0] for r in cur.fetchall()]
        cur.close(); conn.close()

        client, db = get_mongo()
        user_data = db["UserPreferences"].find_one({"UserId": user_id}, {"review_history.ProductId": 1, "_id": 0})
        client.close()

        reviewed = {p["ProductId"] for p in user_data["review_history"]} if user_data else set()
        _ = [p for p in top if p not in reviewed]

        with results_lock:
            read_times.append(time.time() - start)
        return "Read OK"
    except Exception as e:
        with results_lock:
            errors_log.append(f"READ_ERROR: {e}")
        return f"Read FAILED: {e}"

def _simulate_write(user_id, product_id):
    start = time.time()
    conn = None
    client = None
    try:
        conn = get_conn(autocommit=False)
        cur = conn.cursor()
        client, db = get_mongo()

        score = random.randint(1, 5)
        now = pd.Timestamp.now()
        review_id = f"REV-{user_id}-{int(time.time() * 10_000)}"
        review_doc = {"ProductId": product_id, "Score": score, "Time": now}

        cur.execute(
            "INSERT INTO Reviews (Id, UserId, ProductId, Score, HelpfulnessNumerator, HelpfulnessDenominator, Time) VALUES (%s,%s,%s,%s,%s,%s,%s)",
            (review_id, user_id, product_id, score, 0, 0, now)
        )
        db["UserPreferences"].update_one({"UserId": user_id}, {"$push": {"review_history": review_doc}})
        db["ProductDetails"].update_one({"ProductId": product_id}, {"$push": {"reviews": review_doc}})
        conn.commit()

        with results_lock:
            write_times.append(time.time() - start)
        return "Write OK"
    except Exception as e:
        if conn: conn.rollback()
        with results_lock:
            errors_log.append(f"WRITE_ERROR: {e}")
        return f"Write FAILED: {e}"
    finally:
        if conn: conn.close()
        if client: client.close()

def _unsafe_increment(review_id, delay=0.5):
    conn = get_conn(autocommit=False)
    cur = conn.cursor()
    try:
        conn.start_transaction()
        cur.execute("SELECT HelpfulnessNumerator FROM Reviews WHERE Id = %s FOR SHARE", (review_id,))
        row = cur.fetchone()
        if not row:
            conn.rollback()
            return "no-row"
        time.sleep(delay)
        cur.execute("UPDATE Reviews SET HelpfulnessNumerator = %s WHERE Id = %s", (row[0] + 1, review_id))
        conn.commit()
        return f"OK (updated to {row[0] + 1})"
    except Exception as e:
        conn.rollback()
        return f"DEADLOCK/ERROR: {e}"
    finally:
        cur.close(); conn.close()

def goal3_concurrency(num_workers=50, total_ops=100):
    print("\n=== GOAL 3 - Concurrency Testing ===")
    global read_times, write_times, errors_log
    read_times, write_times, errors_log = [], [], []

    conn = get_conn(autocommit=True)
    cur = conn.cursor()
    cur.execute("SELECT UserId FROM Users ORDER BY RAND() LIMIT 50")
    users = [r[0] for r in cur.fetchall()]
    cur.execute("SELECT ProductId FROM Products ORDER BY RAND() LIMIT 50")
    products = [r[0] for r in cur.fetchall()]
    cur.execute("SELECT Id FROM Reviews LIMIT 1")
    target_id = cur.fetchone()[0]
    cur.close(); conn.close()

    # Load test
    tasks = []
    for _ in range(total_ops):
        u = random.choice(users)
        if random.random() < 0.8:
            tasks.append((_simulate_read, [u]))
        else:
            tasks.append((_simulate_write, [u, random.choice(products)]))

    print(f"A iniciar {total_ops} operações com {num_workers} threads...")
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=num_workers) as ex:
        [f.result() for f in [ex.submit(fn, *args) for fn, args in tasks]]
    print(f"Tempo total: {time.time()-t0:.2f}s")
    if read_times:  print(f"Média leitura: {sum(read_times)/len(read_times):.4f}s")
    if write_times: print(f"Média escrita: {sum(write_times)/len(write_times):.4f}s")
    print(f"Erros: {len(errors_log)}")

    # Deadlock test
    print(f"\nDeadlock test (target: {target_id}):")
    with ThreadPoolExecutor(max_workers=2) as ex:
        f1 = ex.submit(_unsafe_increment, target_id, 1.0)
        f2 = ex.submit(_unsafe_increment, target_id, 0.2)
        print(f"  Thread 1: {f1.result()}")
        print(f"  Thread 2: {f2.result()}")

    # Consistency check
    conn = get_conn(autocommit=True)
    cur = conn.cursor()
    cur.execute("SELECT UserId, ProductId FROM Reviews ORDER BY Time DESC LIMIT 1")
    row = cur.fetchone()
    cur.close(); conn.close()
    if row:
        client, db = get_mongo()
        exists = db["UserPreferences"].find_one(
            {"UserId": row[0], "review_history.ProductId": row[1]}, {"UserId": 1}
        )
        client.close()
        print("\nConsistência híbrida:", "OK" if exists else "FALHA — registo no MySQL mas não no MongoDB")

#Goal 4 - Optimization

def _run_explain(phase, sample_user):
    print(f"\n--- EXPLAIN: {phase} ---")
    conn = get_conn(autocommit=True)
    cur = conn.cursor()
    cur.execute("EXPLAIN SELECT ProductId, AVG(Score) FROM Reviews GROUP BY ProductId HAVING AVG(Score) >= 4")
    rows = cur.fetchall()
    print(f"  {'TABLE':<12} {'TYPE':<12} {'KEY':<25} {'ROWS'}")
    for r in rows:
        print(f"  {str(r[2]):<12} {str(r[4]):<12} {str(r[6] or 'NULL'):<25} {r[9]}")
    cur.close(); conn.close()

    client, db = get_mongo()
    explanation = db["UserPreferences"].find({"UserId": sample_user}).explain()
    plan = explanation["queryPlanner"]["winningPlan"]
    print(f"  MongoDB plan: {plan['stage']} → {plan.get('inputStage', {}).get('stage', '—')}")
    client.close()

def goal4_optimization(sample_user):
    print("\n=== GOAL 4 - Performance Optimization ===")
    conn = get_conn(autocommit=True)
    cur = conn.cursor()

    # Drop indexes for clean before/after
    for table, idx in [("Reviews","idx_reviews_prod_score"),("Reviews","idx_reviews_user"),("Users","idx_users_cidade")]:
        try:
            cur.execute(f"DROP INDEX {idx} ON {table}")
        except Exception:
            pass
    client, db = get_mongo()
    db["UserPreferences"].drop_indexes()
    db["ProductDetails"].drop_indexes()
    client.close()

    _run_explain("BEFORE", sample_user)

    # Create indexes
    for stmt in [
        "CREATE INDEX idx_reviews_prod_score ON Reviews (ProductId, Score)",
        "CREATE INDEX idx_reviews_user ON Reviews (UserId)",
        "CREATE INDEX idx_users_cidade ON Users (Cidade)",
    ]:
        try:
            cur.execute(stmt)
        except Exception:
            pass

    client, db = get_mongo()
    db["UserPreferences"].create_index("UserId", unique=True)
    db["ProductDetails"].create_index("ProductId", unique=True)
    client.close()

    _run_explain("AFTER INDEXING", sample_user)

    # Schema tuning
    for col in [
        "ALTER TABLE Products ADD COLUMN CachedAvgScore FLOAT DEFAULT 0",
        "ALTER TABLE Products ADD COLUMN CachedTotalReviews INT DEFAULT 0",
    ]:
        try:
            cur.execute(col)
        except Exception:
            pass

    cur.execute("""
        UPDATE Products p
        JOIN (SELECT ProductId, AVG(Score) avg_s, COUNT(*) total_r FROM Reviews GROUP BY ProductId) r
        ON p.ProductId = r.ProductId
        SET p.CachedAvgScore = r.avg_s, p.CachedTotalReviews = r.total_r
    """)

    t0 = time.time()
    cur.execute("SELECT ProductId, AVG(Score) FROM Reviews GROUP BY ProductId HAVING AVG(Score) >= 4 ORDER BY AVG(Score) DESC LIMIT 10")
    cur.fetchall()
    t_original = time.time() - t0

    t0 = time.time()
    cur.execute("SELECT ProductId, CachedAvgScore FROM Products WHERE CachedAvgScore >= 4 ORDER BY CachedAvgScore DESC LIMIT 10")
    cur.fetchall()
    t_cached = time.time() - t0

    print(f"\n  Query original: {t_original:.4f}s")
    print(f"  Query cached:   {t_cached:.4f}s")
    if t_cached > 0:
        print(f"  Melhoria: {t_original/t_cached:.1f}x mais rápido")

    cur.close(); conn.close()

# Main 

if __name__ == "__main__":
    goal1_setup()
    goal2_queries()
    goal3_concurrency()

    conn = get_conn(autocommit=True)
    cur = conn.cursor()
    cur.execute("SELECT UserId FROM Users LIMIT 1")
    sample_user = cur.fetchone()[0]
    cur.close(); conn.close()

    goal4_optimization(sample_user)