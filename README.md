# Amazon Reviews — Hybrid Database System

A hybrid recommendation system built on **MySQL + MongoDB**, using the [Amazon Fine Food Reviews](https://www.kaggle.com/datasets/snap/amazon-fine-food-reviews) dataset (568k reviews).

The project explores the strengths of relational and document databases side-by-side: MySQL handles structured queries and referential integrity and MongoDB handles denormalized, user-centric reads at high throughput.

---

## What this project covers

| Goal | Description |
|------|-------------|
| **1 — Data Modeling & Setup** | ETL with pandas; normalized MySQL schema (Users, Products, Reviews); embedded MongoDB documents |
| **2 — Query Design** | Cross-database queries: top products, city rankings, global and city-based recommendations |
| **3 — Concurrency Testing** | 50-thread load test (100 mixed read/write ops); deadlock simulation and detection; hybrid consistency check |
| **4 — Performance Optimization** | Index strategy (MySQL composite + MongoDB unique); EXPLAIN analysis before/after; schema denormalization with pre-computed aggregates |

---

## Architecture

```
┌─────────────────────────────────┐     ┌──────────────────────────────────┐
│           MySQL                 │     │           MongoDB                │
│  ┌────────┐  ┌─────────────┐   │     │  ┌──────────────────────────┐   │
│  │ Users  │  │  Products   │   │     │  │ UserPreferences          │   │
│  │        │  │             │   │     │  │  UserId, review_history  │   │
│  └────┬───┘  └──────┬──────┘   │     │  └──────────────────────────┘   │
│       │      ┌──────┘          │     │  ┌──────────────────────────┐   │
│  ┌────▼──────▼──────┐          │     │  │ ProductDetails           │   │
│  │    Reviews       │          │     │  │  ProductId, avg_score,   │   │
│  │  (FK enforced)   │          │     │  │  embedded reviews        │   │
│  └──────────────────┘          │     │  └──────────────────────────┘   │
└─────────────────────────────────┘     └──────────────────────────────────┘
         Structured queries                    Fast document reads
         Referential integrity                 Denormalized user data
```

---

## Key results

- **Concurrency**: 100 mixed operations across 50 threads with consistent hybrid state
- **Deadlock handling**: MySQL detects and resolves deadlocks automatically; transactions roll back cleanly
- **Index impact**: composite index on `(ProductId, Score)` reduced full table scans to index range scans
- **Schema tuning**: pre-computed `CachedAvgScore` on Products table achieved measurable speedup vs live `AVG()` aggregation

---

## Project structure

```
amazon-reviews-db/
├── project_bda.py       # Main script — runs all four goals in sequence
├── requirements.txt
├── .env.example         # Copy to .env and fill in your credentials
├── .gitignore
└── data/                # Place reviews_com_cidades.csv here (not tracked)
```

---

## Getting started

**Prerequisites**: Python 3.10+, MySQL 8+, MongoDB 6+

```bash
# 1. Clone
git clone https://github.com/nunorosado9/amazon-reviews-db.git
cd amazon-reviews-db

# 2. Install dependencies
pip install -r requirements.txt

# 3. Configure credentials
cp .env.example .env
# Edit .env with your MySQL password and Mongo URI

# 4. Place the dataset
# Download from Kaggle and put reviews_com_cidades.csv in data/

# 5. Run
python project_bda.py
```

---

## Tech stack

- **Python** — pandas, mysql-connector-python, pymongo
- **MySQL 8** — relational schema, foreign keys, composite indexes, EXPLAIN
- **MongoDB 6** — embedded documents, unique indexes, aggregation
- **Threading** — `concurrent.futures.ThreadPoolExecutor` for concurrency simulation

---

## Academic context

Developed for the *Advanced Databases* course (2025/2026), MSc in Informatics, Faculty of Sciences — University of Lisbon. Group project with Diogo Carvalho and Jacky Xu.