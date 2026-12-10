# Olist e-commerce ETL pipeline

A small batch ETL pipeline over the [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (about 100k orders from 2016 to 2018). It reads the raw CSVs with PySpark, builds a sales fact table and four reporting tables, and loads them into MySQL.

## What it produces

| Table | What's in it |
| --- | --- |
| `fact_sales` | One row per order item: order, customer, product, price and purchase time (orders joined to order items) |
| `category_revenue_report` | Total revenue per product category, with Portuguese category names translated to English |
| `top_spending_customers` | Customers ranked by total spend |
| `shipping_efficiency_by_state` | Average freight cost per seller state |
| `hourly_order_trends` | Order items per hour of the day |

## How it works

```
data/*.csv ──> extract.py ──> transform.py (PySpark) ──> load.py (pandas + SQLAlchemy) ──> MySQL olist_db
```

- `extract.py` finds the CSV files in `data/` and warns if any of the 9 Olist files are missing.
- `transform.py` does the joins and aggregations as Spark DataFrames.
- `load.py` converts each result to pandas and writes it with `to_sql`.
- `main.py` runs the three steps in order.
- `schema.sql` sketches the intended star schema (a `fact_sales` table with a `dim_products` dimension).

## Setup

You need Python 3.10+, Java (for Spark) and a local MySQL server.

```bash
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
```

Download the dataset from Kaggle and put the CSVs in a `data/` folder at the repo root (it's gitignored). Then create the database:

```bash
mysql -u root -p < schema.sql
```

## Run

```bash
export MYSQL_PASSWORD=...   # MYSQL_USER and MYSQL_HOST default to root and localhost
python main.py
```

To look at the transforms without touching MySQL, run `python transform.py`. It prints the first rows of the fact table and the category report.

## Known limits

- The loader writes each table with `if_exists="replace"`, so MySQL tables are recreated from the pandas column types on every run. That means the types and the foreign key in `schema.sql` don't survive a run, and `dim_products` isn't populated yet.
- Results go through pandas before loading, which is fine at this dataset's size but wouldn't scale to much bigger data. Spark's JDBC writer would be the next step.
- There are no tests yet.
