# Batch Customer ETL with Salesforce and Databricks

A retail ETL project on Databricks. It takes customer and deal data from Salesforce, product and stock data from PostgreSQL, and sales transactions from CSV files, and turns them into fact and dimension tables for reporting.

Data moves through bronze, silver and gold layers in a Unity Catalog catalog called `retail_q`. With the gold tables you can:

- break down sales by product, store, payment mode or sales channel
- see which sales are linked to won, lost or open deals
- find products that are running low on stock

**Built with:** PySpark, Spark SQL, Auto Loader, Lakeflow pipelines (formerly Delta Live Tables) and Unity Catalog.

## Architecture

```mermaid
flowchart LR
    subgraph sources["Sources"]
        sf["Salesforce"]
        pg["PostgreSQL"]
        csv["Transaction CSV files"]
    end

    subgraph bronze["Bronze"]
        b_acc["salesforce_bronze.account"]
        b_opp["salesforce_bronze.opportunity"]
        b_txn["blob_bronze.transactions"]
        b_prod["postgres_bronze.product_catalog"]
        b_inv["postgres_bronze.inventory"]
    end

    subgraph silver["Silver (retail_silver)"]
        s_acc["accounts"]
        s_opp["opportunity"]
        s_txn["transactions"]
        s_prod["product_catalog"]
        s_inv["inventory"]
    end

    subgraph gold["Gold (retail_gold)"]
        g_cust["dim_customer"]
        g_sales["fact_sales"]
        g_prod["dim_product"]
        g_inv["fact_inventory"]
        g_cal["calendar"]
    end

    sf -.-> b_acc --> s_acc --> g_cust
    sf -.-> b_opp --> s_opp --> g_sales
    csv -->|"Auto Loader"| b_txn --> s_txn --> g_sales
    pg -.-> b_prod --> s_prod --> g_prod
    pg -.-> b_inv --> s_inv --> g_inv

    %% Blank space so GitHub's zoom buttons don't cover the gold tables
    g_sales ~~~ pad["&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;"]
    style pad fill:none,stroke:none
```

Dotted arrows are loads that happen outside this repo. `calendar` has no source table: it is generated from a date range.

## Repository layout

```text
.
├── retail_q/                      Databricks notebooks
│   ├── blob_to_bronze.py          Loads transaction CSVs into bronze
│   └── gold_views.py              Creates the gold views and the calendar table
└── retail_q_main_pipeline/        Source code for the pipeline
    ├── bronze_to_silver/
    │   ├── accounts.py
    │   ├── inventory.py
    │   ├── opportunity.py
    │   ├── product_catalog.py
    │   └── transaction.py
    └── silve_to_gold/
        └── fact_sales.py
```

## Data layers

Every table below is in the `retail_q` catalog.

### Bronze: raw data

| Table | Source | Loaded by |
| --- | --- | --- |
| `salesforce_bronze.account` | Salesforce | Outside this repo |
| `salesforce_bronze.opportunity` | Salesforce | Outside this repo |
| `postgres_bronze.product_catalog` | PostgreSQL | Outside this repo |
| `postgres_bronze.inventory` | PostgreSQL | Outside this repo |
| `blob_bronze.transactions` | CSV files in a Unity Catalog volume | `blob_to_bronze.py`, using Auto Loader |

`account` and `product_catalog` are expected to keep history as SCD Type 2 tables: when a record changes, it gets a new row and the old row gets an end date. The pipeline treats a row as current when its `__END_AT` is empty.

### Silver: cleaned data

The pipeline builds these as streaming tables in `retail_silver`. Salesforce field names are converted to snake_case, and each table gets these changes:

| Table | Main changes |
| --- | --- |
| `accounts` | Trims and uppercases customer names, sets a missing industry to `UNKNOWN`, adds an `is_active` flag |
| `opportunity` | Adds `deal_size`: `ENTERPRISE` above 100,000, `MID-MARKET` above 25,000, otherwise `SMALL` |
| `product_catalog` | Trims text and makes its case consistent, rounds prices to two decimals, sets a missing brand or subcategory to `Unknown`, adds an `is_active` flag, and adds `product_segment`: `PREMIUM` above 50,000, `MID_RANGE` above 10,000, otherwise `BUDGET` |
| `inventory` | Adds `inventory_status`: `LOW STOCK` when stock is below the reorder level, otherwise `HEALTHY` |
| `transactions` | Adds `gross_amount`, which is `quantity` × `selling_price` |

Data quality rules run at the same time. Most let a bad row through and count a violation in the pipeline's data quality metrics. The stricter ones drop the row or, in one case, stop the run.

| Table | Row is dropped when | Row is kept, but counted as a violation, when |
| --- | --- | --- |
| `accounts` | `id` is missing | `customer_name` is missing |
| `opportunity` | Never | `id` or `name` is missing, `amount` is negative, `probability` is outside 0 to 100, or `stage_name` is not Prospecting, Closed Won or Closed Lost |
| `product_catalog` | `product_id` or `product_name` is missing or blank, or `launch_date` is missing | `category` or `supplier_name` is missing, or `unit_price` is not above 0 |
| `inventory` | Never. A missing `inventory_id` stops the whole run instead | `product_id` or `store_id` is missing, or `stock_quantity` is negative |
| `transactions` | `transaction_id` is missing | `product_id` is missing, `quantity` or `selling_price` is not above 0, `discount_amount` is negative, or `payment_mode` is not UPI, Card, Cash or Net Banking |

### Gold: reporting tables

These are in `retail_gold`. The pipeline builds `fact_sales`, and the `gold_views.py` notebook creates the rest.

| Name | Type | Contents |
| --- | --- | --- |
| `fact_sales` | Materialized view | Transactions matched to Salesforce opportunities by opportunity name, with the deal's stage, owner and amount |
| `dim_customer` | View | Current Salesforce accounts that have not been deleted |
| `dim_product` | View | Current products with category, brand, supplier, price and segment |
| `fact_inventory` | View | Stock quantity, reorder level, stock status and warehouse location |
| `calendar` | Table | One row per day in a date range you choose, with year, quarter, month, week and weekend columns |

To join them, use `product_id` between either fact table and `dim_product`, and match `transaction_date` in `fact_sales` to `date` in `calendar`. `fact_sales` has no account ID, so linking sales to `dim_customer` means going through `retail_silver.opportunity`.

## Running the project

You need:

- a Databricks workspace with Unity Catalog
- Databricks Runtime 15.2 or later for `gold_views.py`, which uses `:start_date` and `:end_date` parameters
- the four Salesforce and PostgreSQL bronze tables listed above, already loaded. `account` needs an `__END_AT` column, and `product_catalog` needs `__START_AT` and `__END_AT`

**1. Create the catalog, schemas and volume.** Skip anything you already have.

```sql
CREATE CATALOG IF NOT EXISTS retail_q;

CREATE SCHEMA IF NOT EXISTS retail_q.salesforce_bronze;
CREATE SCHEMA IF NOT EXISTS retail_q.postgres_bronze;
CREATE SCHEMA IF NOT EXISTS retail_q.blob_bronze;
CREATE SCHEMA IF NOT EXISTS retail_q.retail_silver;
CREATE SCHEMA IF NOT EXISTS retail_q.retail_gold;

-- Holds the transaction CSV files
CREATE SCHEMA IF NOT EXISTS retail_q.volumes;
CREATE VOLUME IF NOT EXISTS retail_q.volumes.blob_source;
```

**2. Add this repo to your workspace** as a Git folder.

**3. Upload the transaction CSV files** to `/Volumes/retail_q/volumes/blob_source/transaction_source/`. Each file needs a header row with these columns:

`transaction_id`, `opportunity_name`, `product_id`, `store_id`, `quantity`, `selling_price`, `discount_amount`, `transaction_timestamp`, `payment_mode`, `sales_channel`

**4. Run the `retail_q/blob_to_bronze.py` notebook.** It loads the files it has not loaded before, then stops.

**5. Create and run the pipeline.** Create an ETL pipeline that uses the `retail_q_main_pipeline` folder as its source code, with these settings:

| Setting | Value |
| --- | --- |
| Default catalog | `retail_q` |
| Default schema | `retail_silver` |

The default schema matters because `accounts.py` creates its table without naming a schema, and `dim_customer` looks for it in `retail_silver`.

**6. Run the `retail_q/gold_views.py` notebook** after the pipeline finishes. Give it a `start_date` and an `end_date` in `YYYY-MM-DD` format, either as notebook parameters (**Edit > Add parameter**) or as job parameters. They set the range of the `calendar` table.

The gold views always read the latest silver data, so you only need to run this notebook again to change the calendar's date range.
