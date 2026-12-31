# Module 5 - lakehouse

## File sizes comparison between CSV and Parquet for the same data:

parquet: 391kg
csv: 2.5mb


## Recorded times for querying CSV vs Parquet on DuckDB:

### QUERY : SELECT COUNT(*) FROM 'data/raw/fish_market_sales.csv';

PARQUET:
Run Time (s): real 0.002 user 0.001386 sys 0.000634

CSV:
Run Time (s): real 0.042 user 0.039493 sys 0.002273


### QUERY: SELECT * FROM 'data/raw/fish_market_sales.csv' LIMIT 1;

PARQUET:
Run Time (s): real 0.005 user 0.003285 sys 0.001244

CSV:
Run Time (s): real 0.040 user 0.037471 sys 0.001790
