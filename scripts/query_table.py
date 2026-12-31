import pandas as pd
import duckdb as duck
from deltalake import DeltaTable, write_deltalake

def update_prices_table(table):
    table.update(new_values={"price_gbp": "10.88"}, predicate="fish_id = 'F10'")
    table = DeltaTable("data/delta/prices")
    print("records after update:", table.to_pandas())

def add_to_prices_table(table_path: str):
    dt = pd.DataFrame(
        {
            "fish_id": ["F10"],
            "fish": ["Haddock"],
            "price_gbp": [10.88],
            "valid_from": ["2026-01-01"],
            "valid_to": ["2027-01-01"]
        }
    )
    write_deltalake(table_path, dt, mode="append")
    return DeltaTable(table_path)

def main():
    table_path = "data/delta/prices"
    # add a new record to the prices table
    new_table = add_to_prices_table(table_path)
    print(new_table.to_pandas())
    dt = DeltaTable(table_path)
    # update the prices table
    update_prices_table(dt)
    print(DeltaTable("data/delta/prices").history())
    print("First table:", dt.to_pandas())
    DeltaTable(table_path, version=0).to_pandas()



if __name__ == "__main__":
    main()
