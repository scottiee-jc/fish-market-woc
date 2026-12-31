import pandas as pd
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


def create_tables(prices_df: pd.DataFrame):
    table_path = "data/delta/prices"
    # Write the DataFrame to a Delta table
    write_deltalake(table_path, prices_df)
    # Verify that the table was created successfully
    delta_table = DeltaTable(table_path)
    print(f"Delta table created at {table_path} with {len(delta_table.to_pandas())} records.")


def main():
    # create initial table from raw data
    table_path = "data/reference/price_list.json"
    pandas_dataframe = pd.read_json(table_path, dtype=str)
    prices_df = pd.DataFrame(pandas_dataframe)
    create_tables(prices_df)

    table_path = "data/delta/prices"
    # add a new record to the prices table
    new_table = add_to_prices_table(table_path)
    print(new_table.to_pandas())
    dt = DeltaTable(table_path)
    # update the prices table
    update_prices_table(dt)
    print(DeltaTable("data/delta/prices").history())
    print("First table:", DeltaTable(table_path, version=0).to_pandas())
    print("Second table:", DeltaTable(table_path, version=1).to_pandas())

if __name__ == "__main__":
    main()
