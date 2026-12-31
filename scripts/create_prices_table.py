from deltalake import write_deltalake, DeltaTable

import pandas as pd


def create_tables(prices_df: pd.DataFrame):
    table_path = "data/delta/prices"
    # Write the DataFrame to a Delta table
    write_deltalake(table_path, prices_df)
    # Verify that the table was created successfully
    delta_table = DeltaTable(table_path)
    print(f"Delta table created at {table_path} with {len(delta_table.to_pandas())} records.")

def main():
    # Example usage
    table_path = "data/reference/price_list.json"
    pandas_dataframe = pd.read_json(table_path, dtype=str)
    prices_df = pd.DataFrame(pandas_dataframe)
    create_tables(prices_df)

if __name__ == "__main__":
    main()