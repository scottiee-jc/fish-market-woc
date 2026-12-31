import pandas as pd
from deltalake import write_deltalake, DeltaTable, Field
from deltalake._internal import PrimitiveType


def partition_sales_data(sales_df: pd.DataFrame):
    # Partition the DataFrame by month and year based on the 'Order Date' column
    sales_df['Order Date'] = pd.to_datetime(sales_df['Order Date'], format='mixed', dayfirst=True)
    partitioned_df = sales_df.groupby([sales_df['Order Date'].dt.year, sales_df['Order Date'].dt.month])

    # Create a dictionary to hold the partitioned DataFrames
    partitions = {}

    for (year, month), group in partitioned_df:
        partitions[(year, month)] = group

    return partitions

def schema_evolution(delta_table: DeltaTable):
    # Add a new column 'currency' to the Delta table schema
    delta_table.alter.add_columns(
        Field("currency", PrimitiveType("string"), nullable=True)
    )
    delta_table.update(new_values={"currency": "GBP"})

def main():
    # Example usage
    table_path = "data/raw/fish_market_sales.parquet"
    pandas_dataframe = pd.read_parquet(table_path)
    sales_df = pd.DataFrame(pandas_dataframe)
    partitions = partition_sales_data(sales_df)
    for (year, month), partition_df in partitions.items():
        print(f"Partition for {year}-{month} has {len(partition_df)} records.")
        sales_path = f"data/delta/sales/year={year}/month={month}"
        write_deltalake(sales_path, partition_df, mode="append")

    for (year, month), partition_df in partitions.items():
        schema_evolution(DeltaTable(f"data/delta/sales/year={year}/month={month}"))

        print(f"Partition for {year}-{month} has {len(partition_df)} records and {len(DeltaTable(f'data/delta/sales/year={year}/month={month}').schema().fields)} columns.")



if __name__ == "__main__":
    main()