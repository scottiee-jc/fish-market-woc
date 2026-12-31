# # create a toy dataframe
# import polars as pl
# df = pl.DataFrame({"foo": [1, 2, 3, 4, 5]})
#
# # define path
# table_path = "gs://bucket/delta-table"
#
# # write Delta to GCS
# df.write_delta(table_path)