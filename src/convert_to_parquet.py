import pandas as pd

input_file = "results/cleaned_crimes.csv"
output_file = "results/cleaned_crimes.parquet"

print("Reading cleaned CSV...")

df = pd.read_csv(input_file, low_memory=False)

print("Saving as Parquet...")

df.to_parquet(output_file, engine="pyarrow", index=False)

print("Parquet conversion completed!")
print(f"Rows: {len(df)}")
print(f"Columns: {len(df.columns)}")