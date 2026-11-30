import pandas as pd
df = pd.read_csv("../../donnee/cdr_complet.csv", parse_dates=["horodatage"])
df["date"] = df["horodatage"].dt.date.astype(str)
df["heure"] = df["horodatage"].dt.hour
df.to_parquet("sortie/dwh/cdr", partition_cols=["date"], engine="pyarrow")


