import os


def extract_data(data_folder="data"):
    """Find the Olist CSV files and return {table_name: path}."""
    print(f"Scanning {data_folder} for CSV files")
    files = [f for f in os.listdir(data_folder) if f.endswith(".csv")]

    if len(files) < 9:
        print(f"Warning: expected the 9 Olist CSV files, found {len(files)}")

    return {f.replace(".csv", ""): os.path.join(data_folder, f) for f in files}


if __name__ == "__main__":
    for name in extract_data():
        print(f"Ready to extract: {name}")
