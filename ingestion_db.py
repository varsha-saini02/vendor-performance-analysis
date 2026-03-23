import pandas as pd
import os
import time
from sqlalchemy import create_engine
import logging

# ---------------- LOGGING SETUP ----------------
os.makedirs("logs", exist_ok=True)

logging.basicConfig(
    filename="logs/ingestion_db.log",
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    filemode="a"
)

# ---------------- DB CONNECTION ----------------
engine = create_engine('sqlite:///inventory.db')


# ---------------- INGEST FUNCTION ----------------
def ingest_db(df, table_name, engine):
    try:
        df.to_sql(
            table_name,
            con=engine,
            if_exists='append',   # ✅ append only
            index=False
        )
    except Exception as e:
        logging.error(f"Error ingesting data into {table_name}: {e}")


# ---------------- MAIN FUNCTION ----------------
def load_raw_data():
    start = time.time()

    data_folder = 'data'

    if not os.path.exists(data_folder):
        logging.error("Data folder not found!")
        return

    for file in os.listdir(data_folder):

        if file.endswith('.csv'):
            file_path = os.path.join(data_folder, file)
            table_name = file[:-4]

            logging.info(f"Processing {file}")

            try:
                total_rows = 0

                # ✅ READ IN CHUNKS (KEY FIX)
                for i, chunk in enumerate(pd.read_csv(file_path, chunksize=5000)):

                    # clean column names
                    chunk.columns = chunk.columns.str.strip()

                    # handle nulls
                    chunk = chunk.where(pd.notnull(chunk), None)

                    rows = len(chunk)
                    total_rows += rows

                    logging.info(f"{file} → Chunk {i+1} ({rows} rows)")

                    # insert chunk
                    ingest_db(chunk, table_name, engine)

                logging.info(f"{file} → Total rows inserted: {total_rows}")

            except Exception as e:
                logging.error(f"Error processing file {file}: {e}")

    end = time.time()
    total_time = (end - start) / 60

    logging.info("----------- Ingestion Complete -----------")
    logging.info(f"Total Time Taken: {total_time:.2f} minutes")


# ---------------- RUN SCRIPT ----------------
if __name__ == '__main__':
    load_raw_data()