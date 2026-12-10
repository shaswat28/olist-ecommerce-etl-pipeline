import os

from sqlalchemy import create_engine


def load_to_mysql(df, table_name, password):
    user = os.environ.get("MYSQL_USER", "root")
    host = os.environ.get("MYSQL_HOST", "localhost")
    connection_url = f"mysql+mysqlconnector://{user}:{password}@{host}/olist_db"
    engine = create_engine(connection_url)
    
    # convert spark df to pandas if needed
    if hasattr(df, "toPandas"):
        df = df.toPandas()
        
    # write data to sql table
    df.to_sql(table_name, con=engine, if_exists='replace', index=False)
    print(f"Successfully loaded {len(df)} rows into table: {table_name}")
