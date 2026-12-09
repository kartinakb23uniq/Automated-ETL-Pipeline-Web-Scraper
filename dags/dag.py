from datetime import datetime, timedelta
from airflow import DAG
import requests
import pandas as pd
from bs4 import BeautifulSoup
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# 1) Fetch amazon data (extract) and Clean data (transform)
headers = {
    "Referer": 'https://www.amazon.com/',
    "Sec-Ch-Ua": "Not_A Brand",
    "Sec-Ch-Ua-Mobile": "?0",
    "Sec-Ch-Ua-Platform": "macOS",
    'User-agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/107.0.0.0 Safari/537.36'
}

def get_amazon_data_books(num_books, ti):
    print("🚀 TARGETING PRACTICE BOOKSTORE!")
    base_url = "https://books.toscrape.com/catalogue/page-{}.html"
    books = []
    seen_titles = set()
    page = 1

    while len(books) < num_books:
        if page > 10:
            print("Safety limit reached.")
            break

        url = base_url.format(page)
        
        try:
            response = requests.get(url, timeout=10)
        except requests.exceptions.Timeout:
            print("Timeout reached.")
            break
            
        if response.status_code == 200:
            soup = BeautifulSoup(response.content, "html.parser")
            book_containers = soup.find_all("article", class_="product_pod")
            
            if len(book_containers) == 0:
                print("No books found.")
                break
                
            for book in book_containers:
                title = book.h3.a["title"]
                price = book.find("p", class_="price_color").text
                rating = book.p["class"][1] 
                author = "Unknown" 
                
                if title not in seen_titles:
                    seen_titles.add(title)
                    books.append({
                        "Title": title,
                        "Author": author,
                        "Price": price,
                        "Rating": rating,
                    })
            page += 1
        else:
            print(f"Failed with status: {response.status_code}")
            break

    if len(books) == 0:
        print("No books scraped.")
        ti.xcom_push(key='book_data', value=[])
        return

    books = books[:num_books]
    df = pd.DataFrame(books)
    df.drop_duplicates(subset="Title", inplace=True)
    ti.xcom_push(key='book_data', value=df.to_dict('records'))


# 3) Create and store data in table on postgres (load)
def insert_book_data_into_postgres(ti):
    book_data = ti.xcom_pull(key='book_data', task_ids='fetch_book_data')
    if not book_data:
        raise ValueError("No book data found in XCom")

    postgres_hook = PostgresHook(postgres_conn_id='books_connection')
    insert_query = """
    INSERT INTO book (title, authors, price, rating)
    VALUES (%s, %s, %s, %s)
    ON CONFLICT (title) DO NOTHING;
    """
    for book in book_data:
        postgres_hook.run(insert_query, parameters=(book['Title'], book['Author'], book['Price'], book['Rating']))


# DAG Definition
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 6, 20),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'fetch_and_store_amazon_books',
    default_args=default_args,
    description='A simple DAG to fetch book data from Amazon and store it in Postgres',
    schedule=timedelta(days=1),
    catchup=False, 
)

# Tasks
fetch_book_data_task = PythonOperator(
    task_id='fetch_book_data',
    python_callable=get_amazon_data_books,
    op_args=[50],
    dag=dag,
)

create_table_task = SQLExecuteQueryOperator(
    task_id='create_table',
    conn_id='books_connection', # Updated for Airflow 3 compatibility
    sql="""
    CREATE TABLE IF NOT EXISTS book (
        id SERIAL PRIMARY KEY,
        title TEXT UNIQUE NOT NULL,
        authors TEXT,
        price TEXT,
        rating TEXT
    );
    """,
    dag=dag,
)

insert_book_data_task = PythonOperator(
    task_id='insert_book_data',
    python_callable=insert_book_data_into_postgres,
    dag=dag,
)

# Dependencies
fetch_book_data_task >> create_table_task >> insert_book_data_task