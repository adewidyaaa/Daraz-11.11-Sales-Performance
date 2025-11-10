'''
=================================================
Milestone 3

Nama    : Ade Widya Ningrum
Batch   : RMT-047

Program ini dibuat untuk melakukan analisis data penjualan pada event Daraz 11.11 dengan tujuan memahami faktor-faktor bisnis yang memengaruhi potensi keberhasilan kampanye. 
Analisis dilakukan melalui visualisasi data untuk melihat strategi harga, kualitas penjual, tingkat permintaan, dan potensi pendapatan dari berbagai kategori produk.

Hasil analisis ini diharapkan dapat membantu tim Marketing dan Manajemen dalam merancang strategi promosi yang lebih efektif pada event 11.11 / bulanan selanjutnya.
'''

import pandas as pd
import psycopg2 as db
from elasticsearch import Elasticsearch
import datetime as dt
from datetime import timedelta

from airflow import DAG
from airflow.operators.python_operator import PythonOperator

# 1. Fetch from Postgresql
def fetch_postgresql():
    '''
    Fungsi ini digunakan untuk mengambil data mentah (raw data) yang sudah dimasukkan ke dalam PostgreSQL (table table_m3) dan menjalankan proses Extract pada pipeline. 
    Data diambil apa adanya tanpa perubahan apapun, sesuai instruksi milestone. 
    Setelah berhasil diambil, data langsung disimpan sebagai file CSV dengan nama P2M3_ade_widya_data_raw.csv agar dapat digunakan pada tahap pembersihan data berikutnya.
    '''
    conn_string="dbname='airflow' host='postgres' user='airflow' password='airflow' port=5432"
    conn = db.connect(conn_string)
    
    df = pd.read_sql("select * from table_m3", conn)
    conn.close()
    
    df.to_csv('/opt/airflow/dags/P2M3_ade_widya_data_raw.csv', index=False)
    print(df.info())

# Data Cleaning
def data_cleaning():
    '''
    Fungsi ini membersihkan data raw sebelum dianalisis. Tahapan yang dilakukan:
    - Menghapus data duplikat
    - Menormalkan nama kolom agar konsisten (lowercase, underscore, hilangkan karakter aneh)
    - Mengecek missing values
    - Membuat kolom unik baru (product_seller) karena tidak ada kolom unik di dataset
    Hasil akhir disimpan sebagai P2M3_ade_widya_data_clean.csv untuk digunakan pada tahap berikutnya.
    '''
    df = pd.read_csv('/opt/airflow/dags/P2M3_ade_widya_data_raw.csv')

    ## 2.a. Hapus Duplikat
    df = df.drop_duplicates().reset_index(drop=True)
    print(df.duplicated().sum())

    ## 2.b. Normalisasi Nama Kolom
    def new_column(col_name):
        col = col_name.strip()
        col = col.lower()
        col = col.replace(" ","_")

        col = ''.join(c for c in col if c.isalnum() or c=='_')
        return col

    df.columns = [new_column(c) for c in df.columns]
    print(df.info())

    ## 2.c. Pengecekan Missing Value
    print(df.isnull().sum())

    ## 2.d. Mengecek kolom unik

    for col in df.columns:
        print(f"{col}: {df[col].is_unique}")

    ## 2.e. Membuat 1 kolom unik baru
    '''
    Kolom unik dibuat karena tidak terdapat kolom yang bersifat unik pada dataset.  
    Untuk mengatasi hal tersebut, dibuat kolom baru dengan menggabungkan kolom `title` dan `seller_name`,  
    karena kombinasi keduanya dianggap dapat merepresentasikan satu produk yang dijual oleh satu penjual tertentu.  

    Namun, setelah dilakukan pengecekan, masih ditemukan beberapa nilai duplikat karena kemungkinan adanya produk yang sama  
    dijual oleh penjual yang sama lebih dari sekali dengan harga dan diskon yang identik.
    Untuk memastikan setiap baris benar-benar unik, ditambahkan indeks (row index) pada baris yang masih bersifat duplikat.

    Dengan cara ini, setiap baris pada dataset memiliki identifier yang unik tanpa mengubah makna dari data aslinya.
    '''

    ### Buat kolom awal (gabungan title + seller)
    df['product_seller'] = (
        df['title'].astype(str).str.strip() + " - " +
        df['seller_name'].astype(str).str.strip()
    )

    ### Cek baris yang duplikat
    dupes = df['product_seller'].duplicated(keep=False)

    ### Tambahkan index hanya untuk yang duplikat
    df.loc[dupes, 'product_seller'] = (
        df.loc[dupes, 'product_seller'] + " - " + df.loc[dupes].index.astype(str)
    )

    ### Cek hasilnya
    print("Jumlah duplikat setelah diperbaiki:", df['product_seller'].duplicated().sum())
    for col in df.columns:
        print(f"{col}: {df[col].is_unique}")


    ### Simpan file csv
    df.to_csv('/opt/airflow/dags/P2M3_ade_widya_data_clean.csv', index=False)
    print("-------Data Saved------")

# 3. Post to Elasticsearch
def post_to_elasticsearch():
    '''
    Fungsi ini memuat data yang sudah bersih dari file P2M3_ade_widya_data_clean.csv dan mengirimkannya ke Elasticsearch. 
    Tujuannya agar data dapat di-query serta divisualisasikan melalui Kibana untuk analisis lebih lanjut.
    '''
    es = Elasticsearch("http://elasticsearch:9200")
    df=pd.read_csv('/opt/airflow/dags/P2M3_ade_widya_data_clean.csv')
    for i,r in df.iterrows():
        doc=r.to_json()
        res=es.index(index="frompostgresql", body=doc, id=i) # type: ignore
        print(res)


default_args = {
    'owner': 'adewidya',
    'start_date': dt.datetime(2024, 11, 1, 9, 10, 0) - timedelta(hours=7), 
    'retries': 1, 
    'retry_delay': dt.timedelta(minutes=1), 
}

with DAG( 'M3DAG',
        default_args=default_args,
        schedule_interval='10,20,30 9 * * 6'  # setiap Sabtu jam 09:10, 09:20, 09:30
        ) as dag:
    
    task1 = PythonOperator(task_id='fetch_postgresql', python_callable=fetch_postgresql, dag=dag)
    task2 = PythonOperator(task_id='data_cleaning', python_callable=data_cleaning, dag=dag)
    task3 = PythonOperator(task_id='post_to_elasticsearch', python_callable=post_to_elasticsearch, dag=dag)

task1 >> task2 >> task3