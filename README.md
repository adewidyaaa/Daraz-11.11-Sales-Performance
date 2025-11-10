# Daraz 11.11 Sale 2024: Product Performance & Consumer Insight

## Repository Outline

```
1. README.md - Penjelasan gambaran umum project
2. P2M3_ade_widya_ddl.txt - Berisi URL dataset, DDL pembuatan tabel, dan DML/COPY insert ke PostgreSQL
3. P2M3_ade_widya_data_raw.csv - Dataset original sebelum proses cleaning
4. P2M3_ade_widya_data_clean.csv - Dataset yang sudah melewati proses data cleaning
5. P2M3_ade_widya_DAG.py - Script Apache Airflow untuk pipeline ETL (Fetch PostgreSQL → Cleaning → Load Elasticsearch)
6. P2M3_ade_widya_GX.ipynb - Validasi data menggunakan Great Expectations
7. /images  
   Folder berisi screenshot dashboard dan insight:
   - introduction & objective.png
   - plot & insight 01.png
   - plot & insight 02.png
   - plot & insight 03.png
   - plot & insight 04.png
   - plot & insight 05.png
   - plot & insight 06.png
   - kesimpulan.png
```

## Problem Background
Tren belanja online terus meningkat setiap tahunnya, terutama pada event besar seperti 11.11 Sale yang diselenggarakan oleh Daraz sebagai salah satu marketplace terbesar di Pakistan dan Asia Selatan. Event ini menjadi momen penting untuk memahami perilaku konsumen, efektivitas promosi, serta strategi harga yang mampu meningkatkan performa penjualan.

Melalui analisis data penjualan selama Daraz 11.11 Sale 2024, perusahaan dapat mengetahui produk dan kategori yang paling diminati, serta pengaruh faktor seperti diskon, rating, dan voucher terhadap performa penjualan. Project ini bertujuan menghasilkan insight yang dapat mendukung pengambilan keputusan tim marketing dan manajemen dalam merancang strategi penjualan yang lebih efektif pada event selanjutnya.

## Project Output
Project ini menghasilkan beberapa artefak berikut:

1. Pipeline ETL otomatis yang berjalan melalui Apache Airflow
   - Mengambil data dari PostgreSQL
   - Membersihkan data sesuai aturan
   - Memasukkan hasilnya ke dalam Elasticsearch

2. Dataset hasil cleaning yang siap dianalisis

3. Validasi kualitas data menggunakan Great Expectations untuk
   memastikan data layak digunakan dalam analytics

4. Dokumentasi dan screenshot visual analytics dalam folder /images


## Data
Dataset digunakan merupakan data penjualan event 11.11 Daraz.
Karakteristik data:
- Jumlah baris: 12.907 record
- Jumlah kolom: 15 fitur
- Tidak terdapat missing values pada beberapa atribut produk
- Data memerlukan preprocessing sebelum dianalisis (cleaning, handling duplicates)

## Method
Metode dan alur kerja project:
- Extract data dari PostgreSQL
- Transform dengan Python (pembersihan data dan perhitungan metrik)
- Load ke Elasticsearch
- Pemodelan visualization dalam Kibana untuk analisis:
    - Subcategory dengan penjualan tertinggi
    - Tren penjualan per event
    - Top seller products
- Pendekatan analitik diagnostik dan rekomendasi bisnis

## Stacks
Tech stacks yang digunakan:
- Programming: Python
- Database: PostgreSQL
- Data Pipeline & Orchestration: Apache Airflow
- Analytics & Dashboard: Elasticsearch + Kibana
- Containerization & Environment:Docker untuk menjalankan service Airflow, PostgreSQL, dan Elasticsearch
- Library: Pandas, Psycopg2, Elasticsearch-py
