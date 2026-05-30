# Real-Time Transaction Pipeline: Kafka & PySpark

## Deskripsi:
Implementasi real-time ETL untuk memproses aliran data transaksi, mendeteksi invalid data, dan menangani late events dengan menggunakan Apache Kafka dan PySpark.

## Alur Pemrosesan:
1. **Poducer** -> mengirimkan data JSON transaksi ke topic Kafka `transactions` setiap 1-2 detik.
2. **Validasi (PySpark)** -> memeriksa madatory fields, tipe data, batas amount, validitas source, dan menghapus duplikasi dengan watermark berdurasi 3 menit.
3. **Routing** -> data yang lolos akan masuk ke topic `transaction_valid`, sedangkan yang gagal akan masuk ke topic `transaction_dlq`.
4. **Monitoring** -> menghitung total transaksi yang tervalidasi per menit (tumbling window) dan mencetaknya di console.

## Cara Menjalankan:
1. Siapkan 3 topics pada UI Kafka-> `transactions`, `transaction_valid`, `transaction_dlq`
2. Jalankan event producer -> `python producer/producer.py`
3. Jalankan pyspark streaming -> `spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0,org.apache.spark:spark-streaming-kafka-0-10-assembly_2.12:3.3.0 spark_streaming.py`