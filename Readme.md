# Kafka IoT Demo

Proyek ini menampilkan simulasi data sensor yang dikirim ke Kafka lalu dibaca kembali oleh monitor.

Prasyarat:
- Kafka sudah terpasang. Default lokasi yang dipakai skrip adalah `~/kafka`.
- Python sudah tersedia.
- Library Python `kafka-python` sudah terpasang.

Install dependency Python:

```bash
python -m pip install -r requirements.txt
```

Tujuan per terminal:
- Terminal 1: menyalakan layanan Kafka
- Terminal 2: mengirim data sensor dummy ke Kafka
- Terminal 3: menampilkan data sensor yang diterima dari Kafka

## Cara Menjalankan

### Terminal 1

Nyalakan Kafka :

```bash
./terminal_1_start_kafka.sh
```

Catatan:
- Jika Kafka Anda berada di folder lain, jalankan dengan `KAFKA_HOME=/lokasi/kafka ./terminal_1_start_kafka.sh`.
- Jika storage KRaft Kafka masih kosong, skrip akan membuat direktori yang dibutuhkan dan memformat `meta.properties` otomatis saat pertama kali dijalankan.

### Terminal 2

Jalankan pengirim data sensor:

```bash
./terminal_2_start_sensor.sh
```

Jika Python Anda bernama `python3`, jalankan:

```bash
PYTHON_BIN=python3 ./terminal_2_start_sensor.sh
```

### Terminal 3


Jalankan monitor data sensor:

```bash
./terminal_3_start_monitor.sh
```

Jika Python Anda bernama `python3`, jalankan:

```bash
PYTHON_BIN=python3 ./terminal_3_start_monitor.sh
```
