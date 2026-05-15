import argparse
import json
import logging
import os
import random
import time

from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

from console_ui import (
    format_count,
    format_seconds,
    print_banner,
    print_error,
    print_info,
    print_sensor_update,
    print_success,
    print_warning,
)


DEFAULT_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
DEFAULT_TOPIC = os.getenv("KAFKA_TOPIC", "iot.telemetry")
DEFAULT_INTERVAL_SECONDS = 1.0
DEFAULT_RETRY_DELAY_SECONDS = 3.0


def configure_logging():
    logging.getLogger("kafka").setLevel(logging.CRITICAL)


def parse_bootstrap_servers(raw_servers):
    return [server.strip() for server in raw_servers.split(",") if server.strip()]


def load_device_ids():
    raw_device_ids = os.getenv(
        "DEVICE_IDS",
        "sensor-001,sensor-002,sensor-003",
    )
    device_ids = [device_id.strip() for device_id in raw_device_ids.split(",") if device_id.strip()]
    return device_ids or ["sensor-001"]


def read_env_float(name, default):
    raw_value = os.getenv(name)
    if raw_value is None:
        return default

    try:
        return float(raw_value)
    except ValueError:
        print_warning(
            f"Nilai environment {name}={raw_value!r} tidak valid. Default {default} akan dipakai."
        )
        return default


def build_payload(device_ids):
    return {
        "device_id": random.choice(device_ids),
        "temperature": round(random.uniform(24, 36), 2),
        "humidity": round(random.uniform(50, 85), 2),
        "timestamp": int(time.time()),
    }


def create_producer(bootstrap_servers, retry_delay, max_retries):
    attempt = 0

    while True:
        attempt += 1

        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                acks="all",
                retries=5,
                linger_ms=100,
                api_version_auto_timeout_ms=3000,
            )
            print_success("Koneksi ke Kafka berhasil.")
            return producer
        except NoBrokersAvailable:
            if max_retries and attempt >= max_retries:
                raise RuntimeError(
                    "Kafka belum bisa dihubungi di "
                    + ",".join(bootstrap_servers)
                    + ". Pastikan Terminal 1 sudah berjalan."
                )

            print_warning(
                "Kafka belum siap. Pastikan Terminal 1 sudah berjalan. "
                f"Aplikasi akan mencoba lagi dalam {format_seconds(retry_delay)}."
            )
            time.sleep(retry_delay)


def parse_args():
    parser = argparse.ArgumentParser(description="Simulasi sensor IoT ke Kafka.")
    parser.add_argument(
        "--bootstrap-servers",
        default=DEFAULT_BOOTSTRAP_SERVERS,
        help="Daftar broker Kafka dipisahkan koma.",
    )
    parser.add_argument(
        "--topic",
        default=DEFAULT_TOPIC,
        help="Nama topic Kafka tujuan.",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=read_env_float("SENSOR_INTERVAL_SECONDS", DEFAULT_INTERVAL_SECONDS),
        help="Jeda antar pesan dalam detik.",
    )
    parser.add_argument(
        "--count",
        type=int,
        default=0,
        help="Jumlah pesan yang dikirim. 0 berarti tanpa batas.",
    )
    parser.add_argument(
        "--retry-delay",
        type=float,
        default=read_env_float("KAFKA_RETRY_DELAY_SECONDS", DEFAULT_RETRY_DELAY_SECONDS),
        help="Jeda retry koneksi Kafka dalam detik.",
    )
    parser.add_argument(
        "--max-retries",
        type=int,
        default=0,
        help="Batas retry koneksi Kafka. 0 berarti tanpa batas.",
    )
    return parser.parse_args()


def print_startup_message(args, bootstrap_servers, device_ids):
    print_banner(
        "Terminal 2 - Pengirim Data Sensor",
        "Aplikasi ini mensimulasikan sensor dan mengirim data ke Kafka.",
        [
            ("Broker Kafka", ",".join(bootstrap_servers)),
            ("Topik", args.topic),
            ("Interval", format_seconds(args.interval)),
            ("Jumlah data", format_count(args.count)),
            ("Jumlah sensor", str(len(device_ids))),
            ("Cara berhenti", "Tekan Ctrl+C kapan saja"),
        ],
    )


def main():
    configure_logging()
    args = parse_args()

    bootstrap_servers = parse_bootstrap_servers(args.bootstrap_servers)
    device_ids = load_device_ids()

    if not bootstrap_servers:
        print_error("Daftar Kafka bootstrap server kosong.")
        return 1

    if args.interval < 0:
        print_error("Nilai interval tidak boleh negatif.")
        return 1

    if args.count < 0 or args.max_retries < 0 or args.retry_delay < 0:
        print_error("Nilai count, max-retries, dan retry-delay tidak boleh negatif.")
        return 1

    print_startup_message(args, bootstrap_servers, device_ids)

    producer = None
    sent_messages = 0

    try:
        producer = create_producer(
            bootstrap_servers=bootstrap_servers,
            retry_delay=args.retry_delay,
            max_retries=args.max_retries,
        )
        print_info("Pengiriman data dimulai.")

        while args.count == 0 or sent_messages < args.count:
            payload = build_payload(device_ids)

            try:
                producer.send(args.topic, payload).get(timeout=10)
                sent_messages += 1
                print_sensor_update("Data berhasil dikirim", sent_messages, payload)
            except KafkaError:
                print_warning("Koneksi ke Kafka sempat terputus. Aplikasi akan menyambung ulang.")
                producer.close(timeout=10)
                producer = create_producer(
                    bootstrap_servers=bootstrap_servers,
                    retry_delay=args.retry_delay,
                    max_retries=args.max_retries,
                )
                continue

            time.sleep(args.interval)

        print_success(f"Pengiriman selesai. Total data yang berhasil dikirim: {sent_messages}.")
        return 0
    except KeyboardInterrupt:
        print_info("Pengirim data dihentikan oleh pengguna.")
        return 0
    except RuntimeError as error:
        print_error(str(error))
        return 1
    finally:
        if producer is not None:
            producer.close(timeout=10)


if __name__ == "__main__":
    raise SystemExit(main())
