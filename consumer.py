import argparse
import json
import logging
import os
import time

from kafka import KafkaConsumer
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
DEFAULT_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "iot-monitor")
DEFAULT_RETRY_DELAY_SECONDS = 3.0


def configure_logging():
    logging.getLogger("kafka").setLevel(logging.CRITICAL)


def parse_bootstrap_servers(raw_servers):
    return [server.strip() for server in raw_servers.split(",") if server.strip()]


def deserialize_message(raw_message):
    if raw_message is None:
        return None

    text = raw_message.decode("utf-8", errors="replace")

    try:
        return json.loads(text)
    except json.JSONDecodeError as error:
        return {
            "raw_message": text,
            "deserialization_error": f"Format data tidak valid: {error}",
        }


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


def create_consumer(topic, bootstrap_servers, group_id, retry_delay, max_retries):
    attempt = 0

    while True:
        attempt += 1

        try:
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=bootstrap_servers,
                auto_offset_reset="earliest",
                group_id=group_id,
                value_deserializer=deserialize_message,
                api_version_auto_timeout_ms=3000,
                consumer_timeout_ms=1000,
            )
            print_success("Koneksi ke Kafka berhasil.")
            return consumer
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
    parser = argparse.ArgumentParser(description="Consumer Kafka untuk telemetry IoT.")
    parser.add_argument(
        "--bootstrap-servers",
        default=DEFAULT_BOOTSTRAP_SERVERS,
        help="Daftar broker Kafka dipisahkan koma.",
    )
    parser.add_argument(
        "--topic",
        default=DEFAULT_TOPIC,
        help="Nama topic Kafka yang dibaca.",
    )
    parser.add_argument(
        "--group-id",
        default=DEFAULT_GROUP_ID,
        help="Kafka consumer group id.",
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
    parser.add_argument(
        "--max-messages",
        type=int,
        default=0,
        help="Jumlah maksimum pesan yang dibaca. 0 berarti tanpa batas.",
    )
    parser.add_argument(
        "--poll-timeout-ms",
        type=int,
        default=1000,
        help="Waktu tunggu polling Kafka dalam milidetik.",
    )
    return parser.parse_args()


def print_startup_message(args, bootstrap_servers):
    print_banner(
        "Terminal 3 - Monitor Data Sensor",
        "Aplikasi ini menampilkan data sensor yang masuk dari Kafka.",
        [
            ("Broker Kafka", ",".join(bootstrap_servers)),
            ("Topik", args.topic),
            ("Group ID", args.group_id),
            ("Batas data", format_count(args.max_messages)),
            ("Cek data", f"Setiap {args.poll_timeout_ms} ms"),
            ("Cara berhenti", "Tekan Ctrl+C kapan saja"),
        ],
    )


def main():
    configure_logging()
    args = parse_args()

    bootstrap_servers = parse_bootstrap_servers(args.bootstrap_servers)

    if not bootstrap_servers:
        print_error("Daftar Kafka bootstrap server kosong.")
        return 1

    if (
        args.max_retries < 0
        or args.max_messages < 0
        or args.poll_timeout_ms < 0
        or args.retry_delay < 0
    ):
        print_error(
            "Nilai max-retries, max-messages, poll-timeout-ms, dan retry-delay tidak boleh negatif."
        )
        return 1

    print_startup_message(args, bootstrap_servers)

    processed_messages = 0

    try:
        while args.max_messages == 0 or processed_messages < args.max_messages:
            consumer = create_consumer(
                topic=args.topic,
                bootstrap_servers=bootstrap_servers,
                group_id=args.group_id,
                retry_delay=args.retry_delay,
                max_retries=args.max_retries,
            )

            try:
                print_info("Monitor aktif. Menunggu data sensor masuk...")

                while args.max_messages == 0 or processed_messages < args.max_messages:
                    records = consumer.poll(timeout_ms=args.poll_timeout_ms)

                    for messages in records.values():
                        for message in messages:
                            processed_messages += 1
                            payload = message.value or {}
                            print_sensor_update("Data baru diterima", processed_messages, payload)

                            if args.max_messages and processed_messages >= args.max_messages:
                                print_success(
                                    f"Pemantauan selesai. Total data yang ditampilkan: {processed_messages}."
                                )
                                return 0
            except KafkaError:
                print_warning("Koneksi monitor ke Kafka terputus. Aplikasi akan mencoba menyambung ulang.")
                time.sleep(args.retry_delay)
            finally:
                consumer.close()

        return 0
    except KeyboardInterrupt:
        print_info("Monitor data dihentikan oleh pengguna.")
        return 0
    except RuntimeError as error:
        print_error(str(error))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
