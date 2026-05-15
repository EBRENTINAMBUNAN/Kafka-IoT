from datetime import datetime


WIDTH = 60


def divider(char="="):
    return char * WIDTH


def format_seconds(value):
    if isinstance(value, int) or value.is_integer():
        return f"{int(value)} detik"
    return f"{value:.1f} detik"


def format_count(value):
    if value == 0:
        return "Tanpa batas"
    if value == 1:
        return "1 data"
    return f"{value} data"


def print_banner(title, subtitle, details):
    print(divider())
    print(title)
    print(subtitle)
    print(divider())

    for label, value in details:
        print(f"{label:<15}: {value}")

    print(divider())


def print_info(message):
    print(f"[INFO] {message}")


def print_success(message):
    print(f"[OK] {message}")


def print_warning(message):
    print(f"[PERINGATAN] {message}")


def print_error(message):
    print(f"[ERROR] {message}")


def classify_temperature(value):
    if value is None:
        return "Tidak diketahui"
    if value < 26:
        return "Sejuk"
    if value < 32:
        return "Nyaman"
    return "Panas"


def classify_humidity(value):
    if value is None:
        return "Tidak diketahui"
    if value < 55:
        return "Cukup kering"
    if value <= 75:
        return "Nyaman"
    return "Lembap"


def describe_room_condition(temperature, humidity):
    if temperature is None or humidity is None:
        return "Kondisi ruangan belum bisa dibaca lengkap."
    if temperature >= 32 and humidity > 75:
        return "Ruangan terasa panas dan lembap."
    if temperature >= 32:
        return "Ruangan terasa cukup panas."
    if temperature < 26:
        return "Ruangan terasa sejuk."
    if humidity < 55:
        return "Udara cenderung agak kering."
    if humidity > 75:
        return "Udara terasa cukup lembap."
    return "Kondisi ruangan terlihat nyaman."


def format_timestamp(timestamp):
    if isinstance(timestamp, (int, float)):
        return datetime.fromtimestamp(timestamp).strftime("%Y-%m-%d %H:%M:%S")
    return "Tidak diketahui"


def format_value(value, suffix, classifier):
    if isinstance(value, (int, float)):
        return f"{value:.2f} {suffix} ({classifier(value)})"
    return "Tidak diketahui"


def print_sensor_update(prefix, sequence, payload):
    device_id = payload.get("device_id", "Tidak diketahui")
    temperature = payload.get("temperature")
    humidity = payload.get("humidity")
    timestamp = payload.get("timestamp")

    print_success(f"{prefix} #{sequence}")
    print(f"Sensor          : {device_id}")
    print(f"Suhu            : {format_value(temperature, 'C', classify_temperature)}")
    print(f"Kelembapan      : {format_value(humidity, '%', classify_humidity)}")
    print(f"Waktu           : {format_timestamp(timestamp)}")
    print(f"Ringkasan       : {describe_room_condition(temperature, humidity)}")

    if "raw_message" in payload:
        print(f"Pesan asli       : {payload['raw_message']}")
    if "deserialization_error" in payload:
        print(f"Catatan          : {payload['deserialization_error']}")

    print(divider("-"))
