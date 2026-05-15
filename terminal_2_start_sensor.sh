#!/usr/bin/env bash

set -e

PROJECT_DIR="$(cd "$(dirname "$0")" && pwd)"
PYTHON_BIN="${PYTHON_BIN:-python}"

echo "============================================================"
echo "Terminal 2 - Menjalankan Pengirim Data Sensor"
echo "Aplikasi ini akan membuat data sensor palsu lalu mengirimnya ke Kafka."
echo "============================================================"
echo "Folder proyek   : ${PROJECT_DIR}"
echo "Python          : ${PYTHON_BIN}"
echo "Cara berhenti   : Tekan Ctrl+C"
echo "============================================================"

if ! command -v "${PYTHON_BIN}" >/dev/null 2>&1; then
    echo "[ERROR] Perintah Python tidak ditemukan: ${PYTHON_BIN}"
    echo
    echo "Solusi:"
    echo "1. Pastikan Python sudah terpasang."
    echo "2. Jika Python Anda bernama lain, jalankan:"
    echo "   PYTHON_BIN=python3 ./terminal_2_start_sensor.sh"
    exit 1
fi

echo "[INFO] Menjalankan aplikasi pengirim data..."
echo

cd "${PROJECT_DIR}"
exec "${PYTHON_BIN}" sensor_simulator.py "$@"
