#!/usr/bin/env bash

set -euo pipefail

KAFKA_HOME="${KAFKA_HOME:-$HOME/kafka}"
KAFKA_SERVER_SCRIPT="${KAFKA_HOME}/bin/kafka-server-start.sh"
KAFKA_STORAGE_SCRIPT="${KAFKA_HOME}/bin/kafka-storage.sh"
KAFKA_CONFIG_FILE="${KAFKA_CONFIG_FILE:-${KAFKA_HOME}/config/server.properties}"

trim() {
    local value="${1:-}"
    value="${value#"${value%%[![:space:]]*}"}"
    value="${value%"${value##*[![:space:]]}"}"
    printf '%s' "${value}"
}

read_property() {
    local key="$1"

    awk -F= -v key="${key}" '
        /^[[:space:]]*#/ { next }
        index($0, "=") == 0 { next }
        {
            current_key = $1
            gsub(/^[[:space:]]+|[[:space:]]+$/, "", current_key)

            if (current_key == key) {
                sub(/^[^=]*=/, "", $0)
                gsub(/^[[:space:]]+|[[:space:]]+$/, "", $0)
                print $0
                exit
            }
        }
    ' "${KAFKA_CONFIG_FILE}"
}

resolve_storage_dir() {
    local dir

    dir="$(trim "${1:-}")"
    if [ -z "${dir}" ]; then
        return 0
    fi

    case "${dir}" in
        /*) printf '%s\n' "${dir}" ;;
        *) printf '%s\n' "${KAFKA_HOME}/${dir}" ;;
    esac
}

collect_storage_dirs() {
    local metadata_dir log_dirs raw_dir resolved_dir
    local all_dirs=()
    local unique_dirs=()
    local seen_dir already_seen

    metadata_dir="$(read_property "metadata.log.dir")"
    if [ -n "${metadata_dir}" ]; then
        all_dirs+=("$(resolve_storage_dir "${metadata_dir}")")
    fi

    log_dirs="$(read_property "log.dirs")"
    if [ -n "${log_dirs}" ]; then
        IFS=',' read -r -a raw_log_dirs <<< "${log_dirs}"
        for raw_dir in "${raw_log_dirs[@]}"; do
            resolved_dir="$(resolve_storage_dir "${raw_dir}")"
            if [ -n "${resolved_dir}" ]; then
                all_dirs+=("${resolved_dir}")
            fi
        done
    fi

    for seen_dir in "${all_dirs[@]}"; do
        already_seen=0
        for raw_dir in "${unique_dirs[@]}"; do
            if [ "${raw_dir}" = "${seen_dir}" ]; then
                already_seen=1
                break
            fi
        done

        if [ "${already_seen}" -eq 0 ]; then
            unique_dirs+=("${seen_dir}")
        fi
    done

    printf '%s\n' "${unique_dirs[@]}"
}

resolve_format_mode() {
    local process_roles="$1"
    local roles_without_spaces controller_voters controller_bootstrap_servers

    controller_voters="$(read_property "controller.quorum.voters")"
    if [ -n "${controller_voters}" ]; then
        return 0
    fi

    controller_bootstrap_servers="$(read_property "controller.quorum.bootstrap.servers")"
    if [ -z "${controller_bootstrap_servers}" ]; then
        return 0
    fi

    roles_without_spaces="$(printf '%s' "${process_roles}" | tr -d '[:space:]')"
    if [[ ",${roles_without_spaces}," == *",controller,"* ]]; then
        printf '%s\n' "--standalone"
        return 0
    fi

    printf '%s\n' "--no-initial-controllers"
}

ensure_kraft_storage() {
    local process_roles cluster_id dir format_mode
    local metadata_found=0
    local storage_dirs=()

    process_roles="$(read_property "process.roles")"
    if [ -z "${process_roles}" ]; then
        return 0
    fi

    if [ ! -x "${KAFKA_STORAGE_SCRIPT}" ]; then
        echo "[ERROR] Kafka terdeteksi memakai mode KRaft, tapi tool berikut tidak ditemukan:"
        echo "        ${KAFKA_STORAGE_SCRIPT}"
        echo
        echo "Solusi:"
        echo "1. Pastikan instalasi Kafka lengkap."
        echo "2. Atau pakai folder Kafka lain lewat:"
        echo "   KAFKA_HOME=/lokasi/kafka ./terminal_1_start_kafka.sh"
        exit 1
    fi

    mapfile -t storage_dirs < <(collect_storage_dirs)

    if [ "${#storage_dirs[@]}" -eq 0 ]; then
        echo "[ERROR] Konfigurasi KRaft aktif, tapi metadata.log.dir/log.dirs tidak ditemukan di:"
        echo "        ${KAFKA_CONFIG_FILE}"
        exit 1
    fi

    echo "[INFO] Mode Kafka     : KRaft (${process_roles})"
    echo "[INFO] Storage Kafka :"

    for dir in "${storage_dirs[@]}"; do
        mkdir -p "${dir}"
        echo "       - ${dir}"
        if [ -r "${dir}/meta.properties" ]; then
            metadata_found=1
        fi
    done

    if [ "${metadata_found}" -eq 1 ]; then
        echo "[INFO] Storage KRaft sudah terformat."
        return 0
    fi

    echo "[INFO] meta.properties belum ditemukan. Storage Kafka akan diformat otomatis."
    cluster_id="${KAFKA_CLUSTER_ID:-$("${KAFKA_STORAGE_SCRIPT}" random-uuid)}"
    format_mode="$(resolve_format_mode "${process_roles}")"
    echo "[INFO] Cluster ID     : ${cluster_id}"
    if [ -n "${format_mode}" ]; then
        echo "[INFO] Mode format    : ${format_mode}"
        "${KAFKA_STORAGE_SCRIPT}" format -t "${cluster_id}" "${format_mode}" -c "${KAFKA_CONFIG_FILE}"
    else
        "${KAFKA_STORAGE_SCRIPT}" format -t "${cluster_id}" -c "${KAFKA_CONFIG_FILE}"
    fi
    echo "[OK] Storage KRaft berhasil disiapkan."
}

echo "============================================================"
echo "Terminal 1 - Menyalakan Kafka"
echo "Layanan ini harus aktif lebih dulu sebelum terminal lain jalan."
echo "============================================================"
echo "Lokasi Kafka    : ${KAFKA_HOME}"
echo "File konfigurasi: ${KAFKA_CONFIG_FILE}"
echo "Cara berhenti   : Tekan Ctrl+C"
echo "============================================================"

if [ ! -x "${KAFKA_SERVER_SCRIPT}" ]; then
    echo "[ERROR] File Kafka tidak ditemukan:"
    echo "        ${KAFKA_SERVER_SCRIPT}"
    echo
    echo "Solusi:"
    echo "1. Pastikan Kafka sudah di-install."
    echo "2. Jika folder Kafka bukan di ~/kafka, jalankan:"
    echo "   KAFKA_HOME=/lokasi/kafka ./terminal_1_start_kafka.sh"
    exit 1
fi

if [ ! -f "${KAFKA_CONFIG_FILE}" ]; then
    echo "[ERROR] File konfigurasi Kafka tidak ditemukan:"
    echo "        ${KAFKA_CONFIG_FILE}"
    echo
    echo "Solusi:"
    echo "1. Pastikan file konfigurasi benar."
    echo "2. Jika ingin memakai file lain, jalankan:"
    echo "   KAFKA_CONFIG_FILE=/lokasi/server.properties ./terminal_1_start_kafka.sh"
    exit 1
fi

ensure_kraft_storage

echo "[INFO] Kafka sedang dijalankan. Mohon tunggu sampai siap."
echo

cd "${KAFKA_HOME}"
exec "${KAFKA_SERVER_SCRIPT}" "${KAFKA_CONFIG_FILE}"
