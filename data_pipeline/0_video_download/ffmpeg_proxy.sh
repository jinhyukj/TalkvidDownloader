#!/usr/bin/env bash
# Wrapper around ffmpeg that injects -http_proxy for SOCKS5 proxy support.
REAL_FFMPEG="/home/work/.local/miniconda3/envs/talkvid-dl/bin/ffmpeg"
PROXY="http://127.0.0.1:8080"
args=()
for arg in "$@"; do
    if [[ "$arg" == "-i" ]]; then
        args+=("-http_proxy" "$PROXY")
    fi
    args+=("$arg")
done
exec "$REAL_FFMPEG" "${args[@]}"
