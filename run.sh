#!/usr/bin/env bash
set -e
cd "$(dirname "$0")"

if [ ! -x ".venv/bin/python" ]; then
    echo "[1/2] 首次运行，正在创建虚拟环境..."
    python3 -m venv .venv
    echo "[2/2] 正在安装依赖..."
    .venv/bin/python -m pip install -q --upgrade pip
    .venv/bin/python -m pip install -q -r requirements.txt
    echo "准备完成！"
    echo
fi

.venv/bin/python download_minute.py "$@"
