#!/bin/bash
# uso: ./run_nb.sh <carpeta> <notebook-sin-extension> [timeout_s]   (necesita el kernel «rdd-env» de Jupyter)
cd "$(dirname "$0")/$1" || exit 1
python -m jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=${3:-1800} "$2.ipynb" 2>&1 | grep -v "WARN\|WARNING\|log4j\|setLogLevel\|Setting default" | tail -25
