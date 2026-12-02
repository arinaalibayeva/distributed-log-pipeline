#!/usr/bin/env bash
# The one command to run the demo. It sets up a virtualenv with the
# requirements the first time (and again when requirements.txt changes),
# starts the dashboard (which starts the three brokers), one producer per
# service, and the archive and alert consumers, then opens the dashboard in
# the browser. Alerts print here; everything else logs to data/logs/. Press
# Ctrl-C to stop everything. Set NO_BROWSER=1 to skip opening the browser.
set -euo pipefail
cd "$(dirname "$0")/.."

PY=.venv/bin/python
STAMP=.venv/.requirements-installed
if [ ! -x "$PY" ] || [ requirements.txt -nt "$STAMP" ]; then
    if [ ! -x "$PY" ]; then
        command -v python3 > /dev/null || { echo "python3 not found; install Python 3.10 or newer" >&2; exit 1; }
        python3 -c 'import sys; sys.exit(sys.version_info < (3, 10))' \
            || { echo "Python 3.10 or newer is needed; python3 is $(python3 --version)" >&2; exit 1; }
        echo "setting up .venv (first run only)..."
        python3 -m venv .venv
    fi
    echo "installing requirements..."
    "$PY" -m pip install --quiet --disable-pip-version-check -r requirements.txt
    touch "$STAMP"
fi

# A broker already answering means another cluster is running; the new
# brokers couldn't take their ports, and the checks below would be fooled.
for port in 8000 8001 8002 8003; do
    if curl -s -o /dev/null "http://127.0.0.1:$port/"; then
        echo "port $port is already in use; is another cluster running?" >&2
        exit 1
    fi
done

# Brokers start empty, so archive files, logs and producer status from an
# earlier run no longer match.
rm -rf data/archive data/logs data/producers
mkdir -p data/logs

pids=()
cleanup() {
    if [ ${#pids[@]} -gt 0 ]; then
        kill "${pids[@]}" 2>/dev/null || true
        wait "${pids[@]}" 2>/dev/null || true
    fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# The dashboard starts the brokers (logging to data/logs/brokerN.log) so its
# buttons can kill and restart them, and stops them when it stops.
"$PY" -m dashboard.server > data/logs/dashboard.log 2>&1 &
pids+=($!)

echo "starting brokers..."
for port in 8001 8002 8003; do
    ready=0
    for _ in $(seq 600); do  # up to 60 seconds; the first start can be slow
        if curl -sf "http://127.0.0.1:$port/state" > /dev/null; then
            ready=1
            break
        fi
        sleep 0.1
    done
    if [ "$ready" -eq 0 ]; then
        echo "broker on port $port did not start; see data/logs/" >&2
        exit 1
    fi
done
echo "brokers up on ports 8001-8003; dashboard on http://127.0.0.1:8000"
if [ -z "${NO_BROWSER:-}" ]; then
    if command -v open > /dev/null; then open http://127.0.0.1:8000           # macOS
    elif command -v xdg-open > /dev/null; then xdg-open http://127.0.0.1:8000 > /dev/null 2>&1 &  # Linux
    fi
fi

for service in login search upload; do
    "$PY" -m producer.producer "$service" > "data/logs/producer-$service.log" 2>&1 &
    pids+=($!)
done
"$PY" -m consumers.archive > data/logs/archive.log 2>&1 &
pids+=($!)
echo "producers and archive running; logs in data/logs/, archive in data/archive/"

"$PY" -m consumers.alert_consumer &
pids+=($!)
wait
