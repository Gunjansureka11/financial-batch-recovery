#!/bin/bash
# Starts the database (if stopped) and Airflow.  Usage: ./start.sh
source "$(dirname "$0")/env.sh"
pg_ctl status >/dev/null 2>&1 || pg_ctl -l "$PGDATA/server.log" start
airflow standalone
