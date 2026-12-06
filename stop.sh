#!/bin/bash
# Stops the database.  Usage: ./stop.sh
source "$(dirname "$0")/env.sh"
pg_ctl stop
