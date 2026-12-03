#!/bin/sh
set -eu

cd "$(dirname "$0")/../.."
work_dir=${NB_HA_BUILD_DIR:-/var/tmp/netbird-ha-local/bin}
image=${NB_HA_IMAGE:-netbird-ha-local:lab}
mkdir -p "$work_dir"

export GOMAXPROCS=${GOMAXPROCS:-2}
GOOS=linux go build -p "$GOMAXPROCS" -ldflags '-s -w' -o "$work_dir/" ./combined ./signal ./relay ./infrastructure_files/ha-lab/dataplane
docker build --file infrastructure_files/ha-lab/Dockerfile --tag "$image" "$work_dir"
