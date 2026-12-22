#!/bin/bash
set -o pipefail

FIFO_PATH="${FIFO_PATH:-/dev/shm/new_clip.fifo}"

cleanup() {
  trap - INT TERM EXIT
  kill $(jobs -p) 2>/dev/null || true
  wait 2>/dev/null || true
}
trap cleanup INT TERM EXIT

ffmpeg -loglevel error -fflags +discardcorrupt -i "$FIFO_PATH" \
  -c:v copy -bsf:v 'setts=dts=N/(20*TB):pts=N/(20*TB)' -f mpegts - \
  | ffmpeg -loglevel error -re -i - -c:v copy -f rtsp -rtsp_transport tcp 'rtsp://127.0.0.1:8554/comma_dashcam' &
wait $!
