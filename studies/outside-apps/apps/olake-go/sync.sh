#!/bin/sh
set -eu

if [ ! -s /config/available_streams.json ]; then
    ./olake discover --config /config/source.json --destination /config/destination.json
fi

set -- sync --config /config/source.json --destination /config/destination.json \
    --available-streams /config/available_streams.json --selected-streams /config/selection.json
if [ -s /config/state.json ]; then
    set -- "$@" --state /config/state.json
fi
exec ./olake "$@"
