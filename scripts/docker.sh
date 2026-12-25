#!/bin/bash

set -e

source $(dirname "$0")/version.sh

# Trigger read version
read_version
echo "Version: $APP_VERSION"

if is_prerelease; then
  # A pre-release never becomes "latest".
  docker build -t adaptivescale/rosetta:$APP_VERSION -f Dockerfile .
else
  docker build -t adaptivescale/rosetta:latest -t adaptivescale/rosetta:$APP_VERSION -f Dockerfile .
  docker push adaptivescale/rosetta:latest
fi
docker push adaptivescale/rosetta:$APP_VERSION
