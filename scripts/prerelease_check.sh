#!/bin/bash

# Says whether this run publishes a pre-release: the version has a suffix (3.0.0-beta.1) and
# its tag does not exist yet. Written to the step output "publish" (true or false).

set -e

source $(dirname "$0")/version.sh

# Trigger read version
read_version
echo "Version: $APP_VERSION"

publish=false
if is_prerelease; then
  set +e
  git ls-remote --exit-code --tags origin "refs/tags/v$APP_VERSION" > /dev/null
  found=$?
  set -e
  if [ $found == 0 ]; then
    echo "v$APP_VERSION is already published - nothing to publish"
  elif [ $found == 2 ]; then
    echo "v$APP_VERSION will be published as a pre-release"
    publish=true
  else
    echo "Could not read the tags of the repository"
    exit 1
  fi
else
  echo "$APP_VERSION is not a pre-release - it is released from main"
fi

echo "publish=$publish" >> "$GITHUB_OUTPUT"
