# Read version
read_version() {
   APP_VERSION=$(awk '/version =/ { print $3 }' build.gradle | tr -d "'")
}

# A version with a suffix (3.0.0-beta.1) is a pre-release.
is_prerelease() {
   [[ "$APP_VERSION" == *-* ]]
}
