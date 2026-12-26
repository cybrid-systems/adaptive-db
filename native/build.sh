#!/bin/sh
# native/build.sh — builds native/libadaptive_db_ext.so (aura_ext ABI 1)
set -eu
cd "$(dirname "$0")"
AURA_INCLUDE=${AURA_INCLUDE:-$PWD/include}
AURA_LIB=${AURA_LIB:-$AURA_INCLUDE/../lib}
${CC:-cc} -std=c11 -O3 -Wall -Wextra -shared -fPIC -pthread \
  -I "$AURA_INCLUDE" -I "$AURA_LIB" \
  adb_ext.c -o libadaptive_db_ext.so
echo native/libadaptive_db_ext.so
