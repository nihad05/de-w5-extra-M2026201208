#!/usr/bin/env bash
cd "$(dirname "$0")/.."
for cmd in "$@"; do
  printf '\033[1;32m%s\033[0m:\033[1;34m%s\033[0m$ %s\n' "$(whoami)" "${PWD/#$HOME/~}" "$cmd"
  eval "$cmd"
done
