#!/usr/bin/env bash
# Prepare a fresh Ubuntu 24.04 machine to run the benchmarks.
#
#   git clone https://github.com/livendb/benchmarks && cd benchmarks
#   ./scripts/setup-ubuntu.sh
#
# Installs the build tools, Docker and the dataset dependencies, installs Rust
# if it is missing, builds the harness and records the machine in
# results/machine.md. Safe to run again.
set -euo pipefail

cd "$(dirname "$0")/.."

if ! grep -q '^ID=ubuntu' /etc/os-release; then
  echo "This script is for Ubuntu. See README.md for the requirements." >&2
  exit 1
fi

echo "==> Installing system packages"
sudo apt-get update -y
sudo apt-get install -y \
  build-essential clang libclang-dev cmake pkg-config git curl \
  docker.io docker-compose-v2 \
  python3-h5py python3-numpy

echo "==> Docker"
sudo systemctl enable --now docker
if ! id -nG "$USER" | grep -qw docker; then
  sudo usermod -aG docker "$USER"
  NEED_RELOGIN=1
fi

echo "==> Rust"
if ! command -v cargo >/dev/null 2>&1; then
  [ -f "$HOME/.cargo/env" ] || curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
  # shellcheck disable=SC1091
  . "$HOME/.cargo/env"
fi
rustc --version

echo "==> Building the harness (the first build compiles RocksDB)"
cargo build --release

echo "==> Recording the machine in results/machine.md"
mkdir -p results
{
  echo "# Machine"
  echo
  echo "Recorded $(date -u +%Y-%m-%dT%H:%M:%SZ) by scripts/setup-ubuntu.sh."
  echo "Add the provider, instance type and region by hand."
  echo
  echo "| | |"
  echo "|---|---|"
  echo "| Provider / instance type / region | _fill in_ |"
  echo "| CPU | $(lscpu | sed -n 's/^Model name:[[:space:]]*//p' | head -1) |"
  echo "| vCPUs | $(nproc) |"
  echo "| Memory | $(free -h | awk '/^Mem:/ {print $2}') |"
  echo "| OS | $(. /etc/os-release && echo "$PRETTY_NAME") |"
  echo "| Kernel | $(uname -r) |"
  echo "| Rust | $(rustc --version) |"
  echo "| Docker | $(docker --version 2>/dev/null || sudo docker --version) |"
  echo
  echo "Disks:"
  echo
  echo '```'
  lsblk -d -o NAME,SIZE,ROTA,MODEL
  echo '```'
  echo
  echo "Filesystem of the working directory:"
  echo
  echo '```'
  df -hT .
  echo '```'
} > results/machine.md
cat results/machine.md

echo
echo "Setup complete."
if [ "${NEED_RELOGIN:-0}" = 1 ]; then
  echo "Log out and back in (or run 'newgrp docker') before using Docker without sudo."
fi
echo "Next: see 'Running' in README.md, or start with the quick check."
