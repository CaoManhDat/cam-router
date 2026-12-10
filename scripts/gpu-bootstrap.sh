#!/usr/bin/env bash
# Prepare a fresh rented GPU VM for scripts/gpu-run.sh. Ubuntu 22.04/24.04
# with NVIDIA drivers already installed (Lambda Stack, most GPU VM images).
#
#   git clone <repo> cam-router && cd cam-router && ./scripts/gpu-bootstrap.sh
#
# Installs only what is missing: Docker, NVIDIA Container Toolkit, kind,
# kubectl, Rust, build deps. Then checks that a container can see the GPUs.
# Needs root (sudo). Must be a VM, not a container pod: kind runs nested
# containers and gpu-run.sh starts GPU containers with `docker run --gpus`.
set -Eeuo pipefail

KIND_VERSION=${KIND_VERSION:-v0.33.0}
KUBECTL_VERSION=${KUBECTL_VERSION:-v1.37.3}
ARCH=$(dpkg --print-architecture)   # amd64 | arm64

log() { printf '[bootstrap] %s\n' "$*"; }
have() { command -v "$1" >/dev/null 2>&1; }

[[ -f /.dockerenv ]] && { echo "this looks like a container, not a VM; kind needs a VM" >&2; exit 1; }
have nvidia-smi || { echo "nvidia-smi missing: use a GPU VM image with drivers installed" >&2; exit 1; }
nvidia-smi -L

sudo apt-get update -qq
sudo apt-get install -y -qq build-essential pkg-config libssl-dev curl git python3 ca-certificates >/dev/null

if ! have docker; then
  log "installing Docker"
  curl -fsSL https://get.docker.com | sudo sh
fi
sudo usermod -aG docker "$USER" || true

if ! dpkg -s nvidia-container-toolkit >/dev/null 2>&1; then
  log "installing NVIDIA Container Toolkit"
  curl -fsSL https://nvidia.github.io/libnvidia-container/gpgkey \
    | sudo gpg --dearmor -o /usr/share/keyrings/nvidia-container-toolkit-keyring.gpg
  curl -fsSL https://nvidia.github.io/libnvidia-container/stable/deb/nvidia-container-toolkit.list \
    | sed 's#deb https://#deb [signed-by=/usr/share/keyrings/nvidia-container-toolkit-keyring.gpg] https://#g' \
    | sudo tee /etc/apt/sources.list.d/nvidia-container-toolkit.list >/dev/null
  sudo apt-get update -qq
  sudo apt-get install -y -qq nvidia-container-toolkit >/dev/null
fi
sudo nvidia-ctk runtime configure --runtime=docker >/dev/null
sudo systemctl restart docker

if ! have kind; then
  log "installing kind $KIND_VERSION"
  sudo curl -fsSLo /usr/local/bin/kind "https://kind.sigs.k8s.io/dl/$KIND_VERSION/kind-linux-$ARCH"
  sudo chmod +x /usr/local/bin/kind
fi
if ! have kubectl; then
  log "installing kubectl $KUBECTL_VERSION"
  sudo curl -fsSLo /usr/local/bin/kubectl "https://dl.k8s.io/release/$KUBECTL_VERSION/bin/linux/$ARCH/kubectl"
  sudo chmod +x /usr/local/bin/kubectl
fi
if ! have cargo && [[ ! -x "$HOME/.cargo/bin/cargo" ]]; then
  log "installing Rust"
  curl -fsSL https://sh.rustup.rs | sh -s -- -y --profile minimal >/dev/null
fi

# kind's default inotify limits are too low for several clusters' worth of
# pods on some images; raise them (harmless otherwise).
sudo sysctl -q fs.inotify.max_user_watches=524288 fs.inotify.max_user_instances=512

log "checking GPU visibility from a container"
sudo docker run --rm --gpus all ubuntu:24.04 nvidia-smi -L

# Prefetch the engine image and model weights outside gpu-run.sh's wall
# clock (both are large; the download time is paid either way, but it
# should not eat the benchmark's 2 h budget). PREFETCH=0 skips.
if [[ "${PREFETCH:-1}" == 1 ]]; then
  VLLM_IMAGE=${VLLM_IMAGE:-vllm/vllm-openai:latest}
  MODEL=${MODEL:-Qwen/Qwen3-8B}
  HF_HOME=${HF_HOME:-$HOME/.cache/huggingface}
  mkdir -p "$HF_HOME"
  log "pulling $VLLM_IMAGE"
  sudo docker pull "$VLLM_IMAGE"
  log "downloading $MODEL into $HF_HOME"
  sudo docker run --rm --entrypoint python3 \
    -v "$HF_HOME:/root/.cache/huggingface" ${HF_TOKEN:+-e HF_TOKEN} \
    "$VLLM_IMAGE" -c "from huggingface_hub import snapshot_download; print(snapshot_download('$MODEL'))"
fi

log "ready. Log out and back in (docker group), then:"
log "  MODE=gpu PRICE_PER_HOUR=<hourly price> ./scripts/gpu-run.sh"
