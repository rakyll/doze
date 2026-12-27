#!/usr/bin/env bash
# Exports deterministic, digest-pinned Agent Substrate manifests for `doze local`
# at the exact go.ate.dev/substrate version pinned in go.mod.
# Run this script whenever bumping go.ate.dev/substrate in go.mod.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
OUT_DIR="${REPO_ROOT}/internal/local/manifests"
IMAGE_REPO="${SUBSTRATE_IMAGE_REPO:-ghcr.io/agent-substrate/substrate}"
KUBECTL="${KUBECTL:-kubectl}"

if ! command -v "${KUBECTL}" >/dev/null 2>&1; then
  echo "error: ${KUBECTL} not found on PATH (set KUBECTL to override)" >&2
  exit 1
fi
if ! command -v jq >/dev/null 2>&1; then
  echo "error: jq not found on PATH" >&2
  exit 1
fi

VERSION="$(cd "${REPO_ROOT}" && GOWORK=off go list -m -f '{{.Version}}' go.ate.dev/substrate)"
if [[ -z "${VERSION}" ]]; then
  echo "error: could not determine go.ate.dev/substrate version from go.mod" >&2
  exit 1
fi

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

locate_source() {
  if [[ -n "${SUBSTRATE_DIR:-}" && -d "${SUBSTRATE_DIR}/manifests/ate-install" ]]; then
    printf '%s\n' "${SUBSTRATE_DIR}"
    return 0
  fi

  local mod_dir
  mod_dir="$(cd "${REPO_ROOT}" && GOWORK=off go list -m -f '{{.Dir}}' go.ate.dev/substrate 2>/dev/null || true)"
  if [[ -z "${mod_dir}" || ! -d "${mod_dir}/manifests/ate-install" ]]; then
    (cd "${REPO_ROOT}" && GOWORK=off go mod download "go.ate.dev/substrate@${VERSION}") >&2
    mod_dir="$(cd "${REPO_ROOT}" && GOWORK=off go list -m -f '{{.Dir}}' go.ate.dev/substrate)"
  fi
  if [[ -d "${mod_dir}/manifests/ate-install" ]]; then
    echo "==> Using Substrate ${VERSION} manifests from ${mod_dir}..." >&2
    printf '%s\n' "${mod_dir}"
    return 0
  fi

  local src_dir="${TMP_DIR}/src"
  mkdir -p "${src_dir}"
  local tarball_url="https://github.com/agent-substrate/substrate/archive/refs/tags/${VERSION}.tar.gz"
  echo "==> Downloading Substrate ${VERSION} archive from ${tarball_url}..." >&2
  curl -fsSL "${tarball_url}" | tar -xz --strip-components=1 -C "${src_dir}"
  printf '%s\n' "${src_dir}"
}

resolve_ghcr_digest() {
  local name="$1"
  local repo_path="${IMAGE_REPO#ghcr.io/}/${name}"
  local token
  token="$(curl -fsSL "https://ghcr.io/token?service=ghcr.io&scope=repository:${repo_path}:pull" | jq -r '.token')"
  if [[ -z "${token}" || "${token}" == "null" ]]; then
    echo "error: failed to obtain GHCR pull token for ${repo_path}" >&2
    exit 1
  fi
  local digest
  digest="$(
    curl -fsSI \
      -H "Authorization: Bearer ${token}" \
      -H 'Accept: application/vnd.oci.image.index.v1+json' \
      -H 'Accept: application/vnd.oci.image.manifest.v1+json' \
      -H 'Accept: application/vnd.docker.distribution.manifest.list.v2+json' \
      -H 'Accept: application/vnd.docker.distribution.manifest.v2+json' \
      "https://ghcr.io/v2/${repo_path}/manifests/${VERSION}" |
      tr -d '\r' |
      awk 'tolower($1) == "docker-content-digest:" { print $2; found = 1 } END { exit !found }'
  )"
  local ref="${IMAGE_REPO}/${name}:${VERSION}@${digest}"
  echo "  ${name} -> ${ref}" >&2
  printf '%s' "${ref}"
}

SRC_DIR="$(locate_source)"

echo "==> Resolving digest-pinned Substrate ${VERSION} images from ${IMAGE_REPO}..." >&2
IMG_PODCERTCONTROLLER="$(resolve_ghcr_digest podcertcontroller)"
IMG_ATEAPI="$(resolve_ghcr_digest ateapi)"
IMG_ATECONTROLLER="$(resolve_ghcr_digest atecontroller)"
IMG_ATELET="$(resolve_ghcr_digest atelet)"
IMG_ATENET="$(resolve_ghcr_digest atenet)"
IMG_ATE_IDP_SERVER="$(resolve_ghcr_digest ate-idp-server)"
IMG_KUBERNETES_SECRETS="$(resolve_ghcr_digest kubernetes-secrets)"
IMG_OBJECTSTORE_PLUGIN="$(resolve_ghcr_digest objectstore-plugin)"
IMG_ATEWORKER_GVISOR="$(resolve_ghcr_digest ateworker-gvisor)"
IMG_ENVOY_DATAPLANE="$(resolve_ghcr_digest envoy-dataplane)"

replace_images() {
  sed \
    -e "s|ko://go.ate.dev/substrate/cmd/podcertcontroller|${IMG_PODCERTCONTROLLER}|g" \
    -e "s|ko://go.ate.dev/substrate/cmd/ateapi|${IMG_ATEAPI}|g" \
    -e "s|ko://go.ate.dev/substrate/cmd/atecontroller|${IMG_ATECONTROLLER}|g" \
    -e "s|ko://go.ate.dev/substrate/cmd/atelet|${IMG_ATELET}|g" \
    -e "s|ko://go.ate.dev/substrate/cmd/atenet|${IMG_ATENET}|g" \
    -e "s|ko://go.ate.dev/substrate/cmd/ate-idp-server|${IMG_ATE_IDP_SERVER}|g" \
    -e "s|ko://go.ate.dev/substrate/cmd/credential-provider/kubernetes-secrets|${IMG_KUBERNETES_SECRETS}|g" \
    -e "s|ko://go.ate.dev/substrate/cmd/objectstore-plugin|${IMG_OBJECTSTORE_PLUGIN}|g" \
    -e "s|ko://go.ate.dev/substrate/cmd/ateworker-gvisor|${IMG_ATEWORKER_GVISOR}|g" \
    -e "s|\${ENVOY_DATAPLANE_IMAGE}|${IMG_ENVOY_DATAPLANE}|g"
}

mkdir -p "${OUT_DIR}"
rm -f "${OUT_DIR}"/*.yaml "${OUT_DIR}/version.txt"
printf '%s\n' "${VERSION}" > "${OUT_DIR}/version.txt"

echo "==> Rendering manifests into ${OUT_DIR}..." >&2

{
  first=1
  for crd in "${SRC_DIR}/manifests/ate-install/generated"/*.yaml; do
    if [[ "${first}" -eq 0 ]]; then
      printf '\n---\n'
    fi
    cat "${crd}"
    first=0
  done
} > "${OUT_DIR}/01-crds.yaml"

replace_images < "${SRC_DIR}/manifests/ate-install/pod-certificate-controller.yaml" \
  > "${OUT_DIR}/02-podcert-controller.yaml"

{
  cat "${SRC_DIR}/manifests/ate-install/sandboxconfig-validation.yaml"
  printf '\n---\n'
  cat "${SRC_DIR}/manifests/ate-install/sandboxconfig-gvisor.yaml"
} > "${OUT_DIR}/03-sandboxconfig.yaml"

"${KUBECTL}" kustomize --load-restrictor=LoadRestrictionsNone \
  "${SRC_DIR}/manifests/ate-install/kind/postgres" > "${OUT_DIR}/04-postgres.yaml"

# Render ate-system Kind overlay and set ate-idp-server --issuer=https://idp.ate-system.svc.
STAGE_IDP="${TMP_DIR}/stage-ate-system"
mkdir -p "${STAGE_IDP}"
"${KUBECTL}" kustomize --load-restrictor=LoadRestrictionsNone \
  "${SRC_DIR}/manifests/ate-install/kind" | replace_images > "${STAGE_IDP}/base.yaml"
cat > "${STAGE_IDP}/kustomization.yaml" <<'EOF'
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - base.yaml
patches:
  - target:
      group: apps
      version: v1
      kind: Deployment
      name: ate-idp-server
      namespace: ate-system
    patch: |-
      - op: add
        path: /spec/template/spec/containers/0/args/-
        value: "--issuer=https://idp.ate-system.svc"
EOF
"${KUBECTL}" kustomize "${STAGE_IDP}" > "${OUT_DIR}/05-ate-system.yaml"

replace_images < "${SRC_DIR}/manifests/egress-credential-injection/k8s-credential-provider.yaml" \
  > "${OUT_DIR}/06-credprovider.yaml"

awk '
  /^[[:space:]]*#ATE_EGRESS_INJECT_FLAGS/ {
    match($0, /^[[:space:]]*/)
    indent = substr($0, RSTART, RLENGTH)
    print indent "- --credential-provider-name=k8s.io"
    print indent "- --credential-provider-address=k8s-credential-provider.ate-system.svc.cluster.local:50051"
    print indent "- --credential-provider-server-name=k8s-credential-provider.ate-system.svc"
    print indent "- --credential-provider-ca-file=/run/servicedns.podcert.ate.dev/trust-bundle.pem"
    print indent "- --credential-provider-client-cert=/run/podidentity.podcert.ate.dev/credential-bundle.pem"
    next
  }
  { print }
' "${SRC_DIR}/manifests/ate-install/atenet-egress.yaml" | replace_images \
  > "${OUT_DIR}/07-atenet-egress.yaml"

cat > "${OUT_DIR}/08-workers.yaml" <<EOF
apiVersion: ate.dev/v1
kind: WorkerPool
metadata:
  name: doze
  namespace: ate-workers
spec:
  replicas: 2
  sandboxClasses:
  - name: gvisor
  workerImage: ${IMG_ATEWORKER_GVISOR}
EOF

# Sanity check: ensure no unresolved ko:// refs or template markers remain.
if grep -rnE 'ko://go\.ate\.dev/substrate|\$\{ENVOY_DATAPLANE_IMAGE\}|#ATE_EGRESS_INJECT_FLAGS' "${OUT_DIR}"/*.yaml; then
  echo "error: unresolved image or marker left in ${OUT_DIR}" >&2
  exit 1
fi

echo "==> Synced Substrate ${VERSION} manifests into ${OUT_DIR}" >&2
