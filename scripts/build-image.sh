#!/bin/bash
# build-image.sh DOCKERFILE TAG: build the video MLNode image from mlnode/packages/api/Dockerfile.video
# of the gonka repository. The Dockerfile takes the plugin from GitHub at a pinned commit, so the
# build context holds the Dockerfile only.
#   GV=/root/gv bash build-image.sh /root/gv/build/Dockerfile.video ghcr.io/gonka-ai/mlnode:4.1.0-cu12-video-rc2
G=${GV:?set GV to the work folder}
FILE=${1:?Dockerfile}; TAG=${2:?image tag}
mkdir -p $G/logs $G/build-context && cp "$FILE" $G/build-context/Dockerfile.video
DOCKER_BUILDKIT=1 docker build --progress=plain -t "$TAG" -f $G/build-context/Dockerfile.video \
  --build-arg MLNODE_RELEASE_VERSION="${TAG##*:}" $G/build-context > $G/logs/build-image.log 2>&1
echo "BUILD-EXIT $? $(date -u +%T)"
docker image inspect "$TAG" --format '{{.Id}} {{.Size}}' | awk '{printf "IMAGE %s %.1f GB\n", $1, $2/1e9}'
docker builder prune -af > /dev/null 2>&1
df -h / | tail -1
