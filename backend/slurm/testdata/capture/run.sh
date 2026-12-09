#!/bin/bash
# run.sh <release-image> <out-dir> acct|noacct: builds the image of
# Dockerfile.<release-image>, runs capture.sh in a container of it, and
# copies what it captured to <out-dir>. As the user who runs Docker, from
# this directory.
# A fourth argument, 17, has capture.sh take only the captures from 17
# on. A file <out-dir> already has is kept as it is, and one captured
# again that differs from it is said, and left where it was copied out
# to: what was captured is never captured over. An empty file, and
# slurmdbd.conf, which holds the database's password, are left out.
# A fourth argument of 21 has it take those from 21 on.
# A fourth argument of 60 has it take those from 60 on.
# A fourth argument of 75 has it take those from 75 on.
set -eu
image=$1 out=$2 acct=$3
name=slurm-capture-$image-$acct
name=$name-$$
acct="$acct ${4:-}"
docker build -q -t slurm-capture:$image -f Dockerfile.$image . >/dev/null
docker rm -f $name >/dev/null 2>&1 || true
docker run --name $name --privileged --init --hostname n1 -v "$PWD:/scripts:ro" slurm-capture:$image /scripts/capture.sh $acct
mkdir -p "$out"
final=$out
out=$(mktemp -d)
docker cp $name:/out/. "$out"
docker rm -f $name >/dev/null
for f in "$out"/*; do
  b=$(basename "$f")
  if [ ! -s "$f" ] || [ "$b" = slurmdbd.conf ]; then
    continue
  elif [ ! -e "$final/$b" ]; then
    cp "$f" "$final/$b"
  elif ! cmp -s "$f" "$final/$b"; then
    echo "run.sh: $b differs from the one in $final, which is kept: the new one is in $out" >&2
  fi
done
