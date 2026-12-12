# A one-node Slurm cluster, Ubuntu 24.04's Slurm 23.11, that make
# test-slurm runs the real-Slurm tests in, as the capture of
# backend/slurm/testdata ran its own, from the same base image, pinned by
# its digest. The image holds Slurm's packages, and nothing of this
# repository's: it is built from this file alone, with no context, and
# make test-slurm runs entrypoint.sh, which sets up the cluster, from the
# repository it mounts in the container (--entrypoint /bin/bash), so that
# a change to it needs no new image, and CI's cache, keyed by this file
# alone, keeps the image it built.
FROM ubuntu@sha256:fe81560990fae86dc4743202b2cb4d3df98d0bcf949173cecef15ce1127ef852

ENV DEBIAN_FRONTEND=noninteractive
SHELL ["/bin/bash", "-o", "pipefail", "-c"]

# The packages are the Ubuntu archive's as its snapshot of SNAPSHOT has
# them, so that the image builds again the same. The snapshot is served
# over HTTPS only, and the base image has no CA certificates, so
# ca-certificates comes first from noble's release pocket, which never
# changes. apt checks the archive's signatures either way.
# The key munge's package makes as it is installed goes, and so do the
# host keys openssh-server's makes, so that the image, which CI keeps in
# its cache, holds none: each container makes its own (entrypoint.sh),
# whose sshd is the login node that the tests of a member with a host
# reach over SSH.
ARG SNAPSHOT=20261120T000000Z
RUN cp /etc/apt/sources.list.d/ubuntu.sources /tmp/ubuntu.sources \
 && printf '%s\n' 'Types: deb' 'URIs: http://archive.ubuntu.com/ubuntu/' 'Suites: noble' 'Components: main' \
      'Signed-By: /usr/share/keyrings/ubuntu-archive-keyring.gpg' > /etc/apt/sources.list.d/ubuntu.sources \
 && apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && printf '%s\n' 'Types: deb' 'URIs: http://archive.ubuntu.com/ubuntu/' 'Suites: noble noble-updates noble-security' \
      'Components: main universe' 'Signed-By: /usr/share/keyrings/ubuntu-archive-keyring.gpg' > /etc/apt/sources.list.d/ubuntu.sources \
 && apt-get -o Acquire::Retries=5 update --snapshot "$SNAPSHOT" \
 && apt-get -o Acquire::Retries=5 install --snapshot "$SNAPSHOT" -y --no-install-recommends \
      slurm-wlm slurmctld slurmd slurm-client slurmdbd munge mariadb-server procps sudo \
      openssh-server openssh-client \
 && mv /tmp/ubuntu.sources /etc/apt/sources.list.d/ubuntu.sources \
 && rm -rf /var/lib/apt/lists/* \
 && dpkg-query -W -f '${Package} ${Version}\n' > /usr/share/meridian-slurm-packages.txt \
 && rm -f /etc/munge/munge.key /etc/ssh/ssh_host_*_key /etc/ssh/ssh_host_*_key.pub \
 && userdel --remove ubuntu
