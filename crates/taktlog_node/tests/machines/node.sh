#!/bin/bash
# Runs at each start of a machine that has a node. The address of the client comes from the
# metadata of the machine.
set -u
meta() { curl -sf -H 'Metadata-Flavor: Google' "http://metadata.google.internal/computeMetadata/v1/instance/$1"; }
D=/dev/disk/by-id/google-data
mkdir -p /data /opt/t
blkid $D || mkfs.ext4 -q $D
mountpoint -q /data || mount $D /data
B=http://$(meta attributes/client):8000
if [ ! -f /opt/t/ok ]; then
  until curl -sf "$B/ok" -o /dev/null; do sleep 5; done
  for f in agent.py taktlog-test-node taktlog no_sync.so; do
    until curl -sf "$B/$f" -o "/opt/t/$f"; do sleep 2; done
  done
  chmod +x /opt/t/taktlog-test-node /opt/t/taktlog
  touch /opt/t/ok
  sync
fi
IP=$(meta network-interfaces/0/ip)
systemd-run --unit=agent -p Restart=always -p LimitNOFILE=1048576 \
  python3 /opt/t/agent.py "$IP:7000" /data /opt/t /opt/t/no_sync.so
