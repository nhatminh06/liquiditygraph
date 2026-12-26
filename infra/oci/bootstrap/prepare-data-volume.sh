#!/usr/bin/env bash
set -euo pipefail

device=${1:?Usage: prepare-data-volume.sh DEVICE [--initialize]}
mode=${2:-}
mountpoint=/srv/liquiditygraph/data

[[ -b "$device" ]] || { echo "Not a block device: $device" >&2; exit 2; }
[[ $(lsblk -dn -o TYPE "$device") == disk ]] || { echo "Expected a whole disk" >&2; exit 2; }
[[ $(lsblk -nr -o TYPE "$device" | wc -l) -eq 1 ]] || { echo "Disk has partitions; refusing to format it" >&2; exit 2; }
[[ -z $(lsblk -dn -o MOUNTPOINT "$device") ]] || { echo "Device is already mounted" >&2; exit 2; }

filesystem=$(blkid -s TYPE -o value "$device" || true)
if [[ -z "$filesystem" ]]; then
  [[ "$mode" == --initialize ]] || { echo "Blank disk requires explicit --initialize" >&2; exit 2; }
  mkfs.ext4 -F "$device"
  filesystem=ext4
fi
[[ "$filesystem" == ext4 ]] || { echo "Expected ext4, found $filesystem" >&2; exit 2; }

uuid=$(blkid -s UUID -o value "$device")
mkdir -p "$mountpoint"
if ! grep -Fq "UUID=$uuid " /etc/fstab; then
  printf 'UUID=%s %s ext4 defaults,nofail 0 2\n' "$uuid" "$mountpoint" >> /etc/fstab
fi
mount "$mountpoint"
install -d -m 0750 -o ubuntu -g ubuntu "$mountpoint/datasets"
install -d -m 0755 "$mountpoint/k3s-storage"

config=/etc/rancher/k3s/config.yaml
[[ -f "$config" ]] || { echo "K3s config is missing: $config" >&2; exit 2; }
if grep -q '^default-local-storage-path:' "$config"; then
  grep -Fxq "default-local-storage-path: \"$mountpoint/k3s-storage\"" "$config" || {
    echo "K3s storage path differs; refusing to change it" >&2; exit 2;
  }
else
  printf 'default-local-storage-path: "%s/k3s-storage"\n' "$mountpoint" >> "$config"
fi
install -d -m 0755 /etc/systemd/system/k3s.service.d
printf '[Unit]\nRequiresMountsFor=%s\n' "$mountpoint" > /etc/systemd/system/k3s.service.d/data-volume.conf
systemctl daemon-reload
systemctl restart k3s
k3s kubectl -n kube-system rollout restart deployment/local-path-provisioner
k3s kubectl -n kube-system rollout status deployment/local-path-provisioner --timeout=120s
