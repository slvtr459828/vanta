#!/usr/bin/env bash
# Kiểm engine `vanta-btree` trên đĩa thật bằng dm-log-writes + ext4 (M3a phase 05). CẦN ROOT và loop device: CHỈ chạy trên
# GitHub Actions (`.github/workflows/realdisk.yml`), KHÔNG chạy ở máy dev.
#
# Dùng (root): realdisk.sh <crashtest-engine> <seed_đầu> <số_chu_kỳ> [e5]
#   Mỗi chu kỳ (một seed): ext4 mới trên `log-writes`, `crashtest-engine run` ghi engine, bị `kill -9` ở thời điểm ngẫu nhiên,
#   umount. Rồi replay log ghi lên một đĩa thứ hai tới MỌI mốc FUA cộng $PREFIXES prefix ngẫu nhiên (E5 chỉ lộ giữa hai mốc
#   flush), mỗi điểm: sao ảnh, mount (ext4 tự phục hồi journal), `crashtest-engine check`. `min_d` của một prefix = số mark
#   `done-<d>` nằm trọn trong prefix (mark thứ i = `done-i`, vì binary phát mark tuần tự; mark cuối do dm-log-writes tự thêm khi remove bị bỏ).
#   Có `e5`: engine gài mutant E5; thành công khi MỘT điểm kiểm báo FAIL (phép kiểm có răng), thất bại nếu không điểm nào lộ.
#   Không có `e5`: mọi điểm phải `ok`; FAIL đầu tiên dừng ngay (exit 1), ảnh đĩa hỏng lưu ở $OUT.
# Cần: replay-log (xfstests) trong PATH, dmsetup, losetup, mkfs.ext4.
set -euo pipefail
BIN=$(realpath "$1"); FIRST=$2; CYCLES=$3; MUTANT=${4:-}
PREFIXES=${PREFIXES:-10}       # prefix ngẫu nhiên mỗi chu kỳ, ngoài các mốc FUA; "all" = mọi prefix 1..N
COMMITS=${COMMITS:-40}         # trần số commit mỗi chu kỳ
KILL_MIN_MS=${KILL_MIN_MS:-250}
KILL_MAX_MS=${KILL_MAX_MS:-600}
OUT=${OUT:-$PWD/realdisk-out}
mkdir -p "$OUT"
W=$(mktemp -d /tmp/realdisk.XXXXXX); MNT=$W/mnt; MNT2=$W/mnt2; mkdir "$MNT" "$MNT2"
LOOPS=()
cleanup() {
  set +e
  mountpoint -q "$MNT2" && umount "$MNT2"
  mountpoint -q "$MNT" && umount "$MNT"
  dmsetup remove lw 2>/dev/null
  for l in "${LOOPS[@]}"; do losetup -d "$l" 2>/dev/null; done
  rm -rf "$W"
}
trap cleanup EXIT
attach() { losetup -f --show "$1"; }

truncate -s 64M "$W/base.img"; mkfs.ext4 -q -F "$W/base.img"
MUTFLAG=(); [ "$MUTANT" = e5 ] && MUTFLAG=(--mutant e5)
checks=0; caught=0

for ((s = FIRST; s < FIRST + CYCLES; s++)); do
  RANDOM=$s
  cp --sparse=always "$W/base.img" "$W/data.img"
  rm -f "$W/log.img"; : > "$W/oracle"; truncate -s 128M "$W/log.img"
  D=$(attach "$W/data.img"); L=$(attach "$W/log.img"); LOOPS+=("$D" "$L")
  dmsetup create lw --table "0 $(blockdev --getsz "$D") log-writes $D $L"
  mount /dev/mapper/lw "$MNT"
  mkdir "$MNT/e"; sync
  "$BIN" run "$MNT/e" "$W/oracle" "$s" "${MUTFLAG[@]}" --mark lw --commits "$COMMITS" > /dev/null 2>&1 &
  pid=$!
  ms=$((KILL_MIN_MS + RANDOM % (KILL_MAX_MS - KILL_MIN_MS + 1)))
  sleep "$(printf '0.%03d' "$ms")"
  kill -9 "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  umount "$MNT"; dmsetup remove lw

  nr=$(replay-log --log "$L" --num-entries)
  # Mọi entry: FUA (điểm cắt ngay sau nó) và MARK (mark thứ i = done-i).
  listing=$(replay-log --log "$L" --replay /dev/null -v |
    awk '/^replaying/ { split($2, a, "@"); if ($0 ~ /FUA/) print "F", a[1]; if ($0 ~ /MARK/) print "M", a[1] }')
  mapfile -t marks < <(awk '$1 == "M" { print $2 }' <<<"$listing")
  # dm-log-writes tự thêm mark cuối khi `dmsetup remove`: chỉ `A` lần đầu của oracle mới có mark `done-<d>` tương ứng.
  nA=$(grep -c '^A ' "$W/oracle")
  marks=("${marks[@]:0:nA}")
  cuts=$( { awk '$1 == "F" { print $2 + 1 }' <<<"$listing"
            echo "$nr"
            [ "$PREFIXES" = all ] && seq 1 "$nr"
            for ((i = 0; i < ${PREFIXES/all/0}; i++)); do echo $((1 + (RANDOM * 32768 + RANDOM) % nr)); done
          } | sort -nu)

  cp --sparse=always "$W/base.img" "$W/replay.img"
  R=$(attach "$W/replay.img"); LOOPS+=("$R")
  prev=0; ncut=0
  for c in $cuts; do
    [ "$c" -ge 1 ] && [ "$c" -le "$nr" ] || continue
    if [ "$c" -gt "$prev" ]; then
      replay-log --log "$L" --replay "$R" --start-entry "$prev" --limit $((c - prev))
      prev=$c
    fi
    min_d=0; for m in "${marks[@]}"; do [ $((m + 1)) -le "$c" ] && min_d=$((min_d + 1)); done
    cp --sparse=always "$R" "$W/check.img"
    if ! mount -o loop "$W/check.img" "$MNT2"; then
      dmesg | tail -5; echo "seed $s cut $c/$nr: mount ext4 lỗi"; gzip -c "$W/check.img" > "$OUT/mountfail-$s-$c.img.gz"; exit 1
    fi
    mkdir -p "$MNT2/e"
    rc=0; res=$(timeout 60 "$BIN" check "$MNT2/e" "$W/oracle" "$min_d" 2>&1) || rc=$?
    umount "$MNT2"
    checks=$((checks + 1)); ncut=$((ncut + 1))
    if [ "$rc" -ne 0 ]; then
      echo "seed $s cut $c/$nr min_d $min_d: $res"
      gzip -c "$W/check.img" > "$OUT/fail-$s-$c.img.gz"; cp "$W/oracle" "$OUT/fail-$s-$c.oracle"
      if [ -n "$MUTANT" ] && [[ "$res" == FAIL* ]]; then caught=1; break 2; fi
      exit 1
    fi
  done
  echo "seed $s: entries $nr marks ${#marks[@]} cuts $ncut ok"
  for l in "$R" "$D" "$L"; do losetup -d "$l"; done; LOOPS=()
done

echo "cycles $CYCLES checks $checks mutant ${MUTANT:-none}"
if [ -n "$MUTANT" ]; then
  [ "$caught" = 1 ] || { echo "E5 KHÔNG bị bắt trong $CYCLES chu kỳ ($checks điểm)"; exit 1; }
  echo "E5 bị bắt (đúng kỳ vọng)"
fi
