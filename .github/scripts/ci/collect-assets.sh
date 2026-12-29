#!/usr/bin/env bash
# Gather the downloaded artifacts into one directory, generate SHA256SUMS and
# verify the count.
#
# Usage: .github/scripts/ci/collect-assets.sh <version> <artifact_root> <out_dir>
set -euo pipefail

version="${1:?usage: collect-assets.sh <version> <artifact_root> <out_dir>}"
artifact_root="${2:?}"
out_dir="${3:?}"

# nupkg/snupkg/wheel/jar filenames use the base version (prerelease suffix
# stripped) — the same value check-version.sh enforces on the source version
# fields. dotnet-libs.zip, python-sdist.tar.gz and the 13 native archives use the
# full tag version.
base_version="${version%%-*}"

rm -rf "$out_dir"
mkdir -p "$out_dir"

# Artifacts arrive as <artifact_root>/<artifact-name>/<file>.
# int2dds-ffi-*.tar.gz is the vendor tarball built by the ffi-vendor job. It
# goes to a different repository's releases, not this one's, so it must not land
# here -- it would be a 28th file and trip the count check below.
find "$artifact_root" -type f \
  \( -name '*.tar.gz' -o -name '*.zip' -o -name '*.nupkg' -o -name '*.snupkg' -o -name '*.whl' \
     -o -name '*.jar' -o -name '*.spdx.json' -o -name '*.cdx.json' \) \
  -not -name 'int2dds-ffi-*' \
  -exec cp {} "$out_dir/" \;

# The sdist comes out of python -m build as int2dds-<base_version>.tar.gz, which
# looks like a native archive with the platform missing. Rename the release copy
# only; the packages-python artifact keeps the PEP 625 name a PyPI upload needs.
sdist="$out_dir/int2dds-$base_version.tar.gz"
if [[ ! -f "$sdist" ]]; then
  echo "ERROR: missing Python sdist int2dds-$base_version.tar.gz" >&2
  exit 1
fi
mv "$sdist" "$out_dir/int2dds-$version-python-sdist.tar.gz"

expected=27
actual="$(find "$out_dir" -maxdepth 1 -type f | wc -l | tr -d ' ')"
if [[ "$actual" -ne "$expected" ]]; then
  echo "ERROR: expected $expected release assets, found $actual" >&2
  ls -1 "$out_dir" >&2
  exit 1
fi

# Check by name that all 13 native archives are present.
for dist in linux-x86_64 linux-aarch64 linux-armhf \
            linux-x86_64-musl linux-aarch64-musl linux-armhf-musl \
            macos-x86_64 macos-arm64 macos-universal2; do
  if [[ ! -f "$out_dir/int2dds-$version-$dist.tar.gz" ]]; then
    echo "ERROR: missing archive int2dds-$version-$dist.tar.gz" >&2
    exit 1
  fi
done
for dist in windows-x86_64 windows-i686 windows-aarch64 windows-x86_64-gnu; do
  if [[ ! -f "$out_dir/int2dds-$version-$dist.zip" ]]; then
    echo "ERROR: missing archive int2dds-$version-$dist.zip" >&2
    exit 1
  fi
done

# Screening the remaining 12 (3 C# + 8 Python + 1 Java) by total count alone would
# let a wrong filename (e.g. base/full version confusion) pass, because the count
# is still 27. Check these 12 by exact name too.
for f in "Int2Dds.$base_version.nupkg" \
         "Int2Dds.$base_version.snupkg" \
         "Int2Dds-$version-dotnet-libs.zip"; do
  if [[ ! -f "$out_dir/$f" ]]; then
    echo "ERROR: missing C# package $f" >&2
    exit 1
  fi
done

for tag in win_amd64 win_arm64 \
           manylinux_2_28_x86_64 manylinux_2_28_aarch64 \
           macosx_11_0_arm64 macosx_10_12_x86_64 \
           any; do
  if [[ ! -f "$out_dir/int2dds-$base_version-py3-none-$tag.whl" ]]; then
    echo "ERROR: missing Python wheel int2dds-$base_version-py3-none-$tag.whl" >&2
    exit 1
  fi
done
if [[ ! -f "$out_dir/int2dds-$version-python-sdist.tar.gz" ]]; then
  echo "ERROR: missing Python sdist int2dds-$version-python-sdist.tar.gz" >&2
  exit 1
fi

if [[ ! -f "$out_dir/int2dds-api-$base_version.jar" ]]; then
  echo "ERROR: missing Java JAR int2dds-api-$base_version.jar" >&2
  exit 1
fi

for f in "int2dds-$version.spdx.json" "int2dds-$version.cdx.json"; do
  if [[ ! -f "$out_dir/$f" ]]; then
    echo "ERROR: missing SBOM $f" >&2
    exit 1
  fi
done

( cd "$out_dir" && sha256sum ./* > SHA256SUMS )

echo "== release assets =="
ls -1 "$out_dir"
echo "total: $(find "$out_dir" -maxdepth 1 -type f | wc -l | tr -d ' ') files (25 archives + 2 SBOMs + SHA256SUMS)"
