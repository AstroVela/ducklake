#!/usr/bin/env bash
set -euo pipefail

if (($# != 2)); then
    printf '%s\n' 'Usage: scripts/build_vane_vortex_dynamic_deps.sh BUILD_DIR VANE_PIC_CODEC_PREFIX' >&2
    exit 2
fi
mkdir -p "$1"
build_root=$(cd "$1" && pwd)
codecs=$(cd "$2" && pwd)
parallel=${CMAKE_BUILD_PARALLEL_LEVEL:-2}
prefix="$build_root/prefix"
export CCACHE_DIR=${CCACHE_DIR:-"$build_root/ccache"}
export CCACHE_TEMPDIR=${CCACHE_TEMPDIR:-"$build_root/ccache-tmp"}
for input in lib/lib{snappy,lz4,z,bz2,zstd}.a \
    include/{bzlib,lz4,lz4hc,snappy,snappy-stubs-public,zlib,zconf,zstd,zstd_errors,zdict}.h \
    share/snappy/SnappyConfig.cmake; do
    if [[ ! -f "$codecs/$input" ]]; then
        printf 'Missing codec input: %s\n' "$codecs/$input" >&2
        exit 1
    fi
done
exec {build_lock}>"$build_root/.build.lock"
flock "$build_lock"
mkdir -p "$build_root/inputs" "$build_root/sources" "$CCACHE_DIR" "$CCACHE_TEMPDIR"

prepare_source() (
    local name=$1 repository=$2 revision=$3 expected=$4
    local archive="$build_root/inputs/$name.tar.gz"
    local source="$build_root/sources/$name"
    local build="$build_root/$name-build"
    local staging extraction
    if [[ ! -f "$archive" ]]; then
        curl --fail --location --silent --show-error \
            "https://codeload.github.com/$repository/tar.gz/$revision" --output "$archive.partial"
        mv "$archive.partial" "$archive"
    fi
    printf '%s  %s\n' "$expected" "$archive" | sha256sum --check
    staging=$(mktemp -d "$build_root/sources/$name.XXXXXX")
    trap 'rm -rf -- "$staging"' EXIT
    extraction="$staging/source"
    mkdir "$extraction"
    tar -xzf "$archive" --strip-components=1 -C "$extraction"
    if [[ -e "$source" || -L "$source" ]]; then
        if [[ ! -d "$source" || -L "$source" ]] ||
            ! diff -qr --no-dereference -- "$extraction" "$source" >/dev/null; then
            printf 'Extracted %s source does not match its verified archive: %s\n' "$name" "$source" >&2
            exit 1
        fi
    else
        # Restored archive timestamps can be older than the cached objects.
        if [[ -e "$build" || -L "$build" ]]; then
            mv -T -- "$build" "$staging/previous-build"
            printf 'Invalidated the %s build cache before restoring its sources\n' "$name"
        fi
        mv -T -- "$extraction" "$source"
    fi
)
prepare_source onetbb uxlfoundation/oneTBB 8b829acc65569019edb896c5150d427f288e8aba \
    51d423abf3fb78c69c12c2a2e57187452cb977ff2f6308647bc125da24836816
prepare_source rocksdb facebook/rocksdb 49ce8a1064dd1ad89117899839bf136365e49e79 \
    381c67bc3d0d2332a0b5201dcc7d3b9be5575f1537ac1a4fa324cdef046f2ecb

xxhash_notice() {
    awk -v expected="$2" '
        /^( \* |   )xxHash - Extremely Fast Hash algorithm$/ {
            if (count++) print ""
            notice = 1
        }
        notice && /^ ?\*\// { notice = 0 }
        notice { sub(/^( \* ?|   )/, ""); print }
        END { if (notice || count != expected) exit 1 }
    ' "$1"
}
mkdir -p "$build_root/notices"
cp "$build_root/sources/onetbb/third-party-programs.txt" "$build_root/notices/oneTBB-third-party-programs.txt"
{
    xxhash_notice "$build_root/sources/rocksdb/util/xxhash.cc" 1
    printf '\n'
    xxhash_notice "$build_root/sources/rocksdb/util/xxhash.h" 1
    printf '\n'
    xxhash_notice "$build_root/sources/rocksdb/util/xxph3.h" 2
} > "$build_root/notices/RocksDB-xxHash.txt"

install_root=$(mktemp -d "$build_root/.install.XXXXXX")
cleanup_install() {
    if [[ ! -e "$prefix" && ! -L "$prefix" ]] &&
        [[ -e "$install_root/previous" || -L "$install_root/previous" ]]; then
        mv -T --no-copy -- "$install_root/previous" "$prefix" || return
    fi
    rm -rf -- "$install_root"
}
trap cleanup_install EXIT

cmake -G Ninja -S "$build_root/sources/onetbb" -B "$build_root/onetbb-build" \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
    -DCMAKE_POLICY_VERSION_MINIMUM=3.5 \
    -DCMAKE_INSTALL_PREFIX="$prefix" -DCMAKE_INSTALL_LIBDIR=lib \
    -DBUILD_SHARED_LIBS=OFF -DTBB_TEST=OFF -DTBB_STRICT=OFF -DTBBMALLOC_BUILD=OFF
cmake --build "$build_root/onetbb-build" --parallel "$parallel"
cmake --install "$build_root/onetbb-build" --prefix "$install_root/prefix"

cmake -G Ninja -S "$build_root/sources/rocksdb" -B "$build_root/rocksdb-build" \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
    -DCMAKE_INSTALL_PREFIX="$prefix" -DCMAKE_INSTALL_LIBDIR=lib \
    -DCMAKE_PREFIX_PATH="$codecs" -DPORTABLE=ON -DROCKSDB_BUILD_SHARED=OFF -DUSE_RTTI=ON \
    -DFAIL_ON_WARNINGS=OFF -DWITH_GFLAGS=OFF -DWITH_LIBURING=OFF -DWITH_TESTS=OFF \
    -DWITH_BENCHMARK_TOOLS=OFF -DWITH_CORE_TOOLS=OFF -DWITH_TOOLS=OFF \
    -DWITH_SNAPPY=ON -DWITH_LZ4=ON -DWITH_ZLIB=ON -DWITH_BZ2=ON -DWITH_ZSTD=ON \
    -DSnappy_DIR="$codecs/share/snappy" \
    -Dlz4_INCLUDE_DIRS="$codecs/include" -Dlz4_LIBRARIES="$codecs/lib/liblz4.a" \
    -DZLIB_INCLUDE_DIR="$codecs/include" -DZLIB_USE_STATIC_LIBS=ON \
    -DZLIB_LIBRARY_RELEASE="$codecs/lib/libz.a" \
    -DBZIP2_INCLUDE_DIR="$codecs/include" -DBZIP2_LIBRARY_RELEASE="$codecs/lib/libbz2.a" \
    -Dzstd_INCLUDE_DIRS="$codecs/include" -Dzstd_LIBRARIES="$codecs/lib/libzstd.a"
cmake --build "$build_root/rocksdb-build" --target rocksdb --parallel "$parallel"
cmake --install "$build_root/rocksdb-build" --prefix "$install_root/prefix"

if [[ -d "$prefix" && ! -L "$prefix" ]] &&
    diff -qr --no-dereference -- "$install_root/prefix" "$prefix" >/dev/null; then
    exit 0
fi
# A changed installed header can carry the same archive timestamp as the old one.
find "$install_root/prefix" -type f -exec touch -- {} +
if [[ -e "$prefix" || -L "$prefix" ]]; then
    mv -T --no-copy -- "$prefix" "$install_root/previous"
fi
mv -T --no-copy -- "$install_root/prefix" "$prefix"
