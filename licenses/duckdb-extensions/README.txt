These notices cover DuckDB's prebuilt iceberg and avro extensions, which the pip
wheel and Dockerfile.source ship in share/spurdb/extensions so Iceberg mode
starts without extensions.duckdb.org. scripts/fetch-duckdb-extensions.sh
downloads them and fails unless each file matches its sha256 in source.json.
pip-release.yaml appends THIRD-PARTY-LICENSES.txt to the wheel's
LICENSE.third-party; Dockerfile.source copies it to
/usr/share/doc/spurdb/DUCKDB-EXTENSIONS-LICENSES.txt. The cargo-dist archives
do not carry the extensions, so their notices do not include these.

The component list comes from the shipped binaries, not from each extension's
vcpkg.json, which names build inputs the release build does not link (iceberg's
lists the AWS SDK, curl and OpenSSL; none are in the binary). iceberg contains
duckdb-iceberg, CRoaring and DuckDB core code at the same revision as
licenses/duckdb, whose notices already cover it. avro contains duckdb-avro,
avro-c (duckdb/duckdb-avro-c) and the jansson, zlib, snappy, liblzma, zstd and
bzip2 it links. zlib, zstd, liblzma and bzip2 versions are read from strings in
the binaries; CRoaring, Jansson and Snappy carry none, so theirs come from the
vcpkg baseline DuckDB's extension build used (cd61e1e2), with no overlay port
or override for them in the extension groups they were built in. zstd is
distributed under BSD-3-Clause.

To update for a new DuckDB version: download the new files for all four
platforms, list what they link (llvm-nm -C, strings: library symbols and
embedded version strings), resolve versions the binaries do not carry from the
vcpkg baseline and overlay ports of that DuckDB release's extension build, then
collect each license verbatim at that version. Update source.json (version,
sha256 per platform, source revisions) and THIRD-PARTY-LICENSES.txt together.
