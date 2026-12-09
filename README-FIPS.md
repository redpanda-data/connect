# README (FIPS tar.gz archive)

This tar contains the redpanda-connect-fips binary that `rpk-fips`
installs as its managed Connect plugin. It is a static binary built
with the CMVP-certified Go Cryptographic Module, with FIPS 140-3 mode
on by default, so it needs no OpenSSL or other files from `rpk-fips`.
The `redpanda-connect-fips` RPM and debian packages install the same
binary.
