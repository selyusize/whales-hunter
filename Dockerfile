FROM rust:1.100.1-slim-trixie@sha256:bdf548b9314415469f081d13981d641e7720fb716ca288af2006993cdf8fd819 AS build
WORKDIR /src/hunters/whales
COPY hunters/whales/Cargo.toml hunters/whales/Cargo.lock ./
COPY hunters/whales/src/lib.rs ./src/lib.rs
RUN cargo fetch --locked
COPY hunters/whales/config ./config
COPY hunters/whales/src ./src
RUN cargo build --release --locked --offline

FROM debian:trixie-slim@sha256:62bd423aeee912639ca8ee681c2b762cb3e25137e0a92b20be455898a9f034ad
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /src/hunters/whales/target/release/whales /usr/local/bin/whales
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/whales"]
