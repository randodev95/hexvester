# Build Stage
FROM rust:1.75-slim-bookworm as builder

WORKDIR /usr/src/hexvester
COPY . .

# Install build dependencies
RUN apt-get update && apt-get install -y pkg-config libssl-dev libc6-dev && rm -rf /var/lib/apt/lists/*

# Build optimized binary
RUN cargo build --release

# Runtime Stage
FROM debian:bookworm-slim

# Install runtime dependencies
RUN apt-get update && apt-get install -y libssl3 ca-certificates && rm -rf /var/lib/apt/lists/*

# Copy binary from builder
COPY --from=builder /usr/src/hexvester/target/release/hexvester /usr/local/bin/hexvester

# Set home directory for hexvester state
ENV HOME=/root
WORKDIR /root

# Default volume for data and state
VOLUME ["/root/.hexvester"]

# Start the service in the foreground
ENTRYPOINT ["hexvester"]
CMD ["start"]
