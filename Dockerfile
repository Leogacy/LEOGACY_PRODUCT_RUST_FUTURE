# =========================
# Stage 1: Build Rust Binary
# =========================
FROM rust:1.81 as builder

WORKDIR /app

# Install dependencies (if needed by your crates)
RUN apt-get update && apt-get install -y pkg-config libssl-dev

# Copy Cargo files first (for caching)
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && echo "fn main() {}" > src/main.rs
RUN cargo build --release || true

# Copy full source
COPY . .
RUN cargo build --release

# =========================
# Stage 2: Runtime
# =========================
FROM debian:bookworm-slim

# Install runtime dependencies
RUN apt-get update && apt-get install -y libssl3 ca-certificates && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy Rust binary
COPY --from=builder /app/target/release/Spot-Match-Engine /app/spot-match-engine

# Expose your app port
EXPOSE 2060

# Set environment variables (can be overridden via docker run)
ENV REDIS_URL="redis://:KoydIN68^*dkf@94.136.184.44:6379"
ENV PORT="2060"
ENV DEBUG="false"

# Run binary in foreground
CMD ["./spot-match-engine"]

#create Image
# docker build -t spot-match-engine .

# Container run
#docker run -d --name spot-match-engine   -p 2060:2060    spot-match-engine


# aws ecr get-login-password --region me-central-1 \
# | docker login --username AWS --password-stdin 245952114278.dkr.ecr.me-central-1.amazonaws.com

# docker tag spot-match-engine:latest 245952114278.dkr.ecr.me-central-1.amazonaws.com/spot-match-engine-rust:latest


# docker push 245952114278.dkr.ecr.me-central-1.amazonaws.com/spot-match-engine-rust:latest
