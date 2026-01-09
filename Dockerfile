# Build stage
FROM ubuntu:22.04 AS builder

# Avoid interactive prompts during package installation
ENV DEBIAN_FRONTEND=noninteractive

# Install build dependencies
RUN apt-get update && apt-get install -y \
    build-essential \
    cmake \
    git \
    pkg-config \
    libgrpc++-dev \
    libprotobuf-dev \
    protobuf-compiler-grpc \
    && rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Copy project files (excluding tests for smaller image)
COPY CMakeLists.txt .
COPY proto/ proto/
COPY src/ src/

# Build the project without tests and benchmarks
RUN cmake -B build -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTS=OFF -DBUILD_BENCHMARKS=OFF && \
    cmake --build build --parallel $(nproc)

# Runtime stage
FROM ubuntu:22.04

# Install runtime dependencies only
RUN apt-get update && apt-get install -y \
    libgrpc++1 \
    libprotobuf23 \
    && rm -rf /var/lib/apt/lists/*

# Create non-root user for security
RUN useradd -m -s /bin/bash vertex && \
    mkdir -p /var/vertex/data /var/vertex/wal && \
    chown -R vertex:vertex /var/vertex

# Copy binary from builder
COPY --from=builder /app/build/vertex-kv /usr/local/bin/

# Switch to non-root user
USER vertex

# Default environment variables
ENV VERTEX_NODE_ID=1
ENV VERTEX_LISTEN_ADDR=0.0.0.0:7070
ENV VERTEX_DATA_DIR=/var/vertex/data
ENV VERTEX_WAL_DIR=/var/vertex/wal
ENV VERTEX_LOG_LEVEL=INFO

# Expose gRPC port
EXPOSE 7070

# Entry point
ENTRYPOINT ["vertex-kv"]
