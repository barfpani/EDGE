# base image.
FROM ubuntu:22.04

# Environment variable 
ENV DEBIAN_FRONTEND=noninteractive

# This will install all the dependencies required to build and run the EDGE server
RUN apt-get update && apt-get install -y \
    build-essential \
    cmake \
    git \
    libsqlite3-dev \
    libssl-dev \
    libpaho-mqttpp3-dev \
    libpaho-mqtt3as-dev \
    nlohmann-json3-dev \
    && rm -rf /var/lib/apt/lists/*
  
# Set working directory
WORKDIR /app

# Copying the source code
COPY . .

# Building the project
RUN mkdir -p build && \
    cd build && \
    cmake .. && \
    make -j$(nproc)

# Expose HTTP port to connect
EXPOSE 8080

# Run EDGE server
CMD ["./build/edge_server"]
