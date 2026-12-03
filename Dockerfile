FROM debian:bookworm-slim AS base
RUN printf '%s\n' \
    'Acquire::Retries "5";' \
    'Acquire::http::No-Cache "true";' \
    'Acquire::http::Pipeline-Depth "0";' \
    'Acquire::http::Timeout "30";' \
    'Acquire::https::Timeout "30";' \
    'APT::Update::Error-Mode "any";' \
    > /etc/apt/apt.conf.d/80-network \
    && apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && sed -i 's|http://deb.debian.org|https://deb.debian.org|g' /etc/apt/sources.list.d/debian.sources \
    && rm -rf /var/lib/apt/lists/*

FROM base AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential cmake ninja-build pkg-config libpq-dev librdkafka-dev \
    libhiredis-dev nlohmann-json3-dev libcpp-httplib-dev libssl-dev \
    libopencv-core-dev libopencv-imgproc-dev libopencv-imgcodecs-dev libopencv-videoio-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY CMakeLists.txt ./
COPY include include
COPY src src
COPY services services
COPY tests tests
RUN cmake -S . -B /build -G Ninja -DCMAKE_BUILD_TYPE=Release \
    && cmake --build /build --parallel 2 \
    && ctest --test-dir /build --output-on-failure \
    && cmake --install /build --prefix /install
FROM base AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl libpq5 librdkafka1 libhiredis0.14 libcpp-httplib0.11 \
    libopencv-videoio406 libopencv-imgcodecs406 libopencv-imgproc406 libopencv-core406 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home app
COPY --from=build /install/bin/ /usr/local/bin/
USER app
CMD ["api"]
