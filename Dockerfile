# Builds the exchange on Linux, runs the full test suite, and ships a small
# runtime image that starts the exchange, liquidity bots and web dashboard.
#
#   docker build -t c-stock-exchange .
#   docker run --rm -p 8080:8080 c-stock-exchange          # http://localhost:8080
#   docker run --rm -p 8080:8080 -e READ_ONLY=0 c-stock-exchange   # allow trading from the page

# ---------------------------------------------------------------- build
FROM ubuntu:24.04 AS build

RUN apt-get update \
 && apt-get install -y --no-install-recommends g++ cmake make \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY CMakeLists.txt ./
COPY src ./src
COPY tools ./tools
COPY tests ./tests
COPY web ./web

RUN cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DEXCHANGE_COMPACT=ON \
 && cmake --build build -j"$(nproc)" \
 && cd build && ./tests/exchange_tests

# -------------------------------------------------------------- runtime
FROM ubuntu:24.04

WORKDIR /app
COPY --from=build /src/build/src/exchange ./exchange
COPY --from=build /src/build/tools/liquidity_bot ./liquidity_bot
COPY --from=build /src/build/tools/web_dashboard ./web_dashboard
COPY --from=build /src/build/tools/trader_terminal ./trader_terminal
COPY web ./web
COPY deploy/start.sh ./start.sh
RUN sed -i 's/\r$//' ./start.sh && chmod +x ./start.sh && mkdir -p /app/data

# The dashboard is the only public port. Hosting platforms set $PORT.
ENV PORT=8080 \
    READ_ONLY=1 \
    BOTS=3 \
    BOT_RATE=60 \
    JOURNAL=1

EXPOSE 8080
CMD ["./start.sh"]
