Benthos Docker
==============

This directory contains two Dockerfile definitions, one is a pure Go image based on [`busybox`][docker.busybox] (`Dockerfile`), the other (`Dockerfile.cgo`) is a CGO enabled build based on [`debian`][docker.debian].

The image has a [default config][default.config] but it's not particularly useful, so you'll either want to use the `-s` cli flag to define config values or copy a config into the path `/connect.yaml` as a volume.

```shell
# Using a config file
docker run --rm -v /path/to/your/config.yaml:/connect.yaml docker.redpanda.com/redpandadata/connect

# Using a series of -s flags
docker run --rm -p 4195:4195 docker.redpanda.com/redpandadata/connect \
  -s "input.type=http_server" \
  -s "output.type=kafka" \
  -s "output.kafka.addresses=kafka-server:9092" \
  -s "output.kafka.topic=benthos_topic"
```

FIPS image
----------

`docker.redpanda.com/redpandadata/connect:<version>-fips` is built with the CMVP-certified Go Cryptographic Module, with FIPS 140-3 mode on by default, for `linux/amd64` and `linux/arm64`. It has the same layout as the standard image.

It needs a Redpanda Enterprise license that includes the Connect product. Without a valid one, `run`, `streams`, `mcp-server` and `agent run` exit with an error before any component starts, also for a pipeline that uses no enterprise components. The license is checked at startup only. Other commands, such as `lint`, need no license.

```shell
docker run --rm \
  -v /path/to/your/config.yaml:/connect.yaml \
  -v /path/to/redpanda.license:/etc/redpanda/redpanda.license:ro \
  docker.redpanda.com/redpandadata/connect:latest-fips
```

`REDPANDA_LICENSE` (the license itself), `REDPANDA_LICENSE_FILEPATH` and `--redpanda-license` also work.

To build it locally, run `task docker:fips`.

[docker.busybox]: https://hub.docker.com/_/busybox/
[docker.debian]: https://hub.docker.com/_/debian
[default.config]: ../config/docker.yaml
