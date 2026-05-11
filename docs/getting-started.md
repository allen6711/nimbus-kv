# Getting started

## Prerequisites

- Go 1.22+
- Docker (for the multi-node setup)
- Optional: Terraform 1.5+ if you want to deploy to AWS

## Single node

```bash
make build
./bin/nimbus-server --data-dir ./data --port 7070
```

In another shell:

```bash
./bin/nimbus-cli put hello world
./bin/nimbus-cli get hello
# world

./bin/nimbus-cli delete hello
./bin/nimbus-cli get hello
# (not found)
```

## Three-node local cluster

```bash
docker compose -f deploy/docker/compose.yml up --build
```

The three nodes listen on host ports `7071`, `7072`, `7073`. The CLI will be redirected to the correct owner if you hit the wrong node:

```bash
./bin/nimbus-cli --addr localhost:7071 put user:42 alice
# may respond 421 Misdirected Request with X-Nimbus-Owner: node-2
./bin/nimbus-cli --addr localhost:7072 put user:42 alice
```

Kill any one container; reads and writes that don't land on its shard continue, and the shard it owned will fail until you bring it back.

## Running the tests

```bash
make test           # everything
make test-unit      # just internal/
make bench          # storage benchmarks
```

## Deploying to AWS

```bash
cd deploy/aws
terraform init
terraform apply
# Outputs alb_dns. Visit http://<alb_dns>/healthz to confirm.
```

The Terraform spins up 3 × t3.small instances across 3 AZs, an ALB, and the security groups they need. Edit `instance_type` to `m5.large` to reproduce the benchmarks. Cost at idle is around \$45/month; remember to `terraform destroy` when you're done.

## Resetting state

```bash
make clean        # wipes ./data
docker compose -f deploy/docker/compose.yml down -v   # wipes volumes
```
