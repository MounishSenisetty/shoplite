# ShopLite

A small online shop run like a production company, built to demonstrate
[SafeStream Enterprise](https://github.com/MounishSenisetty/SafeStream-Enterprise).

Its services log the way real ones do: request bodies, passwords, card numbers and tokens, as
JSON and, from a legacy payment gateway, XML. SafeStream sits on the Kafka log stream and cleans
it before anything is stored. **All data is synthetic.**

```mermaid
flowchart LR
  U[Customers] --> A[API + storefront]
  A --> DB[(PostgreSQL)]
  A -- orders.created --> P[payments]
  P -- payments.completed --> N[notifications]
  A & P & N -- raw logs --> I[(ingress-logs)]
  I --> S[SafeStream Enterprise]
  S -- clean --> E[(egress-logs-clean)] --> K[log-sink] --> L[(log store)]
  S -. unparseable .-> D[(ingress-logs-dlq)]
```

## Run it

Needs Docker with Compose, `openssl`, and a checkout of SafeStream-Enterprise next to this folder
(or set `SAFESTREAM_SRC` to its path).

```bash
git clone https://github.com/MounishSenisetty/SafeStream-Enterprise ../SafeStream-Enterprise
./scripts/setup.sh          # writes .env with random secrets
docker compose up -d --build
```

| URL | What |
|---|---|
| http://localhost:8000 | Storefront |
| http://localhost:8080 | Demo console: raw and clean logs side by side, leak check |
| http://localhost:9090 | Prometheus metrics and alerts |

To run a released connector image instead, see `docker-compose.published.yml`.

Stop with `docker compose down`; add `-v` to delete the data too.

## Check it

```bash
./scripts/verify.sh         # fails if known personal data reached the log store
```

Tests need PostgreSQL:

```bash
pip install -r requirements.txt pytest httpx ruff
DATABASE_URL=postgresql://shoplite:shoplite@localhost:5432/shoplite pytest
```

With `safestream-enterprise` installed, `REDACTION_CONTRACT=1` also checks that every log record
the shop writes comes out clean.

CI always runs the shop on real Apache Kafka. To have it run SafeStream and the leak check too,
add a repository secret `SAFESTREAM_TOKEN`: a fine-grained token with read-only access to the
contents of SafeStream-Enterprise.

More: [demo script](docs/demo.md) and [architecture and limits](docs/architecture.md).
