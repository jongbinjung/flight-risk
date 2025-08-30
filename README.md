# flight-risk

Minimal proof-of-concept for using [Arrow Flight](https://arrow.apache.org/cookbook/py/flight.html) to host a service that constutites
consuming, processing, and serving `DataFrame`s.

## Getting started

Start the server with
```
uv run src/server.py
```

Then, in another terminal, run the example client script with
```
uv run src/client.py
```
