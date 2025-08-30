#!/usr/bin/env python3
from uuid import uuid4

import numpy as np
import polars as pl
from pyarrow import flight

client = flight.connect("grpc://0.0.0.0:8815")


def put_data(df: pl.DataFrame, uuid: str, name: str, client: flight.FlightClient) -> flight.FlightDescriptor:
    descriptor = flight.FlightDescriptor.for_path(uuid, name)
    _arrow_table = df.to_arrow()
    writer, _ = client.do_put(descriptor, _arrow_table.schema)
    writer.write_table(_arrow_table)
    writer.close()
    return descriptor


# 1. Create some fake data
N = 1_000

abc_df = pl.DataFrame(
    {
        "id": np.arange(N),
        "a": np.random.randint(0, 100, size=N),
        "b": np.random.rand(N),
        "c": np.random.choice(["foo", "bar", "baz"], size=N),
    }
)

xy_df = pl.DataFrame(
    {
        "id": np.arange(N),
        "x": np.random.rand(N),
        "y": np.random.rand(N),
    }
)

uuid = str(uuid4())

# 2. Put data to the server
abc_descriptor = put_data(abc_df, uuid, "abc", client)
xy_descriptor = put_data(xy_df, uuid, "xy", client)

# 3. Trigger the job

# If we don't trigger the job, there will be no results
flight_info = client.get_flight_info(abc_descriptor)  # xy_descriptor would work the same
print(flight_info.app_metadata.decode("utf-8"))
# > No results generated; check out the 'run' action
assert len(flight_info.endpoints) == 0

client.list_actions()
# > [ActionType(type='run', description='Run the job for the given UUID.')]

# Trigger the 'run' action
client.do_action(flight.Action("run", uuid.encode("utf-8")))

flight_info = client.get_flight_info(xy_descriptor)  # xy_descriptor would work the same
print(flight_info.app_metadata.decode("utf-8"))
# > OK

# When 'OK', the flight info comes with a ticket
ticket = flight_info.endpoints[0].ticket

# 4. Get the results
reader = client.do_get(ticket)
got_df = pl.from_arrow(reader.read_all())
