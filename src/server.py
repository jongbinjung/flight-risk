"""Simple Arrow flight server that accepts an IPC stream and converts it to polars DataFrame

Reference: https://arrow.apache.org/cookbook/py/flight.html

"""

import logging
import pathlib

import polars as pl
from pyarrow import flight

logging.basicConfig(level=logging.INFO)


class FlightServer(flight.FlightServerBase):
    """FlightServer

    Reference: https://arrow.apache.org/docs/python/generated/pyarrow.flight.FlightServerBase.html

    """

    def __init__(
        self,
        location="grpc://0.0.0.0:8815",
        **kwargs,
    ):
        super(FlightServer, self).__init__(location, **kwargs)
        self._location = location
        # Poor-man's local "Data Catalog"
        self._repo = pathlib.Path("./catalog")
        self._repo.mkdir(exist_ok=True)

    def get_flight_info(
        self,
        context: flight.ServerCallContext,
        descriptor: flight.FlightDescriptor,
    ) -> flight.FlightInfo:
        uuid, _ = self._parse_descriptor(descriptor)
        schema = None
        metadata = None
        endpoints = []
        total_records = None
        total_bytes = None
        app_metadata = "No results generated; check out the 'run' action"
        # We would collect the schema and metadata from a real "Catalog"
        dataset_path = self._repo / "result.parquet"
        if dataset_path.exists():
            _pa_table = pl.read_parquet(dataset_path).filter(pl.col("uuid") == uuid).to_arrow()
            schema = _pa_table.schema
            total_records = _pa_table.num_rows
            # Could also come up with metadata indicating that the job is still running
            if total_records == 0:
                app_metadata = f"No results for run: {uuid}"
            else:
                app_metadata = "OK"
                total_bytes = _pa_table.nbytes
                endpoints += [
                    flight.FlightEndpoint(
                        ticket=flight.Ticket(f"{uuid}".encode("utf-8")),
                        locations=[self._location],
                    )
                ]
        return flight.FlightInfo(
            schema=schema,
            descriptor=descriptor,
            endpoints=endpoints,
            total_records=total_records,
            total_bytes=total_bytes,
            app_metadata=app_metadata,
        )

    def list_actions(self, context):
        return [
            ("run", "Run the job for the given UUID."),
        ]

    def do_action(self, context: flight.ServerCallContext, action: flight.Action):
        match action.type:
            case "run":
                self._run_job(action.body.to_pybytes().decode("utf-8"))
            case a:
                raise NotImplementedError(f"Action type {a} is not implemented")

    def do_put(
        self,
        context: flight.ServerCallContext,
        descriptor: flight.FlightDescriptor,
        reader: flight.MetadataRecordBatchReader,
        writer: flight.FlightMetadataWriter,
    ):
        uuid, table_name = (a.decode("utf-8") for a in descriptor.path)
        # TODO (jongbin): Probably use table_name to load a specific schema, and let polars validate while reading
        df = pl.from_arrow(reader.read_all()).with_columns(uuid=pl.lit(uuid))
        # Writing to the "Catalog"
        self._write_to_catalog(df, table_name)
        df.write_parquet(
            self._repo / f"{table_name}.parquet",
            use_pyarrow=True,
            pyarrow_options=dict(
                partition_cols=["uuid"],
                existing_data_behavior="delete_matching",
            ),
        )

    def do_get(
        self,
        context: flight.ServerCallContext,
        ticket: flight.Ticket,
    ):
        uuid = ticket.ticket.decode("utf-8")
        df = self._scan_catalog("result").filter(pl.col("uuid") == uuid).collect()
        return flight.RecordBatchStream(df.to_arrow())

    def _parse_descriptor(self, descriptor: flight.FlightDescriptor) -> tuple[str, str]:
        match descriptor.descriptor_type:
            case flight.DescriptorType.CMD:
                raise NotImplementedError("CMD descriptors are not supported")
            case flight.DescriptorType.PATH:
                if len(descriptor.path) != 2:
                    raise ValueError("Descriptor path must have exactly two elements")
                return tuple(a.decode("utf-8") for a in descriptor.path)

    def _run_job(self, uuid: str):
        """Some fake placeholder job"""
        abc_ldf = self._scan_catalog("abc").filter(pl.col("uuid") == uuid)
        xy_ldf = self._scan_catalog("xy").filter(pl.col("uuid") == uuid)

        logging.info(f"Running job for UUID: {uuid}")
        results_df = (
            abc_ldf.join(xy_ldf, on="id")
            .group_by("uuid", "c")
            .agg(
                pl.col("a").min(),
                pl.col("b").max(),
                pl.col("x").mean(),
                pl.col("y").mean(),
            )
            .collect()
        )
        self._write_to_catalog(results_df, "result")

    def _write_to_catalog(self, df: pl.DataFrame, table_name: str):
        """Where the 'catalog' is just a directory with partitioned parquet files ... but you get the idea"""
        logging.info(f"Writing {len(df):,} rows of {table_name} to catalog")
        df.write_parquet(
            self._repo / f"{table_name}.parquet",
            # Just some house-keeping to _append_, not overwrite
            use_pyarrow=True,
            pyarrow_options=dict(
                partition_cols=["uuid"],
                existing_data_behavior="delete_matching",
            ),
        )

    def _scan_catalog(self, table_name: str) -> pl.LazyFrame:
        """Again with the generous use of the term 'catalog'"""
        logging.info(f"Scanning {table_name} from catalog")
        return pl.scan_parquet(self._repo / f"{table_name}.parquet")


if __name__ == "__main__":
    server = FlightServer()
    server.serve()
