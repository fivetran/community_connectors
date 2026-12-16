"""Runtime compilation and loading of Vitess and psdbconnect protobuf/gRPC modules.

Compiles the bundled `.proto` definitions from the repository's `proto/` directory at
startup using the pre-installed `grpcio-tools` package, matching Fivetran Community
Connectors policy (no generated `*_pb2.py` files checked into version control).
"""

# For importing compiled protobuf modules from the temporary build directory
import importlib

# For locating the bundled proto/ directory relative to this package
import os

# For temporarily adding the compiled output directory to sys.path while loading
import sys

# For compiling .proto files into an ephemeral temporary directory
import tempfile

# For running protoc from the pre-installed grpcio-tools package
from grpc_tools import protoc

__PROTO_DIRECTORY_NAME = "proto"

__PROTO_FILES = (
    "vtgateservice.proto",
    "vtgate.proto",
    "binlogdata.proto",
    "query.proto",
    "topodata.proto",
    "vtrpc.proto",
    "vtorcdata.proto",
    "vttime.proto",
    "querythrottler.proto",
    "psdbconnect_v1alpha1.proto",
)

__COMPILED_MODULE_NAMES = (
    "binlogdata_pb2",
    "psdbconnect_v1alpha1_pb2",
    "query_pb2",
    "topodata_pb2",
    "vtgate_pb2",
    "vtgateservice_pb2",
    "vtgateservice_pb2_grpc",
)


def _find_proto_directory() -> str:
    """
    Locate the bundled `proto/` directory containing Vitess and psdbconnect `.proto` files.
    Returns:
        str: Absolute path to the `proto/` directory.
    Raises:
        RuntimeError: if the `proto/` directory cannot be found.
    """
    candidates = [
        os.path.join(
            os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
            __PROTO_DIRECTORY_NAME,
        ),
        os.path.join(
            os.path.dirname(os.path.dirname(os.path.dirname(os.path.realpath(__file__)))),
            __PROTO_DIRECTORY_NAME,
        ),
    ]
    for path in candidates:
        if os.path.isdir(path):
            return path
    raise RuntimeError(f"Unable to locate bundled '{__PROTO_DIRECTORY_NAME}' directory")


def load_vitess_modules() -> tuple:
    """
    Compile the bundled Vitess and psdbconnect `.proto` files with grpcio-tools and import them.
    The generated files are written to a temporary directory that is removed once the modules
    are imported, so the compiled code always matches the runtime's grpcio and protobuf versions.
    Returns:
        tuple: (binlogdata_pb2, psdbconnect_v1alpha1_pb2, query_pb2, topodata_pb2,
                vtgate_pb2, vtgateservice_pb2, vtgateservice_pb2_grpc).
    Raises:
        RuntimeError: if protoc cannot compile the proto files.
    """
    proto_directory = _find_proto_directory()
    with tempfile.TemporaryDirectory() as output_directory:
        exit_code = protoc.main(
            [
                "protoc",
                f"-I{proto_directory}",
                f"--python_out={output_directory}",
                f"--grpc_python_out={output_directory}",
                *__PROTO_FILES,
            ]
        )
        if exit_code != 0:
            raise RuntimeError(
                f"protoc could not compile the Vitess proto files in {proto_directory} "
                f"(exit code {exit_code})"
            )
        # Generated modules import each other by name, so output_directory must be on sys.path.
        sys.path.insert(0, output_directory)
        try:
            importlib.invalidate_caches()
            return tuple(importlib.import_module(name) for name in __COMPILED_MODULE_NAMES)
        finally:
            sys.path.remove(output_directory)
            sys.path_importer_cache.pop(output_directory, None)


(
    binlogdata_pb2,
    psdbconnect_v1alpha1_pb2,
    query_pb2,
    topodata_pb2,
    vtgate_pb2,
    vtgateservice_pb2,
    vtgateservice_pb2_grpc,
) = load_vitess_modules()

__all__ = [
    "binlogdata_pb2",
    "load_vitess_modules",
    "psdbconnect_v1alpha1_pb2",
    "query_pb2",
    "topodata_pb2",
    "vtgate_pb2",
    "vtgateservice_pb2",
    "vtgateservice_pb2_grpc",
]
