# my-argus-app/backend/utils/json.py
"""JSON serialization utilities for Databricks data types."""
import orjson
import numpy as np
import datetime
from decimal import Decimal
from fastapi.responses import Response


def to_jsonable(x):
    """
    Safely convert values from Databricks SQL driver to standard JSON types.
    Prevents browser crashes from binary / numpy / decimals.
    """
    # numpy scalars
    if isinstance(x, np.generic):
        return x.item()
    
    # numpy arrays
    if isinstance(x, np.ndarray):
        return [to_jsonable(v) for v in x.tolist()]
    
    # simple JSON-safe values
    if isinstance(x, (str, int, float, bool)) or x is None:
        return x
    
    # dict
    if isinstance(x, dict):
        return {str(k): to_jsonable(v) for k, v in x.items()}
    
    # lists/tuples
    if isinstance(x, (list, tuple)):
        return [to_jsonable(v) for v in x]
    
    # decimals
    if isinstance(x, Decimal):
        return float(x)
    
    # dates/times
    if isinstance(x, (datetime.datetime, datetime.date, datetime.time)):
        return x.isoformat()
    
    # bytes → try utf8, else hex
    if isinstance(x, (bytes, bytearray)):
        try:
            return x.decode('utf-8')
        except UnicodeDecodeError:
            return x.hex()
    
    # fallback: convert to string
    return str(x)


def json_response(data: dict) -> Response:
    """Fast JSON response using orjson."""
    return Response(
        content=orjson.dumps(data),
        media_type="application/json"
    )
