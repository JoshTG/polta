from datetime import datetime
from typing import Literal, TypedDict

from polars import DataFrame

type ExcelSpreadsheetEngine = Literal['calamine', 'openpyxl', 'xlsx2csv']
type RawPoltaData = DataFrame | dict | list[dict]

class RawMetadata(TypedDict):
  """TypedDict to contain raw metadata for an ingest pipe"""
  _raw_id: str
  _ingested_ts: datetime
  _file_path: str
  _file_name: str
  _file_mod_ts: datetime
