from datetime import datetime
from typing import Literal, TypeAlias, TypedDict, Union

from polars import DataFrame

ExcelSpreadsheetEngine: TypeAlias = Literal['calamine', 'openpyxl', 'xlsx2csv']
RawPoltaData: TypeAlias = Union[DataFrame, dict, list[dict]]

class RawMetadata(TypedDict):
  """TypedDict to contain raw metadata for an ingest pipe"""
  _raw_id: str
  _ingested_ts: datetime
  _file_path: str
  _file_name: str
  _file_mod_ts: datetime
