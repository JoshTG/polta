from typing import Any, ClassVar

from polars import DataFrame


class TestingData:
  """Contains test data for the transformer"""
  dfs: ClassVar[dict[str, DataFrame]] = {
    'activity': DataFrame([
      {'payload': '[\n  {\n    "id": 1,\n    "active_ind": true\n  },\n  {\n    "id": 2,\n    "active_ind": false\n  }\n]'},
      {'payload': '[\n  {\n    "id": 3,\n    "active_ind": false\n  }\n]'}
    ])
  }
  output_rows: ClassVar[list[dict[str, Any]]] = [
    {'id': '1', 'active_ind': True},
    {'id': '2', 'active_ind': False},
    {'id': '3', 'active_ind': False}
  ]
