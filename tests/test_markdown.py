from os import path, remove
from polars import DataFrame
from shutil import rmtree
from unittest import TestCase

from polta.exporter import Exporter
from polta.ingester import Ingester
from polta.pipe import Pipe
from sample.standard.export.book import \
  pipe as pip_exp_book
from sample.standard.raw.book import \
  pipe as pip_raw_book


class TestMarkdown(TestCase):
  """Tests the markdown integration"""
  raw_pipe: Pipe = pip_raw_book
  exp_pipe: Pipe = pip_exp_book

  ing: Ingester = raw_pipe.logic
  exp: Exporter = exp_pipe.logic

  def test_md_ingester(self) -> None:
    # Pre-assertion setup
    self.ing.table.truncate()

    # Ensure the quarantine path is not present
    rmtree(self.ing.table.quarantine_path, True)

    # Get markdown table
    dfs: dict[str, DataFrame] = self.ing.get_dfs()
    assert isinstance(dfs, dict)
    assert list(dfs.keys()) == [self.ing.table.id]

    # Transform input dfs and ensure output is as expected
    df: DataFrame = self.ing.transform(dfs)
    assert isinstance(df, DataFrame)
    assert df.shape[0] == 3

  def test_md_exporter(self) -> None:
    # Pre-assertion setup
    self.raw_pipe.execute()

    # Export and retrieve the resulting file name
    file_path: str = self.exp \
      .export(self.exp.table.get())
    
    # Assert output is as expected
    assert file_path.endswith(self.exp.export_format.value)
    assert path.exists(file_path)

    # Run post-assertion cleanup
    remove(file_path)
