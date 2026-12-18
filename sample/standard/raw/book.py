from deltalake import Field, Schema

from polta.enums import (
  DirectoryType,
  WriteLogic,
  RawFileType,
  TableQuality
)
from polta.ingester import Ingester
from polta.pipe import Pipe
from polta.table import Table
from sample.metastore import metastore


table: Table = Table(
  domain='standard',
  quality=TableQuality.RAW,
  name='book',
  raw_schema=Schema([
    Field('title', 'string'),
    Field('isbn', 'integer')
  ]),
  metastore=metastore
)

ingester: Ingester = Ingester(
  table=table,
  directory_type=DirectoryType.SHALLOW,
  raw_file_type=RawFileType.MD,
  write_logic=WriteLogic.OVERWRITE
)

pipe: Pipe = Pipe(ingester)