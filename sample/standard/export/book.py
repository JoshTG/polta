from polta.enums import ExportFormat
from polta.exporter import Exporter
from polta.pipe import Pipe

from sample.standard.raw.book import table


exporter: Exporter = Exporter(
  table=table,
  export_format=ExportFormat.MD
)

pipe: Pipe = Pipe(exporter)
