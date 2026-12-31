"""Damages the Iceberg copy on purpose, to prove the reconcile job notices. See scripts/test_judge.py."""
from pyiceberg.expressions import And, EqualTo

from lake import open_catalog

catalog = open_catalog()
transfers = catalog.load_table("changelog.transfers")
accounts = catalog.load_table("changelog.accounts")

transfers.delete(EqualTo("id", 10))                          # a lost transfer
accounts.delete(And(EqualTo("id", 5), EqualTo("version", 2)))  # a lost update in the middle of a history
row = transfers.scan(row_filter=EqualTo("id", 11)).to_arrow()
transfers.append(row)                                        # the same change twice
fake = row.set_column(row.schema.get_field_index("id"), row.schema.field("id"), [[999_999_999]])
transfers.append(fake)                                       # a transfer Postgres never had
print("damaged")
