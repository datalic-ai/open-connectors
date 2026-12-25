# Contributing

Bug reports with the query and the database version are the most useful thing you can send.

- **Code changes:** this repository is the source. The Datalic app uses these packages as they are here.
- **Queries only read:** a way to write through `execute` is a bug. Changes to data belong in a method of their own.
- **Tests:** add one that fails without your change. For a query that should have been refused, add it to `WRITES` in
  `tests/live/test_live.py`.
- By sending a change you agree that it is published under the Apache 2.0 licence.
