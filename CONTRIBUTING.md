# Contributing

Bug reports with the query and the database version are the most useful thing you can send.

- **Code changes:** the connectors are developed in Datalic's own repository and copied here, so we apply an accepted
  pull request there and it comes back with the next copy. Your name stays in the commit message.
- **Only reads:** changes that add a way to write are not accepted.
- **Tests:** add one that fails without your change. For a query that should have been refused, add it to `WRITES` in
  `tests/live/test_live.py`.
- By sending a change you agree that it is published under the Apache 2.0 licence.
