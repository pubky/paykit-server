# The database of the last server on Paykit v0.1

`v01-database.json` is the content of a database that the server 0.1.1-rc4 left, at `master`
revision `02c6f34e7d18`. That version's own services and stores made every row: its setup store, its
order, invoice and payment drain services, its outbox and request lifecycle stores, and its
observers, each fed with a scripted chain and with scripted answers of the buyers. The last
migration in it is 0030. It can't be made again with this version, which has none of that code.

All keys are for tests only. The sellers and the buyers have the test identities that the other
end-to-end tests derive from their names, the accounts belong to the regtest seed of those tests,
and the master key is 32 times `0x01`.

`tables` holds the rows of each table, in an order in which they can be inserted. `orders` names
every order by what had become of it, with the address that its buyer got, and `transfers` holds the
receipts of the USDT transfers that the server had seen.

| Orders | What the old server knew |
| --- | --- |
| `proposed`, `accepted`, `rejected`, `expired` | the request arrived, with the buyer's answer |
| `seen`, `paid`, `finished` | a Bitcoin payment without a block, with one, with six and an outcome |
| `overdue` | nobody answered, and the time to pay is over |
| `sent`, `usdt-sent`, `locks-sent` | the request went out, and nothing came back yet |
| `tried`, `interrupted`, `locks-tried` | the request may have gone out |
| `linking`, `unsent`, `usdt-unsent`, `queued-…`, `locks-unsent` | it never went out |
| `failed` | sending it failed for good |
| `prepared` | an order that was never activated |
| `usdt-open`, `locks-usdt-open`, `usdt-expired` | accepted, and no payment is known |
| `usdt-unproven` | the buyer's proof names a transfer that the node didn't show |
| `usdt-paid`, `locks-usdt-paid`, `usdt-final` | a USDT transfer, final only in the last one |
| `usdt-paid-in-bitcoin` | offered in both, paid in Bitcoin |
| `moved-…` | from a seller who changed the Bitcoin account from 4 to 5 |
| `drained-…` | invoices of a lock whose payments were being drained |
| `locks-…` | the same for invoices of Locks; `locks-v2` has a deadline that Locks set |
