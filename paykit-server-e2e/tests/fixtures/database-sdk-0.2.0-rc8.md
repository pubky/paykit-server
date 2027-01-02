# The database of a server on `paykit-sdk` 0.2.0-rc8

`database-sdk-0.2.0-rc8.json` is the content of a database that this server left at revision
`1694101918a3`, with `paykit-rs` at `63c2365106a9`. Everything in it went through that version's own
code, with the scripted Dispatch, Bitcoin chain and Arbitrum node of these tests. The last migration
in it is 0045. Later versions of Paykit can't read the apps in it, so it can't be made again with
this version.

All keys are for tests only. The sellers and the buyers have the test identities that the other
end-to-end tests derive from their names, the accounts belong to the regtest seed of those tests,
and the master key is 32 times `0x01`. The orders have 50 years to be paid.

`tables` holds the rows of each table. `orders` names every order by what had become of it, and
`arbitrum` is what the node had to show.

| Sellers | |
| --- | --- |
| `seller` | has all the orders |
| `quiet` | connected, without an order |
| `joining` | has approved, and the server hasn't heard yet that the app has joined |

| Orders | What the server knew |
| --- | --- |
| `finished`, `paid` | a Bitcoin payment with its proof; the buyer of `paid` hasn't got the receipt yet |
| `proven` | the buyer's proof, and no payment |
| `usdt-paid`, `usdt-proven` | a proof in USDT; only the transfer of the first has been looked at |
| `seen` | a Bitcoin payment without a block, and no proof |
| `open`, `locks-open` | the request arrived; the second one is for an invoice of Locks |
| `waiting` | the buyer hasn't allowed the seller, so the request didn't arrive |
| `unclear` | the server stopped while it sent the request, which had arrived |
| `unsent` | it never went out |
