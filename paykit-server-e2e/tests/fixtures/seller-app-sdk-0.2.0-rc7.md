# A seller's app written with rc7

`seller-app-sdk-0.2.0-rc7.json` contains the rows that the server had stored for one seller and
their app with `paykit-sdk` `v0.2.0-rc7`: `creators`, `seller_apps` and `seller_app_state`. The
server's revision is `66399558c`.

The seller, the buyer and their payments are artificial. The envelopes are sealed with the master
key of the tests, `[1; 32]`. The app has two requests to one buyer:

| Payment reference | What had happened |
| --- | --- |
| `paid` | The buyer has paid it and sent a proof, and has got a receipt |
| `open` | It has reached the buyer |

The test puts the rows into a database and goes on with them with the pinned SDK. The live servers
keep their database when they move to a newer build. The fixture is frozen, so that later updates
are still tested against what rc7 wrote.
