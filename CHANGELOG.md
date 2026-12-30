## 0.5.9 (2026-12-30)

### 🚀 Features

- **replication:** create hosted groups with page replication by default ([2b2bae54](https://github.com/assetcorp/sirannon-db/commit/2b2bae54))
- **replication:** add the tables for one version of each row ([03b5ae71](https://github.com/assetcorp/sirannon-db/commit/03b5ae71))
- **replication:** compare the primary terms of the latest commits in restart and takeover reports from feature level 7 ([db9570eb](https://github.com/assetcorp/sirannon-db/commit/db9570eb))
- **sqlite:** fetch absent pages on demand and keep a map of the pages on disk ([6ba83cec](https://github.com/assetcorp/sirannon-db/commit/6ba83cec))
- **storage:** add the engine that keeps whole databases in an object store ([d9c3fd67](https://github.com/assetcorp/sirannon-db/commit/d9c3fd67))
- **storage:** open, move, and close databases that an object store holds ([86a78847](https://github.com/assetcorp/sirannon-db/commit/86a78847))
- **storage:** change keys and compact databases that an object store holds ([f7ddcdee](https://github.com/assetcorp/sirannon-db/commit/f7ddcdee))
- **storage:** back up databases that an object store holds ([16258488](https://github.com/assetcorp/sirannon-db/commit/16258488))
- **storage:** restore a backup into an object store ([0bac5ff1](https://github.com/assetcorp/sirannon-db/commit/0bac5ff1))
- **storage:** give a stored database the roles of a replication group ([00b61fbf](https://github.com/assetcorp/sirannon-db/commit/00b61fbf))
- **storage:** let a replication group move its open database into the store ([777699a7](https://github.com/assetcorp/sirannon-db/commit/777699a7))
- **storage:** let the replicas of a group follow the uploads of its primary ([e19fd111](https://github.com/assetcorp/sirannon-db/commit/e19fd111))
- **storage:** let a replica join from the store and replace its file ([57403b4b](https://github.com/assetcorp/sirannon-db/commit/57403b4b))
- **storage:** compact stored groups, upload closed ones, and confirm group writes in the store ([a5e37f9a](https://github.com/assetcorp/sirannon-db/commit/a5e37f9a))
- **storage:** let a second process read a stored database, and let a stale replica start over ([70de572f](https://github.com/assetcorp/sirannon-db/commit/70de572f))
- **sync:** store one version for each row and a column version only where it differs ([ccb182c5](https://github.com/assetcorp/sirannon-db/commit/ccb182c5))

### 🩹 Fixes

- **backup:** restore from the chain with the newest writes when two chains share a term ([f88ca30e](https://github.com/assetcorp/sirannon-db/commit/f88ca30e))
- **backup:** give the turn of a stopped node to a live one ([21924902](https://github.com/assetcorp/sirannon-db/commit/21924902))
- **backup:** choose a chain without a gap before a broken chain of the same term ([993009eb](https://github.com/assetcorp/sirannon-db/commit/993009eb))
- **backup:** refuse an older chain when the newest one of a term has a gap ([2c874c3f](https://github.com/assetcorp/sirannon-db/commit/2c874c3f))
- **backups:** keep the log check of ordinary databases unchanged ([6ff10ca8](https://github.com/assetcorp/sirannon-db/commit/6ff10ca8))
- **cdc:** stamp the first write after a restart and keep the change events of renamed tables and columns ([ed482e80](https://github.com/assetcorp/sirannon-db/commit/ed482e80))
- **cdc:** keep the versions and expiry rules of rebuilt tables with their rows and match deletes by any key spelling ([38096063](https://github.com/assetcorp/sirannon-db/commit/38096063))
- **cdc:** notify every subscriber that misses changes, and keep the versions of columns that a merge leaves alone ([345daccb](https://github.com/assetcorp/sirannon-db/commit/345daccb))
- **cdc:** record the text of a JSON function as text, and keep sync going past an unreadable change ([472268e2](https://github.com/assetcorp/sirannon-db/commit/472268e2))
- **migrations:** keep the change events and the expiry rule of a table that a migration rebuilds ([c667e933](https://github.com/assetcorp/sirannon-db/commit/c667e933))
- **replication:** free the column versions of deleted rows and drain the change log under device sync ([e131187f](https://github.com/assetcorp/sirannon-db/commit/e131187f))
- **replication:** remove the column versions that precede a delete without reading the deleted table ([c07736a8](https://github.com/assetcorp/sirannon-db/commit/c07736a8))
- **replication:** free the column versions of deleted rows with binary keys and in renamed tables ([38c8bc60](https://github.com/assetcorp/sirannon-db/commit/38c8bc60))
- **replication:** free the column versions of a renamed table inside the rename ([4f74694d](https://github.com/assetcorp/sirannon-db/commit/4f74694d))
- **replication:** settle each node's driver before a new group replicates pages ([a0631b39](https://github.com/assetcorp/sirannon-db/commit/a0631b39))
- **replication:** keep the page history of a group and settle one feature level at a time ([6f39be73](https://github.com/assetcorp/sirannon-db/commit/6f39be73))
- **replication:** let a node without page replication serve its row replication groups after a restart ([85118958](https://github.com/assetcorp/sirannon-db/commit/85118958))
- **replication:** keep small writes fast with compact column versions and leave new columns without a version ([5d741f67](https://github.com/assetcorp/sirannon-db/commit/5d741f67))
- **replication:** empty the change log at full speed after deletes with compact column versions ([5ce590f0](https://github.com/assetcorp/sirannon-db/commit/5ce590f0))
- **replication:** keep the versions of dropped tables and columns when a database converts ([4022b3bb](https://github.com/assetcorp/sirannon-db/commit/4022b3bb))
- **replication:** keep the version of every column through a rollback, a split clean-up, and a lost coordinator ([1a25e36a](https://github.com/assetcorp/sirannon-db/commit/1a25e36a))
- **replication:** keep the versions of a row that one transaction deletes and inserts again across two clean-ups ([c4b8dbbf](https://github.com/assetcorp/sirannon-db/commit/c4b8dbbf))
- **replication:** commit a transaction that spans several batches at once on a static-mode replica ([9a7553ba](https://github.com/assetcorp/sirannon-db/commit/9a7553ba))
- **replication:** resume a split transaction when a batch arrives twice or its acknowledgement arrives late ([cdb77295](https://github.com/assetcorp/sirannon-db/commit/cdb77295))
- **replication:** elect a new primary when only the former primary holds the durability commit ([b35822b8](https://github.com/assetcorp/sirannon-db/commit/b35822b8))
- **replication:** refuse a takeover by a voter that lacks the durability commit when no other voter can report ([3ba39ff6](https://github.com/assetcorp/sirannon-db/commit/3ba39ff6))
- **replication:** retry a takeover after a drain ends and keep schema effects in step with nested rollbacks and empty batches ([307ef2fc](https://github.com/assetcorp/sirannon-db/commit/307ef2fc))
- **replication:** rebuild a page replica that an operator marks repairing while it is connected ([efab49a2](https://github.com/assetcorp/sirannon-db/commit/efab49a2))
- **replication:** rank page copies by the version of the group's state and prove every restart in a restored coordinator store ([84464be8](https://github.com/assetcorp/sirannon-db/commit/84464be8))
- **replication:** upload the waiting writes of a stored group that the application closes ([ffbd2cf6](https://github.com/assetcorp/sirannon-db/commit/ffbd2cf6))
- **replication:** release an idle replica whose primary closes before the replica joins ([e0c958a7](https://github.com/assetcorp/sirannon-db/commit/e0c958a7))
- **replication:** let a replica of a stored group take over while the object store is down ([df792f0b](https://github.com/assetcorp/sirannon-db/commit/df792f0b))
- **replication:** close a stored group again after its upload while a voter is away ([0aa8ec5e](https://github.com/assetcorp/sirannon-db/commit/0aa8ec5e))
- **replication:** keep the version floor of a level 7 group when a 0.5.8 server promotes a voter ([3e925cae](https://github.com/assetcorp/sirannon-db/commit/3e925cae))
- **replication:** let a group delete unused pieces and replace a lost copy in the store ([303a9372](https://github.com/assetcorp/sirannon-db/commit/303a9372))
- **replication:** retry the first commit of a term until the voters can rank the primary's version ([d8955404](https://github.com/assetcorp/sirannon-db/commit/d8955404))
- **replication:** keep the latest feature level when a lease renewal overlaps a level change ([32ab69f9](https://github.com/assetcorp/sirannon-db/commit/32ab69f9))
- **replication:** resend a batch after a transport throws ([3eddade9](https://github.com/assetcorp/sirannon-db/commit/3eddade9))
- **replication:** resync every subscriber whose changes differ from the replication group ([93c0f608](https://github.com/assetcorp/sirannon-db/commit/93c0f608))
- **replication:** pace devices by the recorded gaps and report a resync only while the replica serves reads ([cde517cf](https://github.com/assetcorp/sirannon-db/commit/cde517cf))
- **replication:** continue a device stream after a resync and send only the changes after it ([19915b76](https://github.com/assetcorp/sirannon-db/commit/19915b76))
- **server:** give each object storage error its status and a message without server paths ([c203b167](https://github.com/assetcorp/sirannon-db/commit/c203b167))
- **server:** send a fixed message for a page that the disk lacks ([5ec79a3a](https://github.com/assetcorp/sirannon-db/commit/5ec79a3a))
- **sqlite:** leave no exit handler behind when Node unloads the library ([156c68cc](https://github.com/assetcorp/sirannon-db/commit/156c68cc))
- **storage:** keep a stored file at one commit after a checkpoint that an open read limits ([fab71eb2](https://github.com/assetcorp/sirannon-db/commit/fab71eb2))
- **storage:** stop a server from confirming uploads after another server takes over its database ([be899f0e](https://github.com/assetcorp/sirannon-db/commit/be899f0e))
- **storage:** keep the upload time through a change of the limits and report the error of the store ([cba8046f](https://github.com/assetcorp/sirannon-db/commit/cba8046f))
- **storage:** answer the interrupts of Node while a query waits for the store ([947ebe14](https://github.com/assetcorp/sirannon-db/commit/947ebe14))
- **storage:** keep late requests, holds, and undecided restores from harming a database ([4b13363b](https://github.com/assetcorp/sirannon-db/commit/4b13363b))
- **storage:** keep the order of a copy installation on a database without the setting ([699a057c](https://github.com/assetcorp/sirannon-db/commit/699a057c))
- **storage:** open a database after a crash at the end of its move out of the store ([4b7e6ed5](https://github.com/assetcorp/sirannon-db/commit/4b7e6ed5))
- **storage:** refuse an ordinary open while an undecided restore waits at the path ([a7f5523c](https://github.com/assetcorp/sirannon-db/commit/a7f5523c))
- **storage:** open an ordinary database on Expo without expo-file-system ([059c1e4e](https://github.com/assetcorp/sirannon-db/commit/059c1e4e))
- **storage:** free the cache in 64 KiB blocks on Windows, and count the disk space of each block ([be56816a](https://github.com/assetcorp/sirannon-db/commit/be56816a))
- **storage:** keep macOS from filling the space next to each cached page ([70566c21](https://github.com/assetcorp/sirannon-db/commit/70566c21))
- **storage:** resync subscribers after a server opens a database from the store ([4b7d53f8](https://github.com/assetcorp/sirannon-db/commit/4b7d53f8))
- **storage:** open an oversized database read-only on an empty disk ([227882e2](https://github.com/assetcorp/sirannon-db/commit/227882e2))
- **sync:** delete the row of a device change that has no old row by its primary key ([31202b42](https://github.com/assetcorp/sirannon-db/commit/31202b42))
- **sync:** record a device delete under the key that SQLite stores and refuse a key of another type ([e93feca4](https://github.com/assetcorp/sirannon-db/commit/e93feca4))
- **sync:** create the change log with the device identity so that a first migration can follow it ([33f04bd7](https://github.com/assetcorp/sirannon-db/commit/33f04bd7))
- **sync:** keep the type and the name of every key column when a device pushes a row ([5e996058](https://github.com/assetcorp/sirannon-db/commit/5e996058))

### 🔥 Performance

- **replication:** install a page without a read of the copy that it replaces ([c825fd5b](https://github.com/assetcorp/sirannon-db/commit/c825fd5b))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.5.8 (2026-12-25)

### 🩹 Fixes

- **replication:** reconnect an attached database after a peer refuses it ([33ca9add](https://github.com/assetcorp/sirannon-db/commit/33ca9add))
- **replication:** reconnect attached databases on nodes that also run a pool ([e8587b9b](https://github.com/assetcorp/sirannon-db/commit/e8587b9b))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.5.7 (2026-12-25)

### 🚀 Features

- **client:** let a cookie-authenticated browser client opt back into sending cookies ([fcb949c7](https://github.com/assetcorp/sirannon-db/commit/fcb949c7))

### 🩹 Fixes

- **client:** send no cookies with client requests ([28740491](https://github.com/assetcorp/sirannon-db/commit/28740491))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.5.6 (2026-12-24)

### 🩹 Fixes

- **replication:** resume writes when replicas reconnect before the primary's restart proof ([532390ec](https://github.com/assetcorp/sirannon-db/commit/532390ec))
- **replication:** keep an owed restart proof while the session view catches up ([ac774d38](https://github.com/assetcorp/sirannon-db/commit/ac774d38))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.5.5 (2026-12-22)

### 🩹 Fixes

- **core:** keep the change log within its retention without a subscriber ([daa24e6c](https://github.com/assetcorp/sirannon-db/commit/daa24e6c))
- **core:** keep every change that a device or a replica needs while the log is pruned ([6c26d2fe](https://github.com/assetcorp/sirannon-db/commit/6c26d2fe))
- **core:** keep a server's retention settings in the database file ([682f0581](https://github.com/assetcorp/sirannon-db/commit/682f0581))
- **core:** keep the longest retention window while servers start and stop ([09314ef9](https://github.com/assetcorp/sirannon-db/commit/09314ef9))
- **core:** read the change log before the backup cycle starts ([f29052c8](https://github.com/assetcorp/sirannon-db/commit/f29052c8))
- **deps:** move vite, minimatch and semver to versions without known vulnerabilities ([736f926e](https://github.com/assetcorp/sirannon-db/commit/736f926e))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.5.4 (2026-12-19)

### 🚀 Features

- **core:** read column details under row and byte limits inside a transaction ([414377eb](https://github.com/assetcorp/sirannon-db/commit/414377eb))

### 🩹 Fixes

- **core:** refuse statements after SQLite rolls a transaction back and keep replicated callbacks in step ([8d220c89](https://github.com/assetcorp/sirannon-db/commit/8d220c89))
- **core:** refuse statements still waiting when a transaction callback fails and skip leading semicolons in statement checks ([3bac1a0a](https://github.com/assetcorp/sirannon-db/commit/3bac1a0a))
- **replication:** record the replication check state at the savepoint so a failed joined write keeps missed captures ([b70caacb](https://github.com/assetcorp/sirannon-db/commit/b70caacb))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.5.3 (2026-12-18)

### 🚀 Features

- **replication:** copy committed SQLite pages across hosted groups ([435c03c7](https://github.com/assetcorp/sirannon-db/commit/435c03c7))
- **replication:** let hosted groups copy pages from the first snapshot ([402441b6](https://github.com/assetcorp/sirannon-db/commit/402441b6))
- **replication:** compact a live level 6 primary while replicas keep confirming writes ([f7367ecc](https://github.com/assetcorp/sirannon-db/commit/f7367ecc))
- **replication:** limit the copy and compaction speed so writes keep their speed ([6e7e9996](https://github.com/assetcorp/sirannon-db/commit/6e7e9996))

### 🩹 Fixes

- **encryption:** keep rows with a NULL key through a compaction or key change ([6a742383](https://github.com/assetcorp/sirannon-db/commit/6a742383))
- **encryption:** re-key the store of rolled-back changes with the database in a key change ([5ab3e9bf](https://github.com/assetcorp/sirannon-db/commit/5ab3e9bf))
- **encryption:** hash session rowids with their type so live compaction applies its captured writes ([3224c8ea](https://github.com/assetcorp/sirannon-db/commit/3224c8ea))
- **replication:** verify page history before serving writes after failover ([0701a932](https://github.com/assetcorp/sirannon-db/commit/0701a932))
- **replication:** preserve page history across migrations and device retries ([05e6244e](https://github.com/assetcorp/sirannon-db/commit/05e6244e))
- **replication:** preserve page acknowledgements when idle groups reopen ([ac72b3c0](https://github.com/assetcorp/sirannon-db/commit/ac72b3c0))
- **replication:** release idle groups after the coordinator records the last voter ([0098d6a3](https://github.com/assetcorp/sirannon-db/commit/0098d6a3))
- **replication:** apply secure deletion when opening the upgrade snapshot ([1a7555b5](https://github.com/assetcorp/sirannon-db/commit/1a7555b5))
- **replication:** skip a snapshot once the coordinator records the vote ([8b2687f8](https://github.com/assetcorp/sirannon-db/commit/8b2687f8))
- **replication:** install a full page copy as the replica database ([805a6145](https://github.com/assetcorp/sirannon-db/commit/805a6145))
- **replication:** keep writes moving during live compaction ([bf5c6ecb](https://github.com/assetcorp/sirannon-db/commit/bf5c6ecb))
- **replication:** restart an unfinished row copy after an aborted page upgrade ([1d684d08](https://github.com/assetcorp/sirannon-db/commit/1d684d08))
- **replication:** leave the term start unrecorded once a page upgrade begins ([ec8ba3bc](https://github.com/assetcorp/sirannon-db/commit/ec8ba3bc))
- **replication:** free the receive slot before removing the staged commit file ([be3ddc08](https://github.com/assetcorp/sirannon-db/commit/be3ddc08))
- **replication:** hold page replication back while a shared node of an earlier release is live ([bb5ea91a](https://github.com/assetcorp/sirannon-db/commit/bb5ea91a))
- **replication:** register level 6 only when the node's driver loads Sirannon SQLite ([97c85161](https://github.com/assetcorp/sirannon-db/commit/97c85161))
- **replication:** restart stopped page groups and apply the restart rules at level 6 ([169af50e](https://github.com/assetcorp/sirannon-db/commit/169af50e))
- **replication:** keep a level 6 node's rolled-back changes in a local store instead of a database image ([0efa1397](https://github.com/assetcorp/sirannon-db/commit/0efa1397))
- **replication:** finish snapshot installs behind a due backup and rewind change feeds to the installed log ([c9a365a0](https://github.com/assetcorp/sirannon-db/commit/c9a365a0))
- **replication:** send devices to the primary of a page group and refuse nested change-log maintenance ([1c83b534](https://github.com/assetcorp/sirannon-db/commit/1c83b534))
- **replication:** restore a level 6 group record that an earlier release rewrote without its page fields ([5ab45801](https://github.com/assetcorp/sirannon-db/commit/5ab45801))
- **replication:** bound the page commit history and remove leftover page files ([49f112ca](https://github.com/assetcorp/sirannon-db/commit/49f112ca))
- **skills:** read the version in use from the lock file ([c1e658c4](https://github.com/assetcorp/sirannon-db/commit/c1e658c4))
- **skills:** declare the encryption key loader in the example ([6bd1771a](https://github.com/assetcorp/sirannon-db/commit/6bd1771a))
- **sync:** mark the device push tables ready only after the transaction that creates them commits ([5f603053](https://github.com/assetcorp/sirannon-db/commit/5f603053))

### 🔥 Performance

- **replication:** share page checksums and release commits once every member has them ([28dc47c9](https://github.com/assetcorp/sirannon-db/commit/28dc47c9))
- **replication:** record a page write in one worker call and frame it once for all replicas ([0ca9cc22](https://github.com/assetcorp/sirannon-db/commit/0ca9cc22))
- **replication:** stream page copies while the primary serves writes ([127c5d36](https://github.com/assetcorp/sirannon-db/commit/127c5d36))
- **replication:** count buffer memory in the engine's whole-heap limit to stop constant full cleanups ([e17aa0bd](https://github.com/assetcorp/sirannon-db/commit/e17aa0bd))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.5.2 (2026-12-16)

### 🚀 Features

- **adapters:** keep Mastra storage and LangGraph.js checkpoints in Sirannon ([dbed5976](https://github.com/assetcorp/sirannon-db/commit/dbed5976))

### 🩹 Fixes

- **adapters:** support Knowledge savepoints, numbered parameters, and refuse in-memory databases ([93e18047](https://github.com/assetcorp/sirannon-db/commit/93e18047))
- **adapters:** recognise in-memory URIs with fragments and percent-encoded modes ([45512b40](https://github.com/assetcorp/sirannon-db/commit/45512b40))
- **adapters:** read an empty checkpoint id as the latest, refuse maxRetries below 1, and correct the examples and write docs ([38f0f1c1](https://github.com/assetcorp/sirannon-db/commit/38f0f1c1))
- **mastra:** refuse a remote database at construction and state that the store is embedded-only ([172c061f](https://github.com/assetcorp/sirannon-db/commit/172c061f))
- **replication:** make room for registered groups when the pool is full ([9cb102cd](https://github.com/assetcorp/sirannon-db/commit/9cb102cd))
- **skills:** have the user install uWebSockets.js and approve native builds ([d8c5cce0](https://github.com/assetcorp/sirannon-db/commit/d8c5cce0))
- **skills:** point the user to the docs to install uWebSockets.js ([8b36b789](https://github.com/assetcorp/sirannon-db/commit/8b36b789))
- **skills:** leave the uWebSockets.js install to the server's error message ([bb05e1aa](https://github.com/assetcorp/sirannon-db/commit/bb05e1aa))
- **skills:** describe the product without install or run steps ([75d2e63f](https://github.com/assetcorp/sirannon-db/commit/75d2e63f))

### 🔥 Performance

- **backup:** read chain histories with up to eight concurrent requests ([d1c4302b](https://github.com/assetcorp/sirannon-db/commit/d1c4302b))
- **core:** limit cached statements per writer thread ([e347c50d](https://github.com/assetcorp/sirannon-db/commit/e347c50d))
- **core:** keep reused statements cached on their connection ([edfc1ab6](https://github.com/assetcorp/sirannon-db/commit/edfc1ab6))
- **replication:** schedule idle releases and retry rejected group opens ([629ec9c4](https://github.com/assetcorp/sirannon-db/commit/629ec9c4))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.5.1 (2026-12-15)

### 🩹 Fixes

- **backup:** restore from the chain of the latest primary term ([2429207d](https://github.com/assetcorp/sirannon-db/commit/2429207d))
- **client:** check SQL support on the selected server after failover ([f37f76a1](https://github.com/assetcorp/sirannon-db/commit/f37f76a1))
- **client:** set a node aside only when the node itself is unreachable ([c90f86ca](https://github.com/assetcorp/sirannon-db/commit/c90f86ca))
- **replication:** prioritise active databases and refresh client routes after failover ([9f8cf591](https://github.com/assetcorp/sirannon-db/commit/9f8cf591))
- **replication:** prioritise active databases and reduce disk writes during failover ([32f130f5](https://github.com/assetcorp/sirannon-db/commit/32f130f5))
- **replication:** renew expired leases before retrying node registration ([5dc9bf7e](https://github.com/assetcorp/sirannon-db/commit/5dc9bf7e))
- **replication:** finish a received copy when the source disconnects during commit ([403a759a](https://github.com/assetcorp/sirannon-db/commit/403a759a))
- **replication:** isolate stalled promotions and resume after clock overflow ([e2e531df](https://github.com/assetcorp/sirannon-db/commit/e2e531df))
- **replication:** keep pooled replicas open when the primary connection drops ([eab5f11b](https://github.com/assetcorp/sirannon-db/commit/eab5f11b))
- **replication:** renew the node session alongside the controller lease and preserve peer recovery ([a98c006c](https://github.com/assetcorp/sirannon-db/commit/a98c006c))
- **replication:** record idle promotions before voters rejoin after session loss ([2a8f4716](https://github.com/assetcorp/sirannon-db/commit/2a8f4716))
- **replication:** keep idle promotions and writes moving during backup delays ([0a2ccbd8](https://github.com/assetcorp/sirannon-db/commit/0a2ccbd8))
- **replication:** reduce repeated work on hosted writes and idle backups ([6ab0f18b](https://github.com/assetcorp/sirannon-db/commit/6ab0f18b))
- **replication:** promote without waiting when a new controller saw the old primary alive ([76d31aea](https://github.com/assetcorp/sirannon-db/commit/76d31aea))
- **replication:** stop a failing backup destination from stalling idle promotions ([87e8bd74](https://github.com/assetcorp/sirannon-db/commit/87e8bd74))
- **replication:** return a group to service when every voter restarts before its new primary records its term ([2bbd93d9](https://github.com/assetcorp/sirannon-db/commit/2bbd93d9))
- **replication:** promote no database onto a node while it shuts down ([ad031ca3](https://github.com/assetcorp/sirannon-db/commit/ad031ca3))
- **sync:** keep an applied batch when merging its clock overflows ([9437101d](https://github.com/assetcorp/sirannon-db/commit/9437101d))

### 🔥 Performance

- **backup:** release idle writers without extra backup turns ([d08a9f60](https://github.com/assetcorp/sirannon-db/commit/d08a9f60))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.5.0 (2026-12-14)

### 🚀 Features

- **replication:** reopen idle groups on demand within a node limit ([19c74cac](https://github.com/assetcorp/sirannon-db/commit/19c74cac))

### 🩹 Fixes

- **backup:** preserve the source page size in encrypted copies ([bd0e53e4](https://github.com/assetcorp/sirannon-db/commit/bd0e53e4))
- **backup:** start a fresh chain when a voter returns after another full copy ([23d2a6a4](https://github.com/assetcorp/sirannon-db/commit/23d2a6a4))
- **replication:** recover stalled groups and preserve backups and write receipts ([286ad5b4](https://github.com/assetcorp/sirannon-db/commit/286ad5b4))
- **replication:** bound shared queues and discard stale voter reports ([31e87110](https://github.com/assetcorp/sirannon-db/commit/31e87110))
- **replication:** release history timers after a resume or shutdown ([25c20f80](https://github.com/assetcorp/sirannon-db/commit/25c20f80))
- **replication:** recover dormant groups and hold pooled copies through server requests ([485d42d1](https://github.com/assetcorp/sirannon-db/commit/485d42d1))
- **replication:** prevent a second history rollback after a replica confirms writes ([4490e693](https://github.com/assetcorp/sirannon-db/commit/4490e693))
- **replication:** retry interrupted copies without cancelling a newer request ([de6d4230](https://github.com/assetcorp/sirannon-db/commit/de6d4230))

### 🔥 Performance

- **replication:** prioritise active databases during voter failover ([7973aa03](https://github.com/assetcorp/sirannon-db/commit/7973aa03))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.4.22 (2026-12-11)

### 🚀 Features

- **row-expiry:** delete expired rows from tables that a migration pragma declares ([829a97d5](https://github.com/assetcorp/sirannon-db/commit/829a97d5))

### 🩹 Fixes

- **row-expiry:** sweep on hosted clusters, copy rules in static mode, and keep replicas from deleting ([1cc3df29](https://github.com/assetcorp/sirannon-db/commit/1cc3df29))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.4.21 (2026-12-11)

### 🚀 Features

- **backup:** restore a backup as a new database with no replication history of its source ([1f734601](https://github.com/assetcorp/sirannon-db/commit/1f734601))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.4.20 (2026-12-09)

### 🩹 Fixes

- **coordinator:** reopen a broken etcd watch within a second of etcd answering again ([37e1b643](https://github.com/assetcorp/sirannon-db/commit/37e1b643))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.4.19 (2026-12-09)

### 🩹 Fixes

- **replication:** keep a table rebuilt through drop and rename replicating ([85802c8a](https://github.com/assetcorp/sirannon-db/commit/85802c8a))
- **replication:** stop watching a dropped table inside the transaction that drops it ([6eae64c2](https://github.com/assetcorp/sirannon-db/commit/6eae64c2))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.4.18 (2026-12-09)

### 🩹 Fixes

- **core:** count a write's end towards the writer's idle time ([707b77e5](https://github.com/assetcorp/sirannon-db/commit/707b77e5))
- **replication:** recover a group whose voters all restart after a failover ([b7a9a074](https://github.com/assetcorp/sirannon-db/commit/b7a9a074))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.4.17 (2026-12-09)

### 🚀 Features

- **core:** compact a database while every row keeps its rowid ([fe23b77e](https://github.com/assetcorp/sirannon-db/commit/fe23b77e))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.4.16 (2026-12-05)

### 🩹 Fixes

- **replication:** verify write capture and preserve row identity on replicas ([0f7fbb5](https://github.com/assetcorp/sirannon-db/commit/0f7fbb5))
- **replication:** check committed writes and resolve both ends of a key move ([bb829b5](https://github.com/assetcorp/sirannon-db/commit/bb829b5))
- **replication:** account for indirect writes and resolve stored destination keys ([350104c](https://github.com/assetcorp/sirannon-db/commit/350104c))
- **replication:** match rows with the primary key index collations ([8dacda5](https://github.com/assetcorp/sirannon-db/commit/8dacda5))
- **replication:** preserve index terms and match table names using SQLite case rules ([97f6b40](https://github.com/assetcorp/sirannon-db/commit/97f6b40))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.4.15 (2026-12-04)

### 🩹 Fixes

- **core:** let writer connections close before stopping their thread ([c96050a](https://github.com/assetcorp/sirannon-db/commit/c96050a))
- **core:** drain timed-out writers and bound channel acquisition ([2ea7eca](https://github.com/assetcorp/sirannon-db/commit/2ea7eca))
- **core:** settle late write reports when close times out ([537cdf4](https://github.com/assetcorp/sirannon-db/commit/537cdf4))
- **core:** wait for a retiring writer before closing or reopening ([3a5fe10](https://github.com/assetcorp/sirannon-db/commit/3a5fe10))
- **replication:** let a returning primary wait for offline in-sync voters ([e065b93](https://github.com/assetcorp/sirannon-db/commit/e065b93))
- **replication:** verify membership and write readiness during restart ([2cfcf6b](https://github.com/assetcorp/sirannon-db/commit/2cfcf6b))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.4.14 (2026-12-04)

### 🚀 Features

- **release:** reuse verified native binaries from main ([b2173d3](https://github.com/assetcorp/sirannon-db/commit/b2173d3))
- **release:** stage npm packages for maintainer approval ([d6889cd](https://github.com/assetcorp/sirannon-db/commit/d6889cd))
- **replication:** send at commit and share flushes across concurrent writes ([9f6e357](https://github.com/assetcorp/sirannon-db/commit/9f6e357))

### 🩹 Fixes

- **ci:** bypass native caches for configured build hooks ([60916bf](https://github.com/assetcorp/sirannon-db/commit/60916bf))
- **ci:** select pull request checks from changed files ([390fedd](https://github.com/assetcorp/sirannon-db/commit/390fedd))
- **ci:** run all suites for checked Markdown inputs ([ab30a56](https://github.com/assetcorp/sirannon-db/commit/ab30a56))
- **release:** bind verified binaries to the selected upload ([214ef34](https://github.com/assetcorp/sirannon-db/commit/214ef34))
- **release:** build from source for nested pnpm workspaces ([7b8c2e0](https://github.com/assetcorp/sirannon-db/commit/7b8c2e0))
- **release:** verify the source and tarballs before retrying a release ([bb548db](https://github.com/assetcorp/sirannon-db/commit/bb548db))
- **replication:** preserve deferred keys on the first queued transaction ([22eeee9](https://github.com/assetcorp/sirannon-db/commit/22eeee9))
- **replication:** preserve caller limits and recover only rolled-back writes ([ab9e259](https://github.com/assetcorp/sirannon-db/commit/ab9e259))
- **replication:** roll back timed out migrations and report worker exits ([cfce98e](https://github.com/assetcorp/sirannon-db/commit/cfce98e))
- **replication:** preserve grouped writes on shared writer threads ([bc7bb56](https://github.com/assetcorp/sirannon-db/commit/bc7bb56))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.4.13 (2026-12-04)

### 🚀 Features

- **core:** cap database size and share writer threads across databases ([cfe8351](https://github.com/assetcorp/sirannon-db/commit/cfe8351))

### 🩹 Fixes

- **cdc:** reuse schema statements during replica replay ([bdc3aad](https://github.com/assetcorp/sirannon-db/commit/bdc3aad))
- **core:** preserve transaction and connection guarantees under database limits ([8b085a5](https://github.com/assetcorp/sirannon-db/commit/8b085a5))
- **core:** release failed opens and report pooled writer close failures ([91f9bb9](https://github.com/assetcorp/sirannon-db/commit/91f9bb9))
- **encryption:** batch schema writes during key changes ([1524a0f](https://github.com/assetcorp/sirannon-db/commit/1524a0f))
- **replication:** bound replay across transactions and preserve capture columns ([4c3be07](https://github.com/assetcorp/sirannon-db/commit/4c3be07))
- **sync:** preserve blob checksums on devices without Buffer ([71311d9](https://github.com/assetcorp/sirannon-db/commit/71311d9))
- **sync:** reuse native statements across size-limited replay transactions ([b93e79e](https://github.com/assetcorp/sirannon-db/commit/b93e79e))

### 🔥 Performance

- **sync:** use native base64 for Node snapshot checksums ([0fb3f5e](https://github.com/assetcorp/sirannon-db/commit/0fb3f5e))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.4.12 (2026-12-04)

### 🚀 Features

- **replication:** host database groups on a shared node ([260e890](https://github.com/assetcorp/sirannon-db/commit/260e890))

### 🩹 Fixes

- **deps:** update ws and terser to patched releases ([c1e335f](https://github.com/assetcorp/sirannon-db/commit/c1e335f))
- **release:** read the Nx release tag pattern ([1826f6d](https://github.com/assetcorp/sirannon-db/commit/1826f6d))
- **replication:** verify snapshot history and bound streamed changes ([0149422](https://github.com/assetcorp/sirannon-db/commit/0149422))
- **replication:** serialize independent writes on each connection ([20d249e](https://github.com/assetcorp/sirannon-db/commit/20d249e))
- **replication:** preserve concurrent authority reads on private engines ([98081c1](https://github.com/assetcorp/sirannon-db/commit/98081c1))
- **replication:** recover hosted groups independently after a lease change ([ef54f2e](https://github.com/assetcorp/sirannon-db/commit/ef54f2e))
- **replication:** preserve migration checksums and report fenced primaries ([995e7d2](https://github.com/assetcorp/sirannon-db/commit/995e7d2))
- **replication:** fence group moves and preserve acknowledged writes ([2d6371e](https://github.com/assetcorp/sirannon-db/commit/2d6371e))
- **replication:** register a private primary before proving its term ([8798afd](https://github.com/assetcorp/sirannon-db/commit/8798afd))
- **replication:** recover peer membership and log positions on rejoin ([e7630d9](https://github.com/assetcorp/sirannon-db/commit/e7630d9))
- **replication:** fence group upgrades against live member versions ([63dc91f](https://github.com/assetcorp/sirannon-db/commit/63dc91f))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.4.11 (2026-12-02)

### 🩹 Fixes

- **cdc:** recover the last assigned change sequence when reopening a feed ([0a40edc](https://github.com/assetcorp/sirannon-db/commit/0a40edc))
- **ci:** accept mixed-case npm names and YAML separator tabs ([44e1639](https://github.com/assetcorp/sirannon-db/commit/44e1639))
- **deps:** allow exact release exclusions and update cross-spawn to 7.1.2 ([74eefaa](https://github.com/assetcorp/sirannon-db/commit/74eefaa))
- **server:** resume device snapshots from the last assigned change sequence ([5908440](https://github.com/assetcorp/sirannon-db/commit/5908440))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.4.10 (2026-12-01)

### 🩹 Fixes

- **deps:** update vulnerable dependencies and group security updates ([97051b5](https://github.com/assetcorp/sirannon-db/commit/97051b5))
- **deps:** preserve browser types and failover startup checks ([112b239](https://github.com/assetcorp/sirannon-db/commit/112b239))
- **examples:** use the router that TanStack Start provides ([417fc7e](https://github.com/assetcorp/sirannon-db/commit/417fc7e))
- **server:** close change feeds when their database closes ([aa13759](https://github.com/assetcorp/sirannon-db/commit/aa13759))
- **server:** drain write replies when a close hook starts shutdown ([e199ac0](https://github.com/assetcorp/sirannon-db/commit/e199ac0))
- **server:** let the transport flush before closing the app ([5ecdfce](https://github.com/assetcorp/sirannon-db/commit/5ecdfce))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.4.9 (2026-11-29)

### 🩹 Fixes

- **replication:** replicate triggers, views, renames, and column drops without running triggers twice ([5f512d2](https://github.com/assetcorp/sirannon-db/commit/5f512d2))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.4.8 (2026-11-29)

### 🚀 Features

- **core:** interrupt a statement that runs past its execution time limit and roll back its transaction ([a2cb12e](https://github.com/assetcorp/sirannon-db/commit/a2cb12e))
- **server:** answer a statement past its execution time limit with 422 and a fixed message ([2893d57](https://github.com/assetcorp/sirannon-db/commit/2893d57))

### 🩹 Fixes

- **core:** apply transaction deadlines to database reads ([2a7979e](https://github.com/assetcorp/sirannon-db/commit/2a7979e))
- **core:** commit limited standalone writes outside the timer ([0ce63a8](https://github.com/assetcorp/sirannon-db/commit/0ce63a8))
- **core:** preserve transaction errors from limited write commits ([dc0a96e](https://github.com/assetcorp/sirannon-db/commit/dc0a96e))
- **core:** give a call the callback deadline only when it runs inside the callback ([6c04fe9](https://github.com/assetcorp/sirannon-db/commit/6c04fe9))
- **sqlite:** enforce expired deadlines and stop unused watchdogs ([701034a](https://github.com/assetcorp/sirannon-db/commit/701034a))

### 🔥 Performance

- **core:** keep calls without an execution time limit on main's writer lock path ([4ad2e4f](https://github.com/assetcorp/sirannon-db/commit/4ad2e4f))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.4.7 (2026-11-25)

### 🩹 Fixes

- **cdc:** detach subscriber callbacks from writer holds ([fb45133](https://github.com/assetcorp/sirannon-db/commit/fb45133))
- **cdc:** schedule pruning after acknowledgements and restart ([1156c2f](https://github.com/assetcorp/sirannon-db/commit/1156c2f))
- **cdc:** detach inherited writer holds across databases ([723accd](https://github.com/assetcorp/sirannon-db/commit/723accd))
- **cdc:** settle a stopped feed before its replacement polls, and hold connections through an extension load ([af0a693](https://github.com/assetcorp/sirannon-db/commit/af0a693))
- **cdc:** restore the feed, prune, extension-load, and journal-check race fixes ([10ac084](https://github.com/assetcorp/sirannon-db/commit/10ac084))
- **core:** bound idle timer delays to the runtime limit ([73181fd](https://github.com/assetcorp/sirannon-db/commit/73181fd))
- **pool:** close idle readers after the timeout without a read, whatever writes continue ([fe06ae5](https://github.com/assetcorp/sirannon-db/commit/fe06ae5))
- **server:** wake the change feed on writes, batch device acknowledgements, and close idle connections ([9936a36](https://github.com/assetcorp/sirannon-db/commit/9936a36))

### 🔥 Performance

- **drivers:** sweep only the database file and its log with a plain stat ([5969bd7](https://github.com/assetcorp/sirannon-db/commit/5969bd7))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.4.6 (2026-11-24)

### 🩹 Fixes

- **encryption:** identify database files through SQLite so an open keeps the process's locks ([99b6905](https://github.com/assetcorp/sirannon-db/commit/99b6905))
- **encryption:** name both keys for a marker that an older release left beside the original file ([e7b0e6e](https://github.com/assetcorp/sirannon-db/commit/e7b0e6e))
- **encryption:** classify files without starting journal recovery ([eda29a5](https://github.com/assetcorp/sirannon-db/commit/eda29a5))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.4.5 (2026-11-24)

### 🚀 Features

- **core:** add queryWithColumns with row and byte limits, and refuse single-quoted _sirannon table names ([5196e53](https://github.com/assetcorp/sirannon-db/commit/5196e53))
- **server:** refuse column read fields on a named query message and check the column read vectors ([fa69282](https://github.com/assetcorp/sirannon-db/commit/fa69282))

### 🩹 Fixes

- require Node.js 22.16.0, the first release on which both SQLite drivers load and return every column ([f9afc72](https://github.com/assetcorp/sirannon-db/commit/f9afc72))
- require Node.js 22.20.0, the first release whose node:sqlite binds numbered parameters ([b162271](https://github.com/assetcorp/sirannon-db/commit/b162271))
- **client:** reject column integers outside SQLite range ([bc1b854](https://github.com/assetcorp/sirannon-db/commit/bc1b854))
- **core:** refuse a single-quoted _sirannon name inside a parenthesised table list ([fd11839](https://github.com/assetcorp/sirannon-db/commit/fd11839))
- **core:** guard grouped tables and window aliases ([730f5ee](https://github.com/assetcorp/sirannon-db/commit/730f5ee))
- **core:** guard table lists with a with alias ([c28b8a2](https://github.com/assetcorp/sirannon-db/commit/c28b8a2))
- **drivers:** refresh column details after statement execution ([9368717](https://github.com/assetcorp/sirannon-db/commit/9368717))
- **drivers:** read node:sqlite rows again when Node.js 22 returns them narrower than their columns ([da52a84](https://github.com/assetcorp/sirannon-db/commit/da52a84))
- **drivers:** step node:sqlite rows once where array reads keep a stale width, so no statement runs twice ([c1a8214](https://github.com/assetcorp/sirannon-db/commit/c1a8214))
- **drivers:** step node:sqlite rows one at a time where all() keeps the column count from before a schema change ([3b8500f](https://github.com/assetcorp/sirannon-db/commit/3b8500f))
- **drivers:** reset node sqlite iterators after failed reads ([8e16680](https://github.com/assetcorp/sirannon-db/commit/8e16680))
- **go:** reject incomplete column query answers ([69e5604](https://github.com/assetcorp/sirannon-db/commit/69e5604))
- **python:** require column query truncation in server answers ([ce69442](https://github.com/assetcorp/sirannon-db/commit/ce69442))
- **server:** finish sending an HTTP answer before a graceful close ends its connection ([4c91826](https://github.com/assetcorp/sirannon-db/commit/4c91826))
- **server:** drain early error answers during close ([7f590e0](https://github.com/assetcorp/sirannon-db/commit/7f590e0))

### ❤️ Thank You

- assetcorp @assetcorp

## 0.4.4 (2026-11-24)

### 🩹 Fixes

- **core:** refuse a caller's transaction control and temporary objects with FORBIDDEN_SQL ([806a839](https://github.com/assetcorp/sirannon-db/commit/806a839))
- **core:** read named parameters the way SQLite does so the guard sees the statement after them ([cbe8a4f](https://github.com/assetcorp/sirannon-db/commit/cbe8a4f))

### ❤️ Thank You

- assetcorp

## 0.4.3 (2026-11-22)

### 🚀 Features

- **benchmarks:** bold the winning operating point at each in-flight limit in the concurrency tables ([3ebf321](https://github.com/assetcorp/sirannon-db/commit/3ebf321))
- ⚠️  **core:** add a checkpoint method and refuse PRAGMA wal_checkpoint through query and execute ([a838c99](https://github.com/assetcorp/sirannon-db/commit/a838c99))

### 🩹 Fixes

- **backup:** checkpoint without an optional observer ([8d3f9ea](https://github.com/assetcorp/sirannon-db/commit/8d3f9ea))
- **cdc:** keep change capture through migrations that copy a table or run after a restart ([baa45bc](https://github.com/assetcorp/sirannon-db/commit/baa45bc))
- **cdc:** preserve capture across migration SQL forms ([b2639e1](https://github.com/assetcorp/sirannon-db/commit/b2639e1))
- **cdc:** identify capture triggers by their insert target ([74b0f32](https://github.com/assetcorp/sirannon-db/commit/74b0f32))
- **cdc:** decode quoted schema names during migration copies ([0bb089d](https://github.com/assetcorp/sirannon-db/commit/0bb089d))
- **cdc:** keep created tables out of capture until a statement alters or drops schema ([d52eb7d](https://github.com/assetcorp/sirannon-db/commit/d52eb7d))
- **ci:** require streaming support in every native VFS check ([fe0516c](https://github.com/assetcorp/sirannon-db/commit/fe0516c))
- **ci:** isolate cancellation groups by pull request number ([956ebc6](https://github.com/assetcorp/sirannon-db/commit/956ebc6))
- **client:** honour checkpoint deadlines on both transports ([2b95f5a](https://github.com/assetcorp/sirannon-db/commit/2b95f5a))
- **client:** reject malformed checkpoint error responses ([c6f2f9a](https://github.com/assetcorp/sirannon-db/commit/c6f2f9a))
- **controller:** wait one session lease length before replacing a primary whose session a new controller has not read ([4b5a686](https://github.com/assetcorp/sirannon-db/commit/4b5a686))
- **controller:** measure the session wait with a monotonic clock ([ace9f68](https://github.com/assetcorp/sirannon-db/commit/ace9f68))
- **coordinator:** keep the newest group state when coordinator replies arrive out of order ([5225c10](https://github.com/assetcorp/sirannon-db/commit/5225c10))
- **coordinator:** follow a restored or new etcd cluster by its cluster ID ([5df1a01](https://github.com/assetcorp/sirannon-db/commit/5df1a01))
- **coordinator:** refuse a session lease at or below the one-second renewal floor ([3ca8482](https://github.com/assetcorp/sirannon-db/commit/3ca8482))
- **core:** preserve checkpoint contention and restore busy timeout ([d9679b4](https://github.com/assetcorp/sirannon-db/commit/d9679b4))
- **grpc:** refuse to start a server that binds only some addresses of its host name ([593acd7](https://github.com/assetcorp/sirannon-db/commit/593acd7))
- **migrations:** turn foreign keys off for a migration that copies a table ([8e785b3](https://github.com/assetcorp/sirannon-db/commit/8e785b3))
- **migrations:** refresh capture after each down migration ([c5a13db](https://github.com/assetcorp/sirannon-db/commit/c5a13db))
- **migrations:** claim captured changes after a restart ([fd6106e](https://github.com/assetcorp/sirannon-db/commit/fd6106e))
- **migrations:** recognise quoted pragmas and byte-order marks ([f6ed46d](https://github.com/assetcorp/sirannon-db/commit/f6ed46d))
- **migrations:** require SQL markers for device-safe foreign key flags ([f58cbbd](https://github.com/assetcorp/sirannon-db/commit/f58cbbd))
- **migrations:** guard callbacks on drivers without async context ([7215ec5](https://github.com/assetcorp/sirannon-db/commit/7215ec5))
- **migrations:** refuse calls into the database only while a function migration runs ([1356ded](https://github.com/assetcorp/sirannon-db/commit/1356ded))
- **replication:** keep an operator's cleared repairing flag instead of re-marking the node during its rebuild ([18c5c15](https://github.com/assetcorp/sirannon-db/commit/18c5c15))
- **replication:** require an acknowledgement after resetting peer progress ([7b1b0b4](https://github.com/assetcorp/sirannon-db/commit/7b1b0b4))
- **replication:** fence cancelled repair copies across awaits ([9078e98](https://github.com/assetcorp/sirannon-db/commit/9078e98))
- **replication:** check current acknowledgements before admitting replicas ([3730e3f](https://github.com/assetcorp/sirannon-db/commit/3730e3f))
- **replication:** keep no rolled-back changes for a cancelled repair copy ([af5e908](https://github.com/assetcorp/sirannon-db/commit/af5e908))
- **replication:** admit a replica after a full copy only on acknowledgements that name that copy ([7a36a1b](https://github.com/assetcorp/sirannon-db/commit/7a36a1b))
- **replication:** settle pending admission before resetting a copy ([91d6a46](https://github.com/assetcorp/sirannon-db/commit/91d6a46))
- **replication:** remove a copying joiner even when its pending admission fails ([796cfad](https://github.com/assetcorp/sirannon-db/commit/796cfad))
- **transport:** redial a connection whose Hello stalls and find a silent one through keepalive ([fb348c7](https://github.com/assetcorp/sirannon-db/commit/fb348c7))
- **transport:** preserve existing forwarded write deadlines ([0671290](https://github.com/assetcorp/sirannon-db/commit/0671290))

### ⚠️  Breaking Changes

- **core:** add a checkpoint method and refuse PRAGMA wal_checkpoint through query and execute  ([a838c99](https://github.com/assetcorp/sirannon-db/commit/a838c99))

### ❤️ Thank You

- assetcorp

## 0.4.2 (2026-11-15)

### 🩹 Fixes

- **core:** refuse VACUUM INTO and the temp_store_directory and data_store_directory pragmas with FORBIDDEN_SQL ([6f20428](https://github.com/assetcorp/sirannon-db/commit/6f20428))
- **core:** recognise SQLite byte-order marks and Unicode identifiers ([3ddedb7](https://github.com/assetcorp/sirannon-db/commit/3ddedb7))
- **core:** refuse reserved statements after EXPLAIN prefixes ([c5e06bf](https://github.com/assetcorp/sirannon-db/commit/c5e06bf))
- **core:** distinguish reserved pragma names from argument values ([703b0fa](https://github.com/assetcorp/sirannon-db/commit/703b0fa))

### ❤️ Thank You

- assetcorp

## 0.4.1 (2026-11-15)

### 🚀 Features

- **clients:** add generated Python and Go clients with an OpenAPI and AsyncAPI description ([f43654e](https://github.com/assetcorp/sirannon-db/commit/f43654e))
- **replication:** roll back a former primary's unreplicated writes into a review table, prove a restarted primary's writes, and fill each peer's send window ([35645eb](https://github.com/assetcorp/sirannon-db/commit/35645eb))

### 🩹 Fixes

- **benchmark:** lift the Postgres transaction timeout while loading data ([2112ed3](https://github.com/assetcorp/sirannon-db/commit/2112ed3))
- **clients:** check the table before resending a load, and await the restored database's first backup in its test ([a86cddc](https://github.com/assetcorp/sirannon-db/commit/a86cddc))
- **go:** refuse a per-query read concern on the topology client ([bc4f871](https://github.com/assetcorp/sirannon-db/commit/bc4f871))
- **go:** name the Go read-concern setting in the topology refusal ([214a225](https://github.com/assetcorp/sirannon-db/commit/214a225))
- **replication:** acknowledge coordinator-mode majority writes against the in-sync set ([6275782](https://github.com/assetcorp/sirannon-db/commit/6275782))
- **replication:** keep a node's unshared changes before a full copy, and keep the rows of a primary that 0.4 wrote ([fc9dab2](https://github.com/assetcorp/sirannon-db/commit/fc9dab2))
- **replication:** send at most the window's open slots each tick, so a peer whose sends fail cannot spin the sender ([53a6f55](https://github.com/assetcorp/sirannon-db/commit/53a6f55))

### ❤️ Thank You

- assetcorp

## 0.4.0 (2026-11-06)

### 🚀 Features

- **encryption:** encrypt databases at rest under a raw 32-byte key ([4616200](https://github.com/assetcorp/sirannon-db/commit/4616200))

### 🩹 Fixes

- **benchmarks:** end every overloaded rate step and refuse incomplete runs ([07f3480](https://github.com/assetcorp/sirannon-db/commit/07f3480))
- **benchmarks:** aggregate a repaired run and refuse mixed workload revisions ([055e794](https://github.com/assetcorp/sirannon-db/commit/055e794))
- **encryption:** carry sync, backups, extensions, and reads onto the connections that a key change reopens ([0d73a62](https://github.com/assetcorp/sirannon-db/commit/0d73a62))
- **encryption:** report a failure after the file swap as done with reopenError ([8c64bda](https://github.com/assetcorp/sirannon-db/commit/8c64bda))
- **expo:** preserve encryption errors, key changes, and rollback ([6cc78eb](https://github.com/assetcorp/sirannon-db/commit/6cc78eb))

### 🔥 Performance

- **reads:** hold the reader lease inside the read functions so a read adds no promise ([ae372e5](https://github.com/assetcorp/sirannon-db/commit/ae372e5))

### ❤️ Thank You

- assetcorp

## 0.3.5 (2026-11-05)

### 🚀 Features

- **benchmarks:** measure the TPC-C new-order transaction and publish round trips per operation ([af12a51](https://github.com/assetcorp/sirannon-db/commit/af12a51))
- **benchmarks:** drive the engines from a second machine at several in-flight limits on PostgreSQL 18 ([2c85b5f](https://github.com/assetcorp/sirannon-db/commit/2c85b5f))
- **benchmarks:** offer 1,000 to 64,000 a second in the full profile with finer steps above 8,000 ([d510629](https://github.com/assetcorp/sirannon-db/commit/d510629))
- **benchmarks:** search a wide rate gap above the operating point at the peak in-flight limit ([a92378a](https://github.com/assetcorp/sirannon-db/commit/a92378a))
- **ts:** count rows read and written per statement ([5ec1014](https://github.com/assetcorp/sirannon-db/commit/5ec1014))
- **ts:** meter rows read and written, including late and failed writes ([1f37533](https://github.com/assetcorp/sirannon-db/commit/1f37533))

### 🩹 Fixes

- **benchmarks:** keep VM-only run logs when syncing the cloud checkout ([a1c0a35](https://github.com/assetcorp/sirannon-db/commit/a1c0a35))
- **benchmarks:** keep unfetched runs on sync and clean up partial cloud setups ([2ebab52](https://github.com/assetcorp/sirannon-db/commit/2ebab52))
- **replication:** rebuild an emptied copy under its existing node ID and admit it only by proof ([ea01d1e](https://github.com/assetcorp/sirannon-db/commit/ea01d1e))
- **replication:** always accept removing a pending voter and record the first term before creating a group ([a94dcef](https://github.com/assetcorp/sirannon-db/commit/a94dcef))
- **server:** close a WebSocket upgrade that the authenticate hook refuses after a wait ([827a937](https://github.com/assetcorp/sirannon-db/commit/827a937))
- **ts:** log REPLACE deletes and reject stale transaction handles ([371cf05](https://github.com/assetcorp/sirannon-db/commit/371cf05))
- **ts:** refuse writer calls during a transaction callback ([d5f95f9](https://github.com/assetcorp/sirannon-db/commit/d5f95f9))
- **ts:** bind booleans as 1 or 0 in every driver ([e6aa92c](https://github.com/assetcorp/sirannon-db/commit/e6aa92c))
- **ts:** bind and read values exactly in wa-sqlite and expo drivers ([8182c21](https://github.com/assetcorp/sirannon-db/commit/8182c21))
- **ts:** restore read and write speed under heavy load and stop the node:sqlite close crash ([b07fe93](https://github.com/assetcorp/sirannon-db/commit/b07fe93))
- **ts:** read a backup's log position from one generation of the log ([51d80a7](https://github.com/assetcorp/sirannon-db/commit/51d80a7))

### ❤️ Thank You

- assetcorp

## 0.3.4 (2026-09-27)

### 🚀 Features

- add coding-agent skill and afterQuery error field ([447b033](https://github.com/assetcorp/sirannon-db/commit/447b033))
- **ts:** implement optional dependency handling for uWebSockets.js and gRPC ([cce8a7e](https://github.com/assetcorp/sirannon-db/commit/cce8a7e))
- **ts:** bound device CDC retention and recover from peer failures ([eff0ef0](https://github.com/assetcorp/sirannon-db/commit/eff0ef0))
- **ts:** watch the controller lease before a standby bids ([f887977](https://github.com/assetcorp/sirannon-db/commit/f887977))
- **ts:** isolate hook failures and sharpen commit and forwarding errors ([43c5897](https://github.com/assetcorp/sirannon-db/commit/43c5897))
- **ts:** gate table subscriptions and ride out an unreachable server ([9c2ad68](https://github.com/assetcorp/sirannon-db/commit/9c2ad68))
- **ts:** serve shared operations across every database ([9e8f6a3](https://github.com/assetcorp/sirannon-db/commit/9e8f6a3))
- **ts:** give browser-only builds a local device flow ([5305856](https://github.com/assetcorp/sirannon-db/commit/5305856))

### 🩹 Fixes

- **ts:** reject capital letters in tenant IDs ([c7aae50](https://github.com/assetcorp/sirannon-db/commit/c7aae50))
- **ts:** wait for device pull subscription in offline-start test ([684eaa9](https://github.com/assetcorp/sirannon-db/commit/684eaa9))

### ❤️ Thank You

- assetcorp

## 0.3.3 (2026-08-26)

### 🩹 Fixes

- **ts:** add missing TSDoc comments ([7e3b642](https://github.com/assetcorp/sirannon-db/commit/7e3b642))

### ❤️ Thank You

- assetcorp

## 0.3.2 (2026-08-26)

### 🩹 Fixes

- **ts:** enhance TSDoc comments across various modules ([5dfb443](https://github.com/assetcorp/sirannon-db/commit/5dfb443))

### ❤️ Thank You

- assetcorp

## 0.3.1 (2026-08-26)

### 🚀 Features

- **ci:** add republish option and update version description ([1aa08d5](https://github.com/assetcorp/sirannon-db/commit/1aa08d5))
- **ts:** implement stallTimeoutMs for database copy operations ([cd24a0b](https://github.com/assetcorp/sirannon-db/commit/cd24a0b))
- **ts:** add cluster status parsing and request credential handling functions ([53aeb9a](https://github.com/assetcorp/sirannon-db/commit/53aeb9a))
- **ts:** add browser-only mode for SQLite app with SQL console integration ([078c755](https://github.com/assetcorp/sirannon-db/commit/078c755))
- **ts:** enhance live query and subscription error handling with onError callbacks ([ed173fd](https://github.com/assetcorp/sirannon-db/commit/ed173fd))
- **ts:** introduce beforeSnapshot hook for snapshot access control and enhance hook management in core and server ([ab4a931](https://github.com/assetcorp/sirannon-db/commit/ab4a931))
- **ts:** improve subscription management ([3612886](https://github.com/assetcorp/sirannon-db/commit/3612886))
- **ts:** implement console height management and resizable SQL console component ([6e4a9f0](https://github.com/assetcorp/sirannon-db/commit/6e4a9f0))

### 🩹 Fixes

- **spec:** enhance DDL validation to reject statements targeting reserved prefixes ([477964b](https://github.com/assetcorp/sirannon-db/commit/477964b))
- **ts:** update default server host and port values in ServerOptions interface ([33a1d8e](https://github.com/assetcorp/sirannon-db/commit/33a1d8e))

### ❤️ Thank You

- assetcorp

## 0.3.0 (2026-08-23)

### 🚀 Features

- add sirannon_stream_alive function and improve stream management with consumer tracking ([5c541fb](https://github.com/assetcorp/sirannon-db/commit/5c541fb))
- **backup:** introduce BackupChain and related interfaces ([a3e70ba](https://github.com/assetcorp/sirannon-db/commit/a3e70ba))
- **benchmarks:** introduce BENCH_SCHEMA_TIMEOUT_MS for schema reset limits ([25365d1](https://github.com/assetcorp/sirannon-db/commit/25365d1))
- **ci:** add Zig setup and build step for streaming extension ([fab2604](https://github.com/assetcorp/sirannon-db/commit/fab2604))
- **ci:** improve Zig setup, build steps, and new backup job ([2e88f30](https://github.com/assetcorp/sirannon-db/commit/2e88f30))
- **docs:** update backup documentation ([966b57e](https://github.com/assetcorp/sirannon-db/commit/966b57e))
- **native:** add cross-platform SQLite streaming extension support for macOS, Linux, and Windows ([5b3528d](https://github.com/assetcorp/sirannon-db/commit/5b3528d))
- **native:** add platform-specific README ([c6a17e1](https://github.com/assetcorp/sirannon-db/commit/c6a17e1))
- **spec:** define extension loading process and requirements in SQLiteDriver and Core specifications ([fcf963d](https://github.com/assetcorp/sirannon-db/commit/fcf963d))
- **spec:** improve backup functionality with stepped copy capabilities and detailed error handling ([1655f66](https://github.com/assetcorp/sirannon-db/commit/1655f66))
- **spec:** improve backup and change capture specs ([f6f0bb0](https://github.com/assetcorp/sirannon-db/commit/f6f0bb0))
- **spec:** enhance backup cycle options with replication group support and preferred node resolution ([05613b0](https://github.com/assetcorp/sirannon-db/commit/05613b0))
- **spec:** add server backup capabilities ([a0cd995](https://github.com/assetcorp/sirannon-db/commit/a0cd995))
- **spec:** add timeout handling and error clarifications ([58c1b21](https://github.com/assetcorp/sirannon-db/commit/58c1b21))
- **tests:** improve streaming backup tests with Node.js version checks and URI parsing support ([4c1d074](https://github.com/assetcorp/sirannon-db/commit/4c1d074))
- **ts:** improve SyncController with webSocketProtocols and onStatusChange options ([5079d56](https://github.com/assetcorp/sirannon-db/commit/5079d56))
- **ts:** add cluster status reporting functions and update documentation ([378b661](https://github.com/assetcorp/sirannon-db/commit/378b661))
- **ts:** rebuild examples ([fb9f5e6](https://github.com/assetcorp/sirannon-db/commit/fb9f5e6))
- **ts:** update Dockerfile to include Python and build tools for examples ([04be4d1](https://github.com/assetcorp/sirannon-db/commit/04be4d1))
- **ts:** add Sirannon distributed-entitlements example with manifest and assets ([1614e93](https://github.com/assetcorp/sirannon-db/commit/1614e93))
- **ts:** implement backup capabilities and destination handling ([a8c15e8](https://github.com/assetcorp/sirannon-db/commit/a8c15e8))
- **ts:** improve memory destination handling ([aca2372](https://github.com/assetcorp/sirannon-db/commit/aca2372))
- **ts:** improve backup chain validation ([11c67c9](https://github.com/assetcorp/sirannon-db/commit/11c67c9))
- **ts:** add streaming backup support and improve database copy capabilities ([d27d1c3](https://github.com/assetcorp/sirannon-db/commit/d27d1c3))
- **ts:** add destination timeout feature for backup operations and enhance streaming support ([9fc299c](https://github.com/assetcorp/sirannon-db/commit/9fc299c))
- **ts:** implement backup restore with progress reporting and options for batch size ([3df8b56](https://github.com/assetcorp/sirannon-db/commit/3df8b56))
- **ts:** implement backup cycle enhancements with replication group support, preferred node selection, and log management ([34c7c46](https://github.com/assetcorp/sirannon-db/commit/34c7c46))
- **ts:** add writePieceIfAbsent function to BackupDestination for conditional piece storage and enhance backup cycle logic with improved chain handling ([e26bf40](https://github.com/assetcorp/sirannon-db/commit/e26bf40))
- **ts:** enhance backup cycle reporting with uncaptured log bytes ([fc30ee2](https://github.com/assetcorp/sirannon-db/commit/fc30ee2))
- **ts:** add server backup capabilities ([0ec6b79](https://github.com/assetcorp/sirannon-db/commit/0ec6b79))
- **ts:** improve backup reporting with file metrics and add new interfaces for backup file reports ([1bfba36](https://github.com/assetcorp/sirannon-db/commit/1bfba36))
- **ts:** add improved reporting mechanisms ([79bef0f](https://github.com/assetcorp/sirannon-db/commit/79bef0f))

### 🩹 Fixes

- avoid console errors ([0471e61](https://github.com/assetcorp/sirannon-db/commit/0471e61))
- improve sirannon stream management with stopped taker tracking and function renaming ([8c6856e](https://github.com/assetcorp/sirannon-db/commit/8c6856e))
- enhance backup restore process by ensuring write-ahead log is folded into database before removal ([88c5973](https://github.com/assetcorp/sirannon-db/commit/88c5973))
- **docs:** clarify VFS extension description in ADR 0007 ([1a215dd](https://github.com/assetcorp/sirannon-db/commit/1a215dd))
- **docs:** correct number of C files in backup ADR 0007 ([d72ccad](https://github.com/assetcorp/sirannon-db/commit/d72ccad))
- **spec:** clarify backup error handling ([87d27c4](https://github.com/assetcorp/sirannon-db/commit/87d27c4))
- **ts:** address tab locking issue ([110c6f0](https://github.com/assetcorp/sirannon-db/commit/110c6f0))
- **ts:** load SQLite extensions through the loading call of each runtime ([3066d8f](https://github.com/assetcorp/sirannon-db/commit/3066d8f))
- **ts:** reject relative paths in extension loading and enhance connection handling ([172504b](https://github.com/assetcorp/sirannon-db/commit/172504b))
- **ts:** address issues with database lifecycle management and backup processes ([87f5bb6](https://github.com/assetcorp/sirannon-db/commit/87f5bb6))
- **ts:** clear optionalDependencies in package.json for better package management ([5b66069](https://github.com/assetcorp/sirannon-db/commit/5b66069))
- **ts:** address backup destination timeout issues ([e5bb04a](https://github.com/assetcorp/sirannon-db/commit/e5bb04a))
- **ts:** ensure proper handling of database logs during backup restore process to prevent data loss ([25e4218](https://github.com/assetcorp/sirannon-db/commit/25e4218))
- **ts:** refine preferred node selection logic and enhance log measurement error handling ([2313587](https://github.com/assetcorp/sirannon-db/commit/2313587))
- **ts:** clarify onSkip reporting details and enhance log tracking during skipped turns ([2374645](https://github.com/assetcorp/sirannon-db/commit/2374645))
- **ts:** address timeout handling and error codes ([87505ae](https://github.com/assetcorp/sirannon-db/commit/87505ae))

### ❤️ Thank You

- assetcorp

## 0.2.2 (2026-08-04)

### 🩹 Fixes

- **ts:** address subscription filters and WebSocket options bug ([63a6995](https://github.com/assetcorp/sirannon-db/commit/63a6995))

### ❤️ Thank You

- assetcorp

## 0.2.1 (2026-08-04)

### 🚀 Features

- restrict id-token write permissions to specific workflows ([a643982](https://github.com/assetcorp/sirannon-db/commit/a643982))
- **ts:** add expo and bun SQLite drivers with API documentation ([9127b19](https://github.com/assetcorp/sirannon-db/commit/9127b19))

### ❤️ Thank You

- assetcorp

## 0.2.0 (2026-08-02)

### 🚀 Features

- **spec:** add queryWithPosition method and transaction boundary details to core specifications ([b35e698](https://github.com/assetcorp/sirannon-db/commit/b35e698))
- **spec:** add rowId to ChangeEvent for improved change identification ([ad6269e](https://github.com/assetcorp/sirannon-db/commit/ad6269e))
- **spec:** enhance core specification with live query support and update error handling details ([ab54a5a](https://github.com/assetcorp/sirannon-db/commit/ab54a5a))
- **spec:** enhance WebSocket upgrade handling with subprotocol negotiation and error codes ([5cac654](https://github.com/assetcorp/sirannon-db/commit/5cac654))
- **ts:** implement registry-wide migration support ([97acb23](https://github.com/assetcorp/sirannon-db/commit/97acb23))
- **ts:** improve migration handling with support for function-based sources and bundled SQL files ([7871945](https://github.com/assetcorp/sirannon-db/commit/7871945))
- **ts:** add stream verification support in replication protocol with batch digest handling ([3116870](https://github.com/assetcorp/sirannon-db/commit/3116870))
- **ts:** implement coordinator authority and lifecycle management for replication engine ([706e46a](https://github.com/assetcorp/sirannon-db/commit/706e46a))
- **ts:** improve SyncJoiner to validate column names and structure in sync batches ([4f4643f](https://github.com/assetcorp/sirannon-db/commit/4f4643f))
- **ts:** add file-based rollback and lazy down migration support ([e314d7d](https://github.com/assetcorp/sirannon-db/commit/e314d7d))
- **ts:** implement migration checksum verification and improve system catalog with checksum handling ([798f694](https://github.com/assetcorp/sirannon-db/commit/798f694))
- **ts:** add baseline support and comprehensive testing ([958ddb2](https://github.com/assetcorp/sirannon-db/commit/958ddb2))
- **ts:** make system catalog improvements ([18ff275](https://github.com/assetcorp/sirannon-db/commit/18ff275))
- **ts:** improve migration error handling and add concurrency support ([23664c9](https://github.com/assetcorp/sirannon-db/commit/23664c9))
- **ts:** implement hybrid logical clock (HLC) for causal event ordering and enhance replication conflict resolution ([7812668](https://github.com/assetcorp/sirannon-db/commit/7812668))
- **ts:** introduce device cursor management and enhance sync capabilities with new database runtime and change application features ([eca4fb2](https://github.com/assetcorp/sirannon-db/commit/eca4fb2))
- **ts:** implement new sync controller, topology-aware transport, and cluster routing management ([199c300](https://github.com/assetcorp/sirannon-db/commit/199c300))
- **ts:** add snapshot loading with progress tracking and schema management ([ab76a0e](https://github.com/assetcorp/sirannon-db/commit/ab76a0e))
- **ts:** refactor HTTP request handling and improve snapshot loading ([f638666](https://github.com/assetcorp/sirannon-db/commit/f638666))
- **ts:** implement migration synchronization ([497dc15](https://github.com/assetcorp/sirannon-db/commit/497dc15))
- **ts:** improve sync capabilities with server capability verification and HTTP request handling ([668724c](https://github.com/assetcorp/sirannon-db/commit/668724c))
- **ts:** add support for multiple table subscriptions ([afd761e](https://github.com/assetcorp/sirannon-db/commit/afd761e))
- **ts:** add delete precedence and resync handling ([bb29d23](https://github.com/assetcorp/sirannon-db/commit/bb29d23))
- **ts:** add type checking for consumers and integrate into CI workflow ([cf0ae0e](https://github.com/assetcorp/sirannon-db/commit/cf0ae0e))
- **ts:** introduce onSnapshotComplete callback and enhance snapshot handling in SyncController ([718b365](https://github.com/assetcorp/sirannon-db/commit/718b365))
- **ts:** implement TopologyAwareClient and improve client structure for improved routing ([5772579](https://github.com/assetcorp/sirannon-db/commit/5772579))
- **ts:** implement live query in Database class ([1b6785d](https://github.com/assetcorp/sirannon-db/commit/1b6785d))
- **ts:** eimplement live query support and connection management ([3098cd9](https://github.com/assetcorp/sirannon-db/commit/3098cd9))
- **ts:** add support for live queries and improve server capabilities in the client ([f9b8b1b](https://github.com/assetcorp/sirannon-db/commit/f9b8b1b))
- **ts:** implement read concern support and improved error handling ([2e65f4f](https://github.com/assetcorp/sirannon-db/commit/2e65f4f))
- **ts:** add read concern validation and options handling ([5f18419](https://github.com/assetcorp/sirannon-db/commit/5f18419))
- **ts:** add read concern support and add related tests ([4670b28](https://github.com/assetcorp/sirannon-db/commit/4670b28))
- **ts:** implement staged stream support in sync controller and related components ([7dfde8a](https://github.com/assetcorp/sirannon-db/commit/7dfde8a))
- **ts:** revamp examples ([e47131f](https://github.com/assetcorp/sirannon-db/commit/e47131f))
- **ts:** implement in-sync set reconciliation and enhance sync recovery mechanisms ([3c584ef](https://github.com/assetcorp/sirannon-db/commit/3c584ef))
- **ts:** improve gRPC transport with reconnection logic and timeout adjustments ([2f8f991](https://github.com/assetcorp/sirannon-db/commit/2f8f991))
- **ts:** enhance cluster node status reporting and coordinator connection handling ([5806f8a](https://github.com/assetcorp/sirannon-db/commit/5806f8a))
- **ts:** define NodeHealth structure and integrate it into cluster health reporting ([f10f1ed](https://github.com/assetcorp/sirannon-db/commit/f10f1ed))
- **ts:** implement node health reporting in replication engine and update related status handling ([4bec707](https://github.com/assetcorp/sirannon-db/commit/4bec707))
- **ts:** extend cluster health reporting with healthReason and update related components ([10bbe99](https://github.com/assetcorp/sirannon-db/commit/10bbe99))
- **ts:** add tests for applied position reporting in replication engine ([1f0f180](https://github.com/assetcorp/sirannon-db/commit/1f0f180))
- **ts:** add ReplicationAck handling for node connection states in replication process ([604c941](https://github.com/assetcorp/sirannon-db/commit/604c941))
- **ts:** improve WebSocket authentication with header support and subprotocol negotiation ([534da0d](https://github.com/assetcorp/sirannon-db/commit/534da0d))
- **ts:** refine WebSocket transport handling with improved header and subprotocol validation ([17576b0](https://github.com/assetcorp/sirannon-db/commit/17576b0))
- **ts:** improve sync controller and pull stream with header support for WebSocket upgrades ([0ee012d](https://github.com/assetcorp/sirannon-db/commit/0ee012d))

### 🩹 Fixes

- **ts:** improve error handling in sync controller and pull stream for better recovery ([5161c53](https://github.com/assetcorp/sirannon-db/commit/5161c53))
- **ts:** update LiveDatabase interface to use 'unknown' ([c9c53fd](https://github.com/assetcorp/sirannon-db/commit/c9c53fd))

### ❤️ Thank You

- assetcorp

## 0.1.8 (2026-07-20)

### 🚀 Features

- **benchmarks:** add engine cgroup support and improve CPU usage tracking in benchmarks ([d6bbcee](https://github.com/assetcorp/sirannon-db/commit/d6bbcee))
- **benchmarks:** add prepare retry and request timeout configurations ([fc03813](https://github.com/assetcorp/sirannon-db/commit/fc03813))
- **benchmarks:** introduce WorkloadStallError for improved deadline handling in workload execution ([d7db185](https://github.com/assetcorp/sirannon-db/commit/d7db185))

### 🩹 Fixes

- **ts:** ensure proper cancellation handling for worker requests and improve timeout management ([4c383a6](https://github.com/assetcorp/sirannon-db/commit/4c383a6))

### ❤️ Thank You

- assetcorp

## 0.1.7 (2026-07-20)

### 🚀 Features

- introduce cloud benchmarking toolkit with support for multiple providers and automated result handling ([a98b3fc](https://github.com/assetcorp/sirannon-db/commit/a98b3fc))
- add benchmark harness for Sirannon vs PostgreSQL comparison with Docker support and detailed reporting ([cf2cd86](https://github.com/assetcorp/sirannon-db/commit/cf2cd86))
- add smoke preset for quick benchmarking and update README with usage instructions ([5f0e865](https://github.com/assetcorp/sirannon-db/commit/5f0e865))
- enhance cloud benchmarking with new profile options and update documentation ([87495aa](https://github.com/assetcorp/sirannon-db/commit/87495aa))
- add timezone support for backup scheduling, including daylight saving time handling and validation for unknown timezones ([8eb7677](https://github.com/assetcorp/sirannon-db/commit/8eb7677))
- implement bulk load feature with configurable durability and synchronous levels, improving performance for batch operations ([3d8e494](https://github.com/assetcorp/sirannon-db/commit/3d8e494))
- improve bulk load functionality with checkpointing ([fa8f4ba](https://github.com/assetcorp/sirannon-db/commit/fa8f4ba))
- add batch and load methods to transport layers, enhancing bulk operation capabilities with configurable durability and request timeout ([c1faf3a](https://github.com/assetcorp/sirannon-db/commit/c1faf3a))
- introduce timeout configurations and deadline handling in benchmark scripts and drivers to enhance stability and performance ([f2dffc9](https://github.com/assetcorp/sirannon-db/commit/f2dffc9))
- improvr subscription with optional reset handling and backpressure management ([200976f](https://github.com/assetcorp/sirannon-db/commit/200976f))
- enhance WebSocket transport with epoch handling and introduce ForbiddenSqlError for reserved table access ([87a1a62](https://github.com/assetcorp/sirannon-db/commit/87a1a62))
- refine internal table access control by distinguishing between read and write operations for reserved identifiers ([8522ffc](https://github.com/assetcorp/sirannon-db/commit/8522ffc))
- implement encoding and decoding for tagged values in WebSocket transport, enhancing support for BigInt and binary data in change events ([e916cfb](https://github.com/assetcorp/sirannon-db/commit/e916cfb))
- implement value encoding for BigInt and BLOB types across transports ([765517b](https://github.com/assetcorp/sirannon-db/commit/765517b))
- improve FieldMergeResolver and ConvergenceOracle to handle BigInt and BLOB types without throwing errors, and improve data comparison using canonicalisation for checksum ([2d669dc](https://github.com/assetcorp/sirannon-db/commit/2d669dc))
- add queryForWire method for efficient single-pass reading of encoded rows, enhancing performance for BigInt and BLOB types across database operations ([827dab9](https://github.com/assetcorp/sirannon-db/commit/827dab9))
- improve bulk load functionality with optional checkpoint control ([115cdba](https://github.com/assetcorp/sirannon-db/commit/115cdba))
- implement loadAll method for efficient bulk loading with batching and durability control ([38fd3df](https://github.com/assetcorp/sirannon-db/commit/38fd3df))
- reimplement the benchmarks agianst running in docker ([824d1d2](https://github.com/assetcorp/sirannon-db/commit/824d1d2))
- enhance error handling and connection retries in measureCdcLatency function ([a3350b1](https://github.com/assetcorp/sirannon-db/commit/a3350b1))
- implement soak phase in benchmarks to evaluate sustained performance over extended periods ([4791de7](https://github.com/assetcorp/sirannon-db/commit/4791de7))
- add VM_MAX_HOURS variable for self-delete backstop in cloud benchmarks ([7872fe7](https://github.com/assetcorp/sirannon-db/commit/7872fe7))
- **benchmark:** rewrite benchmark harness in node since sirannon runs note and node-pg is also available for postgress ([97f488c](https://github.com/assetcorp/sirannon-db/commit/97f488c))
- **ts:** introduce writer worker for offloading disk writes ([56944a7](https://github.com/assetcorp/sirannon-db/commit/56944a7))
- **ts:** add writerWorker option to Sirannon for configurable write handling ([4b54609](https://github.com/assetcorp/sirannon-db/commit/4b54609))
- **ts:** implement GroupCommitter for batching concurrent writes in a single transaction ([e7d5a54](https://github.com/assetcorp/sirannon-db/commit/e7d5a54))
- **ts:** add DatabaseCdcController for change data capture and enhance transaction handling ([717ac6c](https://github.com/assetcorp/sirannon-db/commit/717ac6c))
- **ts:** introduce DatabaseObserver for improved query observability and metrics tracking ([2b2fe3b](https://github.com/assetcorp/sirannon-db/commit/2b2fe3b))
- **ts:** implement pass classification and verdict determination for load testing ([4a20c89](https://github.com/assetcorp/sirannon-db/commit/4a20c89))
- **ts:** enhance WebSocketTransport to support transactions and improve transaction handling in tests ([dd9804e](https://github.com/assetcorp/sirannon-db/commit/dd9804e))
- **ts:** add support for writer worker offloading in SQLite drivers and enhance CI with browser bundle validation ([6445470](https://github.com/assetcorp/sirannon-db/commit/6445470))
- **ts:** introduce bundle checking and backup engine support in SQLite drivers ([3b9f722](https://github.com/assetcorp/sirannon-db/commit/3b9f722))

### 🩹 Fixes

- properly parse env vars ([8891bcf](https://github.com/assetcorp/sirannon-db/commit/8891bcf))
- update README and common script to clarify VM teardown behavior on exit ([bc908f1](https://github.com/assetcorp/sirannon-db/commit/bc908f1))
- replace Math.max with custom maxOf function to handle large sample arrays without stack overflow in latency measurements ([96f0695](https://github.com/assetcorp/sirannon-db/commit/96f0695))
- address issues with batch import durability and clean up code ([6a40c6e](https://github.com/assetcorp/sirannon-db/commit/6a40c6e))
- address issues with memory leaks ([1c86df9](https://github.com/assetcorp/sirannon-db/commit/1c86df9))
- **ts:** reject maxBodyBytes/backpressure above uWS 32-bit limit ([66e2413](https://github.com/assetcorp/sirannon-db/commit/66e2413))
- **ts:** address worker crash issue ([d89eb4e](https://github.com/assetcorp/sirannon-db/commit/d89eb4e))

### ❤️ Thank You

- assetcorp

## 0.1.6 (2026-07-05)

### 🚀 Features

- **ts:** add totalTables field to SyncBatch and related structures for improved sync progress tracking ([4be33e4](https://github.com/assetcorp/sirannon-db/commit/4be33e4))

### ❤️ Thank You

- assetcorp

## 0.1.5 (2026-06-20)

### 🚀 Features

- implement coordinator-backed automatic failover and enhance replication specifications ([3c24e28](https://github.com/assetcorp/sirannon-db/commit/3c24e28))
- **docs:** update README and TypeScript documentation to reflect new features in distributed replication, including conflict resolution, coordinator-backed failover, and enhanced security measures ([e5f523c](https://github.com/assetcorp/sirannon-db/commit/e5f523c))
- **spec:** introduce specifications for Sirannon's driver, core, replication, transport, server, client, and error handling modules ([69bef40](https://github.com/assetcorp/sirannon-db/commit/69bef40))
- **tests:** add end-to-end chaos replication tests with mTLS and improve node storage handling ([63e1b9e](https://github.com/assetcorp/sirannon-db/commit/63e1b9e))
- **ts:** add pool size sweep benchmark and improve existing benchmarks ([8ba32b1](https://github.com/assetcorp/sirannon-db/commit/8ba32b1))
- **ts:** improve benchmarks documentation with new chart types and reference results; remove outdated CSV files ([5f016a0](https://github.com/assetcorp/sirannon-db/commit/5f016a0))
- **ts:** propagate read and write concerns through query hooks ([3c0176b](https://github.com/assetcorp/sirannon-db/commit/3c0176b))
- **ts:** extend change tracker for replication workloads ([04960f4](https://github.com/assetcorp/sirannon-db/commit/04960f4))
- **ts:** add replication engine with Raft, log, and conflict resolution ([80efba5](https://github.com/assetcorp/sirannon-db/commit/80efba5))
- **ts:** add memory and websocket replication transports ([dd19768](https://github.com/assetcorp/sirannon-db/commit/dd19768))
- **ts:** add topology-aware Sirannon client ([2856a01](https://github.com/assetcorp/sirannon-db/commit/2856a01))
- **ts:** expose replication status on readiness endpoint ([38fded6](https://github.com/assetcorp/sirannon-db/commit/38fded6))
- **ts:** implement forward authorization in replication engine and enhance WebSocket transport with authentication ([9984661](https://github.com/assetcorp/sirannon-db/commit/9984661))
- **ts:** add recordColumnVersions method to track column changes in replication log ([c73d50a](https://github.com/assetcorp/sirannon-db/commit/c73d50a))
- **ts:** improve replication and transport layers with new features and error handling improvements ([dad6693](https://github.com/assetcorp/sirannon-db/commit/dad6693))
- **ts:** add safety checks for SQL statements in ReplicationEngine and enhance DDL validation in log module ([3a66bfa](https://github.com/assetcorp/sirannon-db/commit/3a66bfa))
- **ts:** implement convergence and fault policy mechanisms in simulated transport layer ([58f56c2](https://github.com/assetcorp/sirannon-db/commit/58f56c2))
- **ts:** enhance replication engine with acknowledgment timeout and in-flight batch tracking ([465a44e](https://github.com/assetcorp/sirannon-db/commit/465a44e))
- **ts:** implement initial sync functionality in ReplicationEngine with enhanced sync state management and error handling ([e45265e](https://github.com/assetcorp/sirannon-db/commit/e45265e))
- **ts:** enhance replication and transport layers with improved error handling, transport configuration, and type safety ([1585b5c](https://github.com/assetcorp/sirannon-db/commit/1585b5c))
- **ts:** improve ChangeTracker and ReplicationEngine ([7c82874](https://github.com/assetcorp/sirannon-db/commit/7c82874))
- **ts:** use gRPC transport  in place of websockets ([701fbf4](https://github.com/assetcorp/sirannon-db/commit/701fbf4))
- **ts:** add TLS identity validation and peer resolution in gRPC transport ([a17a1fa](https://github.com/assetcorp/sirannon-db/commit/a17a1fa))
- **ts:** enhance ChangeTracker and ReplicationEngine with DDL handling and trigger management ([2ab0236](https://github.com/assetcorp/sirannon-db/commit/2ab0236))
- **ts:** add soak testing configuration and related tests ([1ea4240](https://github.com/assetcorp/sirannon-db/commit/1ea4240))
- **ts:** add etcd3 coordinator support and enhance replication client with read concern handling ([965270c](https://github.com/assetcorp/sirannon-db/commit/965270c))
- **ts:** enhance replication coordinator with compatibility checks and automatic failover requirements ([6c42888](https://github.com/assetcorp/sirannon-db/commit/6c42888))
- **ts:** add failover testing framework and configurations for enhanced replication resilience ([a96cd27](https://github.com/assetcorp/sirannon-db/commit/a96cd27))
- **ts:** enhance failover node process with durability point checks and admission logic for in-sync set ([fa00e93](https://github.com/assetcorp/sirannon-db/commit/fa00e93))
- **ts:** implement execution target resolution for server and enhance HTTP/WS handlers for query execution ([eb62ce9](https://github.com/assetcorp/sirannon-db/commit/eb62ce9))
- **ts:** add advanceToLatest method to ChangeTracker and update WSHandler to utilize it for improved change tracking ([3d874d5](https://github.com/assetcorp/sirannon-db/commit/3d874d5))
- **ts:** enhance activity and product management with normalization functions and improved event handling ([e96d314](https://github.com/assetcorp/sirannon-db/commit/e96d314))
- **ts:** update web-client example with new fulfillment operations, improved server setup, and enhanced package dependencies ([f7a858a](https://github.com/assetcorp/sirannon-db/commit/f7a858a))
- **ts:** enhance security model in web-client example with WebSocket authentication and protocol validation ([9d7cfdd](https://github.com/assetcorp/sirannon-db/commit/9d7cfdd))
- **ts:** implement CDC event handling improvements and enhance BLOB decoding in change tracker ([7622f04](https://github.com/assetcorp/sirannon-db/commit/7622f04))
- **ts:** add distributed entitlements example with Docker setup, gRPC replication, and enhanced UI components ([0af9981](https://github.com/assetcorp/sirannon-db/commit/0af9981))
- **ts:** implement cluster routing fingerprinting and subscription migration for topology-aware transport ([843a606](https://github.com/assetcorp/sirannon-db/commit/843a606))
- **ts:** enhance distributed entitlements UI with new components and improved styling ([327cd38](https://github.com/assetcorp/sirannon-db/commit/327cd38))
- **ts:** improve ui ([fa8660b](https://github.com/assetcorp/sirannon-db/commit/fa8660b))
- **ts:** implement majority write availability checks and enhance UI components for distributed entitlements ([7229cc8](https://github.com/assetcorp/sirannon-db/commit/7229cc8))

### 🩹 Fixes

- address all codrabbit reported issues ([960e7f5](https://github.com/assetcorp/sirannon-db/commit/960e7f5))
- **ts:** update bulk-insert benchmark to cap at 10K rows and improve documentation on performance metrics ([d33d5a9](https://github.com/assetcorp/sirannon-db/commit/d33d5a9))
- **ts:** address security and reliability issues ([6a25549](https://github.com/assetcorp/sirannon-db/commit/6a25549))
- **ts:** include options parameter in query method for improved database querying ([22328f8](https://github.com/assetcorp/sirannon-db/commit/22328f8))
- **ts:** update lastSentSeq handling in ReplicationEngine to ensure accurate batch processing ([e30e808](https://github.com/assetcorp/sirannon-db/commit/e30e808))
- **ts:** update connected peer check to use isConnected property for accurate transport status ([e07029f](https://github.com/assetcorp/sirannon-db/commit/e07029f))
- **ts:** address issues with old raft replication ([1edf150](https://github.com/assetcorp/sirannon-db/commit/1edf150))
- **ts:** address all security and reliability issues reported by coderabbitai ([99e131f](https://github.com/assetcorp/sirannon-db/commit/99e131f))
- **ts:** address issues ([74a8350](https://github.com/assetcorp/sirannon-db/commit/74a8350))
- **ts:** update SQL logic for duplicate outcomes ([b94522b](https://github.com/assetcorp/sirannon-db/commit/b94522b))
- **ts:** address selection retry after coordinator primary change ([bb6ba6d](https://github.com/assetcorp/sirannon-db/commit/bb6ba6d))

### ❤️ Thank You

- assetcorp

## 0.1.4 (2026-03-20)

### 🚀 Features

- **ts:** add pluggable SQLite driver adapter system ([58dc122](https://github.com/assetcorp/sirannon-db/commit/58dc122))
- **ts:** improve wa-sqlite driver and tsup build config ([8577ace](https://github.com/assetcorp/sirannon-db/commit/8577ace))
- **ts:** update benchmarks for pluggable driver and async API ([4322c04](https://github.com/assetcorp/sirannon-db/commit/4322c04))
- **ts:** add example projects for each runtime ([e10109a](https://github.com/assetcorp/sirannon-db/commit/e10109a))
- **ts:** overhaul web client for product inventory management with real-time updates ([534ed8f](https://github.com/assetcorp/sirannon-db/commit/534ed8f))

### 🩹 Fixes

- **ts:** idle check improvement for LifecycleManager ([7a58903](https://github.com/assetcorp/sirannon-db/commit/7a58903))
- **ts:** validate extension path for control characters and improve path resolution in Database class ([832abeb](https://github.com/assetcorp/sirannon-db/commit/832abeb))
- **ts:** address SQLite transaction hanlding in expo ([adcf792](https://github.com/assetcorp/sirannon-db/commit/adcf792))
- **ts:** address flushAsync function in WSHandler tests for better message handling ([f08cb87](https://github.com/assetcorp/sirannon-db/commit/f08cb87))
- **ts:** address isseus with error handling in SirannonServer to manage unexpected errors during request processing ([5c86b3e](https://github.com/assetcorp/sirannon-db/commit/5c86b3e))
- **ts:** move beforeConnect hook invocation to ensure it executes before database creation in Sirannon ([b05cc60](https://github.com/assetcorp/sirannon-db/commit/b05cc60))
- **ts:** fix backup path validation to prevent directory traversal and control characters in migration paths ([94d4429](https://github.com/assetcorp/sirannon-db/commit/94d4429))
- **ts:** enforce read-only checks in Database methods and handle shutdown errors in Sirannon ([dc58216](https://github.com/assetcorp/sirannon-db/commit/dc58216))

### ❤️ Thank You

- assetcorp

## 0.1.3 (2026-03-16)

### 🚀 Features

- **ts:** implement core database modules with CDC, hooks, metrics, and connection pooling ([f36acb1](https://github.com/assetcorp/sirannon-db/commit/f36acb1))
- **ts:** improve connection pool and database error handling ([03f2d0a](https://github.com/assetcorp/sirannon-db/commit/03f2d0a))
- **ts:** implement health and HTTP server endpoints for sirannon-db ([136087a](https://github.com/assetcorp/sirannon-db/commit/136087a))
- **ts:** implement Sirannon client and database proxy with HTTP and WebSocket transport support ([2e93539](https://github.com/assetcorp/sirannon-db/commit/2e93539))
- **ts:** add backup and migration management features with corresponding tests ([8b05527](https://github.com/assetcorp/sirannon-db/commit/8b05527))
- **ts:** enhance Database and ConnectionPool with extension loading, CDC support, and integration tests ([be21f3f](https://github.com/assetcorp/sirannon-db/commit/be21f3f))
- **ts:** add benchmarking suite for Sirannon with Postgres integration, including various benchmark scenarios and results reporting ([8bf6d06](https://github.com/assetcorp/sirannon-db/commit/8bf6d06))
- **ts:** introduce Docker-based benchmarking suite for Sirannon, including end-to-end and engine-level benchmarks with detailed results reporting ([e09d60a](https://github.com/assetcorp/sirannon-db/commit/e09d60a))
- **ts:** expand benchmarking suite with concurrent read and mixed benchmarks, enhance configuration options, and improve statistical analysis features ([a9bf2e3](https://github.com/assetcorp/sirannon-db/commit/a9bf2e3))
- **ts:** update benchmarks to use batch processing, also improve statistical calculations, and Postgres connection handling ([999e540](https://github.com/assetcorp/sirannon-db/commit/999e540))
- **ts:** enhance benchmark engine with improved POST request handling and dynamic timeout estimation ([b5e0270](https://github.com/assetcorp/sirannon-db/commit/b5e0270))
- **ts:** update benchmarking suite to include concurrency scaling tests, replace outdated benchmarks, and enhance configuration for improved performance ([aa683ca](https://github.com/assetcorp/sirannon-db/commit/aa683ca))
- **ts:** improve migration system with file-based migrations and rollbacks ([f100fe9](https://github.com/assetcorp/sirannon-db/commit/f100fe9))
- **ts:** add statistical analysis features and CSV output for results ([943d89a](https://github.com/assetcorp/sirannon-db/commit/943d89a))
- **ts:** improve benchmarking configuration and add CSV escaping utility with comprehensive tests ([507c1ff](https://github.com/assetcorp/sirannon-db/commit/507c1ff))
- **ts:** improve test coverage for backup and subscription management ([1febd79](https://github.com/assetcorp/sirannon-db/commit/1febd79))
- **ts:** add new benchmark results and visualizations for micro-batch update, point select, and TPC-C lite workloads ([7a34fa3](https://github.com/assetcorp/sirannon-db/commit/7a34fa3))

### 🩹 Fixes

- **ts:** improve RNG output precision ([c8d5f2a](https://github.com/assetcorp/sirannon-db/commit/c8d5f2a))
- **ts:** refine CORS handling in server and improve test coverage for origin matching ([ec9b2b9](https://github.com/assetcorp/sirannon-db/commit/ec9b2b9))

### ❤️ Thank You

- assetcorp