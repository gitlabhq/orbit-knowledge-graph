## [1.17.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.16.0...v1.17.0) (2026-12-22)

### Features

* **code-graph-incremental:** add 97 net-new incremental fixture suites ([5e3a88a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5e3a88a83ec4b9315e01095735515989caaad3e8)) by Michael Usachenko
* **code-graph-incremental:** replace incremental engine with tree-vm-next ([c8b945b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c8b945bf148886b64a78b59c15faa3c27678bdbb)) by Michael Usachenko
* **indexer:** limit indexing to an allowlist of root namespaces ([856d168](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/856d1680177290cb9442491cba81d7007c49f75a)) by Victor Eberechi
* **indexer:** wire tree-vm-next incremental engine behind feature flag ([71694e4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/71694e478cd33c8cab2513a8c8ec6a34bb223301)) by Michael Usachenko
* **tree-vm-next:** add zero-unsafe incremental tree-rewriting VM and SST store ([16c742e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/16c742ee2eaa8549542aef5d4b85a08e58809e23)) by Michael Usachenko
* **tree-vm-utils:** add YAML frontend, IR compiler, and std natives ([3c83c9c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3c83c9ced4b2335f5247633cda6d1b6cf66eca91)) by Michael Usachenko

### Fixes

* **code-graph-incremental:** skip class members when a method reads a bare name ([64b91dc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/64b91dc8f44c8c9a6f57089b2777e5e4afad589d)) by ANBUCHELVAN GANESAN CSE
* **duckdb-client:** apply the UTC pin to OpenMode::Connection clones ([9f5d86b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9f5d86bb5a20806ce260a7c9148109066071e1f7)) by Dmitry Gruzd
* **indexer:** parse commit refs from Rails HTML 'added N commits' notes ([c2c7124](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c2c7124120bb6534f98540453af9b2e7b90ad1dc)) by Jean-Gabriel Doyon
* link a reference to the nearest copy of a repeated definition ([f01597e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f01597efe65ec88db6cca4929998710b634b904e)) by Bohdan Parkhomchuk
* **orbit-cli:** link Markdown to files of any language in local index ([474b959](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/474b959c527d7806207a34115665d5ef99f50d04)) by Dmitry Gruzd
* **orbit-cli:** scope remote code grep to blobs and gate rate limits ([0f7701f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0f7701f0ec31e74b7b092273ebc6bdbc27fa2ed6)) by Aaron Algutifan
* **orbit-cli:** search GitLab kinds for dotted terms in grep ([135543d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/135543dd1ff5c425e326db5fa60ecb9be43fcec7)) by Dmitry Gruzd
* resolve fallback names from the file's own scope before call targets ([7daa782](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7daa7828dcacb5feacb4f0fb3c475bfb9d211faa)) by Bohdan Parkhomchuk

### Performance

* **code-graph:** dedupe repeated call edges in the resolver graph ([970419c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/970419cd6d310400d725e35d3fb8d51928739965)) by Dmitry Gruzd
* **integration-tests-codegraph:** run each known-gap query once ([a55cff3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a55cff3a15daa17fcae7fceabf7cce443ffb94fb)) by ANBUCHELVAN GANESAN CSE
* read the CPU clock less often in per-file budgets and raise them to 500 ms ([885e3d4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/885e3d4b9d91223d7ec19f8aa7f17ee3f361dec6)) by Bohdan Parkhomchuk
* stream code edges to ClickHouse and drop duplicate edge rows ([e42fe6e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e42fe6eb46d0530e025086f6f8c7c7a89f8fe2a1)) by Bohdan Parkhomchuk

### Other

* **cli:** document the Git 2.38 minimum for the local graph ([5ad45cc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5ad45cc73dcc8b9131f16b6de38cd56cc148e4a9)) by Rasheed Babatunde
* **compiler:** rename internal column helpers to match their column names ([a823c0a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a823c0a0c0a7b2a174c1e510ed3a9aff5d39efdc)) by Salim Zidane
* deploy every main build that passes e2e to orbit-stg ([3796881](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3796881f3ef9bbdc8bbb94d4080babe5654bb0fe)) by Victor Eberechi
* enable the Software Factory approved plan trigger ([4a11c1d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4a11c1d356711de8e9013b87f02156fa5f88da20)) by Dmitry Gruzd
* **integration-tests-codegraph:** drop 13 known gaps that pass on main ([13d767b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/13d767b94caa9a06a32034ac62dc9f6e63212104)) by ANBUCHELVAN GANESAN CSE
* **integration-tests-codegraph:** fail a suite when a known gap passes ([038f3c3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/038f3c385abe34c3f3e17e905218bac696a6f69c)) by ANBUCHELVAN GANESAN CSE
* **integration-tests:** move markdown link refresh test to YAML ([99e4452](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/99e445265cf08d3fda5ea72e251b2a82a504c7bb)) by Michael Usachenko
* match the GitLab Orbit landing cards to the docs card style ([fd534bf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fd534bf2d1edc20e9ff0733078a1a48b3fcc8235)) by Mateo Penagos
* **orbit-server:** consolidate status RPC authorization and path filtering ([bee954d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bee954d8ad982b47e9a72139abf003276fbff339)) by Dmitry Gruzd
* rank test kinds in AGENTS.md testing placement ([7443bc8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7443bc8613df623e89437af18c1f01e7b83a3317)) by Dmitry Gruzd
* send Orbit outbound traffic through an HTTP proxy ([0c02b7f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0c02b7f4a2561d3f35b47312b4560dddd606fb3e)) by Bohdan Parkhomchuk
* **skills:** sync software-factory-mr from orbit/team/skills ([8167fcc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8167fcca58b69ababd1b432c13077460493d5a42)) by Dmitry Gruzd
* sync documentation lint configuration from gitlab ([fdec87c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fdec87ca3c559bb2705de2dab5468573a2be3f40)) by Marcel Amirault
* sync externally-managed skills ([1b39cf2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1b39cf27f7dfc68db2aa24be558ea981bd1ab085)) by Orbit Automation Bot

## [1.16.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.15.0...v1.16.0) (2026-12-17)

### Features

* **config:** add observability connection settings ([e884b3c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e884b3ca5d1d56b1e39c7da42638f359c5debaf9)) by Renée Hendricksen

### Fixes

* **code-graph-incremental:** stop typing a bare name from an attribute where self is required ([48d296e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/48d296e9b4a7aa4534a007131bd29a3b37dc9846)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Kotlin property read through its owner from a lambda result ([419c598](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/419c598df168a4fd18b0fa4178b6a923fad449de)) by ANBUCHELVAN GANESAN CSE
* **indexer:** scope async insert busy timeout defaults to code indexing ([a1bd424](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a1bd424bd3ee9ac46c2fde5824d1f6900c0910d0)) by Jean-Gabriel Doyon
* **security:** resolve internal visibility on Self-Managed and Dedicated in the server ([4e21bab](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4e21bab7a1ff73295092c81d9e6cba761c2f84f9)) by Dmitry Gruzd
* **security:** support internal visibility in status and item count RPCs ([8a859bd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8a859bd6df77f42777cb4b7b95ab2ffc1b8817e5)) by Dmitry Gruzd

## [1.15.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.14.0...v1.15.0) (2026-12-16)

### Features

* **billing:** show a message when the GitLab Orbit seat limit is reached ([35bbea3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/35bbea3e4279e9332d3a190e8af752c7f2bd039f)) by Gabriel Engel
* **ontology:** declare observability virtual columns on CI nodes ([74a05c1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/74a05c18378bee56e24f5c0abd78ca4ff434182d)) by Renée Hendricksen
* **ontology:** declare path visibility dictionary and enabled_namespaces mirror ([8d428f4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8d428f46a9d615180a4151946ef4d1540dd9f350)) by Dmitry Gruzd

### Fixes

* **code-graph-incremental:** bind Kotlin lambda parameters inside the lambda ([daa7968](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/daa79687719ff4232ec271af524081435569219d)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Kotlin val assigned from run, let or with ([54acfff](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/54acfff9f6ab5051f7ccf6f2cc692cb293bb9ef0)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Kotlin val delegated to lazy ([67ff0a8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/67ff0a8123c2ffbce6fa109ae418055d18551a1a)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Python attribute from a class-level annotation ([5f81881](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5f81881cc03179965e4e876d485dbc93083d5db6)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a TypeScript local assigned from an as or angle-bracket cast ([bd63d63](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bd63d6333a5c08e356d1f664f528373969e94796)) by ANBUCHELVAN GANESAN CSE
* **code-graph:** resolve .js imports to TypeScript sources and crate:: paths in their own crate ([bd0e22d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bd0e22db81e13aaf349f1e7e752f4d6b16bd34d0)) by Bohdan Parkhomchuk
* **schema:** drop the edge depth field that no response carries ([bd6c27b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bd6c27b7f9853eb6940a8d08c352a75c6b797e74)) by Michael Usachenko

### Other

* add testing placement guidance to AGENTS.md ([0c42bb0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0c42bb027d52ca348a3246ab6d52b629816156af)) by Dmitry Gruzd
* bump skill-sync to 2.0.0 and simplify .gitignore ([b2015be](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b2015be94773ff81018df2566ac706b598477423)) by Dmitry Gruzd
* **code-graph-incremental:** cover a nested Python class rebound in its outer class ([b77c3be](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b77c3bef5ea88726952b2e30723c608960bd9f2d)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** drop three Rust known gaps that pass on main ([b98d190](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b98d190297e4cc2110167a939fdd8c8299df89e0)) by ANBUCHELVAN GANESAN CSE
* **compiler:** drop the server config and metrics dependencies ([875602a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/875602ade94c6680b01354239bcc43008231ec16)) by Michael Usachenko
* **mr-template:** skip CI-run checks in Testing section ([432f895](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/432f895b3d44fdc0dc3ca3132a5c5260c249ff5b)) by Dmitry Gruzd
* **query-engine:** own query settings in the data model ([54db038](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/54db038fd0016b24dcc0ba35420d0c55ff0973f2)) by Michael Usachenko
* sync externally-managed skills ([3b5428f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3b5428fd5e9eaa800e3f269cc22780e0523821b4)) by Orbit Automation Bot

## [1.14.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.13.0...v1.14.0) (2026-12-11)

### Features

* **billing:** pass billing entity pair to billing events and quota checks ([e8edd72](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e8edd72023a98795969c1d2e777ca9bd4b50a63a)) by Aaron Algutifan
* **indexing-engine-next:** add OTel metrics, tracing spans, and richer logs ([96a7cc8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/96a7cc883abbb701b183e5ba6b5fd4940d7dbfd9)) by Jean-Gabriel Doyon
* **indexing-engine-next:** add panic isolation, NATS cluster pools, and max lane age cap ([071e73f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/071e73f5aaedc792f02f79957700d7e09ec768c9)) by Jean-Gabriel Doyon
* **indexing-engine-next:** persist dead-lettered tasks on a NATS stream ([e8f1305](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e8f130529a5ea5554b6a72064316b01a54eaf45a)) by Jean-Gabriel Doyon
* **query:** remove the JSON Query DSL ([b7aa41e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b7aa41ebea4c0f440094ecb8e5bf41e8abd8a66d)) by Aaron Algutifan

### Fixes

* **ci:** turn off git auto maintenance in the mr-base self-test ([ce6cb91](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ce6cb9185c5fbf751437842353aa08c727c9143f)) by Dmitry Gruzd
* **code-graph-incremental:** bind a Java try-with-resources variable like a local ([e493dc4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e493dc4863ba9ea0e996b1293ebd0ff8a31e28d4)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** bind the name in a Rust if let Some or Ok inside its block ([55ab127](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/55ab127c793ae6f87f7d29c07931f12cf478b9b5)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** bind the name of a Swift if let or guard let ([85ece32](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/85ece32bc6aea3866b05640c5b1e55457321ba2b)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** close gaps in the recent type-binding fixes ([40bdb7b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/40bdb7b401aaca3e8660432867ad3b621e95e803)) by Jean-Gabriel Doyon
* **code-graph-incremental:** define an interface's methods in seven languages ([3236b13](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3236b13ef86e7bb7b978331e69bad42be8b07185)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** keep a Python annotation's type on the annotated name ([e183197](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e183197d48effbc5194d00482c068245be963263)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** keep the value of a Kotlin val or var once ([b5c61b9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b5c61b96d6fd0e8495e6051409af296ed9e13982)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Go local from the first of several results ([378abb8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/378abb839ee8859ff3f0fdae201bfd0760820139)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Kotlin local assigned from an as or as? cast ([5f628fb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5f628fbf9a3ff493a8414ad4169ecc1adcfd5f4f)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Kotlin local assigned from apply or also ([2cbae69](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2cbae693eacd43072e56c40b1573a86e8cae2067)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Ruby instance variable assigned from || or && with a new object ([0472a71](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0472a71f4ab4b4e3295eac69f6b7b2c4578b3689)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Ruby local assigned from || or && ([ae2e2a9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ae2e2a98d4ad7157e3e062c33a487f1aa80ffe13)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a TypeScript class field from its initializer ([476836b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/476836b5cec409627bdec6bfda2211dbe671b7b2)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a TypeScript field or variable assigned with ??= or ||= ([9430bf1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9430bf1b2c102a69775b746af7626c28849777a2)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type an annotated Python self attribute from its annotation ([d3823ff](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d3823ff8c8938f3ae4ef029bc9a4a539b2e7055e)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type Rust Box, Rc, Arc and Option bindings by the inner type ([58b9375](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/58b937580ec1fabe1131e648419e2f2cf52b2dea)) by ANBUCHELVAN GANESAN CSE
* **code-graph:** fix four Dockerfile indexing gaps in the incremental engine ([cfc695a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cfc695a3e13f23b218d85c0c8448932344ed839e)) by Dmitry Gruzd
* **code-graph:** index C# const and field definitions and references ([0408401](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0408401cf8fc6ac17aae6099274e3573ce006514)) by Jean-Gabriel Doyon
* **code-graph:** type Go variables assigned from call results (v2) ([1175191](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/117519188708fc905309447ff9cc69560398c9cf)) by Aditya Parida
* **gitalisk-core:** refuse git directories found inside a checkout ([b7e074f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b7e074f89ed3a37696e99d0ca7694782bec23971)) by Igor
* **indexer:** checkpoint empty on final archive 404 delivery ([b87aefb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b87aefbc7c12bff1b1c4a6309385bf61844fb621)) by Jean-Gabriel Doyon
* **indexer:** retry NATS fetch errors with backoff and consumer reacquisition ([deff899](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/deff89912905b83f4939f3e706538a05b61ccd6a)) by Dmitry Gruzd
* **indexer:** skip uncreatable deferred symlinks during archive extraction ([e05a8df](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e05a8dfee1a95fbe6e556e9ad3b73c58dba4626d)) by Dmitry Gruzd
* restrict markdown language tagging to markdown files ([65aab82](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/65aab82ca0d36e4dcaf035fccfab9f412ee89d05)) by Aryan Rajput

### Other

* add cargo-auditable to the toolchain ([f9565a0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f9565a07dd62b67db2d3b77aab1100421ceaa18c)) by Bohdan Parkhomchuk
* add node to mise.toml for Duo flows ([321e59d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/321e59d1447587e8657cf0428240b07c885abcae)) by Dmitry Gruzd
* add Software Factory layer config for triage ([985b4b7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/985b4b74064be74deaecbd9985dc3fd9cf82718d)) by Dmitry Gruzd
* adopt skill-sync for authoring-skills ([fedeaa8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fedeaa83e56193b8ae145dbba18fba9b0823d8ed)) by Dmitry Gruzd
* **adr:** add ADR 026 for an Orbit canary stage ([31d3899](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/31d3899aee8b35ca598fc1cacafda1be8dc94b65)) by Victor Eberechi
* **cli:** assert async index returns while the child is still indexing ([ecf0288](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ecf0288e4c83b4c2d7d4c2d90ff8a74ae38669ca)) by Dmitry Gruzd
* **docs-write:** pin skills with docs/MEMORY.md and lints.json support ([36d86da](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/36d86da500f508cb95026f66bf0c05aab69471d6)) by Gabriel Engel
* **docs:** add gitlab docs vale rules to translated docs ([923c552](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/923c5528a3a8ee91205911df7288e83b8530303f)) by Jack Cole
* document what Orbit sends in Service Ping and its controls ([4f0c07a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4f0c07a98cb58e7f50a08b3ce0a621d02e5e2349)) by Nwanna Isong
* embed the crate list in the server binary with cargo-auditable ([76bb5d4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/76bb5d494c0b09a6d6f8bccc2a3bece44123753c)) by Bohdan Parkhomchuk
* **indexing-engine-next:** remove observer bus, duplicate NATS sim, and extra layers ([93f3038](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/93f30388a8dd21664e0c674646aa1bad215f577b)) by Jean-Gabriel Doyon
* replace remote graph with GitLab Orbit API in ADR 006 ([7538a51](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7538a51f8dbce12a8250bb5671a8e6e10c01ee89)) by Gabriel Engel
* replace retired Orbit Remote and Orbit Local terms ([ea9f521](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ea9f52139deb6b43b33e7de3c902102eecc7d64a)) by Gabriel Engel
* **self-managed:** name GitLab 19.6.3 as the Service Ping fix release ([e2e46c2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e2e46c2ace3a76c74482f7fe7a40bcbda46e4811)) by Ankit Panchal
* sign the local CLI with the common-ci-tasks code-signer component ([3e7d498](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3e7d498abd3e92b2bd73c93a953a46435506f26b)) by Stan Hu
* sync documentation principles from gitlab-org/gitlab ([42afadf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/42afadfd7847120f44be14d5e8b1c41ea4902fb7)) by Orbit automation bot

## [1.13.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.12.0...v1.13.0) (2026-12-08)

### Features

* **code-graph:** index container images in .gitlab-ci.yml ([f0411f6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f0411f6b4ae3f4588df5ddbe27731b12810900c2)) by Dmitry Gruzd
* **code-graph:** index container images in GitLab CI files ([51c549e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/51c549efc3abe2d5304df25698226bc408e94c44)) by Dmitry Gruzd
* **code-graph:** index Dockerfile EXPOSE, ENTRYPOINT and CMD ([5efd3e4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5efd3e46975583a4e38b42130cbf44ef5c1a5796)) by Dmitry Gruzd
* **code-graph:** index Dockerfile image tag and digest ([5cd6048](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5cd60486ebbe3948f3bf94e78bd091408d59b3d5)) by Dmitry Gruzd
* **indexing-engine-next:** build the engine on a backend and from the engine_next block ([6abc10f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6abc10f720b0483b967cf04fabc3cc33ad9c797c)) by Jean-Gabriel Doyon
* **indexing-engine-next:** move the runner spec to Quint and check simulated and real NATS runs ([374dc31](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/374dc316bd89b10c9873245a2ad281fec0225e5f)) by Jean-Gabriel Doyon
* **indexing-engine-next:** read and publish trigger events on NATS ([5a81919](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5a819194210213079c664240aa4fd18c106b5a11)) by Jean-Gabriel Doyon
* **indexing-engine-next:** run each reconciler on its period ([9303a45](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9303a45b180d8df79c07ea6e9dfb7b5edb24a762)) by Jean-Gabriel Doyon

### Fixes

* **code-graph-incremental:** type a JavaScript or TypeScript field assigned from a fallback ([85e016c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/85e016c31a001dfd16beb8d85f2c652e605a8233)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a PHP local assigned from ?? or ?: ([e177e0e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e177e0e13cc5501085409bd10ea096a390c2a7b5)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a PHP property assigned from ??, ?: or match ([1bdf079](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1bdf079bea3249200f24ca1afcc31b2ba2a962a8)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Python attribute assigned from or, and or a conditional ([3fbfecd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3fbfecd56cbb6379d4671776cc5d283ac09203b9)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Python parameter annotated Optional[T] or T | None ([d37600c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d37600c05633514fdc099222def290fa11fac586)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Rust local reassigned to a reference of a local ([7cdffa4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7cdffa41d2ad0cf022dde6ac3d99d35fc26b7f07)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Swift local assigned from a ternary or parentheses ([df5728e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/df5728e75b6e36c13ad0dae1e421c88cc6ecb78a)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a TypeScript local from its type annotation ([070b985](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/070b9853c1e184ad76c38a83d38a4f53bab83e62)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a TypeScript nullable or optional parameter and a non-null local ([7af5c5d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7af5c5d0081495f76d782470bc6309b794a8e860)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type an annotated Python local ([fd20fe2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fd20fe20296ecebd8853190b8296f99151aebfdd)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type an attribute assigned from a typed parameter ([8086cfb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8086cfb88153f1666b5c6cffbcb44006fdfff2d7)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type every local in a PHP chained assignment ([39e3498](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/39e3498f005df1e16d5ad5e3d7188d8f7a1c3be8)) by ANBUCHELVAN GANESAN CSE
* **code-graph:** strip Java generic type arguments and traverse interface extends ([2a244e8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2a244e83de370122466f9709a7e872885a766338)) by Dmitry Gruzd
* **compiler:** count GQL grammar failures as parse rejections ([7ad86b9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7ad86b9c50c6b861a694b79a383785f4f8aacb1e)) by Michael Usachenko
* **compiler:** drop DuckDB codegen no DuckDB pipeline emits ([f1c0e63](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f1c0e63bb0ea0ae1300828c1ee3aeb108ff71759)) by Michael Usachenko
* **deps:** bump serde_json to 1.0.157 for RUSTSEC-2026-0649 and RUSTSEC-2026-0650 ([d947654](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d947654676b00b30353ce163edd1740fbc8d2ceb)) by Dmitry Gruzd
* **indexer:** schedule namespace deletion from the last valid root path ([29217d5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/29217d5d1ce978a899c14a872d34e7d9b216a246)) by Jean-Gabriel Doyon
* **ontology:** keep one writer for REVIEWER and APPROVED edges ([068348b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/068348bf0073990475912430c8dcfdad1224579f)) by Bohdan Parkhomchuk

### Other

* add the documentation memory and point agents to it ([6001756](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6001756ccb0adc21ca2368c0839f26731dfef6ed)) by Gabriel Engel
* **compiler:** delete AST and formatter code that no query reaches ([2b89db9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2b89db921cb0e16eff5fac21b7b0545589e30450)) by Michael Usachenko
* **docs-write:** pin skills with the style rules from the first review ([af9919a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/af9919a1357f0b003bea9a69820c3cc92a110c2d)) by Gabriel Engel
* **docs-write:** pin the gate fix and run on created and ready MRs ([9c4ac57](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9c4ac57fd7d411eef7706e7771a1eaa6f8d285b7)) by Gabriel Engel
* **docs:** replace markdown-lint MD044 ([7e183fa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7e183fa8acaed6ab462340f4ec1cca8a7a1daf1e)) by Jack Cole
* **engineering:** say docs-write runs on created and ready MRs ([411ead0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/411ead01572f3d449925eed06c076f168520b117)) by Gabriel Engel
* **formatters:** delete edge depth handling that no query reaches ([942c3da](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/942c3da457fe070897d2099e1c1300f084f1982a)) by Michael Usachenko
* **gitlab-client:** centralise Orbit internal API endpoint paths ([76e2a7b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/76e2a7b07eeda55f2096f4b521524f4d4b5fcbe6)) by Aditya Parida
* **indexing-engine-next:** clean up core runtime, config validation, and shutdown ([705b4ee](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/705b4eef798de2bd0abe3ab21e0f2fc12264c31b)) by Jean-Gabriel Doyon
* **indexing-engine-next:** codify architecture rules, lint checks, and review skill ([020cfc0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/020cfc041dae8c965a4d80ad64626d3fdabf15e0)) by Jean-Gabriel Doyon
* **query-engine:** make Rust unit tests opt-in with a reason ([6f9ed8a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6f9ed8a9016d95bea85ece94893c7610d262b228)) by Michael Usachenko
* shorten the documentation memory's long sentences ([a260aec](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a260aecf49de1bf60fd7815ecaf5eda8a5f30666)) by Gabriel Engel
* **testkit:** check format version and internal column leaks on every scenario ([b8fff2c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b8fff2c9e8d3ed53f1da68587f5cc53974af178e)) by Michael Usachenko
* **testkit:** test every compiler pipeline through generic backend pipelines ([9b3ca3c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9b3ca3c9f2c7f3ad6de98bcfc903d423637bb4d7)) by Michael Usachenko
* **tests:** move query-engine unit tests to YAML fixtures and scenarios ([7ff1f20](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7ff1f20f74c145a707003c2fddf479d083c62535)) by Michael Usachenko

## [1.12.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.11.0...v1.12.0) (2026-12-03)

### Features

* **analytics:** replace analytics.enabled with a three-state consent ([1619c1e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1619c1e240e77f10699ea0e260758967147fd2d8)) by Jean-Gabriel Doyon
* **cli:** add Orbit playbooks format, checker, and CLI runner ([2fc449d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2fc449d0966ad9bfb19dfd91b4204cb83dd8d8a2)) by Aaron Algutifan
* **code-graph:** add file-level AgentInstructions and Skill definitions ([8ed2bf0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8ed2bf06f0e668f8f896be64e30d201212c81090)) by Dmitry Gruzd
* **indexer:** read the engine_next block of the pod config ([00baa51](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/00baa511ae5eb93417e6dc2a68d68513baffa52b)) by Jean-Gabriel Doyon

### Fixes

* **ci:** pick the MR diff base from the target branch SHA in shallow clones ([e3504bd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e3504bdc407955d2d8a630edf379449847a54398)) by Dmitry Gruzd
* **code-graph-incremental:** resolve a PHP call on a parenthesized new expression ([66ba36d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/66ba36dec9edf6aae68275adaefd7ba2c91fc2c2)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a PHP variable assigned with ??= ([358cf0a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/358cf0afdc62cdcc305c21c9593c9bf70ae6bbda)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Python local assigned from or / and ([a39aa15](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a39aa1503b8059871ec343b622a574e738d034ac)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Rust let from its type annotation ([ad294f8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ad294f8546cfe522431cbe13f66817b32ebeaccd)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Swift local assigned from ?? ([8db0cbe](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8db0cbec22fe6241f13fa5cdb4312f0dd5a763fa)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Swift local assigned from as! or as? ([c094bf8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c094bf8e5266f522d2ac73a777f735539f6f71db)) by ANBUCHELVAN GANESAN CSE
* **indexer:** back off SDLC loads when the graph store connection fails ([1fcf83f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1fcf83f7f9002521e880c7b916088a3cd51eef43)) by Jean-Gabriel Doyon
* **indexer:** measure freshness when a source table is missing ([3d953f0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3d953f09e5e74ceec41fe09d4a09cbed64ee7b7b)) by Michael Angelo Rivera
* **indexer:** treat ClickHouse query-slot rejection as backpressure ([a70c12b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a70c12b72a6bf9aa5dd6af1f390e752ad6c0f89e)) by Michael Angelo Rivera
* **orbit-cli:** keep notes after an unclosed HTML comment or fence ([a6a2525](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a6a2525822acb7fb5c1ffb0a5715e8286dc8983c)) by Aanjaney Kumar Verma
* **site:** publish the runbooks on gitlaborbit.dev again ([4e916c0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4e916c01a41a509b233d3074d1d5eea934642f47)) by Michael Angelo Rivera

### Performance

* **compiler:** don't seed an FK hop from a loose range filter on the far node ([f317d15](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f317d15869618b163933ace8ff6e9f13f8b4a9f2)) by Jean-Gabriel Doyon

### Other

* **ci:** push gkg images with zstd layer compression ([49eae21](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/49eae21c5a1b13e9133c0d249b8302160c61cb37)) by Dmitry Gruzd
* **cli:** list workspace sql, schema and reset in the command catalog ([af07850](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/af07850b4658871ca5a44cc173597c1a16bdc287)) by Rasheed Babatunde
* **orbit:** add Admin Mode and empty result troubleshooting ([9787e97](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9787e975281ab87438a0fa712ef4f52ad5924e02)) by Eric Glasser
* **orbit:** add common failures to Self-Managed troubleshooting ([41e82f9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/41e82f9a08e4922c2b1fc66e19af938ab6cac4a7)) by Eric Glasser
* require e2e to pass before semantic-release ([146d3f2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/146d3f20b51e2116ce66afcd45772aa9438f46ef)) by Michael Angelo Rivera
* **testkit:** match plan-shape fixtures up to execution-equivalent forms ([c411ae9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c411ae9fa69c734fe3a2a63fb709dfbca7c85a5b)) by Michael Usachenko

## [1.11.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.10.1...v1.11.0) (2026-12-02)

### Features

* **indexing-engine-next:** check that a flow keeps the engine rules in the testkit ([24e352e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/24e352ed5bdb8136451869643d824f414de29147)) by Jean-Gabriel Doyon
* **indexing-engine-next:** fire planners from stream and done events ([ab1564c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ab1564cf47b831fdb4b6866216c058d20a6bb001)) by Jean-Gabriel Doyon
* **indexing-engine-next:** fire planners on timers that the pod config sets ([53a429f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/53a429fcb245ce512c166e9f2c68839b3c3ad355)) by Jean-Gabriel Doyon
* **indexing-engine-next:** free the lane slot of a run with ctx.detach() ([71460f8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/71460f821cc7dd94507c3ba684d39ce1b0f0c104)) by Jean-Gabriel Doyon
* **indexing-engine-next:** record task ends in the logs until the ledger has a store ([61c435a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/61c435ae5a05afc3fe8673dc121ad2136fd819fc)) by Jean-Gabriel Doyon

### Fixes

* **indexer:** keep page block sizes while reading wide columns by key ([e44f77a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e44f77a4d75292c0f3319b46473fb9c81bbbb6db)) by Michael Angelo Rivera
* **indexer:** stop indexing deleted source rows as live ([9b18547](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9b1854741cb89dcd8f3e1506f8486450305100c9)) by Michael Angelo Rivera
* **indexing-engine-next:** expire progress entries after the max task age ([3bc49f0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3bc49f01e07302f2c6877eb43e6b05a464fa085a)) by Jean-Gabriel Doyon

### Other

* **docs-write:** pin flows to skills MR 49 and add only Zach at handoff ([1317010](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1317010c8d19a8e820851a5d480c97fdd28dfd93)) by Gabriel Engel
* **engineering:** update the docs-write page for the docs reviewer fix ([30e4f40](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/30e4f402b569e7947d803cda112beb20d19baad4)) by Gabriel Engel
* **indexing-engine-next:** check that any run of failures ends in bounded attempts ([be9df51](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/be9df51d2f537f6fa9633fc7933c144b74e72ef0)) by Jean-Gabriel Doyon

## [1.10.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.10.0...v1.10.1) (2026-12-01)

### Fixes

* **orbit-cli:** match the rg-style grep line in the release smoke test ([60131bc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/60131bc9373c523fa3359b0b99813c712c65d90b)) by Jean-Gabriel Doyon

### Other

* **indexing-engine-next:** run the runner and port fault tests on the testkit ([582bab8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/582bab84fdc1b023f8f33502eda3cb1e4131f3e4)) by Jean-Gabriel Doyon

## [1.10.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.9.1...v1.10.0) (2026-12-01)

### Features

* **analytics:** add Service Ping metric definitions for graph stats ([4fb9312](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4fb93120449fe95e0cd8591a9625c32ea9c08dc3)) by Ankit Panchal
* **billing:** skip the quota gate for Orbit quota exempt namespaces ([a5ee272](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a5ee272afd7a8c663a0a05b99d2129b19a6c33f8)) by Dmitry Gruzd
* **billing:** support JiHu endpoints and TKE OIDC ([96f14da](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/96f14da6319c2d744b99c3eabee7debccffddc27)) by qq he
* **code-graph:** add signature property to Definition for Java overloads ([a5e4f10](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a5e4f1070dfa933c6021f6c675f51a2cbed5774a)) by Dmitry Gruzd
* **duo:** run docs-write in full mode with docs-review, merge order, and drift checks ([6f8f4cb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6f8f4cb90107ab58ed3e28a91c0021b2aab98c67)) by Gabriel Engel
* **gitlab-client:** classify the GitLab channel and stop following redirects ([49b21b0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/49b21b09bfdfae5072faab79e882220beef820ce)) by Dmitry Gruzd
* **indexer:** add REQUESTED_CHANGES edge from system notes ([4746233](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/47462332c339a65161bd99caa22b1ad2eff98d53)) by Diane Russel
* **indexing-engine-next:** apply the error table in the NATS runner ([1c42d17](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1c42d1708a287c14743eb0928f43c0eeb2857b16)) by Jean-Gabriel Doyon
* **indexing-engine-next:** fence each exclusive run from the lease clock ([f9d502e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f9d502e4fb77898b4e3b651cea27b2e4720e6f56)) by Jean-Gabriel Doyon
* **indexing-engine-next:** report each runner step as a public engine event ([06d3038](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/06d30384fc7f0bdfa20d45dd3167a0c87a2e4a54)) by Jean-Gabriel Doyon
* **indexing-engine-next:** report how long each task waited ([d62d685](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d62d685868be0a94e3995f21dc5af2bdeb155655)) by Jean-Gabriel Doyon
* **indexing-engine-next:** run the engine on NATS ([f5fafdd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f5fafdd5a4cabf4ac8e4afee0d279eaf8b067682)) by Jean-Gabriel Doyon
* **indexing-engine:** run the lane loop on ports ([188e998](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/188e998eb231a6d27a4a212832e02cbb53078bfd)) by Jean-Gabriel Doyon
* **lint:** add the comment ban check in report mode ([152154e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/152154eb719e56f5247202168735c39c261d1da5)) by Michael Angelo Rivera
* **lint:** delete code comments and turn the comment ban on ([1752988](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/17529887ba5348e827841def2c848790f99695a6)) by Michael Angelo Rivera
* **ontology:** index the pipeline name on the Pipeline node ([43ca853](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/43ca853c84e0908ad82a66caf88584fbf4ee3327)) by Jean-Gabriel Doyon
* **orbit-cli:** name the callee types and callers in grep output ([80d04c2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/80d04c2f93cd77345bc765769d13e3cb9ae84af2)) by Jean-Gabriel Doyon
* **orbit-cli:** print grep matches as rg lines with their owner and test mark ([77b2f94](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/77b2f94cf5d45f33947e36ae7194d89f5419645b)) by Jean-Gabriel Doyon
* **server:** allow turning off the gRPC maximum connection age ([51998f7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/51998f7f36dfbcc78a9095d140506da433a1a4f1)) by Victor Eberechi

### Fixes

* **analytics:** log tracking failures once per minute instead of per event ([c43a370](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c43a370fb5424f0b7897ce758c1d33315dc93dd5)) by Ankit Panchal
* **analytics:** pin orbit_sdlc_indexing 3-0-1 so long edge names fit ([e1e2905](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e1e290532c4f048dfda9b0095bf2045d58227be6)) by Jean-Gabriel Doyon
* **code-graph-incremental:** define TypeScript interface methods ([5909cfd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5909cfdbb0a61d4465705ace4546d574aa2f96a1)) by Jean-Gabriel Doyon
* **code-graph-incremental:** resolve C/C++ quoted includes through source roots ([da699d5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/da699d58c80c45bd8cf05da8635e09fc44cf46d1)) by Dmitry Gruzd
* **code-graph-incremental:** resolve Rust associated calls through crate paths ([8697d0f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8697d0f73ec46a264e4b66635b7a7bfb29e94583)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** resolve Rust calls through struct fields and re-exports ([e9fd4b6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e9fd4b609d2228d7758f12613cca1b2d2a12a6d7)) by Jean-Gabriel Doyon
* **code-graph-incremental:** resolve use crate:: in a Rust binary crate next to lib.rs ([b5a34aa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b5a34aa40e27f9b288f714c147c2664c2d66c506)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Go local assigned from a type assertion ([31c7f7f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/31c7f7fc4f1ef2c36d60f9361b862b59e687d36b)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Go local assigned from new(T) or make(T) ([cee930e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cee930e42e07c58a0c1d81a5488f892112871f62)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Kotlin nullable type like its non-null type ([79bca2e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/79bca2ef89be015fbb1dc9336f9bf4c6b53be927)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type a Rust let bound to a reference of a local ([c9070b1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c9070b180fb37c1fdf7e89a7d1a37828d17f5acb)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type Ruby methods that return a local ([8c90385](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8c9038585a385aa7cff5e56e0e4b5758ea053474)) by ANBUCHELVAN GANESAN CSE
* **code-graph:** link Go calls into other packages on the server engine ([07f04e7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/07f04e78254a970860d5ba6b1e7d9c38f0b1b1e2)) by Dmitry Gruzd
* **config:** default the indexer to a durable NATS consumer ([1a8f7d9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1a8f7d9cfe47d6737725d922df6d73cee67c54e8)) by ANBUCHELVAN GANESAN CSE
* **deps:** bump cross-spawn to 7.1.2 for CVE-2026-137199 ([5db1664](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5db1664bb2126a001453fe19bd2134da0816bf15)) by Victor Eberechi
* **deps:** bump kube to 4.2.1 for RUSTSEC-2026-0600 ([b8776c3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b8776c3ca15bac630317d23a0312a38b6809b807)) by Dmitry Gruzd
* **indexer:** extract SHA256 commit refs from system notes ([e5cb12d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e5cb12ddc52df8d341ca88309b6285dd5e9d654b)) by John Cai
* **indexer:** read wide datalake columns only for the rows a page returns ([7f536af](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7f536af05ef44d6202670d0b27f99dc9c69b683d)) by Michael Angelo Rivera
* **ontology:** link Maven packages with dotted group IDs to their vulnerabilities ([6bc956d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6bc956d8a548d349199d54727635190d92812f4b)) by ANBUCHELVAN GANESAN CSE
* **ontology:** name each template after its YAML so a change re-indexes only that entity ([75355bf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/75355bf85e3a6740a7afb4f0ceff96f405d17491)) by Jean-Gabriel Doyon
* **orbit-cli:** index single-file language families on musl ([e75e3ab](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e75e3abd5ea01968c64cb0ace86252641a427c43)) by Dmitry Gruzd
* **server:** drain in-flight queries on shutdown ([7cf2f6c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7cf2f6cf207fef67f732b9b30c588bfbe870d52a)) by Victor Eberechi

### Other

* **adr:** add the REQUESTED_CHANGES edge to ADR 013 ([e59b15c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e59b15c6e39e6ab6546d494ed5ce6420e10a9e4d)) by Diane Russel
* **analytics:** build orbit_common contexts from Default ([6af3f63](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6af3f63bcdc085db58cbefb20bbfcf002288f2fe)) by Volodymyr Koreniev
* **analytics:** drop query root namespace Service Ping metrics ([62303ce](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/62303cecd5684921254eca0903f0b9abcbd8d663)) by Ankit Panchal
* **compiler:** move the last Rust query tests to YAML and delete compiler_legacy ([01d32e8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/01d32e8fa70d35a9671882f364f8f1c0fcca8c34)) by Michael Usachenko
* **config:** document the consumer_name default and a stale ephemeral consumer ([fbbacf0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fbbacf0fd77b203bbc9cf848e5b37dddc3ef8d4d)) by ANBUCHELVAN GANESAN CSE
* **config:** stop publishing the generated config JSON Schema ([f17d476](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f17d476dad6c0a66f4a62025d7902b2fbbdb2b72)) by Luke Hollinda
* **deps:** bump labkit crates to v0.12.0 ([24c2571](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/24c25717cbd4990303eea1ae833b7ee262c89e7a)) by Ankit Panchal
* **deps:** inherit path dependencies from the workspace ([f2ab11f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f2ab11f459b80f15c47d88626ea84cbaec20e0ef)) by Dmitry Gruzd
* **deps:** update rust crate globset to v0.4.21 ([6dca097](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6dca097cd8ffe15bede0d5bfff688cd406489726)) by GitLab Dependency Bot
* **duo:** name the docs-review service account in both docs flows ([0cfad0f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0cfad0f6a5b4be426941e920881ecc39eaa8ac5c)) by Gabriel Engel
* **duo:** pin docs flows SKILLS_REF to team/skills!46 ([da12eaf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/da12eaf64fd54591330676a8d8dba2839a559d11)) by Gabriel Engel
* **duo:** pin docs flows SKILLS_REF to team/skills!47 ([46c2f17](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/46c2f173dc5506e037300bccf167be63a452cfa0)) by Gabriel Engel
* **duo:** pin docs flows SKILLS_REF to team/skills!48 ([b179ff2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b179ff297d9242da0c89ba06521b9ac337a350b5)) by Gabriel Engel
* **engineering:** explain the docs-review flow in the docs-write flow page ([5977237](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/59772371ab4f0b1f2db2eee5d21b927746d35288)) by Gabriel Engel
* **indexing-engine-next:** drop fences and NATS generations ([2a877e9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2a877e9a64df0a63875b5e28a364f57dabde6f46)) by Jean-Gabriel Doyon
* **indexing-engine-next:** keep the spec checks off the merge path ([5715852](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5715852293427eab67d247220ec07d7f302b3c0a)) by Jean-Gabriel Doyon
* **indexing-engine-next:** make the ports public and run the engine on any port set ([7b5d145](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7b5d145eb38328c3792b77a3a1e5af1831d612c7)) by Jean-Gabriel Doyon
* **indexing-engine-next:** run the testkit on the real runner ([93568ae](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/93568ae23c5323637a446a4bc8c0ab240cd0476d)) by Jean-Gabriel Doyon
* **indexing-engine-next:** type the access of a worker ([5c15f4a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5c15f4a9e6d1e7f390dd9706f83d0cde63515483)) by Jean-Gabriel Doyon
* **integration-tests-codegraph:** run fixture queries that no longer parsed ([be8e04d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/be8e04d265ac89a1f9d5a0249c27462776ca313c)) by Michael Usachenko
* **lint:** keep the curated comments in the comment ledger ([cb03355](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cb0335551243f1fed05cd3566e5443eb3d334b62)) by Michael Angelo Rivera
* **orbit-cli:** build the full index file set from the git index ([61a568b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/61a568b5aacd3bb33210af275b380833df9a87d4)) by Dmitry Gruzd
* restore '--panicOnWarning' option to Hugo test run for docs ([a580cb0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a580cb0922662a45c7fae4e4df31dec9a8b1124e)) by Evan Read
* **self-managed:** add the Service Ping setup page for GitLab Orbit ([59776aa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/59776aae3ba0defacf34a2228179520c55a51f94)) by Neha Yadav
* shorten the docs flows README and describe the first live run ([99cfe26](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/99cfe262939c244086362a028ec0aaf33411c052)) by Gabriel Engel
* sync documentation principles from gitlab-org/gitlab ([10139ae](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/10139ae1bf3e3ee2f332f22383a1e150da901c59)) by Orbit automation bot
* sync documentation principles from gitlab-org/gitlab ([55e1116](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/55e1116e0dcb05d4e3b48269dae9648409b117f5)) by Orbit automation bot
* sync documentation principles from gitlab-org/gitlab ([e9e8db6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e9e8db6c24699369cafc531d81d9b56adb844eb8)) by Orbit automation bot

## [1.9.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.9.0...v1.9.1) (2026-11-23)

### Fixes

* **duckdb-client:** set the session time zone only when ICU provides it ([874d649](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/874d649d292f717c18e00f92ee5da4d1dd2a131d)) by Bohdan Parkhomchuk

## [1.9.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.8.0...v1.9.0) (2026-11-23)

### Features

* **ontology:** add a BLOCKS edge and keep RELATED_TO for relates-to links ([2bf87a9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2bf87a988116fb3961434616de0f2a8de53618c8)) by Bohdan Parkhomchuk
* **site:** polish the home page and Orbit Next for phones ([bd50bca](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bd50bca3fe8b7b19e55649c1cabf6c05b872017d)) by Gabriel Engel

### Fixes

* **ci:** install protoc on darwin release builds ([c6ac8fb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c6ac8fb2268090c7ce9f26cd3239696538de7310)) by Dmitry Gruzd
* **clickhouse:** read streamed results chunk by chunk to stop byte loss ([b2a6ecc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b2a6ecccf87fcfdfd15a9f03748a3a2cf12df731)) by Bohdan Parkhomchuk
* **code-graph-incremental:** resolve Rust use crate:: imports of modules ([b61e246](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b61e24679b75e8f5e2320b5fcfe279633fd39dd1)) by ANBUCHELVAN GANESAN CSE
* **duckdb-client:** pin DuckDB sessions to UTC and read Decimal128 values ([5f06278](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5f06278c79da156e008ce857dff039535ecf1a26)) by Michael Usachenko
* **indexer:** tombstone moved and deleted namespace rows once, not on every run ([5469432](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5469432a1168de09ab578f26b52a9afeeefdd6e6)) by Bohdan Parkhomchuk
* **ontology:** copy only immutable endpoint properties onto link-table edges ([9ee64c5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9ee64c5c665de34ce3303574e53f7d4917ba2496)) by Bohdan Parkhomchuk
* **site:** add the trailing slash to section-page links ([91976e0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/91976e0cef2d1f099326386357e39d261a5330ba)) by Dmitry Gruzd

### Other

* add Dockerfile and Markdown to supported languages ([c47ea04](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c47ea044afafa850972676a9ac753b33689f6f80)) by Dmitry Gruzd
* **compiler:** drop the OR rejection case now that GQL accepts OR ([fc597b8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fc597b82b9fe776d9973d7077bae1643ea889987)) by michaelusa
* **compiler:** move contract tests to compiler fixtures and stop naming tables in errors ([827c74c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/827c74c29591765be2bdba0a7bf299bb55d260fc)) by Michael Usachenko
* **config:** point the configuration reference at config.proto ([286de21](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/286de21a76b7f9861231f9ed0da5a77fd8104ab3)) by Luke Hollinda
* **deps:** update url to 2.5.9 ([b909cda](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b909cda7591b91fb155e24aea37f5f1625b612b5)) by Victor Eberechi
* link GitLab Orbit tier badges on entry pages to the separate-purchase note ([5813227](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/58132277cb4156cec7489382db5149c7c862d84a)) by Gabriel Engel

## [1.8.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.7.0...v1.8.0) (2026-11-20)

### Features

* **clickhouse:** pin the compatibility version for every Orbit query ([f324fe5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f324fe5327b66badb131503842408f9b9d4e6be3)) by Bohdan Parkhomchuk
* **config:** validate engine.modules and the SystemNote batch size in the schema ([5e2b01c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5e2b01cda0223e4131271cf4ac8df5fb369ca6ec)) by Luke Hollinda
* **indexing-engine-next:** model the lease and dedupe rules in TLA+ and check the code against them ([2909f7b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2909f7bb9951ff641a0355b4744b5a243ab3b963)) by Jean-Gabriel Doyon
* **query-engine:** accept OR in GQL WHERE by lowering it to a NOT tree ([1bd15c2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1bd15c2d077aa8015282af7a3a2219246a0a5e18)) by Jean-Gabriel Doyon
* **site:** describe the home page and Orbit Next for crawlers and agents ([9214a67](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9214a678593bf569d0d84ad6bafc0a0761121859)) by Gabriel Engel
* **skills:** add per-user period aggregation recipe to the orbit skill ([85b12d8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/85b12d849f5127098d142072fe0acfcea45b72ba)) by Dmitry Gruzd

### Fixes

* **clickhouse:** cancel abandoned queries on read-only server clients ([df58349](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/df583499a98c12643c7054b486339d60018566c1)) by Dmitry Gruzd
* **code-graph-incremental:** type Ruby locals assigned from instance variables ([58b8b05](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/58b8b0598249817d2ce8a1e1da1ce3ad601745fb)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type Ruby parameters from their default values ([693f874](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/693f874257155dedb03b7782212fa02fe5d328d6)) by ANBUCHELVAN GANESAN CSE
* **code-graph:** drop template arguments from C++ explicit specialization names ([8374ccc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8374ccc97eced93a2484d51d8be233f51ade1ac4)) by Adam Mulvany
* **gitalisk-core:** treat revisions as revisions, not git options ([76c3ca1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/76c3ca1803abe5d0f83ec539e02a5863074ee733)) by Dmitry Gruzd
* **indexer:** only link_type closes rows become CLOSES edges ([4c90770](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4c90770b861b66605ec51c1e8d6e3bd5da5f65ee)) by Dmitry Gruzd
* **ontology:** add MERGED edges for manual merges and drop stale AUTHORED edges ([c87abfb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c87abfb4f87130e2c9be57f7929295b25d0e4787)) by Bohdan Parkhomchuk
* **server:** make the ClickHouse query_id unique per query ([c7e13f2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c7e13f2a0247b6f0e8820341a4ef64e4ba1a0fc3)) by Jean-Gabriel Doyon
* **site:** wait for the live deploy before IndexNow, and keep example references unlinked ([d515c59](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d515c591e31664f31446c2226f61da67b110d309)) by Gabriel Engel

### Other

* ask for before and after rows when an MR changes Orbit data ([27efc1d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/27efc1d63a6b674139b37284cb2df34bde617353)) by Dmitry Gruzd
* cancel failing merge train pipelines on the first job failure ([178c7dd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/178c7ddaba53690975e5bd4d26ffeb44f91f99de)) by Dmitry Gruzd
* link the Orbit roadmap and architecture on gitlaborbit.dev ([6bffddb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6bffddb5cd314c1db2478c1944c1ec98d347746c)) by Gabriel Engel
* **mr-housekeeping:** set milestones and assignees on open MRs ([a44103c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a44103c6e5f294d01186b7e3393808aaf5795978)) by Dmitry Gruzd

## [1.7.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.6.0...v1.7.0) (2026-11-19)

### Features

* **code-graph:** index Dockerfiles in the v2 engine ([21b1294](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/21b1294ae2d1538f0166d263cf609bef2832b1c0)) by Dmitry Gruzd
* **code-graph:** source Markdown link edges from the containing Section ([b6d12a5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b6d12a5d5fc80e0043a367452a5e3a3f292c0c58)) by Dmitry Gruzd
* **dev:** use the Orbit chart resource names in the Caproni dev loop ([39a6a60](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/39a6a60c5764bb60bfb89692cfea91ae04e4cc44)) by Michael Angelo Rivera
* **indexing-engine-next:** add the engine API, build checks and testkit ([4703972](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/470397223d14c044a8edbc3f1c3e97a973bce26b)) by Jean-Gabriel Doyon
* **site:** make the home page and Orbit Next discoverable in search and AI answers ([b35af37](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b35af3774893a84884886ea69bac9c78bffb7aed)) by Gabriel Engel

### Fixes

* **code-graph-incremental:** visit every child of a branching assignment right-hand side ([40754f2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/40754f2fe92c2a6d39b420b0af2c050858f2479c)) by Dmitry Gruzd
* **indexer:** tag incremental edges to files of other language families ([6e86054](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6e86054b7a719ace582e3928a532d2973606c4a0)) by Dmitry Gruzd

### Other

* **dev:** use the Orbit chart resource names in the local development guide ([36a0f7a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/36a0f7a47c22d67294a02c116479b93c8913640d)) by Michael Angelo Rivera
* document workspace-level Cargo dependencies and the opt-out ([c41b76a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c41b76af48dfcbea0637cdc369d48adc94d062ee)) by Dmitry Gruzd
* **gitalisk-core:** vendor gitalisk-core into the workspace ([d6c9496](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d6c94962f2af6ec05a7e1bb5ea22c031d112e6ec)) by Dmitry Gruzd

## [1.6.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.5.0...v1.6.0) (2026-11-19)

### Features

* **agent-plugins-nightly:** add the nightly search guard ([cfbc9f2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cfbc9f28f4b8a5e273849a720e5982c7543aa14c)) by Dmitry Gruzd
* **analytics:** send daily orbit_graph_stats snapshots from the dispatcher ([e00452a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e00452a42c360fed26c6d25f213b856e7b95bbc8)) by Jean-Gabriel Doyon
* **cli:** retry rate-limited requests with backoff and jitter ([4f346d1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4f346d1247d74254795d6e0a42debabac43afde2)) by Dmitry Gruzd
* **code-graph:** add Markdown link edges to files and sections ([892bd1f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/892bd1fd5be232ef90a4b7164f0ced6d85a8816f)) by Dmitry Gruzd
* **code-graph:** index Dockerfile and Containerfile ([7be4a7e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7be4a7e472f09e6e127ba29d686d89d036f5b58a)) by Dmitry Gruzd
* **code-graph:** index Markdown front matter values as Definition columns ([372f6c9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/372f6c97f8ac6a8e1898180b4ab713325249e38f)) by Dmitry Gruzd
* **duo:** add the docs-write custom flows ([236fc50](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/236fc50950c6a2e6381d1641743cec8427884cda)) by Gabriel Engel
* **orbit-cli:** show parent and child sections in context for a Markdown section ([fa7eeea](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fa7eeea7223fbd4e13c955548e60a49401ac9151)) by Dmitry Gruzd
* **orbit-server:** steer MCP agents to query_graph for cross-object questions ([ed7a5b1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ed7a5b14da267110ed95b18b9517d3e7029ed80a)) by Dmitry Gruzd
* serve the engineering site from gitlaborbit.dev with a link preview ([b73526d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b73526da760ce8540c7c98a2b6ca0cdbb5720d1e)) by Gabriel Engel
* **server:** add a check-config command for validating config files ([4d037ac](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4d037ac782ccda04f7396ada3b3f5a64f4d4b147)) by Luke Hollinda
* **site:** add an Orbit Next page ([55da104](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/55da104478fcc0e6cac39188db577b0286808f9e)) by Gabriel Engel
* **site:** rebuild the public GitLab Orbit site as a technical landing page ([e609d4f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e609d4f65a6892552adfe0b9943a89d3e60cc7f2)) by Gabriel Engel
* **site:** turn the public site into a developer site with one About page ([320611e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/320611e9d25843eb58b4e381ede9d6f742f85800)) by Gabriel Engel
* **team-dashboard:** render merge request links with +s ([7c69abc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7c69abcae94867828ee51a3a4ff03d7b29b7fac1)) by Dmitry Gruzd

### Fixes

* **agent-plugins:** read a stdin query piped from cat or a here-string ([0249c93](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0249c93fd58c43b90113171855347f57c85aa1c5)) by ANBUCHELVAN GANESAN CSE
* build the engineering site for gitlaborbit.dev ([42db282](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/42db282ce95f42fea6712f8e084527b6b0fb4db5)) by Gabriel Engel
* **cli:** index files git tracks under ignored directories ([45d4a79](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/45d4a7951d1fffeaf9991b51e4dcdce4dedc2a6d)) by Dmitry Gruzd
* **cli:** run a full local index after a schema rebuild ([b7f2f70](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b7f2f70ce79cb64654f1c7822be2e38ea96de9ed)) by Dmitry Gruzd
* **code-graph-incremental:** type Ruby assignments from begin and parentheses ([03ea273](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/03ea273ac090fbf71dd3848a3a3b32118762b1c8)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** type Ruby begin/ensure and rescue modifier from the body ([ce5b51d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ce5b51dc40008429d0c5a951e6d3ae2a1e908635)) by Dmitry Gruzd
* **code-graph-incremental:** type Ruby variables assigned with ||= ([0fc9a79](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0fc9a7934418d5b6d0e57a5f84171b674713cd53)) by ANBUCHELVAN GANESAN CSE
* **code-graph:** emit calls for Dockerfile FROM without AS ([bff7faa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bff7faa5f689f70f2c34c73c40ecfd383f77a9a0)) by Dmitry Gruzd
* **code-graph:** escape # in Markdown file stems used as Section FQN prefix ([ff46fed](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ff46fed589691428882aa2d129bcd5a5864fa9df)) by Dmitry Gruzd
* **deps:** bump quinn-udp to 0.5.16 for RUSTSEC-2026-0538 ([7ee6ae9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7ee6ae9949dc6863ccc469a622eeb6410d4289e7)) by Dmitry Gruzd
* **deps:** ignore unmaintained chrono advisory and drop stale cargo-deny ignores ([88385c6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/88385c66f9a09d2a273cef1cc1dc573a9503f1a9)) by Michael Angelo Rivera
* **dev:** run Caproni edit mode on Linux ([7043b87](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7043b87fc2478079ce71e0888c31cf5ae490980a)) by Michael Angelo Rivera
* **e2e:** stop the merge flake and remove three slow waits from e2e jobs ([93cc92a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/93cc92a30d90a4c7e87f5dec03effb1ddfbd918f)) by Michael Angelo Rivera
* **orbit-cli:** fail fast when the GitLab instance is unreachable ([cdffdda](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cdffdda7b7d54391d9a1eaea144eb85d6cd0cda4)) by Dmitry Gruzd
* **orbit-cli:** keep Orbit fields on GitLab 19.4.x and run the CLI in e2e over GraphQL ([616a88c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/616a88cbaa330b5f03aee9dc76a60617bd7054c2)) by Michael Angelo Rivera
* **server:** read item counts in parallel only when ClickHouse names a replica cluster ([fb397d0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fb397d0a0a05a992b9ed98baeddd0bb02315de99)) by Michael Angelo Rivera
* **site:** redirect old roadmap links to the Orbit Next page ([6b3850f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6b3850f2777c2daefe6d59c279472c55a47c9cad)) by Gabriel Engel

### Other

* add standard landing layout to page ([71c9ea7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/71c9ea7ce5789b6c83da00520425a42c395ae3b7)) by Fiona Neill
* **adr:** add ADR 025 for the Orbit Gateway ([f44a7b1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f44a7b11f8f38a433632c6a361f3f607575deccb)) by Victor Eberechi
* **adr:** remove zero-rating from ADRs 006 and 007 ([d6794ec](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d6794ec8839f36b1b353148c2ef8a4c299c492bf)) by Gabriel Engel
* align GitLab version notes with the 19.4.7 and 19.5.5 backports ([6944f1e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6944f1e94ddde94d9579c9ea9979b1c0f070db89)) by Bohdan Parkhomchuk
* **architecture:** add the monetization page ([7a8655c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7a8655c6230d2f58719c6ed9ee191b698072501a)) by Sharmad Nachnolkar
* bump builder container image to Hugo 0.166.0 for documentation ([7aaf132](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7aaf132a8b5688db4be98bb8dee60e948364e177)) by Evan Read
* compile-check Rust doc examples and ban ignored doctests ([157c6eb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/157c6ebabfecd81364a4598daac160715bde8cfb)) by Dmitry Gruzd
* **compiler:** assert plan-shape fixtures on pipeline phase state ([dbc3434](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dbc3434ff2a28187cc149df19c747962cf8132a3)) by Michael Usachenko
* **compiler:** check rejections in compiler fixtures and move message checks there ([fe30982](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fe309826e668ed488ebb8ec6939d6ea88caa9d76)) by Michael Usachenko
* **compiler:** move plan tests to compiler fixtures and fix DuckDB variable hops ([4738efa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4738efa6fa5b46478a197588bc39aea915379fb5)) by Michael Usachenko
* **config:** describe the check-config command ([7249ebc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7249ebcdd79148e9aad51274157353853c7d0716)) by Luke Hollinda
* **contributing:** extend the comments rule to rustdoc ([5516cf7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5516cf762b23079a9227029d72fbd149e4270df7)) by Dmitry Gruzd
* cut MR pipeline wall time and runner cost ([b385f93](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b385f9393da1ba00aa5e2eb833fd4eb1f97c5ef0)) by Michael Angelo Rivera
* **deps:** bump rust to 1.100.0 ([9b04309](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9b043099608808c4076149a3d1a74b61c8aad2b4)) by Michael Usachenko
* **deps:** inherit crate dependencies from the workspace and check it ([74df2bb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/74df2bb25ed15b9b6c55e5736234e455762e2d71)) by Dmitry Gruzd
* **e2e:** bump siphon chart and image pins ([ff341d6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ff341d6c214abe908bc903474e101415b81870b6)) by Kate Grechishkina
* **engineering:** explain the docs-write flow ([584446f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/584446f91b522563f2e5e27eda40717441f9b218)) by Gabriel Engel
* fall back to the latest main cargo-home cache ([23ace12](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/23ace125d39b5944f06a4965a0d2a504ad934c5b)) by Dmitry Gruzd
* fix main after Markdown and plan-assertion semantic conflicts ([540b0f5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/540b0f593edb2e97ef788b27084149077e4605a3)) by Dmitry Gruzd
* **orbit-cli:** read git state through gitalisk ([7a21fb0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7a21fb021938093163dfba3ef9fef31198dee34b)) by Dmitry Gruzd
* **orbit:** state that GitLab Orbit runs no language model ([96229a4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/96229a4dcac2fb5208eb24a305203f93a2d3e58f)) by Eric Glasser
* **query:** assert compile rejection reasons instead of message text ([d449c7a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d449c7a23dca4c4074c27c9b97791cccb4c047b1)) by Michael Usachenko
* refine agent files ([8338f28](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8338f28f22d0a4ead03e8943dfa3a52ecf110a2f)) by Michael Angelo Rivera
* restore repository suffix to environment URL for documentation ([75ebf4f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/75ebf4fcc5c8af5814c1c7518afa5bc56df4e873)) by Evan Read
* **server:** assert output formats in data-correctness scenarios ([f559aac](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f559aacfccfdc740a37fbd19151014b8c9cec991)) by Michael Usachenko
* **server:** cover cross-project owner-scoped paths and var-length hops ([51fdf8d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/51fdf8d06aa48db10ea5d612a4caaa50f70d6c33)) by Dmitry Gruzd
* **server:** move redaction and graph response tests to data-correctness scenarios ([5562f6b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5562f6b0e74ff774b2fd3fd8221d10f9c142214a)) by Michael Usachenko
* **server:** share one database per scenario dataset and add seed presets ([a711b5f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a711b5faa42043cb7d3b0479aa6427d4a5240d73)) by Michael Usachenko
* sync documentation principles from gitlab-org/gitlab ([9ecb9ad](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9ecb9ad3edb11e915c59c387f6ba7bd8ee1adfb4)) by Orbit automation bot
* **team-dashboard:** remove the issue dashboard renderer ([65c8c52](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/65c8c528e137d4892d9e3362bbfdd5d593bf8917)) by Dmitry Gruzd
* **test:** rename plan-shape fixtures to compiler fixtures ([1ec789d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1ec789d52b8beb12f8b44be71702694bac62b45a)) by Michael Usachenko

## [1.5.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.4.0...v1.5.0) (2026-11-13)

### Features

* **code-graph:** index Markdown files as queryable context ([2189138](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2189138a370a9ba588267fc9e537ea0232d4e22a)) by Dmitry Gruzd
* **config:** load server configuration through labkit-config ([0546c16](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0546c16766dddfcaa47dd1244f56ea178a902334)) by Luke Hollinda
* **team-dashboard:** track backport labels on team bug MRs ([b74ccac](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b74ccac48a68a6eef3b5ed1b8c006b89057a7823)) by Dmitry Gruzd

### Fixes

* **ci:** retry local-cli release jobs on infra failures ([a10cda5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a10cda55e411c8cd066259f5f792cb690cdb621d)) by Dmitry Gruzd
* **setup:** detect GitLab Duo before its first run and under XDG_CONFIG_HOME ([88b990e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/88b990e45d3c256b4226c5c92c5741daf4bd3f92)) by Gabriel Engel

### Other

* **config:** describe loading through the schema ([6870244](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/68702446719b242834f4f7cd4e99f202da9ad050)) by Luke Hollinda
* **config:** show query overrides under query.overrides ([2dbded8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2dbded8efdf48225169c56ce8f9289c8fbb2947a)) by Luke Hollinda
* **duo:** drop npm install and target cache from Duo agent config ([49e447a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/49e447ac911eabb57b6c6e06802536559c4238cd)) by Dmitry Gruzd
* point agents at MR template and labels in AGENTS.md ([393173d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/393173d069a26b8dfa936f655543d10fae9a1744)) by Dmitry Gruzd
* **query:** separate result and plan assertions ([6ac0e59](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6ac0e59695df105d673ffe85ab50735d7650f936)) by Michael Usachenko
* **self-managed:** add GitLab 19.4.7 and 19.5.5 to version requirements ([ee86765](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ee86765239ef09763b7a7171efb02d9fabbc8147)) by Gabriel Engel
* sync documentation principles from gitlab-org/gitlab ([019ffdc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/019ffdc78e6ac2801f856ea1c169815a4376f59b)) by Orbit automation bot

## [1.4.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.3.0...v1.4.0) (2026-11-12)

### Features

* **orbit-cli:** grep any GitLab entity the server lists ([5887873](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/58878732018e7158f6f43a3f723b0e04bab2d27a)) by Aaron Algutifan

### Fixes

* **agent-plugins:** read the query of an orbit query --file - call ([9b160b9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9b160b938fbdc4251aa7b03b7523ec0d100618f5)) by ANBUCHELVAN GANESAN CSE
* **dev:** make the stale watch-lock takeover atomic ([88a5750](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/88a5750340b56f43836b41313e7b5789a3cd598d)) by Dmitry Gruzd

### Other

* add ADR 023 and the indexing engine docs ([896ff4e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/896ff4e0559dc9b4059d33f9ebf62f1ea19984fd)) by Jean-Gabriel Doyon
* **adr:** add ADR 024 for a pluggable data model ([daafa42](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/daafa421e43389957602803f9515688cf5940e0d)) by Michael Usachenko

## [1.3.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.2.1...v1.3.0) (2026-11-11)

### Features

* **analytics:** count Orbit queries by source type, use orbit in key paths ([579845b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/579845bc9576eb9d5853b9825e1a32b131e8a1c6)) by Ankit Panchal
* **analytics:** send events to a local collector on self-managed ([74e4746](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/74e4746105f6a5cabc0e379a9dc490735a1df15a)) by Ankit Panchal
* **cli:** add setup --no-gitlab to keep agent hooks local ([c234751](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c234751a29a37f31f7923a73f371006a211e8f8c)) by Dmitry Gruzd

### Fixes

* **agent-plugins:** skip flag values in the orbit sql detail ([2f32aa3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2f32aa320834717a6d621b1c556c9a4b820dd9ac)) by ANBUCHELVAN GANESAN CSE
* **code-graph-incremental:** make a bare default() transform fire on empty text ([813c3e6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/813c3e6f023bdb013afac69116da365b45a7e549)) by Dmitry Gruzd
* **setup:** load Orbit instructions for Claude Code from a settings SessionStart hook ([47ca7ea](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/47ca7ea60758e25292b6fa4c0ca01b2bc551abaf)) by Aaron Algutifan

### Performance

* **indexer:** partition the Finding initial load ([4479895](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/447989565c2fd392441cd2074512fd62e6ccbe23)) by Bohdan Parkhomchuk

### Other

* **deps:** refresh Rust lockfile and nested js-yaml ([803912e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/803912ea3b15168985c1f8cd4ba6c857c0dcbf0d)) by Dmitry Gruzd
* **deps:** turn off unused default features ([9cba822](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9cba82203e3d6f550fd7d8c6d2823868cd4915c9)) by Michael Usachenko
* **lint:** let rumdl enforce MD055 and MD056 for doc tables ([a71b4b9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a71b4b931e37c905fc0e2679f0a543a770675490)) by Brendan Lynch
* **setup:** document the GitLab Orbit agent plugins ([968eece](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/968eeceed15f7b9940f20b2a132d612bc3469c99)) by Gabriel Engel
* **setup:** put MANDATORY on each Orbit hook instruction bullet ([925f825](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/925f825e34959f12e36d82f9627ae171fe483b4f)) by Dmitry Gruzd

## [1.2.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.2.0...v1.2.1) (2026-11-10)

### Fixes

* **setup:** give the Duo session hook setup's remote decision ([11fb5b9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/11fb5b921fa6594ea2462069997e7b6b1f5a94f8)) by Dmitry Gruzd
* **setup:** give the generated Claude marketplace a description ([0cd066f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0cd066ff2a1744c7a6b3f1801b78a72ebb81effc)) by ANBUCHELVAN GANESAN CSE

## [1.2.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.1.0...v1.2.0) (2026-11-10)

### Features

* **agent-plugins-nightly:** add the nightly output guard behind ORBIT_NIGHTLY ([78a49c9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/78a49c93ee0456e663d0bb6f3e57ccefcd089291)) by Dmitry Gruzd
* **agent-plugins:** show Orbit calls in Pi on the stable channel ([9019d58](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9019d584c10bdb66ccd2c75a255a2452e6a68c51)) by Dmitry Gruzd
* **analytics:** add Service Ping metric definitions for Orbit events ([3ee2e08](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3ee2e087baf63095ebecfbd2b2db9b5c51056699)) by Ankit Panchal
* **orbit-cli:** list the GitLab server's entities in session-start instructions ([710ad77](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/710ad77fd199f07bf98b30e92deae8ef17fcd51a)) by Aaron Algutifan
* **server:** send default columns and text_searchable in the structured schema ([edaef37](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/edaef37c1dcd8f29a083a1969816c3f91a36989f)) by Aaron Algutifan
* **setup:** ask about the agent plugins with a picker ([24e30d9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/24e30d96ee12169efd9fdd8b82be488fb3a32752)) by Gabriel Engel
* **setup:** load Orbit instructions from each agent's plugin or hook ([07f5633](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/07f5633a5116878f0d3cb4c2ff7abc5b4a7b7d47)) by Aaron Algutifan
* **team-dashboard:** float priority and severity labelled MRs to the top ([b0d69e1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b0d69e1cd6629cb67d111ef71f8185e365db6ab9)) by Dmitry Gruzd

### Fixes

* **agent-plugins:** count raw JSON aggregation results ([d8292c4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d8292c4d677817afbdcb595d394f67af54f476c5)) by ANBUCHELVAN GANESAN CSE
* **agent-plugins:** skip the value of long orbit grep flags ([3627837](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3627837f77128180244d16578b052de474436244)) by ANBUCHELVAN GANESAN CSE
* **ci:** assign doc principles sync MRs to z_painter ([4c44dd7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4c44dd703eff60a1f6ab6143adb75445fe37f193)) by Zachary Painter
* **ci:** run scheduled pipelines on release commits ([a04045e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a04045e72c82b0cf995eeba52b2b78aba054682f)) by Dmitry Gruzd
* **orbit-cli:** give a slow GitLab the full session-start timeout ([5713792](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5713792a1b992b15d433487ab539c3d06d213fdd)) by Aaron Algutifan

### Other

* **deps:** drop dependency features that no codepaths use ([57a9ba4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/57a9ba46a853e94a166d29d7d5f768919c1b7931)) by Michael Usachenko
* **orbit:** document rate limits, query limits, and the SLA ([4ce7aba](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4ce7aba0a38717d51bfcbda2ca4c965c70b988a8)) by Gabriel Engel
* **security:** ignore agent state and scan for inline passwords ([c0fbdde](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c0fbddeeb821a8b95075554fc7b5c4cbd3dcb5f5)) by Michael Usachenko
* **setup:** describe how each agent loads the Orbit instructions ([9dcb50a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9dcb50ac99ec2620dd55472c8dfde0e694cf55da)) by Aaron Algutifan
* **skill:** add an Orbit skill for the package and container registry ([ff42ffa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ff42ffa6c5512f84cc3d27e57ef3226c0918e68f)) by Tim Rizzi
* **skill:** fix Artifact Registry and package-host answers ([63c8b7d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/63c8b7d11bea9bb06d29695be9f6a0b0857c39e7)) by Tim Rizzi

## [1.1.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v1.0.0...v1.1.0) (2026-11-06)

### Features

* **cli:** list the GitLab entities grep searches ([4923ac7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4923ac72fe327df566be8be03a734d26ee5ebe3d)) by Aaron Algutifan
* **e2e:** deploy the Orbit stack next to an existing GitLab ([067060d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/067060dc0ed2faa95e6d4486e655d370c5e13568)) by Michael Angelo Rivera
* **e2e:** keep single-node ClickHouse data when E2E_CH_PERSISTENCE is true ([c732093](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c732093164b82caecc26ceb940c7f5fb44b01e5d)) by Michael Angelo Rivera
* **indexer:** run SDLC transforms on DuckDB instead of DataFusion ([c2cb334](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c2cb3340fc10a719d6f4f2a2a464dc2dc74557d3)) by Michael Usachenko
* **query:** name neighbors relationships by ontology label in TOON output ([2665e81](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2665e81a694990428ad92ca6b5e6b9a5d0569d54)) by Aaron Algutifan

### Fixes

* **agent-plugins:** label the status line count as calls ([74238f6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/74238f650631b1fe28c23d81dff8a46acbbeb14b)) by Aditya Parida
* **agent-plugins:** page totals whose GraphQL list has no count ([796ff43](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/796ff4312a90d47c13e50047b9d62e17a53ac41c)) by Aaron Algutifan
* **cli:** read the renamed build-time config dir for grep assets ([0d8d2ff](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0d8d2ff95178b4b342ccb301b1a862191e9ea92e)) by Michael Usachenko
* **deps:** bump pulldown-cmark to 0.13.6 for RUSTSEC-2026-0433 ([dae1c51](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dae1c5101a57684057a39de2ddf4e62e847dac6b)) by Jean-Gabriel Doyon
* **deps:** ignore RUSTSEC-2026-0440 for dev-only astral-tokio-tar ([234e14e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/234e14e4c689671df926ca69f7a43c6577c66edc)) by Dmitry Gruzd
* **duckdb:** lock down extensions, file access, and settings for every connection ([a1146fc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a1146fc046a42f8db46e2d4cc4dd73644b549d8d)) by Michael Usachenko
* **indexer:** re-extract groups and projects when only their route or details change ([e95e1a6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e95e1a6d647be6373599458bf8a484c440ebcc4c)) by Jean-Gabriel Doyon
* **server:** match file content to the right file when two files share a blob ([be7aa79](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/be7aa79411d800b3aaf0925aad2604e32174f986)) by Jean-Gabriel Doyon
* time limit for scheduled task runs ([10c073c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/10c073c770e47c8dc3cb5b52caa155bd18852de5)) by Bohdan Parkhomchuk

### Performance

* **cli:** keep a plain grep on local code ([0b73925](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0b73925486c0dcbc6b46b535d3b2308bddbd2a25)) by Aaron Algutifan
* **cli:** send command telemetry from a detached child ([3bafd2c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3bafd2ce9f84fdb3778e8f822d2797589016e30a)) by Jean-Gabriel Doyon

### Other

* add ready for review label to AGENTS.md ([dff57c8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dff57c8731963062cfc277ebdbb760abeca46dd1)) by Dmitry Gruzd
* add the user docs workflow to AGENTS.md ([fabe921](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fabe9210daf0dddb37a810e5c2074735fee1668e)) by Gabriel Engel
* **build:** stop excessive re-checking and compilation of most crates ([6294086](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/62940868083741043a2beea9668eb8ecb3b31560)) by Michael Usachenko
* **ci:** close obsolete deploy MRs when opening a new one ([ccb8560](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ccb856035dca435dbfad5ca7aafc6e3c4a67a447)) by Dmitry Gruzd
* clarify [secure] group and Admin Mode access in Orbit security ([37ea294](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/37ea294882f35a2da9c524611e2225eb405999ac)) by Michael Angelo Rivera
* **cli:** say a plain grep searches only local code ([e81dbad](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e81dbad72b4d9def87a21650d1ab4a85bd77666c)) by Aaron Algutifan
* **config:** nest per-query-type overrides under query.overrides ([13640b0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/13640b0c95a5a5286e8912b01d088496e921b43b)) by Luke Hollinda
* **config:** prefix the build-time config dir env var ([54194ff](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/54194ff47e29538132999233c0db43a157b2be97)) by Luke Hollinda
* **dashboard:** add the team dashboard renderer and scheduled job ([65da56f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/65da56fe15ff43f4e88513254c1f9d8dcb6418c2)) by Dmitry Gruzd
* **deps:** drop jsonschema's HTTP resolvers and the unused object storage crate ([fbc461b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fbc461b9cd852f43eeac73081104500d7cf22573)) by Michael Usachenko
* **deps:** update rust crate const_format to v0.2.37 ([9c3aebc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9c3aebc497e1b383208e9d9ce5c821458c6cb785)) by GitLab Dependency Bot
* document the scheduled task run timeout ([2738db5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2738db5faab8e8259bc0c4f41b23f1517095eb9c)) by Bohdan Parkhomchuk
* **duckdb:** prove every open mode keeps the lockdown and pin DuckDB's security settings ([cd2c11c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cd2c11cb3e3c4dbfa9dffd7907d5c76ce0d8c7b3)) by Michael Usachenko
* **engineering:** document that the quota check covers every query ([63f8e9c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/63f8e9cdd8383cefeef75f3e925adb88b0508f50)) by Sharmad Nachnolkar
* **fips:** fail the binary check when mbedtls TLS, X.509 or network code links ([4b95c0c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4b95c0cbd5ec8d4b9dabc348316f6d2251722326)) by Michael Usachenko
* **fips:** pin every place the compiled DuckDB code reaches mbedtls ([e297a05](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e297a0559346053b575d2a2889b12f852ee90d05)) by Michael Usachenko
* **i18n:** remove Japanese pages whose English source is gone ([eab9683](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/eab96831c6f45bd03da4c87e0071e78c870bc35a)) by Oleksandr Pysaryuk
* **i18n:** remove stale redirect entries from Argo config ([36f12d6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/36f12d6381b49374d70ebe24a6d3f625e708f001)) by Oleksandr Pysaryuk
* implement many rumdl rules in project ([c1946e4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c1946e48b763be982bfed9a7df1e6b0dafd084d6)) by Evan Read
* limit supported GitLab versions to 19.6 ([4f3c572](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4f3c57220866219308bbdea11354518d869a568e)) by Bohdan Parkhomchuk
* **orbit:** align the trial page with the documentation style guide ([510604d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/510604d21c87b615cfcb1518fdee403352c7c6fc)) by Zachary Painter
* **orbit:** clarify the GitLab Orbit landing page tiles ([ffe38e0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ffe38e05455592b2f84794087d219966f5900bff)) by Fiona Neill
* **Orbit:** list Lua, Swift, and Zig cross-file limits ([223429b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/223429b7416da24a42b408bdfd5c248f7f484334)) by Aryan Sethi
* point the FIPS row of the agents reference index at the moved checks ([6741be1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6741be1cb8bdc5a6f4075c98f340c687ac684e70)) by michaelusa
* remove CLAUDE.md and its AGENTS.md sync job ([7ce24e0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7ce24e06f21f0feca531435734feb276aa9692f1)) by Dmitry Gruzd
* removed landing page layout and added tiers back in ([084b3de](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/084b3deb00ec2981daf0845bea96d7240599e295)) by Fiona Neill
* **roadmap:** point the third-party data page to the new epic ([1421f6a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1421f6a4d29bc90b631d4da344b13dd799bfe95e)) by Jean-Gabriel Doyon
* **scripts:** add crate topology rebuild report ([90e1e88](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/90e1e8846d843f852dae04a89e1932af7896bfae)) by Michael Usachenko
* **self-managed:** document billing and quota setup ([df911a2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/df911a2b3bac482229c26c63c47f3c95f479143c)) by Sharmad Nachnolkar
* show the tier and offering on the GitLab Orbit landing page ([6fa2d58](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6fa2d581f89bf2c5a0cd81172d5b7b268b1e638e)) by Zachary Painter
* **stale-mr:** close idle merge requests after one week ([3d95bfd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3d95bfda7cdc1807dec2740efc3136ff2265dae4)) by Jean-Gabriel Doyon
* state that GitLab Orbit is a separate purchase ([d14f600](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d14f600c0c0d77b1e535faa018384ca39f6cd6eb)) by Fiona Neill

## [1.0.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.164.0...v1.0.0) (2026-10-29)

### ⚠ BREAKING CHANGES

* add version requirements page

### Features

* **cli:** remove the local MCP server ([29a4097](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/29a409762187fac606f1ba3d6332e5608624294c)) by Michael Angelo Rivera

### Fixes

* **agent-plugins:** regenerate the OpenCode plugin bundle ([de4441a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/de4441a36c02d33f9c5ead4697b4cbe0b6bb0f7e)) by Dmitry Gruzd

### Other

* add version requirements page ([f261e23](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f261e2302ceca2ef538f15329ec58c9e750b5202)) by Bohdan Parkhomchuk

## [0.164.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.163.0...v0.164.0) (2026-10-29)

### Features

* **agent-plugins:** name the other programs an Orbit row's shell call runs ([a615b92](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a615b927c8ff5a9d8be4753b8d231ab753358214)) by Dmitry Gruzd
* **ci:** index Job duration and queued_duration, accept distinct in JSON DSL count ([7bf1cc7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7bf1cc720e8e013e7556a9a0bbc5d385b583e573)) by Dmitry Gruzd
* **setup:** add the GitLab Orbit agent plugins and install them by default ([3e8e229](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3e8e2292333420b778b50b2b7f0e5a38234b5894)) by Gabriel Engel

### Fixes

* **agent-plugins:** count aggregates when the server lists columns ([7532473](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7532473b4f09e11393dfb13f4fbbb440815fbcfe)) by Dmitry Gruzd
* **agent-plugins:** count one aggregate per response in the status line ([28338e6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/28338e67dd51a16b63098d555407cfe7043a21e8)) by Dmitry Gruzd
* **agent-plugins:** polish the Orbit row's other commands and group totals ([ae7585f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ae7585fd9db6b9dc3d10fed419cc2f425b92f5e1)) by Dmitry Gruzd
* **agent-plugins:** reset the Orbit status line when the conversation changes ([02acf88](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/02acf88a1a45664c530245cd0016340d3eb20d08)) by Dmitry Gruzd
* **billing:** retry and fail open when CustomersDot is down ([524320b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/524320b0a4e4b5a22160605394dd7280512abe6e)) by Jean-Gabriel Doyon
* **billing:** skip billing events on offline and legacy licenses ([2db466e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2db466ee2649c292d373778697387ee889240690)) by Sharmad Nachnolkar
* **cli:** create setup backups without following existing links ([bf33863](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bf33863ff63635f06c5fdc6d0469afcf39f8aa09)) by Dmitry Gruzd
* **cli:** show a skipped agent plugin in orbit setup output ([501e453](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/501e453b0b56a1bca597ba52b0248e813eff1ccc)) by Dmitry Gruzd
* **compiler:** reserve every generated SQL name under the internal prefix ([acd8ef6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/acd8ef6358d9ef201d925026b78ee799c37b938d)) by Michael Usachenko
* **indexer:** read the latest enrollment row in the migration gate and reconcile ([f60ac32](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f60ac327f0cd08e7a473e4cc6e7c1748dfebf376)) by Jean-Gabriel Doyon
* **orbit-cli:** prune stale Orbit plugin entries on setup and uninstall ([ab8a652](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ab8a6528d39bb49feb2dc9975284d444ce440ebd)) by Dmitry Gruzd
* **query:** type the null epoch to match each date column ([5327aa6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5327aa632320bd77de4d3e2ae78b98798e27b51d)) by Michael Usachenko
* **server:** authorize owner-scoped nodes by their own project ([3453f54](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3453f54e15989355642f8c62b2e5917d31a7b0e3)) by Michael Usachenko
* **setup:** honor CLAUDE_CONFIG_DIR for global Claude paths ([2de0c94](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2de0c945fa3679f015be1b7408e748a4a6a38076)) by Dmitry Gruzd
* **setup:** install the OpenCode plugins in the OpenCode 2 format ([6009d4e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6009d4e7dce631db43b4514fd4d88ae986f6e14b)) by Gabriel Engel
* **site:** drop the left accent stripe on roadmap timeline bars ([3368a40](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3368a4016f7b3dfd72a26570951ea3e7d5925225)) by michaelusa

### Other

* **adr:** describe the ADRs by design, not by code ([cd110f5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cd110f5bb18259edf4d1da5d90fd9836b9068f88)) by Michael Angelo Rivera
* check Go modules against the Go versions GitLab ships ([94e3080](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/94e30807511c2d2a4fd3161681e2790e77b4148c)) by Dmitry Gruzd
* **cli:** share stale-entry pruning in orbit setup ([9f86ca8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9f86ca897d59dce2b1f5416fe56864ad56e400c6)) by Dmitry Gruzd
* **deps:** bump grpc, x/net and rmcp ([af23023](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/af23023f584ee2d6626293787619a823499c9cc0)) by Dmitry Gruzd
* make the Orbit API and CLI pages match the code ([84f3355](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/84f33558f43d33eca27176371b5967546dd4cf44)) by Michael Angelo Rivera
* **orbit:** add the deprecations and removals page ([0858e3e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0858e3e0cce64433c510cfc48cf7b0b2084f17f5)) by Jean-Gabriel Doyon
* **orbit:** fix the status endpoint line in the runbook ([c5a5b44](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c5a5b442e8d76a06f6797f28fd8558e3c19159c5)) by Dmitry Gruzd
* **orbit:** remove JSON query language from skills and tooling ([07a26be](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/07a26be81c6da338923eb373cb13d536bd565187)) by Gabriel Engel
* **orbit:** stop echoing queries in answers ([f00e03f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f00e03f928f176a18cf7581b80283f1c9dc63459)) by Gabriel Engel
* **queries:** match the GQL page to the query compiler ([99dc601](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/99dc601bab76af00a4954162002bb2aea0d1d01d)) by Michael Usachenko
* rename the Engineering and Roadmap section titles ([7c3ed9d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7c3ed9de7c2ff8635b13930639e5c6bd5d50f078)) by Michael Usachenko
* require glab 1.126 for GitLab Orbit ([2e114d3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2e114d3042bfa3413259bcbf183c5ec9087b2258)) by Aaron Algutifan
* **site:** rename the User docs link to User Docs ([67b54d4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/67b54d46ffc86b0139a0d4cf45907019a305d1f8)) by michaelusa
* **site:** update site-kit to 0.12.0 ([08dff0d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/08dff0d921f2b941fec1ec9d13fd23d2cfcd34dd)) by michaelusa
* **site:** update site-kit to 0.12.1 ([18aeb67](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/18aeb67e07387c5d5745cd0722bd61e875b6a8c4)) by michaelusa
* **skills:** batch Orbit schema reads into one command ([95e80e1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/95e80e1e5c7df715c933e24cf44f52c62c31a407)) by Gabriel Engel
* **skills:** fix kg!3188 post-merge leftovers ([3b991d3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3b991d3a250fb2f22454be98019d3ed54d1a7cce)) by Dmitry Gruzd
* **skills:** name the grep-then-context loop and current workspace commands ([f89d618](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f89d61891dde58867d70ed1f5bd19011dc3167c1)) by Dmitry Gruzd

## [0.163.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.162.0...v0.163.0) (2026-10-28)

### Features

* **cli:** list the update command in help under glab ([5ebd5f3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5ebd5f344e082fbd591827af36b203018cae6c4c)) by Jean-Gabriel Doyon
* **cli:** render orbit skills list as a card in a terminal ([280cf24](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/280cf2465422e9ae36a079481f290498965502bd)) by Jean-Gabriel Doyon

### Fixes

* **billing:** bypass quota check for GitLab team members on SaaS ([da558da](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/da558dadf9b8fac86c3c89dcc1607156ed0d03d9)) by Jean-Gabriel Doyon
* **cli:** stop fetching the query_graph description during setup ([3116a22](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3116a223bbe46b6f1f8ca3d02e17f41ab90046e4)) by Aaron Algutifan
* **cli:** take the libduckdb rpath from libduckdb-sys ([aa01408](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/aa01408181a8dc34d88df0a61bbf4dbaf6b07a5d)) by Michael Usachenko
* **gql:** harden grammar input bounds ([39db341](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/39db341d51450a2738045a9c4e0841d37c70fa68)) by Michael Usachenko
* **query:** close query validation gaps found in GQL probing ([ee06d17](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ee06d17214a8186b37a895b91348d9d025490184)) by Michael Usachenko

### Other

* **cli:** document workspace index --async/--wait and waiting reads ([3755662](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3755662841349133399ca81163c81803a4e2fdc3)) by Dmitry Gruzd
* **deps:** upgrade DuckDB to 2.0.0 and Arrow to 60 ([4cbb42f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4cbb42f2f010f760a9ef5f3ad15fc316a7e9da16)) by Michael Usachenko

## [0.162.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.161.0...v0.162.0) (2026-10-28)

### Features

* **cli:** add orbit workspace reset to delete the local graph ([582e597](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/582e5976e1207f73da1580fa487ca81f4ac20fb4)) by Jean-Gabriel Doyon
* **observability:** measure query latency with finer histogram buckets ([1d8c5fe](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1d8c5fe7baa3a4ab2e01f4dba2e61cb2281ff013)) by Michael Usachenko
* **orbit-cli:** show context graph neighbors the summary lacks ([d42bf6c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d42bf6cd339d9469831a2111192472496314825b)) by Aaron Algutifan

### Fixes

* **deps:** update pulldown-cmark to 0.13.5 for RUSTSEC-2026-0414 ([b2f3169](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b2f316954129bb2fa0ceb1d8c36ff14f0352e65d)) by Michael Usachenko

### Other

* **e2e:** pin the 19.4 and 19.5 lanes to the Orbit reapply MRs ([6e08d93](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6e08d939777a54fcbeae60f9943df66c53ddf1cb)) by Jean-Gabriel Doyon
* testing doc authors and ADR 022 for queries in Rails ([a847b7e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a847b7ec56c477d7beac0945d8ea977aa3e048a0)) by Michael Angelo Rivera

## [0.161.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.160.0...v0.161.0) (2026-10-28)

### Features

* **orbit-cli:** read orbit status from GraphQL serviceStatus first ([1238053](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1238053c28a1b9bd33eec2742191ea75b7c8af38)) by Michael Angelo Rivera
* **orbit-cli:** read schema and scoped status from GraphQL first, with a REST fallback ([beb1552](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/beb15526ab8b90e77dd6037385b0a592719101ea)) by Michael Angelo Rivera
* **skills:** add orbit-gql-migration skill ([90657dc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/90657dcd5096fb3a62086ff444b0f63e8c125263)) by Dmitry Gruzd

### Fixes

* **analytics:** stop sending usage events from test instances ([e4bbe28](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e4bbe285b0df6f8d75c439bc338c97a9005f3388)) by Jean-Gabriel Doyon
* **cli:** skip GQL query guidance in setup for JSON-mode instances ([15cf7e6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/15cf7e68e31f330b5d3d5b7a3e2c3eda56034fdd)) by Aaron Algutifan
* **compiler:** validate enum and relationship kind filter values ([44a5b97](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/44a5b9798f7f3acc2634c14cae31a37e72690602)) by Michael Usachenko
* **indexer:** skip incremental dispatch right before the namespace sweep ([bf777f8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bf777f871559983085e4c28cfe90aff738b2d18e)) by Bohdan Parkhomchuk
* **prompts:** require one anchored node and say ORDER BY takes no tie-breakers ([138723c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/138723c518d4dd4a0021ff62c048e8b6b2cc6fb9)) by Aaron Algutifan
* **skills:** drop SQL from the local skill and use GitLab Orbit names ([42a3f25](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/42a3f25dcab1ce98785280bb5710793834143771)) by Gabriel Engel

### Performance

* **cli:** make code reindexing much cheaper ([3f3cc11](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3f3cc11dfffe841aafdf144213d03eb43eeed187)) by Michael Usachenko

### Other

* **architecture:** security architecture documents ([a869c13](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a869c13698de69f6a1072ceecc04fb3dc20eb1bf)) by Michael Angelo Rivera
* **cli:** run Linux local CLI jobs on Cargo manifest changes ([653d8b1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/653d8b1749fdb75808a18fa23a1514a9b949e63d)) by Dmitry Gruzd
* **cli:** update orbit cli docs ([61ca84a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/61ca84a8b0fc75d9647ea5aee16247df6022bacb)) by Aaron Algutifan
* **deps:** bump ra_ap crates to 0.0.358 and drop direct cfg/intern deps ([8f24848](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8f248485b634b01e27f617366ab44468faadafe2)) by Dmitry Gruzd
* **e2e:** auto-bump siphon, gitlab, and gkg pins to current ([a51ff9e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a51ff9e04a7e884f31de36c07f3a882cad0129f6)) by Orbit automation bot
* name the products GitLab Orbit and GitLab Orbit CLI ([2132890](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/21328907ea677897bee4b7acc06f9788b7edbd47)) by Michael Angelo Rivera
* **orbit:** link troubleshooting pages to Self-Managed help and Support ([afb3f10](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/afb3f10100d020f209dcb06f9f31e5b4803310b1)) by Michael Angelo Rivera
* **orbit:** list every case that marks a file edited since index ([c7cb2d9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c7cb2d9ebd630501502ae67b20d5c7e0eccfa1eb)) by Aaron Algutifan
* **orbit:** name the GQL GitLab versions and update the CLI command catalog ([bba78bc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bba78bc8e3e2bb110234b03046738a3784d3c65b)) by Aaron Algutifan
* **orbit:** publish the Orbit GA docs ([6c25dee](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6c25dee55b955f1c5b2e3a0fa951749ce104177e)) by Michael Angelo Rivera
* **orbit:** stop documenting SQL on the local graph ([8ed9f59](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8ed9f59a86bd2699d0c64fd78414a4d2e03f07f8)) by Gabriel Engel
* **roadmap:** say Self-Managed and Dedicated follow in early November ([43a8a54](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/43a8a547347b8e8c518d4a9a1f95d52a292cba98)) by Eric Glasser
* **self-managed:** add GitLab Orbit sizing ([77fdbf8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/77fdbf85645dacb632025b52152b133e59f76379)) by Michael Usachenko
* **skills:** note that the server also serves the orbit-start skill ([3839fbd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3839fbd1c531ca31f331e37751d4f7316909185f)) by Gabriel Engel
* **testing:** testing architecture documents ([1f254a5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1f254a5aaf407cb8fb421ff48c178512a774c536)) by Michael Angelo Rivera

## [0.160.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.159.1...v0.160.0) (2026-10-27)

### Features

* **cli:** add orbit workspace index --async and --wait, and make reads wait for a running index ([f84cf0f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f84cf0f44510cc8615246e9ec225be74c6064d09)) by Dmitry Gruzd
* **cli:** group local graph commands under orbit workspace ([310127e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/310127e9162daf8023387a2dc212cdead2b5dda4)) by Aaron Algutifan
* **orbit-cli:** add GitLab-aware grep and context, refresh on read, and one Orbit skill ([b4a8bd6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b4a8bd6d4d75366794ab5d9f2bce02931e14df1d)) by Aaron Algutifan
* **skills:** add the orbit-start skill for a guided first session ([cc2084c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cc2084c57b6bd0d8624ab61212c10dab651646f4)) by Gabriel Engel

### Fixes

* **code-graph-incremental:** rebuild re-exported names on every resolve ([2747440](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/274744063c6ecebb15df2c9087667e9a28c75fcf)) by Michael Usachenko
* **code-graph-incremental:** stop a reindex from re-adding kept edges ([8366ecd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8366ecd82c8071a6bab9069f3a9d42f23bc9c8f7)) by Michael Usachenko
* **dashboards:** drop gkg namespace from webserver resource panels ([cf0cc34](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cf0cc34fbdbd2c7b943fe01aea5e469b02b8f392)) by Bohdan Parkhomchuk

### Performance

* **cli:** route C malloc through mimalloc on musl ([cfc3dc5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cfc3dc52b685934c2c59c88da20111864c75d8ec)) by Dmitry Gruzd
* **code-graph-incremental:** skip the clock in Sentinel::check when unbounded ([2a54948](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2a54948c1ebbeaaec2853dc7492195e5a6954af7)) by Dmitry Gruzd
* **query-engine:** read changing-column filters once with FINAL and exact-mode skip indexes ([3babfa7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3babfa7397846c1562bdde03a2075fb476a9245e)) by Michael Usachenko

### Other

* add self-managed observability page ([3eccce6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3eccce6b872bb970ba3bd38006c0b21a04b49c92)) by Bohdan Parkhomchuk
* **architecture:** add the Code graph page ([13a5dfb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/13a5dfbe7632496004c644e8408ee3dcd6581f38)) by Michael Usachenko
* **architecture:** add the Query lifecycle page ([aad6e47](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/aad6e4795245394a98c338088db588e5fc1e6e9a)) by Michael Usachenko
* **architecture:** rewrite the overview, data model, and Orbit CLI pages and restyle the headers ([2dd8309](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2dd8309e5c489a820a79e656b5167953a9cb131d)) by Jean-Gabriel Doyon
* **roadmap:** add the public roadmap content ([b04b53c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b04b53cc13da37d257bf6b1499f6ab3a9b20ad23)) by Michael Angelo Rivera
* **runbooks:** restructure Orbit runbooks into an on-call card ([00f9b1d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/00f9b1d461fa35826b7d9a5263208bd8c7f124ca)) by Bohdan Parkhomchuk
* **self-managed:** fix install facts from field reports ([ece79ab](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ece79ab9db41b6d7eb3ea15bd2c76db02904f762)) by Michael Angelo Rivera
* **testing:** rewrite the end-to-end page and use banner diagrams ([b15bdb5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b15bdb5cce24fa4abef258f057d461a9755a121f)) by Jean-Gabriel Doyon

## [0.159.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.159.0...v0.159.1) (2026-10-26)

### Fixes

* **deps:** move zstd users to 0.14 and document the remaining advisories ([7256202](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7256202e1b881f09b2e37cd2d402af25b7b7d3d3)) by Michael Usachenko

### Other

* **agents:** add skill authoring guidance ([cbe3ab3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cbe3ab30b6ff3590b7464de34534a1b4f473103c)) by Dmitry Gruzd
* **argo:** add human translation MR template ([4996d1f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4996d1f88aa8e55c69f6a9bed36b61a20bfc36ff)) by Jack Cole
* **xtask:** point simulator config headers at cargo synth ([1a147e6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1a147e65c16db8574f636b5ff0133dbf013b637a)) by Dmitry Gruzd

## [0.159.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.158.0...v0.159.0) (2026-10-26)

### Features

* **analytics:** record the client behind each Orbit query ([bbc9c4b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bbc9c4b861f394ea1fd2249b2e397aabb2184b72)) by Jean-Gabriel Doyon
* **metrics:** export oldest SDLC sync time per plan ([26c45da](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/26c45dab89a9c20f2adfb9e9c9f9cf9a9cb52411)) by Bohdan Parkhomchuk
* **migrations:** clone edge tables when edge rows are unchanged ([9097cf4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9097cf4a45b776b8c32a4768b83362e1c894117f)) by Jean-Gabriel Doyon
* **orbit-cli:** add a typed GitLab GraphQL client crate ([bb60db3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bb60db39ecc01aaca56b1c8d2ba08a2e7a59a1b0)) by Michael Angelo Rivera
* **site:** add the roadmap, content, and team tabs to the Orbit site ([0cccf09](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0cccf09625c3414d672844aac98874f5051eaa4e)) by Michael Angelo Rivera
* **site:** deploy the site on every commit to main ([3bfe480](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3bfe480c22a31fcf87a12590e2f0d1d031724bb6)) by Michael Angelo Rivera

### Fixes

* **compiler:** tighten query validation ([19e67ca](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/19e67cae388e1448eaeeb9e8842ff6d24afd0553)) by Michael Usachenko
* **observability:** stop expanded logs from slowing rust indexing ([c43e5ee](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c43e5ee66e0b74578e3a73ab640fa042013db58a)) by Bohdan Parkhomchuk
* **site:** show the GitLab avatar on page author chips ([5b99fa5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5b99fa59e2242a5c6f51dba91a4000d8a0dafa4d)) by Michael Angelo Rivera

### Other

* **architecture:** order the architecture pages in the sidebar ([c5a0844](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c5a08443d262bf860ca56ca6eac236d5ba0e15f1)) by Michael Angelo Rivera
* **architecture:** replace design documents with short contract pages ([44b1f92](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/44b1f92f8c841b8f1c0d99761d706e44e6c1b5d4)) by Michael Angelo Rivera
* **architecture:** write the Querying section and the Orbit Query Engine page ([e0e2530](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e0e2530b9ad98a73c90da498b4a31467ee9046ba)) by Michael Usachenko
* **architecture:** write the SDLC, code indexing, and schema evolution pages ([35377fc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/35377fcccc361749d626ed63b1378fd51e55628f)) by Jean-Gabriel Doyon
* **codeowners:** let the Orbit team approve localization files ([bab54eb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bab54eb183ec1608c962a878b5dccf147cb1445b)) by Michael Angelo Rivera
* rename docs/source to docs/docs-gitlab-com ([cc9db3f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cc9db3f284a73185823b4f6d4f6e05b8cdf84952)) by Michael Angelo Rivera
* run only docs checks on docs-only merge requests ([fb40f50](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fb40f5067fee4572486b950d3204b845d9a1c866)) by Jean-Gabriel Doyon
* **testing:** split the testing strategy into one page for each layer ([04f7988](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/04f79883375936bb9c8fe2cd6b4ca2f1a45a6c8a)) by Michael Angelo Rivera

## [0.158.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.157.0...v0.158.0) (2026-10-25)

### Features

* **site:** publish the engineering pages from a root Bun workspace ([2ba9364](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2ba93646831188fb4b6883ce9dd666e35e700ff0)) by Michael Angelo Rivera

### Fixes

* **ci:** install git before the release job uses it ([db8898d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/db8898de07c43811f7721298356fe1ee1aaceca5)) by Michael Angelo Rivera

## [0.157.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.156.0...v0.157.0) (2026-10-24)

### Features

* **server:** enable gzip and zstd gRPC response compression ([97c7641](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/97c7641dceb3548215fdd11424c60c6245e4f4bc)) by Dmitry Gruzd

### Fixes

* **duo:** load MR review instructions and add project conventions ([55580b9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/55580b9c2f66f671f46f1694df4c5fd7f9587e83)) by Dmitry Gruzd
* **indexer:** redeliver SDLC messages when a ClickHouse circuit is open ([a7b631a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a7b631a4623c585372aef2413ea3e8ffc6fd8650)) by Jean-Gabriel Doyon

### Performance

* **compiler:** seed path proofs from every pinned node ([2537677](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2537677b500a15f2e74da4209fe49be487b3b7a2)) by Michael Usachenko
* **schema:** store null times as the epoch and index every time column ([c19d83e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c19d83e3de639689539588df40e3515bdc896135)) by Michael Usachenko

### Other

* **compiler:** clean up post-lowering phases ([e995a9f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e995a9f5e35a65f66a1226c47111e97b7aa42cda)) by Michael Usachenko
* **compiler:** isolate traversal path bounds ([cedf697](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cedf69737dc07e561c464ede7d1972d2c9ca3b81)) by Michael Usachenko
* **e2e:** dump datalake commit and watermark read timing on failure ([318550c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/318550c38dca32e1454e6cd466c7a48476cdefc4)) by Jean-Gabriel Doyon
* **server:** drop with_compression doc comment ([8733d67](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8733d67da22e3caba60565653f8cc58d02df354b)) by Dmitry Gruzd

## [0.156.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.155.0...v0.156.0) (2026-10-24)

### Features

* **analytics:** follow the GitLab product usage data setting ([b7133c2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b7133c2afecd3552520b816d451b1e9738b86fde)) by Jean-Gabriel Doyon
* **server:** count items for up to 100 paths in one call ([863136c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/863136c48b7ed50432a8c6805f22fef948edb2cd)) by Michael Angelo Rivera

### Performance

* **compiler:** pin both ends of a code-graph hop to the query's project ([1e5e5bb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1e5e5bb2bb22b4f4467aff198285718fc1ac2033)) by Michael Angelo Rivera
* **schema:** add skip indexes on seven measured filter columns ([e38db98](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e38db98882c1966a83560c66c104e391f5548455)) by Michael Usachenko

### Other

* **e2e:** add a GitLab 19.4 lane ([3697b49](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3697b49bb41c32fb18809c35377bc2fda2ac4c52)) by Jean-Gabriel Doyon
* **e2e:** run GitLab 19.5 suite post-merge ([c904d29](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c904d291549449a05f1fee61aa43adec15416d01)) by Michael Usachenko

## [0.155.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.154.1...v0.155.0) (2026-10-23)

### Features

* **indexer:** count freshness runs and align dashboard tiles with the Orbit SLOs ([67d387b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/67d387b4cf342797ec3346c99776b52bebfd88d2)) by Bohdan Parkhomchuk
* **observability:** log a fixed error_type next to every error_message ([3cce259](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3cce25909b38bf07331367e98e230303ce2b2cc6)) by Bohdan Parkhomchuk
* **orbit-cli:** let skills get fetch any skill the server lists ([b4b0bb3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b4b0bb3c5ee79b52ae5297342090a34b20d074d3)) by Dmitry Gruzd

### Fixes

* **circuit-breaker:** recover a half-open circuit whose probe reports no failure ([6d2b31b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6d2b31bc9ffeb4ba36a256ec723c2a23cd971e10)) by Jean-Gabriel Doyon
* **indexer:** reconcile moved entities on roots with many routes ([d5b94dc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d5b94dcbeb891ebf36c08bd3cdceb6d13892598e)) by Michael Angelo Rivera
* **indexer:** stop dispatcher startup when refreshable views fail to replace ([ccd9a24](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ccd9a2401cc8a9f6dfcb3dc384b4ed598825ebb4)) by Jean-Gabriel Doyon

### Performance

* **clickhouse:** add cache session settings for reader queries ([cc2aa9b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cc2aa9b3ce75921ffb15986ccfbe781d240e1b5e)) by Michael Angelo Rivera
* **compiler:** apply path bounds at every read and let the planner own authorization reads ([6ecf64f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6ecf64f025d7bd59b597bf9fccb5830fdcd656ae)) by Michael Usachenko
* **http:** enable response compression on gitlab-client and orbit-cli ([1a0b9fb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1a0b9fbbf4dda767865b6afe942a429042dd07f8)) by Dmitry Gruzd

### Other

* **config:** drop the unused on-disk config/default.yaml layer ([d95b9c1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d95b9c19394b90bec9b3d536488e7d1ce837da22)) by Luke Hollinda
* document plaintext grpc mode for service mesh ([a1cfcb5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a1cfcb510f1b77e22a9aa798216819ecc5b59fe5)) by Bohdan Parkhomchuk
* **e2e:** expect the compile-time refusal of a Reporter vulnerability count ([e79d857](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e79d8575a35d727481d7566302de63a8c82e4f92)) by Jean-Gabriel Doyon
* **fuzz:** run the Bolero targets on MRs and a daily deep schedule ([5e37f96](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5e37f962cbf0661b3219db6aee1015e35d2cfdb7)) by Aaron Algutifan
* **image:** bump ubi and always install the freshest CA bundle ([e7eaec9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e7eaec984bd0d09f1a81f7e49d5691d8de6dc473)) by Bohdan Parkhomchuk
* keep code MRs out of docs/ ([2b8c408](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2b8c4085e4498b20e590432677a535c5aadd036d)) by Michael Angelo Rivera
* **orbit-cli:** say where glab --yes goes ([718ba97](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/718ba973f2b9e4c1246288122208ca8f2aa5ca10)) by Dmitry Gruzd
* use orbit chart names in self-managed setup ([b67c9eb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b67c9eb70a75c902564c016f7cc8738248963fc0)) by Bohdan Parkhomchuk

## [0.154.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.154.0...v0.154.1) (2026-10-22)

### Fixes

* **compiler:** explain a failed oneOf with its schema description ([701cc5d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/701cc5debe7b38f3484d6b43f42ab528f2cbcfae)) by ANBUCHELVAN GANESAN CSE
* **indexer:** complete a plan whose source table does not exist ([fc46ccf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fc46ccf750a5c8d0ac4c7cf7e52de353fb99781c)) by Michael Angelo Rivera
* **indexer:** log a missing change-detection source table as a warning ([afc20b3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/afc20b3089139109cb336ecb09aebe91ec783376)) by Michael Angelo Rivera

### Performance

* **compiler:** scope the authorization join by the node's resolved prefix ([0e7479b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0e7479b514283e5694d3928bfe1de72ae9e6c58d)) by Michael Usachenko

### Other

* **code-graph:** remove [secure]-runner benchmarks ([0e90ac6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0e90ac667f1c989fcd549026c06b3ea9756ecb51)) by Michael Usachenko
* **e2e:** run the e2e suites against released GitLab versions ([2300ba3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2300ba3ca2d5a7922fc2175a9d16764e8fe8c7cc)) by Jean-Gabriel Doyon

## [0.154.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.153.0...v0.154.0) (2026-10-22)

### Features

* **dashboards:** indexer at a glance overview ([5f7a593](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5f7a5935c0ea78bc6008d8831d2a3f3fa65faee4)) by Bohdan Parkhomchuk

## [0.153.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.152.0...v0.153.0) (2026-10-22)

### Features

* **named-queries:** add context_for_issue, context_for_review, and context_for_job ([8013854](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8013854530fe780eab83f158d267a25cb3f10e6c)) by Aaron Algutifan
* **orbit-cli:** index with the incremental engine ([25d825d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/25d825db5355359e1606f2bc503426dd92fa50fc)) by Aaron Algutifan

### Fixes

* **code-graph-incremental:** leave class members out of the names a package shares ([eb5a9c8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/eb5a9c811c2373ba3a2f4ab340fd6a57d2a9389c)) by Aaron Algutifan
* **indexer:** count only top-level groups as enabled roots ([056c136](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/056c136cb1426a1d29c998f50e34dc2774694c71)) by Bohdan Parkhomchuk
* **indexer:** write tombstones with unchanged columns and drop the planner's tombstone guard ([352f83a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/352f83a24bd314bb114ac9e72f5f18dc66294b47)) by Michael Usachenko

### Performance

* **compiler:** bound unfiltered FK endpoints by the keys their holder reached ([cad715a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cad715abe45f7376f81b7868b76977b6f28956ed)) by Jean-Gabriel Doyon

### Other

* update docs review app URL for Cloudflare Workers ([ecbd716](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ecbd716fee180f39a55757ddf6c5176bf56b77e8)) by Marcel Amirault

## [0.152.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.151.1...v0.152.0) (2026-10-21)

### Features

* **cli:** send CLI version, OS, and arch on every CLI event ([538f543](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/538f5433680ecc7f553fe22d23d6ef3c43fad258)) by Jean-Gabriel Doyon
* **indexer:** record how far indexed SDLC data trails the datalake ([d92a6fa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d92a6fad0e3be71507224f9cae32f198094aeb2d)) by Bohdan Parkhomchuk

### Fixes

* **indexer:** bound the merge request extract to the page keys ([794366f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/794366f88cbecf3aa3ae375d6281c8119406532c)) by Jean-Gabriel Doyon

## [0.151.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.151.0...v0.151.1) (2026-10-21)

### Fixes

* **observability:** separate caller errors from server errors in query metrics ([d952d6e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d952d6e592eaa79bf2dda212e0c7a0d6762b18b2)) by Bohdan Parkhomchuk
* **utils:** map Windows absolute symlink targets in vfs Directory ([06e6db0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/06e6db0b6bf5375ce2f8f67141cb1c9d81a28afe)) by Dmitry Gruzd

### Other

* **adr:** add ADR 021 for entity context expansion in the context endpoint ([0bbcabf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0bbcabf44f9ba2522d067519e7b1a7b3f1ecf45f)) by Dmitry Gruzd
* **e2e:** run HA suite in post-merge pipeline ([2d3b0d9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2d3b0d983f7781a50daf6190e8e11d62fbab017e)) by Michael Usachenko

## [0.151.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.150.0...v0.151.0) (2026-10-21)

### Features

* **gql:** replace cursor pagination with openCypher SKIP/LIMIT ([3d99972](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3d9997208eae8dbda4ad18eb0477592fefb71ec3)) by Aaron Algutifan

### Fixes

* **code-graph-incremental:** link Go calls into other packages through go.mod ([9c5089b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9c5089ba4db864f99dd39a00a2d15aacf358008e)) by Aaron Algutifan
* **query:** close outstanding test coverage and perf gaps left by planner changes ([5847b2f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5847b2fc5bb56d06592c1de57f9d848f732914ac)) by Michael Usachenko

### Other

* **deps:** bump rustls-webpki and webpki-roots for the emSign root advisories ([be410ff](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/be410ff19626330b8c6b7a0d10fb10442a651a1c)) by Michael Usachenko

## [0.150.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.149.0...v0.150.0) (2026-10-20)

### Features

* **code-graph-incremental:** export the rows of chosen trees only ([1450229](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/14502296674340347b7328ea564ba30141619a3d)) by Aaron Algutifan
* **observability:** log field registry with safe and expanded macros ([8303d58](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8303d583d053a45dd8c9a477f36ec9a161301042)) by Bohdan Parkhomchuk
* **observability:** log safety rules and advisory CI job ([767be6e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/767be6e2848deb08410a58690c134c2e2d8ed9cc)) by Bohdan Parkhomchuk
* **observability:** name every log field from the registry ([d72a528](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d72a52854ea1ad77adee7bcfd3eb3cf68cfa262e)) by Bohdan Parkhomchuk
* **observability:** propagate spans and tenant fields to every unit of work ([3f0f9a2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3f0f9a25c3762e89a1550c17953f918b23cc619a)) by Bohdan Parkhomchuk

### Fixes

* **code-graph-incremental:** resolve nested member writes through their field ([1dee09d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1dee09dcf4e31d4ff1e34c932e249c43a7b138a6)) by Aaron Algutifan

### Performance

* **compiler:** unify traversal relation planning ([0af1f1e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0af1f1e5bf1d52351b9ebdbdf6c8ac294d89f7cd)) by Michael Usachenko

### Other

* **code-graph:** retire root fixture directory ([521c1af](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/521c1af52b549e47c2dfbed8785e1ceb86a7c8ad)) by Michael Usachenko
* **self-managed:** use the CNG gitlab-siphon-tables image ([51e55d7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/51e55d79859e85b475699303073d768340caa805)) by Clemens Beck
* type-check the orbit CLI for Windows on Rust changes ([c5b36dd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c5b36ddd78b0ada66be1414770e91cab52c913bf)) by Dmitry Gruzd
* validate GitLab configuration before commit ([e52aa66](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e52aa662ec51db5716159b777d531c11b7421e06)) by michaelusa

## [0.149.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.148.0...v0.149.0) (2026-10-19)

### Features

* **indexer:** ship production insert settings as Orbit defaults ([ce697aa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ce697aa0975fef16879f0fe452f4c1470cfcff6a)) by Michael Angelo Rivera
* **indexer:** take the repository storage from the code indexing task ([6f09df1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6f09df1cb83c7b0ba7900047dc87f0f2a701e198)) by Dmitry Gruzd

### Fixes

* **code-graph-incremental:** link calls in expressions ([2a5e397](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2a5e39788eded88c1f84c064a741856f4deb8307)) by Michael Angelo Rivera
* **code-graph-incremental:** link calls to the right member ([5021d86](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5021d8651c10e046824388ae35dd3985f5d61dcb)) by Michael Angelo Rivera
* **integration-tests:** add missing repository_storage and clear narration lint ([d5211f1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d5211f1011f75a6f5f6dfce8c3b9083ef9168ca9)) by Dmitry Gruzd
* **orbit-cli:** say 'timed out' and include the cause in request failures ([b32ce1f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b32ce1fa46d5c79f9b26038f79a5abe006d5bd82)) by Dmitry Gruzd
* **utils:** build safe_fs and vfs scratch on Windows ([f7b238a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f7b238a6a8843ea25df344677bce4c91f5208003)) by Dmitry Gruzd

### Other

* **integration:** speed up test-container integration tests by up to 7.1x ([41303ed](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/41303ed3eb70d526064499f71f931e1435e08b7c)) by Michael Usachenko
* **nats:** replace fixed startup delays ([0598f11](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0598f11d6dce382180dc6b4ab50b22a0a4e15819)) by Michael Usachenko

## [0.148.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.147.0...v0.148.0) (2026-10-18)

### Features

* **grpc:** cap the total size of chunked query results ([d8ebeca](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d8ebecae4559dbc1c0535f16bcf1eca805856473)) by Michael Angelo Rivera
* **observability:** expanded logs policy with request tenant context ([8a56562](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8a56562b0ef19b0f318720aeaadc49a8f90a8491)) by Bohdan Parkhomchuk

### Other

* **query:** add the prod performance query corpus ([1c2e603](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1c2e603bae02ff0f42c3e781b921d36cda38e503)) by Jean-Gabriel Doyon
* **schema:** bump schema to 109 to force a full backfill ([9db32c2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9db32c235440e5d3d0212830f4de1134e52498de)) by Jean-Gabriel Doyon

## [0.147.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.146.0...v0.147.0) (2026-10-17)

### Features

* **grpc:** send query results in chunks when the client asks ([0b40f46](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0b40f4643c96004aaf136d2bdd4a58143b231d4b)) by Michael Angelo Rivera
* **query:** let named queries set ClickHouse settings ([c8757e3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c8757e3558fd5b480762c2e5d6015d083b201275)) by Jean-Gabriel Doyon

### Fixes

* **deps:** update duckdb to v1.10506.1 ([6fb34b7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6fb34b7556fa837f4976b521eeb6d17bf1aa38d8)) by Aaron Algutifan
* **ontology:** require node redaction configuration ([a61e06c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a61e06c0c3790ee987ed3286923715dce7d0eddb)) by Michael Usachenko
* **query:** lower the cache TTL to 10 s and skip the cache for id-pinned lookups ([9fe810a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9fe810a7510817c809b49320ab4ce9f19d4582f0)) by Michael Angelo Rivera
* **query:** validate redaction result metadata ([72fe76f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/72fe76f3585ab2997d00ea0d18a9d25d10a45b6a)) by Michael Usachenko

### Performance

* **clickhouse-client:** skip the text index dictionary scan for affix filters ([5716ce8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5716ce80f18a101068e204af1b0a8effb6cc1577)) by michaelangeloio
* **query:** cache repeated graph and status queries for 60 s ([ddba03c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ddba03c93a58a2ad66c4d2d61fbe9368061cc6c7)) by Michael Angelo Rivera
* **query:** let string equality use lowercase text indexes ([a4e7e58](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a4e7e58eadd5a006c61e1ef049a687c701c1d787)) by Jean-Gabriel Doyon
* **query:** narrow the authorization join from a keyed edge ([22a7600](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/22a7600bb8960b4ecfb498e844a4ec85caafb850)) by Jean-Gabriel Doyon
* **query:** prune empty neighbor arms and hydrate neighbors by edge path ([3d42cee](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3d42cee0daad38102340f97fc9e729aad5c14946)) by Jean-Gabriel Doyon

### Other

* dead code elimination ([9f9ee01](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9f9ee0154f3580ff9bf7b6b82ca78068efa563d7)) by Michael Usachenko
* **e2e:** auto-bump siphon, gitlab, and gkg pins to current ([543b703](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/543b703c27323d71d31d8ee90cc85e566ad6394e)) by Orbit Automation Bot
* **indexer:** insert each code job's rows directly and checkpoint after they land ([e1a5482](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e1a54820568982e9acfa3cb852ecbfb783b2d3b0)) by Michael Angelo Rivera
* **named-queries:** preserve request behavior coverage ([40e734f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/40e734fecac22bb44b2dd6284e169da8734d4618)) by Michael Usachenko
* **query:** move hydration and denormalization tests to YAML scenarios ([bdb588e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bdb588e376c4adcacad29d72ac3659aa73a523c6)) by Aaron Algutifan
* **query:** run the query corpus as GQL ([62ba657](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/62ba6574ae925b00c95647cf2fc7a794c423e4e6)) by Michael Angelo Rivera

## [0.146.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.145.0...v0.146.0) (2026-10-16)

### Features

* **indexer:** lease archive downloads per Gitaly storage across pods ([e1a4eca](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e1a4eca3822701c3ba3b78364274f3cc6d353b4e)) by Dmitry Gruzd
* **lint:** block commits that add or change comments until acknowledged ([bddd554](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bddd5542f444919528eec73f57744ab08b468015)) by Dmitry Gruzd

### Fixes

* **cli:** orbit setup skill picker fetch and glab wrapper handling ([519fc55](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/519fc5541b0df46d59688ef8da8c95ce2ae1f092)) by Dmitry Gruzd
* **compiler:** restrict aggregate functions to scalar properties ([c923e1f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c923e1f413382f4a0042a8c67c9373bb043c5f85)) by Aaron Algutifan
* **indexer:** match the storage lease to the new lock acquire result ([9d8ffa7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9d8ffa774d562c2ee2acaf3517cd6258f11802d3)) by Dmitry Gruzd

### Performance

* **query:** keep the fused neighbors scan for multi-id centers ([acd3e9c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/acd3e9c405634ce0c54e8369134117f083cb49a3)) by Jean-Gabriel Doyon
* **query:** pin node ids written as WHERE filters ([d52e8ff](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d52e8ff47c3c3a660cca556377b3597ab9a5c114)) by Jean-Gabriel Doyon
* **query:** use text indexes for equality and turn statistics off ([b48be6e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b48be6ec99f0aed54344d4c72b21d8a6c8e0b58d)) by Michael Angelo Rivera

### Other

* **ci:** run ClickHouse tests on 26.6 to match production ([d4ddd69](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d4ddd6933a9b3f9e692cbf4b220576dd501bfeec)) by Jean-Gabriel Doyon
* **deps:** bump gitlab-xtasks to v1.6.1 ([86d9047](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/86d90477dbd6085812b4d2af249764d2a2fb2e97)) by Dmitry Gruzd
* require ClickHouse 26.4 for Orbit ([e2b832f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e2b832f5e0df56afe43a489e7ce6643a3ba061cb)) by Michael Angelo Rivera

## [0.145.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.144.0...v0.145.0) (2026-10-16)

### Features

* **dev:** declare Caproni edit-mode reloaders for Orbit ([60698dd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/60698ddedb62a341bd7587952c3e4d6eb01f8a29)) by Elliot Forbes
* **dev:** derive the native dev environment from the Caproni cluster ([befa5ad](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/befa5ad45064caa43d73173fc8c174cdcea4ee84)) by Elliot Forbes
* **indexer:** route edge variants by ontology ([2a4ec27](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2a4ec27489b49e6519793a5e10b141d148e721f5)) by Michael Usachenko
* **observability:** add query latency buckets and successful-query latency panels ([02eee65](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/02eee65653b85171fc932c1868e2075d357b4e4d)) by Bohdan Parkhomchuk
* **ontology:** add AgentSession node and CREATED_MR edge ([33f27bb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/33f27bb418b42e6c7f94f952ed75bbc636dbbdc6)) by Dmitry Gruzd

### Fixes

* **code-graph-incremental:** link calls in loop bodies and after C# receivers ([00db85f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/00db85fbbd825c2f01987515a124907d5802e451)) by Michael Angelo Rivera
* **code-graph-incremental:** remove the remaining quadratic blowups ([3e0b7dc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3e0b7dc7e92e2a303fb65e2e82fb66766a48c757)) by Michael Angelo Rivera
* **code-graph-incremental:** restore wrong or missing graph rows from the linking changes ([045848d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/045848deb897bff661c74c0c14825c9c885f22df)) by Michael Angelo Rivera
* **indexer:** close the indexer gaps found by the code-graph crash work ([427cc89](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/427cc896dee68389819f677e62f4151de2f7807c)) by Michael Angelo Rivera
* **indexer:** page SDLC cursor on DateTime64 and order AgentSession by its sort key ([ecde0b5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ecde0b5ce0f6e67de2292c76e0c72d98037d9fa7)) by Dmitry Gruzd
* **indexer:** wait for the natural flush and defer a delivery that finds the project lock held ([7fd3c7d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7fd3c7d5d686a8be984d8b56fb83ed180210aee7)) by Michael Angelo Rivera

### Performance

* **code-graph-incremental:** keep deeply nested code linear and bound the file-limit dedupe ([162d0c5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/162d0c539f4934394465b54aec4e2582187af974)) by Michael Angelo Rivera
* **compiler:** filter each neighbors arm by its own relationship kinds ([7c238d6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7c238d6208af4c67fa4bff176a2f6e178999507b)) by Jean-Gabriel Doyon
* **schema:** drop auto column statistics from graph tables ([33ab2e0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/33ab2e0e5b45bc274114b79841c633cf1708326b)) by Jean-Gabriel Doyon

### Other

* **codeowners:** let the Orbit team approve docs lint config ([0535fb4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0535fb4b21ea9cebce2bbbe85955abdce2ad2c5a)) by michaelangeloio
* **docs:** isolate advisory upstream Hugo build ([8e0fb81](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8e0fb81480fa63437ebff23e47352bac4bcac778)) by Michael Usachenko
* move local development to Caproni and remove GDK ([a311502](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a31150201a669db9416ca139e7bbf5b8b52a12d8)) by Elliot Forbes
* note chart 3.0.0 minimum for 0.143.0 ([f3c6c88](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f3c6c880574cbdc82548b5d7a848a835d03d3441)) by Bohdan Parkhomchuk
* **query:** cover all production edge routes ([0ee7667](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0ee766713a4215a38b6610d0ed017955027c8d84)) by Michael Usachenko
* **query:** harden production route fixtures ([a17aef2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a17aef236569304b17698c6b363808eace54bcb9)) by michaelusa
* **query:** harden YAML scenarios and remove legacy Rust duplicates ([013ffdc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/013ffdcea0e5eacfb0084158c31d89a6c52e39f7)) by Michael Usachenko
* run every code-graph-incremental integration test target in the unit-test job ([65e9001](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/65e9001b91c235045b9ee17030df021dd44b6587)) by Michael Angelo Rivera

## [0.144.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.143.0...v0.144.0) (2026-10-15)

### Features

* **cli:** install one orbit skill as a wrapper or the full tree ([e4552d9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e4552d9cc6ad8e8d888b84e037743b7c4fc19059)) by Dmitry Gruzd
* **named-queries:** add expand_merge_request and expand_work_item ([f255a71](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f255a71c33c0e6730bf89c77fa0481160f5e632b)) by Dmitry Gruzd

### Fixes

* **indexer:** retry 429/502/503/504 archive errors instead of marking repos empty ([345c97c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/345c97cdb9bfb13574c98aa5ec67e24144139ad9)) by Dmitry Gruzd

### Other

* **billing:** add ADR 020 for SOX scoping of billing emission ([24fa08c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/24fa08cfda6c96f7182a0126506463e854f07d72)) by Sharmad Nachnolkar
* **indexer:** deny clippy panic lints on the data path ([54da1a9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/54da1a9856b6545461d46f825a4552c607fa60a3)) by Dmitry Gruzd

## [0.143.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.142.0...v0.143.0) (2026-10-15)

### ⚠ BREAKING CHANGES

* **probes:** Orbit no longer serves the legacy `/live` and `/ready` probe endpoints. Deployments with the Orbit Helm chart need chart 3.0.0 or later.

### Features

* remove plaintext live and ready probes ([afd6c51](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/afd6c51c298031d3c6b6eaa4e9b1b5b53cc98565)) by Bohdan Parkhomchuk
* **storage:** add variant routing and backend planning ([bdc13fc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bdc13fc900500697bac32b27a9baccd3814e8cac)) by Michael Usachenko

### Fixes

* **ci:** add the blank lines that the YAML lint needs to the package-file fixture ([1b939ad](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1b939ad1aeaa15f841e419b2f07b7dec15dd9439)) by michaelangeloio
* **ci:** match the new orbit grep output in the local CLI smoke test ([9871b09](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9871b094547a9c2235e99a49f433bf61e5055705)) by michaelangeloio
* **code-graph-incremental:** stop crash inputs from taking down the code indexer ([bd8d5b8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bd8d5b892c905b0098f9a45d9e91cdd27e8d1d70)) by Michael Angelo Rivera
* **compiler:** balance auth paths and enable package-file FK ([8897b94](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8897b94c8360679d3212e6b7803a8756c89995a6)) by Michael Usachenko

### Performance

* **build:** cut cold dev builds and unit-test rebuilds ([99885eb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/99885eb58d8d9f97f7a845d1300df08f16c2b26c)) by Michael Angelo Rivera

### Other

* **linting:** lint the layout of the YAML test suites ([a304ef8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a304ef820bbe9286cc7c3ff5a69f4cc7843d41e9)) by Michael Angelo Rivera
* **named-queries:** drop the hardcoded named query count test ([c2f7c35](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c2f7c355e3f4cfc3f186017b59fdb6ba63d3fc90)) by Aaron Algutifan
* **orbit-perf:** stop the load test from sending production analytics ([12ccdb2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/12ccdb24bc4ec07afd222e64434e062da595168c)) by Michael Angelo Rivera

## [0.142.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.141.0...v0.142.0) (2026-10-14)

### Features

* **catalog:** describe variant routes and derived layouts ([f2c7470](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f2c7470646e9b7589b4eda4fae4a718b48b99d2a)) by Michael Usachenko
* **cli:** resolve skills credentials with the [secure] chain ([941f95f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/941f95f415a34a0a655fc2d8e3e1c511ca93d290)) by Dmitry Gruzd
* **compiler:** support NOT predicates in GQL and the JSON DSL ([188e2dc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/188e2dc5f685a7eab91759e65036b7859d2ab6c5)) by Michael Angelo Rivera
* **local:** isolate revision databases from the manifest ([78f800e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/78f800efe2a4ed5bf33aa74b694ca70f5d289c04)) by Michael Usachenko
* **query:** support type(r) for relationship variables in GQL ([64e3c33](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/64e3c332af782680a8743989d6f555a5e731d46d)) by Michael Angelo Rivera

### Fixes

* **compiler:** preserve query semantics ([6ca3acb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6ca3acbc90a08e18858e6f463437b1d73ef9d007)) by Michael Usachenko
* **compiler:** verify role-scoped query paths ([781a3dd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/781a3dd860c370c8f929f6167fc5e285e4cc4f19)) by Michael Usachenko
* **deps:** bump rustls to 0.23.46 for RUSTSEC-2026-0346 to 0349 ([40770a5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/40770a5e5c99a1df54839041fe315f643b733cc1)) by Dmitry Gruzd
* **indexer:** count only parsed files in incremental language timings ([6f23a8b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6f23a8b583c044bb92828ac58b03d129fbb6b4b7)) by Dmitry Gruzd

### Other

* drop obsolete skip-ci merge ref caveat from agent guidance ([fde5a49](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fde5a4901fcbce65de048c2f099c3fe8f17dfeda)) by Dmitry Gruzd
* only include docs review app jobs in canonical pipelines ([9d9f167](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9d9f167af6961bb05b3933b6b386a6b01db006ce)) by Marcel Amirault
* **resilience:** move circuit breakers into the ClickHouse and GitLab clients ([27aa74b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/27aa74b91b2dfd7254280fe86f19da098b98c45d)) by Jean-Gabriel Doyon
* **runbook:** add emergency code-indexing pause ([787cd26](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/787cd26f3eabc5ea524a7ef9821bfdb58b3e179e)) by Dmitry Gruzd

## [0.141.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.140.0...v0.141.0) (2026-10-13)

### Features

* **indexer:** enable VFS incremental indexing behind a feature flag ([86e8075](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/86e8075bf03afdb756402ce8feb7f33078f40471)) by Michael Usachenko
* **indexer:** report file and language timings from the incremental engine ([344e449](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/344e4490a9dec570414587f190d0aec4d887a977)) by Michael Angelo Rivera

### Fixes

* **code-graph-incremental:** bring flag-on code indexing to legacy parity ([2bf3272](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2bf3272e0dcece1d2de660e73b6d3b57b99cef45)) by Michael Angelo Rivera
* **code-graph-incremental:** consume repositories through VFS ([41bb14c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/41bb14c71e0e5c55ba73c6f0a5797deec70945a4)) by Michael Usachenko
* **code-graph-incremental:** list non-UTF-8 archive paths and leave the run budget to the caller ([108aa2c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/108aa2c311d461f07e996bb9d8a2e36772208f2a)) by Michael Angelo Rivera
* **code-graph-incremental:** name the root Directory "." in the export ([bcacf08](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bcacf08e626e748eec8ea98a65ca5ece57adacfa)) by Dmitry Gruzd
* **code-graph-incremental:** take node lines from the rewrite target and export the root dir ([ba1451b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ba1451b2fda8be4a02b1eadc79b549da7085cdbb)) by Michael Angelo Rivera
* **code-graph:** bind the bare identifier for C/C++ declarators ([1d27dad](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1d27dadf94fcffefa73cc24425c03344dc1f1fcc)) by ANBUCHELVAN GANESAN CSE
* **compiler:** preserve branch joins and bound cross-node predicates ([7073679](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/70736793243739c14f27091d50aa7b1a84646c67)) by Michael Usachenko
* **query:** stop GQL lowering at the node and column caps ([0ced506](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0ced506cda885e1d2747d2d3ac2d03a7f398e54f)) by Aaron Algutifan

### Performance

* **orbit-server:** move build.rs validations into tests ([d49a700](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d49a7006e1b2d6d9ce958a7c84079c769a87078d)) by Dmitry Gruzd

### Other

* **deps:** bump quinn-proto to 0.11.19 for RUSTSEC-2026-0338 to 0342 ([df076ef](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/df076ef7a9008b156030553b23bbf1b051cdbc0d)) by michaelangeloio
* skip local-cli linux jobs on scheduled pipelines ([bbd2286](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bbd22868a9463d704d43eb76b27b42a419e9cdc5)) by Dmitry Gruzd
* update undici from 6.24.1 to 6.29.0 ([5cf1ba9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5cf1ba9d7a82ffa30ed6a5ef8bc3bd760e02aeb9)) by GitLab Dependency Management

## [0.140.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.139.0...v0.140.0) (2026-10-12)

### Features

* **cli:** make orbit grep ripgrep with the graph on top ([4f8831b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4f8831bf7cd2f150affc9f74565747860d3cd377)) by Aaron Algutifan
* **cli:** show graph-status as a terminal summary ([cbeafba](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cbeafba218c0bd16d8789730b38539a878f96b7d)) by Jean-Gabriel Doyon
* **code-graph-incremental:** configure standard library providers ([c246542](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c246542db12d6bd3dabf456e897dd28dccbe2369)) by Michael Usachenko
* **code-graph-incremental:** extend Ruby and Rails language rules ([d44f826](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d44f8269fea1ae243393da5b42892f034e86d890)) by Michael Usachenko
* **ontology:** check the redaction config against a Rails contract snapshot ([7788f64](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7788f64fa3ccebedf5706aee89d7721f9ffb3fb2)) by Michael Angelo Rivera
* **ontology:** hide traversal_path from clients with a hidden field flag ([b943d71](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b943d717f6c3fa7191813e6fa30d7c2710568ad1)) by Michael Angelo Rivera
* **query:** rename the internal column prefix to _orbit_ and reserve it ([366e338](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/366e3382f343fa457f4d0531ae704635f52c3c8a)) by Michael Angelo Rivera
* **response:** encode llm query results as TOON and remove GOON ([404d34a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/404d34ab0008d918c145a09bfa98638004479275)) by Aaron Algutifan
* **server:** return the last completed time from indexing status ([147ae11](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/147ae115f45cf6dfdb54d935b4bffb1611518165)) by Jean-Gabriel Doyon
* **testkit:** support per-scenario ontology overlays ([190c32d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/190c32d79d7e5218177245bae8a52d69ecb1a7fe)) by michaelusa
* **utils:** add VFS sources and safe filesystem access ([f05c2da](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f05c2dad2951a8af40f4a2b3d15a33afd89dca31)) by Michael Usachenko

### Fixes

* **ci:** stop pinned-version-check failing with no merge base ([c05a40d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c05a40ddd285aad4eb9dc8445145d2800544d24e)) by José M. Requena Plens
* **cli:** build Linux glibc binaries against glibc 2.28 ([b746d66](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b746d66b1cc10dd59f7fc57c69b36be9344e9511)) by Michael Angelo Rivera
* **code-graph-incremental:** preserve import identities and incremental targets ([30e882e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/30e882e49211200c8d638cc7f21fc2035e993f2d)) by Michael Usachenko
* **code-graph-incremental:** preserve snapshot node identities ([06335b0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/06335b006dfb9c3b8fca16f5b8167cf2aefecd95)) by michaelusa
* **code-graph-incremental:** resolve exports, aliases, and constrained calls ([b865fa7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b865fa7b032e2b950787fd5b2251bb9a2127b44b)) by Michael Usachenko
* **compiler:** preserve empty membership filters ([1ef4226](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1ef42269c25c61adb4da2c601bf203a6cfcf1ab6)) by Michael Usachenko
* **deps:** remove proc-macro future incompatibility ([5d0b9b8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5d0b9b801e9e4058a70c6d3d311d5c85db56eace)) by Michael Usachenko
* **duckdb-client:** statically link DuckDB json and disable extension autoload ([3667b21](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3667b21e8eabd1b55b532d290190fd80c9570f6e)) by Dmitry Gruzd
* **query:** keep hydrated number properties typed ([11ab4b8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/11ab4b83697886c8f754390e1165582bb668776e)) by Aaron Algutifan
* **query:** keep the GQL cursor hash on the server path ([66e45c5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/66e45c54b6cba2d02a1975089bc178105ce25cbd)) by Michael Angelo Rivera
* **query:** make agent query errors actionable ([6a3de98](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6a3de980098d405644df638d51cd494b9b9c27f4)) by Michael Angelo Rivera
* **response:** stop truncating TOON query results ([d7f3559](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d7f355925bdeb0a55d7c605d695cd7601c80dc43)) by Aaron Algutifan
* **server:** skip the query cache for item counts ([caa6f4b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/caa6f4bc8ec24a568b160831314d9c23bfd45a3b)) by Jean-Gabriel Doyon

### Performance

* **ci:** cache cargo downloads between jobs ([5212a9d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5212a9daed8f09b9517e23cf17ff18d4da5ffe3b)) by Dmitry Gruzd
* **code-graph-incremental:** separate tree storage and traversal with compact nodes ([4d7a6f7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4d7a6f780b342097ae2df6b01279442db02d80c5)) by Michael Usachenko
* **indexing:** content-addressed virtual filesystem for code indexing ([e8760a6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e8760a64618d0c1ac27f316e094ee08ee3e30295)) by Michael Usachenko
* **orbit-perf:** cut load test noise ([739caf5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/739caf5b6c1618b2e2053200974c8af1edcd47ee)) by Vishal Patel

### Other

* add the Orbit testing strategy design doc ([8201b5b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8201b5b83c26ec17300353dee876b9ba5796de6e)) by Michael Angelo Rivera
* **agents:** amend instead of pushing a commit to trigger CI ([e67f5be](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e67f5befea7de6548acf044c389b8439f6dceaa5)) by Dmitry Gruzd
* **catalog:** centralize existing backend storage definitions ([4aa0358](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4aa03586ccf6e77a4deb3e40ba6e794bb5ae8597)) by Michael Usachenko
* **ci:** group scripts by role and remove dead files ([5aeca77](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5aeca7771c509d17fbc3ab29e7763e4b74ff82f8)) by Michael Angelo Rivera
* **dashboards:** rename the GKG dashboards to Orbit ([b3252f9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b3252f9b396abe54e429cba309fa8c60d87c8d31)) by Michael Angelo Rivera
* disable rustup auto-install under sccache ([bc0c3d3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bc0c3d33fbcadaf278937f1a07640731af602bb0)) by Dmitry Gruzd
* **e2e:** auto-bump siphon, gitlab, and gkg pins to current ([ed0f6b7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ed0f6b7d90999c817ebd62be95b208d969bd3ada)) by Orbit automation bot
* **e2e:** auto-bump siphon, gitlab, and gkg pins to current ([71c9e63](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/71c9e63c61aef35a32afff32aed3ac2bbb064d2d)) by Orbit automation bot
* **e2e:** deploy the amd64 image so e2e skips the arm64 wait ([e169b15](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e169b15908f6bb303fc3de6a3b0ac8bb07597ca0)) by Dmitry Gruzd
* fetch docs review app tokens from group secrets ([3d7e632](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3d7e6322c47b3744f543fb80cfa7b9dfd8f12260)) by Marcel Amirault
* fix bot MR image pulls and trim pipeline waste ([25c00ef](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/25c00efc4b47df40a8bb92ccf72fef78d3e7079c)) by Dmitry Gruzd
* **query:** document GQL projection aliases and sharpen selectivity errors ([9f135c6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9f135c6f1f484039031894c102ceaa33f0a4feaf)) by Dmitry Gruzd
* **readme:** rewrite the README and catch broken doc links in CI ([1d02b08](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1d02b089d6fffa90e0b20abd0dd4ceef08911a0b)) by Michael Angelo Rivera

## [0.139.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.138.0...v0.139.0) (2026-10-08)

### Features

* **billing:** add Orbit version to billing event metadata ([2f2cf47](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2f2cf47959127085a34643b5322fe0c6f5d74868)) by Sharmad Nachnolkar
* **billing:** drain the billing tracker on server shutdown ([6e7f483](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6e7f483cba08de6d82c67525dd7b80361196f99e)) by Sharmad Nachnolkar
* **billing:** fail closed on quota check errors ([ffca7f7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ffca7f7c2129f44ca0ac85aa44a2c568add2dc1f)) by Sharmad Nachnolkar
* **code-graph-incremental:** track local callable value flow ([761cc61](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/761cc61b5962b18f6d479489edcccea82fbe9967)) by Michael Usachenko
* inline graph relationships and clearer GQL errors for the Duo Orbit agent ([dd19cef](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dd19cef93ccd40771d67309fa9a2aa2b262d4a2e)) by Aaron Algutifan
* **orbit-server:** describe Orbit tools by capability ([7eafe3d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7eafe3d2942050c4a486a4daa47ba64296a1fd14)) by Dmitry Gruzd

### Fixes

* **cli:** resolve repository subdirectories and --dir for index and setup ([b3305a2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b3305a20826cc498c9014d06e55542fe0bf8917f)) by Dmitry Gruzd

### Performance

* **code-graph-incremental:** reduce indexing work and compact resolver state ([ba3b4bd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ba3b4bdce396e2af9387ff508593c495ec7dbcf2)) by Michael Usachenko

## [0.138.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.137.1...v0.138.0) (2026-10-07)

### Features

* **cli:** report setup choices in telemetry ([7f67baf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7f67bafb80bd4e33676ac0bfc42a78a6921c6e9c)) by Jean-Gabriel Doyon
* **cli:** tag the coding agent in MCP entries that setup writes ([8f47428](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8f474287129d0007a9f185bfa8de7e72e136d4e9)) by Jean-Gabriel Doyon
* **server:** clickhouse-setup mode applies the setup contract with verified TLS ([497235a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/497235a31a474e0eeda6a2b5f5619b39f28784ac)) by Bohdan Parkhomchuk
* **skills:** add orbit-wrapper skill ([1262ffd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1262ffd1b960e0e151d1dffad40d27e4e41385a7)) by Dmitry Gruzd

### Fixes

* **cli:** guide users when setup or index runs outside a git repository ([04da714](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/04da714c265ab43d3e4582f2484d16642e9e418a)) by Jean-Gabriel Doyon

### Other

* **e2e:** send GQL from every suite and bump e2e images ([6a1eecc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6a1eecc784cfdb363c2071b5fd0f5b74778052f4)) by Michael Angelo Rivera
* **query:** pin non-ASCII case folding and match indexes_used by table ([1f6e583](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1f6e583e5ed1803665d17676678d0712120bcfcd)) by Dmitry Gruzd

## [0.137.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.137.0...v0.137.1) (2026-10-06)

### Fixes

* **billing:** bill a query only after the client receives its result ([2e8ec22](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2e8ec2205036f4a4f9301b15fb9a83c5ddeab5d3)) by Michael Angelo Rivera

### Performance

* **query:** serve string filters from skip indexes and fold ASCII case ([1e3c97a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1e3c97aa69ebe63b35b3a6dedec40b3269058a24)) by Michael Angelo Rivera

### Other

* **compiler:** keep pre-codegen ASTs backend-agnostic and using non-CH generic types ([4998a5c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4998a5c2377097d8b2f0eeb3f9de858db9a0843a)) by Michael Usachenko
* **compiler:** render contains with the token operators and drop the unused LIKE operator ([e571006](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e57100620a9465e83fde7236244d889eedd43fd5)) by Michael Angelo Rivera

## [0.137.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.136.0...v0.137.0) (2026-10-05)

### Features

* **analytics:** send gkg_query_executed for failed queries with an outcome ([3c34779](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3c3477982939002b05dfacf113eba26b23a6ca7b)) by Michael Angelo Rivera
* **billing:** validate billing config in enforced builds ([72e0987](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/72e09870aa669548ad0acc82ce33f1d30a461bdf)) by Sharmad Nachnolkar
* **dashboards:** split query counts into successful and failed ([fb1b000](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fb1b000700c311ef0d7e5606ef0cbca7e65032be)) by Michael Angelo Rivera
* **query:** add a GQL response format for query results ([c3c7440](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c3c7440a27d3cb2c88e8c61978313ec111ad2b84)) by Aaron Algutifan
* **skills:** serve the Orbit skill for the caller query mode ([974d612](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/974d61207e3b05cdcf3220507f6b010b2208227a)) by Aaron Algutifan

### Fixes

* **analytics:** flush analytics events on a timer and at shutdown ([992b3e8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/992b3e8ecce40e28ca446ac0184205b0decffb06)) by Michael Angelo Rivera
* **build:** pin mise clickhouse to full 26.3.41.4-lts ([0da3f59](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0da3f5911a18b2c3f2657972fa6427be9957aa38)) by Dmitry Gruzd
* **dsl:** require rel_types in the path_finding schema ([fb2e95a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fb2e95a3a99c0e27eddd671df4a88a9bcf09289b)) by José M. Requena Plens
* **gitlab-client:** refresh the Cloud Connector token early and fall back to the cached token ([c859ef2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c859ef2c973cc83cb0362dfef1bf85a37b78495b)) by Sharmad Nachnolkar
* **gitlab-client:** wait out a slow token fetch once the cached token has expired ([19835ff](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/19835ff40dd8096c22c17a7ecb9265dd3f797c55)) by Dmitry Gruzd
* **linting:** fall back to HEAD when the MR source SHA is empty ([ba81b33](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ba81b33546c253528161832be2de8e3197e58524)) by ANBUCHELVAN GANESAN CSE
* **orbit-cli:** fall back to the embedded skill on 401, 403, 429 and 5xx ([3381db8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3381db8944569b136e8ca184bd65eec0fa4eef56)) by Dmitry Gruzd
* run gkg image as non-root and scan it in CI ([572f4df](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/572f4df95c7d3abb8fe58f3b794d20e9dd5f8bdc)) by Bohdan Parkhomchuk
* **server:** offer gql only in GQL mode and stop hardcoding skill versions in tests ([7d74e16](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7d74e16750c11eb4297f6016f75fcf5b5103189d)) by Aaron Algutifan

### Other

* **compiler:** add scoped YAML query plan assertions and fixtures ([1274173](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1274173f35eca4017b351cc7f5d897e9ea179340)) by Michael Usachenko
* **compiler:** execute planned sources through [secure] lowering ([5b83bad](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5b83badd58daf0dafbe7f4dde8329747bb3f56f3)) by Michael Usachenko
* **deps:** upgrade labkit-rs to v0.6.0 ([96e054a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/96e054a8cbf2babf667ead4b7201f6417c487fca)) by Michael Angelo Rivera
* **dsl:** document outgoing as the default neighbors direction ([2008081](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/200808198d50cc07d904cb74e5a71f9f6186d25c)) by José M. Requena Plens
* **dsl:** state that path_finding always requires rel_types ([374c457](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/374c457c0689b8778aad3c9b63718a6923fddf08)) by José M. Requena Plens
* **e2e:** pin orbit chart 4.0.0 ([37e7af7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/37e7af78928218ecf1367a60297260737ec19c04)) by Bohdan Parkhomchuk
* **orbit-perf:** run on MRs and post the report as an MR comment ([46f521a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/46f521a31a051914564dab68b0b99b3331ca8eb8)) by Vishal Patel
* **Orbit:** adds a comparison change for top-level nav ([8e9e9b5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8e9e9b5a56d2ead8998d5b4349e3bdf5424a2de4)) by Zachary Painter
* **remote:** document GitLab Orbit in custom flows ([34fb250](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/34fb250701318954a6530cfd0548a4dde836f883)) by Jean-Gabriel Doyon

## [0.136.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.135.0...v0.136.0) (2026-09-30)

### Features

* **billing:** send correlation id and User-Agent on CustomersDot quota checks ([f0d9217](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f0d9217217ebda00be10db907af8ce5450c0b717)) by Sharmad Nachnolkar
* **orbit-server:** inline command catalog in list_commands for DWS callers ([e9f7919](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e9f79190c2a46c79c7c0c0b8447ead7624ee96d1)) by Dmitry Gruzd

### Fixes

* **compiler:** bound scope-implied container elision to the exact hop depth ([f6b099a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f6b099a31ae42ae9fdf1735b818ec037bcccbe3b)) by Aaron Algutifan
* **compiler:** filter narrowed joins after latest-row dedup ([56e7410](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/56e74105e840fc666e5977fb626317fbc2e0a0f4)) by Aaron Algutifan
* **compiler:** retain FK hops for required target identities ([d17bd81](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d17bd8163c1a76215543b62576ae8a487c7c963d)) by Michael Usachenko
* **orbit-server:** serialize SourceType as snake_case ([473c147](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/473c14778c8eff6ebd0091d1d1a1540f5f06b497)) by Dmitry Gruzd
* **query-model:** resolve stored properties and FK endpoints ([e879c0d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e879c0d49c96ccd8ecdb3d72f63e34d5437fb552)) by Michael Usachenko

### Other

* **compiler:** consume explicit lowered node bindings ([32e424e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/32e424e553ee1601c95cec7b7812d2f20722c945)) by Michael Usachenko
* pin latest Orbit and Siphon versions in self-managed setup ([ec1e17a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ec1e17afb07a14738291bcc93a06b2a02be32a32)) by Bohdan Parkhomchuk

## [0.135.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.134.0...v0.135.0) (2026-09-29)

### Features

* **billing:** authenticate quota checks with the license checksum on self-managed ([7375103](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7375103a8979a30391caedb0b4431624f163b616)) by Sharmad Nachnolkar
* **server:** limit GetItemCounts to one path ([325f6dc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/325f6dcd3e820810d523d14c64084de6f2bc3c67)) by Jean-Gabriel Doyon

### Other

* add service accounts page for Orbit Remote ([545b988](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/545b988059ec4f6f42730fa1c4c49a4e326d4aa3)) by Jean-Gabriel Doyon
* **compiler:** separate scope processing from planning ([7bb65ad](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7bb65addee2d5a469ab6d25225152802188ab007)) by Michael Usachenko

## [0.134.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.133.0...v0.134.0) (2026-09-29)

### Features

* **cli:** add optional hook to require a graph search before normal search in orbit setup ([de4e68f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/de4e68fa92d25e9136da154cc1c2b8eeb3eda7b8)) by Aaron Algutifan
* **code-graph-incremental:** typescript + rust support ([8de45aa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8de45aa7adfbc16cadfb9dd98eaaea6b3a5ace35)) by Michael Usachenko
* **dashboards:** match orbit container and pool label names ([176376a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/176376a9d20e9ca7973afd2aee9ff1bc6dc5564a)) by Bohdan Parkhomchuk

### Other

* **agents:** correct skip-ci guidance for merged results pipelines ([bc1ef84](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bc1ef844685812fbb873aeaab525dd44524d5d10)) by Dmitry Gruzd
* **cli:** own top-level help in prompts ([b71469f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b71469fde07a5652946ef98882a0a5b3a388e5cc)) by Dmitry Gruzd
* **deps:** update rust crate moka to v0.12.16 ([52d222e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/52d222e4e05768408c527c17c7cf0f40f2cfccae)) by GitLab Renovate Bot
* **remote:** describe fine-grained token support ([77f4e0c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/77f4e0c5d927a1f46b8ab10584f7febd0dbf56c3)) by Michael Angelo Rivera

## [0.133.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.132.0...v0.133.0) (2026-09-28)

### Features

* **code-graph-incremental:** fourteen more languages and their suites ([0c6033c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0c6033c6b34c217f4f591ba94fdcbe2deceae4b9)) by Michael Usachenko
* **code-graph-incremental:** language families ([f8dfac3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f8dfac343d58f8fbc707017439e8978faed7534a)) by Michael Usachenko
* **server:** report indexing gaps and the error phase ([85e3f9f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/85e3f9f97b28b1e34e09681040eab2caeadebb4c)) by Jean-Gabriel Doyon

## [0.132.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.131.0...v0.132.0) (2026-09-28)

### Features

* **code-graph-incremental:** snapshots and reindex ([384729d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/384729de9c5d88cc5172d9ec41a9f0d373fd1d60)) by Michael Usachenko
* **gql:** accept the neighbors endpoint on either side and name the ORDER BY limit ([4e83d2f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4e83d2fe6c40073af2c7c5e8fb26672eab1bb23d)) by Aaron Algutifan

### Fixes

* **cli:** guide coding agents to Orbit skill ([8984313](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8984313b36958abd05945d12959ce0f8eb45d3cd)) by Dmitry Gruzd
* **indexer:** limit code backfill retries for project that always fail ([eb21a2e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/eb21a2e59f9abdad7049eab9f505ca689fd1c1ea)) by Jean-Gabriel Doyon

### Other

* add tw-docops CODEOWNERS for docs lint config ([5835cda](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5835cdadc74ee66f36884d927d84ad873de0a25c)) by Marcel Amirault
* **code-graph-incremental:** run the YAML suites through the incremental engine ([e9167a7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e9167a730f4bc17c771fb1317f94bfe695dfb7c0)) by Michael Usachenko
* document draft MR CI skipping ([4d953c9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4d953c97a27c3c7bfabd5f30bd056eb383fb6e03)) by Dmitry Gruzd
* **querying:** begin separation of data model and ontology ([b7bce6f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b7bce6fbe37f2055d30ccf2f549a123306da698b)) by Michael Usachenko

## [0.131.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.130.0...v0.131.0) (2026-09-28)

### Features

* **billing:** emit billing events via cloud connector token on self-managed ([f8fb1f9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f8fb1f93c1ab1237d1429bd9e6f22e2b136689ce)) by Sharmad Nachnolkar
* **cli:** serve deployed Orbit skills ([bf510a5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bf510a5df49f08e6e6f1ae9080c959c52f7b9464)) by Dmitry Gruzd
* **code-graph-incremental:** export the graph as ontology tables ([9ab69e6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9ab69e65c84c06f223b3daa4281891c0e67d775b)) by Michael Usachenko
* **code-graph-incremental:** linking phase ([5076390](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5076390a5164f317cf5ebb72577494f97841c729)) by Michael Usachenko
* **code-graph-incremental:** parse phase ([79b34f9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/79b34f9ae12d9a34691749015e4004e6dd7d3d8e)) by Michael Usachenko
* **code-graph-incremental:** pipeline runner, artifacts, and graph types ([86eb064](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/86eb064749a384aeb0726d7d2a8a79689b29b792)) by Michael Usachenko
* **code-graph-incremental:** resolve imports and calls across files ([6e4ff15](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6e4ff1561be14fa9d1fad133d7d0de474861f944)) by Michael Usachenko
* **code-graph-incremental:** rewrite engine and the Python rules ([af47f7f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/af47f7f11c1730fdd359df353bb652618ffe0505)) by Michael Usachenko
* **indexer:** record first-pass attempts and completion for indexing status ([bf193f8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bf193f88c21d378f4aadf09caddeec8df70848f8)) by Jean-Gabriel Doyon
* **server:** add GetIndexingStatus and GetItemCounts RPCs ([78600a3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/78600a3c89de5dbeb3431e4cdfdb912906ab768c)) by Jean-Gabriel Doyon
* **server:** serve graph_status from indexing-status and item-count services ([404ef71](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/404ef716fa0d0559f2217de153178cada3cac5e5)) by Jean-Gabriel Doyon

### Fixes

* **compiler:** keep planning performance-only ([c7fc3cf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c7fc3cffb245ded2b4ea8a6583645bef7cfff9c1)) by Michael Usachenko
* **migrations:** gate promotion on indexed_at only ([64fdfcc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/64fdfcc3ae229f7f8ec89a11fc7a7db690ecfaa8)) by Jean-Gabriel Doyon
* **setup:** steer agents from bash search to orbit commands ([4a277de](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4a277de556a618a3651c4449a4f4ec81435568b6)) by Aaron Algutifan

### Other

* **cargo:** use line-tables-only debuginfo for dev profile ([63b449b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/63b449bcba88c1f6620df75113f09e9bd472ff90)) by Dmitry Gruzd
* **code-graph:** drop the removed legacy stack from the indexing design ([d7c3731](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d7c3731fa5f881f8275177f4fb89e8f085ea18bc)) by ANBUCHELVAN GANESAN CSE
* **indexer:** delete the NATS KV indexing progress store ([0010501](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/00105015f1736a00ab09935a357d4de5452d9f8a)) by Jean-Gabriel Doyon
* **orbit-perf:** keep the caproni config in-repo and speed up the job ([248691b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/248691b336a5506430cd4e29c140f3a235e4200b)) by Vishal Patel
* **skills:** guide agents to fix inaccurate Orbit guidance upstream ([b81cdfd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b81cdfddf7c85809454215f75baf70ab7c838419)) by Dmitry Gruzd

## [0.130.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.129.0...v0.130.0) (2026-09-24)

### Features

* **cli:** report command outcome in telemetry ([93fdbf4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/93fdbf41952dd95f28f2c928e58db1ca04fc81c5)) by Jean-Gabriel Doyon
* **cli:** report MCP tool calls in telemetry ([1363a09](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1363a0966724de9205cbe2fab36f9495e8997181)) by Jean-Gabriel Doyon
* **gql:** reject impossible relationships and accept multiple MATCH ([f7e82f7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f7e82f75164b2adb760f471c4ce079f5c60267bb)) by Aaron Algutifan
* **observability:** label indexer file faults and skips by language ([ff495bd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ff495bd1db29665a847977a7a176f85cf53f9b23)) by ANBUCHELVAN GANESAN CSE
* **query:** wire GQL into remote queries ([c6e1fd1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c6e1fd1167d6a0509dba5e9ac8e25947c73c4007)) by Aaron Algutifan

### Fixes

* **cli:** show index progress before the first query and during setup ([aa47e25](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/aa47e254b2ff424dd27bc7ee2854bededf1529e7)) by Jean-Gabriel Doyon
* **dev:** correct local Orbit setup guidance ([d609169](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d609169995e446f18e47f97a868dc4b2ab48480d)) by Dmitry Gruzd

### Other

* clean up docs redirects - 2026-09-23 ([d99bc0d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d99bc0d31cba0209ec1dac7e4a8af4411a551463)) by Roshni Sarangadharan
* **deps:** update rust crate quote to v1.0.47 ([ceca407](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ceca40758f5b5121d0329616c6e16474f76b4088)) by GitLab Renovate Bot

## [0.129.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.128.0...v0.129.0) (2026-09-23)

### Features

* **server:** serve deployed Orbit skill contract ([42b5d71](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/42b5d71ef82ff28448529f2145c47387f21f7641)) by Dmitry Gruzd

### Fixes

* **cli:** handle Ctrl-C and ignored nested repositories in orbit index ([3a63b51](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3a63b51dfd808338d7e58ed08fa78fed34407e6d)) by Jean-Gabriel Doyon
* **cli:** smooth the setup and uninstall TUI rough edges ([309b7d5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/309b7d5cced4dcc8d8046f70a1775ddf55f787ba)) by Jean-Gabriel Doyon
* **health:** hold webserver readiness until startup completes ([30c924b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/30c924b22e3e7924851770cc8952014c27109ad1)) by Bohdan Parkhomchuk
* **server:** correct the deployed skill contract ([379d594](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/379d5946698e1df6ab463980883407041737bb55)) by Dmitry Gruzd

### Performance

* performance testing for orbit with synthetic data seeding using xtask ([7d314f2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7d314f26a7d7125469da6c68dfac10ed6532cd98)) by Vishal Patel

### Other

* **deps:** update rust crate async-trait to v0.1.92 ([8f07c44](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8f07c443f1ff8f8764e7d5eb54190af0c07d5106)) by GitLab Renovate Bot
* **deps:** update rust crate cc to v1.4.6 ([02b8cbf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/02b8cbf434d130a81dc360cf0e7c5f183837fa2b)) by GitLab Renovate Bot
* **deps:** update rust crate clap to v4.6.7 ([a1198ee](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a1198eeebbaaae3c20a161664226b42d629d5ec2)) by GitLab Renovate Bot

## [0.128.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.127.0...v0.128.0) (2026-09-23)

### Features

* **cli:** draw index progress with the setup wizard widgets ([8f5ef0c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8f5ef0cf888a3d16daaa6193637e80f8ab15b2f4)) by Jean-Gabriel Doyon
* **health:** serve readiness on the labkit probe server ([b7468e8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b7468e816df145cc91a8de8e5c364c24c7970f33)) by Bohdan Parkhomchuk
* **query:** add GQL spellings to named queries ([a073e38](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a073e380cea06db26ca1ed568a5356c5f4023132)) by Aaron Algutifan
* **tls:** serve the internal HTTP listeners over TLS ([f67985a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f67985a6e7b621fdf3d80f251de40af3ed43a204)) by Bohdan Parkhomchuk

### Fixes

* **ci:** bump cargo-zigbuild so the arm64 musl CLI build links ([b88a75f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b88a75f6d5c557b5843aec032a9f63aae0fd14fc)) by Jean-Gabriel Doyon

## [0.127.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.126.0...v0.127.0) (2026-09-22)

### Features

* **ci:** sign images with keyless cosign ([2b707f5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2b707f5c149525f1706dd81173c2d823c84500c2)) by Bohdan Parkhomchuk
* **cli:** detect installed agents, register MCP and skills, add orbit uninstall ([17b16ce](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/17b16ce5a3d0668756f78969fac3047ed207b4be)) by Jean-Gabriel Doyon
* **cli:** index the current repository at the end of setup and suggest a grep ([82482f9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/82482f9305ebb8682236728f122cb0f4e3171eb7)) by Jean-Gabriel Doyon
* **cli:** interactive setup wizard with agent picker and one-line receipt ([f239a31](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f239a31e228c5e55f00ae5a051e47b7dbd4999f1)) by Jean-Gabriel Doyon
* **cli:** rank exact names first and give agents file ranges in grep and context ([3d7e61f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3d7e61ff94b5e743dd142ba7adcf114428771051)) by Aaron Algutifan
* **gql:** support [secure] nodes and grouped projections ([d7bf2b7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d7bf2b7fc1d9f3f6904fb5aa82a6d83fc4b22f6f)) by Aaron Algutifan

### Fixes

* **code-graph:** preserve JS and TS declaration spans ([b24987e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b24987e05b55559761ff913e8578d08c5823d839)) by Aaron Algutifan

### Other

* **cli:** use the orbit_cli glab config keys ([8e542d0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8e542d0a8dffa8b94738c0dabbad1086da671eaf)) by Jean-Gabriel Doyon
* **codegraph-tests:** replace lance-graph with Orbit cypher + DuckDB ([804a10e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/804a10eb5f3154c59b5be2fb729307393bacd1a8)) by Michael Usachenko
* **deps:** update rust crate futures to v0.3.34 ([a9ed63e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a9ed63e2d3811fd6d51b8c3418d0fcbf9928485d)) by GitLab Renovate Bot
* **mr-template:** ask for before/after output on user-facing changes ([adea9b2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/adea9b2d1035e5d63568fdce2bba30bf55aa92fb)) by Dmitry Gruzd

## [0.126.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.125.0...v0.126.0) (2026-09-21)

### Features

* **cli:** move the Orbit home directory to ~/.gitlab/orbit ([286a1a9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/286a1a95afa101dd0998f1408f482446371ffc27)) by Michael Angelo Rivera
* **compiler:** duckdb local pipeline and GQL enhancements ([14ed3f2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/14ed3f2c0de12c9154729982ff0f92759dd23cfd)) by Michael Usachenko
* **compiler:** inline_all flag and ontology optimization stripping for duckdb local ([c4d5470](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c4d5470c62a1e4c1eb835ce74c54de6f049ff46d)) by Michael Usachenko
* **compiler:** property-to-property comparisons in GQL WHERE ([a58c2c2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a58c2c295fb5adfe3f2d827114aeba78887f9bfa)) by Michael Usachenko
* **skill:** add local-section placeholders and build checks ([a1f9846](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a1f9846eced8b677f233a1d48db03c1c47d66258)) by Dmitry Gruzd
* **skills:** mirror glab skills get command shape ([bd565cc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bd565cc406cd8241b664081dd2829abbcc9e896f)) by Dmitry Gruzd

### Fixes

* **clickhouse:** grant SELECT on system tables for gkg_reader_app and gkg_app ([f0c5624](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f0c56241109d0c62f2d4113a1a2aedc26861c685)) by Joost Evertse
* **migrations:** skip code entities in the orphan pipeline warning ([ceee3b5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ceee3b5958d3a44b6ec51609072e35edcc53a91e)) by Michael Angelo Rivera
* **query:** render datetimes as ISO 8601 UTC on the inline and hydration paths ([c107e1d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c107e1d542912e1f964f72771cfb06b840bb4bdd)) by Michael Angelo Rivera

### Performance

* **compiler:** resolve scope prefixes inside the compiled query ([55f9d7c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/55f9d7c9b69da1e59edf928af64206d8726acf54)) by Michael Angelo Rivera
* **query:** remove redundant clones and recompiles on the request hot path ([a550600](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a550600305741a96052b3387822067043191cc42)) by Michael Angelo Rivera

### Other

* **agents:** trim AGENTS.md to non-rediscoverable facts ([406309f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/406309f399652900e278b773b99b3fe399922f70)) by Dmitry Gruzd
* **cli:** drop orbit-local back-compat and reframe README around one Orbit ([e25f518](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e25f51849896d3d383532dd9db8683299f25581f)) by Jean-Gabriel Doyon
* **compiler:** bring back DuckDB SQL codegen backend ([9f48eb5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9f48eb5890171de8ac49d7d78a9f92ceb80e6a09)) by Michael Usachenko
* **compiler:** replace inline_all with PlanOverrides struct ([66f0838](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/66f08380b9a64fdf92ef481cf34d42d5b4f5a931)) by Michael Usachenko
* **deps:** bump gitalisk-core to v0.8.1 ([9a484b7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9a484b70edb361182672e336207454282845cf80)) by michaelangeloio
* **deps:** update rust crate indexmap to v2.14.2 ([e43c616](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e43c616087c37a9145b8839f322beae8df66c4e8)) by GitLab Renovate Bot
* **docs:** sync GitLab documentation principles from gitlab-org/gitlab ([ed9f403](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ed9f4038c84336e28d807303398579fcdc507d0b)) by Zachary Painter
* **linting:** lint the prose LLMs read ([aab4667](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/aab4667445f8d4a54538763a75eb74dcd5b70a08)) by Michael Angelo Rivera
* **linting:** make the prose lint blocking ([70cafce](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/70cafce8450b6598dfeba26bf6d382802080939b)) by Michael Angelo Rivera
* **orbit:** state that Orbit queries are free during beta ([a9d2d32](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a9d2d3258541253904b55251f59916d79f09d232)) by Meg Corren
* require a person to approve every issue before an agent creates it ([840346e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/840346e1d568a02373a94d9d105a90ca2bb0f9af)) by Michael Angelo Rivera
* rewrite agent-facing prose to pass the prose lint ([c098d08](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c098d08c1ec85f0e4469c958e7c8db005219cfa4)) by Michael Angelo Rivera
* rewrite design and dev docs to pass the prose lint ([16f3562](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/16f356290e95f6f42bce9793aba50eb8b166edd8)) by Michael Angelo Rivera
* **skill:** cut the orbit-cli agent guide further and add tested trigger language ([16b71f0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/16b71f0fecc6437ee2e36e03dcc14701d9a7fe32)) by Michael Angelo Rivera
* **skills:** trim repo skills to orbit-planning ([ba46243](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ba462433448b4c0c8beea6cf84e948b583047109)) by michaelangeloio
* verify integration test lane coverage ([3fd6587](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3fd6587c5171932dcd67db59058844b8a3d19765)) by Dmitry Gruzd

## [0.125.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.124.0...v0.125.0) (2026-09-17)

### Features

* **server:** link the AWS-LC FIPS module in every server build ([4813644](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/48136445b04587126551abf67d9c9222cfea4597)) by Bohdan Parkhomchuk

### Performance

* **compiler:** skip hydration for columns the base query projects ([ca99728](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ca9972809116fb9d4ceec015aaa070509b09d929)) by Michael Angelo Rivera

### Other

* **deps:** bump labkit-rs to v0.4.0 ([41fe1cc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/41fe1cc3f4253f34aaee2eadc6f5fed4f94239ac)) by michaelangeloio
* **dx:** bump rust to 1.98.1 ([30b2e81](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/30b2e818d29b2ad97a551479cd6b7c00f5e74307)) by Michael Angelo Rivera
* **dx:** complete vendored dependency migration with JSON Schema validation ([3960583](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/39605835c2172dbbf3f0321781b85cffcbaedad1)) by Michael Usachenko
* **skill:** shorten the orbit-cli agent guide and match the current CLI ([5cdad92](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5cdad92e65f473b5c927f83fa24a9b374fb889d7)) by Michael Angelo Rivera
* split slow integration tests into parallel lane ([37f2e07](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/37f2e07e4b552ca598a7278d22c0aad521171b22)) by Dmitry Gruzd
* **testkit:** type the scenario hydration expectation as an enum ([54b969c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/54b969c159b70611bf3805b998fa2718062256ce)) by Michael Angelo Rivera
* **utils:** multi-pass file classification with FileInventory and FileLabel ([d6e007e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d6e007e7c350e0eb78e9b402aed24bdfef5d20f2)) by Michael Usachenko

## [0.124.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.123.0...v0.124.0) (2026-09-16)

### Features

* **cli:** support GitLab Duo setup ([02af127](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/02af127a56f03e6e97f7bfe26532dc1315a966b5)) by Aaron Algutifan
* **cli:** update [secure] search result model and return typed definitions from local grep ([aaef44a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/aaef44a08905eb16a26e3ab03f4b3ab15ff062ab)) by Aaron Algutifan
* **gql:** fuzzing and gql shape in every data correctness test ([d79e12a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d79e12af282eca8930510610175d1837e5f4e5c5)) by Aaron Algutifan

### Fixes

* **dashboards:** drop stale samples from SDLC watermark lag panels ([43ce77a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/43ce77a84e4edf86d15721b293bf733e1bfc1030)) by Bohdan Parkhomchuk

### Other

* **deps:** update rust crate flate2 to v1.1.10 ([3d4ac27](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3d4ac27f8aa129c7d2c25bd05dfd80e210a3038e)) by GitLab Renovate Bot
* document YAML query scenario framework and deprecate Rust data correctness suite ([8498b45](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8498b45b2edbec2eaeaa9dcc42a23e6c6e4afd39)) by Michael Usachenko
* **skill:** add a cross-repository recipe to the orbit-cli SQL reference ([241fc47](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/241fc47e7091135c255f963e84655868d7de1d85)) by Andrew Dunn
* **tooling:** add cmake and go for the AWS-LC FIPS build ([6e73d72](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6e73d72629a4d5093240f7a9752357b2e6ac8148)) by Bohdan Parkhomchuk

## [0.123.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.122.0...v0.123.0) (2026-09-15)

### Features

* **dx:** close remaining YAML scenario assertion gaps ([4fa4dd7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4fa4dd74e2173ca2ecbcd615dbc141a9016aaee3)) by Michael Usachenko
* **gql:** add schema inspection calls ([8c54d1b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8c54d1b748f51743c458316dcc71c3e6f85d20a2)) by Aaron Algutifan

### Performance

* **indexer:** bound datalake pages by bytes ([6905f74](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6905f740cdace924b88b6799fba3c51feffa91c0)) by Bohdan Parkhomchuk

### Other

* **cli:** source long help from the prompt ymls ([8fc9e44](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8fc9e4499fa26f57bbbecf3c8ae8aaa7d0f684a7)) by Michael Angelo Rivera
* **cli:** tighten the local help text and MCP tool descriptions ([7070659](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7070659b46bb4c1540a08336459439e7793cad29)) by Michael Angelo Rivera
* **dx:** generic vendored dependency pins in versions.yaml ([7257f21](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7257f2192896e273eee308e3190d57ab9d5c7a79)) by Michael Usachenko
* **local:** use orbit-cli package name in script-free Windows install ([183de04](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/183de0496674053451f437b4985248c4c974f81f)) by Michael Angelo Rivera
* **Orbit:** align troubleshooting pages with topic type guidance ([ee101ee](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ee101eed90ecb82fa1db6206cdc50c5f8e874c45)) by Zachary Painter
* **planning:** vendor orbit planning skill ([ef06f19](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ef06f19c817223b813d6e7edd2bb011024ab9085)) by Dmitry Gruzd

## [0.122.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.121.0...v0.122.0) (2026-09-14)

### Features

* **billing:** meter all Orbit source types in quota gate ([8805e80](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8805e80ae0a249078f5a44594ac6d165256c6638)) by Sharmad Nachnolkar
* **clickhouse:** one replicated switch for self-managed HA clusters ([8be0548](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8be05483101b8fc35f423b900fb5b7449bbf345b)) by Michael Angelo Rivera
* **e2e:** run the suite against a replicated ClickHouse cluster ([ee285b9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ee285b994da933f33919e89586e68de3bc634bd5)) by Michael Angelo Rivera
* **gql:** add typed syntax tree and  PAGE ... AFTER pagination ([0427788](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0427788b810fc10a209c904f9d4405c68d20ed4d)) by Aaron Algutifan
* **localization:** add tech docs Argo Translation MR Template ([e8bd849](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e8bd849b2ed9ecbda08cf078d0aa277d983547e3)) by Kevin Lew
* **schema:** follow the active version through a NATS KV watch ([ee92dbf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ee92dbf0a8a4304358f766728f829f6be854b0d0)) by Jean-Gabriel Doyon
* **schema:** serve requests from the active ontology archive ([da27ea8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/da27ea839905062866a50d58b6b1b8a0940815fc)) by Jean-Gabriel Doyon

### Fixes

* **ci:** lint translations with locale-specific Vale rules ([69ae9b7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/69ae9b70aa458e62c3776c3b66719d0198815a2c)) by Maria Jose Salmeron Ibáñez
* **cli:** point the glab launcher at the flat command surface ([cc80966](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cc8096657f55fb9ce377496cb72fb620efd58e76)) by Michael Angelo Rivera
* **cli:** statically link DuckDB full-text search ([f99eed8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f99eed8896c9369d01f0645f1342c6e273f5b21a)) by Dmitry Gruzd
* **dx:** hardening assertions for data correctness and add DESC pagination fixture ([31a5f1c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/31a5f1ce1505ab54cfe97aa48d6cc3f65220cfdc)) by Michael Usachenko
* **dx:** tighten YAML scenario assertions and add path-finding harness features ([cefed07](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cefed07b40afbdcd520a955cc91728698373a857)) by Michael Usachenko
* **indexer:** cap post-backfill stale sweeps per tick ([6b52de5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6b52de542475a35f391d38f1c9bbc3656edffef4)) by Bohdan Parkhomchuk
* **schema:** bundle legacy ontology archives v94 and v95 ([2ea3073](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2ea3073cc6e9708d96fc60d7b2be15f4209a34f6)) by Jean-Gabriel Doyon

### Other

* add Argo Translations from GITTECHA-909 [#1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/issues/1) ([9c6097e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9c6097ecb2a973ab891c6905156d8f850cceb48c)) by GitLab-Argo Bot
* **ci:** verify trailing newlines ([4c102ef](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4c102ef1f6d186e2570c4e12d3e87d8b2598178d)) by Dmitry Gruzd
* **code-graph:** reorganize fixtures, add TS/JS/Rust foundation tests ([2b6d65a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2b6d65ab4ed8a627cc51c0bf65c6ceffdaec3a9b)) by Michael Usachenko
* **e2e:** pin gkg chart 2.0.0 and keep one universal indexer pool ([b69e6d0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b69e6d025a9e46d08bbd979487a858f0671117d6)) by michaelangeloio
* **Orbit:** redirects troubleshooting page ([ff35ea7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ff35ea7806cf7f328710b65b2a89c6ee0f6ec247)) by Zachary Painter
* **query:** correct query and security contracts ([7b80cf1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7b80cf177f3e6d149741218c8c9ae150d6069524)) by Dmitry Gruzd
* **server:** collapse the MCP tool registries and drop the inline DSL ([153d09d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/153d09d6401f89253eee3426e3db1488594282f5)) by Michael Angelo Rivera
* **skills:** update both Orbit skills for the flattened CLI ([9b59be7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9b59be7a6af6e19543a63ef105dbf22cb3cfef53)) by Dmitry Gruzd
* **skill:** trim the remote orbit skill ([f4456f6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f4456f63022f290705628998dfdbcde48ba9fa3f)) by Michael Angelo Rivera

## [0.121.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.120.0...v0.121.0) (2026-09-11)

### Features

* **dx:** complete YAML test coverage, port text-excerpt changes, fix harness robustness ([c71f7b5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c71f7b57fca933047e20d85b6f2ea4373956fb02)) by Michael Usachenko
* **dx:** port all 47 search tests to YAML scenarios ([571eaba](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/571eaba36630b11aeb1d6914c8d3f4f1d71e71e0)) by Michael Usachenko

### Fixes

* **schema:** bootstrap missing legacy ontology archives ([bfd8ef0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bfd8ef070231fd06b31eab18f1c694978f56abbf)) by Jean-Gabriel Doyon

### Other

* add Argo Translations from GITTECHA-908 [#1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/issues/1) ([47b675e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/47b675edc51add83edc85fd8412bd1f876dc5315)) by GitLab-Argo Bot
* **deps:** bump labkit-rs to 80a372d ([0a8b385](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0a8b3850d0d5dd7c42580e9a9e46219719ce231e)) by Bohdan Parkhomchuk

## [0.120.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.119.0...v0.120.0) (2026-09-10)

### ⚠ BREAKING CHANGES

* **metrics:** the Prometheus scrape endpoint moved from `/metrics` to `/-/metrics`. Deployments with the gkg Helm chart need chart 2.0.0 or later.

### Features

* **compiler:** add a read-only graph query frontend ([1d0cee8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1d0cee830d766a0498641531d00f3617b0ae2c41)) by Aaron Algutifan
* **config:** add object_storage section and reference object store client ([00af095](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/00af0958d6671dad98c42d366ef562935b328ee0)) by Bohdan Parkhomchuk
* **dx:** migrate aggregation, dedup, and pagination tests to YAML ([41e10e3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/41e10e37ad0824784d781f2bf3008c621c177d94)) by Michael Usachenko
* **dx:** migrate edge-case and work-item tests to YAML scenarios ([1d93a77](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1d93a77551571d6f1d6a1a30c5bf0672d6c55db8)) by Michael Usachenko
* **dx:** migrate security tests to YAML query scenarios ([8e96627](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8e9662736bb66b7b627e1e01dc611397342b5e8f)) by Michael Usachenko

### Fixes

* **query-engine:** cap returned text properties ([6fbd97d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6fbd97d381369c123f7d10f7464eaf8eea87b0b8)) by Jean-Gabriel Doyon
* **schema:** validate archives before promotion and rollback ([87e11ca](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/87e11ca8de87848967fdd7a94103cd2a2a9b2bda)) by Jean-Gabriel Doyon

### Other

* **cli:** one command surface, drop local/remote ([90f1ac4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/90f1ac47ed602dfa5fe398d545da1e1923c616f8)) by Aaron Algutifan
* **cli:** rename crates/orbit-local directory to crates/orbit-cli ([cfc57a2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cfc57a220c7c1ec77fb1a3b6fdbdd933111ce7af)) by Jean-Gabriel Doyon
* **cli:** rename orbit-local skill and MCP server to orbit-cli ([d66ea7c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d66ea7c204c642765bc6974e15fd6191732bdc28)) by Jean-Gabriel Doyon
* **config:** drop GKG_* environment variable configuration layer ([42435b0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/42435b05a4b93669f7577101fc5e4d13ed8c7c12)) by Bohdan Parkhomchuk
* **deps:** bump labkit-rs for updated billing usage event schema ([4fb7c67](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4fb7c67239d72bc9f04dde7cc4f1f48618b79054)) by Sharmad Nachnolkar
* **indexing:** correct operations lifecycle guidance ([8de0973](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8de09735fa6df50e809ff68c2d6451d0cf0a538c)) by Dmitry Gruzd
* **schema:** bind requests to one serving schema ([0660ef7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0660ef7d1b35950daa000113d9c096f85e768e92)) by Jean-Gabriel Doyon

## [0.119.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.118.2...v0.119.0) (2026-09-09)

### Features

* **cli,server:** propagate request trace IDs from CLI to server ([18e0755](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/18e0755335821d4a54817df6b670d10b16f1803e)) by Jean-Gabriel Doyon
* **config:** add config overlay file and --config flag ([13a26b9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/13a26b91f76f2bf5cfd5b7b74f182ad458d7858c)) by Bohdan Parkhomchuk
* **dx:** add yaml-driven query scenario test framework ([4d05bf4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4d05bf4783c7bd874b0813a597d0a47af92f7740)) by Michael Usachenko
* **dx:** migrate traversal tests to YAML query scenarios ([da8927c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/da8927c41d0108db9e9c13878d6d7db867c80dcd)) by Michael Usachenko
* **orbit-local:** simplify code discovery with grep and context ([0905ce6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0905ce6bf11189983ee302b5592da16d65a59292)) by Aaron Algutifan
* **schema:** retain and publish ontology archives ([5306d5d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5306d5de01b1da8f315cde03f35df4ad58e13b5a)) by Jean-Gabriel Doyon

### Fixes

* **cli:** start telemetry delivery at emit time ([420c57b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/420c57b76a51aa2223bd1884137b54e5e54e7765)) by Kai Armstrong
* **ontology:** load archives in memory instead of a temp directory ([85848b6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/85848b68143b8a0b997f9ca0f89f60941405812f)) by Bohdan Parkhomchuk
* **query:** use supplied ontology for security filters ([c84e956](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c84e9567d6b37fc5c8d4d949726e3a5d521d50e0)) by Jean-Gabriel Doyon

### Other

* **config:** make default.yaml the single source of default values ([f7de013](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f7de013430d5b9f5f6b5fd6859cd61b199afe255)) by Bohdan Parkhomchuk
* **deps:** update rust crate async-trait to v0.1.92 ([ae454cf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ae454cf1744b45a0a5330883d2ea9d7e8e7e3a49)) by GitLab Renovate Bot
* **deps:** update rust crate clickhouse to v0.15.2 ([9843f02](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9843f0281813fbf480e12e47cbc930288db030d0)) by GitLab Renovate Bot
* **deps:** update rust crates kube to 4.2 and k8s-openapi to 0.28 ([0358ef1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0358ef1dfc4182d01dead1e4ea70ca7fcde4f5b1)) by michaelangeloio
* **local:** correct CLI and indexing documentation ([a2f4148](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a2f4148d31b004393c1182f1f858f689b3b11dba)) by Dmitry Gruzd

## [0.118.2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.118.1...v0.118.2) (2026-09-08)

### Fixes

* **cli:** default the Snowplow collector to events.gitlab.net ([e1fd586](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e1fd586df7b5fcaba75f4160b1c5919a47bb418b)) by Ashwin Bilgi
* **ontology:** deduplicate the merge request diff lookup by version ([3dd2ebc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3dd2ebc9fa277e2da746b8fc58187eff74053bfe)) by Bohdan Parkhomchuk
* **skills:** align Orbit examples with the CLI ([7f637f4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7f637f481607129c1e1a4c1fb7cc3a7ec60ae2dc)) by Dmitry Gruzd

### Performance

* **indexer:** release arrow batches once encoded into the insert body ([602702f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/602702f3cbc7282cc6f1a5e2faa386692a05a2ab)) by Bohdan Parkhomchuk

### Other

* **orbit:** sync Local and Remote overviews ([47cdd18](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/47cdd182daf65fb9e5c3c384c99a80ba5f94db2e)) by Dmitry Gruzd

## [0.118.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.118.0...v0.118.1) (2026-09-07)

### Fixes

* **indexer:** keep code coverage telemetry from blocking schema promotion ([2a0d810](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2a0d810cfcfe4d4b5036d6f452e0d74154c37193)) by Bohdan Parkhomchuk

### Other

* **adr:** name the proxy flag workhorse_gitaly_proxy ([e123f86](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e123f86af00b60b8df5fe2714ec536231685e894)) by Dmitry Gruzd
* link gitlab-siphon-tables container registry ([bac8bab](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bac8bab3ea78578e7ed6d54e4942a9413bcd85fc)) by Bohdan Parkhomchuk
* **migrations:** extract orbit-migrations crate ([e3f6b35](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e3f6b352de79b0ad272e69f7479696be10eee640)) by Jean-Gabriel Doyon

## [0.118.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.117.0...v0.118.0) (2026-09-07)

### Features

* **cli:** forward coding agent in User-Agent header ([b0dc749](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b0dc749522b517620ed4f88455c00173af5145c2)) by Jean-Gabriel Doyon

## [0.117.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.116.0...v0.117.0) (2026-09-06)

### Features

* **indexer:** remove dead graph rows with patch-part deletes in the table cleanup task ([e907041](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e907041aea030a83c70fd1eb384cc5f6b0b87f3e)) by Bohdan Parkhomchuk

## [0.116.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.115.0...v0.116.0) (2026-09-06)

### Features

* **orbit-local:** scope and rank grep by path, kind, and connectedness; bulk show ([fc20172](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fc2017285c795df331c1b31a894222668d4c9bad)) by Aaron Algutifan
* **telemetry:** detect coding agent in CLI analytics ([7a6ab87](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7a6ab87a18f3c484cd92d5cd6a379f62ccf3dec6)) by Jean-Gabriel Doyon

### Fixes

* **indexer:** label SDLC watermark lag per entity ([14aca30](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/14aca30976436d028df1ffbf2803eef63d78493f)) by Bohdan Parkhomchuk
* **indexer:** promote schema migration when zero namespaces are enabled ([3c5199b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3c5199b8fcee574b5b107941c552f994dd70f7d3)) by Jean-Gabriel Doyon

### Performance

* **query-engine:** memchr fast paths for GOON encoder ([1fcdbaf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1fcdbaf76e78d2b8b15a2c8085fab7003b9ed330)) by Dmitry Gruzd

### Other

* **adr:** propose Gitaly proxy in Workhorse (ADR 018) ([83a58f3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/83a58f373ad30c9027427df6d9e8cfdb3a42a321)) by Dmitry Gruzd
* **ci:** skip community contributions in stale-MR sweeper ([de54573](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/de545736033648d0febb1e98b1f4b96aacfdce9a)) by Jean-Gabriel Doyon
* **compiler:** remove partition-pruning query pass ([85e528b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/85e528bc13edd502a02de4360c22d965c3d7ed90)) by Michael Usachenko
* disable orbit telemetry in CI ([81ec6a1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/81ec6a15e7f104caa9f24b17c174333c0078e162)) by Jean-Gabriel Doyon
* **e2e:** auto-bump siphon, gitlab, and gkg pins to current ([7ecb0a1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7ecb0a11128db051c610a4f329486626afc6c571)) by Orbit automation bot
* **search:** simplify grep ranking and remove PPR expansion ([6ef37d0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6ef37d0704ca72a3337b562ad4c0dd46a8edc3dd)) by Aaron Algutifan

## [0.115.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.114.0...v0.115.0) (2026-09-04)

### Features

* **named-queries:** add code intelligence queries ([c72783a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c72783ab8153e23205103ddb3e7ff48bb54ac1bd)) by Aaron Algutifan

### Fixes

* **indexer:** tombstone only vanished keys in the code stale cleaner ([ba025b9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ba025b97ad9da5443027bb85df38e1c32b3a3701)) by Bohdan Parkhomchuk

### Other

* **local:** rename ask to grep and simplify search output ([a254c3f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a254c3fabc2d100876ef5ec6d1338e0cb28e6c81)) by Aaron Algutifan
* run data correctness against ontology overlays ([efe51cb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/efe51cb8b164d54789322ef23e55a11addd44953)) by Michael Usachenko

## [0.114.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.113.1...v0.114.0) (2026-09-03)

### Features

* **langs:** index YAML with declarative document types ([269e4be](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/269e4be5cfa282e49a7f57ae751b23504225d093)) by Aaron Algutifan
* **ontology:** declare denormalized joins and generate their DDL ([041a0b6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/041a0b6ceb2d76cd0b3197c1f41575912fb235f2)) by Michael Usachenko

## [0.113.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.113.0...v0.113.1) (2026-09-02)

### Fixes

* **query:** stop pushing denorm tag filters onto edges written without tags ([5c7ef28](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5c7ef28a1e9b09713d548fab5d7455888e02053d)) by Jean-Gabriel Doyon

## [0.113.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.112.0...v0.113.0) (2026-09-02)

### Features

* **indexer:** physically remove edge tombstones within 15 minutes of the delete ([094b4a6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/094b4a63f0705fc3f1871b578543e3b0f560064b)) by Michael Angelo Rivera

### Fixes

* **code-graph:** descend C/C++ declarator wrappers for function names ([fad2ed3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fad2ed3d3e6f6841fcf96850be815ccf4ffe15c9)) by Dmitry Gruzd
* **named:** harden search_nodes and list_nodes templates ([e550738](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e5507382138574dd081be70f12592c65b42c2168)) by Aaron Algutifan

### Other

* **config:** consolidate pinned versions into config/versions.yaml ([683e241](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/683e2418db4aa20a0f71300337f2512e0698b258)) by Michael Usachenko

## [0.112.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.111.0...v0.112.0) (2026-09-02)

### Features

* **local:** vendor DuckDB extensions into the binary, starting with fts ([9a8209e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9a8209ed2a826d7581b6e055ac34666226497627)) by Michael Usachenko
* **named:** add search_nodes named query ([b7f1963](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b7f1963f183bba2c59d133384b622fd73f08c127)) by Aaron Algutifan

### Fixes

* **code-graph:** resolve TypeScript method calls through typed class fields ([88757fb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/88757fb1ae96625ca69bb9309e3da55ee6cc92ce)) by Aryaman Ahluwalia

### Performance

* **query:** emit PREWHERE-under-FINAL and IN-set index cap settings per query ([b05e29f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b05e29ff26084f8acf32e3fa83c2e4882cd224d8)) by Jean-Gabriel Doyon

## [0.111.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.110.1...v0.111.0) (2026-09-02)

### Features

* **bench:** query corpus runner for bench clusters ([910662e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/910662ef007cd47a88fb1c5ee438c4c5469ca97e)) by Michael Usachenko
* **cli:** glab-aware setup commands and ask confidence calibration ([6428d11](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6428d11460634c2693810fc913bf46ee32cbf1be)) by Aaron Algutifan
* **dashboards:** annotate deploys with the released version ([ab9957d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ab9957dae58e6e6675eecff2830079edbdb738cf)) by Bohdan Parkhomchuk

### Fixes

* **code-graph:** sweep rust-analyzer type interners between indexing jobs ([7ab1650](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7ab16502e7d97525692669881b7560e86c1df22d)) by Bohdan Parkhomchuk
* **dashboards:** group deploy annotations per cluster ([ab95119](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ab9511999db9fab17934fc6eade81631580607b4)) by Bohdan Parkhomchuk

## [0.110.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.110.0...v0.110.1) (2026-09-01)

### Performance

* **server:** drop mimalloc secure mode ([8c03858](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8c0385831f12b3e2caa6be8eddd9d1cc4a1951eb)) by Bohdan Parkhomchuk

## [0.110.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.109.0...v0.110.0) (2026-09-01)

### Features

* **dashboards:** split indexer resources by pool kind ([5c7d130](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5c7d1308587a798c1667189e364fa77aee6f4422)) by Bohdan Parkhomchuk

### Fixes

* **compiler:** project denorm tags through multi-hop traversal union ([f1ca428](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f1ca428aec9d38e98e461620751478e747f27eab)) by Jean-Gabriel Doyon

## [0.109.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.108.4...v0.109.0) (2026-09-01)

### Features

* **bench:** add reload and deploy commands to infra.sh ([8d50b08](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8d50b08b873886379067991ff74f2ebfe90e462f)) by Michael Usachenko

### Fixes

* **release:** sign macOS CLI with disable-library-validation entitlement ([473d006](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/473d006a8abd2b4ba976cf1a285295b5b5bc1651)) by Jean-Gabriel Doyon

### Other

* **bench:** rewrite README with architecture and workflow ([5de6e7c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5de6e7c5629100d3e78a8f56709615a553ae8d2d)) by Michael Usachenko

## [0.108.4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.108.3...v0.108.4) (2026-08-31)

### Performance

* **treesitter-visit:** derive line start from byte column ([0f40507](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0f405071be2da273d99156a0b9ba0f038b4f0ffc)) by Dmitry Gruzd

### Other

* **Orbit:** moves schema page ([085656e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/085656e0563a06d0eb01910774a2ea9dd2f4d385)) by Zachary Painter

## [0.108.3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.108.2...v0.108.3) (2026-08-30)

### Fixes

* **code-graph:** stop custom language pipelines when a job is cancelled ([192ac4a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/192ac4a76a319021df33d438e6e45068310621bb)) by Bohdan Parkhomchuk

## [0.108.2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.108.1...v0.108.2) (2026-08-30)

### Fixes

* **indexer:** revert !2331 — deletion paths back to tombstone inserts ([346f13b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/346f13b721f367b742012cb29d3581cc7258dc4a)) by Michael Angelo Rivera

## [0.108.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.108.0...v0.108.1) (2026-08-29)

### Fixes

* **indexer:** drop the UNION from the code stale edge delete predicate ([23d8fd4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/23d8fd4f20ae966fe86e10bf22f970578a71a7f8)) by Bohdan Parkhomchuk

## [0.108.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.107.1...v0.108.0) (2026-08-29)

### Features

* **ask:** sharpen ranking, surface callers, and derive prompt graph description ([2187228](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/218722846517ff29177c2e6bdd1f9a6f4405e820)) by Aaron Algutifan
* **health-check:** expose SDLC queue depth on /queue-depth ([36eb8d7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/36eb8d74a534b920911a6c47ad73509e019a444a)) by Bohdan Parkhomchuk

### Fixes

* **code-graph:** resolve Ruby ::-prefixed (cbase) constant calls ([0e51bbc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0e51bbcdf9de4b99340bd2fca4500c02611f6d97)) by Aaron Algutifan

### Performance

* **indexer:** bound SDLC backfill peak memory on the partitioned load and note transform ([16fc289](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/16fc2896a723c4dc72002adf0835bc86d7fff538)) by Bohdan Parkhomchuk

### Other

* **indexer:** switch all deletion paths to lightweight deletes ([9477761](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9477761642a19321eb930c8109d234ba858b43d5)) by Jean-Gabriel Doyon

## [0.107.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.107.0...v0.107.1) (2026-08-27)

### Fixes

* **indexer:** create the checkpoint table empty when the active version's table is missing ([175cbf1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/175cbf11067f13f979af1812bd35e8f8d4232a5c)) by Aaron Algutifan

### Performance

* **dispatcher:** bound code-backfill peak memory ([addfd39](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/addfd395f14e080d9c767253753e82c877b2f29d)) by Bohdan Parkhomchuk

### Other

* **i18n:** update ja-jp for commit 42e126b1 ([5fc8529](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5fc85297dfa1c358118f9aeedeef45b1b2fdcf07)) by GitLab-Argo Bot
* **i18n:** update ja-jp for commit 822e5c20 ([7513d19](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7513d19c81aa6e11f36055ba388c63c98f47dc3e)) by GitLab-Argo Bot
* **i18n:** update ja-jp for commit cb0cd80a ([bb22372](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bb22372e264364b15f1278786308ee342faf9874)) by GitLab-Argo Bot

## [0.107.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.106.2...v0.107.0) (2026-08-26)

### Features

* **ask:** add orbit ask with DuckDB FTS recall & improved graph ranking ([2f90ac5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2f90ac572e9fcda67ea861a49ec8563f098c4c68)) by Aaron Algutifan

### Fixes

* **bench:** config-driven cluster lifecycle, infra.sh wrapper ([2d079c5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2d079c52548dd152c0dad7c805120e710557b7dd)) by Michael Usachenko

## [0.106.2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.106.1...v0.106.2) (2026-08-26)

### Performance

* free the tag cache and graph payloads before the Arrow conversion ([4382809](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4382809dc468ad55d432cf8cb16e165ad43b17f3)) by Bohdan Parkhomchuk

## [0.106.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.106.0...v0.106.1) (2026-08-25)

### Performance

* **code-graph:** bound Rust indexing memory to one workspace at a time ([81907b2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/81907b25ff7f83573ec93f656ee6c70ab206a5c7)) by Bohdan Parkhomchuk

## [0.106.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.105.2...v0.106.0) (2026-08-25)

### Features

* **bench:** add Terraform for bench cluster setup and teardown ([defd27f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/defd27ffe9b9e1b8da963e340f7cb1d9ba4b0417)) by Michael Usachenko
* **cli:** resolve credentials via glab auth credential-helper ([7a6f03e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7a6f03ef4a553e1025d2956fc80d333173d64fcd)) by Jean-Gabriel Doyon
* **search:** code definition search with graph-consensus ranking ([6da79f2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6da79f24f8924a9af0cb7d9c4ef660fc26e37ff0)) by Aaron Algutifan

### Other

* **orbit:** reframe CLI docs around the glab orbit passthrough ([e5d0814](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e5d0814acd00d79746d9ab684ff1a79427216bf3)) by Jean-Gabriel Doyon

## [0.105.2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.105.1...v0.105.2) (2026-08-24)

### Performance

* **indexer:** reduce RAM usage by 50% ([88bc45d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/88bc45d63015a3b03414bdbf06c557cae63604a7)) by Bohdan Parkhomchuk

### Other

* **Orbit:** refactors the gitLab orbit local mcp server page ([8113183](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8113183f1b4c23d60813ecb1fe26f15c62c89657)) by Zachary Painter

## [0.105.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.105.0...v0.105.1) (2026-08-21)

### Fixes

* bound archive entry reads by the pax-corrected size ([a4d0137](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a4d0137462df6d1ee1fb9685fba07b2323e27f7d)) by Bohdan Parkhomchuk
* **indexer:** split Siphon version and watermark semantics ([43dfa02](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/43dfa02f1a262a43ac7208c6fb13c5dd8707706f)) by Jean-Gabriel Doyon
* **indexer:** stop fetching Git LFS object contents for code indexing ([68d6a2c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/68d6a2c019d91d2f597385292c9cb66801c9aa40)) by Bohdan Parkhomchuk
* **orbit-cli:** call it the Orbit service in the 503 hint ([dbaa1fd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dbaa1fde605a6e2c4aebb334f7e1257420e88754)) by Jean-Gabriel Doyon

### Performance

* **code-graph:** pack parse-wave refs and reuse ancestor-table BFS map ([c864e35](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c864e358bd0b8ac74091888b20b60b6e3f9a177b)) by Jean-Gabriel Doyon

### Other

* **bench:** add README for the RA bench harness ([f4e6f8a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f4e6f8a78bbb9e14de81528f8efc6954fa25e198)) by Michael Usachenko
* **i18n:** update ja-jp for commit a5c7fea4 ([3fe69e7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3fe69e7b64097fefba6fa8c121aeb56eda69de3b)) by GitLab-Argo Bot
* **Orbit:** adds access index page ([a1d98be](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a1d98bed14c14adeba8f1631a8c44808be8f7b63)) by Zachary Painter
* **Orbit:** adds availability and history to access index page ([a5e9523](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a5e9523459d9ab7f5d5ee5897dce417289d9809a)) by Zachary Painter

## [0.105.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.104.0...v0.105.0) (2026-08-20)

### Features

* **bench:** centralized config and Cloud Monitoring SLO reporting ([2ebd038](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2ebd038812e9f15d48ba12970fdc5ed8d78d47cd)) by Michael Usachenko

### Fixes

* **bench:** add --prefix to git archive so indexer can extract flat repos ([1f79fcf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1f79fcf74904d7d0e1e0105c83073cdf17c3d74f)) by Michael Usachenko
* **bench:** automate mock git server deploy with version pinning and checkpoint reset ([a3b0db0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a3b0db02ff2107973482d2868fa9efec49a12dd5)) by Michael Usachenko

### Other

* **schema:** auto-strip unversioned entries from the versioned schema hash ([770d7dd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/770d7dda60f3838cf1857cd69d0439b84f65b12f)) by Michael Usachenko
* **yaml:** replace unmaintained serde_yaml with serde-saphyr ([dd05a2b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dd05a2b2b3edf4c4d39db0b4f6218ad756b1e459)) by Michael Angelo Rivera

## [0.104.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.103.0...v0.104.0) (2026-08-19)

### Features

* **bench:** add retry modes and configurable timeout to corpus fetch ([10117e8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/10117e8be4226bdaf206690e9ee67b32c1f9245b)) by Michael Usachenko

## [0.103.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.102.0...v0.103.0) (2026-08-19)

### Features

* **dashboards:** bundle dashboards in image ([b1b0125](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b1b0125fbbb6a244e915cf1805adf6c6d6b17b2f)) by Aaron Algutifan

### Fixes

* **bench:** fetch archives via git archive --remote, zero local disk ([a30002f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a30002f6015555c4692661c364714782d7faa4cc)) by Michael Usachenko
* **orbit-cli:** scope local CLI build to fix musl openssl ([9c9b28a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9c9b28a3203cc86d70f0128c1a5a146e593c555d)) by Jean-Gabriel Doyon

## [0.102.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.101.1...v0.102.0) (2026-08-19)

### Features

* **dashboards:** pretty print for 2 line formatting in helm charts ([5fde584](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5fde584c8146821dea4d65856447b81b74dd1420)) by Aaron Algutifan
* **orbit-cli:** send Snowplow telemetry for CLI commands ([b948dcf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b948dcf8b5d72292756a69d7242d93c5f66874f9)) by Jean-Gabriel Doyon

### Fixes

* **billing:** attach ErrorInfo detail to quota-exhausted gRPC status ([3253dd1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3253dd1497713acfcd5b1e2e89bc2ebd5c58091a)) by Sharmad Nachnolkar

### Other

* **Orbit:** rewrites index content, redirects pages ([e5ab418](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e5ab4184070af0d887f162eadb00922d70f2faf3)) by Zachary Painter

## [0.101.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.101.0...v0.101.1) (2026-08-18)

### Fixes

* **e2e:** fetch siphon tables via archive API to dodge git-upload-pack load throttle ([38118cb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/38118cbc1422d6c51fcb07e8f148b6abfc6b2f85)) by Jean-Gabriel Doyon

### Other

* **deps:** bump h2 to 0.4.16 for RUSTSEC-2026-0258 ([262093a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/262093a61070adf2a293ab326bd528407bff736a)) by Jean-Gabriel Doyon
* **orbit-cli:** group local commands under 'orbit local' ([756a89b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/756a89b99f93bca4c526727fb06ef9fd2451c863)) by Jean-Gabriel Doyon

## [0.101.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.100.2...v0.101.0) (2026-08-18)

### Features

* **orbit-cli:** authenticated remote command surface ([0d93e1e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0d93e1e326f62e5bb7acb98482eb3b41b17975ec)) by Jean-Gabriel Doyon

### Other

* **billing:** build metadata blob from a typed struct ([f995f8f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f995f8f473d85149e8b85d8485ef70f73211d812)) by Sharmad Nachnolkar
* self-managed GitLab Orbit installation docs ([06b60f3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/06b60f34a0b877e878f81ec96550bcbdc04f58bd)) by Bohdan Parkhomchuk

## [0.100.2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.100.1...v0.100.2) (2026-08-17)

### Other

* **cli:** rename orbit-local package to orbit-cli with dual-publish ([55bc5db](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/55bc5db9baef652bfc8ce68a418be5823a8c7c3c)) by Jean-Gabriel Doyon
* **i18n:** update ja-jp for commit 9bb35fcc ([8a9ed5c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8a9ed5c3398bfdca6bd00d6104aea538ebeda31c)) by GitLab-Argo Bot

## [0.100.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.100.0...v0.100.1) (2026-08-17)

### Fixes

* **compiler:** fit query params in the request URL ([fe934c2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fe934c2bc133910a291795882888d4facae5f486)) by Michael Angelo Rivera

### Performance

* **indexer:** stream edge conversion for DuckDB and ClickHouse sinks ([096a20a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/096a20a08ba22bb966ac3f8d0d2f6e8b20b673da)) by Jean-Gabriel Doyon

### Other

* **orbit:** say Orbit instead of Knowledge Graph across prose ([823b75d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/823b75de14ccd3f58ec1a6e1741c32777e3b9ad5)) by michaelangeloio
* **utils:** traversal path SSOT with a typed TraversalPath ([b42991f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b42991f7e0eb375ad70bbe922ee4d3af19708b3b)) by Michael Angelo Rivera

## [0.100.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.99.0...v0.100.0) (2026-08-14)

### Features

* **bench:** code corpus fetch scripts ([cccbc84](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cccbc8412550c3e0ce39220458c2768263b88126)) by Michael Usachenko
* **bench:** mock git server for code indexing benchmarks ([b440980](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b4409809f39bfa07bdea0430447ecbb3758fb4da)) by Michael Usachenko
* **grpc:** rename wire contract to orbit.v1.OrbitService with legacy facade ([3d5f90d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3d5f90dc0f235caf3048deecac80b8fadb679c4a)) by michaelangeloio
* **orbit-cli:** add orbit setup to configure AI assistants to use the graph ([d754c5b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d754c5bcdf3378ecb5042222901831489e98ee12)) by Aaron Algutifan

### Fixes

* **bench:** export CH_NAMESPACE before snapshot-restore envsubst ([9bfb1cb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9bfb1cb46c80ab420c8b0c50b30b025a74b1bb3a)) by michaelusa

### Performance

* **code-graph:** skip unnamed AST nodes in walk ([ee3d311](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ee3d311eb29e37f23db97c5ef8e9f71eceefff47)) by Michael Usachenko

### Other

* clean up docs redirects - 2026-08-14 ([cb01433](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cb014331cbba6f4f293f61fdcd16d404fb4d50fb)) by Brendan Lynch
* **deps:** update rust crate clap to v4.6.6 ([9b6b61f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9b6b61f2cc4dbea30bad756cd046ca2b5d48014d)) by GitLab Renovate Bot
* **deps:** update rust crate globset to v0.4.20 ([da2db7b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/da2db7b9b11e4bdbb6c199eae22b8807e9b80f83)) by GitLab Renovate Bot
* **design-review:** rename gkg-prefixed design review files to orbit ([2bfbc4d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2bfbc4d0bd8209fe8fbb38d3608f019bb18a1b5f)) by michaelangeloio
* **e2e:** update cluster agent context for orbit-e2e-harness rename ([efadeac](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/efadeaca076855df5b0d266623f7aa0dd88a3806)) by michaelangeloio
* **scripts:** rename gkg-prefixed dev and e2e scripts to orbit ([8b12287](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8b122876f1a038cda5e48dfd9c4e63aedc630970)) by michaelangeloio
* **workspace:** rename gkg-prefixed crates to orbit ([bee0936](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bee09364bb797966890027f2b2d3db49c8bf8f34)) by michaelangeloio

## [0.99.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.98.0...v0.99.0) (2026-08-13)

### Features

* **graph-status:** report honest indexing state split by code and SDLC surfaces ([f3c9c89](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f3c9c89ad5c1cb0c77f0b41aedd1aecbf90c5076)) by Jean-Gabriel Doyon

### Fixes

* **clickhouse:** grant gkg_app SELECT on system.parts ([0691891](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/06918914228abaaa10c55c2b946e173b1383b9ce)) by Jean-Gabriel Doyon
* **indexer:** retry transient archive download failures before dead-lettering ([f2a87e3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f2a87e32400eae79ad6834710fec7079c0b8c92b)) by Jean-Gabriel Doyon

### Other

* **indexer:** split RetryPolicy into LocalRetry and GlobalRetry ([b1a2e8d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b1a2e8d7b9242902edb7b47618f5f5376801eada)) by Jean-Gabriel Doyon

## [0.98.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.97.0...v0.98.0) (2026-08-13)

### Features

* **e2e:** add reference architecture simulation suite ([dd8fc80](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dd8fc80d9cf3ed58a930af4d5650b45b3378e079)) by Michael Usachenko

### Performance

* **code-graph:** cache canonicalize syscalls in JS module resolver ([5ec978d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5ec978d301fac6f4463ec852947f993f16d12c11)) by Michael Usachenko
* **code-graph:** intern StringPool, StrId-keyed indexes (-30% resolution) ([aa98b0a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/aa98b0a34972902d5a44640f69f41447f6d2fbfd)) by Michael Usachenko

### Other

* **e2e:** create ClickHouse identity via the gkg chart hook ([b4a5331](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b4a533139e931e218a483f3c24e8590cbb7a4b5a)) by Jean-Gabriel Doyon

## [0.97.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.96.1...v0.97.0) (2026-08-12)

### Features

* **e2e:** support external ClickHouse via E2E_CH_HOST ([901e665](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/901e665a9fcbf2d771c0bfd990052787f1311cb5)) by Michael Usachenko

### Fixes

* **ci:** fail fast and isolate per-MR failures in the stale-MR sweeper ([a521066](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a5210665d1129364e9c744c1fb590db203e603cc)) by Andrew Dunn
* **compiler:** apply virtual column filters without requiring the column in select ([f9f6b02](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f9f6b022eb31c8548c7239e14741ffabb97f4b43)) by Aaron Algutifan
* **e2e:** fail setup when dictionary patch cannot confirm DIRECT layout ([7fc0a76](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7fc0a763c88bbb657988784278235ada5f628f18)) by Aaron Algutifan
* **indexer:** heartbeat ack + renew lock so code jobs can outlive ack_wait ([006e3f1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/006e3f1e0dcca8f440f47a27a5888b7f2e1643f1)) by Jean-Gabriel Doyon
* **indexer:** rewrite diff-file extract to CTE + IN-list pattern ([02cbc02](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/02cbc02b24bfa2756a1a91b848e2cfdacb2e6688)) by Michael Usachenko

### Other

* **i18n:** update ja-jp for commit 13c204fa ([e5c9512](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e5c95127056d4a18b017634f55af77d0e194ad40)) by GitLab-Argo Bot
* **prompts:** sharpen Orbit MCP tool descriptions for agent routing ([52d1b1b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/52d1b1b002da936fbcbbd473cd0b35d76d43eaad)) by Dmitry Gruzd (OOO from 2026-08-14 to 2026-08-27)

## [0.96.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.96.0...v0.96.1) (2026-08-11)

### Fixes

* **indexer:** checkpoint oversized repos empty instead of dead-lettering ([9372482](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9372482a34ad74fb007ff614ad25f83e70d3f286)) by Jean-Gabriel Doyon
* **indexer:** skip unindexable archive entries instead of failing the whole repo ([7cd9db1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7cd9db12d293275be38b1fc674449fbb844b624b)) by Jean-Gabriel Doyon

### Other

* **i18n:** update ja-jp for commit 194f138a ([b8bef7d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b8bef7dc1c402d2c3bbb2dce16dfa6ec7141cc6b)) by GitLab-Argo Bot
* **integration:** seeded virtual column resolver for data correctness tests ([6b7a9e4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6b7a9e4a716ef83efaf7ea9e50bb52e6739e3c21)) by Aaron Algutifan

## [0.96.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.95.3...v0.96.0) (2026-08-10)

### Features

* **query:** attach attribution payload to base-query log_comment ([af0baad](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/af0baadbfdd6d629b3d0c801c32aede4a65b4d7c)) by Michael Usachenko

### Fixes

* **indexer:** dispatch enrolled namespaces whose stored traversal path is stale ([c148e92](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c148e929d4fa3f41d0d08d6d9816251940ffbd9a)) by Jean-Gabriel Doyon
* **indexer:** fall back to per-table change detection when the combined query fails ([7be5252](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7be525255e6728d1de455665bddcb7c06b8288be)) by Jean-Gabriel Doyon
* **indexer:** time only the work in code indexing jobs ([70b12d5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/70b12d55f79e2b4fb074060310fa3f7e242400c9)) by Jean-Gabriel Doyon
* **orbit-local:** friendly errors for non-git and empty-git index paths ([7e0f661](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7e0f6614de126cec4e174a78ee261f0585cf8ca1)) by Andrew Dunn
* **release:** unbreak npm publish of signed local CLI archives ([4634dc1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4634dc15a2c6580cea3c5a4d00909270252b5d65)) by Aaron Algutifan

### Performance

* **code-graph:** improve import resolver perf ([9f746fa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9f746fa0164bd87a470d0436df450856385edc38)) by Dmitry Gruzd
* **treesitter-visit:** use memchr for column seeking ([9c05584](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9c05584e81e4b7946ff4c058be17b709d1df5023)) by Michael Usachenko

### Other

* **ci:** revert ai review bot model to opus 4.8 (high) ([4a16347](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4a1634726e5d461f17ada27115ad05f9b365d60b)) by Dmitry Gruzd
* **deps:** bump oxc crates to 0.143.0 ([17a9129](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/17a9129396efd837bedc060a3c0935d39992a21e)) by Michael Angelo Rivera
* **deps:** bump ra_ap crates to 0.0.345 ([3307460](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3307460a99af8ec24a84f2179e1fb6074996228f)) by Michael Angelo Rivera
* **deps:** update datafusion to v54 and duckdb to v1.10505 ([6c17265](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6c17265c50f47f7ee543f693ddc845843dddd5c2)) by Bohdan Parkhomchuk
* **deps:** update rust crate clap to v4.6.5 ([a699adc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a699adc91b1341e1f6a4fbb5a14d8cad790c15a2)) by GitLab Renovate Bot
* **deps:** update rust crate futures to v0.3.33 ([203a020](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/203a020d543f3d17a08624ea2e1c9b1abb39bb7c)) by GitLab Renovate Bot
* **deps:** upgrade Node toolchain to 26 ([6d5c241](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6d5c241424e799e339dc1fcebd10b2ab34408101)) by Michael Angelo Rivera
* **i18n:** update ja-jp for commit 5d6101f6 ([ecb99d4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ecb99d4b739a711a77579d1af747c3ff1f9daf1f)) by GitLab-Argo Bot
* **local:** document the script-free Windows install path ([68d1b1f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/68d1b1f2e5f787e53eedafa98f2a8aafde3a5395)) by Andrew Dunn

## [0.95.3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.95.2...v0.95.3) (2026-08-06)

### Fixes

* **indexer:** calibrate the worker memory budget to observed code-pool peaks ([4396725](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4396725bde32fd039176bb52e43a450d475c5f6d)) by Jean-Gabriel Doyon
* **indexer:** let the dead letter queue keep repeat failures per subject ([5ad6d08](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5ad6d08f9d8e29f7b8884795a1d139c4febdf3d4)) by Jean-Gabriel Doyon
* **orbit-local:** record code indexing failures instead of dropping them ([85442f7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/85442f751ec4f63dd638fcc801ddd5848863412c)) by Michael Usachenko

## [0.95.2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.95.1...v0.95.2) (2026-08-05)

### Fixes

* **code-graph:** skip deeply nested JavaScript instead of crashing the indexer ([f8669f1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f8669f19f6359db98be9c271caf87e0ba0cc459e)) by Jean-Gabriel Doyon

## [0.95.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.95.0...v0.95.1) (2026-08-04)

### Other

* **e2e:** auto-bump siphon, gitlab, and gkg pins to current ([06304fb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/06304fbd48d2fbc29f24e9904586abad44a3b32d)) by Orbit automation bot

## [0.95.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.94.0...v0.95.0) (2026-08-04)

### Features

* **dashboards:** render a dedicated flavor for tenant Grafanas ([62b1a5e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/62b1a5e90743202d9e87653264686727144fc6ce)) by Jean-Gabriel Doyon
* **schema:** track durable unversioned DDL in a persistent snapshot ([73db3f2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/73db3f2ec05a60603c72c5de205e8155e868c729)) by Michael Usachenko

### Fixes

* **code-indexer:** refuse to checkpoint a cancelled code index ([6ba9f48](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6ba9f481e43d5ca0f23b38a01e705788897f6fc7)) by Michael Usachenko
* **e2e:** sweep stale namespaces older than 2 hours at setup ([6bcf5c8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6bcf5c85f41e45c391edd65179db5343cbb76390)) by Michael Usachenko
* **health:** make pod readiness probes local-only ([b867b90](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b867b90921c5c951bf070df645a9d09661524013)) by Dmitry Gruzd

## [0.94.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.93.0...v0.94.0) (2026-08-03)

### Features

* **billing:** add agent and source dimensions to billing metadata ([002bd21](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/002bd213d9d50cc4b1c0fd19e747ecd3442e1c95)) by Sharmad Nachnolkar
* **clickhouse:** ship the ClickHouse setup contract with the app ([d2fcf21](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d2fcf21196a6db33df88f2d98b99fc74f68b483e)) by Jean-Gabriel Doyon
* **orbit-local:** publish local CLI to npm ([09e9adb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/09e9adb3bd7914cfd2aae758e8f484196c6f9ff8)) by Aaron Algutifan
* **query:** correlate ClickHouse queries via query_id ([14273df](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/14273df085049cd762d7d93d50281f09a7682c74)) by Michael Usachenko
* **schema:** support unversioned DDL ([4a4caa8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4a4caa85fef74576d31a9cfaef9d0cb1c8695517)) by Michael Usachenko

### Fixes

* **code-graph:** stop JS fault storm when the repo tree vanishes mid-analysis ([c588479](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c588479398f34397b5e49df86e53e19630a1d3dd)) by michaelangeloio
* **formatter:** return boolean properties as JSON booleans instead of strings ([735f189](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/735f1897bae44bd885a76990cdb4e1cfe1032ed8)) by Michael Angelo Rivera
* **indexer:** aggregate system-note drop logging per block ([c15c7fd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c15c7fd6a47f0b0e40f81e27f93eefe68168c087)) by Jean-Gabriel Doyon
* **indexer:** apply graph tombstones instead of a no-op OPTIMIZE ([fc55471](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fc55471f5b8f2e6961947f6255db16381c4631a4)) by Jean-Gabriel Doyon
* **indexer:** clone migration tables via CREATE AS + ATTACH PARTITION ([fce731a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fce731af7af0fd3ff7214818dd7023eb3520eb8b)) by Jean-Gabriel Doyon

### Other

* **deps:** update rust crate anyhow to v1.0.104 ([71b6e4c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/71b6e4c73c5053b1bcd317378e9c1ab9386dc37f)) by GitLab Renovate Bot
* **deps:** update rust crate async-trait to v0.1.91 ([7f0bad5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7f0bad5f1a636db1649e0c11ebf5424862df8883)) by GitLab Renovate Bot
* **e2e:** auto-bump siphon, gitlab, and gkg pins to current ([0c5a29b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0c5a29b01a87937a5486cfa43206425d0cad6b1b)) by Orbit automation bot
* **e2e:** auto-bump siphon, gitlab, and gkg pins to current ([a091633](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a091633a8669afd280422d1b2105f05801054359)) by Orbit automation bot
* **i18n:** update ja-jp for commit 020c959e ([7e97d20](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7e97d20a9f359a1032e4ab08bdf7a54fe3badd3e)) by GitLab-Argo Bot
* **indexer:** downgrade per-namespace backfill dispatch logs ([0df8870](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0df8870c76762965e7865b5e328e55e607680e4e)) by Jean-Gabriel Doyon
* **indexer:** downgrade per-page and per-message index logs ([c6982ce](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c6982ce65fccc90ec88ff537c5e8ed3d89c3b4a9)) by Jean-Gabriel Doyon

## [0.93.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.92.1...v0.93.0) (2026-07-30)

### Features

* **clickhouse:** add quorum_writes for self-managed replicated clusters ([2bae48f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2bae48f596f9fdd0b63807b5245745370ef84828)) by Jean-Gabriel Doyon

### Fixes

* **code-graph:** prevent crash when a JS module re-exports itself ([b7653c9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b7653c94286fcb0150354ac1a4cce021e1af3fcc)) by Michael Angelo Rivera

### Other

* **deps:** bump oxc crates to crates_v0.142.0 ([aa4bf99](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/aa4bf991c48e5d2cffde87e3918e14675a9f9a5d)) by michaelangeloio
* **deps:** bump ra_ap crates to 0.0.344 ([a7dbe0a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a7dbe0ad1e0eedbbd0a3b8a988f009cdb651abf9)) by Michael Angelo Rivera
* **dsl:** shorten schema descriptions and strip patterns from condensed output ([66f84f8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/66f84f8e81199e9f23d4ca55424b65503f694309)) by Aaron Algutifan
* **e2e:** auto-bump siphon, gitlab, and gkg pins to current ([b893cd9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b893cd9670b1af5c86248c1719897d67a1e16db6)) by Orbit automation bot
* **i18n:** update ja-jp for commit f4a942d4 ([1480aea](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1480aea7685677d3e99a2b5a0354826f44ca2d80)) by GitLab-Argo Bot

## [0.92.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.92.0...v0.92.1) (2026-07-29)

### ⚠ BREAKING CHANGES

* **dsl:** operator-keyed aggregations with optional as

### Fixes

* **indexer:** reconcile stale edges by version instead of per-relationship foreign keys ([e358fbd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e358fbdea0bce0263bba3a89b43ba076ed977fef)) by Jean-Gabriel Doyon

### Other

* **ci:** drop slash-command mention from deploy MR message ([765a670](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/765a6708f26b8d1e7f068b062f3dca4f4b12bb9a)) by Jean-Gabriel Doyon
* **dsl:** operator-keyed aggregations with optional as ([f881783](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f8817830bd9483e65282c9e9038068158b5958bf)) by Aaron Algutifan
* **e2e:** auto-bump siphon, gitlab, and gkg pins to current ([16dfc60](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/16dfc60e479626f6eb1dcf78881f9941c0555291)) by Orbit automation bot
* rename gkg-helm-charts references to orbit-helm-charts ([57cdc68](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/57cdc68b7d86bc38958944a6224b4c27e57778f6)) by Michael Angelo Rivera

## [0.92.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.91.1...v0.92.0) (2026-07-28)

### ⚠ BREAKING CHANGES

* **dsl:** merge min_hops and max_hops into a single hops field

### Features

* **code-graph:** add Zig language support (Phase 1 - definitions) ([cf2cd82](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cf2cd8258d7163206f4c87818e86215e332a70bf)) by Jonathan Bowe

### Fixes

* **indexer:** index transferred projects and groups once at their current path ([7440175](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/744017564890f6ebf77b026bac88ece977a1e094)) by Jean-Gabriel Doyon
* **ontology:** preserve driver-row cardinality in HAS_VULNERABILITY extract ([01f850b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/01f850b765a2fb61817896dad64528e631102a46)) by Jean-Gabriel Doyon

### Other

* **dsl:** group_by keys as strings with fallback ([8a057c4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8a057c48b35fa93ba4bb2a91d715567fb673797c)) by Aaron Algutifan
* **dsl:** merge min_hops and max_hops into a single hops field ([7de0ba6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7de0ba6396c387ca6677f0b406e00790dcb21dc0)) by Aaron Algutifan
* **gitlab-client:** add circuit-breaker wiring tests for CircuitBreakingGitlabClient ([0bbd323](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0bbd3234956885abef774fcbcc632dac19321c7b)) by ANBUCHELVAN GANESAN CSE
* **tools:** compile tool descriptions from versioned YAML prompts ([67cd0c4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/67cd0c4317f2c7dd3a470c5ffee8f8f8a3f9ec24)) by Michael Angelo Rivera

## [0.91.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.91.0...v0.91.1) (2026-07-27)

### Fixes

* **query:** prune traversal paths in subqueries ([a2fbe4d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a2fbe4d69a19923a6dff93f2f679df0d231fd3fa)) by Michael Angelo Rivera

### Other

* **ci:** bump ai review bot models to opus 5 ([4e2f566](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4e2f56608809c057df6475b6fe2f2b5375a33f72)) by Dmitry Gruzd
* **e2e:** auto-bump siphon, gitlab, and gkg pins to current ([a39ac36](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a39ac36eeca844f05576f51fe34e72942052858d)) by Orbit automation bot
* **i18n:** update ja-jp for commit c9939739 ([768d911](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/768d9114c2d89d21f086725d35ce7c50c590c77d)) by GitLab-Argo Bot

## [0.91.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.90.1...v0.91.0) (2026-07-17)

### ⚠ BREAKING CHANGES

* **dsl:** replace op/value filters with operator-keyed objects

### Features

* **ci:** serve e2e SSOT tables from a package registry artifact ([dedaadc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dedaadc49b4aae1c1d8abbc4ae329a05600fade6)) by Aaron Algutifan
* **dsl:** flatten aggregation_sort to the order_by string form ([60b560b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/60b560b3e5eb0acbef0347b5f9162914e2cd7d79)) by Aaron Algutifan
* **ontology:** declarative HAS_VULNERABILITY edge (Package→Vulnerability) ([3c0a884](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3c0a88482d695be594e9e1741accb286334e7564)) by Tim Rizzi

### Other

* **config:** fix stale ClickHouse settings field names in server runbook ([171fdc4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/171fdc4b4c9998f2ca06f395936751128ff1b1b9)) by Jean-Gabriel Doyon
* **dsl:** infer center node in neighbors queries ([c6fc73b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c6fc73b4ae64f3296ed8a46d977dfcd40ebe739c)) by Aaron Algutifan
* **dsl:** replace op/value filters with operator-keyed objects ([cf0cae1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cf0cae1b047e0faf41f019ef7fa644b2be2ec4ae)) by Aaron Algutifan
* **e2e:** auto-bump siphon, gitlab, and gkg pins to current ([1839328](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1839328dbb7126f88e52fb23e170d642bad4ee02)) by Orbit automation bot
* **e2e:** auto-bump siphon, gitlab, and gkg pins to current ([dac0d1b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dac0d1b246c82877634d6fbe0515aa5ecc4ce4db)) by Orbit automation bot
* fixed typo in README.md ([7c3960a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7c3960ae9a7fc5804afe053c6c1fccbbba448255)) by Ayumu Aizawa
* **i18n:** update ja-jp for commit 20f6200c ([e3fbe37](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e3fbe373b0c973afc40cb4a710de4d7a20f2fbf2)) by GitLab-Argo Bot
* **i18n:** update ja-jp for commit 2a86eb58 ([58f9c7b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/58f9c7b880d4ee81a9dc553fcce5653154155d46)) by GitLab-Argo Bot
* **lint:** require "GitLab Orbit" product name in public docs ([c75a214](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c75a21430d343c4373076fc6958d4cb326913c2a)) by Dmitry Gruzd
* **mcp:** document command wrapper tools as the MCP surface ([c810f12](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c810f1263312db6c55951d1388d68e529dd35a86)) by Michael Angelo Rivera
* **ontology:** declare SDLC partition count in the pipeline ([49b4e35](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/49b4e352e7b9cdad4d5f2536b65503103af5c272)) by Jean-Gabriel Doyon

## [0.90.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.90.0...v0.90.1) (2026-07-16)

### Fixes

* **ci:** run the pin-bump job's glab calls as the automation bot ([42bbb41](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/42bbb415873eee575b22df4de950c29311a25cf7)) by Michael Angelo Rivera
* **ci:** stop the project GITLAB_TOKEN variable from shadowing glab bot logins ([7035f11](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7035f11685525495935d8330a8fc7d8f8d3ecd4e)) by Jean-Gabriel Doyon

## [0.90.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.89.0...v0.90.0) (2026-07-16)

### Features

* **ci:** go live with the release deploy MR and mute scans on solo schedules ([ab72632](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ab72632eab7d56fe457222424a7e707ba4a821f0)) by Jean-Gabriel Doyon

## [0.89.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.88.1...v0.89.0) (2026-07-16)

### Features

* **ci:** automate the daily release cut and argocd-apps deploy MR ([50dd47a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/50dd47ab007ae1686e3b75b81747c883b13fbe98)) by Jean-Gabriel Doyon
* **indexer:** cap resource-derived workers by the container memory limit ([ef7ac59](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ef7ac593571ff2c33d25848c11994984ce988edc)) by Jean-Gabriel Doyon
* **indexer:** derive default concurrency from resources ([25bc8bd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/25bc8bd2cb39b8a7d2d71c1b8d228f649c4da9a3)) by Jean-Gabriel Doyon
* **indexer:** derive SDLC datalake batch size from the container memory limit ([d858eae](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d858eae4dd49717b58af49be4a429d02658f3558)) by Jean-Gabriel Doyon

### Fixes

* **ci:** run advanced SAST in security stage ([fd42a90](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fd42a90942459c073b80cd42cee4100a34ec5f2f)) by Jean-Gabriel Doyon
* **indexer:** give schema-version writes a unique dedup token ([fd7ec5e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fd7ec5eb938a3aafdcdd71738714d7ac2d07fb72)) by Jean-Gabriel Doyon
* **indexer:** hex-encode raw-binary commit SHAs before Arrow decode ([f5779b0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f5779b075aa0831fa4982ea6324f4e6b2faa727f)) by Jean-Gabriel Doyon
* **indexer:** sweep stale code rows per namespace ([6dee62b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6dee62bb401b2eae31393af0b5b38ee5255c8ab0)) by Michael Angelo Rivera

### Other

* **ci:** add scheduled e2e pin-bump automation ([62b41c5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/62b41c57d9a66486600eb2bb833d40ce5671281a)) by Michael Angelo Rivera
* **dsl:** unify query DSL on the nodes array ([7007a2b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7007a2b419cf61c4a1dc23b5e7f7f1c1a9a3e2bb)) by Aaron Algutifan

## [0.88.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.88.0...v0.88.1) (2026-07-15)

### Fixes

* **indexer:** count code coverage by top-level path set, not per-row arrayExists ([3cb24f6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3cb24f6264ff690b183ad63c6d0e58ddde9955e6)) by Jean-Gabriel Doyon

### Other

* replace standalone "Orbit" with "GitLab Orbit" in docs/source ([4cc3a7f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4cc3a7fe023c127d6ba98a5e49ac9c02e76433ef)) by Fiona Neill

## [0.88.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.87.0...v0.88.0) (2026-07-15)

### Features

* **dsl:** simplify order_by to compact "node.property" string ([52a8089](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/52a80893d3d4ccd171d349d1cf7641798699d7df)) by Aaron Algutifan
* **indexer:** add namespace storage snapshots ([bb67ecb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bb67ecbe858f4c99399c488ec0be64656edf54dd)) by Jean-Gabriel Doyon
* **indexer:** manage auxiliary tables and refreshable views ([f423882](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f423882c7e9d54e9a4b14da244e26c6e60988862)) by Jean-Gabriel Doyon
* **localization:** added Argo Translation YAML ([f91b129](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f91b129be5515b03a1101deef022b96a9f35ebfa)) by Jack Cole
* **ontology:** add note-gated 'none' migration ledger scope ([a9be551](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a9be5515b917b2c12ff4d4422c21364a8b0ee154)) by Jean-Gabriel Doyon
* **ontology:** compile unversioned tables and refreshable views ([752b297](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/752b297150b5b49c8181361347282c3904ff4c02)) by Jean-Gabriel Doyon
* **orbit-local:** add native `repo-map` subcommand ([92d6566](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/92d65660416503030c22c3de0ad48eac62319550)) by Dmitry Gruzd
* **profiler:** add flag to execute query & emit response for evals ([52392ee](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/52392eecb63a9a601ad3b5802ba9faee5d6ea820)) by Aaron Algutifan
* **schema:** clone unchanged tables and re-index only invalidated entities on migration ([e4ee20e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e4ee20e40d0b86e7630cf27d16c4f5179fd2d499)) by Jean-Gabriel Doyon
* **server:** shape named-query catalog for the preset dropdown ([5919ef5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5919ef5433212d52c5c29f567a2d8dfb0185b7c1)) by Aaron Algutifan

### Fixes

* **query:** serialize truncated date group keys as date strings ([6ceba38](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6ceba380edb587d35de0ba70fbaa96e0633bda43)) by Michael Angelo Rivera

### Other

* **deps:** update oxc to crates_v0.139.0 and oxc_resolver to 11.24.2 ([66d51f2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/66d51f20fd6daf8574ba6d0b3efa5808121f53b2)) by michaelangeloio
* **deps:** update ra_ap crates to 0.0.342 ([9fc8a99](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9fc8a994bee707ce58cce4c26919fa2994f3944f)) by michaelangeloio
* **deps:** update rust crate comrak to 0.53.0 ([cedd9d7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cedd9d70605a2b75d99ed383793ab7d7faa0cfab)) by GitLab Renovate Bot
* **deps:** update rust crate comrak to 0.53.0 ([ad79a28](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ad79a287f44ada2eb6333253c64fc219d4fc7ab3)) by GitLab Renovate Bot
* **deps:** update rust crate config to v0.15.25 ([a2ef187](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a2ef18716e7682c656efad40c3c3b672006da607)) by GitLab Renovate Bot
* **deps:** update rust crate duckdb to v1.10504.0 ([a011fc7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a011fc7f2b91571420a98aa46ec8c409560e28fe)) by GitLab Renovate Bot
* **deps:** update rust crate indicatif to v0.18.6 ([ce499fe](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ce499febfa178a9d4ce340ba74a5af03c4d852a5)) by GitLab Renovate Bot
* **deps:** update rust crate insta to v1.48.0 ([4f0ed22](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4f0ed229681beaaae9de71759e8d080568e8dfad)) by GitLab Renovate Bot
* **deps:** update rust crate quote to v1.0.46 ([1e6f31a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1e6f31a0c447a91ab4bf717ad6cc859113d39f07)) by GitLab Renovate Bot
* **deps:** update rust crate rand to v0.10.2 ([a9eb548](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a9eb548e2bc63e6c351440e305e618cee159f2c2)) by GitLab Renovate Bot
* **deps:** update rust crate rmcp to v1.8.0 ([71900f2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/71900f2f5f3842b18fb6893faa7ccfd96325ddb6)) by GitLab Renovate Bot
* **deps:** update rust crate rustc-hash to v2.1.3 ([4bed10c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4bed10c062081ecc0c6e1a87b2e0d6427cbf7dfb)) by GitLab Renovate Bot
* **deps:** update rust crate toml to v1.1.3 ([d187177](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d187177d52954732c2b7fdda719f1d55422bc354)) by GitLab Renovate Bot
* **deps:** update rust crate triomphe to v0.1.16 ([0e4a359](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0e4a359995f20adb9672b885d1fd30ab5e5a605e)) by GitLab Renovate Bot
* **deps:** update rust crate uuid to v1.23.4 ([25f22b3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/25f22b3dceaab21131e8bf361bbe3c29e153fc44)) by GitLab Renovate Bot
* **e2e:** bump all e2e image and chart pins to current ([e8664f7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e8664f714625e926b664178bf7a9160a49762688)) by Michael Angelo Rivera
* **e2e:** bump gkg chart to the 1.x line ([15b14cb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/15b14cb2a9e97999728e6f9c5d494fa81a482b62)) by Michael Angelo Rivera
* **i18n:** refine directory watched by Argo ([d7afdc9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d7afdc92f564a283fcb2797fd1044f297e6ee642)) by Lauren Barker
* **i18n:** update ja-jp for commit 038f1e50 ([9b143aa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9b143aaa8a7a60756fc6fd337a45797e4e093be9)) by GitLab-Argo Bot
* **i18n:** update ja-jp for commit 2a015e84 ([a5fc484](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a5fc484aae6c184f0f2917e2f6596f26954abab4)) by GitLab-Argo Bot
* **indexer:** compile stages from source-owned fields ([8f740b6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8f740b685b87525dec02b3bcdb20c20dfdb0bc98)) by Jean-Gabriel Doyon
* **indexer:** declare topic subscription policy in module code ([7d63d2f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7d63d2fc350bd3f3cb4d183cfbf6256ee9588314)) by Jean-Gabriel Doyon
* **indexer:** remove the duplicate batch contract ([b925a26](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b925a261cefbee6fd7cf0e6540a0eaf40eb0f733)) by Jean-Gabriel Doyon
* **indexer:** separate extract lookups from transform properties ([d6e3940](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d6e3940395ef5e8993fcdcfbff4ead6e24fd424a)) by Jean-Gabriel Doyon
* **migrations:** add ADR 017 for clone-based non-blocking migrations ([ccffe4f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ccffe4f09e670066394e956bb674e41a6a565605)) by Jean-Gabriel Doyon
* **ontology:** unify entity ETL into declarative pipelines ([4f33796](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4f33796f02800f3368af720d095fc9773afa8782)) by Jean-Gabriel Doyon
* run docs Hugo test with latest docs Hugo container image ([8628aed](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8628aed96c276cb9ab808471f3091becc8731775)) by Evan Read
* **templates:** teach issue and MR templates the Orbit label taxonomy ([2ed9a05](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2ed9a05521fa8d5e4f2c9d3e23b3f47f7b74f1cb)) by Michael Angelo Rivera

## [0.87.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.86.0...v0.87.0) (2026-07-09)

### Features

* **orbit-local:** add `orbit skill [path]` subcommand ([a378b8e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a378b8ee9d5541a97aef8bb4d8ee7c2a37bf8fd9)) by Dmitry Gruzd
* **schema:** add migration ledger and retire schema-version-check ([058b698](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/058b6984458bcae567e9ed493bf92f0657552757)) by Jean-Gabriel Doyon
* **server:** add named query discovery RPC ([147f373](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/147f373a6172be5aec6e714ae6bea86da58e880b)) by Aaron Algutifan
* **skills:** add standalone orbit-local skill ([13ecc7b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/13ecc7bd6d6b5306df395c9cf7b7cc20074ddb69)) by Dmitry Gruzd

### Fixes

* **code-graph:** resolve Python imports from outside the source root ([85179f8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/85179f8e3edfefe622f8f9387b968fa13262f2c2)) by Michael Angelo Rivera
* **compiler:** show full candidate lists in enum-rejection errors ([f65c4ac](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f65c4ac9d610b945809bb879a6c9b8513c4d3a40)) by Aaron Algutifan
* **indexer:** hex-encode bytea columns so binary bytes cannot poison the Arrow batch ([7e63339](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7e633399f565c024e142423ca93105b95b105eac)) by Jean-Gabriel Doyon
* **integration-tests:** resolve Iglu schemas offline in snowplow micro test ([b7745ba](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b7745bad4023063b11baafa166a03e2514dc6035)) by Michael Angelo Rivera

### Other

* **adr:** add Orbit + Duo Agent Platform integration (ADR 006) ([ea4eae3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ea4eae385129c7f3902423544e9a604eccf91aba)) by Michael Angelo Rivera
* **deps:** update rust crate bytes to v1.12.1 ([d5fb45c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d5fb45cf5ee3293ebf0acbb5bdcae6c39c159cf1)) by michaelangeloio
* **deps:** update rust crate cargo-util-schemas to 0.14.0 ([2aaf30c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2aaf30c0e9fa7528f12646cd7772666c4852d6f2)) by GitLab Renovate Bot
* **deps:** update rust crate ignore to v0.4.27 ([9b15686](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9b156866795b7b5615d255299da2e9c29770aeb9)) by GitLab Renovate Bot
* **i18n:** update ja-jp for commit 5f643e2f ([642d1cb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/642d1cb86da0dee635db94ef6db7355cae9f3723)) by GitLab-Argo Bot
* **i18n:** update ja-jp for commit b9c32e8a ([c733ee9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c733ee94868bd751f231755d51c2c431cc07b85a)) by GitLab-Argo Bot
* **indexer:** derive branch is_default tag from the ontology ([e09a26a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e09a26a3d01baaa32352a685168b036924dffe6c)) by UJJWAL SINGH
* **ontology:** remove orphan edge declarations DETECTED_IN, FROM_BRANCH, TARGETS ([799e578](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/799e5787d5b6fe950aaed84e1ef0b76ec1ba3b5d)) by Jean-Gabriel Doyon
* **orbit:** add issue vs work-item entity pitfall ([0f79b01](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0f79b0124677fe890b64f8d8d774c00aea910d24)) by Bohdan Parkhomchuk
* **remote:** document group IP address restrictions for query results ([fc74177](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fc74177e795cb1af72c982d197b3316eb9d1064f)) by michaelangeloio
* **review:** adds puml drawings and review materials ([99f0ff3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/99f0ff3d2c88fe91367d9505688920bb5728f273)) by Brian J Greene
* **skills:** sharpen ast-grep and related-repositories triggering ([5e3fd63](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5e3fd63a4c27e3bdbc9b759a77529dbfa7566ce9)) by Dmitry Gruzd
* **templates:** align issue/MR templates with Orbit rebrand ([22f12b0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/22f12b08d71d2f542034193c85e7934a245a0ab9)) by Michael Angelo Rivera

## [0.86.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.85.1...v0.86.0) (2026-07-07)

### Features

* **gkg-server:** add named query definitions compiled against the ontology at build time ([71efc4c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/71efc4c461362708764845d2714685d561704875)) by Aaron Algutifan
* **gkg-server:** execute named queries by name over gRPC ([37c8fc5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/37c8fc5030e0305e5deb8c142dd309baa20cca4c)) by Aaron Algutifan
* **indexer:** deterministic logical-bytes meter for graph writes ([89e99f2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/89e99f24502d38be8733b37fa023c23b690c6e06)) by Jean-Gabriel Doyon
* **indexer:** reconcile NATS messages stuck after max_deliver exhaustion ([59a6fe2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/59a6fe28620188556a4d880ed4e8e2ffbbb31053)) by Jean-Gabriel Doyon
* **indexer:** two-axis NATS versioning with idle-release GC ([87aa2b8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/87aa2b82a37e48a7655fa649491b83b0f7de680f)) by Aaron Algutifan
* **server:** report cluster health as migrating during schema migration ([33670e3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/33670e32e5f4806c57025ed825a75dbbeae3e37d)) by Jean-Gabriel Doyon
* **webserver:** report migrating readiness state during schema migration ([803d255](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/803d2558ec2fb3fd13eeebdab6488b44f23e787c)) by Jean-Gabriel Doyon

### Fixes

* **orbit-skill:** repo-map helper script robustness and test gaps ([7ce2b6a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7ce2b6a3c0ab95c97c6d33c61064cdd9ba2254f9)) by Dmitry Gruzd
* **query-engine:** align graph_query schema with compiler limits and path types ([730ed57](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/730ed576fc86c113fecf47405c7e788f1d3190fe)) by Dmitry Gruzd
* **query:** replace offset cursors with keyset pagination ([fd96455](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fd964559121239e4f2b7b086bde72badd9817d8b)) by Michael Angelo Rivera

### Other

* **cookbook:** reimagine as a prompt-first library ([a77fbf6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a77fbf65066c70f2376009babad306d563e1ac2e)) by Meg Corren
* **deps:** fix cargo-audit and cargo-deny advisory failures ([4bf2db9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4bf2db97a5526b1979c71dfedb32bed8a3afe217)) by Dmitry Gruzd
* **docs:** lint root and docs/dev markdown, not just docs/source ([0b0edd0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0b0edd0a6424315662dabf1820b98f4c8ce6f4fe)) by Dmitry Gruzd
* **orbit-skill:** fix query-language options/path-types, surface token operators, tighten SKILL.md ([ff408d2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ff408d294c2517c1ec7e9c4379d91f1fe984849f)) by Dmitry Gruzd
* **xtask:** add build-time crate-map drift check ([d49241d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d49241d6af406bd94aef14b26c8f920395d5a3ab)) by Dmitry Gruzd

## [0.85.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.85.0...v0.85.1) (2026-07-06)

### Fixes

* **e2e:** re-bump gitlab pins with puma bindIp6 pinned off ([4b8519a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4b8519a49ee114c6bbc4f9991039c2eb2a1150b6)) by Michael Angelo Rivera
* **indexer:** coalesce full-index data writes via async_insert ([7eb1b95](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7eb1b9504e1989c5d203a948767b0bce31b3999b)) by Michael Usachenko
* **indexer:** prune edge enrichment CTEs by traversal_path ([8881a5a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8881a5aafe2a15853c5c624de2a4bb602e62709f)) by Jean-Gabriel Doyon
* **ontology:** declare missing edge variants and enforce them at load time ([fc90a1c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fc90a1cadeec22451f5a3655cd88481c9f7ca6a6)) by Michael Angelo Rivera

### Performance

* **e2e:** parallelize deploy, gate diagnostics, prebake robot image ([022acf5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/022acf52a2011e14765a516dc5d461a6e47f4810)) by Michael Angelo Rivera

### Other

* add agent playbook for adding data to the knowledge graph ([444db65](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/444db653aa18281993cbe26425f94a3c239e36d4)) by Tim Rizzi
* **agents:** fix drift in agent docs and crate map ([9b67d4f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9b67d4fbad78bcb184ec9e402049cab8126fb7e7)) by Dmitry Gruzd

## [0.85.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.84.1...v0.85.0) (2026-07-03)

### Features

* **indexer:** sweep stale code rows once after the backfill drains ([82020e6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/82020e641c3388ac45e0c9a9aed19c4abacbef0a)) by Michael Angelo Rivera
* **ontology:** add PackageFile node and package-file edges ([3f904ec](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3f904ec78007c5d01534c2ec644f3b532a9fd952)) by Tim Rizzi

### Fixes

* **indexer:** skip stale cleanup on first code index and async-insert tombstones ([5bc6b91](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5bc6b910f69e514c2e0194f0a5a9a86c03fe29ed)) by Michael Angelo Rivera
* **indexer:** support automatic schema rollback (re-activate or rebuild) ([72db035](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/72db0350586edfa2613db09f5e9e0c9f6a552dae)) by Jean-Gabriel Doyon

### Other

* **e2e:** bump siphon, gitlab, and gkg pins to current ([a7a2ec1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a7a2ec14b9c9c98cad8ffec5ae6ed6196627f905)) by michaelangeloio
* **e2e:** revert gitlab pins to last-green build ([e2294aa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e2294aa0fec1d66f2fb2a54ec26c1ed6c6721090)) by Michael Usachenko
* **schema:** bump schema version to 78 for a clean post-fix reindex ([e5f7e44](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e5f7e447f20c8177b3336f1d26e8f3acbb01d58a)) by michaelangeloio

## [0.84.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.84.0...v0.84.1) (2026-07-02)

### Other

* **ontology:** break-glass disable table partitioning ([6c2f3d1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6c2f3d1a5e56ecf4694ee965ae80bb08d1c180c4)) by Michael Usachenko

## [0.84.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.83.1...v0.84.0) (2026-07-02)

### Features

* **code-graph:** add Scala Phase 2 - import resolution and cross-file references ([d4181ad](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d4181ad364cbc2af0adfd5096a5532e148d53e73)) by vivek shukla
* **compiler:** push down partition-bucket predicate for namespace-scoped queries ([672c096](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/672c0967c96417f8143071aafb23847c6266ee09)) by Michael Usachenko
* **ddl:** force-merge stale parts on partitioned tables ([0930f96](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0930f9607c86253c894bfebc223df95e7911b411)) by Michael Usachenko
* **indexer:** dispatch namespace indexing on CDC update events ([c00ea99](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c00ea99f1a97c8fdfc0071501face24f781a3b7b)) by Jean-Gabriel Doyon
* **indexer:** remove SystemNotes feature flag now that it is enabled globally ([5588fcd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5588fcde6e126dacd3f6413294dbf9193f2b8943)) by Jean-Gabriel Doyon
* **ontology:** add Dependency node and DECLARES_DEPENDENCY edge ([54c81f2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/54c81f22e1bbb761d2d67ca703205a359ff5a7fb)) by Tim Rizzi
* **ontology:** opt-in partitioning via include list ([2c0bb41](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2c0bb41515c7d7710005a35aacea81b3e7724c77)) by Michael Usachenko
* **ontology:** partition namespaced graph tables by hashed top-level namespace ([5f93557](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5f9355752d7ed0e94514a9117617aebaa7fc4ad4)) by Michael Usachenko
* **ontology:** source MERGED_AT_COMMIT from merged_commit_sha FK ([b1c8188](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b1c818852b2bc67232cf12b57533bb9cf477e65b)) by Dmitry Gruzd

### Fixes

* **code-graph:** resolve relative re-exports in package __init__ ([cb089ae](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cb089ae4fbcd0d030e5aa6941ea2c9944eafbc6c)) by Michael Angelo Rivera
* **code-graph:** stack-overflow hardening for code parsing ([4086295](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/408629558e89726a3886136dee3c2c834b447799)) by Michael Usachenko
* **deps:** ignore quick-xml RUSTSEC-2026-{0194,0195} advisories ([f513f16](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f513f1678256fb2116ab6405dd86fd3c6e5c3ec8)) by Dmitry Gruzd
* **indexer:** floor + cap code-write coalescer, gate lane on parsable files ([c003ba2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c003ba297e3df35b20ca0eb87e7e03eaef80563c)) by Michael Usachenko
* **indexer:** isolate each run's repository extraction directory ([4bc915e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4bc915ead5aa182e6f3cb84aa9d8a8fa5d4e430d)) by Michael Usachenko
* **server:** use git-describe for compiled-in version fallback ([804c33a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/804c33a4e08d13fb93c23c539e241314f24d1e84)) by Dmitry Gruzd

### Other

* add .agents/skills symlink to .claude/skills ([f6327c0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f6327c009d99b780619dbe3c5230c6af026bc53c)) by Dmitry Gruzd
* add click-through demo link to index ([ae186d1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ae186d15f6f29d48a07a5c180789d5db4ee36170)) by Itzik Gan Baruch
* add group and type/milestone prompts to MR template ([e4561f2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e4561f200a9352ec22c0e311775aba6f0ace811e)) by Dmitry Gruzd
* **agents:** split root AGENTS.md reference tables into docs/ and crates/code-graph ([292562f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/292562fd9f8c35ae5a8da064224b948989678629)) by Dmitry Gruzd
* **cargo:** bump workspace resolver from "2" to "3" ([41329f8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/41329f83ee1b039fe4b35fcabebfeff50ddc5eea)) by Dmitry Gruzd
* **compiler:** make partition tests tolerate a disabled partition config ([5df63c6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5df63c67344262bd8622eff93c40467ec9f7a303)) by Michael Usachenko
* **deps:** remove dead workspace dependencies and add unused-deps CI check ([04abe10](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/04abe10f58c4a21d841f4f55bdf701a99bdac1d1)) by Dmitry Gruzd
* **deps:** update rust crate rustls to v0.23.41 ([68da26f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/68da26f3a096f0071f06d0e263a9034f39e8adcf)) by GitLab Renovate Bot
* **deps:** update rust crate smallvec to v1.15.2 ([5e8da4c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5e8da4c8e3e5b30228f6bc819c66f5a30c45a087)) by GitLab Renovate Bot
* **deps:** update rust crate syn to v2.0.118 ([c152fe4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c152fe4d51b1b0198cf107df3eb0b75519e8c54e)) by GitLab Renovate Bot
* **deps:** update rust crate uuid to v1.23.3 ([6a38a83](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6a38a839aecc3dc8f21c88c5a88b0c8b2533ba07)) by GitLab Renovate Bot
* **e2e:** bump gitlab pins and raise code-backfill budget ([29e43e4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/29e43e475c0767856f6b63d5a2d6b1780afca102)) by Michael Usachenko
* **e2e:** raise Epic hierarchy indexing budget to 240s ([b5e0bde](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b5e0bdec78dd41c02fb91901e71684dd1e213e36)) by Michael Usachenko
* **i18n:** [Translation] Update ja-jp for commit 1cb00110 ([09de302](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/09de302c6f222f825324072a7f1520d06a72b2f1)) by Lauren Barker
* **i18n:** [Translation] Update ja-jp for commit afd66d78 ([d8d25c0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d8d25c0f88ed921a57cbe7fc8bedc3be68218e19)) by Lauren Barker
* **i18n:** [Translation] Update ja-jp for commit cfd4cdad ([4ef5abd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4ef5abdf59268d385b0b56ebff08db843a7ae9eb)) by Lauren Barker
* **indexer:** harden merged commit scenario ([4b755f2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4b755f2ec6d6003e046a30de0f60ba40aba28dd5)) by Dmitry Gruzd
* **indexer:** migrate remaining dispatcher tests to YAML scenarios ([1a72379](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1a72379d434b1afd2af97f8ba96315eaf7c6fb72)) by Jean-Gabriel Doyon
* **indexer:** port dispatcher tests to declarative YAML scenarios ([b1302b5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b1302b581f38c86798e8ee546521692bb0b07415)) by Jean-Gabriel Doyon
* **indexer:** port windowing, targeting, and stale-edge tests to YAML scenarios ([e34dfe3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e34dfe32f2ca8043ac668f851ad0d37058c9164d)) by Jean-Gabriel Doyon
* **ja-jp:** fix ベータ status label consistency ([94b053c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/94b053cb21a0528020be1cdbc78c7d10fdcb7aae)) by Lauren Barker
* **ontology:** cap description length ([60e8c5d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/60e8c5d4f28a289dc6eaba9b04d34ba212266018)) by Dmitry Gruzd
* pin commitlint via lockfile to fix mr-title-check ([1978dd5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1978dd5a62f7dc4e5d837a519c03c5fb7318f1f8)) by Dmitry Gruzd
* **test:** remove dead dependency-proxy branches from integration jobs ([5f0c047](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5f0c0478f80cba446a54bd08b4511bac03794664)) by Dmitry Gruzd
* **test:** unify ClickHouse version to 26.2 across all CI jobs and tests ([131eaac](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/131eaac2e202ed2de64dc47e873656ae62ca1385)) by Dmitry Gruzd

## [0.83.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.83.0...v0.83.1) (2026-06-30)

### Fixes

* **config:** name required by Helm chart configmap ([07b88af](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/07b88afe196d15fa184505a83903d251697e7a33)) by Michael Angelo Rivera

### Other

* **deps:** update rust crate regex to v1.12.4 ([fa6eb69](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fa6eb6976aaf5e0cddef4aeb643a6a4c511ebf1d)) by GitLab Renovate Bot

## [0.83.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.82.0...v0.83.0) (2026-06-30)

### Features

* **code-graph:** add Scala language support (Phase 1 - definitions) ([e0a7d83](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e0a7d83bcccd1a01779134a024c023b06b76e3ff)) by vivek shukla
* **code-graph:** record file size_bytes on gl_file ([cfbbb4b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cfbbb4b8b905398e57ed2de6281a77333231073b)) by Michael Usachenko
* **indexer:** bin-pack small backfill code jobs into a [secure] writer ([62c79a7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/62c79a713656fea8ac0040bf300d1ee9b2545c71)) by Michael Usachenko
* **indexer:** dead-letter timed-out jobs, retry transient write failures ([78e0c0b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/78e0c0b435b7f62299952478431cf3ba5abbd62c)) by Michael Usachenko
* **indexer:** dispatch namespace changes incrementally ([f5a5847](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f5a58478b8b71a1a106db880a79bb68bec6a254b)) by Jean-Gabriel Doyon
* **indexer:** entity-level incremental SDLC dispatch ([07b22e8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/07b22e82462704308f5c34ef8651fdf00e5d9929)) by Jean-Gabriel Doyon
* **query-engine:** surface valid candidates in validator errors ([02cf79a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/02cf79a95ad9fe623d60f87a39159f4f0eda165c)) by Dmitry Gruzd

### Fixes

* **code-graph:** resolve Python re-export imports to definitions ([e824024](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e8240246826b23998f4449421969b47d141dfee9)) by Michael Angelo Rivera
* **indexer:** reclaim inflight slot on dropped code-index commit ([8eda29f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8eda29f620ab79ac4317d036f2dd19fcab79a22e)) by Dmitry Gruzd
* **tools:** accept entity_types alias in get_graph_schema ([d553ee6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d553ee64b5ad644c937214651903b1bfe8bbc919)) by michaelangeloio

### Performance

* **indexer:** bound per-repo disk to 2GB, fix partial-extraction leak, raise concurrency ([b34b437](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b34b43705a534695c466dc8a7ee0cde2801de57c)) by Michael Usachenko
* **query:** scope a query's authorization filter to its resolved namespace ([6bdfd35](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6bdfd354dd40e8383855a5aa82a3ac3564055cbc)) by Michael Angelo Rivera

### Other

* **code-graph:** deny bare allow attributes without reason ([f06463a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f06463abe7415ee0691b302657997e9460ae4863)) by Dmitry Gruzd
* **config:** rename default.yaml to example.yaml ([36c8fda](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/36c8fda01c33b353ac134904602156e16735818b)) by Michael Angelo Rivera
* **deps:** bump oxc to 0.137.0 and oxc_resolver to 11.21.3 ([b10c637](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b10c637c494fceab201a2eb96832b55dfc7eca61)) by Michael Angelo Rivera
* **deps:** bump rust-analyzer (ra_ap) crates to 0.0.340 ([3e0017d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3e0017d8c57580f4bec7c88383d81b9b9f298087)) by Michael Angelo Rivera
* **deps:** update rust crate config to v0.15.24 ([fed455a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fed455ac3664dc4c705b254bf9bff4bb1579133b)) by GitLab Renovate Bot
* **deps:** update rust crate prost-types to v0.14.4 ([52f5d64](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/52f5d6479d6e68aa32c97890e67d6943793aea79)) by GitLab Renovate Bot
* **i18n:** [Translation] Update ja-jp for commit 600c7593 ([9396504](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/939650422f5a4ebb0e7fcb1e3536f39fb989df68)) by Lauren Barker
* **indexer:** unify retry/backoff loops behind one engine harness ([28d50e1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/28d50e1121bb18b2b4d1e1c38e25669f536c9ea2)) by Michael Usachenko
* **local-dev:** align fresh-droid GKG setup with GDK ([0adab5f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0adab5f3daeb4d2bd63d013b88964b0c79dbf2ed)) by Dmitry Gruzd
* prune low-value comments across the codebase ([656ac37](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/656ac370168690d5fc4570487a94afaf69fbf1e0)) by Michael Angelo Rivera
* **remote:** add Orbit permissions section with role requirements ([549c89b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/549c89bfaa72bc1254e8a387fb54dc66a8f914cd)) by Michael Angelo Rivera
* **skills:** expand remove-llm-comments with tighten/de-dup/redundancy cases ([d2e5d1e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d2e5d1e8879983be14894922b74067ef1d7f5f0e)) by Dmitry Gruzd

## [0.82.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.81.0...v0.82.0) (2026-06-26)

### Features

* **indexer:** dispatch sdlc indexing on namespace enable ([10417d1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/10417d16617606a2dcbfe07d1dfc47a9ceb7bc50)) by Jean-Gabriel Doyon
* **ontology:** add reindex source metadata ([60edfdb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/60edfdb3c92f6883495c6fe793dd8517fb05a69f)) by Jean-Gabriel Doyon

### Fixes

* **indexer:** exclude non-top-level namespaces from migration completion gate ([01e9fb3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/01e9fb34b906a9e2404b5d6ebf9877133ee7f02a)) by michaelangeloio
* **indexer:** scope coverage telemetry to top-level namespaces and log gate skips ([3ffac29](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3ffac29ab26256a74fd6da1a685416cb7f29baec)) by Michael Angelo Rivera

### Other

* add data retention and deletion section to how-it-works ([3e2902e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3e2902eb6756ef487619dc29934deb01ead1e3a9)) by Michael Angelo Rivera
* **adr:** add orbit monetization engineering (ADR 007) ([63d2beb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/63d2bebda86be15df1e086f11563c7c5b0588805)) by Michael Angelo Rivera
* fix orbit-query fence tags and add Definition.content example ([9f6efd1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9f6efd1e9d2eb590195aa25de9ef41153cfc9ace)) by Michael Angelo Rivera

## [0.81.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.80.0...v0.81.0) (2026-06-26)

### Features

* **indexer:** support targeted SDLC indexing requests ([f7a9e8e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f7a9e8e14180f1a0cc125e5edd15d24728b8b22d)) by Jean-Gabriel Doyon

### Fixes

* **code-graph:** resolve Python source-root imports ([64c123f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/64c123fc78e2e51e7ae77b42e40db132eeb7429d)) by Michael Angelo Rivera

### Performance

* **compiler:** dedup edges and filter-only nodes with FINAL ([9d89c02](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9d89c02266d192ed8afaa94404c93797bbb0376c)) by Michael Usachenko

### Other

* **agents:** add ontology single-source-of-truth and generic-hook rules ([f029dc2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f029dc22443ca259abe5ef776d0bb951e4703e7a)) by Dmitry Gruzd
* **ci:** add warning-mode narration + MR-description lint gates ([1e5c301](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1e5c301d99f14e32dd6d844452d95c650924df02)) by Dmitry Gruzd
* **cookbook:** add fetch source code recipes for File.content and Definition.content ([ffcfdc8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ffcfdc85cbab23b542ab97f93cfce7b32076db01)) by Eszter Kovacs
* **e2e:** bump siphon and gitlab pins to current ([c1d1807](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c1d18074c5a24d3aff03413b8462fb5da6760d24)) by Michael Angelo Rivera

## [0.80.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.79.0...v0.80.0) (2026-06-25)

### Features

* **code-graph:** add Lua language support to the v2 code indexer ([9af05ef](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9af05efbac60fb8da13792bfb71f4c3e74b16ff4)) by anush
* **code-graph:** add Swift language support ([#765](https://gitlab.com/gitlab-org/orbit/knowledge-graph/issues/765)) ([bd91e8d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bd91e8d373faee12649f7070a54a915cc753a514)) by anush
* **code-graph:** record per-file skip/fault reason on gl_file ([d4912df](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d4912df8bfe949142f8ee665d0fbf3533fa4282d)) by Michael Usachenko
* **indexer:** hard wall-clock timeout for code indexing jobs ([318b3e0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/318b3e0bf095e8a4ebfa427c5d1c6b2bdb6095f2)) by Michael Usachenko
* **orbit-local:** add --db flag to orbit index ([c5f2e37](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c5f2e37522c02bcad347fa6cd1300315faf6f8c9)) by Michael Usachenko

### Fixes

* **code-graph:** python __init__.py at root must not emit module scope ([bfa5889](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bfa58899822eb6ff74673f4c9e27feb4e9d6bb0f)) by Anna Tchijova
* **code-graph:** route missing ast cli extensions ([eb419af](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/eb419af2551f4cbaa088da96159d1c6de802bb88)) by Joseph Karam
* **e2e:** use current scheduled-task names in dispatcher config ([661e309](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/661e3092ddb998067ed2ecd3c7a91548ee6a2708)) by Michael Usachenko
* **indexer:** correct inverted MENTIONS edge direction in system-note transform ([10e3a56](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/10e3a5663c84dfa6359dba3a8d5558ecbd14d879)) by Dmitry Gruzd
* **ontology:** emit REOPENED edges from resource_state_events ([c601f56](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c601f5617f6c71e44669bcb7c30b4d8823c4f612)) by Dmitry Gruzd
* **server-config:** truncate sub-second precision in cron schedule to prevent drift ([012164d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/012164d777344beed02392711c9e6e6bdae74acc)) by Dmitry Gruzd

### Performance

* **indexer:** skip soft-deleted source rows on full SDLC re-index ([fcbd959](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fcbd95948d0138162ea709dcf500c743cf687052)) by Jean-Gabriel Doyon
* **indexer:** stream code-graph writes to bound indexer memory ([bd40170](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bd40170714bb7ae06f793b3e30bada9e443774fe)) by Michael Usachenko
* **schema:** reduce timestamp and edge source_id storage ([cba4fb3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cba4fb356a9d3b37fb90e4da723e386f65629c06)) by Michael Usachenko

### Other

* **code-graph:** replace BatchSink trait with Fn callback ([b81b257](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b81b257f77dfa865dc83a451f4721e611ff1eb5f)) by Michael Usachenko
* **code-graph:** unified file stream as the single filtering surface ([44de863](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/44de86393ffafa6d16484fb1072124569759d652)) by Michael Usachenko
* **docs:** validate Orbit examples ([7c5792e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7c5792e75dad6c56aac75f04006565e908dd538f)) by Michael Angelo Rivera
* **indexer:** collapse Destination to ClickHouseWriter ([96a3251](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/96a3251abffb7a41f8aec3591351bdbb097f80de)) by Michael Usachenko
* **indexer:** move scheduler and dispatch into orchestrator module ([43c182c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/43c182c46dfbb0f2ba3a3d454331eb9fad878d6b)) by Jean-Gabriel Doyon
* **indexer:** restructure orchestrator into trigger models ([d355e22](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d355e2232cf36719f0b8c61fd3de84d71f6435cb)) by Jean-Gabriel Doyon
* **mise:** auto-install lefthook hooks on project enter ([8df6df9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8df6df9207824a5e19fcc93dd40093278975b43a)) by Dmitry Gruzd

## [0.79.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.78.0...v0.79.0) (2026-06-22)

### Features

* **billing:** emit delivery-outcome metrics from Snowplow callback ([78df329](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/78df3295049f1589a65d3a2b16b52e4ed6871678)) by Sharmad Nachnolkar
* **health:** add nats queue depth endpoint ([b0574aa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b0574aa3c10c70e93c6e188fc07a26d2ab960c31)) by Aaron Algutifan
* **ontology:** add explicit global node flag for fk-chain elision ([337e31f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/337e31f27d26ad8946c06d97b2f34f60d505121f)) by Michael Usachenko
* **ontology:** route merge-request diff edges to a dedicated gl_diff_edge table ([76c5b03](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/76c5b035bcaf1107ec9a7f7a86bcddea5fe501de)) by Michael Usachenko
* **ontology:** route security edges to a dedicated gl_sec_edge table ([c3daf98](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c3daf98bdb7956d3ba62b08dc588a47884fceeb3)) by Michael Usachenko

### Fixes

* **deps:** bump quinn-proto to 0.11.15 for RUSTSEC-2026-0185 ([381533b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/381533bd7f05bd0912ef52751a7e4e62dc632e42)) by michaelangeloio
* **ontology:** register MENTIONS edge in the schema ([3fb0269](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3fb02692f1e2fb2430edb34b40e8019f53848066)) by Michael Angelo Rivera (OOO - June 19th)

### Performance

* **compiler:** elide cross-namespace FK traversals via global-hub gate ([c4061b6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c4061b6569ee40b9e9c362d9a5b5fe1dea1b1c4a)) by Michael Usachenko
* **compiler:** use FINAL for broad FK-join targets, keep LIMIT 1 BY when narrowed ([0d82ced](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0d82cedfb54ffdc98e5eb3557604bf26f095461c)) by Michael Usachenko
* **schema:** tune column codecs for ~18% storage reduction ([34be6b3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/34be6b3c43ebce18ced13bdc406d3b99887eec51)) by Michael Usachenko

### Other

* **agents:** add review-mined guidance for hardcoded constants, MR focus, and code-graph boundaries ([61782f7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/61782f77c2df536e79719e8c3fba0e2bdf8a1e82)) by Dmitry Gruzd
* **i18n:** [Translation] Update ja-jp for commit b36fcb51 ([32dbe96](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/32dbe96e6a6820c543a1d545297c8b7e76a96d66)) by Lauren Barker
* **indexer:** decompose code-indexing pipeline ([23ca919](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/23ca919dbfc22c0df3e8ecbe9bdf14eb03066b6a)) by Michael Angelo Rivera (OOO - June 19th)
* **mr-template:** enforce a terse headline section ([900cc29](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/900cc2973520c826483aa6d1652f1f4f4e1e244b)) by Dmitry Gruzd
* **ontology:** collapse global-hub signals into the global node flag ([e1e5294](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e1e5294b1800df1ed130c78fb75d2bc0ff418eb7)) by Jean-Gabriel Doyon
* **orbit-skill:** update /status shape for {user,system} wrapper ([58f19fc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/58f19fc7e6a41d526c7982c0cf3c4451065547c7)) by Dmitry Gruzd
* **readme:** add 'For contributors' section with onboarding links ([ee4203d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ee4203db0f886350192ef92ae25e6a9883e52709)) by Eszter Kovacs
* **siphon-proto:** use the proto crate shipped with siphon ([93fe10f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/93fe10ffac0f6b09c2a9e6e76e2cb150d60ef95d)) by Jean-Gabriel Doyon

## [0.78.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.77.0...v0.78.0) (2026-06-18)

### Features

* **orbit-local:** add stateless MCP server (`orbit mcp serve`) ([dc0b2c1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dc0b2c1395c04d8efcd00b981e80d77af8cb7573)) by Michael Angelo Rivera (OOO - June 19th)
* **orbit-skill:** add boundary clause, compress discovery, add trigger test ([ba2e3c8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ba2e3c84608507f9aae16e242b4669a2c23d4a0e)) by Dmitry Gruzd

### Fixes

* **ci:** avoid SIGPIPE in docker-build version detection ([d4f5597](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d4f55976b5c48e4ef8e2c4c8f80cf7d319e88428)) by Jean-Gabriel Doyon
* **indexer:** scope NATS version cleanup to GKG-owned entities ([61c617f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/61c617f38bdaf1e6df488a19df816173ce42fff1)) by Aaron Algutifan
* **indexer:** split system-note routes lookup to fit the request URI ([79b2a93](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/79b2a9364c244f9b50ebb13659fc0fb80db626d7)) by Jean-Gabriel Doyon
* **skill:** orbit v0.14.1 — fix broken recipe, schema facts, trigger test ([b4e07a7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b4e07a7338d8d8c5bbe309fcc9a009d84ff00375)) by Dmitry Gruzd

### Other

* fix sentence fragment in README ([3085a90](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3085a90a788a2e905402a1df8c962350a6363019)) by Anil Chowdary
* **i18n:**  Full translation update to capture all source updates to set baseline ([cc1b6c5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cc1b6c545c0178679d9ba59ebbae0971a4cbbb43)) by Lauren Barker

## [0.77.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.76.0...v0.77.0) (2026-06-18)

### Features

* **indexer:** add NATS entity versioning for blue-green deployments ([44aba2f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/44aba2f6f638b81ccecb25836a48260ca0c1ca2b)) by Aaron Algutifan
* **indexer:** durable page writes for incremental SDLC indexing ([e745b6f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e745b6f1ed0c8472050021cb2b12bf2ebd4ffca7)) by Jean-Gabriel Doyon
* **indexer:** skip binary files during code archive extraction ([c617a07](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c617a07b874cf6fb21c5025ed6830653028e7658)) by Bohdan Parkhomchuk
* **observability:** per-file parse/walk/ssa CPU-time histogram ([fe11fc0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fe11fc04853164882b7e2788fdd31163c1783459)) by Michael Usachenko

### Fixes

* **code-graph:** add per-file CPU budgets for parse/walk/ssa + guards for custom langs ([421a3c9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/421a3c90213817a61114bd909daf2ebd1f857433)) by Michael Usachenko
* **code-graph:** guard SSA reaching-def recursion against stack overflow ([cdb6d03](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cdb6d03a518a656fd5fc743ef9994dc5d77af4a8)) by Michael Usachenko
* **code-graph:** route parse-loop skips through ParseOutcome::Skip ([77b0890](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/77b0890faf9ba794da896c039b978cc3dcd4643b)) by Michael Usachenko
* **indexer:** drop to the floor block size on an Arrow 2 GiB string overflow ([443a935](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/443a935c78307671fcf22d08497e5dcd270ecae2)) by Jean-Gabriel Doyon
* **ontology:** left join namespace_details for group node ([ac63785](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ac63785bf8e5a44418a10bddf11448851e00b66e)) by Bohdan Parkhomchuk
* **ontology:** prune Group details join by traversal_path prefix ([7717887](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7717887d10b193f3066e5b4a8d2bd4e370ab0730)) by Jean-Gabriel Doyon
* **skill:** add missing rel_types to path_finding recipe ([af8e8cc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/af8e8cc200a8debeaad7459b3762f95a11e02958)) by Eszter Kovacs

### Other

* **indexer:** remove note-derived WorkItem CONTAINS edges ([cd1d42e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cd1d42ed818c350c223b96f53ac139a143a6ed10)) by Dmitry Gruzd

## [0.76.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.75.1...v0.76.0) (2026-06-16)

### Features

* **config:** bump ClickHouse query size and AST limits ([244c260](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/244c26054cd7a457304678216e90e98c6897a207)) by Michael Usachenko
* **config:** scope feature flags to specific namespaces ([229fac1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/229fac14a4f0c6f7dfe0f3b4cea38b3b5f95e215)) by Jean-Gabriel Doyon
* **docs:** auto-derive text-indexed properties table from ontology ([948f510](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/948f510641c54a08fca57d71320d02dddc22bb15)) by Dmitry Gruzd
* **indexer:** route epic and task system_note actions to edges ([a59be21](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a59be21593227aa1eeb2cb6d29971573e0ac8fc0)) by Dmitry Gruzd

### Fixes

* always use OR chain for traversal path filters ([888ed03](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/888ed0301637a55d0885c6db9a67d5c3b667c4ed)) by Michael Usachenko
* **analytics:** drop no-op indexing events and restore default batch size ([822b74a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/822b74aa84eba294238db11e2817bb0cfb9eb804)) by Jean-Gabriel Doyon
* **ci:** fetch merge base SHA so skip tags in commit messages are found ([bc3fb1a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bc3fb1aa4b7ff9e5cf393a87c5c9be152d88861d)) by Michael Usachenko
* **e2e:** restore _siphon_watermark patch (siphon still omits the column on some tables) ([ad8f637](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ad8f6379261b8cc95a58a959748513a83b5d1afc)) by Jean-Gabriel Doyon
* **indexer:** also drop non-ontology orphans in dead-version GC sweep ([45de343](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/45de34338f6f42ecc9b39bf3792f9b1db62dbd46)) by Michael Usachenko
* **indexer:** read all probe batches and warn on silent partition fallback ([07cd6e0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/07cd6e0c5c734a42fede659aa0f68275302e9665)) by Jean-Gabriel Doyon

### Performance

* **compiler:** use FINAL instead of LIMIT 1 BY in FK-chain node scans ([988848f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/988848f967a00a4ff6af0f93888c943f2b91fd26)) by Michael Usachenko

### Other

* **e2e:** bump gitlab pins and drop _siphon_watermark patch ([12e92a7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/12e92a71a07439f5a88925e19cd6de9010a5a6f2)) by Jean-Gabriel Doyon
* restructure design README as-built-first ([0d20588](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0d2058808d2827690cc085aa6a0a9fc1792d54bc)) by Dmitry Gruzd
* tense pass on sdlc_indexing.md (future → as-built) ([1647878](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/164787836fa98ae6db39b5000f0e8a2499eede51)) by Dmitry Gruzd

## [0.75.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.75.0...v0.75.1) (2026-06-15)

### Fixes

* **indexer:** purge code scratch dir on startup ([d307b7b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d307b7b169a00d3da8aab1d3111e7c6c4fa95fcc)) by Bohdan Parkhomchuk
* **ontology:** remove empty CI-runner attribution edges ([4061dee](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4061deee1c6373d1c6681ed7ab453076d97f5a7c)) by Jean-Gabriel Doyon

### Other

* **i18n:** add Japanese translations for documentation ([6a9b1f7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6a9b1f7ba07346b719931994691fb44c947a298e)) by Lauren Barker

## [0.75.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.74.0...v0.75.0) (2026-06-15)

### Features

* **code-graph:** add Bash/Shell language support (definitions and sourced imports) ([290ac71](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/290ac71360a4d968daf697f3538fb0f39f91a4c3)) by achal
* **code-graph:** add Elixir language support to the v2 code indexer ([9378d40](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9378d404d0aa7685f8b0881ff9aec10e069d9a08)) by MatthewOscar
* **code-graph:** add Terraform/HCL language support ([c1d01c0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c1d01c0db5cf8edab5126e1de648fe741bb4ae75)) by Michael Usachenko
* **code-graph:** capture compact constructor defs and implicit accessors ([b862122](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b862122f0baa34034b53dfabaa71c8b6035acce9)) by Anthony Juckel
* **code-graph:** directory-scoped resolution (SameDirectory) for HCL ([9e74fde](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9e74fde6667497fcbc27dae8b4a5e9880a02cffc)) by Michael Usachenko
* **code-graph:** extract C++20 concept declarations as definitions ([13862f8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/13862f8d91bd82a05d30d5fbeaf49c524ef0f186)) by Bartłomiej Piekarz
* **code-graph:** extract Java sealed-type permits clauses into graph edges ([a5666ce](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a5666ce45eddcddbf89574a8c5635a80f675110a)) by Chung Yi Huang
* **code-graph:** extract package-level var and const in go ([dbc4324](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dbc4324eda426f727bc370d0931a363013d79db1)) by Bartłomiej Piekarz
* **code-graph:** extract TypeScript abstract method declarations ([1dcb082](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1dcb0822790a37ca83a6f7cb37f2bd70e7ca3c05)) by aishahsofea
* **code-graph:** index Python class field annotations as Property definitions ([b8813b9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b8813b991e13e5162c493895cf7d22dac8250dfa)) by Achal
* **code-graph:** index Ruby lambda and Proc assignments as Lambda definitions ([f51b3f6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f51b3f6d20967941d942ce9d752e6dc9e54ba417)) by Priyansh Garg
* **code-graph:** resolve Python dataclass field refs ([92bc0b0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/92bc0b05074fd4341acdcf6f2d695d0673c8dde8)) by kris
* **indexer:** adopt _siphon_watermark datalake watermark column ([1ab1ad4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1ab1ad46c7dcbdb21ac355ed19894450dcdb11c9)) by Jean-Gabriel Doyon
* **indexer:** cleanup dead schema versions ([d1c6eb8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d1c6eb8965e4b1cf893075cb87767db0de52d44f)) by Michael Usachenko
* **indexer:** single-query GC sweep for dead schema versions ([073923c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/073923c49c0b81550d55243d9907a08856ad4f3a)) by Michael Usachenko
* **indexer:** stop background merges on retired schema versions ([3d6065d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3d6065d1a3d818efc4a6729cee9ad3adc4f65b50)) by Michael Usachenko
* **ontology:** add mutable and terminal_values property annotations ([e73c73c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e73c73c3df67793ef57a37798d3c6cd34e0cbd77)) by Michael Usachenko
* **ontology:** add Package and ContainerRepository graph entities ([0322da5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0322da525196e5a39edf556014637475290a16b8)) by Tim Rizzi
* **orbit-local:** add --version / -V flag to orbit CLI ([95ad6e6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/95ad6e61624ff558352c826940681444fabc6e29)) by aishahsofea
* **orbit-local:** add `orbit list` to show indexed repositories ([0edf150](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0edf1501e2a5ffcee3ae38b63ee7aec98d0b991b)) by Matthew Gaiser
* **orbit-local:** add version subcommand alias ([32479cd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/32479cd51f632db25ebee81b6dcc91234074242a)) by Eszter Kovacs
* **orbit-local:** scope orbit schema output by positional table names ([56148aa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/56148aa39a4dd729cf82bb9867c696a8d8a18ec9)) by Arpit Tripathi
* **python:** extract dataclass field references ([82305af](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/82305afcbb5ae87455d403e1a6b5446be0206f67)) by Pieczasz

### Fixes

* buffer git log output in ci_skip_requested to avoid SIGPIPE ([93f9eb6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/93f9eb6f9ecddef9d50de42353ceba4e6647396c)) by Chaitanya Manik
* **ci:** drop Vault dependency from benchmark jobs so fork MRs pass ([962c8ac](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/962c8ac39e5bf5bd756b61a8b8c22f847806732a)) by Dmitry Gruzd
* **ci:** make system-note-actions-check resilient to transient fetch failures ([41933b7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/41933b76592bc34a8f888e47d113e8ec65817da3)) by Dmitry Gruzd
* **docs:** clarify that avg() only works on numeric properties, not DateTime ([b87c819](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b87c8191a60c50c0ec7717563e5a859b2e370ee9)) by MatthewOscar
* **docs:** fix ClickHouse port inconsistency and add apply-graph-schema.sh ([69d8be2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/69d8be2aa54fd1a70f11e68b1c89e89deece88b5)) by Chaitanya Manik
* **docs:** remove stale edge names from data_model.md ([ec261fb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ec261fb1ec8bb80b0997e6d0cd12350e450393e1)) by Gatla Vishweshwar Reddy
* **e2e:** add rel_types to cross-namespace pathfinding robot test ([b889d16](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b889d16812c6bde14d45414d0dc56a795e3d6083)) by Michael Usachenko
* **e2e:** seed _siphon_watermark column in setup ([f90d85a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f90d85ac29fb8e1c03cb76f18a980f1cc60f975d)) by Jean-Gabriel Doyon
* **indexer:** durable checkpoint completion and tombstone writes ([42a69dd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/42a69dde1d0610776213e214b04cd34cd4aee862)) by Jean-Gabriel Doyon
* **indexer:** emit full gl_edge column envelope for system-note edges ([d348df3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d348df3dfb9859d69a5d304f470b6ac3f5822fed)) by Jean-Gabriel Doyon
* **indexer:** enforce vendored system-note action list at build time ([7886c76](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7886c76806f389ea0336a2ddfa475bab11f3c3f2)) by Giannis Kepas
* **indexer:** log line_too_long file skips at INFO level with per-skip DEBUG traces ([cc7e1ec](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cc7e1ece570c85397a3e7c4e8689089415ed92ea)) by Chung Yi Huang
* **indexer:** stamp stale cleanup tombstones below the run watermark ([5636694](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5636694b35b1b0ab2a9f1bcbcbfef9174054afa1)) by Bohdan Parkhomchuk
* **ontology:** remove inapplicable merged and locked states from WorkItem.state enum ([168113a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/168113a2d438214c5daa486027aae49f83315fd5)) by Gatla Vishweshwar Reddy
* **ontology:** remove JobMetadata entity (source table not replicated) ([ca9e188](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ca9e18894bcc4c4b0fd5687e64c0ff71e2cf39c5)) by Jean-Gabriel Doyon
* **skill:** clarify max_depth vs max_hops in SKILL.md ([94b0aca](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/94b0acaaa8de90fbe18d93379331cdac8bcf07fe)) by Gatla Vishweshwar Reddy

### Performance

* **indexer:** async fire-and-forget checkpoint inserts ([1247b58](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1247b584609179c95832a28b2778a7426f95e31e)) by Jean-Gabriel Doyon
* **indexer:** partition SDLC backfill by composite (traversal_path, id) key ([e0d1106](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e0d1106ae2742b19dd0b000c6c854897a0aaa945)) by Jean-Gabriel Doyon
* **ontology:** prune siphon_projects by id in Project pulls ([1442e8c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1442e8c6c889e2e3be15a52cdb7da966b05d1918)) by Jean-Gabriel Doyon
* **schema:** remove all projections and tighten bloom filters ([6c69157](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6c69157398e012d96cbc93fd7332fc2d134a6a27)) by Michael Usachenko

### Other

* add CONTRIBUTING.md with developer onboarding quickstart ([1786cd1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1786cd1a837381059ff2b58d161992c3d935ae71)) by Salim Zidane
* add first Orbit query tutorial ([b5ad49c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b5ad49c3895ae338b27b0733fbcdc3f5ddfa60de)) by Alpha
* add orbit-local dev quickstart (no GDK required) for contributors ([2956e52](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2956e52e967e03f4c5e9b7230f3fcd687ac10a73)) by Chung Yi Huang
* add text-indexed properties table to query language reference ([0a6b952](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0a6b952445d1222754054bcc3bba9232b7f9a9be)) by Arpit Tripathi
* **adr:** extract ClickHouse storage decision into ADR 000 ([f1a35ab](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f1a35abc2c7f0ab161b5fc359c483bca3ee0167f)) by Dmitry Gruzd
* **cli:** move DDL generation from orbit to xtask ([7d9b52e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7d9b52e78a42635c6258870fb06950653fe2acdd)) by Michael Usachenko
* **code-graph:** add C# enum fixture and assertions ([71ec36f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/71ec36f2acbf882d4fdd366a24bbb826d9238caa)) by fa220 Dev
* **code-graph:** add C# records fixture and assertions ([fb3ecb3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fb3ecb313b21709d26e29e65214383303b15d349)) by fa220 Dev
* **code-graph:** add C# struct fixture and assertions ([ac5e357](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ac5e357424be8e26297ac4055ee4a1e433749145)) by fa220 Dev
* **code-graph:** add fixture for Go generic functions and types (Go 1.18+) ([fce2020](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fce2020289f4357137b773eb44f0a73c7d50ca20)) by Gatla Vishweshwar Reddy
* **code-graph:** add Java 14+ record fixture and assertions ([50e2883](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/50e2883002aaa3ab59523be66e0558523a2671fd)) by anush
* **code-graph:** add Java 17 sealed interface and permitted class fixture ([7dc9596](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7dc9596b9bd76778031477e83aef7a18a3f1ba3f)) by MatthewOscar
* **code-graph:** add Java enum fixture and assertions ([5c0b4df](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5c0b4dfe15cbf612730d1e4f135ac30e84316d11)) by fa220 Dev
* **code-graph:** add JavaScript fixture for graceful OXC error recovery on unparseable files ([8d70d93](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8d70d93f79106a5dd19125fb14300b332515463b)) by Achal
* **code-graph:** add Kotlin data-class component-function fixture ([7fbd349](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7fbd349c55548dced144d1a598b7bf31b74a7935)) by Chaitanya Manik
* **code-graph:** add Kotlin sealed-hierarchy fixture and assertions ([b9d246a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b9d246a95caef2b7e178a49d6dc1ace74f312ab6)) by fa220 Dev
* **code-graph:** add Kotlin suspend-functions and coroutine fixture ([701a6a7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/701a6a79cb69a4a3b9685c0627b59e6e64b406ff)) by Chaitanya Manik
* **code-graph:** add Ruby fixture for method_missing and respond_to_missing? extraction ([632c115](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/632c1158566ed688fbbd7efad2cb09417995b4b0)) by Achal
* **code-graph:** add Rust fixture asserting closures are not extracted as Definition nodes ([24f2276](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/24f227628f035d464b761b63f27510daa8fe4b17)) by Varun Bhandari
* **code-graph:** extend Java record fixture with call resolution and pattern-matching coverage ([cd50a82](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cd50a82e808ab4e3b3e1c037faec99f96c9ecd0f)) by Anthony Juckel
* **code-graph:** verify distinct FQNs for multiple init() functions ([12df9ad](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/12df9ad2067d53f0cd0268601336fbc7b6b4dcc0)) by Gatla Vishweshwar Reddy
* correct stale node type count (24 to 28) in remote docs ([e11e62c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e11e62c2cfa4af9f889fc312b850b73f41d3e2aa)) by Saravana Rajan B
* **cpp:** add standalone templates fixture ([a1cc074](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a1cc074fd3f726ed4192801546588713f6f5535a)) by Pieczasz
* **deps:** update rust crate async-nats to v0.49.1 ([b577032](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b577032b139ec258932d743d5984aba55f024443)) by GitLab Renovate Bot
* **deps:** update rust crate clickhouse to v0.15.1 ([19a7063](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/19a7063e367abbf0d54c750eb317087cc3a36694)) by GitLab Renovate Bot
* **deps:** update rust crate ignore to v0.4.26 ([4556514](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4556514b94b0740c84a0a038895a1efddbb71dc0)) by GitLab Renovate Bot
* **deps:** update rust crate prost to v0.14.4 ([06bb338](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/06bb338ae5f6de4416f41945442c2b9b54a5b74a)) by GitLab Renovate Bot
* **deps:** update rust crate typify to 0.7.0 ([761f471](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/761f4715ef9f722dd753aa57a0eede797a6dc892)) by GitLab Renovate Bot
* **dev:** improve setup guide based on onboarding feedback ([f7ed3ee](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f7ed3ee49dc624d486e5e99553a541d70aec1db0)) by Dylan Bernardi
* **e2e:** correct stale CDC config filename to siphon-layout.yaml ([05eeab2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/05eeab2f72548465a4127eb2e7a47c524109acce)) by Saravana Rajan B
* **e2e:** run downstream suites in parallel with pabot ([66ea6c7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/66ea6c7f700f12813887e90477e738d7fe196ba0)) by Bohdan Parkhomchuk
* fix orbit_troubleshooting.md redirect and create a real troubleshooting page ([7b4af6a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7b4af6ab013a6eb623d9ab44c4bc59624eba7478)) by Ajay Jamanjyothi
* fix stale DispatchIndexing one-liner and refine HealthCheck summary ([6b470a0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6b470a032ddfbb2e26cb00f96ff4b861003e72ff)) by Dmitry Gruzd
* **fix:** local setup guide improvements based on first time setup ([9a47b13](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9a47b13d752836feab64e9a01f6713409073b873)) by Aaron Algutifan
* **indexer:** add declarative YAML scenario runner for SDLC tests ([1da6410](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1da641011b7100dee62a159972a6dfbe7ae7e1eb)) by Jean-Gabriel Doyon
* **indexer:** consolidate SDLC mechanics tests and add raw_sql scenario escape ([109bba6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/109bba68a065800ee54761729fd987675ca8f9e3)) by Jean-Gabriel Doyon
* **lint:** extend markdownlint and Vale scope to all root-level Markdown files, fix [#840](https://gitlab.com/gitlab-org/orbit/knowledge-graph/issues/840) ([27445f2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/27445f276d99f6e162f88f11a4c93d6c2133e407)) by A N U S H
* **local-dev:** align local Siphon stream name with prod default ([001d885](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/001d8851dd229d484535279b01e5ae07325e0dd7)) by Kai Armstrong
* **local:** fix stale node-type and language counts in Orbit Local reference ([546b443](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/546b4434ef89954bf1a4ee3104493a4989c3d3f7)) by Saravana Rajan B
* **local:** mark Orbit Local MCP page as roadmap — orbit mcp serve does not exist yet ([3b26297](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3b2629775548725b940bebbc754c5268a82692fe)) by Meg Corren
* **local:** update local pages for the v0.74.0 CLI surface ([07f87f6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/07f87f6e545d39b8288de83baec37f8d46b22413)) by Chung Yi Huang
* **mcp:** add Gemini CLI native HTTP config and mcp_orbit scope ([b807cd2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b807cd22bb814bec30d00ac59ff9936b084bc9ef)) by Ujwal Suresh Vanjare
* **mcp:** warn against npx mcp-remote for Claude Code and add troubleshooting ([13d80c2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/13d80c2bdbaae96912026d2ad00e3ea281d74435)) by Jean-Gabriel Doyon
* **mise:** add local:query task for ad-hoc SQL against local DuckDB graph ([88c8e03](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/88c8e0357e255715aee5ae052057d77376fd765d)) by Eszter Kovacs
* **ontology:** remove build.rs, derive siphon columns at runtime ([0333ae3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0333ae32315214eb9ff32b12569ca2ae61764acf)) by Michael Usachenko
* **query-language:** add Request envelope section explaining query wrapper and response_format ([ee1413a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ee1413adb2f741783750004711d8483132a75adf)) by Vinayreddy
* **querying:** fix traversal_path terminology and add compiler pass-order table ([da21599](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/da21599a2c8f4326adbaf65292276a3298e64a58)) by Dmitry Gruzd
* remove collect from aggregation functions table ([e0245df](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e0245df9a58e9e2c24041abf6ca5ac1ffa1cfdea)) by Arpit Tripathi
* **schema:** document missing CI nodes ([10161f4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/10161f4f7e0139e73c12ca8fc666779921bef7bd)) by Priyansh Garg
* **schema:** enforce values field only valid when type is enum ([94aef69](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/94aef69483b511c85d7d489896be8ed1c5cca71c)) by Varun Bhandari
* **schema:** require description on all node property definitions ([8563895](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/85638954629b754b2f8e39325a7691cef8f63e8b)) by Varun Bhandari
* **skill:** add prerequisites for SKILL.md ([f595585](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f595585448edb3b7abffccec7969f13fb9e6fbb2)) by Jonston Chan
* **skill:** clarify max_depth (path) vs max_hops (relationships) in SKILL.md ([1b16589](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1b16589b0a4af5cc410119bbe678b61f0e0992a1)) by Eszter Kovacs
* **skill:** move Orbit prerequisites to an on-demand reference ([9cfc179](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9cfc1796f57905a4e403b7274179e614d2b56da7)) by Chung Yi Huang

## [0.74.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.73.2...v0.74.0) (2026-06-09)

### Features

* **compiler:** pathfinding safety limits and mandatory rel_types ([da7a4bc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/da7a4bcf971bc54df35a10006ed41c8ed8ddf65f)) by Michael Usachenko
* **indexer:** log per-phase and per-page timing in SDLC pipeline ([79cf5d8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/79cf5d8af3dd1eea71a85d4eb0026d1abfffd4e8)) by Jean-Gabriel Doyon
* **indexer:** reconcile stale FK-derived graph edges ([8dea5aa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8dea5aaed896baf09e93c3c1649b45f3630bf7c8)) by Jean-Gabriel Doyon

### Fixes

* **billing:** promote billing logs to info level and fix Option display in JWT log ([f6ef69f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f6ef69f075fd5bfc5d3182ceeb53f9fa9b7de3c0)) by Sharmad Nachnolkar

## [0.73.2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.73.1...v0.73.2) (2026-06-09)

### Performance

* **compiler:** recursive cascade anchor nesting with scope-only fallback ([cc98ecf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cc98ecf21ffa2c27f686ffadbc75b3284836c89e)) by Michael Usachenko

## [0.73.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.73.0...v0.73.1) (2026-06-09)

### Fixes

* **compiler:** tighten cascade anchor guard to pinned-ids only ([297d1ac](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/297d1ac97b5328e802a545c4dd92162326c8cb4c)) by Michael Usachenko

### Performance

* **compiler:** drop DISTINCT from IN-subquery candidate scans ([8599ece](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8599ece8aa2da56748b2daf17e4e4ef261ef1416)) by Michael Usachenko

## [0.73.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.72.1...v0.73.0) (2026-06-08)

### Features

* **billing:** enrich lifecycle logs with correlation context ([cfc8338](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cfc8338a860acd7683af2f00856ed611b6fd88c9)) by Sharmad Nachnolkar
* **ci:** add daily stale merge-request sweeper ([24f0312](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/24f03121e09c6621ba20d948aa35e4e2860aa230)) by Jean-Gabriel Doyon
* **profiler:** add --scope-prefix to render production-faithful scoped SQL ([9bc5483](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9bc548394217418c0856b13acc2b8c961385c4d8)) by michaelangeloio
* **profiler:** warn on duplicate --scope-prefix alias ([5e5414c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5e5414c65842331ea0fe431a35b1eb2525fd8b0d)) by Michael Angelo Rivera

### Fixes

* **ci:** run only the sweeper on the stale_mr_sweep schedule ([722460a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/722460a681c1399f95f5f0ce6f8a633ba3729e5b)) by Jean-Gabriel Doyon
* **indexer:** bound system_notes backfill join to the page to avoid datalake OOM ([891940f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/891940f8da189d37b8395405dcdbeb832e96960d)) by Dmitry Gruzd
* **indexer:** never consolidate a partitioned pull while a partition is unfinished ([888e242](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/888e24274c8780deb888ef6b9bc44275dbd20ebe)) by Jean-Gabriel Doyon

### Performance

* **compiler:** anchor multi-entity hops with in-subqueries to enable index/projection use ([b5a23cb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b5a23cbeafffb47222a5735088ab8e166b5cc4c0)) by Michael Usachenko
* **compiler:** drop redundant center re-scan in FK-center group-by aggregations ([d797b6c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d797b6cc4d5aaa031ba04702ee181828e473f4be)) by Michael Angelo Rivera
* **compiler:** replace FINAL with LIMIT BY on node filter/narrowing scans ([cda6c9d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cda6c9d837f1ad314cccaa280313192c35cca27e)) by Michael Usachenko
* **compiler:** resolve group-anchored FK aggregations via node joins ([99549d2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/99549d24f390c637f276d170b3e239128f2e51b4)) by Michael Angelo Rivera
* **schema:** tighten node bloom filters to 0.001, lower granularity to 1024 ([1d7558d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1d7558dbf1557eadea0a23c4e6900534cc30fc76)) by Michael Usachenko

### Other

* **billing:** add SOX boundary check for orbit-billing dependents ([7a0648c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7a0648c61bf7b1e93c5acc7d2375e34028e33569)) by Sharmad Nachnolkar
* **deps:** update rust-analyzer crates (ra_ap_*) to 0.0.336 ([14d3c69](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/14d3c69162e044bcbadf390274a3990a676d2fa9)) by Jean-Gabriel Doyon
* **local:** make `glab orbit local` the primary install path ([19014e4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/19014e4edc6658b6efa40df78fdc1493742ea746)) by Meg Corren
* move Orbit to beta ([c4a86e6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c4a86e6e84d08fba8ba8929525f1a906e453d9bb)) by Meg Corren
* use glab CLI for schema fetch and clean up Run a query example ([2c50a8d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2c50a8d08b49e5545a6c912ac8883218031e3147)) by Meg Corren

## [0.72.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.72.0...v0.72.1) (2026-06-08)

### Fixes

* **indexer:** resume interrupted SDLC pulls from window floor, not epoch ([f0d533f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f0d533f3ebc1bfa62e6634e494e0ef0e2e517134)) by Jean-Gabriel Doyon

### Performance

* **compiler:** lower FK-backed aggregation chains as node joins ([f689a9e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f689a9efd4a1fc6472fc151f9d5edfaf678746d5)) by Michael Angelo Rivera
* **compiler:** skip reorder projections for neighbors queries ([5c33ecc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5c33ecc5bd4b465424bdba57f868765a85ebc4e3)) by Michael Angelo Rivera
* **indexer:** restore whole-page bulk writes in SDLC pipeline ([c169d0a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c169d0a1e5154e6b1bc88de0dc213152627fa6fe)) by Jean-Gabriel Doyon

### Other

* **deps:** update rust crate tabled to 0.21 ([8ce1d29](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8ce1d29a974c9e4c0516a15f56165034bfbd1894)) by GitLab Renovate Bot
* **getting-started:** use glab orbit remote status to check Orbit ([e8dc261](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e8dc2614f36770909702fe9f4b2593a731d67b9b)) by Meg Corren
* **graph-status:** return a generic indexing error message to clients ([b2fb389](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b2fb389d073c2fbc5b0cd89eb37e25a6c265534b)) by Jean-Gabriel Doyon
* **orbit-skill:** split SKILL.md into references to meet length budget ([da78843](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/da78843777cda368f77a5ac085e654115747024c)) by Dmitry Gruzd

## [0.72.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.71.0...v0.72.0) (2026-06-07)

### Features

* **profiler:** correlate every query of a run via one correlation id ([6e5b0d6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6e5b0d6b3c678258b8fa5e18d005ff4539b76881)) by Michael Angelo Rivera
* **profiler:** resolve scope prefixes so the profiler matches prod ([3564b8e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3564b8e18acd26696b687e023b9b5a8a64fd582a)) by Michael Angelo Rivera

### Fixes

* **schema:** restore edge reorder projections and tighten bloom filters ([7a8b454](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7a8b454cf0e5568bd30d44a66ccf4bef68120b59)) by Michael Usachenko

### Performance

* **compiler:** scope neighbors queries with exact-tp incoming and arm pruning ([31f8550](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/31f855056c883db42afd5a32a2efea1056ac93f7)) by Michael Angelo Rivera
* **graph_status:** count entities via tp_count projection ([4063277](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4063277133e011894711f7aee1348ae3e78e6567)) by Michael Angelo Rivera
* **query:** extend traversal_path scope-prune to payload and hub edges ([6a009df](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6a009dfa73d3828e1ba9901344244110c79a9817)) by Michael Angelo Rivera
* **query:** join FK chains as node joins and fix FK-edge denorm ([421af0f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/421af0f611084439b92eceadfd6cdc586d9adc53)) by Michael Angelo Rivera
* **query:** scope diff traversals from pinned merge request ids ([2356381](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/23563813dcade0359428003ae1eb791a57b5af0d)) by Michael Angelo Rivera

### Other

* **profiler:** per-query metrics, drop dead query_log backfill ([2bd2b9b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2bd2b9b3596d485491115602c41a92035b396aa6)) by Michael Angelo Rivera
* **query-engine:** add categorized query corpus + CI smoke test ([502625b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/502625b71ab8b36a5413c5b2666ef15829d4f2db)) by Michael Angelo Rivera

## [0.71.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.70.1...v0.71.0) (2026-06-05)

### Features

* **analytics:** emit query dimensions, exec metrics, and system versions in orbit_query context ([0a7f39d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0a7f39d25955b074532beb345d2b18b453197ddb)) by Michael Usachenko
* **code-graph:** add PHP language support (7.4-8.4) ([14449a6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/14449a6bebcddb919407e50c42cce09fa3dd6cb2)) by Michael Angelo Rivera
* **ddl:** add materialized view support in DDL generation ([d3a0e72](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d3a0e726cc52cc2cdd66a5e122d8b8d210919a5f)) by Michael Usachenko
* **ontology:** add scope annotation to edge variants for traversal_path propagation ([130a2c5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/130a2c54ccae104caacd8bcebec17acde6d8275c)) by Michael Usachenko
* **ontology:** add statistics schema config for cost-based query planning ([bbe2a8d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bbe2a8d0e129fadc819eefc2f15e936832b6a294)) by Michael Usachenko

### Fixes

* **billing:** send Snowplow events to the authenticated collector path ([1265746](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/12657468948e801ab760a617f373392dae05b915)) by Mark Mishaev
* **ci:** extract [secure] skip-check logic into ci-skip-utils.sh ([f679899](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f679899fbe3007f07e31f015bfea011ac51a72a4)) by Michael Usachenko
* **indexer:** chunk system_notes resolve lookups to avoid URI overflow ([10af145](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/10af145e8ce7d0de355261b4fbbe57905503b0b0)) by Dmitry Gruzd
* **query:** denorm-tag filters and path_finding silently returning zero rows ([392e149](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/392e14990043d31867a995affd5ccde99274631a)) by Michael Angelo Rivera

### Performance

* **query:** scope multi-edge traversals to project/group via ontology scope annotations ([a2beaec](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a2beaec88e4eb8a69d463bbf9b146c39f5b49a61)) by Michael Angelo Rivera

### Other

* bump SCHEMA_VERSION to 56 to trigger reindex ([7d6b619](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7d6b6194c77a51c6282e364a65331e8b5d9c6ab3)) by Bohdan Parkhomchuk
* **deps:** update rust crate uuid to v1.23.2 ([d522539](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d522539886601b690ef9ba14b7b7eba97073fc1f)) by GitLab Renovate Bot
* revamp README into a GitLab Orbit product README ([4cfc216](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4cfc216a2289c4f3a84e223e583336182d89e9cd)) by Michael Angelo Rivera
* sync rust toolchain from mise ([356b5dd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/356b5ddf8a6a4882f2713a0012c526c4d6c263d9)) by Dmitry Gruzd

## [0.70.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.70.0...v0.70.1) (2026-06-05)

### Fixes

* **indexer:** specify user in dictionary CLICKHOUSE source ([4b20cf9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4b20cf9735b053233b2f4d534a9e2a6088c5f99d)) by Jean-Gabriel Doyon

## [0.70.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.69.0...v0.70.0) (2026-06-05)

### Features

* **compiler:** rewrite project/group-scoped filters to traversal_path PK prefixes ([201ede9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/201ede971e08189bef3fd81fcd9b37656823e34a)) by Michael Angelo Rivera
* **compiler:** skip narrowing CTEs for low-selectivity filters ([2c0144f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2c0144f7d41384a07c5139bb6abe7ae56699791d)) by Michael Usachenko
* **config:** add process-wide feature flags ([65e9e8c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/65e9e8c1c399f8a068211a5bd635c33b83ff48d6)) by Jean-Gabriel Doyon
* **indexer:** capture ClickHouse scan cost in SDLC indexing analytics ([b898266](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b8982660c3e19811d6fb5d22d37aeaffefe4af9f)) by Jean-Gabriel Doyon
* **indexer:** register SystemNotes transform and edge kinds ([b13e77d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b13e77dd9453a396e5e1ba0be38fe6bd9777c431)) by Dmitry Gruzd
* **orbit:** derived entities + pluggable transform seam ([8f7eec6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8f7eec60333b1c49d25adb6241aaa86ad18e98db)) by Jean-Gabriel Doyon

### Fixes

* **billing:** bump labkit-rs to surface GCP OIDC error response body ([cb20390](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cb20390905721cdce7406f2ce5c49c59e3b418bb)) by Sharmad Nachnolkar
* **graph_status:** correct counts, degrade per-branch, and cache ([f5dca92](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f5dca92b5eac99d5500daf0d70ca2fae8f12dbc3)) by Michael Angelo Rivera
* **indexer:** count SDLC read rows from returned rows, drop X-ClickHouse-Summary ([0f578da](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0f578dafbf6d76fcdf84ee8cdffa0619ce339b1b)) by Jean-Gabriel Doyon
* **indexer:** retry SDLC datalake pages on Arrow 2GB overflow ([597355e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/597355e5609fa641cc47de20fc6dedcd7446214f)) by Jean-Gabriel Doyon
* **indexer:** tombstone old traversal_path on namespace move ([d3badbc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d3badbcc5d9eee41c4dc578b810eaff1be6a0326)) by Michael Angelo Rivera

### Performance

* **compiler:** faster, lighter hydration via LIMIT BY ([e5035c2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e5035c2589aa6b0412784b4ef6da7e2c081baf2b)) by Michael Angelo Rivera
* **compiler:** fuse Direction::Both neighbors into one scan ([ca95744](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ca95744c8cf99b20a6104468c99fac40c2e045ee)) by Michael Angelo Rivera
* **compiler:** push filter-CTE IN-subqueries inner and skip redundant cascade narrowing ([07766e5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/07766e5c6b86c70d1e0cdbc7a4c2b050df546634)) by Michael Angelo Rivera
* **compiler:** replace FilterOnly CTE+IN with INNER JOIN for edge chains ([f5e3861](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f5e3861d03039630820b50c14ff8026d8d8b956b)) by Michael Usachenko
* **compiler:** replace FINAL with LIMIT BY + -If combinators for edge aggregations ([4bd5814](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4bd5814659bf09ca4c83ce941aa89c305f7122d3)) by Michael Usachenko
* **compiler:** replace FINAL with LIMIT BY for node JOIN dedup ([eed57ee](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/eed57ee5d4386413c265d79c1511a32a55f279d4)) by Michael Usachenko
* **ontology:** expand selectivity annotations for low-cardinality fields ([862d8fe](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/862d8fe0cd2637077086cd6dccc24e6549366e07)) by Michael Usachenko
* **schema:** add minmax skip indexes on Nullable temporal columns ([ed56781](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ed56781d35e54407e5de3d3db696cf1e1210a818)) by Michael Angelo Rivera
* **schema:** drop Nullable on string columns with safe empty default ([9995690](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/99956906183fa166c1e699b8e650b2d0dde29b94)) by Michael Angelo Rivera
* **schema:** tighten minmax granularity to 1 on the new temporal indexes ([237bb53](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/237bb537035a08e3909114eb903b23e758b91cb5)) by Michael Angelo Rivera

### Other

* bump labkit and widen rpc.server.duration buckets ([0c9204e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0c9204e01abf7f10a3294a7379f752ac7f0f9d7c)) by Bohdan Parkhomchuk
* **e2e:** poll discovered-node query shapes within budget ([8f781d4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8f781d41fe1eb93503829d0b8437b26d9d6fc357)) by Michael Angelo Rivera
* **e2e:** siphon 0.0.99-beta + refresh-on-namespace-change (gitlab!238905) ([d5671b7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d5671b7ac080fac9604ed1a6d68bbf1f86a4e1a5)) by Jean-Gabriel Doyon
* **orbit:** stop guiding agents to the GitLab API ([f0696fa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f0696fa5df77e62f7d67873c82a6fb391f483958)) by Michael Angelo Rivera

## [0.69.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.68.0...v0.69.0) (2026-06-03)

### Features

* **orbit:** single-query extends/ancestors + new includes subcommand ([9590726](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/95907264a3213ca0d7ca495ac4f899d5b78bad8c)) by Abhinaba Ghosh

### Fixes

* **orbit:** address !1508 review feedback (partition pruning, tests, docs) ([96105e5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/96105e59f4184c3083aff2071e7554cda3285595)) by Dmitry Gruzd
* **orbit:** validate agent command arguments against advertised schema ([6e00f33](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6e00f33bae5b44f72ea03cabda78408b10677bbe)) by Jean-Gabriel Doyon

### Performance

* **compiler:** replace arrayExists with OR-of-startsWith for PK index pruning ([dd297ef](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dd297ef1653c66c2935bf67de1fd5d5ca06266f8)) by Michael Usachenko
* **sdlc:** make ingestion read-ahead window and block size configurable ([1ad7f17](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1ad7f17318bf9c4e4c2bfd5fafaf5a52aaf40c5e)) by Jean-Gabriel Doyon

### Other

* **agents:** extend anti-slop convention to comments ([7fce040](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7fce0409afa955df46a01e1f92ed5954bee9292a)) by Dmitry Gruzd
* **agents:** stop agents adding useless comments ([42901ce](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/42901ce5ee90ee511ae9657e95568f9edd432400)) by Dmitry Gruzd

## [0.68.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.67.0...v0.68.0) (2026-06-03)

### Features

* **indexer:** capture per-entity resource stats for indexing cost attribution ([57251da](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/57251da160e89f8c969223b30b50217c5bbcde18)) by Jean-Gabriel Doyon
* **indexer:** emit gkg_indexing_completed analytics events for cost attribution ([eb35df8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/eb35df81f91c4d99697b3de1c993c3cc30a69fab)) by Jean-Gabriel Doyon
* **ontology:** extend LWP ordering with sort key + _version for dedup ([7e75e4b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7e75e4beaeb99421d4294612efbd339eae63f84a)) by Michael Usachenko

### Fixes

* **compiler:** final on single-hop edge aggs + denorm columns in table_columns ([a2beac7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a2beac7c15b0310b2c39e0f99a4c855fa7ab0fd6)) by Michael Usachenko
* **indexer:** scope stale code cleanup to older versions and log before it ([ac5e026](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ac5e0268deddf51f5a6ac6424533ba5efe6d380d)) by Jean-Gabriel Doyon

### Performance

* **sdlc:** stream pages through the indexing pipeline (~49% lower peak memory) ([8ab385e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8ab385ee22de82857df59eb15e7b65cb3cb18a9d)) by Jean-Gabriel Doyon

### Other

* **agents:** reuse existing infra + no shipped dead code guidance ([5bffbc2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5bffbc25ec26cc95ff14137f2c85c6f1fd61da27)) by Dmitry Gruzd
* **duo:** add SOX billing-boundary review instructions ([9a50abf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9a50abf27ada9591d04005289b890ff0fdc147c9)) by Sharmad Nachnolkar

## [0.67.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.66.0...v0.67.0) (2026-06-01)

### Features

* add project_id + branch columns to gl_code_edge ([39693e0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/39693e0dc065a895e5ef97c012822877b332c393)) by Michael Usachenko
* **indexer:** capture per-run resource stats in the SDLC pipeline ([ce410fa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ce410fae671e791af0490f32050884644d86167f)) by Jean-Gabriel Doyon
* **indexer:** correlate re-index dispatches with a campaign id ([6bb2b9c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6bb2b9c8bc0717731db05f6a0c5b3f58ba2f956e)) by Jean-Gabriel Doyon
* **indexer:** move schema migration to dispatcher, gate indexers on readiness ([f0174c9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f0174c9f33fd6af210a13a2fd72480a563c44731)) by Jean-Gabriel Doyon
* **indexer:** pipeline Gitaly fetch and code analysis phases ([9a6d296](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9a6d296e8730f1e8b3d64b64d70202e42fe5c3c1)) by Michael Usachenko

### Fixes

* auto-inject node filters to edge scans for primary key scoping ([a2fa908](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a2fa908cc6839b2d1082fd851b3587aa359e9d4b)) by Michael Usachenko
* **billing:** use underscores in feature_qualified_name for orbit channels ([c605b7d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c605b7d9227b5f5700a08004c9130cf1904b95b1)) by Sharmad Nachnolkar
* **compiler:** dedup self-joined edges with argMax to stop aggregation count inflation ([aa8de37](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/aa8de374edd21a42c388a5018a9e0be6b34981a1)) by Michael Angelo Rivera
* **ruby:** link EXTENDS edges for qualified superclasses (269 → 337) ([3e1a377](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3e1a377eadf939a2d257ff3be173edc1737b5328)) by Michael Angelo Rivera
* **sdlc:** only advance watermark on completed checkpoints ([f79cf25](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f79cf252f49ddea75f0e11ae8d350d1a2b2b7119)) by Jean-Gabriel Doyon

### Other

* bump AI review bot to Opus 4.8 (high) ([5509053](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5509053667eaae86dc59840433e2c7035a5df45f)) by Dmitry Gruzd
* **compiler:** cover [#801](https://gitlab.com/gitlab-org/orbit/knowledge-graph/issues/801) edge-dedup count and match table sort key ([00d9d9c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/00d9d9cebc3d77a8bb5d1e0965028d7ed28ae68b)) by Michael Angelo Rivera
* **dashboards:** add billing quota panels and sync dispatcher migration selectors ([7c62ea9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7c62ea94f4e4bb445bb9d42c195072018ace301f)) by Bohdan Parkhomchuk
* **deps:** bump OXC to 0.133.0 and oxc_resolver to 11.20.0 ([cd79a0c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cd79a0c489e7be8f9f92fbefe39cd829d1a32bb6)) by Michael Angelo Rivera
* **deps:** update rust crate async-nats to 0.49.0 ([d43da08](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d43da08598d114e96411f7bcd948591e44f66ac8)) by GitLab Renovate Bot
* **deps:** update rust crate bumpalo to v3.20.3 ([b3dc5b9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b3dc5b9cff8d3e27634116759420e2e4da33868f)) by GitLab Renovate Bot
* **deps:** update rust crate duckdb to v1.10503.1 ([a7c7046](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a7c70466028c61141d104f2b8dc512a64e1ee79a)) by GitLab Renovate Bot
* **deps:** update rust crate mimalloc to v0.1.52 ([f240875](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f240875dd2c58e42b65ee6f7c581848d228bfe4f)) by GitLab Renovate Bot
* **deps:** update rust crate reqwest to v0.13.4 ([17943b7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/17943b7df18e004f6bccb58fbb2cd81ea5849480)) by GitLab Renovate Bot
* **deps:** update rust crate toon-format to 0.5.0 ([08f90a1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/08f90a111143ad3453ec9eabf539211dc097ee6d)) by GitLab Renovate Bot
* **deps:** update rust-analyzer crates to 0.0.334 ([31589af](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/31589af381c85855a12a0f27945cd201815289a8)) by Jean-Gabriel Doyon

## [0.66.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.65.1...v0.66.0) (2026-05-29)

### Features

* add lefthook + CI check for skill version bumps ([4788ea5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4788ea59168e95e854cc2a0a0e8e553b92ff56ab)) by Dmitry Gruzd
* **indexer:** add dispatch_id correlation to NATS messages ([73f620c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/73f620c6ae7af720475562f85eb2e78d48511b69)) by Jean-Gabriel Doyon
* **indexer:** make NATS max_ack_pending configurable per subscription ([8a92620](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8a9262002d011f80e6c9d9e32dfdcc1799854b16)) by Michael Angelo Rivera
* populate code edge tags for query-time filtering ([3aa1788](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3aa17887adae00ffa2a5cfa36d9a68d688fd8433)) by Michael Usachenko
* **schema:** redesign edge table sort order and remove redundant projections ([c5aa84f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c5aa84f3925ba58d5ec3f67b60071e2ab4683b28)) by Michael Usachenko
* send NATS heartbeats during code-graph pipeline execution ([071338a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/071338a945ff4785ce8c3c00748a293c8d0f75e8)) by Michael Usachenko
* **skills:** bundle repo-map helpers into main orbit skill ([19dac63](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/19dac6333a36ffa1b4024029e153fe239121f88f)) by Dmitry Gruzd

### Fixes

* **analytics:** record code_intelligence source_type in query events ([5530d1d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5530d1d6642131ea651eab0dab1e1ce51b0d7d03)) by Michael Angelo Rivera
* **code-graph:** 1-index line and column positions at the projection boundary ([8420c38](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8420c386d8a133b958347c82a55448d53917daa1)) by Michael Angelo Rivera
* **code-graph:** dedupe JS/TS exported symbols to one definition row ([c8420c7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c8420c7da1eda7df3977daf4a4133b407839c2b5)) by Michael Angelo Rivera
* **code-graph:** populate name for C# aliased using directives ([66bc113](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/66bc113447e0104ef72d0e2c23cac2250b636af7)) by Michael Angelo Rivera
* handle Arrow offset overflow in code pipeline Go worker ([bfacaac](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bfacaacd3f44b28b37b3f65572fe10f0167f8848)) by Dmitry Gruzd
* **indexer:** scope stale edge cleanup to project+branch via source_id subquery ([185ae12](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/185ae12da8879ca3008dcd4f6bceb73ac228fc6d)) by Michael Usachenko
* skip symlink-escape archives instead of retrying indefinitely ([1823cbe](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1823cbe3c12d857be00dcca3a3d2615b3619552c)) by Dmitry Gruzd

### Performance

* **code-graph:** avoid redundant UTF-8 revalidation in [secure] indexer hot paths ([30e21a7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/30e21a77fd48224e9a77e148597ec85bf270c63e)) by Michael Angelo Rivera
* **code-graph:** make C/C++ include-graph resolution linear (2.75x on chromium) ([9b5cc7a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9b5cc7aa7293b62d242ded1cd3d15a7ae0fa7061)) by Michael Angelo Rivera
* **indexer:** skip stale data cleanup on first-time code indexing ([a138f58](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a138f5861a8a920f034a905973949c8d3e24877d)) by Michael Angelo Rivera

### Other

* add Orbit skill installation page to source docs ([b773d80](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b773d807af3967aab2e45b5cb13eb6eadc52fbd0)) by Dmitry Gruzd
* **deps:** update rust crate duckdb to v1.10503.0 ([2667ff7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2667ff79e7d002ec51ade4f593c2a8c81ecd52a2)) by GitLab Renovate Bot
* **deps:** update rust crate serde_json to v1.0.150 ([c80d58f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c80d58f269e78d3fdfee7c5024612a27d8c57bc9)) by GitLab Renovate Bot
* **e2e:** add API surface and query-shape suites (group E) ([f90dd14](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f90dd14a98b186f70b66a4d20ea8f8b5dfc9c6e5)) by Michael Angelo Rivera
* **e2e:** add lifecycle and authz suites (group D) ([921f851](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/921f8510b31d1690d03807bfe324f23182f0eae6)) by Michael Angelo Rivera
* **e2e:** add security and membership graph suites (group F) ([5999c31](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5999c3106d6442e5a58f2d45bd09b5cb93514d60)) by Michael Angelo Rivera
* **lefthook:** move workspace clippy from pre-commit to pre-push ([09f32b2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/09f32b2649a6695e4696651574aa81a27a9abd28)) by Michael Angelo Rivera

## [0.65.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.65.0...v0.65.1) (2026-05-28)

### Fixes

* ensure musl release artifacts are published ([73e3790](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/73e3790b80c831dcffd89c6ab71b0c5c2f2561f1)) by Dmitry Gruzd

## [0.65.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.64.1...v0.65.0) (2026-05-28)

### Features

* **analytics:** proto-style typify codegen of iglu schemas, drop vendir ([a595dea](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a595deae5eb7d7a17a24a5821b63d523da265e98)) by Michael Angelo Rivera
* **billing:** add OTel metrics for quota gate ([573c9eb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/573c9eb2bbff8500b66c78ad08a52b4f67376329)) by Sharmad Nachnolkar
* **code-graph:** add per-file timing stats to pipeline output ([99f635c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/99f635ce2309aa1dd42c98210f0211dbf4a96e2b)) by Michael Usachenko
* **indexer:** add per-phase timing logs to code indexing pipeline ([97f644d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/97f644d43b94699675b059de75ffbf16b2c0c62d)) by Jean-Gabriel Doyon
* **indexer:** buffer code indexing writes and flush tables in parallel ([732dd16](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/732dd163dfc055c2f18e46ab004933598caa8861)) by Michael Usachenko
* **indexer:** enable async inserts for ClickHouse writes ([bd667e1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bd667e10737b5ccc03324f558723f0bac4332bf1)) by Michael Usachenko
* **indexer:** introduce IndexingObserver trait and wire into handlers ([36a8733](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/36a8733c5b2e529d3cbd4e93c802658fde66f70a)) by Jean-Gabriel Doyon
* **local:** add musl target for fully static Linux binary ([213da6d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/213da6ddf31e9dc5f6fe98cdc0ce71646f53c9b0)) by Dmitry Gruzd

### Fixes

* **grpc:** raise max header list size to 64 KiB ([1317a31](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1317a31ed3b5a2011332973e8b87686e99bed1a0)) by Bohdan Parkhomchuk
* **indexer:** restore transform duration log in SDLC pipeline ([966641e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/966641e72623a850032bae1a32a5d51c42e8cebe)) by Jean-Gabriel Doyon
* **observability:** label CH write duration by table ([12d11e8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/12d11e855ef78f44422c1e7427605812392a1b35)) by Bohdan Parkhomchuk
* register NATS KV indexing progress bucket in webserver startup ([4b1bd3c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4b1bd3c07d11fb7f6885ebd495cdcada600cdf18)) by Jean-Gabriel Doyon
* scope code indexer stale data cleaner to code-domain edge tables ([01d8b92](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/01d8b923d58b2a6d9d1180dc80c1b70379b3f362)) by Jean-Gabriel Doyon

### Performance

* **code-graph:** parallelize OXC cross-file resolution and lower file size cap ([f1f7f05](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f1f7f05ea9851c144c16c397a0fb0126021313c6)) by Michael Usachenko
* **indexer:** cache INSERT SQL in ClickHouse batch writer ([96ca73b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/96ca73b835f41638001d4a64f2604d75d78b7d02)) by Michael Angelo Rivera
* **indexer:** drop redundant allocations on hot path ([ff382a4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ff382a48466015e3b025a713f47fae0965d64e04)) by Michael Angelo Rivera
* **indexer:** precompute converter specs and fast-path edge routing ([ac422ed](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ac422ed610086c074bde2911a51d2fd8b435ac57)) by Michael Angelo Rivera

### Other

* add Duo/Orbit prompt routing architecture whitepaper ([24d161a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/24d161abef05dd0b0b8de8e9ee2eb3c3430febb4)) by Dmitry Gruzd
* bump SCHEMA_VERSION to 47 ([418dc5c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/418dc5ccd3ae7e2512e947d8875d2aa6b3d1e4ef)) by Michael Usachenko
* **deps:** update rust crate either to v1.16.0 ([3042abc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3042abc8dbe4be08e08f289caf1810518da1f274)) by GitLab Renovate Bot
* **deps:** update rust crate mimalloc to v0.1.51 ([c58198a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c58198a3ab7acd9e6026273273e297586c6c3bb7)) by GitLab Renovate Bot
* **indexer:** unify duration log field names to duration_ms ([d6ddc8b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d6ddc8b489582ca9e540a32c6a13205c2f12206f)) by Jean-Gabriel Doyon
* **observability:** rebalance histogram buckets ([8af2a4c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8af2a4c246c70ada58e9ad4cf422c8f4be988cae)) by Bohdan Parkhomchuk
* remove stale GlobalHandler/NamespaceHandler references ([56735b7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/56735b788738d4c6df918747d352166b2a001cc3)) by Jean-Gabriel Doyon
* **templates:** prevent agent slop via templates ([e0b6298](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e0b62980538efabf26077f4d713ee338e579cda1)) by Michael Angelo Rivera

## [0.64.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.64.0...v0.64.1) (2026-05-27)

### Fixes

* copy schemas and iglu vendor into runtime image ([fa48a25](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fa48a258c503c338d6c8ed0d95649dfbc8109ec2)) by Bohdan Parkhomchuk

## [0.64.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.63.2...v0.64.0) (2026-05-27)

### Features

* **indexer:** shuffle code backfill across namespaces ([1690907](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/16909071c0362690aa5b943e89e2875864037ec4)) by Michael Angelo Rivera
* validate analytics Snowplow contexts against vendored Iglu schemas ([2ca9e5b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2ca9e5be614774415550d9eafb7fa087f654ac5c)) by Michael Usachenko

### Fixes

* enforce per-file and cross-file resolution timeouts in code indexing ([7d2d402](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7d2d402569762fe404c5cbfe4fd41c1102ab57ed)) by Michael Usachenko

### Other

* **indexer:** cap concurrent indexing to half the code group ([d2edadf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d2edadf1858a1684b89e9dc1873fa43edc05fd57)) by Michael Angelo Rivera
* **schema:** bump SCHEMA_VERSION to 46 ([d5a9c61](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d5a9c61d4c609d1e0001a9ce7b79c38c2ba9c680)) by Bohdan Parkhomchuk

## [0.63.2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.63.1...v0.63.2) (2026-05-26)

### Performance

* **indexer:** reuse ClickHouse writers in code sink ([9042e23](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9042e236667a0a22fe8198a3680a757e60604ab1)) by Michael Angelo Rivera

## [0.63.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.63.0...v0.63.1) (2026-05-26)

### Fixes

* **indexer:** add backpressure to engine listen loop ([658e9be](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/658e9be0ba5ebdc1fe9cd5b6d177885125ba3405)) by Jean-Gabriel Doyon

## [0.63.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.62.0...v0.63.0) (2026-05-26)

### Features

* replace deprecated labkit analytics types with consumer-owned Snowplow contexts ([4ceea92](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4ceea923bf8b7cc36ebd9149902d3701cd5893f5)) by Michael Usachenko

### Other

* **schema:** bump SCHEMA_VERSION to 45 and regenerate DDL ([987cdc6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/987cdc67850132e9e22e2f86a4d7ba09f3db39d2)) by Jean-Gabriel Doyon

## [0.62.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.61.0...v0.62.0) (2026-05-26)

### Features

* **billing:** add CustomersDot usage quota gate for mcp/rest queries ([d6eac94](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d6eac9435bd333c732296c6f80406d1518d80eb7)) by Sharmad Nachnolkar
* **billing:** make quota fallback cache TTL configurable ([f5efa69](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f5efa69a2737535399290a1302f48ef35fb414c2)) by snachnolkar
* **code-graph:** index Ruby constant assignments as Definitions ([dd0fbb0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dd0fbb048b34aaf560dff5f55555c711c330b1d1)) by Michael Angelo Rivera
* **compiler:** replace trait-object pipeline with SSOT proc macro ([2452142](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/24521427e4966319cf978d44afefbb36e13baf4f)) by Michael Usachenko
* **indexer:** consolidate entity handlers with per-entity partitioning ([8eeefec](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8eeefecfdac82bc94e285869025f8788761088d5)) by Jean-Gabriel Doyon
* **ontology:** require explicit source on type:query etls ([db1e83c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/db1e83cadd66f0c64a829d2f6c06263ad3021a1b)) by Jean-Gabriel Doyon

### Fixes

* **code-graph:** parse JSX in JavaScript files ([4a7c7de](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4a7c7de37aecb56bb0b7e55e08ecf2a64f017893)) by michaelangeloio
* **compiler:** post-hydration filtering for virtual columns ([68bf616](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/68bf616142171e2fe36ab57528ee83321d431b86)) by Michael Usachenko
* **compiler:** spring cleaning — dead code, test consolidation, visibility ([214e686](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/214e686a2ff68340aa54fd97d7c2054d68ccb67f)) by Michael Usachenko
* **dashboards:** orbit dashboard drift cleanup ([5d788a2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5d788a22d213a82aa6cde80457769e54806f80d4)) by Bohdan Parkhomchuk
* **orbit:** address skill feedback items from evaluation ([a531c2c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a531c2cdb0f01bfa856f4284d855cc7ea8d4e532)) by Dmitry Gruzd
* **security:** tighten debug SQL gate to per-path access levels, remove admin bypass ([9f557d2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9f557d277b01ffa9cf7f58c2a364478cc07a9d02)) by Michael Usachenko

### Other

* add CODEOWNERS with SOX-scoped section for billing emission ([f052bca](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f052bca656cd030086cecea61f44a55396f82419)) by Michael Angelo Rivera
* add CONTEXT.md domain glossary ([e5c6318](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e5c63188e451e2b8ff5f5dcb64813bd4775ab0b6)) by Dmitry Gruzd
* **adr:** 013 — system notes edge materialization ([7fd8cf1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7fd8cf109e819d764c33a88d538c983b691117da)) by Dmitry Gruzd
* **deps:** update rust crate config to v0.15.23 ([ffff8aa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ffff8aa66b4b3409f3c199a94c23401b0f3238c6)) by GitLab Renovate Bot
* **deps:** update rust crate tar to v0.4.46 ([f3421ef](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f3421efcbab2fdcf3fd6bd86b62baa13d5805072)) by GitLab Renovate Bot
* **deps:** update rust crate toon-format to v0.4.6 ([36aeea7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/36aeea7ff88e490d362b8c3a859629f1d274660b)) by GitLab Renovate Bot
* **dev:** add contributor guide for adding a new language ([92ec2fd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/92ec2fd40afd4a88d241d476f62bc9463496fe22)) by Dmitry Gruzd
* **indexer:** composable SDLC pipeline query builder ([1618dd7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1618dd7a723f9a2fe07508c6cab39250daab1001)) by Jean-Gabriel Doyon
* **indexer:** remove llqm_v1, template-based SDLC pipeline ([ccf2a90](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ccf2a90ac9ff2af78c5d8d4d18013008a797461a)) by Jean-Gabriel Doyon
* **indexer:** run handlers concurrently, move engine config to subscriptions ([807eb9d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/807eb9da7837fb1da3a0fd42a10d80b822d77b98)) by Jean-Gabriel Doyon
* **install:** add platform install steps ([9bd4566](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9bd4566b7ecd835bb1346c6ff340d5f171c2fd6f)) by Bohdan Parkhomchuk
* **query-dsl:** data correctness tests for multi-filter range queries ([cfaa8de](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cfaa8de79159ff2becad862862ff7d76742a3411)) by Michael Usachenko

## [0.61.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.60.0...v0.61.0) (2026-05-21)

### Features

* **e2e:** surface deploy-time failures in diagnostics dump ([170052d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/170052d54afccef1de78963d908ac5da666c192f)) by Bohdan Parkhomchuk

### Fixes

* **indexer:** escape NATS `>` wildcard in durable name ([3ac0f93](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3ac0f93bfbf95d835213f9e2828956c3a6e0bfa6)) by Bohdan Parkhomchuk

### Other

* **observability:** document billing event metrics ([7380bf6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7380bf6d3a3e1ab1b0ee10d7167f9780eafe5348)) by Sharmad Nachnolkar

## [0.60.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.59.1...v0.60.0) (2026-05-20)

### Features

* **indexer:** scaffold entity-level SDLC indexing (ADR 014) ([c37f7fc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c37f7fc2aa02f159b92a010a68a9e38920aab4c5)) by Jean-Gabriel Doyon
* **orbit-local:** drop query DSL, expose DuckDB directly ([55f4680](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/55f468012e25ac89e62b811f600cfc0f63e0bf31)) by Michael Angelo Rivera
* **query-dsl:** allow multiple filters per property for range queries ([18fbd7a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/18fbd7acd21c88fade9de8d05e81bb1aea0f5916)) by Michael Usachenko

### Fixes

* **compiler:** remove dead QueryOptions fields and compiler_query_options.json ([9b47222](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9b472221cb3f278c1486ed13805753e5054cd894)) by Michael Usachenko
* **deps:** regenerate Cargo.lock for sqlparser 0.62.0 ([c6f2ed1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c6f2ed17ccdb429efc14087d2a67d2be16145194)) by Michael Angelo Rivera
* **e2e:** disable envoy-gateway to allow concurrent runs ([de1b78a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/de1b78a79b02555682e26c4f282ff508567750cf)) by Bohdan Parkhomchuk
* **nats-client:** self-heal KV bucket config and Drop-safe indexing locks ([231f750](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/231f75065d21bdaf24f5f27972638a39e5d3415d)) by Michael Angelo Rivera
* **ontology:** expose edge variants instead of flattened source/target lists ([7aba9ac](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7aba9ac2404f21641e025ae83d62a44d822e7370)) by Jean-Gabriel Doyon

### Other

* **compiler:** remove dead code, stale options, and unused dep ([26ef3d5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/26ef3d566f7eaf3413e4e07e02ece971abc378c1)) by Michael Usachenko
* **deps:** update rust crate arrow to v58.3.0 ([baca5b4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/baca5b4185910b5b0741e256020a77fb6f3a9c74)) by GitLab Renovate Bot
* **deps:** update rust crate sqlparser to 0.62.0 ([14d2e1f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/14d2e1f5fe625577ffd6fb09209767e123cdc789)) by GitLab Renovate Bot
* fix datalake typo to data lake ([41e80fa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/41e80fa37b1c7f07c5ba62dc8a234524d5b57621)) by Bob Singh
* remove more dead code across crates ([2168035](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/21680356478c00b4698ebbb7ea2eba03ef1e1922)) by Michael Angelo Rivera
* **skill:** fetch DSL from /orbit/schema/dsl via `remote dsl` ([cf1c946](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cf1c946d47303cddab16fdb954c008e6a719fdb4)) by Michael Angelo Rivera

## [0.59.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.59.0...v0.59.1) (2026-05-19)

### Fixes

* **ci:** restore OIDC setup for code-sign job ([e03d21f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e03d21f8a274b0ba1065c2cfea71e0fee1d248b7)) by Bohdan Parkhomchuk

## [0.59.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.58.0...v0.59.0) (2026-05-19)

### Features

* **analytics:** extract coding agent from client User-Agent header ([e6a11ef](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e6a11ef3a1cd5092e10e77a8083cf72768647894)) by Jean-Gabriel Doyon
* **install:** add Windows install.ps1 ([73c0c3d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/73c0c3da44ec6aea4b4ad796d29ef6d2a2899552)) by Bohdan Parkhomchuk

### Fixes

* **deps:** update astral-tokio-tar to v0.6.2 (RUSTSEC-2026-0145) ([e7731e9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e7731e965560e1732bbb06731eed1ca6fcae600b)) by Jean-Gabriel Doyon
* **query:** include correlation_id in hydration query log_comment ([f381a5d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f381a5d512092d213f2a97c70b4ee653f1a29b7b)) by Michael Usachenko
* **query:** remove server-side system.query_log enrichment ([33ceec1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/33ceec123658e25ca63913533f7f41376828fbee)) by Michael Usachenko

### Other

* **deps:** bump rust-analyzer crates to 0.0.333 ([9259be1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9259be13c721a113ba74bf87a82abf16ef2879ab)) by Michael Angelo Rivera
* **deps:** update opentelemetry to 0.32 and bump labkit-rs ([8133ca0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8133ca03420c599b1df3cdf1fbcc751a48269699)) by Jean-Gabriel Doyon
* **deps:** update rust crate arrow_56 to v56.2.1 ([d3e0631](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d3e06316b0fb924273660494917348d34ef94dd7)) by GitLab Renovate Bot
* **deps:** update rust crate arrow-ipc to v58.3.0 ([7a20dfd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7a20dfdc52ec1bde5178bb4741a2657d145bb2e9)) by GitLab Renovate Bot
* **deps:** update rust crate jsonwebtoken to v10.4.0 ([bbaffd8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bbaffd8f6fa33cba6d213ad4482dcb10749f1d6d)) by GitLab Renovate Bot
* **deps:** update rust crate parquet to v58.3.0 ([c1caf9a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c1caf9a1dec780eb1f9fcaf42598c257bcf2d816)) by GitLab Renovate Bot
* **deps:** update rust crate rcgen to v0.14.8 ([d28350a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d28350a0663e4b017a4150d91e227fcadd627c6c)) by GitLab Renovate Bot
* **windows:** code-sign orbit.exe ([80de329](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/80de329c277c26961aea640ce83ef1460917cc4b)) by Bohdan Parkhomchuk
* **windows:** cross-compile orbit.exe for Windows x86_64 ([78498b3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/78498b3894c4ee3a51105d0567bfbace4a07858c)) by Bohdan Parkhomchuk

## [0.58.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.57.0...v0.58.0) (2026-05-15)

### Features

* **analytics:** add event definition for gkg_query_executed ([f35f16c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f35f16c1c5882b327fb52e36a1e9029d0991413e)) by Niko Belokolodov
* **compiler:** truncate Date/DateTime group_by keys to bucket units ([4ab65f8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4ab65f85b79add7b416daa54133b6981ea7d9a8e)) by Michael Angelo Rivera

### Fixes

* **indexer:** capture Ruby module imports ([aee3700](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/aee3700d29d583d1d56f7cd486cf7e0dd53316d0)) by Michael Angelo Rivera
* **ontology:** add commit_sha and position fields to source_code default_columns ([be9d4bc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/be9d4bcccf9488f843b598adb64aed8e6d7d504a)) by Jean-Gabriel Doyon
* **ontology:** use correct FK for HAS_LATEST_DIFF edge ([b052f11](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b052f11df6728dd7c89742764bc8b0d4f20f51f5)) by Jean-Gabriel Doyon

### Other

* **deps:** update rust crate arrow to v58.2.0 ([fdf7b7c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fdf7b7c782e5d7f519ac548a3bb2032b58c8edd8)) by GitLab Renovate Bot
* **deps:** update rust crate arrow to v58.2.0 ([b365228](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b36522858f05ceca9bb9121e29e295bea002ccd4)) by GitLab Renovate Bot
* **deps:** update rust crate async-nats to 0.48.0 ([4a5b556](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4a5b556fecab610c6c27d8fb571360028d443f8c)) by GitLab Renovate Bot
* **deps:** update rust crate tokio to v1.52.3 ([2373ec9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2373ec921bc961e6fa9f9538b925272b5a452122)) by GitLab Renovate Bot
* **deps:** update rust crate tonic to v0.14.6 ([30f8e1c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/30f8e1cdff8005ccb70900b19fe913ecf13cb925)) by GitLab Renovate Bot
* **deps:** update rust crate tonic-build to v0.14.6 ([521b67f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/521b67f700d99c4aa8822e49dd96e03f89977103)) by GitLab Renovate Bot
* **deps:** update rust crate tonic-prost to v0.14.6 ([16ea775](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/16ea77552a56f352b42748c92d8685ce97ff8ae1)) by GitLab Renovate Bot
* **deps:** update rust crate tonic-prost-build to v0.14.6 ([5afd66d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5afd66dc93f3b1b1cb15464d8cbed36b1850d29f)) by GitLab Renovate Bot
* **mcp:** add opencode-specific config example ([da2d6b2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/da2d6b23e2144fcacbd82e4551e502d4b98fd713)) by Dmitry Gruzd
* **mcp:** document Claude Code native HTTP transport ([bb61469](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bb6146986a715f0fb3e3554aa62b54562d396b10)) by Michael Angelo Rivera
* **ontology:** clarify old_path vs new_path on MergeRequestDiffFile ([f537029](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f5370294008fc64132085112932988751ec85f1a)) by Jean-Gabriel Doyon
* **schema:** bump schema version to 44 ([22c6d92](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/22c6d9269dd2795f9d20c39b0114e762895c8eb1)) by Jean-Gabriel Doyon
* **skill:** add pipeline-for-MR recipe with source filter ([9612efa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9612efafafa5d4ea31332f1d36ee2c81640598ef)) by Dmitry Gruzd
* **skill:** document glab orbit local in orbit skill ([3e106b1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3e106b14faadbb2144e8548b7942932b0c2231b2)) by Dmitry Gruzd

## [0.57.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.56.1...v0.57.0) (2026-05-11)

### Features

* **billing:** add observability metrics and tracing ([04ba887](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/04ba887a13958db77405030ef2c2ad3e3e17c6a1)) by Sharmad Nachnolkar

### Fixes

* **compiler:** drop duplicate alias in neighbors lowering for non-default-PK center nodes ([1dfdfe1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1dfdfe1998939d8f7f2210ae05963ec67aec2581)) by Michael Angelo Rivera

### Other

* **deps:** update rust crate arrow-ipc to v58.2.0 ([957a181](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/957a181acb11687f5a9d28e930e5854b9e4f7624)) by GitLab Renovate Bot
* **deps:** update rust crate parquet to v58.2.0 ([cbc042e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cbc042eefc501ecd1a9624f7956226bfb5c26e18)) by GitLab Renovate Bot
* **deps:** update rust crate tokio to v1.52.2 ([86521bc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/86521bc60bd5c000a11cb59abe313c2eba4e9c61)) by GitLab Renovate Bot

## [0.56.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.56.0...v0.56.1) (2026-05-11)

### Fixes

* **grpc:** send raw goon bytes in formatted_text ([ff37c55](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ff37c55c15946a4e1fddbe649a6720df21847e17)) by Michael Angelo Rivera

### Other

* **adr:** add ADR 012 for GOON format design ([4cff5f1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4cff5f151b798cd322c60714c4374f0e1d3fa030)) by Michael Angelo Rivera
* refactor follow-up - remove extra disclaimers and fix CLI references ([00f5ada](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/00f5adaafdee61ebaece40fd4408fac97b481ba9)) by Uma Chandran

## [0.56.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.55.0...v0.56.0) (2026-05-10)

### Features

* **formatters:** implement GoonFormatter encoder ([e409b01](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e409b016b03a48c7862adc93424d53e09363c4fa)) by Michael Angelo Rivera
* **query:** support property grouping aggregations ([9a8d978](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9a8d978ce53375f3040085a17fa89ae1bc5e60f1)) by Michael Angelo Rivera

### Fixes

* **formatters:** surface every GraphResponse field in goon output ([354d51e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/354d51eb26e5f407b218457219ab49bad00305e7)) by Michael Angelo Rivera
* **ontology:** target vulnerability findings at occurrences ([784677e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/784677ed852bd477317b72ebc953c9d9cf91b00e)) by Michael Angelo Rivera
* **query:** use FINAL for node latest-row reads ([aa65346](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/aa65346bc99a1ea76491c1eb679d7392e0c21e62)) by Michael Angelo Rivera

### Other

* **e2e:** migrate aggregation queries to DSL v2 ([048d09e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/048d09e5cc6f883f977ac2f00ddd2e712e3068bf)) by Bohdan Parkhomchuk
* **e2e:** migrate aggregation response assertions to v2 rows shape ([2cc4beb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2cc4beb802796f236d97b1d394f6d17d04aab637)) by Bohdan Parkhomchuk

## [0.55.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.54.0...v0.55.0) (2026-05-09)

### Features

* **code-graph:** ruby metaprogramming and Rails DSL resolution ([5773cda](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5773cda73c9ab3547cdd861b814aa8d3b4d9b5e5)) by Michael Usachenko
* **ontology:** surface property descriptions in schema endpoint ([9067bef](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9067befc6ff6013349f3da6f689c6ae0f77f008a)) by Jean-Gabriel Doyon
* **orbit-local:** add `orbit sql` for raw DuckDB queries ([7b57a7a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7b57a7a4a82a38fc8f87afc6830ea940bf5803fa)) by Michael Angelo Rivera

### Fixes

* **ci:** tag-pipeline reliability for publish and proto jobs ([4a76577](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4a765776680158f4146692da384c504669135e6e)) by Bohdan Parkhomchuk
* **compiler:** allow scoped traversal_path filters ([bb7df0a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bb7df0a6307fbea1eaf378b53bfce7142a9c489d)) by Michael Angelo Rivera
* **compiler:** use arrayExists for hydration traversal_path filter ([8599a6c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8599a6ca8d22e3f9f75aca79dac2bff5cf7d7023)) by Michael Angelo Rivera
* **compiler:** use hybrid hydration path filters ([65485d1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/65485d1dd10876a7b8698a02d8677c4de1237514)) by michaelangeloio
* **observability:** count every compile error and pipeline failure ([c5eca5c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c5eca5c46e7e3b34220e89e8a5643ac32b7ba0a9)) by Michael Angelo Rivera
* **orbit-local:** use embedded ontology for index and query ([f5ffe73](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f5ffe73c97a00b001be33557a15ecb667db1aac3)) by Bohdan Parkhomchuk
* **schema:** require group_by for multi-node aggregations ([d0cf4f3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d0cf4f3cfb05663c0e188445c3a68d0b57584c1f)) by michaelangeloio

### Other

* drop dashboards-check from pre-commit hook ([c107d03](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c107d037a4ed57cd2fa562444b0b73b871626dea)) by Michael Angelo Rivera
* drop doc-lint from pre-commit hook ([34c80f8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/34c80f87c76ac07fb964490c9ef7ae42485aeb68)) by Michael Angelo Rivera
* **e2e:** bump gitlab/siphon/gkg pins ([29fe58c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/29fe58c76bca22903237f4b7952edf2a617121d7)) by Bohdan Parkhomchuk
* **ontology:** clarify old_path description for MergeRequestDiffFile ([b793ade](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b793adeaa3402529150485e5bb2a24b3ac4a2d77)) by Michael Usachenko

## [0.54.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.53.0...v0.54.0) (2026-05-09)

### Features

* **observability:** split compiler rejects from pipeline failures ([aaee90b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/aaee90ba9e66b7b17eac72323ac5f7ad54d2e771)) by Michael Angelo Rivera

## [0.53.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.52.0...v0.53.0) (2026-05-08)

### Features

* **analytics:** adopt orbit_query 2-0-0 schema ([c02934f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c02934f77f0ecf7814d90240d6deca1544f6d2c4)) by Bohdan Parkhomchuk
* **hydration:** extend TP narrowing to dynamic hydration ([1912b41](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1912b41047bbe67cd92e6854fadc49ed70b9b68e)) by Michael Usachenko
* **indexer:** add data deletion dashboard section and per-table duration logging ([69fd67a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/69fd67a9dc93ca5300b4ce7c72413533b5c07eaf)) by Jean-Gabriel Doyon
* **install:** add one-line install.sh for orbit local CLI ([0f5ede7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0f5ede745435cf140b1bfeb0a339869123189c26)) by Michael Angelo Rivera

### Fixes

* **code-graph:** eliminate [secure] self-call edges from member call resolution ([367856d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/367856d7622021260817b2f3c78b61dce86915f7)) by Michael Usachenko
* **indexer:** anchor namespace deletion grace period to deletion timestamp ([8db1870](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8db1870e3bf435c40e5e3583a738bc53c4924331)) by Jean-Gabriel Doyon
* **indexer:** derive table cleanup list from ontology instead of information_schema ([b670a7a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b670a7a160cfd1fc20254229766c13665b2e5bf6)) by Jean-Gabriel Doyon
* **release:** bundle libduckdb in orbit binary ([1e5fc09](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1e5fc094776abff14316cc3ee9f26d561958dfe1)) by Bohdan Parkhomchuk

### Other

* refactor follow-up part 2 - remove bold used for emphasis and update GitLab Duo references ([7a8f104](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7a8f1040d1f61ac89798a23a61160b1785bc077b)) by Uma Chandran
* **release:** sign darwin binaries via Cloud HSM ([af70d86](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/af70d86d81e8c88166e1faa1ad55b89c31ce476c)) by Bohdan Parkhomchuk
* rewrite the Orbit / GitLab Knowledge Graph docs ([dc15433](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dc154339dd6dc097fdde150f42d4dc43297e0fa0)) by Meg Corren

## [0.52.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.51.0...v0.52.0) (2026-05-08)

### Features

* **compiler:** narrow hydration scans via traversal_path pushdown ([00184af](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/00184afdc6f892085f145effcac1e3e3feb23fc1)) by Michael Usachenko
* **server:** add Orbit agent command RPCs ([a88c0ef](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a88c0ef1988b09e5957047ffabb0542856d6ae26)) by Michael Angelo Rivera

### Performance

* **code-graph:** share IncludeIndex via Arc, cache BFS per-file ([fa1c073](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fa1c073e4ebbaa3b638f7caa8ed4184f3f317064)) by Michael Usachenko

### Other

* add ADR 011 — agent command surface (lazy-mcp pattern) ([ddd1934](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ddd193413d110fee0f937f0d08a888abd639f0da)) by Dmitry Gruzd
* **billing:** extract orbit-billing crate ([6448153](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/64481533f83cb7ed620e9876de4410c0bbff137b)) by Sharmad Nachnolkar
* focus linting tasks on specific markdown files ([613626a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/613626a5600289f0dff2161081e65179fa089521)) by Evan Read

## [0.51.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.50.0...v0.51.0) (2026-05-06)

### Features

* **orbit-skill:** use glab orbit CLI subcommands ([a444049](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a44404973f9ed1470ae98032efcdb0ecaaecaeba)) by Dmitry Gruzd

### Performance

* **ddl:** enable minmax indexes on all DateTime columns ([4ba724b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4ba724b63f77c5e8209ab3fe3a6526061448b8f3)) by Michael Usachenko
* **indexer:** overlap extract and write in SDLC pipeline ([b77b019](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b77b01950454a285410cc8957ad6f54fa3e8ab82)) by Jean-Gabriel Doyon
* **query:** fk narrowing + 31 missing FK column declarations ([b2aa00f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b2aa00f6d0902c217b72c98334799a1db801e79a)) by Michael Usachenko

### Other

* **ontology:** bump schema to 40 ([08e4100](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/08e4100b24a86e013dbc37983dec3f630c52d509)) by Jean-Gabriel Doyon

## [0.50.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.49.0...v0.50.0) (2026-05-06)

### Features

* **code-graph:** add preliminary C++ language support ([05eac49](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/05eac49346160f299fe0087aeb3b948e99f56a5f)) by Michael Usachenko

### Fixes

* **indexer:** connect code branches in graph traversals ([642c65f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/642c65fd156979a860a561a7d4ae8a5472ec315c)) by michaelangeloio

### Performance

* **query:** fix narrow CTE alias bug, CH settings, profiler improvements ([e8ebf71](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e8ebf71f80fa64cf01d75af3ffb4c20e65588881)) by Michael Usachenko

### Other

* **deps:** update rust crate rustls to v0.23.40 ([f6ada5d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f6ada5d9890a419199ff48617625e1c0ee831925)) by GitLab Renovate Bot
* **e2e:** nudge projects to dodge CH MV race ([28f1288](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/28f1288398e367ac7d670b106181fd2ffbd2acf1)) by Bohdan Parkhomchuk
* **e2e:** run clickhouse on emptyDir ([a54a2a6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a54a2a68477a06ad25459cd3a4331d9bffad03ab)) by Bohdan Parkhomchuk
* enable sccache in docker image ([fa42d78](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fa42d783bbe30d2859e76073df722a967b84a790)) by Bohdan Parkhomchuk
* **query:** remove v1 compiler and flatten v2 module structure ([aab5962](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/aab5962cea4978cae5481d79afe83ee2ea2ae0d9)) by Michael Usachenko
* **release:** build and publish orbit CLI on tag ([2e57ab9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2e57ab9e2456c4995c2c675500f8664e9b85f1be)) by Bohdan Parkhomchuk
* update docs linting tools and docs linting container image ([8f525a2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8f525a205ed9b140f09092e3e796e505bbaeec9b)) by Evan Read

## [0.49.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.48.0...v0.49.0) (2026-05-05)

### Features

* **code-graph:** introduce cross-language symbol resolution via language families ([1aaffbe](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1aaffbe142da5e8c5f41f01887825de56c912d0d)) by Michael Usachenko

### Performance

* **indexer:** reduce batch size, add concurrent writes, interleave transforms ([6acfc44](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6acfc446bd4f8c23004b88395c3b69778c622b54)) by Jean-Gabriel Doyon
* **indexer:** stream Arrow IPC per-RecordBatch instead of buffering full payload ([da31ceb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/da31ceb3a9f8582ae845a9f01dfd4984ff68c39f)) by Jean-Gabriel Doyon

### Other

* bump schema version to 38 ([3903af1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3903af174079ef27d0c6eb6260797f7af9244e29)) by Jean-Gabriel Doyon

## [0.48.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.47.0...v0.48.0) (2026-05-05)

### Features

* **compiler:** edge-first query lowering ([4b95801](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4b95801bd2f9d8200f90e1032a4ac5aa80a749df)) by Michael Usachenko

### Performance

* **indexer:** reuse ClickHouse client across writes ([bca46b2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bca46b2d92f6577dd1e0cb24813dd5760aafe4e8)) by Jean-Gabriel Doyon

### Other

* **orbit-skill:** add missing query patterns and troubleshooting recipes ([8301e9b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8301e9bbd7ded2dc865590f353636becb33cfab3)) by Jean-Gabriel Doyon
* **query:** add no-alias aggregation tests to catch default alias regressions ([761ebb8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/761ebb8cc0874981bbe882fcdcfdadf803918dfd)) by Michael Usachenko

## [0.47.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.46.0...v0.47.0) (2026-05-05)

### Features

* **analytics:** add missing query event context fields ([a4b4ae3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a4b4ae31eb4fb46f1d7e6d6ccfd906c9df3e12cb)) by Bohdan Parkhomchuk
* **indexer:** log per-batch timing breakdown in SDLC pipeline ([0cf401d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0cf401deaf3764f38e79a287768500298c240417)) by Jean-Gabriel Doyon
* **ontology:** persist FK columns on node tables for query optimization ([a4457de](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a4457dea93723bf11898462b2d10a54b1ee6de08)) by Michael Usachenko

### Fixes

* **e2e:** pin gitlab-workhorse digest ([458da78](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/458da78bc6bf70e2cca775cd8bc1fe55186c0484)) by Bohdan Parkhomchuk
* **ontology:** align Project ability with source-code entities ([8881d91](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8881d91fb432dc5434a1c768059d993f73025828)) by Michael Angelo Rivera

### Other

* bump schema version to 37 and regenerate DDL ([6e2d610](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6e2d610b440577b13c1f0c8441f6ba269dfbbc53)) by Jean-Gabriel Doyon
* **e2e:** bump gitlab pins ([3516955](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/35169557416c7003ba18ed2fef63397ecd3d6c8b)) by Bohdan Parkhomchuk
* **e2e:** skip rebuild if image exists for SHA ([85f8250](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/85f8250855c9d081b6288dc9759f9d52c7179856)) by Bohdan Parkhomchuk

## [0.46.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.45.0...v0.46.0) (2026-05-04)

### Features

* **code-graph:** store start_char and end_char for definitions and imports ([f2e5e1f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f2e5e1f536bdd8cadc83a00e3465328a1b2035ff)) by Kai Armstrong
* **indexer:** propagate envelope ID as correlation_id in engine spans ([3cbaf60](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3cbaf605934707e28873a4eece0d0de6b723e1e6)) by Jean-Gabriel Doyon

### Fixes

* **e2e:** clean orphaned cluster-scoped helm resources ([9c09e3a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9c09e3a3731f6ebd37be7fb19b8f3d14b991d749)) by Bohdan Parkhomchuk
* **observability:** reduce metric cardinality to stay within Mimir limits ([5625bed](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5625bed82aa3321c0fb3288d1916c2084530b492)) by Jean-Gabriel Doyon
* **ontology:** enable allow_part_offset_column_in_projections for LWP tables ([e0cf94a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e0cf94a47275322321c6c5745e5155f68fef39ff)) by Michael Usachenko

### Other

* **deps:** update all ra_ap crates to 0.0.331 ([23ad5e2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/23ad5e25c32ca3c6617d0ba07d97afebd0811a40)) by Jean-Gabriel Doyon

## [0.45.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.44.0...v0.45.0) (2026-05-04)

### Features

* **analytics:** emit gkg_query_executed Snowplow events ([b939daf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b939dafc5eb0d9c73a59ade155f366441b7dd1a1)) by Bohdan Parkhomchuk
* **indexer:** parallelize entity plan execution within namespace indexing ([a25e486](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a25e486383067d87c1f94769a89414bf8b99e63b)) by Michael Usachenko
* **ontology:** add lightweight projections for FK column lookups ([53fab0d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/53fab0d65ed7ba1bfc722acfc021d3654886ce14)) by Michael Usachenko
* **resilience:** add circuit breaker decorator for ClickHouse clients ([63c10e8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/63c10e860d60071f3d780daccb46c5a9198653da)) by Jean-Gabriel Doyon
* **resilience:** add circuit breaker decorator for NATS client ([c72aec4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c72aec4cad86fe3f333310e4b80ad22da341caff)) by Jean-Gabriel Doyon

### Fixes

* **indexer:** keep graph counts scoped to live rows ([325a388](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/325a388ff6254a687cc4f58183beb35a618a28a4)) by michaelangeloio

### Performance

* **indexer:** pre-sort and dictionary-encode SDLC edge batches ([9309437](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/93094379388d26b5f3b6e3c13455fb79e63fdfb9)) by Michael Usachenko

### Other

* **code-graph:** stabilize benchmark repo cache ([3129215](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3129215ecdb5c047ad3e666c38e22e10ab3e43e4)) by Michael Angelo Rivera
* **deps:** update ra_ap_* crates to 0.0.330 ([6ec6272](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6ec6272912f5062fa719d11b4c4b3f4224bca79b)) by Jean-Gabriel Doyon
* **e2e:** stabilize code backfill indexing wait ([df33029](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/df330294fa30de0dd7159c2afd901f13e46b8441)) by michaelangeloio
* **indexer:** derive dictionary encoding from ontology, move prepare_batches to utils ([9e8a3e4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9e8a3e4ad38bb3c0e08615cd334b00984050b23e)) by Michael Usachenko
* move query_response.json to config/schemas ([2125f1e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2125f1e2506d081fe212fdaaa1036532240c325f)) by Michael Angelo Rivera

## [0.44.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.43.0...v0.44.0) (2026-05-03)

### Features

* **code-graph:** add initial C language support ([04433ee](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/04433eef78da872995e5df7927e88ab436c63416)) by Michael Usachenko
* **code-graph:** bind property types in C# ([f809a26](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f809a26f2c0e586001b1553e9b40f36fa933af1c)) by Anthony Juckel
* **code-graph:** create File nodes for all git tree files ([50558ea](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/50558eae458a78959872b6385d08b5731ff854aa)) by Michael Angelo Rivera
* **code-graph:** preserve custom imported calls ([c23e54d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c23e54de6532a3b5ff1c133964e81b0f11da2b59)) by Michael Angelo Rivera
* **code-graph:** support JSX React and Next calls ([7bdabfe](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7bdabfe8efda3073b908ef2bde837dd0f3d69c3c)) by Michael Angelo Rivera
* **ontology:** add FK metadata to edge variants ([7a22824](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7a22824705d889c270dbf395f295d591e2030037)) by Michael Usachenko
* **ontology:** denormalize all low-cardinality node properties onto edges ([01c5b48](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/01c5b48c8b7ef012b57a31cc2c73a2dd303722c5)) by Michael Usachenko

### Fixes

* **ci:** preserve null job failure reasons ([52b20e6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/52b20e6cf5c1fd5528ae12455051d98cd1a8a5af)) by Michael Angelo Rivera
* **code-graph:** preserve generic imported calls ([58584df](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/58584df9e94329cb4911f89c6713b166debe65dc)) by Michael Angelo Rivera
* **e2e:** align fixture counts and namespace dispatch ([5308025](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/53080255ec2fa3a05cdcf05d6cb63c23a8546428)) by michaelangeloio

### Other

* **indexer:** restructure crate layout and align module conventions ([b6c9421](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b6c94219a1290901c78b09c624b010418050f851)) by Jean-Gabriel Doyon
* **ontology:** add missing delta+l4z codec to Int64 columns ([bc7af72](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bc7af7268fea595ca883350dfd5aa35763177e91)) by Michael Usachenko
* **ontology:** switch remaining Int64 Delta+ZSTD columns to Delta+LZ4 ([6540773](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6540773de15d9872209a8255cc58a1466a1db8dc)) by Michael Usachenko

## [0.43.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.42.0...v0.43.0) (2026-05-02)

### Features

* **ontology:** separate CI edges into dedicated gl_ci_edge table ([97609e5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/97609e5127e71b045ada9a44636dce7dedb793f5)) by Michael Usachenko

### Performance

* **schema:** add ngram skip indexes and auto column statistics ([1af5814](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1af5814b010f8b84a00e376734b445faea26738a)) by Michael Usachenko

### Other

* **indexer:** restructure top-level files into engine/ and config modules ([4256cbd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4256cbd3f58761d4384ea55727556b52b3db0c7d)) by Jean-Gabriel Doyon
* update landing page ([8d45d50](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8d45d502a9f8d3717c8661c0ac5ca1c0af525bfb)) by Phillip Wells
* update mcp tools ([517de22](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/517de2258ca166cf03a762a663335573ede09751)) by Phillip Wells
* update query language fields ([2080468](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2080468434207ac46d24d5fc7d903c21be48d690)) by Phillip Wells
* update troubleshooting ([2cce45d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2cce45d95c0635abefabb46947341ffb9ef7d1bf)) by phillipwells

## [0.42.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.41.1...v0.42.0) (2026-05-01)

### Features

* **content:** add diff virtual field to MergeRequest ([5d20fc1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5d20fc1a5b7de1757bb426491369ea02e2cab97c)) by Jean-Gabriel Doyon
* **server:** add MR diff virtual field resolver and gitlab-client methods ([ad8c284](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ad8c2840b042c0ee494dcf5c5f465f93c5b4c4c0)) by Jean-Gabriel Doyon

### Fixes

* **indexer:** resolve merge_request denormalised fields from siphon sources ([c97b251](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c97b25164d329b3833ef79ac122ddf066f167d4c)) by Jean-Gabriel Doyon

### Performance

* **compiler:** partial-match edge tag rewrite for mixed-filter queries ([02ab415](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/02ab415a0ae22d0e9d902dcbd3b70035d41e693e)) by Michael Usachenko

## [0.41.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.41.0...v0.41.1) (2026-05-01)

### Fixes

* **auth:** allow cross-org traversal paths in security context ([d0a1e59](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d0a1e59016a2956666f102ffec6125c02dc7564e)) by Jean-Gabriel Doyon
* **indexer:** add stream max age to nats for disaster recovery ([0812b49](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0812b496f3399fd881ac04014a0f1763d2e49768)) by Jean-Gabriel Doyon

### Performance

* **ci:** split compiler integration tests out of unit-test job ([f32ea71](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f32ea71936b6a7628e9bc136dc1929099bb895eb)) by Michael Usachenko
* **compiler:** add LEFT SEMI JOIN support and move perf options to derived schema ([39a83e0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/39a83e05411de3627f2b53029e35cf87656d4282)) by Michael Usachenko
* **compiler:** extend edge tag filtering to cascade and hop frontier CTEs ([022879b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/022879bead2fbf82edba7ec77c23f5283b3de6ff)) by Michael Usachenko

## [0.41.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.40.0...v0.41.0) (2026-04-30)

### Features

* **compiler:** materialize multi-referenced CTEs for ClickHouse ([fba4392](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fba4392b236839257d6911698c9fb828a5ca4955)) by Michael Usachenko

### Performance

* **compiler:** deduplicate cascade and hop frontier CTE outputs ([ff0a6a8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ff0a6a81099f663aec01f249f718625bd9b56910)) by Michael Usachenko

### Other

* **schema:** bump SCHEMA_VERSION to 24 ([79db0f6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/79db0f66a94efc20569fbbc51317a364cad9b11a)) by Michael Usachenko

## [0.40.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.39.0...v0.40.0) (2026-04-30)

### Features

* **resilience:** add circuit-breaker crate ([a8c1f9c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a8c1f9c52bd5b12a579f101583e8219e96d9678c)) by Jean-Gabriel Doyon

### Fixes

* **indexer:** drop siphon_namespaces join from namespace dispatcher query ([8f3ba26](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8f3ba2692c2c163b0f68c5b0e061280a49642f64)) by Jean-Gabriel Doyon
* **mise:** switch go-jsonnet from aqua to github backend ([356a696](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/356a696dc30b135bd478fe494de170633904f954)) by Thiago Figueiró

## [0.39.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.38.0...v0.39.0) (2026-04-30)

### Features

* **compiler:** optimize queries using denormalized edge tags ([c2fc219](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c2fc219eed2e762be7d0933ff4afd2af4178e2de)) by Michael Usachenko
* **config:** add analytics enabled + collector_url fields ([fb5ad25](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fb5ad25e0bb15907178af7355ecd4a4743fb887a)) by Bohdan Parkhomchuk
* **indexer:** populate denormalized edge tags at index time ([269bfd6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/269bfd67ecfa5b98c054d441675a92ec9d9383a8)) by Michael Usachenko

### Performance

* **compiler:** cascade from auth-scoped nodes when no node_ids exist ([ae7fa6f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ae7fa6f3fff049d6465d3a7eae515c9b5bad23d0)) by Michael Usachenko

### Other

* add gitleaks secrets detection to pre-commit hook ([ea7d5f9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ea7d5f9b9c10979a52c24fcba2c6ff9396df1ad0)) by Dmitry Gruzd
* **compiler:** add skip_dedup query option ([23945e5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/23945e5887bfc8dff832c13f4c74d07cf4cb6d7d)) by Michael Usachenko

## [0.38.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.37.1...v0.38.0) (2026-04-29)

### Features

* **ontology:** add edge property denormalization schema and DDL ([ca32cb9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ca32cb92240c2d638202a58a8a5d680ff559378f)) by Michael Usachenko
* **schema:** add pipeline_id FK and projections on gl_job and gl_stage ([2f08dae](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2f08dae11de87168c1fae8841f24aefcfd8dc81a)) by Michael Usachenko

### Performance

* **compiler:** use id-only sort key for cascade-fed dedup subqueries ([c75bee3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c75bee3d819effa4c0a6804718e23fa16573e239)) by Michael Usachenko
* **schema:** add _deleted to code graph RMT, projections on MR and Note, granularity 1024 ([38f1620](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/38f1620d1d34c37874124fca2351f371cfbb8c47)) by Michael Usachenko

## [0.37.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.37.0...v0.37.1) (2026-04-29)

### Fixes

* **indexer:** use batch pull instead of no-wait fetch in NATS subscription loop ([9f7a936](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9f7a936ab07a6b19d1723578be0d7ce30e24f612)) by Jean-Gabriel Doyon
* **query:** prune filtered path-finding frontiers ([b429a88](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b429a8810d54d51cf3f93438348a124424f12f67)) by michaelangeloio
* **query:** prune wildcard traversal SQL shape ([b97620b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b97620b24afd21a2bc77e70782e753f2285f4436)) by Michael Angelo Rivera

### Performance

* **compiler:** collapse traversal paths via trie subsumption ([4817199](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/48171999631fd3568f346aa7e416839f416cc493)) by Michael Usachenko
* **e2e:** combine license and PAT bootstrap ([4efd4d8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4efd4d868b53bb79d27fc047d561f5d0cfedf6aa)) by Bohdan Parkhomchuk
* **ontology:** add code-edge relationship projections ([80ab470](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/80ab470c83c2451856d30fb9bb0741eedb5905ab)) by michaelangeloio

### Other

* **e2e:** cover role-scoped authz matrix ([a2e3c57](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a2e3c57034a43d430c39d5fb2970e5f1fa3966e1)) by Michael Angelo Rivera

## [0.37.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.36.0...v0.37.0) (2026-04-29)

### Features

* **compiler:** text index query lowering and token search operators ([5e8e234](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5e8e234f6a9299358ccb8209eba2fe9b911c6fb9)) by Michael Usachenko

### Performance

* **clickhouse:** use planner defaults and temporal minmax ([714bda5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/714bda50c1611f0945d12c97d01116f125d8d822)) by michaelangeloio

## [0.36.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.35.0...v0.36.0) (2026-04-28)

### Features

* **server:** classify execution errors with diagnostic hints ([ed15068](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ed15068738b4ed4caa8260f201451134015bd6d9)) by Michael Usachenko

### Fixes

* **indexer:** report SDLC row count metric per batch instead of per pipeline ([63906d9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/63906d9ebbed279e7464a02e121bd00ce84ff8d4)) by Jean-Gabriel Doyon

### Performance

* **compiler:** extend hop frontiers and multi-hop cascade to all query types ([1689c77](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1689c774afa16e1caea67a72029687d606c78f49)) by Michael Usachenko
* **compiler:** inline _nf_* CTE filters into dedup subqueries ([589a4e8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/589a4e8970c981bae86e89a07dd0caf66dd201a1)) by Michael Usachenko
* **indexer:** skip non-parsable files during archive extraction ([5eb0250](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5eb0250c00d04da55b793b9c0117bf15e9f8faea)) by Bohdan Parkhomchuk
* **ontology:** add text indexes on hot string columns (CH 26.2+) ([90a4e9f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/90a4e9fd0fa2fa318dd1d5eae8578f25ea89ea62)) by Michael Usachenko

### Other

* **code-graph:** typed file outcomes replace string-classified errors ([43e3321](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/43e33210bf36b939128d9a2c59b960757937ca40)) by Michael Angelo Rivera
* **deps:** bump testcontainers 0.27.1 -> 0.27.3 and fix advisories ([b3b4cb5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b3b4cb5b381bfaed9adffd0ef04e5f162b103550)) by Jean-Gabriel Doyon

## [0.35.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.34.1...v0.35.0) (2026-04-28)

### Features

* **graph-status:** per-entity authorization for entity counts ([2e4f514](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2e4f51451f2a6f013178f8dfe87e635d4215fcf0)) by Jean-Gabriel Doyon
* **observability:** resources rows and rails-kg merge ([e04fcc1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e04fcc152c231283f446518f275f1ca7bace72ae)) by Michael Angelo Rivera
* **ontology:** allow multiple FK edges per source column ([17c42fc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/17c42fc58e263269ede8f233d82ad87a40ca2bce)) by Michael Angelo Rivera
* **ontology:** close CI graph gaps for runner attribution and parent/child pipelines ([f0b38fd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f0b38fdb92079daecb0f645b767bc027a67f4474)) by Michael Angelo Rivera
* **ontology:** source ASSIGNED and HAS_LABEL edges from standalone Siphon tables ([c695b12](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c695b12a374b2e2c4faab2a5310d67d17fcae5ca)) by Jean-Gabriel Doyon
* **ontology:** source REVIEWER, APPROVED, ASSIGNED edges from standalone Siphon tables ([0205dfe](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0205dfe7a0fa4e589f641e3af2b3eecfce906b7a)) by Jean-Gabriel Doyon
* **query:** add include_debug_sql option to control SQL in responses ([a8779a7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a8779a7cd847b7d05376b4889df320b42d5b6b27)) by Michael Usachenko

### Fixes

* **code-graph:** mask sign bit so node ids are always positive ([950394e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/950394eea6ce3e9eaf2198e71b6138da3afd4f68)) by Michael Angelo Rivera
* **compiler:** bind DateTime literals as typed DateTime64 params ([ffb69ac](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ffb69ac113cd7111c3e11b1a7b70a73680dff23d)) by Michael Angelo Rivera
* **compiler:** reject direction both on aggregation relationships ([34328a6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/34328a6e3f5196e5027d2663f5e9ea5eada2900e)) by Michael Usachenko
* **compiler:** require rel_types on path_finding with filtered endpoints ([e735f64](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e735f646275f99c37188fd556ffd12ea074dd245)) by Michael Usachenko
* **compiler:** surface ontology validation errors to clients ([42a785d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/42a785d08f0db7e7a10bc02f134eb7f1b36bdbad)) by Michael Usachenko
* **compiler:** wrap UNION ALL in subquery when outer LIMIT or ORDER BY present ([7e66950](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7e66950fe844d98b4828c5421da544c533aead1e)) by Michael Angelo Rivera
* **formatter:** dedupe path_finding and neighbors edge versions ([b993573](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b993573339620a7207ed6752eb55a27dd013361e)) by Michael Angelo Rivera
* **indexer:** use correct label for group permit active_permits decrement ([992f448](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/992f44866acdf162f3613271d541bdf28db6f7d0)) by Jean-Gabriel Doyon
* **observability:** add LATENCY_SLOW buckets for long-running indexer metrics ([6f8f47e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6f8f47eb24d044ff7950587075ae8d741c7ad556)) by Jean-Gabriel Doyon
* require group_by for multi-node aggregation queries ([72f16e0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/72f16e0ebca1736b341ac347d111186443d906a7)) by Michael Usachenko

### Performance

* **compiler:** cascade CTEs for multi-hop aggregation relationships ([f1c7b10](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f1c7b10c59f55aaed5309631e6d5accc2900935f)) by Michael Usachenko
* **compiler:** hop frontiers fire for filter-derived CTEs ([9ad461d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9ad461dd5fb6d6a9ef7797db1cbde8abe5f10c5b)) by Michael Usachenko

### Other

* clean up remaining search query_type references ([869573c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/869573c431b35a9e8de719d9c250804c982eee6d)) by Michael Angelo Rivera
* **code-graph:** remove legacy parser and linker ([b0cc291](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b0cc291dd5287e74312fb0ade6e198aa1c0ab580)) by Michael Usachenko
* **queries:** replace search query_type with traversal ([5c6a491](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5c6a49112dd9b8152de1484441d362fbdb421057)) by Jean-Gabriel Doyon

## [0.34.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.34.0...v0.34.1) (2026-04-27)

### Fixes

* **indexer:** provision full subject union on GKG_INDEXER ([4671b25](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4671b25222cb205a3b379efbcb9169c5b14e8bb6)) by Bohdan Parkhomchuk

## [0.34.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.33.2...v0.34.0) (2026-04-27)

### Features

* **compiler:** add hop frontier CTEs for multi-hop traversals ([a46af71](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a46af71af9bacee9a2930b4ff44546e2bc725fb3)) by Michael Usachenko
* **compiler:** allow filters and id_range on path_finding endpoints ([3d0f9f7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3d0f9f735103820e680ab538e0b8fb0316802fc1)) by Michael Usachenko
* **grpc:** add ResponseFormat support to GetGraphStatus ([fa2752c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fa2752c6d809584ecf24904ecb11d97515aa2756)) by Jean-Gabriel Doyon
* **indexer:** selectable modules per indexer process ([4ed457d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4ed457d0986d0521192aee7b3f8ab39cb0507617)) by Bohdan Parkhomchuk
* **indexer:** split benign code-pipeline file skips out of errors_total ([99478ab](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/99478abb8e27d88d8bd18b720b205a0a7a6b39c7)) by Michael Angelo Rivera
* **observability:** story-shaped indexer dashboard with code/SDLC split ([84b60f9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/84b60f98eca6f54c5c59697c2ba709b3c59a31a0)) by Michael Angelo Rivera
* **ontology:** register CALLS and EXTENDS, drop custom Ruby pipeline ([5c8872a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5c8872acbd57a02d01a7ebf4847b8a1e8a45be14)) by Michael Angelo Rivera

### Fixes

* **compiler:** close selectivity validation gaps for path_finding and id_range ([a57ae4f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a57ae4f83e9e543e30322801a1d4e503a2a9d305)) by Michael Usachenko
* **compiler:** reject unbounded queries that cause full-table scans ([8dd64ff](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8dd64ff2ac181035e5ca4800821ede9d07280072)) by Michael Usachenko
* **e2e:** fix broken test harness ([24d10bf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/24d10bf13f71337e6ee553d577fdc771a6fa3419)) by Bohdan Parkhomchuk
* **indexer:** classify permanent vs retryable handler errors ([75b4d3f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/75b4d3f46ba366878da1a0181ba21176b526dbad)) by Jean-Gabriel Doyon
* **indexer:** match code indexing lock TTL to NATS ack_wait ([65ad7b7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/65ad7b7e8d62f98f5e0be026185230c98ebc5560)) by Jean-Gabriel Doyon
* **indexer:** pin dead-letter stream max_age to 0 (no expiry) ([854eb2d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/854eb2d080d09f9cbbf7c0b7804e2070cba69c02)) by Jean-Gabriel Doyon
* **indexer:** write checkpoint on 404 ack in code-indexing handler ([8d53891](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8d53891cfa7ce281347fe0342553761c1af87174)) by Michael Angelo Rivera
* **query-engine:** per-entity role scoping for authz ([c24b2b9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c24b2b971e57a2536fceba5fe8953d6deb18995b)) by Michael Angelo Rivera
* **tests:** add selectivity to CALLS/EXTENDS test queries ([6746c24](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6746c247241a6142af359c1134ad4500731c1b4d)) by Michael Usachenko
* **tests:** migrate stale search query_type to traversal ([f4537d9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f4537d9ed3ecf34727913c125f2a546d412bd7a0)) by Bohdan Parkhomchuk

### Performance

* **compiler:** close 2 aggregation-traversal cliffs ([5930c8b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5930c8bd5d87ee2e67fbbbbb13bc5c94cb13f4fd)) by Michael Angelo Rivera
* **compiler:** close 4 query cliffs ([6fdc896](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6fdc89638c03addff01702810c77c49930a228f9)) by Michael Angelo Rivera
* **compiler:** close variable-length traversal cliff ([6f08588](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6f085884f340838e86cb5e217a59d2e67a9fd90c)) by Michael Angelo Rivera
* **compiler:** hoist sort-key filters into aggregation dedup subquery ([96adcd9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/96adcd9373a6bdb5826216c69da6955ecfd5ea69)) by Michael Angelo Rivera
* **ontology:** add source-side aggregate projection to gl_edge ([750c095](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/750c0959cf711682346efa1627ee29d3520dfd56)) by Michael Angelo Rivera

### Other

* **compiler:** make search a special case of traversal (1 node, 0 rels) ([ecd3f9e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ecd3f9e6f6d16240ebfb843e2dc130536b21bd90)) by Michael Usachenko
* **deps:** update rust-analyzer crates to 0.0.329 ([16c0117](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/16c011768b9a99f19d991f3c69d426e101f2c3fc)) by Jean-Gabriel Doyon

## [0.33.2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.33.1...v0.33.2) (2026-04-26)

### Fixes

* **nats-client:** use create_or_update_key_value to migrate KV bucket config ([e2f389c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e2f389c0e982739a2507742fe04608949f664a75)) by Michael Angelo Rivera

## [0.33.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.33.0...v0.33.1) (2026-04-25)

### Fixes

* **ontology:** bound unbounded joins in Group and MergeRequestDiffFile ETL ([b25aa44](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b25aa44f52ac47191f33f788498cdc396f220a0c)) by Jean-Gabriel Doyon

## [0.33.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.32.0...v0.33.0) (2026-04-25)

### Features

* **observability:** jsonnet-based orbit dashboard generator ([baa9f52](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/baa9f52055a3199b985d29e05ac90390ea020023)) by Michael Angelo Rivera
* **ontology:** introduce admin-gated User columns ([800f307](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/800f3070b37731c2dab744d3a353eeeff8562924)) by Michael Angelo Rivera

### Fixes

* **indexer:** clamp out-of-range Date32 values to NULL in SDLC extract ([044e288](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/044e288e3a443dc3261df3f722fe326e2b38c614)) by Michael Angelo Rivera
* **indexer:** classify empty 200-OK archives as indexed-empty ([b64af3d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b64af3d129a65ae9005690619acc14209f1bf81f)) by Michael Angelo Rivera
* **indexer:** dlq subjects for wildcard deliveries ([10e52f4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/10e52f45d56929c42e0ccedde5ba14af8b48bdea)) by Michael Angelo Rivera

### Other

* **schema:** bump schema version to 8 ([a929503](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a92950374ddd212b6ea31657fe10c246710e9aee)) by Michael Angelo Rivera

## [0.32.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.31.1...v0.32.0) (2026-04-25)

### Features

* **code-graph:** initial C# resolution support with comprehensive test coverage ([b32cf72](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b32cf72b20789afc60f07e09368b9465b5918c59)) by Michael Usachenko

### Fixes

* **indexer:** adaptive halving on SDLC datalake retry ([1c88346](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1c8834608268a604c23eff818e996af2730d9404)) by Michael Angelo Rivera
* **indexer:** add per-pipeline batch_size_overrides to prevent Arrow 2 GiB cap ([85ff1df](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/85ff1dfca0ba723660a7e62a3ac33b1a33c39800)) by Jean-Gabriel Doyon
* **indexer:** drive code backfill from coverage, not migrating-version gate ([0d0a33c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0d0a33c9a7839bf7d164bf34a8d1c445b5d2c720)) by Michael Angelo Rivera

### Performance

* arrow IPC compression, dictionary encoding, edge sorting ([2d0f7a5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2d0f7a521fa24e8b0fc131e4e76046896c9594bd)) by Michael Usachenko
* **query:** replace argMax with LIMIT 1 BY for search dedup ([0dc6b41](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0dc6b411f4b718e8e433a33d9fb8c0b4566b78a9)) by Michael Usachenko
* **query:** replace argMax with LIMIT 1 BY in _nf_* CTEs ([97a5434](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/97a5434b16e4c5c9a81b82267c1acf8388984af9)) by Michael Usachenko

## [0.31.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.31.0...v0.31.1) (2026-04-24)

### Fixes

* **indexer:** avoid Arrow 2 GiB column overflow in SDLC transform ([e31758b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e31758b67dbe26b45a06600ae372c92f66b7b72a)) by Jean-Gabriel Doyon

## [0.31.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.30.0...v0.31.0) (2026-04-24)

### Features

* **billing:** emit Snowplow billing events on successful ExecuteQuery ([92d3371](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/92d3371a6e3193f9060a1127fb2b002766645db7)) by Sharmad Nachnolkar
* **code-graph:** streaming pipeline with per-language writer threads ([37b5cb8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/37b5cb83f8a51db9458f651dddc18b4f658d121b)) by Michael Usachenko
* **graph-status:** wire NATS KV indexing progress into GetGraphStatus response ([edfbc64](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/edfbc644927084f02f16e56f1481f1e27975bf38)) by Jean-Gabriel Doyon
* **indexer:** configure code indexing v2 pipeline ([ad32db3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ad32db3351edfca7dc74df6a92893b5c6b6fee25)) by Michael Angelo Rivera
* **indexer:** enable v2 code indexing pipeline in production ([ed64d2d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ed64d2db491b071e7731b51e688fc70b8770a55f)) by Michael Usachenko
* **indexer:** improve code indexing metrics ([2d561f3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2d561f3e0446f79a3f944247dad6f8a56d7feff3)) by michaelangeloio
* **indexing-status:** write per-run indexing progress to NATS KV ([a50bba4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a50bba4bdf45f65c3fccbb20f3a68fec5a145470)) by Jean-Gabriel Doyon
* **observability:** [secure] metrics catalog and orbit-dashboards library ([5ca8dfc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5ca8dfce1112154d80228550f00628e990e228b2)) by Michael Angelo Rivera
* **skills:** add orbit skill for Knowledge Graph queries via glab api ([9ae1052](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9ae1052086450770980bb32539d169c9624b0534)) by Dmitry Gruzd

### Fixes

* **code-graph:** harden custom v2 indexers ([e1d6f83](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e1d6f83305b942cc28911b522c3f7436aab0e94e)) by michaelangeloio
* **code-graph:** v2 pipeline hardening — error propagation, stack guards, tracing ([1ca434a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1ca434a894282b79f5baa4c630f5a4ac2a6e9bfb)) by Michael Usachenko
* **compiler:** prevent cascade InSubquery filters from being folded into aggregates ([560725d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/560725de14cb8bf428258569d315c7e424c6bead)) by Michael Usachenko
* **dev:** replace Python+PyYAML with yq in parse_gdk_value ([a867987](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a8679877f0aec12458bb28134b5309260e30e5a1)) by Dmitry Gruzd
* **grpc:** pair max_connection_age with grace to avoid tonic 0.14.5 panic ([c527af9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c527af965a4dd804e3f9fce6610016a3ed94d2c3)) by Michael Angelo Rivera
* **indexer:** fail code indexing when v2 writes fail ([9407db2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9407db281d66a1eac71da1646bdc3a1435f01272)) by michaelangeloio
* **indexer:** tolerate dangling symlinks in archive extraction ([ffb5d1d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ffb5d1dc633eea7ec774796f4f1be9fb18cce7dd)) by Jean-Gabriel Doyon

### Other

* add ai-review-bot CI component for automated MR reviews ([922dd77](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/922dd7726d3278f8380fdebbb584e6d87056efd1)) by Dmitry Gruzd
* **ai-review:** switch component to Opus 4.7 with xhigh variant ([bcc7e1e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bcc7e1ea9ac80b13e01b1ca360a1f774aa17cc68)) by Dmitry Gruzd
* **nats:** extract nats-client crate from indexer ([3e0d7f0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3e0d7f0d00732f7fad1ec4da36808f9ec7a080e7)) by Jean-Gabriel Doyon

## [0.30.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.29.1...v0.30.0) (2026-04-23)

### Features

* **graph-stats:** add source_type, project coverage and replace count() with uniq(id) for graph stats ([afc2885](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/afc2885169db68983c66b26eecf0b7036120a034)) by Jean-Gabriel Doyon
* **ontology:** activate gl_code_edge table for code-domain edges ([db8f638](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/db8f638a6275093445a4d64cdf6ad83e7eabdf18)) by Michael Usachenko
* **ontology:** add Deployment and Environment nodes ([6260ba1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6260ba133b2c46989dff6b6dee9c61b83382d1af)) by Jean-Gabriel Doyon
* **ontology:** add disabled diff and patch virtual fields for MR resolvers ([491eae8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/491eae80c4eeb30fee513dffd61222f3ca890160)) by Jean-Gabriel Doyon
* **ontology:** expand merge request entities coverage + note st_diff ([9262ccb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9262ccb8e9420daa5aa29e056f0d641069da68e4)) by Jean-Gabriel Doyon

### Fixes

* **ci:** stop triggering code-indexing benchmarks on ontology YAML changes ([13c8df0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/13c8df0c34fcae68c884f1b60d80c2f0b0508f47)) by Jean-Gabriel Doyon
* **compiler:** reject aggregation on globally-scoped entities ([13abdd2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/13abdd2d96ce8582cda2eac5cbec50a0b00bbaa2)) by Michael Angelo Rivera
* **ontology:** expose query dsl schema via cli for use by agents ([ea01604](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ea0160497876e022e38fb83281419db4826e4c5a)) by Michael Usachenko

### Other

* add ADR 009 for evolving GetGraphStats into GetGraphStatus ([b2c6fdb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b2c6fdb65cee3cc375fa45bc3e84d14ed8a33a60)) by Jean-Gabriel Doyon
* **graph-status:** rename GetGraphStats to GetGraphStatus ([345099b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/345099b74344a061cf8631dd421f738c4d114bda)) by Jean-Gabriel Doyon

## [0.29.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.29.0...v0.29.1) (2026-04-22)

### Fixes

* **compiler:** enforce per-entity role on aggregation target nodes ([4a5bd9d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4a5bd9d0df7321a923031f7bc70a65cab9a1f8d5)) by Michael Angelo Rivera
* **indexer:** count code-eligible namespaces in migration completion check ([7b8b28e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7b8b28e8add8ae7f768b8d17990bf0c634c31768)) by Michael Angelo Rivera

### Other

* **deps:** resolve new cargo-deny advisories on main ([cb2851e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cb2851eadbc16a8b17bf866e072c84e97d229424)) by Michael Angelo Rivera
* revert fix-347-aggregation-authz-per-entity-role' ([e3fd32b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e3fd32ba3d7e6540d28c4e6515f523bd59c0cfa2)) by Michael Angelo Rivera

## [0.29.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.28.0...v0.29.0) (2026-04-22)

### Features

* add CODEOWNERS for security and core files ([d3de60d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d3de60d6185f04bfea961e7e18de79d3a9a079fe)) by Michael Usachenko
* **cli:** add `orbit schema` introspection scoped to local DuckDB ([d6609a8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d6609a891fe2787c56b79d4de6c69c5624673e8c)) by Michael Angelo Rivera
* **code-graph:** add JavaScript and TypeScript v2 config ([6be5d60](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6be5d60e278c41d7bd1da4b12c2622cd3af230c8)) by Michael Angelo Rivera
* **code-graph:** add rust-analyzer-backed Rust v2 pipeline ([b24d74d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b24d74d9d7cbf237de815d422471594e4534b048)) by Michael Angelo Rivera
* **code-graph:** getting v2 code indexing ready for production ([3e641d2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3e641d2febbcab3d4415b82cc2e3ae7fb1cf4cca)) by Michael Usachenko
* **code-graph:** integrate js ecosystem indexing into v2 ([899a2d8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/899a2d83124274dbfc92661c341a9c975ce39062)) by Michael Angelo Rivera
* **code-graph:** re-add phi elimination + CLI thread propagation ([9f0743b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9f0743bdd81505c31265d3bcb4838c3e7de63d77)) by Michael Usachenko
* **code-graph:** significantly simplify reference resolution ([6f284db](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6f284db26baf34b5a24da97817f5948dd697c1a6)) by Michael Usachenko
* **code-graph:** ssa resolution improvements ([927e884](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/927e884f6d0d1d95594b8a44a4b433c46350a329)) by Michael Usachenko
* **code-graph:** structured dsl and resolver tracing and Java v1 parity fixes ([965667e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/965667e761a5dce51fd314ec156acdcebdc918de)) by Michael Usachenko
* **code-graph:** v1 coverage complete — Kotlin, Python, Ruby resolution ([28bf7cf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/28bf7cf32fc69121b497af3bb3274a51347be74e)) by Michael Usachenko
* **code-graph:** v1 parity — 62 tests unskipped, tracer cleanup ([de1adbe](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/de1adbe38807149f31197b43fa9b40d0fdef60f9)) by Michael Usachenko
* **code-graph:** v1 parity — Go coverage, deterministic indexes, dead code removal ([0c62809](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0c628099280d74a643518572ccdcc4ecd8ee2d86)) by Michael Usachenko
* **code-graph:** v2 resolution improvements with better fqn coverage ([96f2591](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/96f2591c07e353178ee4b28485950d1cad0e8578)) by Michael Usachenko
* **e2e:** generate siphon CDC config from SSOT ([9eb2c9b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9eb2c9b8b049179cc880c6d36f9b3952702068db)) by Bohdan Parkhomchuk
* **webserver:** readiness gate on schema version ([d0c96fe](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d0c96fe1646f9a8067a9bd90653e71f3f1fa26a2)) by Bohdan Parkhomchuk

### Fixes

* **ci:** enforce monotonic SCHEMA_VERSION increments ([34decce](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/34decce44f6c4601d04e40bcd03a54a541dd8531)) by Michael Usachenko
* **code-graph:** drop dead chain_mode from custom rules constructor ([d13b792](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d13b7927448b6370dab40d7c5445dd55c30ae53b)) by Michael Angelo Rivera
* **code-graph:** include byte range in v2 Definition/Import node IDs ([535b9d7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/535b9d71de53bba8612ec415f1e7267e75a05933)) by Michael Angelo Rivera
* **compiler:** aggregation pk in GROUP BY and DuckDB LIKE escape ([79eeb6d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/79eeb6d89f15defdeb550e1063ae218aa33e02c6)) by Michael Angelo Rivera
* **compiler:** aggregation with relationships emits valid SQL ([35f8fd4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/35f8fd43e1167c05683dbb73fc983d14b443e0e4)) by Michael Angelo Rivera
* **e2e:** pin gitlab devel and skip post-deploy migrations ([a3333be](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a3333be9cdadd2dd6f5bbae6a68bed681939c1cd)) by Bohdan Parkhomchuk
* **fs:** validate_symlinks deletes all bad symlinks, not just the first ([cfeb8be](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cfeb8be00d4eca3f578a33cb0438b81e8957d2be)) by Michael Usachenko
* **indexer:** ack code tasks when project_info 404s instead of nacking ([36af03c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/36af03cdbacb2606170879233e0e58c6383600ba)) by Michael Angelo Rivera
* **indexer:** clarify schema version bump policy for data-value changes ([94b71e4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/94b71e46f2d9114fcc50cb120167101e2b258090)) by Michael Usachenko
* **indexer:** harden archive extraction against symlink traversal attacks ([d4375cf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d4375cf1583c04648c1ee8ba51844a3e3dda96ed)) by Michael Usachenko
* **indexer:** map polymorphic noteable_type to WorkItem ([dc8d754](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dc8d7541dcd58e2344d440343b663ab314566f19)) by Bohdan Parkhomchuk
* **security:** restrict is_admin and is_auditor visibility to admins ([2d37f46](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2d37f46764b8fc67ebe4c4a348de0fed05aec89a)) by Michael Angelo Rivera

### Other

* bump rust to 1.95.0 ([30a9e49](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/30a9e49e14c0d1c99a3b1cdb54b669d06f05b4d0)) by Michael Angelo Rivera
* **code-graph:** collapse sub-crates into v2/legacy split ([4c7809a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4c7809ad6e50e98a6d729fc4d2f58461f6d6bc4f)) by Michael Angelo Rivera
* **code-graph:** harden integration test assertions ([d49662c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d49662c761c80a49ae2c02f076559560152501ca)) by Michael Usachenko
* **code-graph:** port v1 legacy resolution tests to v2 integration fixtures ([5eaf79a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5eaf79aee1990e433b906ee0a8ac32d70582eb00)) by Michael Usachenko
* **e2e:** activate license, cover sdlc edges ([0cbd08c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0cbd08c7f03cfe027518b9def1d84414c25a0cb0)) by Bohdan Parkhomchuk
* **e2e:** bump siphon to 0.0.64-beta with faster snapshot polls ([c8371fb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c8371fbe859622a7653b1232c7ef06c7deaaa7ae)) by Bohdan Parkhomchuk
* **e2e:** code backfill on namespace enablement ([4fd557a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4fd557a262c403142122b5d558555cc14365728e)) by Bohdan Parkhomchuk
* **e2e:** code indexing assertions via orbit api ([1ac9fc9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1ac9fc97574adecaa23d63ac0ec011630cc79d2e)) by Bohdan Parkhomchuk
* **e2e:** run on main and simplify test job ([363532e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/363532efbc31b0c84ec917b1fc51c70420f56cc3)) by Bohdan Parkhomchuk
* fail pipeline when benchmarks fail ([36587e6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/36587e6182d4a759b9093f48f66869c70339603d)) by Michael Angelo Rivera
* move e2e stage after build ([3a0ce49](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3a0ce49162b1553931d4f0fcf3c80b81632311a7)) by Bohdan Parkhomchuk
* revert CODEOWNERS file ([df901fd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/df901fda05864116c4c3577f8570f3328323af15)) by Michael Usachenko
* **security:** add aggregation SQL security assertions and multi-path aggregation tests ([2bbb54c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2bbb54c765443369d371c52290995f091bfd994c)) by Michael Usachenko
* **security:** add cross-org isolation tests and fix security docs ([5e59d1c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5e59d1c7b8efc7708d94090d0ab0f2b8252346a3)) by Michael Usachenko
* switch to [secure] rust build-images registry ([73cb4af](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/73cb4afed03ef5681cd6ace12ab8a8fa4ec2febc)) by Bohdan Parkhomchuk

## [0.28.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.27.0...v0.28.0) (2026-04-17)

### Features

* **code-graph:** custom pipeline support with PipelineOutput enum ([11de4ec](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/11de4ecd48e354715c195ce95dcd3073c90d7223)) by Michael Usachenko
* **code-graph:** go and ruby DSL language specs ([4a7f0cc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4a7f0cce9ec8abd7e0b70e2bd73fdb791e5cc0b5)) by Michael Usachenko
* **config:** add deployment environment configuration ([36b366a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/36b366a5d79b8da160cd535b50ea04433e5a4d45)) by Michael Angelo Rivera
* **formatters:** add semver-based output format versioning ([4ad78f9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4ad78f942991ed7be0ecea508a9ee2020df208ab)) by Michael Angelo Rivera
* **observability:** add content resolution metrics for Gitaly calls ([28e8e5d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/28e8e5da23fd3f55cc5f805117df2c0038956ed4)) by Michael Usachenko
* **server:** parse session_id from JWT and add to tracing spans ([be80251](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/be80251e4442cd5745f0067f269e9bc7790038cc)) by Ankit Panchal

### Fixes

* **indexer:** backfill code indexing during schema migration ([0970e23](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0970e23a304f201b25a5e2ec29eb30f5c3810d50)) by Bohdan Parkhomchuk
* **indexer:** checkpoint empty repositories as terminal ([55c949e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/55c949e44aa1b279ac82a95bb35bb02be51f6204)) by Michael Angelo Rivera
* **query-engine:** serialize graph IDs as strings ([5b6f389](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5b6f389636fc35189e434ae4a2f0932369516d64)) by Michael Angelo Rivera
* **server:** exit if no active schema version found ([61dbf48](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/61dbf4853ba149ff4053153f66e054b5440e384e)) by Bohdan Parkhomchuk

### Performance

* **code-graph:** centralized linker state, and DuckDB conversion fixes ([0ca3ff4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0ca3ff43c7bfb66de4cd07cb397d11ce7656ebe6)) by Michael Usachenko
* **code-graph:** complete ssa implementation with witness caching, SCC removal, copy propagation ([0d810b4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0d810b4ca59ae9c92bf245ced5555c6610463952)) by Michael Usachenko
* **code-graph:** fused pipeline, invariant-based skips, streaming reads ([a9dd528](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a9dd52830a93104d0362cf7ce035bbbeabf98f39)) by Michael Usachenko

### Other

* **benchmark:** skip benchmark jobs in forks ([05d5f9f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/05d5f9fcd879cba3786ad25faabd3f6409b8a2ec)) by Bohdan Parkhomchuk
* **e2e:** declarative test runner with live logs ([7f03636](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7f03636a343bb82e7536b559b497b33315876a74)) by Bohdan Parkhomchuk
* **e2e:** move kubectl resources to helm charts ([60f3648](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/60f36487645da17e7e2b81fef680c005240fdfaa)) by Bohdan Parkhomchuk
* **indexer:** remove code indexer disk cache ([a45ce75](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a45ce7540e254c8a04db1fb9f5c554de22780fbc)) by Michael Angelo Rivera
* **server:** builder pattern for GrpcServer, cache config, conditional NATS wiring ([546f979](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/546f9799e9441257657b271dba0e04755c3d9e80)) by Michael Usachenko

## [0.27.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.26.1...v0.27.0) (2026-04-16)

### Features

* **ci:** add v2 code-graph benchmarks and extract integration-tests-codegraph crate ([81527c7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/81527c75cf66d22c61fc404b1530e8610eb69b62)) by Michael Usachenko
* **code-graph:** code graph construction pipeline with SSA-based generic resolver ([04cc67e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/04cc67ee92a5f972e97f17ff12aa3d0102d89792)) by Michael Usachenko
* **code-graph:** graph-native operations, batched resolve, DSL ergonomics ([bd0f965](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bd0f965ed45a5aa3aee3762c5e19b7809c5aafa7)) by Michael Usachenko
* **code-graph:** type-flow resolution and ast-driven walking for ssa ([9954c9e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9954c9e942614ffaca5c0ce7c69da48d720298ce)) by Michael Usachenko
* **code-graph:** v2 pipeline performance + zero-fuzz resolution ([570e335](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/570e33548db8d9679f97a26762da4852a4f1024b)) by Michael Usachenko
* **config:** add migration-completion schedule task ([2a33dfa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2a33dfae82adfc87e43f4a620abecdd4b14a5e63)) by Bohdan Parkhomchuk
* **e2e:** add e2e test harness with Robot Framework ([9b7a102](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9b7a1026488b70cdf22ed267e000b610383ac4ed)) by Bohdan Parkhomchuk
* **ontology:** add tp_count projections and update node_edge_counts ([4f7ff16](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4f7ff162a8e0870cbe0408909e069fd3fbd16182)) by Michael Angelo Rivera
* **ontology:** generate local DuckDB DDL from ontology ([dd848f9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dd848f91ffd7e1e0629fb7dbd7f016646c8dae10)) by Michael Usachenko
* **ontology:** wire multi-edge-table routing through compiler and indexer ([bfb2765](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bfb2765c6143c96e6638b216e9cca61b4de68c5e)) by Michael Usachenko
* **perf:** enable mimalloc allocator for gkg-server and orbit CLI ([2960896](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/29608969d46718c81fabb8cee4a00794d60544da)) by Michael Angelo Rivera

### Fixes

* **dev:** support HTTPS and Unix socket GDK setups in native dev script ([e9730f5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e9730f5541a36cf2dc98f211c915c0ca7a267e10)) by Dmitry Gruzd
* **e2e:** simplify siphon setup and add smoke test ([20ca312](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/20ca31277885ce30ba4aab8454c6162ff05b3d93)) by Bohdan Parkhomchuk
* **neighbors:** center node properties not hydrated in neighbors query response ([edefe9f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/edefe9f19a973b9ca17bef1a4d501062c6ff3210)) by Michael Usachenko
* **query-engine:** harden GraphResponse serde and add cross-namespace neighbors test ([e40a810](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e40a8104e795db8826e5fdb11d30f66e038b9d5e)) by Michael Usachenko
* **server:** reject queries from users with no enabled namespaces ([cb7f4f2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cb7f4f2549d0b2d3814ce1a1ebf4bd0066ce8e27)) by Michael Angelo Rivera
* **testkit:** generate graph DDL with SCHEMA_VERSION prefix ([3e71ea2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3e71ea245dacbb99854328acb7e2e229758bab3b)) by Michael Angelo Rivera

### Other

* **config:** fix stale references and complete config documentation ([581d019](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/581d019bbc3b2dbf903c420260ae8368edca9cae)) by Michael Angelo Rivera
* **deps:** remove 21 unused dependencies ([56bbdf9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/56bbdf9567c8f36b6f6a5f12b87f2bd6e177364e)) by Michael Angelo Rivera
* **dev:** remove in-repo helm charts and e2e test harness ([2a7526e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2a7526eb95d5dd7f5515859e402c351196c35871)) by Michael Angelo Rivera
* **dev:** remove Tilt local development path ([8851f1c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8851f1c97bcfda6473817b027f5016ccd8ae3649)) by Michael Angelo Rivera
* establish fuzzing framework ([4253f48](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4253f485f45aab716c8c33b7f84513cb19742803)) by Gus Gray

## [0.26.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.26.0...v0.26.1) (2026-04-13)

### Fixes

* **server:** skip schema table creation in webserver mode ([f813ea1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f813ea18a51023e59ffb01e3075e7947d40487ca)) by Bohdan Parkhomchuk

## [0.26.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.25.0...v0.26.0) (2026-04-13)

### Features

* **benchmark:** add code indexing benchmark CI pipeline ([df0562c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/df0562c265554caa0af27290f229e67f63394f27)) by Michael Angelo Rivera
* **benchmark:** per-language scenarios with per-repo timing ([ef92ab4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ef92ab4e52ca4efda647b583ce461de1b3596270)) by Michael Angelo Rivera
* **ci:** add semver tagging for dev images ([5b2c103](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5b2c10333163ee208cd02d28db776677c5a2382b)) by Bohdan Parkhomchuk
* **compiler:** add DDL AST and ClickHouse DDL codegen ([272afec](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/272afecc1fa5592860552142bc4c71b71643494c)) by Michael Usachenko
* **compiler:** extend AST and codegen for schema version statements ([3211e61](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3211e6180342374ae3dcd3a80c80c489df810532)) by Michael Usachenko
* **health-check:** multi-namespace targets with StatefulSet support ([43eac29](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/43eac29a5cf0dd165f05ec4be3631f7fecc71cae)) by Bohdan Parkhomchuk
* **indexer:** add migration completion detection and table cleanup ([f77dee1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f77dee12a685295b0b82266a5b94b0ef88d932ac)) by Dmitry Gruzd
* **indexer:** add schema version tracking with table prefix support ([2285c82](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2285c8243687c3f4cc8b9b2be01fa8e5e5dd2701)) by Dmitry Gruzd
* **indexer:** add table-prefix-aware migration orchestrator ([5f576dc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5f576dcdcfa04cd2e095b3141053093957327b4c)) by Dmitry Gruzd
* **mcp:** add format argument to tool parameter schemas ([e838f4b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e838f4b47ad9e40e82846ab68b64a64a761d07a2)) by Michael Angelo Rivera
* **ontology:** inject schema version table prefix at load time ([8217061](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8217061a4f25d22d9510abd0f77788f23e7f4e78)) by Michael Usachenko
* **ontology:** ontology-driven DDL generation with 1:1 graph.sql match ([1b43a07](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1b43a07176145cd3398d1896600bb51cedcbcfb3)) by Michael Usachenko

### Fixes

* **ci:** fall back to direct registry pulls in security fork ([76427c7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/76427c7a42471dc57b7a3e425a1ac0aef33eea92)) by John Skarbek
* **code-graph:** add stacker guard to Java resolve_expression ([b2273b3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b2273b3893d92b92c94c0cdd5d582385d055dbaa)) by Michael Angelo Rivera
* **compiler:** use correct FINAL placement for ClickHouse 26.2 ([5464620](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/54646202941a23beea9901d1806f2524444eab2b)) by Michael Angelo Rivera
* **helm:** camelCase statefulSets in local values ([79f3f84](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/79f3f84c933e28e5e7c4e4eb95a9e3412d968200)) by Bohdan Parkhomchuk
* **ontology:** rename person-action edges to active-verb form ([83eb66c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/83eb66cdf9a5851a3605f46405dc3270fa3653d2)) by Lyle Kozloff
* **parser:** guard against tree-sitter-python infinite recursion on missing colon ([293b0d2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/293b0d20fd9abd7f7e164234c48190fa990e0712)) by Michael Angelo Rivera
* **parser:** harden Python and Ruby stack handling ([920bea3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/920bea3cbbae6b366a0a343a8547e28a8dee71ec)) by Michael Angelo Rivera

### Other

* add query Orbit docs ([f119bbf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f119bbfe16c9080f31519e2cf86bfc1d6c40a20c)) by Phillip Wells
* **deps:** update rust crate hmac to 0.13.0 ([a8ab7a4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a8ab7a486da32b5a0fe3936aab7699f3a6786eca)) by GitLab Renovate Bot
* **helm:** bump charts, remove dispatcher patch ([4a76cfe](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4a76cfe117c836158a31a95c08796999f9253ea9)) by Bohdan Parkhomchuk

## [0.25.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.24.0...v0.25.0) (2026-04-10)

### Features

* add mise dev task for GDK-connected local development ([44be42c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/44be42c108dc2557f94fa966be2e7f9dc9862076)) by Dmitry Gruzd
* **auth:** accept source_type JWT claim and trace it ([a533e0e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a533e0ee40e8de4e03941f5feb431907bebeaf84)) by Michael Angelo Rivera
* **indexer:** dispatcher health endpoints ([f3e92f9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f3e92f98e39a2c1e17afdb4ce914a2bb9cebea69)) by Bohdan Parkhomchuk
* **schema:** add node_edge_counts projection to gl_edge ([ade976c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ade976c860751ee6d2b5cf8192361eb9587ba64a)) by Michael Usachenko

### Other

* **deps:** update rust crate async-nats to 0.47.0 ([81f5b6e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/81f5b6ec0c078fe44c64d5b9f8df83486ab42a70)) by GitLab Renovate Bot
* **deps:** update rust crate indexmap to v2.13.1 ([74ff087](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/74ff08773fefc231bb6a399be95f94cf748e2a92)) by GitLab Renovate Bot
* **deps:** update rust crate uuid to v1.23.0 ([6fbd6b3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6fbd6b32ace69509f408d488bbeb1ad5903bd9e2)) by GitLab Renovate Bot

## [0.24.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.23.0...v0.24.0) (2026-04-10)

### Features

* **indexer:** loop-based dispatcher with cron scheduling ([4ce265f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4ce265fbd4a9185c7c020a9f395cde930da8630a)) by Bohdan Parkhomchuk
* **orbit-cli:** branch, commit SHA, and worktree tracking in local code indexer ([fa718d4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fa718d457d8edaee1419119890ff82636580e33e)) by Michael Usachenko

### Fixes

* make AsRecordBatch generic over context type ([58c4fe9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/58c4fe9eeb984b12289cf70bc3cb931bf0d4571c)) by Michael Usachenko
* **orbit-cli:** discover nested repos when workspace root is a git repo ([0cd62c2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0cd62c2a1016a2ebc14402748fe2e0d5d7ebfe2e)) by Michael Angelo Rivera

### Other

* bump rust to 1.94.0 ([f2c75a6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f2c75a63d1a47512ccb5cb6901ee02771c09daf4)) by michaelusa
* **cli:** code indexing cli integration tests ([692b83b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/692b83b39022d438b82dbf1ce79da4fcdaf9b1c4)) by Michael Usachenko

## [0.23.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.22.0...v0.23.0) (2026-04-09)

### Features

* add GitLab connectivity probe to webserver /ready endpoint ([322c34d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/322c34d3d92251ce78c7658ea1d748e84c6dcc4f)) by Michael Usachenko
* **cli:** local DuckDB query pipeline with proper stage architecture ([bfe7497](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bfe74970d5688570a056a4e8689aba86ffd86217)) by Michael Usachenko
* **cli:** local filesystem content resolver for virtual columns ([074a3db](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/074a3db351e422b790995f4ef531648a04cf2e6c)) by Michael Usachenko
* **cli:** local hydration with DuckDB execution ([7f2ba99](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7f2ba99fc3d2fbeee516a7a496870f4e55354e00)) by Michael Usachenko
* **cli:** persist graph index to DuckDB ([97b9212](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/97b9212798631433fc22af7e7fb1318dcc587638)) by Michael Angelo Rivera
* **code-graph:** add as-record-batch trait for code graph node types ([ede7fe2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ede7fe278306c73aa4a1ee35563091e1c762c890)) by Michael Usachenko
* **ontology:** add local_entities and local_exclude_properties settings ([dd18dae](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dd18daedf265cdc16dec0d719de7b76748e1bc27)) by Michael Usachenko
* **ontology:** add name field to local_db edge table config ([b544b52](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b544b52aa5bb3a00c35d04b4f0a6b5881097f939)) by Michael Usachenko
* **query-engine:** duckDB pipeline with enforce pass and PipelineOutput::from_batches ([d584979](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d584979c258c988cd4b1d2279242be2ad4775795)) by Michael Usachenko
* **server:** query stats from X-ClickHouse-Summary + query pipeline dashboard ([9408e27](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9408e273077b4d867caa5ef0185b9e8212ae641f)) by Michael Usachenko
* **utils:** generic NodeBatch builder for Arrow RecordBatch construction ([ff96956](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ff96956cb60cbe666c296f6792cbcf26f5e3d44e)) by Michael Usachenko

### Fixes

* **ci:** gate canonical-only jobs for security fork support ([7d6ce1b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7d6ce1b21e75b6cdcdaaa9a09d494b6811d39822)) by Michael Angelo Rivera
* **ci:** set git remote URL with Vault token ([7ab6bd4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7ab6bd4ad704f51af886fe5c92195cb2b40f68e1)) by Bohdan Parkhomchuk
* **compiler:** add path tie-breaker to path finding ORDER BY ([22179b0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/22179b064919faa28ee68606b549cf1301da2885)) by Michael Usachenko
* **compiler:** deterministic cursor ordering and path finding entity filter ([62a24a4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/62a24a48ab680281b390561a35dd265248961924)) by Michael Usachenko
* deterministic path finding cursor ordering leading to flaky tests ([6c16c45](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6c16c459bc4b1d18ded309fe65eb844fe54b860d)) by Michael Usachenko
* **indexer:** use batch() instead of fetch() for filtered consumers ([14a2810](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/14a2810a3c32e4ec41149f2ad1baa630975eb024)) by Bohdan Parkhomchuk
* **ontology:** standardize APPROVED_BY edge to User-is-source direction ([164ca52](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/164ca5290ea9aeb19089a87f8f06531d6bdad068)) by Lyle Kozloff
* require GitLab client config at server startup ([36390fa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/36390faf9181d8f57fb861ebf0275b5861dd8064)) by Michael Usachenko
* **server:** sanitize error messages and stop leaking compiled SQL ([ea35c44](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ea35c44d2970cc023d3ea9eeceb169f0de3d3e15)) by Michael Usachenko
* **tests:** run dedup tests in forked databases for isolation ([91c7925](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/91c79250e54ce59be844490c55fefe94b86769db)) by Michael Usachenko
* **test:** stabilize flaky cursor pagination determinism test ([0f0377d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0f0377df0c8ce297b7508ea246093a24c47870a8)) by Dmitry Gruzd
* virtual column resolution for all query types ([e4fa2e6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e4fa2e6121155d44b0948e7d0b7c8c41529fd5f7)) by Michael Usachenko

### Other

* **adr:** add workhorse query pattern (ADR 008) ([d2e77a0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d2e77a08c8e35ebf530a8577980320af57d7d2f1)) by Michael Angelo Rivera
* **cli:** write lock retry, read-only queries, manifest in DuckDB ([7fca313](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7fca313b592921d9b35e504a29fc76beaf038571)) by Michael Usachenko
* **compiler:** add query_cache_share_between_users setting ([a741cac](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a741cacece56f0a5aa65682e5cbd837885db7e9c)) by Michael Usachenko
* data sources documentation ([05d162c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/05d162c24c470a637ead40e5473e15f2cb51d257)) by Phillip Wells
* **deps:** bump clickhouse crate from 0.14 to 0.15 ([2a0beb4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2a0beb4113f3bb7fe7fba4a5464b6eaceece1450)) by Michael Usachenko
* fix minor typos in design docs ([10d67c0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/10d67c026acb0974920c113ed43b08908baf14cb)) by Bob Singh
* **mise:** add vendir and yq ([5936da8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5936da8323aaf6ac5dcccb1d58670678f72f3b29)) by Bohdan Parkhomchuk
* **testing:** integration tests for GitalyContentService::resolve_batch ([f0eec8d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f0eec8dd357b3e9f275f1ef1ea5f5b7318980266)) by Michael Usachenko

## [0.22.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.21.0...v0.22.0) (2026-04-07)

### Features

* **ontology:** support per-edge destination_table for multiple edge tables ([5638a41](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5638a41c77a3162f5be0ba2eaec36b739ccfffac)) by Michael Usachenko
* **testkit:** add assert_all_edge_types_covered for neighbors edge completeness ([beb423f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/beb423fa621472d7c6db48fd0759ce8e4df3fdcd)) by Andrew Dunn

### Fixes

* **ci:** use Vault for semantic-release auth ([d431f39](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d431f3921d30e94e70197313c083bb928e27547c)) by Bohdan Parkhomchuk
* **compiler:** add _deleted filter for edge table scans ([c094da8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c094da8ec465d231645425f2e72f58c971b07a62)) by Michael Usachenko
* **compiler:** apply argMax dedup to hydration queries ([b73fe58](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b73fe584e583523800658dbdd625631100f22dc3)) by Michael Usachenko
* **compiler:** only push sort-key filters inside LIMIT BY dedup subquery ([8f6cacb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8f6cacb8eca855bbed5261dbc29e2e3d3b7ca360)) by Michael Usachenko
* **docker:** exclude release-only files from build context ([e5ba8c0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e5ba8c0eef5a30f5673bf36c82f5ebb602942bcf)) by Bohdan Parkhomchuk
* **docker:** restore GKG_VERSION in runtime stage ([91fea2b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/91fea2b0e1146be4b005ac0d90cd856844c074dc)) by Bohdan Parkhomchuk
* **indexer:** make consume_pending fetch timeout configurable ([87bc6dd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/87bc6dd484e21b424352ac32dc40adfc31b0470a)) by Bohdan Parkhomchuk
* **indexer:** skip PAX header entries during tar archive extraction ([ce7f6a8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ce7f6a86c1c3148d6397cbd41c0dc1795e412d7f)) by Michael Usachenko
* **perf:** use argMax dedup for _nf_* CTEs instead of LIMIT BY ([7e0582f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7e0582f94e2d2768fcbeaba3df6dc1551a9e4552)) by Michael Usachenko
* **profiler:** query system tables via clusterAllReplicas ([bdb7477](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bdb74772413c7443430da410cd5e3888aac61f5e)) by Michael Usachenko
* **testkit:** fork copies seed data and run_subtests reports failures by name ([5ee4476](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5ee447668b4dc4c990f9e9db861a4ce5a493a513)) by Michael Usachenko

### Other

* add troubleshooting page ([215030f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/215030fb2636a5f378630254a89d65ff533dcf62)) by Phillip Wells
* **dedup:** additional correctness coverage for hydration, edges, and multi-version ([679c64d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/679c64dc433b030fe6cbc69c02c3f3fdffcbad94)) by Michael Usachenko

## [0.21.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.20.0...v0.21.0) (2026-04-03)

### Features

* **config:** generate JSON schema for server config ([24cda9e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/24cda9e91e3e9d8c984b7a2820319e636c6040fe)) by Bohdan Parkhomchuk
* **docker:** optimize build for better layer caching ([e19fc06](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e19fc065e741dc70bbdfeeb352e793221f0d8e0c)) by Bohdan Parkhomchuk
* **ontology:** add IN_PROJECT, CLOSED_BY, APPROVED_BY edges and fix REVIEWER source ([89d4eb1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/89d4eb18e34484fad90b422af7dc9825aec8efcf)) by Michael Angelo Rivera
* **server:** tune tonic gRPC HTTP/2 settings for production ([e30a8d0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e30a8d081998af252feb8afd489f9225be2ac56c)) by Michael Angelo Rivera
* **server:** type-safe ClickHouse settings and log_comment tracing ([0848f5b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0848f5b6d8d7d2b4877ea6c4534cd5ce24549da9)) by Michael Usachenko
* **server:** wire Gitaly content resolution end-to-end ([c08d0b9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c08d0b96654ecdfda701ad08701aa1b3017057cc)) by Michael Usachenko

### Fixes

* **config:** fix handler config deserialization and drop unused env var source ([7c8b6e9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7c8b6e906cf5bb32a5afee64d05602e3393e9459)) by Michael Usachenko
* **ontology:** compute full_path from routes table instead of slug ([2d784f8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2d784f8ede2da4a7a63c5559fa7e493d0dd18d36)) by Michael Angelo Rivera
* **ontology:** standardize person-action edges to person-is-source direction ([ad8cf90](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ad8cf900d51a44be90f1b9fd667ebe9851a07f4a)) by Michael Angelo Rivera
* **tests:** fix integration test failures from edge direction change and stale cache ([deb3bf0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/deb3bf0dad43867527730cd371b25c5b3af569b1)) by Michael Usachenko

### Other

* add MIT license and go.mod to gkgpb Go submodule ([e165a69](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e165a6955adf13266b1aad929e6851de7c5b93ca)) by Michael Angelo Rivera
* add MR issue-link guidance ([4202298](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/420229853a89ca16690646ddc80968ea52b35af6)) by Dmitry Gruzd
* **config:** load query settings from YAML via orbit-server-config crate ([e49e797](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e49e797aa090bb702fbc762426d32746cc3f8b8c)) by Michael Usachenko
* **config:** remove config re-export shims ([c6af4f0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c6af4f082e283cf45f0dd963fdcc396dcacca7b9)) by Michael Usachenko
* **config:** unify all config types in orbit-server-config crate ([5fedf4e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5fedf4ef9d233ba4d5bd11900570c481f5384368)) by Michael Usachenko
* **server:** rename config.rs to tls.rs ([f507fe5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f507fe5e42e4f29b32e0a9ad5185dab0dd6805a2)) by Michael Usachenko
* **server:** replace QueryProfiler with log_comment-based system table queries ([f5f52bf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f5f52bfd664dddf28baf027cc13bb3bd78a0202d)) by Michael Usachenko
* tag gkgpb Go submodule on release ([8758034](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/87580344056dad0153ebf9a33bba03f3bf357741)) by Michael Angelo Rivera
* update design document to reflect current codebase ([4251b16](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4251b1669214d863dc2a148b223b73d4049bd642)) by Dmitry Gruzd

## [0.20.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.19.0...v0.20.0) (2026-04-01)

### Features

* **indexer:** add mTLS support for NATS client ([fcca027](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fcca027c9ca69a5edd90f655ba06a013a0ff1015)) by Bohdan Parkhomchuk

## [0.19.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.18.0...v0.19.0) (2026-04-01)

### Features

* **proto:** publish Go protobuf stubs for workhorse integration ([b328e96](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b328e96b5e9b54fd3ccda4b2a700ffdd2f310173)) by Michael Angelo Rivera
* **utils:** add ColumnValue::coerce<T> for typed extraction ([2cfd81f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2cfd81f8b4b17eca954704bb5faf6b7862801e4d)) by Michael Usachenko

### Fixes

* **ontology:** use derived tables to prevent JOIN OOM in Group/Project ETL ([47af2ac](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/47af2acf51b2434ac8a31fe3e5bf0ec3ab4c6ecb)) by Michael Angelo Rivera
* **proto:** regenerate Go stubs from current proto ([277f095](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/277f09527a5fe73d21a565a9c347526ce45a18b8)) by Michael Angelo Rivera

### Other

* **code-graph:** reorganize into parent crate with sub-crates ([14a3a63](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/14a3a63ec7fa066d2cdea2199fc4b705e431cbf5)) by Michael Usachenko

## [0.18.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.17.0...v0.18.0) (2026-03-30)

### Features

* **ci:** enable secret detection scanning ([c915c9a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c915c9a6859cdee3331eeb07f864d9faa26209ff)) by Lyle Kozloff
* **compiler:** add params_in_order() for positional param binding ([75c3afa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/75c3afaaf541c2b8150e22e7c834ae8ac4f3ed66)) by Michael Angelo Rivera
* **compiler:** edge-only aggregation lowering and CTE dedup ([e8df6a1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e8df6a1b399a867e15dcf00954bc40a0dc5e794d)) by Michael Usachenko
* **compiler:** enable ClickHouse query cache for cursor pagination ([e0c3eab](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e0c3eab1596e150f0590cf1cd596c8e76d0f9b44)) by Michael Usachenko
* **compiler:** entity_kind filter injection and optimizer cleanup ([012c6dd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/012c6dd0e37485430addc14c3a975c9e42569ad8)) by Michael Usachenko
* **compiler:** rewrite neighbors to edge-only pattern ([9614686](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/961468639b862289f6914e40e41bb3cc82faebad)) by Michael Usachenko
* **compiler:** row deduplication for node tables using LIMIT BY + argMax ([7207828](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/720782868e65d6c65ae2be5b625af30358b5f8f5)) by Michael Usachenko
* **duckdb:** add duckdb-client crate with schema and Arrow inserts ([5b01b40](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5b01b40bb2742a9f7d5234655181c44efbb3f396)) by Michael Angelo Rivera
* **formatters:** add columns descriptor and fix ungrouped aggregation formatting ([f66bcd2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f66bcd296356b7e0014a9672cdefcac3724371ca)) by Michael Usachenko
* **indexer:** store commit_sha on code graph entities ([f22c270](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f22c270067ed420b5714cff7eccddd00a9bef174)) by Michael Usachenko
* **ontology:** add depends_on to virtual fields and enable content columns ([05837a7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/05837a7c49b76a094750943ca30ad83288c4285f)) by Michael Usachenko
* **profiler:** query diff tool, mkdir -p for output, skill docs ([83fbc1e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/83fbc1e62fe1abae13c980267df5fda86e52c652)) by Michael Usachenko
* **profiler:** support multi-query files with --filter ([aa4e6b0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/aa4e6b004da4b4201354685ecafd889c1d94c36a)) by Michael Usachenko
* **schema:** add by_id projections to all node tables and status/state projections ([3b9ad1c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3b9ad1caee4453e7d363c8321528cdebbe2d49a3)) by Michael Usachenko
* **server:** add VirtualService trait and wire virtual column resolution ([6aec06e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6aec06eabf5803a9c247544727c1300df2241188)) by Michael Usachenko

### Fixes

* **ci:** exclude duckdb-client from --all-features to avoid bundled C++ build ([4591ed5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4591ed57ba4d302f4aa912c08a05f87cb19c33bb)) by Michael Usachenko
* **ci:** switch duckdb from bundled C++ to prebuilt [secure] library ([e196d74](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e196d74c4e94165cfda3f6a1c877f3dd80099a3f)) by Michael Usachenko
* **compiler:** batch hardening fixes ([e75cf39](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e75cf3980f09fc2279866d8b53c1c81cde31d6c2)) by Michael Usachenko
* **compiler:** harden LIKE filter operators + filterable columns ([da114f7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/da114f7d1fdff0d1d56e2345f8c1057d745374a7)) by Michael Usachenko
* **docker:** build workspace with duckdb-client/bundled for forward compatibility ([93d23d6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/93d23d69a1900754a74e2c35c633e0a5ecaefa7b)) by Michael Usachenko
* **docker:** exclude test crates from workspace build ([85974e7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/85974e7b250b1d109e32ff7427a8609fe12018eb)) by Michael Usachenko
* **grpc:** propagate correlation ID into spawned execute_query task ([e19b18d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e19b18d2407890b905f46236327e576a7007136d)) by Michael Angelo Rivera
* **indexer:** strip Gitaly archive root during tar extraction ([e79a165](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e79a165f79d6122d381bb9d449dcf2301516b837)) by Michael Usachenko
* **indexer:** use datalake client for project traversal paths query ([828a560](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/828a56025d32249cb79499a7fb1902c12c6d7a9c)) by Bohdan Parkhomchuk
* **ontology:** add due_date and start_date to milestone default columns ([53196b8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/53196b822097b76cbf9ce13af9a8c8ff5e65f307)) by Michael Angelo Rivera
* **server:** use primary key column for static hydration + add regression tests ([06f3e3d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/06f3e3d72cb2dee810ef58001f9db3224fa98d35)) by Michael Usachenko

### Other

* add hugo build and review app jobs ([a51d2a1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a51d2a1227d17c5b084391294f0e69633f5bb002)) by Phillip Wells
* add lgtm-agent automated MR review component ([09a4f65](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/09a4f65b141b7d73638009401888cae14fca2168)) by Dmitry Gruzd
* **code-graph:** extract edge_kind and source_target_kinds methods ([7b3a506](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7b3a5063f76e4e43950dfdb1c1a9a046489f3344)) by Michael Angelo Rivera
* **compiler:** dead code removal and deduplication ([c7af276](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c7af27645fffcd64a09686d0b8422bd25e20d139)) by Michael Usachenko
* **compiler:** derive skip_security_filter_for_tables from ontology ([39ab045](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/39ab04538830def6766a5c4159ede4f1694d64b0)) by Michael Usachenko
* **compiler:** hydration plan cleanup and virtual property support ([2cc4f95](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2cc4f9586303be9093e5000f0cff5f1dbf53825e)) by Michael Usachenko
* **compiler:** remove traversal_path from edge SELECT expressions ([36bd4d2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/36bd4d2843389f39754d68708388217943d2e374)) by Michael Angelo Rivera
* **duo:** add Duo Agent Platform flow execution config ([7160803](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7160803661cbf72eb65b8fe50f3ea92c0f9ed282)) by Michael Angelo Rivera
* **ontology:** load internal_column_prefix from ontology YAML ([df945bb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/df945bb068698a66836b8d23d77a55c95edded3e)) by Michael Usachenko
* **proto:** remove unused PaginationInfo from QueryMetadata ([a378137](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a3781371939f37ee5223d4188882fb2ea44ba2ef)) by Michael Usachenko
* **test:** auto-discover non-Docker test targets ([6acd976](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6acd976599dc36675e3a1014ffff9da9545c5a34)) by Michael Usachenko

## [0.17.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.16.0...v0.17.0) (2026-03-26)

### Features

* **compiler:** add composable, type-safe compiler pipeline scaffolding ([0cce46d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0cce46d037039eadff445fb45b3a7e55d03368aa)) by Michael Usachenko
* **compiler:** add DuckDB codegen backend and local compilation pipeline ([e05f8f9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e05f8f913454471b0eb954b7c84eb7d99e9c9ffd)) by Michael Usachenko
* **compiler:** replace keyset cursor with agent-driven pagination ([091d761](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/091d7617d97879e9a0f224e186d42ef1f52d0215)) by Michael Usachenko
* **indexer:** leverage traversal_path projection in Group and Project ETL ([856e0d3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/856e0d310b1e2eacfd65d8f9a11f52cceb7c9e21)) by Jean-Gabriel Doyon
* migrate work items from hierarchy_work_items to work_items table ([0ca40dd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0ca40dd82b5e84ce5f79733ce31ab1d0c4b33c48)) by Jean-Gabriel Doyon PTO until 2024-04-17
* **pagination:** surface cursor data to proto, and raw + llm formatters ([274637f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/274637f5b79f1c1f6773b97138fdf4960a335f82)) by Michael Usachenko
* **query-engine:** wire pipeline presets into compile() and compile_input() ([21312c7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/21312c70388e9d8a9f4e528a63ced8bff7ea07d4)) by Michael Usachenko
* **schema:** add aggregation projection to gl_edge and by_id to gl_stage/gl_finding ([968d06b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/968d06b311594b77897d061e613dfa0a8bbe34e3)) by Michael Angelo Rivera
* **server:** add optional TLS for gRPC ([457a044](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/457a04467a3746f371c70cbd0bb866f05da323d9)) by Bohdan Parkhomchuk
* **testing:** sqlparser-based test assertions in compiler integration tests ([49e003d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/49e003d83501d7076e58f42a076b7a2c8395f8fd)) by Michael Usachenko

### Fixes

* **build:** unbreak CI docker build ([1433ba8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1433ba8064495ee04a373810394d2e607ec34292)) by Bohdan Parkhomchuk
* **compiler:** emit correct redaction columns for non-default id entities ([d62ac2b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d62ac2b12bc8d7744605340474f92d168883d4e9)) by Michael Angelo Rivera
* **compiler:** join node table when order_by references non-id property ([da4dd8d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/da4dd8df457dd299048ee2c76f53d4c830a1cbc6)) by Michael Angelo Rivera
* **ontology:** read traversal_path from file table in MergeRequestDiffFile ETL ([5b51617](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5b51617b5cbf2ba404e97ebb94e2f0812567957b)) by Jean-Gabriel Doyon PTO until 2024-04-17
* **tilt:** auto-sync vendored helm chart and bump fd limit ([6a90329](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6a90329854ebf1f17bc27f463346b477da02d000)) by Bohdan Parkhomchuk

### Other

* add indexing and configuration runbooks ([e23efee](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e23efee625700bb265bcef03a867a67b523e4103)) by Jean-Gabriel Doyon PTO until 2024-04-17
* add Orbit landing page ([55e7b1a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/55e7b1a777c227df90f00a570167f9080c58d0ea)) by Phillip Wells
* **build:** simplify build-dev.sh ([8970980](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/89709800d21f88cdd4f89b3323891e5a59d566c6)) by Bohdan Parkhomchuk
* **ci:** drop helm-lint and fix tag release jobs ([1f89d80](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1f89d806df0f475ac11415990e772abec9767215)) by Bohdan Parkhomchuk
* **compiler:** consolidate _gkg_* column emission in enforce pass ([7a416af](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7a416af8a7c390cacf278239632a937db4adff57)) by Michael Usachenko
* **compiler:** replace hardcoded strings with named constants ([6130bf9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6130bf999b15da70f7d39a731cf7662d411ba4db)) by Michael Usachenko
* **deps:** update rust crate arrow-ipc to v58.1.0 ([e8ecf38](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e8ecf3803b0c04dc9dbfc5808acd8634c4a1b897)) by GitLab Renovate Bot
* **deps:** update rust crate datafusion to v53 ([41a7e87](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/41a7e87f176c1c975504197915177bc581e33f02)) by GitLab Dependency Bot
* **deps:** update rust crate moka to v0.12.15 ([020deca](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/020deca8157e26fd328e9d1ddd0fada602ccf955)) by GitLab Renovate Bot
* **deps:** update rust crate toml to v1.1.0 ([6e93c25](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6e93c25a9bb57a44db42a394891fa4a32a626d00)) by GitLab Renovate Bot
* **helm:** replace helm-dev with vendored official charts ([aa9181a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/aa9181ac8c71feb2c7e21e5e37bf56e5ca4961a7)) by Bohdan Parkhomchuk
* **metrics:** standardize OTel metric names ([114425b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/114425be0262e9f070295bf17c2e9359718253ff)) by Bohdan Parkhomchuk
* remove datalake-generator crate ([d5f3fc3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d5f3fc33673c7fd45d58b140b7e909912d9b1c12)) by Jean-Gabriel Doyon
* **security:** traversal path scoping tests for search and path_finding ([8fe2c91](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8fe2c9169a69d9ae151caaf85e203e1222baa1f4)) by Michael Usachenko
* **tests:** extract compiler tests into standalone test files ([2981328](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/29813287d4262a15d26ca553d3badfda345909fb)) by Michael Usachenko
* **tests:** extract data correctness seeds to SQL file ([1a57768](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1a57768b49b4ccb3a4e98a5b5783bf9346cce582)) by Michael Usachenko

## [0.16.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.15.0...v0.16.0) (2026-03-23)

### Features

* **compiler:** unified edge-only traversal with multi-rel and multi-hop ([db49fae](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/db49faeb88298e020b336c50407649e69bc4d1da)) by Michael Usachenko
* **indexer:** add branch node to graph ([17caa8c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/17caa8c943e88f90a775f5a5481ef2818c8e6d94)) by Jean-Gabriel Doyon
* **indexer:** add incremental file fetching with rename detection ([0741ec9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0741ec9760db3563b8b8e89c1ec1aacb401211bf)) by Jean-Gabriel Doyon
* **indexer:** stream archive downloads to disk instead of buffering in memory ([d44af8b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d44af8bc5745bdc40c0a52d57b61ac10bff6be31)) by Jean-Gabriel Doyon
* **protos:** add gitaly-protos crate ([be4536f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/be4536fe3fd07deea6d19769cef3717c2e6eb70c)) by Jean-Gabriel Doyon
* **query:** add cascading SIP, neighbors UNION ALL, and path hop frontiers ([df7a970](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/df7a9702c09d3cd94c8323c7333fdf58945ecadd)) by Michael Usachenko
* **query:** add ClickHouse query profiling and instrumentation ([c92a3ea](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c92a3ea6a27be96bea41efdfa178f9d8167fe13c)) by Michael Angelo Rivera
* **query:** consolidate dynamic hydration into single UNION ALL query ([165ea18](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/165ea1802516c97e2580e7e6d5c4afbbde187f55)) by Michael Angelo Rivera
* **schema:** namespace-first edge PK for traversal_path pruning ([6637a5c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6637a5ca47f19271447d7b87e29d2098cc13140f)) by Michael Angelo Rivera
* **scripts:** add run-dispatcher.sh for local dispatch-indexing mode ([cb18e34](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cb18e341b3063607f3bc83d44a0cbac315c38000)) by Jean-Gabriel Doyon
* **synth:** add evaluation settings override and optimization benchmark queries ([5767a1c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5767a1cfef0f4bf115654cf7eb6ffb2dee0ed8ed)) by Michael Usachenko

### Fixes

* **deps:** upgrade rustls-webpki ([9e01b18](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9e01b18bc7136c4d11c83f531ab1a8b7b88e0d8c)) by Jean-Gabriel Doyon
* **profiler:** forward query settings to EXPLAIN queries ([5c3d53a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5c3d53a386b6fa1cd62396b14bc8f6b533efa7cf)) by Michael Usachenko
* **query:** extract keyset pagination so it applies to search queries ([9a4e154](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9a4e1543272f776bad9af4a9486e777ead92d20c)) by Michael Usachenko

### Performance

* **compiler:** skip node table join for edge-only count aggregations ([f2a65a5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f2a65a55ee37e03afb2d70ffab24fab653652bbd)) by Michael Usachenko
* **schema:** add by_rel projection to gl_edge ([58f0c7e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/58f0c7ee44632b44956c0f7bf2a2b04bd7f7e6c6)) by Michael Usachenko
* **schema:** add source_kind to by_rel projection ([c2892a7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c2892a7d5f11ba8a404282cf5c95c7f78b43d6d5)) by Michael Usachenko
* **schema:** rename by_rel to by_rel_source_kind and add by_rel_target_kind projection ([4c14281](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4c14281f0b40bd625b53c1f0817562d5f020ee9e)) by michaelusa

### Other

* **build:** add manual MR docker build job ([b385332](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b385332cb1f4b8fbe677ac39921ddd81f1bae647)) by Bohdan Parkhomchuk
* **ci:** remove docs linting from lefthook pre-commit ([e9f8d1b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e9f8d1b041c920aaf25ad792777e24b4b2beb5bb)) by michaelangeloio
* **compiler:** edge-centric traversal with cascading SIP ([713e5c6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/713e5c6bd205602b8e2b5a238115df03eb86fa3f)) by Michael Usachenko

## [0.15.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.14.0...v0.15.0) (2026-03-20)

### Features

* **metrics:** bump labkit-rs, add prometheus support ([4c2162c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4c2162c5358737b5c83b611a2a2f588263c83f7a)) by Bohdan Parkhomchuk

### Fixes

* **ci:** auto-retry release jobs on runner_system_failure ([fb82d3a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fb82d3aba7bc9d137a311fa07ab1927c2d6a5335)) by Bohdan Parkhomchuk
* **query:** add target-side SIP for aggregations ([45a0d51](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/45a0d515a2a662c6d63ba0fe70acb48fe8fde980)) by Michael Usachenko
* **xtask:** align simulator schema with graph.sql and fix association edge paths ([8bdcfd3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8bdcfd30697050862da548ca97769630b950b2d6)) by Michael Usachenko

### Performance

* **schema:** apply PK compression codecs and reduce index granularity ([07346cd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/07346cd3d5bc359b76d7dd0092c0b8d142b19059)) by Michael Usachenko

## [0.14.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.13.0...v0.14.0) (2026-03-20)

### Features

* **indexer:** add RepositoryCache and RepositoryResolver for full downloads ([5439def](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5439def89511ce31b676168c6f1c994e5b7b473e)) by Jean-Gabriel Doyon
* **query-engine:** add SIP pre-filtering and enable keyset pagination ([fee802b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fee802bdace7c84e95a778ff2453628c59d0a808)) by Michael Usachenko
* **schema:** add compression codecs to graph table columns ([854a94b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/854a94bbe537a22cebf38d8ae9192290e47b19fb)) by Jean-Gabriel Doyon
* **schema:** add skip indexes on frequently filtered columns and all booleans ([e8f3098](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e8f3098bdadf0a533e6761024e04d0e8fbc753c8)) by Michael Usachenko
* **schema:** apply LowCardinality to low-cardinality string columns ([4425f9f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4425f9f7214bf095142a113111976bb6c193c8fc)) by Michael Usachenko
* **schema:** reorder edge table PK and replace projections ([249c7b7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/249c7b7d484cd695c95317e62e885d39c3a07e5a)) by Michael Usachenko
* **schema:** replace id_lookup projections with bloom_filter skip indexes ([f268dc8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f268dc8b757ac9b571fcefdf2b65da6ebcff089f)) by Michael Usachenko

### Fixes

* **deps:** upgrade aws-lc-sys to 0.39.0 for RUSTSEC-2026-0044/0048 ([85122d0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/85122d0ca57f423ba44a96edd9e8b279cbcd2de6)) by Michael Usachenko
* **integration-testkit:** report failing subtest name on panic ([6c1ff32](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6c1ff324485dd38b3d7f579961e5bfbaf203ed3b)) by Michael Usachenko

## [0.13.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.12.0...v0.13.0) (2026-03-20)

### Features

* **config:** add configurable log level ([dc015f9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dc015f95c30a5d81452de90311c5a72a1bc6c74c)) by Bohdan Parkhomchuk
* **pipeline:** hoist up query pipeline as its own crate + decouple formatting ([7c8ee23](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7c8ee23a000fbeec3973b19ac20f55935b0c18d4)) by Michael Usachenko
* **query-engine:** add query observability, tune ch client settings ([95dbd84](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/95dbd8499cec55dcb8c84c218f5ccc14966b2750)) by Michael Usachenko
* **server:** add GetGraphStats gRPC endpoint ([693ae7a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/693ae7ad9582b142e55b0dc14e61ae829ddad5d2)) by Jean-Gabriel Doyon
* **tooling:** add ast-grep skill for structural code search and rewrite ([cd21bee](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cd21beedce7b44f5a953c7067c5163a30c7f1822)) by Michael Usachenko

### Fixes

* **indexer:** add `_deleted` column to code indexing Arrow batches ([edead02](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/edead02fe289ce7ff51adf5de79bc882b4060411)) by Jean-Gabriel Doyon
* **lint:** exclude .opencode, .sessions, and .dev folders from Vale scanning ([a13c70a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a13c70a6f1cfe007a50bc4f1cd3c985f35317fb8)) by Michael Usachenko
* **query-engine:** bound all unbounded query DSL fields ([2e8d00e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2e8d00e576f70dca33f6cca7c98caafc73495abd)) by Michael Usachenko
* **test:** update telemetry integration test for pipeline module rename ([d118aa3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d118aa331d6489e81b264dee96a467140f90d997)) by Jean-Gabriel Doyon

### Performance

* **schema:** use LowCardinality and set index on gl_edge ([4483068](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/448306818170c03689df1a4397e849de62968269)) by Michael Usachenko

### Other

* **deps:** update rust crate cliclack to 0.5.0 ([091de67](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/091de67dcad6362c4b7cc71616350902f1f7e77f)) by GitLab Renovate Bot
* **deps:** update rust crate tar to v0.4.45 ([5fb164d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5fb164d1554f8e47d08cdd8beed018ad8b79b4ad)) by GitLab Renovate Bot
* **observability:** migrate to official labkit-rs ([2c8e02b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2c8e02b12eb6e45a96ff2b26b88311956f2da41a)) by Bohdan Parkhomchuk
* **query-engine:** restructure into parent crate with subcrates ([dd7ad8a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dd7ad8afe17a7938fe9206b3dd74f76a08140480)) by Michael Usachenko

## [0.12.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.11.0...v0.12.0) (2026-03-18)

### Features

* **indexer:** add dead letter queue for exhausted retry messages ([bbc5aac](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bbc5aac2226c8a48ad81ae667bfebf6d2a22e656)) by Jean-Gabriel Doyon
* **indexer:** add NATS progress pings to code indexing pipeline ([fdf4c78](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fdf4c78cf8fed49006a6c84e924757181ff54ebf)) by Jean-Gabriel Doyon
* **indexer:** consume code indexing tasks instead of push events ([d33be50](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d33be509a562bb30974d9b96c4e2e4c012c12b24)) by Jean-Gabriel Doyon
* **indexer:** decouple code indexing dispatch from handler via NATS ([77586ca](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/77586ca8d696c3ab5b06b5ea774f07992607a8d8)) by Jean-Gabriel Doyon
* **indexer:** replace polling code reconciliation with event-driven backfill ([8575aa4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8575aa42f28cc4fca407f9cbc475602720ee478c)) by Jean-Gabriel Doyon
* **indexer:** send in-progress acks to prevent NATS message redelivery ([cd3da8d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cd3da8d3d046240daaa2ff0d21d7ac2be274742d)) by Jean-Gabriel Doyon
* **ontology:** edge schema from YAML not Rust ([fbe610b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fbe610b068b949f18256601d4874c46a852bebc4)) by Adam Mulvany
* **testing:** fix intermittent flakiness in concurrent integration tests ([41ab911](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/41ab91188dfb61e0d24850386ff58559c2250ce7)) by Michael Usachenko

### Fixes

* **ci:** route all Docker Hub images through GitLab dependency proxy ([6a56af2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6a56af2c2cdefc40b77a86eb5549e6259deb98ed)) by Michael Usachenko
* **data:** enforce assert_node_count on all search/traversal/neighbors tests ([3eac441](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3eac441db4bc08c266961454003fcb0ea4898063)) by Michael Usachenko
* **indexer:** term-ack dead messages to free WorkQueue subject slots ([cc6fb13](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cc6fb130dc6599d6f523039ff5fa84d66eaab059)) by Jean-Gabriel Doyon
* **indexer:** use create_or_update_stream to survive rolling updates ([a2f9f8b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a2f9f8b290c6b639b50d33891f9a373afe7906cd)) by Jean-Gabriel Doyon
* **query-engine:** type-check relationship filters against edge schema ([b5f9e48](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b5f9e487cc69b5aa25571f9e8860b0348cf46f3b)) by Adam Mulvany
* **server:** support wildcard expand in GetGraphSchema RPC ([9f7045e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9f7045e1e9f5c82e0b160123814a2c73e439ef9d)) by Michael Angelo Rivera
* **tests:** assert edge set instead of discarding in traversal_with_order_by + harden MustInspect ([589881e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/589881eeb522e2afed69e685fd33ebb9692bf3da)) by Michael Usachenko

### Performance

* **integration-testkit:** optimize test infrastructure performance ([c0144a7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c0144a76cf823e93c0bf9920c1bbe1fccc4a9dca)) by Michael Usachenko
* **query-engine:** fold WHERE filters into -If aggregate combinators ([ba31a0d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ba31a0d7be2c544d2bbadfa6d123386173dbc92d)) by Michael Usachenko
* **query-engine:** replace recursive CTE with bidirectional UNION ALL for path-finding ([c09ffba](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c09ffba96148d8d46bb811cd36dc3e69f5c949be)) by Michael Usachenko
* **schema:** add by_target projection and bloom filter index to gl_edge ([98624ce](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/98624ce850148fc7ec0de72de0b11ee599ace909)) by michaelusa

### Other

* add ADR 005 for code indexing task table ([b4798a6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b4798a6b9d36d2c9a6c4bfaf02a7029536dfa5ca)) by Jean-Gabriel Doyon
* **aggregation:** add traversal path authorization tests ([5258b7b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5258b7b22e1a14b3d0e51cea65245e82c665e2c5)) by Michael Usachenko
* **data-correctness:** add 19 missing integration tests ([99a7d4f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/99a7d4f4646fd77da95680e38d241c601d22acb8)) by Michael Usachenko
* **deps:** update rust crate bollard to v0.20.2 ([edd7ba4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/edd7ba4a3a251d750f646a8c4e382e9a971b1cac)) by GitLab Renovate Bot
* **deps:** update rust crate config to v0.15.22 ([51da395](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/51da395764390737b66f138adb8ee2f8eaeefdaa)) by GitLab Renovate Bot
* **deps:** update rust crate kube to v3.1.0 ([accf2da](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/accf2da53927c66582b0c190d71599b790e76e06)) by GitLab Renovate Bot
* **deps:** update rust crate toml to v1.0.7 ([83b64c5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/83b64c5e02502649c1dc7363cad4d219f0af6093)) by GitLab Renovate Bot
* **deps:** update rust crate tracing-subscriber to v0.3.23 ([3b40f90](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3b40f903536c7b630daf2cce9a1d89a8b5117734)) by GitLab Renovate Bot
* **indexer:** add NATS subject to message envelope ([e69d23c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e69d23c05f9dbc0d5a6f2c8f61d1169a2eaa43ab)) by Jean-Gabriel Doyon
* **indexer:** rename checkpoint fields and make commit_sha optional ([7e45821](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7e45821294e840dbab663695de06ba30ef2d52f5)) by Jean-Gabriel Doyon
* **indexer:** rename Topic to Subscription with explicit options ([0c60245](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0c602453b08323d1a5d260bfdc9dc3a9dd63fc23)) by Jean-Gabriel Doyon
* **readme:** add Mark Unthank as Product Designer ([02ec111](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/02ec111ea22d28dcd066ab560bfcc50ad4df54d4)) by Lyle Kozloff
* **readme:** update Design/UX related info ([f109c4e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f109c4ea0fd66ea73c2654eca135608cb110717e)) by Mark Unthank
* remove stale Gitaly references across documentation ([447579d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/447579d4e090c0107b769b24b50b0f62604c9292)) by Michael Angelo Rivera
* replace hardcoded relative paths with .cargo/config.toml env vars ([f702a07](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f702a0703aa4c098a5e64893d7ed70f2493fa2e7)) by Michael Usachenko
* **server:** remove gitaly-client crate ([c8b0e0e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c8b0e0ea06df44f41c0b6830dbb7bf67a70520b3)) by Michael Angelo Rivera
* **server:** replace ring with aws-lc-rs ([fe486f7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fe486f7475cc56b0d9729a8ab1eea3d6f23c0d81)) by Bohdan Parkhomchuk
* **testing:** add aggregation sort, sum, and redaction tests ([64296da](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/64296dafda74fec48479b4df42e63a8f984e7360)) by Michael Usachenko
* **testing:** add edge case tests for giant strings, sql injection, and empty results ([d9a189b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d9a189b012dda0a6ac3d6c16d06fa6c252402432)) by Michael Usachenko
* **testing:** add neighbors mixed entity types and redaction tests ([dfe2926](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dfe2926d4c27eeb16c5ac44a038f541bc2b64ff5)) by Michael Usachenko
* **testing:** add pagination, limit, empty result, and combined feature tests ([eb498af](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/eb498af6aedf2c00d1c7b1b474c4a02996764812)) by Michael Usachenko
* **testing:** add path finding max_depth and redaction tests ([7c8ff91](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7c8ff9157a216b80971960e2e49e79a1beeb1b9a)) by Michael Usachenko
* **testing:** add search tests for contains, is_null, ordering, redaction, and unicode ([0d7abf5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0d7abf5bb2dae0d7ec1d85b1d387684492358a82)) by Michael Usachenko
* **testing:** add traversal order_by, variable-length, incoming, and filter tests ([4a5bc04](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4a5bc04b634bb79067b9038b02b603989a762eca)) by Michael Usachenko
* **testing:** extend seed data with subgroups, notes, unicode user, and new edges ([742d275](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/742d2754c1a49a14442f71420cc47e473a5fdd41)) by Michael Usachenko
* **tests:** replace testkit extract helpers with ArrowUtils::get_column_by_name ([555eff3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/555eff386c4f5131a3c8ed9d982ef18ef0ca43f6)) by Michael Usachenko
* **tests:** split data_correctness.rs into modules by query type ([f49df90](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f49df902d76dfb935a9ffbb4a136ac0dd73af164)) by Michael Usachenko
* **utils:** consolidate arrow extraction helpers ([6a884dd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6a884dd59987338d76354824c152537f2a131fe4)) by Michael Usachenko

## [0.11.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.10.0...v0.11.0) (2026-03-13)

### Features

* **cli:** add workspace manager with index store and advisory locking ([523e5c4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/523e5c4bcbb6161cba6720ba1b7f2488e7e3ff7c)) by Michael Angelo Rivera
* **testing:** enforce assertion usage via query introspection in data correctness harness ([d2881ae](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d2881ae3d5b070b73e9aefb6172a3e9a71e5bc19)) by Michael Usachenko

### Fixes

* **clickhouse-client:** set Arrow string format options to match Cloud defaults ([f81b79d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f81b79d60ba11bc1b3ddd154c7fe28b60d2730ed)) by Jean-Gabriel Doyon

### Other

* **cleanup:** continue hardening data correctness harness + remove cruft ([fedad0b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fedad0b7386f0f4e59dd883d6f2ac4f5dab4ccf7)) by Michael Usachenko
* **ontology:** load embedded ontology once via [secure] Arc ([eb4485a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/eb4485a40cbbdad5201890a807d97dda9a9f8c19)) by Adam Mulvany
* **testing:** harden assertion enforcement ([698c80a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/698c80aef969bebe903d0f2875bc93ea7b4af72e)) by Michael Usachenko

## [0.10.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.9.0...v0.10.0) (2026-03-12)

### Features

* **ci:** skip tilt-ci if infra files or ci config didn't change ([6f1a352](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6f1a3520af51a6b504a3a0f9b3f3758a6b736b05)) by Michael Usachenko
* **cli:** rename gkg binary to orbit ([bb656e1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bb656e1c02ff55121720c3c014ff6fa0aebb216d)) by Michael Angelo Rivera
* **dev:** add gkg-dev.sh script to manage local dev environment ([a7feb60](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a7feb601e7b137079fe80a037db3bc96380dc1db)) by Adam Mulvany
* **dev:** add lefthook for pre-commit and pre-push hooks ([75f641a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/75f641ab8e4f94898d9819ccbe450a5837dc4f95)) by Michael Angelo Rivera
* **gkg-server:** add get_public_id and Float64 column value ([f57f902](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f57f902f276d61ced27c5cf0eef6eb2d1c411283)) by Michael Angelo Rivera
* **gkg-server:** add GraphFormatter with unified response schema ([3383510](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/33835107cd9be83c4f5ef564ad938cfd0d43b3b1)) by Michael Angelo Rivera
* **gkg-server:** wire GraphFormatter and GoonFormatter into pipeline ([2bae6e2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2bae6e28c74d1bd8ae91dee725a9fe2c1abede8a)) by Michael Angelo Rivera
* **indexer:** add gitlab auth check to readiness probe ([9b4eb60](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9b4eb607be4a15c3aef5114a44b51b60f608120d)) by Bohdan Parkhomchuk
* **indexer:** add namespace deletion handler and scheduler ([517cd8f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/517cd8f3c7e3b21ed397ad0911e03412d5a9dacb)) by Jean-Gabriel Doyon
* **indexer:** clean-up node tables with deleted entries ([09d3365](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/09d336518d9ea28e0833dfb5825b372edb385c61)) by Jean-Gabriel Doyon
* **indexer:** migrate merge_requests from hierarchy view ([a509764](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a5097647199648e68d995a20937e8a1a369c8314)) by Jean-Gabriel Doyon
* **indexer:** replace direct Gitaly access with Rails internal API ([2de7063](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2de70638df08412ac2bafb962e93222de4ec341a)) by Jean-Gabriel Doyon
* **query-engine:** add EdgeMeta to ResultContext ([a977c27](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a977c27bfedb654d6ca621a38225ca41be7145f4)) by Michael Angelo Rivera
* **simulator:** enable concurrent benchmarking ([cc75829](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cc758297e94444ef01a8fbd74c6551ac94048b3a)) by Michael Usachenko
* **simulator:** granular control over fake data distribution ([2520630](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2520630452574869f1e913024a1fb593fe19c354)) by Michael Usachenko
* **testing:** add data correctness harness + data integration tests ([a829d9d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a829d9d42ce3c6220f928de5bc3fe35089d5b6cf)) by Michael Usachenko
* **testing:** introduce integration-tests crate ([54a51b8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/54a51b821af95ad1b588a8fa28a70380f202f87f)) by Michael Usachenko

### Fixes

* **ci:** skip lefthook install in CI pipelines ([4eff22c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4eff22c3930dbf4a1ec40735e12c1f77a54e54b9)) by Michael Angelo Rivera
* **ci:** strip draft prefix before validating MR title ([4326cf0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4326cf05755389487cb995b0caf1dfe87ad1f799)) by Adam Mulvany
* **ci:** switch small runners to medium runners ([470860b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/470860b47123c3e12803baafee451cb94f5c3546)) by Michael Angelo Rivera
* **clickhouse:** restore TLS features removed by Renovate ([4879a5a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4879a5ac12a3c4f6e067b907a8104b90293ffce4)) by Bohdan Parkhomchuk
* **code-graph:** assign node ids during indexing ([95515fe](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/95515fe4b0b5772c05b5f3ae5b72a21359342142)) by michaelangeloio
* **hooks:** add post-checkout hook for worktree lefthook support ([1cfab33](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1cfab33a9140e93c4eabf1e873399710e534647e)) by Michael Angelo Rivera
* **query-engine:** project all columns in multi-hop union arms ([0acf84c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0acf84c3cad21c3920f4269ba58994c131232320)) by Michael Angelo Rivera
* **query-engine:** reject unsupported aggregation functions and validate numeric types ([359c3b9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/359c3b94b9395964bbbc3403ce6eca09896219f7)) by Michael Angelo Rivera
* **query-engine:** remove traversal path prefix from join conditions ([8dbf576](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8dbf5767e5f074c2dd48ffe98dfb2ef48d4be0cf)) by Michael Angelo Rivera
* **query-engine:** resolve duplicate table aliases in fan-in joins ([ad08cec](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ad08cec60f9891c799a14dbae697017bc886bf2c)) by Michael Angelo Rivera
* **query-engine:** track edge direction in bidirectional neighbor queries ([1ceba83](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1ceba83174709ebdbf26ba8ccbaef88c6cb0b19d)) by Michael Angelo Rivera
* **querying:** graph formatter removes node sort order with hashmap - use indexmap instead ([f79f0a6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f79f0a650aa0cdcf654b7645716e5ec0e5699f77)) by Michael Usachenko
* **simulator:** parameter interpolation broken for IN queries ([6f2653c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6f2653cfd7cdaa895cd1f1c062ef267d43b37c9f)) by Michael Usachenko
* update siphon proto filename and exclude output/ from lychee ([fa91fc9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fa91fc914144d006058e62e6babc590b9853b54e)) by Michael Angelo Rivera

### Other

* add unified query response schema ADR ([0e5a522](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0e5a522020400b5bc970a37c96a7f00e4b3e4ad7)) by Michael Angelo Rivera
* **ci:** cap ontology schema at 32 KB ([bb25136](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bb251362e65a2da542c376f10778823558858c1b)) by michaelangeloio
* consolidate JSON schemas into config/schemas ([7b927f2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7b927f20a52a7c9b82bddee5b1423d6c26f5bc8d)) by Michael Angelo Rivera
* **deps:** update rust crate cliclack to v0.4.1 ([89d1024](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/89d10240d311bd6155add5afb9416690c534a452)) by GitLab Renovate Bot
* **deps:** update rust crate config to v0.15.21 ([ce39c96](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ce39c96b641acfd2e5ccc52f90de809994fc2767)) by GitLab Renovate Bot
* **deps:** update rust crate datafusion to v52.3.0 ([9ae6bcb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9ae6bcb2031ac9041324ce4cb21f6af140730301)) by GitLab Renovate Bot
* **deps:** update rust crate once_cell to v1.21.4 ([926546c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/926546cb7a62293f87bdb2b3a275d738b6b15a27)) by GitLab Renovate Bot
* **deps:** update rust crate tempfile to v3.27.0 ([78f75b7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/78f75b7d6671fb6b8a5817dd69b955dcc16f405f)) by GitLab Renovate Bot
* **dev:** make GDK_ROOT configurable in mise.toml ([b254091](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b254091d8db21c73024fb27ae771446b41948d08)) by Lyle Kozloff
* discover cleanup tables dynamically from ClickHouse ([9cb840b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9cb840b926a053de9d8dc0bef32c880815dc2f23)) by Jean-Gabriel Doyon
* **gkg-server:** add integration test harness for GraphFormatter ([50fede6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/50fede6e0f649302dc3fdd92d6a4dfb62c5ebd62)) by Michael Angelo Rivera
* **gkg-server:** restructure formatter into module directory ([b96ac7b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b96ac7ba746a8c0995ef73b389189f2c8c65d8a2)) by Michael Angelo Rivera
* **indexer:** extract llqm_v1 module from sdlc plan ([ec3227b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ec3227b8703fbfab92e3c19a068812019944c8c4)) by Jean-Gabriel Doyon
* **indexer:** rename code watermark to checkpoint, add traversal_path ([a862469](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a86246937a1ff52de15d30b017e4e9770f0ba74e)) by Jean-Gabriel Doyon
* **indexer:** schema changes for namespace deletion and make checkpoint re-usable ([f85cd83](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f85cd83955367f5fffefcfb509a63934e9a22b6c)) by Jean-Gabriel Doyon
* **indexing:** update code indexing design document with as-built architecture ([78aa469](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/78aa46912e1766448e11490b6be61a77c11da5d0)) by Adam Mulvany
* move ontology data into crate, graph.sql into config ([a26ec44](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a26ec44a86a0a5a5efa6d7391778b37609b1d8af)) by Michael Angelo Rivera
* **simulator:** bump rand crate manually due to breaking changes ([245dcaf](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/245dcaf5bb5f8bb822b3be5b043eba70958c631a)) by Michael Usachenko
* **tests:** move health tests to integration-tests, extract MockRedactionService ([da75c89](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/da75c895f0971c446cc0ee9012fcb4e82f889ffc)) by Michael Usachenko
* **tests:** move indexer integration tests to integration-tests crate ([bcbcea3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bcbcea34d144d713c34e6fdd8ddb037db3cf6907)) by Jean-Gabriel Doyon
* **tests:** replace IndexerTestExt god trait with composable free functions ([da7c35e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/da7c35e69ee8ba6da5be3c9f1c33747dbaca217e)) by Jean-Gabriel Doyon
* **tools:** wrap TOON schema in XML tags instead of labeling format ([55e180d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/55e180de069ea8715529ee2285ca5b0ba11688b8)) by Jean-Gabriel Doyon
* unify siphon.sql into fixture/ and improve array_field schema docs ([47052b0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/47052b04ac0805082e238662cab1345537e5777a)) by Jean-Gabriel Doyon
* **webserver:** replace health probes with /live and /ready ([a348b80](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a348b80006486568a2317c32a2a3ea7c2dbe8bcc)) by Bohdan Parkhomchuk
* **xtask:** move simulation harness to xtask ([b19c097](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b19c097710d320f41a72becac9c63b4d3b41b1e5)) by Michael Usachenko

## [0.9.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.8.0...v0.9.0) (2026-03-10)

### Features

* **gitlab-client:** add resolve_host for PSC DNS override ([936eaa6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/936eaa6511421c54e5ef79ee142196d5676e02ae)) by Bohdan Parkhomchuk
* **indexer:** metrics cleanup in dispatcher, sdlc and code indexing ([f35126f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f35126fe6c9fdc958201e5a5a542dcee19cab726)) by Jean-Gabriel Doyon
* **indexer:** rewire SDLC handlers to use cursor-based keyset pagination ([586855f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/586855f37a2527ad206f5e9e1b541b120c52718b)) by Jean-Gabriel Doyon
* **querying:** validate values used in IN operator match column type ([8f77cca](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8f77cca95ce743a934b802970177390741900043)) by Michael Usachenko
* **skill:** introduce code-history skill ([f456da6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f456da6adb696f61adf1488bb8a1cbfe75df6e07)) by Michael Usachenko

### Other

* **deps:** update rust crate k8s-openapi to v0.27.1 ([74df1e6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/74df1e6630eaf072d038d0d49f92ad2567bfb572)) by GitLab Renovate Bot
* **deps:** update rust crate toml to v1.0.4 ([801bc2c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/801bc2caa1296ebbb1df5e00a11f09760fd39849)) by GitLab Renovate Bot
* **deps:** update rust crate toml to v1.0.6 ([123c071](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/123c0713a8a4fb416b92b97aebed8f2fc6c148de)) by GitLab Renovate Bot
* **deps:** update rust crate uuid to v1.22.0 ([f39a26a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f39a26ab6b29240e617d4fc260f5259378592f68)) by GitLab Renovate Bot
* **indexer:** extract ScheduledTask abstraction from Dispatcher ([f734de9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f734de92463aaa0accdbbee575581cd54fe35304)) by Jean-Gabriel Doyon
* **querying:** clean up hydration stage cruft + arrow code duplication ([504f3ca](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/504f3ca0a4d38726c49463a13d64ecd5f7b1f3df)) by Michael Usachenko
* **querying:** streamline & harden parameterization codepaths in graph engine ([48ff654](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/48ff65409adb7871e8767bc0374bcad862a1bfc6)) by Michael Usachenko
* remove unsued clickhouse-client and indexer code ([5cb0d6f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5cb0d6f6e390bf5893bd0b4bbe8c35af1b4be322)) by Jean-Gabriel Doyon
* **simulator:** fully derive simulator config from ontology & yaml specs ([e3ffa15](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e3ffa154195d175f0f5e04c8ff91da956c179b07)) by Michael Usachenko
* **simulator:** unify graph generation with epsilon node expansion ([06c129d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/06c129d6e3fc6b51dbe7aa66286606bea8404201)) by Michael Usachenko

## [0.8.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.7.0...v0.8.0) (2026-03-06)

### Features

* **indexer:** add plan module with AST, codegen, and ontology-driven pipeline plans ([4fb995d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4fb995d4e1cac16e02691a587dc3b2505320619d)) by Jean-Gabriel Doyon
* **ontology:** structured ETL fields and order_by support ([6c86fd3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6c86fd3348a701dce2552c6aea91f1e98753e242)) by Jean-Gabriel Doyon
* **querying:** add options field to json queries, apply it to dynamic hydration ([5660a25](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5660a250a02cc408e92aa928fb5ff44fc0dafec2)) by Michael Usachenko

### Fixes

* **clickhouse:** enable TLS for HTTPS connections ([ae073a5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ae073a5181cd4eb9be86b406c1678d153d850b02)) by Bohdan Parkhomchuk

### Other

* **indexer:** replace dispatcher KV locks with NATS per-subject dedup ([2fd1f66](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2fd1f6645c42bdd990c2a12d6af5accbdb108a08)) by Jean-Gabriel Doyon
* **ontology:** break up ontology crate ([89770c3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/89770c38b1917cc95ea83f28857a3b31b29553d5)) by Michael Usachenko
* **querying:** query pipeline state and execution flow cleanup ([1b2dd16](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1b2dd1610f65db95a3a3aecfcc432c01d937bde7)) by Michael Usachenko
* share ClusterHealthChecker, add health check docs ([49b833c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/49b833c553132a1e91b61807ff27a245dd09292e)) by Michael Angelo Rivera

## [0.7.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.6.0...v0.7.0) (2026-03-05)

### Features

* align gkg.proto for API design ([1c70ffa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1c70ffa1d92b8d6884f9f711cdc2607db68f1360)) by Michael Angelo Rivera
* **graph:** add traversal_path join filtering for some edge lookups ([d772683](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d7726834b9713d919ce3c2f5d8bd86d2077c048a)) by Michael Usachenko

### Fixes

* **release:** disable semantic-release MR commenting ([74232ab](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/74232ab950f5fff407ff234024ad822cfe96bc03)) by Bohdan Parkhomchuk

### Other

* **adr:** add ADR 003 for Orbit API design ([a7eaae5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a7eaae5c99205be8c61f1539441cb0fbc0eb0795)) by Michael Angelo Rivera
* **deps:** update rust crate cliclack to 0.4.0 ([9118e4a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9118e4aebc869fac550f7fe33051a9126f25e0e5)) by GitLab Renovate Bot
* **graphsec:** harden engine + query pipeline w/ more gating and test coverage ([0ab725d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0ab725d4f623544adbff56986f98339544b17673)) by Michael Usachenko

## [0.6.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.5.0...v0.6.0) (2026-03-03)

### Features

* add Pajamas design system skill ([df2b439](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/df2b439e0e02cec77152833721d50c7d7f422887)) by Mark Unthank
* **ci:** add docs review bot ([68c486e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/68c486e9cc1df3f6324e4caa71903cefa26fb3e2)) by Michael Angelo Rivera
* **ci:** add gkg bot ([91833c6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/91833c6b169f6458357dce3cd9530bb73db6bc35)) by Michael Angelo Rivera
* **config:** add secret file source for K8s mounted secrets ([488609d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/488609d3b4b62056009b04ef7b7333fc7289d5c6)) by Bohdan Parkhomchuk
* **e2e:** expose ui from e2e harness via serve xtask ([8129df8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8129df89c82c12fbc0598cebb5e6c83854ffa236)) by Michael Usachenko
* **engine:** add instrumentation for query pipeline errors ([0aac642](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0aac642e2a7551cdefaffd20f6a28bd4cb7e71a8)) by Michael Usachenko
* **engine:** add pagination support for querying ([e9f6c51](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e9f6c51b58f4771ca9b02336efff9ad9a56b2ff1)) by Michael Usachenko
* **engine:** add post-validation phase before codegen ([f0de45d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f0de45dea750f823fcc2de27fbe3d76d3331d2ea)) by Michael Usachenko
* **engine:** introduce hydration scaffolding into graph engine ([3b97015](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3b9701583c4cb19204daddb346a6de5513928621)) by Michael Usachenko
* **engine:** wire up new hydration codepaths for dynamic queries ([3944153](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/394415339d05defbf09154c2c89c4036c0db1d4c)) by Michael Usachenko
* **helm:** wire engine retry config into indexer configmap ([3ae67bd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3ae67bde41165f8c143eef9c9e3a12321b717b79)) by Jean-Gabriel Doyon
* **indexer:** add and use GitLab client for repository info ([3e4a4ad](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3e4a4adc13c00c506b8302dd3ed76ed356f92d89)) by Jean-Gabriel Doyon
* **indexer:** add graph database write metrics ([abd1ddb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/abd1ddb723694cd7540d88ed9c95a155a05bed33)) by Jean-Gabriel Doyon
* **indexer:** add health endpoint for Kubernetes probes ([96f8630](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/96f86301c04013fd99fc5e56bc8f101ad3060b76)) by Jean-Gabriel Doyon
* **indexer:** add interval support to the Dispatcher trait ([984e3b1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/984e3b1041e7b6e92367e585a5cccb27a08b1bb7)) by Jean-Gabriel Doyon
* **indexer:** add metrics and improve logging for code indexing handler ([d72d3e2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d72d3e23aca5301cf2bd6e29489fc41f32c52d3d)) by Jean-Gabriel Doyon
* **indexer:** add metrics for dispatch indexing mode ([730a63a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/730a63a43ca212757bbb04ba1ec3b7afedf42f3d)) by Jean-Gabriel Doyon
* **indexer:** add ProjectCodeDispatcher for code indexing reconciliation ([bbe8983](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bbe8983de05cf5e4c7375b5b5748021e785b024e)) by Jean-Gabriel Doyon
* **indexer:** add ProjectCodeIndexingHandler for code reconciliation ([8161935](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/81619350df0c1d90aeaf07c7f252a51401889352)) by Jean-Gabriel Doyon
* **indexer:** add write error and handler error metrics, clean up labels + add metrics in observability docs ([37f7d9c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/37f7d9c9e2652e99ad342aacd7e36b92602ec231)) by Jean-Gabriel Doyon
* **indexer:** delete nodes and edges from previous index ([0825cd0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0825cd09d9979511c6f5547d3f09a9e97e51b123)) by Jean-Gabriel Doyon
* **indexer:** skip initial snapshot events in push event handler ([d838942](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d8389428be4f3dd21f475437118e5a59cdaeb01c)) by Jean-Gabriel Doyon
* **indexer:** support batch processing SDLC queries ([599c41b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/599c41b9b332529fbafd413e072bb01577c31451)) by Jean-Gabriel Doyon
* **ontology:** add default columns field to entities ([44ae354](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/44ae354de06ec420d9cafb5a054de46caf538e9a)) by Michael Usachenko
* **ontology:** add sort keys to ontology config for downstream use by query engine ([6b2d0df](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6b2d0df204851889b1b6c8ad74cfc61e16326352)) by Michael Usachenko
* **ontology:** global config for ontology values ([df43245](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/df432457347bdb456ca4dab54044593ae6d203da)) by Michael Usachenko
* **querying:** add having clause and subquery support to graph engine ([b54d169](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b54d16998d07321e5cbb7dda8fb34d1d2b4b7895)) by Michael Usachenko
* **querying:** wire up prometheus alerts for graph engine + querying pipeline ([74d97b0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/74d97b098de111256a90c12eeb52aa410b8b7afb)) by Michael Usachenko
* **server:** performance and error instrumentation for querying pipeline ([cfcbfc3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/cfcbfc397142c128da4bd8e973031593bb6859c6)) by Michael Usachenko
* **skill:** add drift repair skill for e2e harness ([6c42047](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6c42047939543b5c8ed61a1b63386641a339c339)) by Michael Usachenko

### Fixes

* **ci:** add build-proto-gem dependency to semantic-release ([f446d56](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f446d56368efd4e3e2cdbbb08af18f099523fffd)) by Michael Angelo Rivera
* decode base64 JWT secret to match Rails signing ([61b75a2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/61b75a2a3cd412cbc16be6fc562b2a686c0f6866)) by Michael Angelo Rivera
* **e2e:** skip dropping active replication slot on re-run + env credentials fix ([5c0024f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5c0024fc5df9ac14c10b85111f77e764ff967d1a)) by Michael Usachenko
* **indexer:** replace panic with graceful failure on closed worker pool semaphore ([6e110c4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6e110c45648c6e591f52046cb9ef9162317d5ec2)) by Jean-Gabriel Doyon
* **indexer:** skip watermark update when no rows are indexed ([d8b5564](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d8b5564da3e6d70cb79000eecafeeb0f0cdaca0a)) by Jean-Gabriel Doyon
* **ontology:** correct redaction abilities for stage, work_item, scanner, and security_scan ([064acff](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/064acff3ceba739fc3d651649eea382e20f8d390)) by Michael Angelo Rivera
* redaction resource_type to singular, matching Rails ([1351383](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1351383403582316bacaa7172e3ba6cce444ebff)) by Michael Angelo Rivera
* **simulator:** better fake uuid + hash values in simulator ([b78286a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b78286a1fbdb011bfe1a8b2eb7cfdfa4d0b4e6ee)) by Michael Usachenko

### Other

* add ADR 002 for Rust as core runtime language ([99806da](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/99806da2d4567f022d32bbf8c23586cf08bcb45f)) by Michael Angelo Rivera
* **ci:** download clickhouse and nats before running integration tests ([bbecfba](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bbecfbac6a95a8826abbb874bb766727afdca8f8)) by Michael Usachenko
* **ci:** increase gkg bot timeout ([1bca9a6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1bca9a6e2d1cc3403dc17d5918484cd4189bfee4)) by Michael Angelo Rivera
* clean up CI pipeline ([47af9dc](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/47af9dcc8e32c297e2b8196e7a3537cfe281f4f2)) by Bohdan Parkhomchuk
* **config:** consolidate JWT secrets under gitlab.jwt section ([d37cb35](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d37cb354d6a768b803eec58904b2c53f55adba28)) by Bohdan Parkhomchuk
* default gRPC port from 50051 to 50054 ([6a204e1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6a204e15a16b1ebf07810aa063f9fd3ee002f883)) by Michael Angelo Rivera
* **deps:** update rust crate datafusion to v52.2.0 ([4fdd62c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4fdd62c757709e59b2ed2884dadf59fef3e47ef8)) by GitLab Renovate Bot
* **deps:** update rust crate jsonschema to 0.44.0 ([171e0b9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/171e0b9a56de0acf44a94c38070b47e0c7e8c7d2)) by GitLab Renovate Bot
* **deps:** update rust crate moka to v0.12.14 ([c026118](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c0261184d9bfd0c204948671176224c30788f40d)) by GitLab Renovate Bot
* **deps:** update rust crate rustls to v0.23.37 ([1788560](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/17885608bb590e6b6f2c58cddf32bb4e3d2d9c4a)) by GitLab Renovate Bot
* **deps:** update rust crate rustls to v0.23.37 ([9cec51a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9cec51aa1fe19c37a8aa0e35e77730c95d1de2c3)) by GitLab Renovate Bot
* **deps:** update rust crate tempfile to v3.26.0 ([6be74e8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6be74e80516a715bfc3e4a27f35be9b7794d78f5)) by GitLab Renovate Bot
* **deps:** update rust crate tokio to v1.50.0 ([60fd87d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/60fd87d4819755408bff716485f1dc5faa2887b1)) by GitLab Renovate Bot
* **dispatcher:** modularize dispatchers in preparation of adding more ([6727d0d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6727d0d93030a1e5ed0b87d130fcc9c06d546eac)) by Jean-Gabriel Doyon
* **dispatcher:** replace string-keyed dispatch config with typed structs ([7881886](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/788188606fd3463cb00c8cefe26ab9292465bd52)) by Jean-Gabriel Doyon
* **docs:** document otel metrics for querying pipeline in gkg-server ([f9aa1ba](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f9aa1ba057f920c59d2d361d23f7c111c0744b85)) by Michael Usachenko
* **e2e:** drift management + documentation ([b019b2f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b019b2fdd4a75d107b0ecb744b59e238849e86fe)) by Michael Usachenko
* **e2e:** get e2e harness ready for local dev and ci ([b798a30](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b798a30a108872100f37fb4fc7ff8544e50dbd64)) by Michael Usachenko
* **e2e:** replace docker shellouts with bollard ([2d8870b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2d8870b8de0a8d4ee9bacec145ebd99620be0474)) by Michael Usachenko
* **e2e:** use kube crate instead of kubectl shellouts ([4edadd9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4edadd9320f99536c74c5db7c5e2459afa1e1d10)) by Michael Usachenko
* **engine:** move engine configuration from per-module to per-handler ([bccfee3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bccfee3c66d11403fc2b9a012ea55815c313b016)) by Jean-Gabriel Doyon
* **engine:** refactor pathfinding lowering to scale better ([5aef4a0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5aef4a08e72c157712259061dc2e29b368651013)) by Michael Usachenko
* **engine:** remove Module abstraction, register handlers directly ([442efe5](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/442efe55b650c739556624ae8c365620998302c9)) by Jean-Gabriel Doyon
* **engine:** replace string-keyed handler configs with typed structs ([62db4ea](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/62db4eaf446f596f7fff8594e4bb111a99167573)) by Jean-Gabriel Doyon
* **engine:** simplify neighbors lowering + fix auth resolution bugs ([e8939eb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e8939eb103cd1cbb9db10d85e8f5105d419e9a22)) by Michael Usachenko
* **etl:** replace remaining table hardcoding and derive names via ontology ([e1f4e28](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e1f4e2830a8688b6d41b76304134a02743a1f231)) by Michael Usachenko
* **indexer:** add metrics and improve logging for code indexing handler ([9927405](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/9927405b1e29c85d553cecaeac5b761def4460d4)) by Jean-Gabriel Doyon
* **indexer:** configure durable NATS consumer for message persistence ([02cb38e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/02cb38ef801397e2293b1b440fd579c0d702abf0)) by Jean-Gabriel Doyon
* **indexer:** deduplicate constants, extract helpers, clarify naming ([d824c76](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d824c76566322b2d6349a8407caceacb15d0bdfb)) by Jean-Gabriel Doyon
* **indexer:** unify module configurations ([c92034f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c92034fbedde1ab34ca0992042b705fc18fb3a5b)) by Jean-Gabriel Doyon
* **ontology:** move to centralized constants file ([63afcd9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/63afcd930787cbdce23e7b9e453f1e3039ef623c)) by Michael Usachenko
* **querying:** cleanup boilerplate struct instantiations in graph engine tests ([af0d66c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/af0d66cb0dbded92079e514b2a0e1b974425b247)) by Michael Usachenko
* **querying:** more test coverage + cleanup normalize phase ([028caa8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/028caa80d4be117e2c8cfee39692cedd9828b92a)) by Michael Usachenko
* **querying:** wire default_columns from ontology into the query engine/pipeline ([5f88c67](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5f88c6779bca3c09d225628bf29aa37e0ad7d959)) by Michael Usachenko
* **tests:** improve sdlc test speed ([fe131f0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fe131f0c3e4dd3ba22e1c0c100602527aeac6611)) by Jean-Gabriel Doyon
* **tests:** share test context to parallelize integration tests ([e7d830b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e7d830b9cc6d2aecdba028889864fa6004d1878a)) by Michael Usachenko

## [0.5.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.4.0...v0.5.0) (2026-02-23)

### Features

* **indexer:** add per-module retry policy configuration ([d9fe7b7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d9fe7b70fef6f0da9dd1328ad2e527780c60f3de)) by Jean-Gabriel Doyon
* **xtask:** add in e2e test suite for e2e harness ([d96ac3c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d96ac3c04c5f4207ace344e4a1df5509abf2dddc)) by Michael Usachenko
* **xtask:** deploy and configure gkg services for e2e harness ([2cc569c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2cc569cee0221596ecfe0ad44040671ddea3129f)) by Michael Usachenko
* **xtask:** wire up e2e harness to tilt + hardening ([fe41c24](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/fe41c248c13b26d1b66101e4a2526191722d9d17)) by Michael Usachenko

### Fixes

* **indexer:** use correct code edge labels ([0ec50a1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0ec50a1de727ebe9222963d52c9fa8b57052edee)) by Jean-Gabriel Doyon
* proto gem require path for generated gRPC files ([f7157ca](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f7157ca27126d22735cd12e8d53ee19e81ef31fc)) by Michael Angelo Rivera

### Other

* **deps:** update rust crate chrono to v0.4.44 ([b7c8922](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b7c8922a9330f57c15ac2f2521a0641fa5ae5190)) by GitLab Renovate Bot
* **deps:** update rust crate parquet to v58 ([8140a09](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8140a09796a5ebc62128765af6914ec2fc891bc3)) by GitLab Renovate Bot
* **deps:** update rust crate strum to 0.28.0 ([0f565e0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0f565e0a6a2d953f293801978365fe3144b8f6d9)) by GitLab Renovate Bot
* **deps:** update rust crate testcontainers-modules to 0.15.0 ([128b6c1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/128b6c15d276ab9b72843483701ee749bab97471)) by GitLab Dependency Bot
* **xtask:** add centralized config.yaml for e2e harness ([f406800](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f40680088e0cfa53f543ffd63d0dd8d2b807c589)) by Michael Usachenko
* **xtask:** remove tilt from e2e harness ([8ef98e2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8ef98e2d50da92bbcce3751a86972934c4995255)) by Michael Usachenko

## [0.4.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.3.1...v0.4.0) (2026-02-22)

### Features

* **indexer:** add sdlc indexing metrics ([6a1951b](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6a1951b865e2c57413e2ed22ab477120376c2a16)) by Jean-Gabriel Doyon
* **indexer:** add traversal_path to gl_edge table ([f397d68](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f397d689c3ba0dab46e36a6fc7861bc91d81e04b)) by Jean-Gabriel Doyon
* **proto:** add gkg-proto Ruby gem build pipeline ([6eb77da](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6eb77daff361ffdf50963ce421aa515922f3872c)) by Michael Angelo Rivera
* setup xtask crate ([7f37c08](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7f37c08c5b34e0797295186220fe83fac6bc03c9)) by Michael Usachenko
* xtask for e2e testing infra - gitlab cloud native cluster setup ([0b35d0a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0b35d0a5b8a0ea4f2168aed3b4436df9c7a640f3)) by Michael Usachenko
* **xtask:** clickhouse setup and migrations for e2e harness ([6ff0e44](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6ff0e44213af61b7e7ef5e1c26b1cd1cce23254b)) by Michael Usachenko
* **xtask:** handle cng post-deployment tasks for e2e harness ([ddef2bd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/ddef2bdaa653accffb85f056e37acf8690ae06c7)) by Michael Usachenko

## [0.3.1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.3.0...v0.3.1) (2026-02-20)

### Fixes

* **ci:** ensure release builds run for tags ([1991373](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/199137395a34f7b1e69a47b09689920d75b00910)) by Bohdan Parkhomchuk

### Other

* **indexer:** move dispatcher into indexer crate and hook datalake-generator ([04236f1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/04236f13bb71ba9dc0d0c325546aec71d59bd5c9)) by Jean-Gabriel Doyon

## [0.3.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.2.0...v0.3.0) (2026-02-20)

### Features

* add update-docs skill for documentation maintenance ([6c9d73f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/6c9d73fad5266d34f01bf4d84e21ebac97af8393)) by Michael Angelo Rivera
* centralize config with config crate and YAML support ([b077137](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b0771379c4fa56d9b5d67c39d6530146a68fd69a)) by Michael Angelo Rivera
* **docker:** multi-arch builds with UBI base ([13d5776](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/13d5776bfafbff2b0fe4f15efdcc17a03c29be59)) by Bohdan Parkhomchuk
* **docker:** native multi-arch builds with ARM runners ([349df2f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/349df2fad2df6f501fe85575e8cc6da370184386)) by Bohdan Parkhomchuk
* **indexer:** add stream creation, stream connection, retry  and configuration logs ([e6925b3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/e6925b3b042cc4e2ef9a3f2c566cf184a2d477cc)) by Jean-Gabriel Doyon
* **indexer:** introduce locking service trait ([73c98c4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/73c98c4db3077f653f02a117edc3639de8054c1a)) by Jean-Gabriel Doyon
* **indexer:** use push_event_payloads project_id field directly ([d413d07](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d413d0707284df651a35ac9f71e99f6416d18adc)) by Jean-Gabriel Doyon
* **sdlc:** add indexing errors logs and remove duplicated debug logs ([dfc48a0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/dfc48a0c6489e5662654e673c115ce612d181f13)) by Jean-Gabriel Doyon
* **skill:** add dataflow mapping skill ([7787e56](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/7787e5630fb926a9db6b8d25eae0aed6a7ea9121)) by Michael Usachenko

### Fixes

* **config:** fix env variables handling ([18deca4](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/18deca43d5f8d3bbbcf3d879a6c721e42c996ea5)) by Bohdan Parkhomchuk
* **config:** use with_list_parse_key for env parsing ([bac464d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/bac464d64cd5c40539cc2630852ebc0bbf0f18ec)) by Bohdan Parkhomchuk
* **docker:** use buildx imagetools for manifest creation ([2017030](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/2017030963c2fd7d30e5222d18752f4e7b3e50e9)) by Bohdan Parkhomchuk
* **graphsec:** handle ontology-defined redaction specs in engine ([4eb1390](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4eb13902504f29dc5a8acf98acc1fd7acc383466)) by Michael Usachenko
* **indexer:** add stacker to guard against recursion in all languages ([38acaa9](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/38acaa9acb6c9d9f3aa9d33e10a4e652815d6278)) by Jean-Gabriel Doyon

### Other

* add gRPC communication protocol ADR ([d157957](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d157957fd9d6eac6b320b0d6077198f63abb71a2)) by Michael Angelo Rivera
* add markdown linting with markdownlint, Vale, and lychee ([1653ed8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1653ed8823c985a6ea62c5a0d87e1ddd506ced15)) by Michael Angelo Rivera
* **agents:** improve agents.md ([a60fb2d](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/a60fb2d205d009ad08188151112225a7416329f4)) by Michael Angelo Rivera
* **deps:** update rust crate anyhow to v1.0.102 ([90664d8](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/90664d88bb4fe47a8fa7b902044d4bcd1ecde0db)) by GitLab Renovate Bot
* **deps:** update rust crate anyhow to v1.0.102 ([08cbdba](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/08cbdba6bc6cb8b1c9db7ef946eb0fdcba505c4e)) by GitLab Renovate Bot
* **deps:** update rust crate clap to v4.5.59 ([58879fa](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/58879fa878d054f0498f71d0c8fc120385c59994)) by GitLab Renovate Bot
* **deps:** update rust crate clap to v4.5.60 ([041f45a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/041f45afe8a494fa7ba6cdfcdc353b3e2a295eac)) by GitLab Renovate Bot
* **deps:** update rust crate futures to v0.3.32 ([5d86a79](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/5d86a79e12944a7db9bf2e8ac047bc74fd8384a4)) by GitLab Renovate Bot
* **deps:** update rust crate toml to v1 ([3e25dc3](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/3e25dc3620fa5635ac9e704c41e31d98b94e3df1)) by GitLab Renovate Bot
* **deps:** update rust crate tonic to v0.14.5 ([0cb42bd](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/0cb42bd311efb7116937a21fa422ff00e8edcb4b)) by GitLab Renovate Bot
* **deps:** update rust crate tonic-build to v0.14.5 ([145768c](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/145768cc87413d58a00a6f973f5c30f9669cb957)) by GitLab Renovate Bot
* **deps:** update rust crate tonic-prost to v0.14.4 ([8e7c47a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8e7c47a81b2afca7e02faaac62e310279334006a)) by GitLab Renovate Bot
* **deps:** update rust crate tonic-prost to v0.14.5 ([c7e577a](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c7e577a56c192bf1cb1c906d525cd2d4cdd59b7e)) by GitLab Renovate Bot
* **deps:** update rust crate tonic-prost-build to v0.14.5 ([1f14f16](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/1f14f16c6bac29c85ba45b080f09850ac262106a)) by GitLab Renovate Bot
* **docker:** bump runtime base to ubi10 ([8efe1e1](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8efe1e1b6f68269e99685dcb0ff52ab5074ff6ce)) by Bohdan Parkhomchuk
* **engine:** migrate to enforce phase + centralized constants ([f6bde1f](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/f6bde1f30c786cd5e1f61f1de3843fee3b2b4719)) by Michael Usachenko
* **etl:** remove plural from graph table names ([4a5e7ea](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4a5e7ea96349b2d30a0af6ec70c24e5692e64ca9)) by Jean-Gabriel Doyon
* few changes to speed up local compilation ([837e6bb](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/837e6bb0bc73fd134f7fea33da610be3031cc979)) by Michael Usachenko
* **helm:** switch from env vars to config files ([66f48d0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/66f48d0895f22a00e5e48b0bcd837989b3dd06d0)) by Bohdan Parkhomchuk
* **indexer:** fold etl-engine, sdlc module and code module into a single indexer crate ([b0aa6ed](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/b0aa6ed47fb18e7a6b8f25161df76c6af896a76c)) by Jean-Gabriel Doyon
* **indexer:** rename code-indexer to code-graph ([8675cad](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/8675cad2fcea4c800d172211d0ba2186475269c8)) by Jean-Gabriel Doyon
* **indexer:** update datalake fixture schema and support uuid ([259b15e](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/259b15e5585ed26e54f237e701e8ab0c0e95704c)) by Jean-Gabriel Doyon
* move design documents from handbook into repository ([444add7](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/444add753f990a182fd7b38c0399804c1efcc017)) by Michael Angelo Rivera
* replace README with project SSOT, move dev setup to docs/ ([c9816b6](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/c9816b6e7fd3a2a477969782abfa6279276a521c)) by Michael Angelo Rivera

## [0.2.0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/compare/v0.1.0...v0.2.0) (2026-02-18)

### Features

* **ci:** add semantic-release for Docker image releases ([d87eab0](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d87eab066baa444a44e62ead56ea24f2c362ba2f)) by Bohdan Parkhomchuk
* **sdlc:** save per namespace entity watermark ([499dd03](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/499dd03b6d7bd9af32c7874cd081de499b312c12)) by Jean-Gabriel Doyon
* **testing:** add datalake generator test tool ([22dcd45](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/22dcd45606cdc8e71882580fc9f11c41bf6170cd)) by Jean-Gabriel Doyon

### Fixes

* install rustls CryptoProvider to prevent webserver crash ([d9aa544](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/d9aa544c0f916913d555f1f5ffe7c0f950c7286a)) by Michael Angelo Rivera

### Other

* **deps:** update rust crate jsonschema to 0.42.0 ([4900ee2](https://gitlab.com/gitlab-org/orbit/knowledge-graph/commit/4900ee2468369172dc13a5d653f22f39bf99074c)) by GitLab Renovate Bot
