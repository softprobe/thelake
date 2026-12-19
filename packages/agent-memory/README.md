# TheLake agent memory

This optional Python package stores an ordered journal and a derived ontology graph in a dedicated SQLite file or PostgreSQL database. It is the transactional store for the [Blackbox memory gateway](https://github.com/softprobe/blackbox/tree/agent-storage/memory). Existing capture, promotion, DuckLake catalogs and fact queries remain unchanged. Give the gateway its own database. Use Python 3.12+ and SQLite 3.35+.

## Try the storage API

Run `python -m pip install -e '.[test]'` in this directory. For PostgreSQL install `.[test,postgres]`, provide a `postgresql+psycopg://` URL and enable the `vector` extension in that database before indexing embeddings. SQLite vector reads require a Python build with extension loading enabled. Plain graph and journal reads work without loading either vector extension.

```python
from thelake_memory import Store, load_ontology

store = Store("sqlite:///memory.db", workspace="demo")
ontology = load_ontology("""
name: office
version: "1"
entities:
  Employee: {key: [id], properties: {id: string}}
relations:
  desk: {from: Employee, to: string}
""")
build = store.install(ontology, profile="default", pipeline="desks@1")
store.append(
    [
        dict(
            event_id="move",
            user_id="alice",
            session_id="visit",
            task_id="",
            event_type="desk.changed",
            timestamp_ns=100,
            content="Desk B2",
            attributes={"desk": "B2"},
            ref="",
            trace_id="",
            span_id="",
            signal="log",
        )
    ]
)
job = store.next_job(build)
if job:
    store.publish(
        job,
        [{"op": "set", "predicate": "desk", "value": job.event["attributes"]["desk"]}],
    )
hit = store.recall("alice", min_commit=1)["items"][0]
print(store.get(hit["id"], "alice", include=["derivation", "evidence"]))
store.close()
```

The example supplies a normalized observation. Applications normally send OTLP to Blackbox. Workers call `process_one(build, processor)` to supply the event, exact-scope existing values and manifest to a plugin. This keeps network calls outside transactions and handles suppressed events. A trusted application binds the workspace and authorizes actor selection.

## Data model

| Tables | Invariant |
| --- | --- |
| `am_stream`, `am_event` | A workspace row serializes assignments of commit positions. A retry can change time and transport IDs. A content conflict rolls back the batch. |
| `am_ontology`, `am_build` | Manifest version is immutable within its workspace. Each profile, pipeline fingerprint and manifest digest defines a build with a contiguous checkpoint. |
| `am_entity`, `am_claim_revision` | One string identity per entity. Each relation has one actor as subject and a typed scalar or an entity key as value. A partial unique index enforces a single open revision per actor, task and predicate. |
| `am_support` | Each revision links to the producing event. Derivation records the prior revision IDs supplied to the processor. Input context alone does not count as support. |
| `am_space`, `am_embedding` | A space binds fixed dimensions to a model and input convention. Compute exact cosine on eligible revisions only. Missing vectors keep their structured value and a null distance. |

Each new build can replay the same journal. The first is active immediately. A subsequent build requires `activate(build)` after it reaches the current cursor. Keep a worker on the previous build if immediate rollback is needed. Publication compares the expected cursor, current evidence and context, validates every proposed change, closes old revisions and advances the cursor atomically. Duplicate inference can occur on retries. A second writer cannot publish the same position twice.

Use `history` with `before` and the previous `commit` as `snapshot` for pagination. Use `recall(profile="simple", user_id=...)` for scoped messages without a model. Semantic recall applies task exceptions before scoring. `incoming(user_id, kind, key, task_id=...)` reads live reverse edges for that exact task. `get` resolves fixed event and revision IDs within the workspace.

Commit order decides conflicts. `known_at` bounds commit positions. `as_of` restricts applicability to source timestamps at or before a Unix nanosecond cutoff, then the most recently committed eligible revision wins. A late source can intentionally revise prior knowledge. Future schedules and arbitrary validity intervals need an explicit resolver. Withdrawals preserve history. An explicit `source.retracted` with `ref` to a committed event of the same actor and task immediately hides the source and its directly supported revisions, including historical reads and vector hits. This is logical suppression. Physical erasure, downstream recomputation of indirect inferences and upstream trace retention are separate concerns.

## Verify

Run `python -m pytest -q`. Set `MEMORY_TEST_POSTGRES` to a disposable database with pgvector enabled to repeat the same contract on PostgreSQL. Tests create tables and use unique workspace IDs. Schema bootstrap creates missing tables. This first package has no upgrade migrations for an existing experimental schema.

## RDF profiles

An RDF build installs a digest-pinned Turtle vocabulary and SHACL shapes with its manifest. Each observation produces zero or more named graphs. The writer binds the actor, task, source and workspace. It validates the complete group before publishing any revision. Invalid proposals are recorded in the build report and advance the checkpoint. Provider failures remain retryable.

The relational projection keeps independent sources separate. Reads fold visible decisions into an applicable set per task before ranking. A correction replaces a set, an alternative adds an independent member, and a withdrawal records explicit negative evidence. Retracting a source hides its graph and removes its effect on applicability at every cutoff. A fresh build can replay the journal without changing existing graph IDs. Use the RDF expansion of a record to inspect the original named graph and its PROV-O links.

### Query a profile

After ingestion, use a reader bound to the authenticated principal. The store object is privileged. A trusted application can grant another principal access to an actor's records. Each grant has an independent origin, such as a team. Removing the last applicable grant denies access even at a historical cutoff. A delegated reader requires both principals to have access. The call to `reader` does no authentication itself.

```python
store.grant("alice", "support", "team-7")
reader = store.reader("alice", delegate="support")
ids = reader.match("alice", predicate="https://schema.org/iataCode", literal="SEA")
for revision in ids:
    record = reader.get(revision, "alice", ["graph", "evidence", "derivation"])
    print(record["graph_iri"], record["graph"])
store.revoke("alice", "support", "team-7")
```

- `recall` groups equivalent independent assertions and returns their revision and source IDs. `get` addresses exactly one assertion. The graph expansion serializes TriG with provenance, effective time and a separate graph for inferred triples. A profile may supply named RDFS subclass, subproperty and OWL inverse edges. The closure has a 256-triple limit per assertion.
- `match` applies current support and task decisions before a literal or predicate lookup on `am_quad`. `am_term` stores the lexical value, datatype and language. `am_graph` stores per-revision decisions, root and inferred types. `store.rejections(build)` exposes durable failed validations in `am_validation_failure`.
- `known_at` denotes journal position. `as_of` filters effective timestamps. Within those cutoffs the resolver applies decisions in journal order. A hidden source remains hidden even for older cutoffs. Permission grants in `am_read_grant` cover a whole actor, not individual predicates or tasks. Use separate actors for independent access boundaries.

### Vector lifecycle

RDF builds use normalized inner product. Before there are 9,984 examples for an 8-bit product quantizer, the process keeps a transient exact index input in memory. Use a combined server and worker for those builds. Restarting loses those vectors and the worker re-embeds retained text. The SQL vector extensions in the example above apply only to the original single-value profiles.

`publish_index(build, space)` checks coverage and stages a compressed FAISS IVF-PQ snapshot outside the write transaction. For 768 dimensions this uses 256 subquantizers and 64 lists. The transaction compares the journal cursor and prior generation before replacing the trusted `am_search_generation` row, including the dense label map and checksum. No full RDF vectors are stored in SQL or Parquet. The serving process uses the direct map for up to 1,024 eligible labels and a FAISS selector above that. Suppressed IDs are ineligible even if present in a snapshot. The eligibility query and the current all-list probe prioritize coverage. They have not been load-tested at enterprise scale.

An integrity failure requires `rebuild_index(build, space)` followed by re-embedding. Protect the database as a trusted FAISS artifact source. A checksum detects corruption but cannot authenticate an untrusted database. This package has no external snapshot backup manager or general OWL reasoner.

### Event claims

A profile rooted at `https://schema.org/Claim` stores exact attributed excerpts and typed event interpretations. Each revision has its own TriG expansion and source. Use a scoped reader's `recall` with a typed event query for current or previous states, distinct participation, fundraising totals and elapsed calendar time. Computations use the eligible set before pagination. Check the returned calculation and its revision IDs alongside the displayed evidence. The cutoff applies to the report time. An occurrence within a statement may predate the report. Replaying with a different profile requires a new build.

```python
from thelake_memory.occurrences import Plan

result = store.reader("alice").recall(
    "alice",
    plan=Plan(mode="compare", kind="routine", name="rowing"),
    known_at=store_cursor,
)
if "calculation" in result:
    for revision in result["calculation"]["revisions"]:
        store.reader("alice").get(revision, "alice", ["graph", "evidence"])
```

Current and previous states follow the order of source reports. Task-specific states take precedence over the default. Distinct participation and totals consider all applicable evidence across the default and requested task. Same-source conflicts, ambiguous recurrences and unknown occurrence dates cannot establish an exact answer. The profile handles English, explicit dollar amounts and a small set of calendar expressions. It normalizes activity labels locally. Identifier equivalence across organizations, currency conversions, full capture and exhaustive event identity resolution are outside this profile.

### Versioned concept mappings

A Claim profile can declare a `concepts` mapping. Each entry supplies its RDF class, participant and name properties, optional target class, typed capabilities and query operations. The mapping keys are the allowed `Claim.kind` and `Plan.kind` values for that installed build. The built-in `statement` preserves attributed source text. Field names and predicates come from the profile. Always load the same definition on every writer and reader. The name and version are immutable across edits, including extraction examples.

Use `load_ontology`, `Store.install`, `process_one` and a scoped reader. A transaction ID is a stronger identity than its amount. Declare identity by name for stable identifiers and by name and day for dated observations. The total operator keeps conflicting values and currency units unresolved. Additional domain semantics require explicit operators. See the [finance example](https://github.com/softprobe/blackbox/blob/agent-storage/memory/examples/finance.yaml).
