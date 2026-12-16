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
store.append([dict(event_id="move", user_id="alice", session_id="visit",
    task_id="", event_type="desk.changed", timestamp_ns=100,
    content="Desk B2", attributes={"desk": "B2"}, ref="",
    trace_id="", span_id="", signal="log")])
job = store.next_job(build)
if job:
    store.publish(job, [{"op": "set", "predicate": "desk",
                         "value": job.event["attributes"]["desk"]}])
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
