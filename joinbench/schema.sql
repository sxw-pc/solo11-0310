CREATE TABLE IF NOT EXISTS command_journal (
    seq INTEGER PRIMARY KEY, op TEXT UNIQUE NOT NULL, raw TEXT NOT NULL,
    -- Highest command sequence whose publications were committed when this command
    -- ran. Multi-phase evaluations register before their snapshot and publish later,
    -- so a feed reader that ran while such an evaluation was paused must not see those
    -- publications during an empty-database replay even though its own seq is higher.
    read_horizon INTEGER
);
CREATE TABLE IF NOT EXISTS command_results (
    seq INTEGER PRIMARY KEY REFERENCES command_journal(seq), result TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lanes (
    lane TEXT PRIMARY KEY, tick INTEGER NOT NULL, frontier INTEGER
);
CREATE TABLE IF NOT EXISTS producers (
    lane TEXT NOT NULL REFERENCES lanes(lane), producer TEXT NOT NULL,
    role TEXT NOT NULL CHECK(role IN ('scan','weigh')),
    disorder INTEGER NOT NULL, idle_after INTEGER NOT NULL,
    epoch INTEGER NOT NULL, last_activity INTEGER NOT NULL,
    mode TEXT NOT NULL CHECK(mode IN ('active','idle')),
    max_seen INTEGER, promised INTEGER, inherited INTEGER,
    PRIMARY KEY (lane, producer)
);
CREATE TABLE IF NOT EXISTS epoch_history (
    lane TEXT NOT NULL, producer TEXT NOT NULL, epoch INTEGER NOT NULL,
    opened_at INTEGER NOT NULL, closed_at INTEGER, inherited INTEGER,
    PRIMARY KEY (lane, producer, epoch),
    FOREIGN KEY (lane,producer) REFERENCES producers(lane,producer)
);
CREATE TABLE IF NOT EXISTS events (
    event_id TEXT PRIMARY KEY, lane TEXT NOT NULL, producer TEXT NOT NULL,
    epoch INTEGER NOT NULL, sequence INTEGER NOT NULL,
    role TEXT NOT NULL, event_time INTEGER NOT NULL,
    cargo TEXT NOT NULL, dock TEXT NOT NULL, grams INTEGER, observed_at INTEGER NOT NULL,
    accepted_seq INTEGER NOT NULL REFERENCES command_journal(seq),
    FOREIGN KEY (lane,producer,epoch) REFERENCES epoch_history(lane,producer,epoch)
);
CREATE INDEX IF NOT EXISTS event_join_lookup
    ON events(lane,role,cargo,dock,event_time,producer,epoch,sequence);
CREATE INDEX IF NOT EXISTS event_scan_order
    ON events(lane,role,event_time,producer,epoch,sequence);
CREATE TABLE IF NOT EXISTS quarantined (
    seq INTEGER PRIMARY KEY REFERENCES command_journal(seq), event_id TEXT NOT NULL,
    lane TEXT NOT NULL REFERENCES lanes(lane),
    reason TEXT NOT NULL, frontier INTEGER, producer_floor INTEGER, raw TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS quarantine_lane ON quarantined(lane,seq);
CREATE TABLE IF NOT EXISTS watermark_history (
    seq INTEGER PRIMARY KEY REFERENCES command_journal(seq), lane TEXT NOT NULL REFERENCES lanes(lane),
    tick INTEGER NOT NULL, previous INTEGER, frontier INTEGER, active_evidence TEXT NOT NULL,
    idle_producers TEXT NOT NULL, reason TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS watermark_lane ON watermark_history(lane,seq);

CREATE TABLE IF NOT EXISTS grants (
    grant_id TEXT PRIMARY KEY, lane TEXT NOT NULL REFERENCES lanes(lane),
    owner TEXT NOT NULL, purpose TEXT NOT NULL CHECK(purpose IN ('dock_hint','gate_permit')),
    contract TEXT UNIQUE NOT NULL
);
CREATE TABLE IF NOT EXISTS contracts (
    contract TEXT PRIMARY KEY, grant_id TEXT UNIQUE NOT NULL REFERENCES grants(grant_id)
);
CREATE TABLE IF NOT EXISTS contract_versions (
    contract TEXT NOT NULL REFERENCES contracts(contract), version INTEGER NOT NULL,
    starts INTEGER NOT NULL, earlier INTEGER NOT NULL, later INTEGER NOT NULL,
    min_grams INTEGER NOT NULL, max_grams INTEGER NOT NULL,
    PRIMARY KEY (contract,version), UNIQUE(contract,starts)
);
CREATE TABLE IF NOT EXISTS decisions (
    contract TEXT NOT NULL, scan TEXT NOT NULL REFERENCES events(event_id), version INTEGER NOT NULL,
    revision INTEGER NOT NULL, phase TEXT NOT NULL CHECK(phase IN ('provisional','final')),
    payload TEXT NOT NULL, final_watermark INTEGER,
    PRIMARY KEY (contract,scan),
    FOREIGN KEY (contract,version) REFERENCES contract_versions(contract,version)
);
CREATE TABLE IF NOT EXISTS reservations (
    contract TEXT NOT NULL, scan TEXT NOT NULL, weight TEXT NOT NULL REFERENCES events(event_id),
    PRIMARY KEY (contract,weight), UNIQUE(contract,scan),
    FOREIGN KEY (contract,scan) REFERENCES decisions(contract,scan)
);
CREATE TABLE IF NOT EXISTS publications (
    publication INTEGER PRIMARY KEY, contract TEXT NOT NULL,
    scan TEXT NOT NULL, revision INTEGER NOT NULL, replaces INTEGER,
    prior_phase TEXT CHECK(prior_phase IN ('provisional','withdrawn')),
    kind TEXT NOT NULL CHECK(kind IN ('provisional','retract','final')),
    payload TEXT NOT NULL, watermark INTEGER,
    -- Command sequence whose transaction published this row. A consumer started under
    -- an earlier read horizon must not observe it, matching the live interleaving.
    published_seq INTEGER NOT NULL,
    UNIQUE(contract,scan,revision,kind),
    FOREIGN KEY (contract,scan) REFERENCES decisions(contract,scan)
);
CREATE INDEX IF NOT EXISTS publications_feed ON publications(contract,publication);

CREATE TABLE IF NOT EXISTS routes (
    route TEXT PRIMARY KEY, contract TEXT NOT NULL REFERENCES contracts(contract),
    owner TEXT NOT NULL, mode TEXT NOT NULL CHECK(mode IN ('live','final')),
    lease_ticks INTEGER NOT NULL, retry_ticks INTEGER NOT NULL, max_attempts INTEGER NOT NULL,
    cursor INTEGER NOT NULL DEFAULT 0, tick INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS intents (
    route TEXT NOT NULL REFERENCES routes(route), publication INTEGER NOT NULL REFERENCES publications(publication),
    scan TEXT NOT NULL, cargo TEXT NOT NULL, dock TEXT NOT NULL, expected_revision INTEGER,
    expected_phase TEXT CHECK(expected_phase IN ('provisional','withdrawn')),
    state TEXT NOT NULL CHECK(state IN ('ready','leased','retry','parked','acked')),
    attempt INTEGER NOT NULL DEFAULT 0, failures INTEGER NOT NULL DEFAULT 0,
    available INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (route,publication)
);
CREATE INDEX IF NOT EXISTS intent_stream ON intents(route,cargo,dock,publication,state);
CREATE TABLE IF NOT EXISTS attempts (
    route TEXT NOT NULL, publication INTEGER NOT NULL, attempt INTEGER NOT NULL,
    worker TEXT NOT NULL, claimed_at INTEGER NOT NULL, lease_until INTEGER NOT NULL,
    ended_at INTEGER, result TEXT NOT NULL CHECK(result IN ('open','expired','failed','acked')),
    PRIMARY KEY (route,publication,attempt),
    FOREIGN KEY (route,publication) REFERENCES intents(route,publication)
);
CREATE TABLE IF NOT EXISTS sink_receipts (
    route TEXT NOT NULL, publication INTEGER NOT NULL, applied_attempt INTEGER NOT NULL,
    applied_at INTEGER NOT NULL, applied_action TEXT NOT NULL,
    PRIMARY KEY (route,publication),
    FOREIGN KEY (route,publication,applied_attempt) REFERENCES attempts(route,publication,attempt)
);
CREATE TABLE IF NOT EXISTS sink_records (
    route TEXT NOT NULL REFERENCES routes(route), scan TEXT NOT NULL,
    revision INTEGER NOT NULL, phase TEXT NOT NULL CHECK(phase IN ('provisional','withdrawn','final')),
    action TEXT NOT NULL, payload TEXT NOT NULL,
    PRIMARY KEY (route,scan)
);

-- Multi-phase contract evaluation. A run is registered (and thus ordered in the
-- command journal) before its read-only investigation opens its WAL snapshot, so
-- evidence admitted afterwards is invisible both live and during an empty-database
-- replay. Group scopes serialize only writers that touch the same allocation group.
CREATE TABLE IF NOT EXISTS evaluation_runs (
    seq INTEGER PRIMARY KEY REFERENCES command_journal(seq),
    contract TEXT NOT NULL, actor TEXT NOT NULL, lane TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('gathering','claimed','committed','abandoned')),
    read_horizon INTEGER
);
CREATE TABLE IF NOT EXISTS evaluation_scopes (
    contract TEXT NOT NULL, cargo TEXT NOT NULL, dock TEXT NOT NULL,
    owner_seq INTEGER NOT NULL REFERENCES evaluation_runs(seq),
    PRIMARY KEY (contract,cargo,dock)
);
-- The durable read set of an investigation: every evidence row and closure fact it
-- actually observed, with the admission sequence proving what had been committed
-- before the snapshot opened. Audit can separate these reads from later writes.
CREATE TABLE IF NOT EXISTS evaluation_reads (
    seq INTEGER NOT NULL REFERENCES evaluation_runs(seq),
    kind TEXT NOT NULL CHECK(kind IN ('scan','weight','frontier','policy','decision','reservation')),
    event_id TEXT, accepted_seq INTEGER, event_time INTEGER, detail TEXT NOT NULL,
    PRIMARY KEY (seq,kind,event_id,detail)
);
CREATE INDEX IF NOT EXISTS evaluation_reads_seq ON evaluation_reads(seq,kind,accepted_seq);
PRAGMA application_id=0x4A4F494E;
PRAGMA user_version=2;
