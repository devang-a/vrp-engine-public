//! Durable, single-writer paper equity sessions. No broker/network integration.
//! Acknowledgements follow FULL-synchronous SQLite commits. Recovery replays
//! committed inputs and compares every result; it never replays output events.
use crate::{
    cache::Position,
    clock::{calendar_days_between, ns_to_ist_date, NS_PER_SEC},
    events::{
        BarEvent, KernelEvent, OptionChainSnapshotEvent, OrderIntentCommand, TickEvent, WalEntry,
    },
    instruments::{Instrument, InstrumentRegistry, Segment},
    kernel::{ReplayReport, TradingKernel},
    orders::{Order, OrderType},
    risk::Policy,
    vrp::{NiftyVrpConfig, NiftyVrpIronCondorStrategy},
};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::{BTreeMap, BTreeSet}, fs::{File, OpenOptions}, path::Path, time::Duration};

const APPLICATION_ID:i64=0x44415452;

pub fn hash_bytes(bytes:&[u8])->String { format!("{:x}",Sha256::digest(bytes)) }
pub fn hash_current_executable()->Result<String,String> {
    let exe=std::env::current_exe().map_err(|e|format!("Cannot locate current executable: {e}"))?;
    let bytes=std::fs::read(&exe).map_err(|e|format!("Cannot read current executable {}: {e}",exe.display()))?;
    Ok(hash_bytes(&bytes))
}
fn is_sorted(v:&Value)->bool {
    match v {
        Value::Object(o)=>{
            let mut prev:Option<&str>=None;
            for (k,val) in o {
                if let Some(p)=prev { if p>k.as_str() { return false; } }
                if !is_sorted(val) { return false; }
                prev=Some(k.as_str());
            }
            true
        }
        Value::Array(a)=>a.iter().all(is_sorted),
        _=>true,
    }
}
fn sorted(v:Value)->Value {
    if is_sorted(&v) { return v; }
    match v {
        Value::Object(o)=>Value::Object(o.into_iter().collect::<BTreeMap<_,_>>().into_iter().map(|(k,v)|(k,sorted(v))).collect()),
        Value::Array(a)=>Value::Array(a.into_iter().map(sorted).collect()),
        v=>v,
    }
}
fn canonical<T:Serialize>(v:&T)->Result<String,String> {
    serde_json::to_value(v).and_then(|v|serde_json::to_string(&sorted(v))).map_err(|_|"Non-serializable paper state".into())
}
fn sql(e:rusqlite::Error)->String { format!("Paper journal database error: {e}") }
fn identifier(s:&str)->bool { !s.is_empty() && s.len()<=128 && s.bytes().all(|b|b.is_ascii_alphanumeric() || b"_-.:".contains(&b)) }
fn digest(s:&str)->bool { s.len()==64 && s.bytes().all(|b|b.is_ascii_hexdigit() && !b.is_ascii_uppercase()) }

#[derive(Clone,Copy,Debug,Serialize,Deserialize,PartialEq)]
#[serde(rename_all="snake_case")]
pub enum MarketMode { TickQuotes, MinuteBars }
#[derive(Clone,Copy,Debug,Serialize,Deserialize)]
#[serde(rename_all="snake_case")]
pub enum Purpose { SyntheticTest, ForwardResearch }

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", content = "config", rename_all = "snake_case", deny_unknown_fields)]
pub enum SessionStrategySpec {
    NiftyVrpIronCondor(NiftyVrpConfig),
}

fn is_false(v: &bool) -> bool {
    !*v
}

#[derive(Clone,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionSpec {
    pub version:u32,
    pub session_id:String,
    pub purpose:Purpose,
    pub start_ns:i64,
    pub seed:u64,
    pub engine_sha256:String,
    pub model_sha256:String,
    pub policy:Value,
    pub instruments:Vec<Instrument>,
    pub market_mode:MarketMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy:Option<SessionStrategySpec>,
    /// Opt-in multi-day NRML carry durability (strictly requires `MarketMode::TickQuotes`,
    /// `NiftyVrpIronCondor` with `allow_overnight_carry == true`, and zero Equity MIS instruments).
    /// Omitted from canonical JSON when `false` so single-day `spec_hash` remains bit-identical.
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_multi_day_nrml:bool,
}
impl SessionSpec {
    fn policy(&self)->Result<Policy,String> {
        let p=Policy::from_json_str(&canonical(&self.policy)?)?;
        p.validate_paper_execution()?;
        if self.version!=1 || !identifier(&self.session_id) || !digest(&self.engine_sha256) || !digest(&self.model_sha256)
            || self.start_ns<=0 {
            return Err("Invalid paper-session provenance or safety policy".into());
        }
        let mut ids=BTreeSet::new();
        let mut required_books: BTreeSet<&'static str> = BTreeSet::new();
        let mut has_options=false;
        let mut has_equity_mis=false;
        if self.instruments.is_empty() || self.instruments.len()>250 { return Err("Invalid paper instrument count".into()); }
        for i in &self.instruments {
            required_books.insert(i.book_name());
            let valid_id = match i.segment {
                Segment::EquityMis => {
                    has_equity_mis = true;
                    i.canonical_id.starts_with("NSE:EQ:")
                }
                Segment::IndexOption => {
                    has_options = true;
                    (i.canonical_id.starts_with("NFO:OPT:") || i.canonical_id.starts_with("BFO:OPT:"))
                        && i.expiry.is_some()
                        && i.strike.is_some()
                        && i.right.is_some()
                }
                Segment::IndexFuture => {
                    (i.canonical_id.starts_with("NFO:FUT:") || i.canonical_id.starts_with("BFO:FUT:"))
                        && i.expiry.is_some()
                }
            };
            if !valid_id || !ids.insert(i.canonical_id.clone())
                || !i.tick_size.is_positive() || i.lot_size<=0 {
                return Err("Invalid or duplicate paper instrument specification".into());
            }
        }
        if matches!(self.strategy, Some(SessionStrategySpec::NiftyVrpIronCondor(_))) {
            required_books.insert("index_fno");
        }
        if self.allow_multi_day_nrml {
            if self.market_mode != MarketMode::TickQuotes {
                return Err("Multi-day NRML paper sessions require TickQuotes market mode".into());
            }
            if has_equity_mis {
                return Err("Multi-day NRML paper sessions cannot include Equity MIS instruments".into());
            }
            let carry_ok = matches!(
                self.strategy,
                Some(SessionStrategySpec::NiftyVrpIronCondor(ref cfg)) if cfg.allow_overnight_carry
            );
            if !carry_ok {
                return Err("Multi-day NRML paper sessions require an allow_overnight_carry F&O strategy".into());
            }
        }
        let req_vec: Vec<&str> = required_books.into_iter().collect();
        p.validate_required_books(&req_vec)?;
        if has_options {
            let fno_ok = p.books.get("index_fno").is_some_and(|b| b.require_defined_risk_hedges_for_shorts);
            if !fno_ok {
                return Err("IndexOption paper sessions require defined-risk hedges for shorts".into());
            }
        }
        Ok(p)
    }
}

#[derive(Clone,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelOrder {
    pub model_sha256:String,
    pub feature_cutoff_ns:i64,
    pub produced_ns:i64,
    pub expires_ns:i64,
    pub intent:OrderIntentCommand,
}
#[derive(Clone,Serialize,Deserialize)]
#[serde(tag="kind",content="data",rename_all="snake_case",deny_unknown_fields)]
pub enum PaperInput {
    Tick(TickEvent),
    Bar(BarEvent),
    OptionChain(OptionChainSnapshotEvent),
    Order(ModelOrder),
    Cancel { client_order_id:String },
    Timer,
    Stop,
}
#[derive(Clone,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Envelope {
    pub input_id:String,
    pub observed_ns:i64,
    pub input:PaperInput,
}
#[derive(Clone,Serialize,Deserialize)]
pub struct Receipt {
    pub seq:u64,
    pub input_id:String,
    pub observed_ns:i64,
    pub disposition:String,
    pub report:ReplayReport,
    pub positions:Vec<Position>,
    pub active_orders:Vec<Order>,
    pub entry_expirations:BTreeMap<String,i64>,
    pub stop_requested:bool,
    pub closed:bool,
    pub outcomes:Vec<WalEntry>,
}
#[derive(Serialize)]
pub struct Submission {
    pub duplicate:bool,
    pub row_hash:String,
    pub receipt:Receipt,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LiveSessionStatus {
    pub seq: u64,
    pub head_hash: String,
    pub session_id: String,
    pub allow_multi_day_nrml: bool,
    pub last_observed_ns: i64,
    pub trade_date: String,
    pub stop_requested: bool,
    pub closed: bool,
    pub nrml_carry_verified: bool,
    pub positions: Vec<Position>,
    pub active_orders: Vec<Order>,
    pub report: ReplayReport,
}

struct Runtime {
    kernel:TradingKernel,
    spec:SessionSpec,
    expirations:BTreeMap<String,i64>,
    last_market:BTreeMap<String,i64>,
    stopping:bool,
    closed:bool,
}
impl Runtime {
    fn new(spec:SessionSpec)->Result<Self,String> {
        let mut policy=spec.policy()?;
        policy.simulation.conservative_bar_fills=spec.market_mode==MarketMode::MinuteBars;
        let mut registry=InstrumentRegistry::new();
        for i in &spec.instruments { registry.register(i.clone()); }
        let mut kernel=TradingKernel::new(policy,spec.start_ns,registry,true,spec.seed);
        if let Some(ref strat) = spec.strategy {
            match strat {
                SessionStrategySpec::NiftyVrpIronCondor(cfg) => {
                    kernel.add_strategy(Box::new(NiftyVrpIronCondorStrategy::new(cfg.clone())));
                }
            }
        }
        Ok(Self { kernel,spec,
                  expirations:BTreeMap::new(),last_market:BTreeMap::new(),stopping:false,closed:false })
    }
    fn date_allowed(&self, observed_ns: i64) -> bool {
        let start_day = ns_to_ist_date(self.spec.start_ns);
        let ev_day = ns_to_ist_date(observed_ns);
        if !self.spec.allow_multi_day_nrml {
            ev_day == start_day
        } else {
            calendar_days_between(&start_day, &ev_day)
                .is_some_and(|delta| (0..=7).contains(&delta))
        }
    }
    fn validate(&self,e:&Envelope)->Result<(),String> {
        if !identifier(&e.input_id) || e.observed_ns<self.kernel.clock.now_ns()
            || !self.date_allowed(e.observed_ns) || self.closed {
            return Err("Invalid input identity, backwards clock, session date or closed session".into());
        }
        if let PaperInput::Order(o)=&e.input {
            if !identifier(&o.intent.strategy_id) || o.intent.tag.len()>96
                || !o.intent.tag.bytes().all(|b|b.is_ascii_alphanumeric() || b"_-.:".contains(&b)) {
                return Err("Invalid paper decision identifier/tag".into());
            }
        }
        Ok(())
    }
    fn market_check(&self,id:&str,ts:i64,now:i64)->Option<&'static str> {
        let is_ref_index = id.starts_with("NSE:IDX:") || id.starts_with("BSE:IDX:");
        if !is_ref_index && self.kernel.cache.instruments.get(id).is_none() { Some("UNKNOWN_MARKET_INSTRUMENT") }
        else if ts>now || ts<self.spec.start_ns { Some("FUTURE_OR_PRESESSION_MARKET_EVENT") }
        else if self.last_market.get(id).is_some_and(|previous|ts<*previous) { Some("OUT_OF_ORDER_MARKET_EVENT") }
        else { None }
    }
    fn apply(&mut self,e:&Envelope,seq:u64)->Result<Receipt,String> {
        self.validate(e)?;
        self.kernel.clock.advance_to(e.observed_ns)?;
        let cutoff=self.kernel.clock.hms_ist()>=self.kernel.risk.policy.sebi_and_session.no_new_entries_ist;
        let cancel:Vec<String>=self.kernel.cache.active_orders(None).into_iter().filter(|o|!o.reduce_only &&
            (cutoff || self.expirations.get(&o.client_order_id).is_some_and(|expiry|*expiry<=e.observed_ns)))
            .map(|o|o.client_order_id).collect();
        for id in cancel { self.kernel.cancel_paper_order(&id,"PAPER_ENTRY_EXPIRED_OR_CUTOFF"); }
        // Timers perform risk/expiry work only. They never create market fills.
        self.kernel.feed_event(KernelEvent::Timer { ts_ns:e.observed_ns });
        let mut disposition="APPLIED".to_string();
        match &e.input {
            PaperInput::Tick(t)=>{
                let bad=if self.spec.market_mode!=MarketMode::TickQuotes { Some("WRONG_MARKET_MODE") }
                    else if !t.ltp.is_positive() || t.bid.0<0 || t.ask.0<0 || t.bid_qty<0 || t.ask_qty<0 || t.volume<0
                        || t.iv.is_some_and(|x|!x.is_finite()) || t.delta.is_some_and(|x|!x.is_finite()) { Some("INVALID_TICK") }
                    else { self.market_check(&t.instrument_id,t.ts_event_ns,e.observed_ns) };
                if let Some(reason)=bad { disposition=reason.into(); }
                else { self.last_market.insert(t.instrument_id.clone(),t.ts_event_ns);self.kernel.feed_event(KernelEvent::Tick(t.clone())); }
            }
            PaperInput::Bar(b)=>{
                let bad=if self.spec.market_mode!=MarketMode::MinuteBars { Some("WRONG_MARKET_MODE") }
                    else if b.interval_sec!=60 || b.ts_close_ns-b.ts_open_ns!=60*NS_PER_SEC || b.volume<0
                        || !b.low.is_positive() || b.low>b.open || b.low>b.close || b.high<b.open || b.high<b.close
                        || !b.vwap.is_positive() { Some("INVALID_MINUTE_BAR") }
                    else { self.market_check(&b.instrument_id,b.ts_close_ns,e.observed_ns) };
                if let Some(reason)=bad { disposition=reason.into(); }
                else { self.last_market.insert(b.instrument_id.clone(),b.ts_close_ns);self.kernel.feed_event(KernelEvent::Bar(b.clone())); }
            }
            PaperInput::OptionChain(c)=>{
                let chain_key=format!("CHAIN:{}:{}",c.underlying.to_uppercase(),c.expiry);
                let bad=if self.spec.market_mode!=MarketMode::TickQuotes { Some("WRONG_MARKET_MODE") }
                    else if c.underlying.is_empty() || c.expiry.is_empty() || !c.spot_price.is_positive() || c.strikes.is_empty() { Some("INVALID_OPTION_CHAIN") }
                    else if c.ts_event_ns>e.observed_ns || c.ts_event_ns<self.spec.start_ns { Some("FUTURE_OR_PRESESSION_MARKET_EVENT") }
                    else if self.last_market.get(&chain_key).is_some_and(|prev|c.ts_event_ns<*prev) { Some("OUT_OF_ORDER_MARKET_EVENT") }
                    else { None };
                if let Some(reason)=bad { disposition=reason.into(); }
                else { self.last_market.insert(chain_key,c.ts_event_ns);self.kernel.feed_event(KernelEvent::OptionChain(c.clone())); }
            }
            PaperInput::Order(o)=>{
                if self.stopping { disposition="SESSION_STOPPING".into(); }
                else if o.model_sha256!=self.spec.model_sha256 || o.feature_cutoff_ns<self.spec.start_ns || o.feature_cutoff_ns>o.produced_ns
                    || o.produced_ns>e.observed_ns || o.intent.ts_ns!=o.produced_ns || o.expires_ns<o.produced_ns
                    || o.expires_ns.saturating_sub(o.produced_ns)>60*NS_PER_SEC || o.intent.order_type!=OrderType::Limit
                    || o.intent.is_emergency_flatten {
                    disposition="INVALID_OR_FUTURE_MODEL_DECISION".into();
                } else if e.observed_ns>=o.expires_ns || e.observed_ns-o.produced_ns>10*NS_PER_SEC {
                    disposition="EXPIRED_MODEL_DECISION".into();
                } else {
                    let previous:BTreeSet<_>=self.kernel.cache.orders.keys().cloned().collect();
                    self.kernel.feed_event(KernelEvent::OrderIntent(o.intent.clone()));
                    for order in self.kernel.cache.active_orders(None) {
                        if !order.reduce_only && !previous.contains(&order.client_order_id) {
                            self.expirations.insert(order.client_order_id,o.expires_ns);
                        }
                    }
                }
            }
            PaperInput::Cancel { client_order_id }=>self.kernel.cancel_paper_order(client_order_id,"PAPER_CANCEL"),
            PaperInput::Timer=>{},
            PaperInput::Stop=>{self.stopping=true;self.kernel.halt_paper_session("PAPER_STOP_REQUESTED");},
        }
        self.expirations.retain(|id,_|self.kernel.cache.orders.get(id).is_some_and(|o|!o.is_terminal()));
        let report=self.kernel.report(seq as usize);
        let positions=self.kernel.cache.open_positions(None);
        let active_orders=self.kernel.cache.active_orders(None);
        self.closed=self.stopping && positions.is_empty() && active_orders.is_empty();
        Ok(Receipt { seq,input_id:e.input_id.clone(),observed_ns:e.observed_ns,disposition,report,positions,active_orders,
                     entry_expirations:self.expirations.clone(),stop_requested:self.stopping,closed:self.closed,
                     outcomes:std::mem::take(&mut self.kernel.wal) })
    }
}

#[derive(Serialize)]
struct RowHashInput<'a> {
    id:&'a str,
    input:&'a str,
    observed_ns:i64,
    previous:&'a str,
    receipt:&'a str,
    seq:u64,
}

fn row_hash(previous:&str,e:&Envelope,seq:u64,payload:&str,receipt:&str)->Result<String,String> {
    let serialized=serde_json::to_string(&RowHashInput {
        id:&e.input_id,
        input:payload,
        observed_ns:e.observed_ns,
        previous,
        receipt,
        seq,
    }).map_err(|_|"Non-serializable paper state".to_string())?;
    Ok(hash_bytes(serialized.as_bytes()))
}

pub struct PaperSession {
    connection:Connection,
    _lock:File,
    runtime:Runtime,
    seq:u64,
    head:String,
    poisoned:bool,
}
impl PaperSession {
    pub fn open(path:&Path,spec:SessionSpec)->Result<Self,String> {
        spec.policy()?;
        let lock=OpenOptions::new().read(true).write(true).create(true).truncate(false)
            .open(path.with_extension("lock")).map_err(|_|"Cannot open paper session lock")?;
        lock.try_lock().map_err(|_|"Paper session lock unavailable; only one writer is allowed")?;
        let mut connection=Connection::open(path).map_err(sql)?;
        connection.busy_timeout(Duration::ZERO).map_err(sql)?;
        let application:i64=connection.query_row("PRAGMA application_id",[],|r|r.get(0)).map_err(sql)?;
        let tables:i64=connection.query_row("SELECT count(*) FROM sqlite_master WHERE type='table'",[],|r|r.get(0)).map_err(sql)?;
        if application!=APPLICATION_ID && (application!=0 || tables!=0) { return Err("Not a paper-session database".into()); }
        connection.execute_batch("PRAGMA journal_mode=WAL;PRAGMA synchronous=FULL;PRAGMA wal_autocheckpoint=1000;").map_err(sql)?;
        let integrity:String=connection.query_row("PRAGMA integrity_check",[],|r|r.get(0)).map_err(sql)?;
        if integrity!="ok" { return Err("Paper journal integrity check failed".into()); }
        let spec_json=canonical(&spec)?;let spec_hash=hash_bytes(spec_json.as_bytes());
        if tables==0 {
            let tx=connection.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql)?;
            tx.execute_batch("CREATE TABLE run(id INTEGER PRIMARY KEY CHECK(id=1),spec_json TEXT NOT NULL,spec_hash TEXT NOT NULL,last_seq INTEGER NOT NULL,last_hash TEXT NOT NULL) STRICT;
                CREATE TABLE inputs(seq INTEGER PRIMARY KEY,input_id TEXT NOT NULL UNIQUE,observed_ns INTEGER NOT NULL,payload_json TEXT NOT NULL,receipt_json TEXT NOT NULL,previous_hash TEXT NOT NULL,row_hash TEXT NOT NULL) STRICT;
                PRAGMA application_id=1145132114;PRAGMA user_version=1;").map_err(sql)?;
            tx.execute("INSERT INTO run VALUES(1,?1,?2,0,?2)",params![spec_json,spec_hash]).map_err(sql)?;
            tx.commit().map_err(sql)?;
        }
        let (stored,stored_hash,head_seq,head_hash):(String,String,u64,String)=connection.query_row(
            "SELECT spec_json,spec_hash,last_seq,last_hash FROM run WHERE id=1",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).map_err(sql)?;
        if stored!=spec_json || stored_hash!=spec_hash { return Err("Paper-session specification or executable/model/policy provenance changed".into()); }
        let mut runtime=Runtime::new(spec)?;let mut seq=0;let mut head=spec_hash;
        {
            let mut statement=connection.prepare("SELECT seq,input_id,observed_ns,payload_json,receipt_json,previous_hash,row_hash FROM inputs ORDER BY seq").map_err(sql)?;
            let mut rows=statement.query([]).map_err(sql)?;
            while let Some(row)=rows.next().map_err(sql)? {
                let n:u64=row.get(0).map_err(sql)?;let id:String=row.get(1).map_err(sql)?;let observed:i64=row.get(2).map_err(sql)?;
                let payload:String=row.get(3).map_err(sql)?;let receipt:String=row.get(4).map_err(sql)?;
                let previous:String=row.get(5).map_err(sql)?;let hash:String=row.get(6).map_err(sql)?;
                let input:PaperInput=serde_json::from_str(&payload).map_err(|_|"Invalid committed paper input")?;
                let envelope=Envelope {input_id:id,observed_ns:observed,input};
                if n!=seq+1 || previous!=head || row_hash(&head,&envelope,n,&payload,&receipt)?!=hash {
                    return Err("Paper journal hash/sequence mismatch".into());
                }
                let replayed=runtime.apply(&envelope,n)?;
                if canonical(&replayed)?!=receipt { return Err("Paper recovery output diverged; session is not resumable".into()); }
                seq=n;head=hash;
            }
        }
        if seq!=head_seq || head!=head_hash { return Err("Paper journal committed tail is missing or changed".into()); }
        Ok(Self { connection,_lock:lock,runtime,seq,head,poisoned:false })
    }

    /// Strictly read-only verification of an existing paper-session SQLite journal.
    /// Fails if the database does not exist and never creates or mutates any file.
    pub fn verify_existing(path:&Path,spec:SessionSpec)->Result<Option<Receipt>,String> {
        spec.policy()?;
        if !path.is_file() {
            return Err(format!("Paper journal database does not exist: {}", path.display()));
        }
        let connection=Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(sql)?;
        connection.busy_timeout(Duration::ZERO).map_err(sql)?;
        let application:i64=connection.query_row("PRAGMA application_id",[],|r|r.get(0)).map_err(sql)?;
        if application!=APPLICATION_ID { return Err("Not a paper-session database".into()); }
        let integrity:String=connection.query_row("PRAGMA integrity_check",[],|r|r.get(0)).map_err(sql)?;
        if integrity!="ok" { return Err("Paper journal integrity check failed".into()); }
        let spec_json=canonical(&spec)?;let spec_hash=hash_bytes(spec_json.as_bytes());
        let (stored,stored_hash,head_seq,head_hash):(String,String,u64,String)=connection.query_row(
            "SELECT spec_json,spec_hash,last_seq,last_hash FROM run WHERE id=1",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).map_err(sql)?;
        if stored!=spec_json || stored_hash!=spec_hash { return Err("Paper-session specification or executable/model/policy provenance changed".into()); }
        let mut runtime=Runtime::new(spec)?;let mut seq=0;let mut head=spec_hash;
        let mut last_receipt:Option<Receipt>=None;
        {
            let mut statement=connection.prepare("SELECT seq,input_id,observed_ns,payload_json,receipt_json,previous_hash,row_hash FROM inputs ORDER BY seq").map_err(sql)?;
            let mut rows=statement.query([]).map_err(sql)?;
            while let Some(row)=rows.next().map_err(sql)? {
                let n:u64=row.get(0).map_err(sql)?;let id:String=row.get(1).map_err(sql)?;let observed:i64=row.get(2).map_err(sql)?;
                let payload:String=row.get(3).map_err(sql)?;let receipt:String=row.get(4).map_err(sql)?;
                let previous:String=row.get(5).map_err(sql)?;let hash:String=row.get(6).map_err(sql)?;
                let input:PaperInput=serde_json::from_str(&payload).map_err(|_|"Invalid committed paper input")?;
                let envelope=Envelope {input_id:id,observed_ns:observed,input};
                if n!=seq+1 || previous!=head || row_hash(&head,&envelope,n,&payload,&receipt)?!=hash {
                    return Err("Paper journal hash/sequence mismatch".into());
                }
                let replayed=runtime.apply(&envelope,n)?;
                if canonical(&replayed)?!=receipt { return Err("Paper recovery output diverged; session is not resumable".into()); }
                seq=n;head=hash;last_receipt=Some(replayed);
            }
        }
        if seq!=head_seq || head!=head_hash { return Err("Paper journal committed tail is missing or changed".into()); }
        Ok(last_receipt)
    }

    pub fn submit(&mut self,envelope:Envelope)->Result<Submission,String> {
        if self.poisoned { return Err("Paper session is poisoned after a failed commit; reopen and recover".into()); }
        let payload=canonical(&envelope.input)?;
        let duplicate:Option<(i64,String,String,String)>=self.connection.query_row(
            "SELECT observed_ns,payload_json,receipt_json,row_hash FROM inputs WHERE input_id=?1",[&envelope.input_id],
            |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional().map_err(sql)?;
        if let Some((old_observed,old,receipt,row_hash))=duplicate {
            if old_observed!=envelope.observed_ns || old!=payload { return Err("Conflicting duplicate paper input ID".into()); }
            return Ok(Submission {duplicate:true,row_hash,receipt:serde_json::from_str(&receipt).map_err(|_|"Invalid saved receipt")?});
        }
        self.runtime.validate(&envelope)?;
        let next=self.seq+1;
        let tx=self.connection.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql)?;
        let (seq,hash):(u64,String)=tx.query_row("SELECT last_seq,last_hash FROM run WHERE id=1",[],|r|Ok((r.get(0)?,r.get(1)?))).map_err(sql)?;
        if seq!=self.seq || hash!=self.head { self.poisoned=true;return Err("Paper journal changed outside its single writer".into()); }
        self.poisoned=true; // Any failure below requires reconstruction, never continued transient state.
        let receipt=self.runtime.apply(&envelope,next)?;
        let receipt_json=canonical(&receipt)?;
        let row_hash=row_hash(&self.head,&envelope,next,&payload,&receipt_json)?;
        tx.execute("INSERT INTO inputs VALUES(?1,?2,?3,?4,?5,?6,?7)",params![next,envelope.input_id,envelope.observed_ns,payload,receipt_json,self.head,row_hash]).map_err(sql)?;
        tx.execute("UPDATE run SET last_seq=?1,last_hash=?2 WHERE id=1",params![next,row_hash]).map_err(sql)?;
        tx.commit().map_err(sql)?;
        self.seq=next;self.head=row_hash.clone();self.poisoned=false;
        Ok(Submission {duplicate:false,row_hash,receipt})
    }

    /// Opt-in offline batched commit: wraps up to `envelopes.len()` consecutive inputs
    /// in a single IMMEDIATE SQLite transaction while preserving the exact same
    /// per-row SHA-256 hash chain, idempotent duplicate detection, risk checks, and
    /// `verify_existing` compatibility as single-input `submit`.
    pub fn submit_batch(&mut self,envelopes:Vec<Envelope>)->Result<Vec<Submission>,String> {
        if self.poisoned { return Err("Paper session is poisoned after a failed commit; reopen and recover".into()); }
        if envelopes.is_empty() { return Ok(Vec::new()); }
        let tx=self.connection.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql)?;
        let (seq,hash):(u64,String)=tx.query_row("SELECT last_seq,last_hash FROM run WHERE id=1",[],|r|Ok((r.get(0)?,r.get(1)?))).map_err(sql)?;
        if seq!=self.seq || hash!=self.head { self.poisoned=true;return Err("Paper journal changed outside its single writer".into()); }
        let mut cur_seq=self.seq;
        let mut cur_head=self.head.clone();
        let mut any_inserted=false;
        let mut results=Vec::with_capacity(envelopes.len());
        {
            let mut sel_dup=tx.prepare("SELECT observed_ns,payload_json,receipt_json,row_hash FROM inputs WHERE input_id=?1").map_err(sql)?;
            let mut ins_inp=tx.prepare("INSERT INTO inputs VALUES(?1,?2,?3,?4,?5,?6,?7)").map_err(sql)?;
            let mut upd_run=tx.prepare("UPDATE run SET last_seq=?1,last_hash=?2 WHERE id=1").map_err(sql)?;
            for envelope in envelopes {
                let payload=canonical(&envelope.input)?;
                let duplicate:Option<(i64,String,String,String)>=sel_dup.query_row(
                    [&envelope.input_id],
                    |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)),
                ).optional().map_err(sql)?;
                if let Some((old_observed,old,receipt,row_hash))=duplicate {
                    if old_observed!=envelope.observed_ns || old!=payload {
                        return Err("Conflicting duplicate paper input ID".into());
                    }
                    results.push(Submission {
                        duplicate:true,
                        row_hash,
                        receipt:serde_json::from_str(&receipt).map_err(|_|"Invalid saved receipt")?,
                    });
                    continue;
                }
                self.runtime.validate(&envelope)?;
                // Any failure once runtime state mutates requires reconstruction, never continued transient state.
                self.poisoned=true;
                let next=cur_seq+1;
                let receipt=self.runtime.apply(&envelope,next)?;
                let receipt_json=canonical(&receipt)?;
                let r_hash=row_hash(&cur_head,&envelope,next,&payload,&receipt_json)?;
                ins_inp.execute(params![next,envelope.input_id,envelope.observed_ns,payload,receipt_json,cur_head,r_hash]).map_err(sql)?;
                cur_seq=next;
                cur_head=r_hash.clone();
                any_inserted=true;
                results.push(Submission {duplicate:false,row_hash:r_hash,receipt});
            }
            if any_inserted {
                upd_run.execute(params![cur_seq,&cur_head]).map_err(sql)?;
            }
        }
        tx.commit().map_err(sql)?;
        self.seq=cur_seq;
        self.head=cur_head;
        self.poisoned=false;
        Ok(results)
    }

    pub fn latest(&self)->Result<Option<Receipt>,String> {
        if self.poisoned { return Err("Uncommitted paper state cannot be reported".into()); }
        let raw:Option<String>=self.connection.query_row("SELECT receipt_json FROM inputs ORDER BY seq DESC LIMIT 1",[],|r|r.get(0)).optional().map_err(sql)?;
        raw.map(|s|serde_json::from_str(&s).map_err(|_|"Invalid saved paper receipt".into())).transpose()
    }

    pub fn status_snapshot(&mut self) -> Result<LiveSessionStatus, String> {
        if self.poisoned {
            return Err("Uncommitted paper state cannot be reported".into());
        }
        let now_ns = self.runtime.kernel.clock.now_ns();
        let trade_date = ns_to_ist_date(now_ns);
        let report = self.runtime.kernel.report(self.seq as usize);
        let positions = self.runtime.kernel.cache.open_positions(None);
        let active_orders = self.runtime.kernel.cache.active_orders(None);
        let open_fno = self.runtime.kernel.cache.open_positions(Some("index_fno"));
        let nrml_carry_verified = self.runtime.spec.allow_multi_day_nrml
            && active_orders.is_empty()
            && !open_fno.is_empty()
            && positions.len() == open_fno.len()
            && open_fno.iter().all(|p| {
                self.runtime
                    .kernel
                    .risk
                    .can_carry_position_overnight_nrml(p, &trade_date, &self.runtime.kernel.cache)
            });
        Ok(LiveSessionStatus {
            seq: self.seq,
            head_hash: self.head.clone(),
            session_id: self.runtime.spec.session_id.clone(),
            allow_multi_day_nrml: self.runtime.spec.allow_multi_day_nrml,
            last_observed_ns: now_ns,
            trade_date,
            stop_requested: self.runtime.stopping,
            closed: self.runtime.closed,
            nrml_carry_verified,
            positions,
            active_orders,
            report,
        })
    }

    pub fn checkpoint_wal(&self) -> Result<(), String> {
        if self.poisoned {
            return Err("Cannot checkpoint poisoned paper session".into());
        }
        self.connection
            .execute_batch("PRAGMA wal_checkpoint(PASSIVE);")
            .map_err(sql)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        clock::ist_ymd_hms_to_ns,
        instruments::Side,
        money::FixedPrice,
    };
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_db(tag: &str) -> PathBuf {
        let n = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "daytrader_journal_{tag}_{}_{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("session.sqlite")
    }

    fn test_spec(mode: MarketMode) -> SessionSpec {
        let policy: Value =
            serde_json::from_str(include_str!("../../../../config/policy.json")).unwrap();
        SessionSpec {
            version: 1,
            session_id: "paper-test-2026-11-25".into(),
            purpose: Purpose::SyntheticTest,
            start_ns: ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0),
            seed: 42,
            engine_sha256: hash_bytes(b"engine-v14"),
            model_sha256: hash_bytes(b"model-v14"),
            policy,
            instruments: vec![Instrument::equity_mis("ICICIBANK", "INE090A01021", false)],
            market_mode: mode,
            strategy: None,
            allow_multi_day_nrml: false,
        }
    }

    fn tick_input(ts: i64, ltp: f64, bid: f64, ask: f64, bid_qty: i64, ask_qty: i64) -> PaperInput {
        PaperInput::Tick(TickEvent {
            ts_event_ns: ts,
            instrument_id: "NSE:EQ:ICICIBANK".into(),
            ltp: FixedPrice::from_inr(ltp),
            bid: FixedPrice::from_inr(bid),
            ask: FixedPrice::from_inr(ask),
            bid_qty,
            ask_qty,
            volume: 100_000,
            oi: 0,
            iv: None,
            delta: None,
        })
    }

    fn model_order(spec: &SessionSpec, produced_ns: i64, expires_ns: i64, side: Side, qty: i64) -> PaperInput {
        PaperInput::Order(ModelOrder {
            model_sha256: spec.model_sha256.clone(),
            feature_cutoff_ns: produced_ns,
            produced_ns,
            expires_ns,
            intent: OrderIntentCommand {
                ts_ns: produced_ns,
                strategy_id: "forward_model".into(),
                instrument_id: "NSE:EQ:ICICIBANK".into(),
                side,
                qty,
                order_type: OrderType::Limit,
                limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                reduce_only: false,
                has_protective_hedge: false,
                is_emergency_flatten: false,
                basket_id: None,
                tag: "v14".into(),
            },
        })
    }

    #[test]
    fn commit_idempotent_retry_restart_recovery_and_tamper_detection() {
        let db = temp_db("recovery");
        let spec = test_spec(MarketMode::TickQuotes);
        let t1 = ist_ymd_hms_to_ns(2026, 11, 25, 10, 0, 0);
        let t2 = t1 + NS_PER_SEC;

        let mut session = PaperSession::open(&db, spec.clone()).unwrap();
        // Single-writer lock must reject a second concurrent writer.
        assert!(PaperSession::open(&db, spec.clone()).is_err());

        let env1 = Envelope {
            input_id: "tick-1".into(),
            observed_ns: t1,
            input: tick_input(t1, 100.0, 99.95, 100.05, 500, 500),
        };
        let sub1 = session.submit(env1.clone()).unwrap();
        assert!(!sub1.duplicate);
        assert_eq!(sub1.receipt.seq, 1);

        // Exact retry is idempotent and returns identical receipt & hash.
        let retry = session.submit(env1.clone()).unwrap();
        assert!(retry.duplicate);
        assert_eq!(retry.row_hash, sub1.row_hash);
        assert_eq!(retry.receipt.seq, 1);

        // Conflicting retry with same input_id but different observed_ns must fail.
        let mut bad_retry = env1;
        bad_retry.observed_ns = t1 + 1;
        assert!(session.submit(bad_retry).is_err());

        // Submit entry order, then drop & reopen to verify deterministic restart replay.
        let ord_env = Envelope {
            input_id: "ord-1".into(),
            observed_ns: t1,
            input: model_order(&spec, t1, t1 + 5 * NS_PER_SEC, Side::Buy, 10),
        };
        let sub2 = session.submit(ord_env).unwrap();
        assert_eq!(sub2.receipt.active_orders.len(), 1);
        drop(session);

        // Reopen with changed model_sha256 must fail provenance verification.
        let mut wrong_spec = spec.clone();
        wrong_spec.model_sha256 = hash_bytes(b"different-model");
        assert!(PaperSession::open(&db, wrong_spec).is_err());

        // Reopen with exact spec replays committed inputs cleanly and resumes.
        let mut resumed = PaperSession::open(&db, spec.clone()).unwrap();
        assert_eq!(resumed.latest().unwrap().unwrap().seq, 2);
        let sub3 = resumed
            .submit(Envelope {
                input_id: "tick-2".into(),
                observed_ns: t2,
                input: tick_input(t2, 100.0, 99.95, 100.05, 500, 500),
            })
            .unwrap();
        assert_eq!(sub3.receipt.positions.len(), 1);
        assert_eq!(sub3.receipt.positions[0].net_qty, 10);
        assert!(sub3.receipt.report.reconcile_clean);
        drop(resumed);

        // Tampering with committed receipt must be rejected on next open.
        let conn = Connection::open(&db).unwrap();
        conn.execute(
            "UPDATE inputs SET receipt_json = '{}' WHERE seq = 1",
            [],
        )
        .unwrap();
        drop(conn);
        assert!(PaperSession::open(&db, spec).is_err());

        let _ = std::fs::remove_dir_all(db.parent().unwrap());
    }

    #[test]
    fn timer_expires_entries_and_triggers_1512_flatten_without_inventing_fills() {
        let db = temp_db("timers");
        let spec = test_spec(MarketMode::TickQuotes);
        let mut session = PaperSession::open(&db, spec.clone()).unwrap();

        let t_quote = ist_ymd_hms_to_ns(2026, 11, 25, 10, 0, 0);
        session
            .submit(Envelope {
                input_id: "q1".into(),
                observed_ns: t_quote,
                input: tick_input(t_quote, 100.0, 99.95, 100.05, 500, 500),
            })
            .unwrap();

        // 1. Resting entry expires on Timer even with zero subsequent quotes.
        let exp_ns = t_quote + 5 * NS_PER_SEC;
        let sub_ord = session
            .submit(Envelope {
                input_id: "ord-expire".into(),
                observed_ns: t_quote,
                input: model_order(&spec, t_quote, exp_ns, Side::Buy, 5),
            })
            .unwrap();
        assert_eq!(sub_ord.receipt.active_orders.len(), 1);

        let sub_timer = session
            .submit(Envelope {
                input_id: "timer-expire".into(),
                observed_ns: exp_ns,
                input: PaperInput::Timer,
            })
            .unwrap();
        assert!(sub_timer.receipt.active_orders.is_empty());
        assert!(sub_timer.receipt.positions.is_empty());

        // 2. Open a real filled position, then stop all quotes before 15:12 IST.
        let t_open = ist_ymd_hms_to_ns(2026, 11, 25, 14, 50, 0);
        session
            .submit(Envelope {
                input_id: "q2".into(),
                observed_ns: t_open,
                input: tick_input(t_open, 100.0, 99.95, 100.05, 500, 500),
            })
            .unwrap();
        session
            .submit(Envelope {
                input_id: "ord-fill".into(),
                observed_ns: t_open,
                input: model_order(&spec, t_open, t_open + 10 * NS_PER_SEC, Side::Buy, 10),
            })
            .unwrap();
        let sub_filled = session
            .submit(Envelope {
                input_id: "q3".into(),
                observed_ns: t_open + NS_PER_SEC,
                input: tick_input(t_open + NS_PER_SEC, 100.0, 99.95, 100.05, 500, 500),
            })
            .unwrap();
        assert_eq!(sub_filled.receipt.positions[0].net_qty, 10);

        // Quotes stop. Timer at 15:12:00 IST must place an emergency flatten order without inventing a fill.
        let t_flat = ist_ymd_hms_to_ns(2026, 11, 25, 15, 12, 0);
        let sub_flat_timer = session
            .submit(Envelope {
                input_id: "timer-1512".into(),
                observed_ns: t_flat,
                input: PaperInput::Timer,
            })
            .unwrap();
        assert_eq!(sub_flat_timer.receipt.positions.len(), 1);
        assert_eq!(sub_flat_timer.receipt.positions[0].net_qty, 10);
        assert_eq!(sub_flat_timer.receipt.active_orders.len(), 1);
        assert!(sub_flat_timer.receipt.active_orders[0].is_emergency_flatten);
        assert!(sub_flat_timer.receipt.report.reconcile_clean);

        // Zero-depth tick at 15:12:01 still must NOT fill.
        let sub_zero = session
            .submit(Envelope {
                input_id: "q-zero-depth".into(),
                observed_ns: t_flat + NS_PER_SEC,
                input: tick_input(t_flat + NS_PER_SEC, 100.0, 99.95, 100.05, 0, 0),
            })
            .unwrap();
        assert_eq!(sub_zero.receipt.positions[0].net_qty, 10);

        // Once real bid depth resumes, the flatten order fills cleanly to flat.
        let sub_resume = session
            .submit(Envelope {
                input_id: "q-resume".into(),
                observed_ns: t_flat + 2 * NS_PER_SEC,
                input: tick_input(t_flat + 2 * NS_PER_SEC, 100.0, 99.95, 100.05, 500, 500),
            })
            .unwrap();
        assert!(sub_resume.receipt.positions.is_empty());
        assert!(sub_resume.receipt.active_orders.is_empty());
        assert!(sub_resume.receipt.report.reconcile_clean);

        // Stop closes the session once flat and blocks further non-duplicate inputs.
        let sub_stop = session
            .submit(Envelope {
                input_id: "stop-1".into(),
                observed_ns: t_flat + 3 * NS_PER_SEC,
                input: PaperInput::Stop,
            })
            .unwrap();
        assert!(sub_stop.receipt.closed);
        assert!(session
            .submit(Envelope {
                input_id: "after-stop".into(),
                observed_ns: t_flat + 4 * NS_PER_SEC,
                input: PaperInput::Timer,
            })
            .is_err());

        let _ = std::fs::remove_dir_all(db.parent().unwrap());
    }

    #[test]
    fn rejects_forged_emergency_flatten_and_invalid_model_provenance() {
        let db = temp_db("guards");
        let spec = test_spec(MarketMode::TickQuotes);
        let mut session = PaperSession::open(&db, spec.clone()).unwrap();
        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 10, 0, 0);
        session
            .submit(Envelope {
                input_id: "q1".into(),
                observed_ns: t0,
                input: tick_input(t0, 100.0, 99.95, 100.05, 500, 500),
            })
            .unwrap();

        let PaperInput::Order(mut forged) = model_order(&spec, t0, t0 + 5 * NS_PER_SEC, Side::Buy, 5)
        else {
            unreachable!()
        };
        forged.intent.is_emergency_flatten = true;
        let sub = session
            .submit(Envelope {
                input_id: "forged-1".into(),
                observed_ns: t0,
                input: PaperInput::Order(forged),
            })
            .unwrap();
        assert_eq!(sub.receipt.disposition, "INVALID_OR_FUTURE_MODEL_DECISION");
        assert!(sub.receipt.active_orders.is_empty());

        let _ = std::fs::remove_dir_all(db.parent().unwrap());
    }

    #[test]
    fn durable_wal_crash_and_restart_mid_iron_condor_is_deterministic_with_zero_duplicates() {
        use crate::events::OptionStrikeQuote;
        use crate::greeks::black76_greeks;
        use crate::instruments::{Exchange, OptionRight};
        use crate::money::RoundDir;

        let db = temp_db("condor_crash_restart");
        let expiry = "2026-11-26";
        let mut instruments = Vec::new();
        for i in -8..=8 {
            let k = 25500.0 + (i as f64) * 50.0;
            instruments.push(Instrument::index_option(
                "NIFTY",
                expiry,
                k,
                OptionRight::Ce,
                65,
                1755,
                Exchange::Nfo,
            ));
            instruments.push(Instrument::index_option(
                "NIFTY",
                expiry,
                k,
                OptionRight::Pe,
                65,
                1755,
                Exchange::Nfo,
            ));
        }
        let cfg = NiftyVrpConfig {
            short_offset_points: 100.0,
            wing_width_points: 200.0,
            prior_close_spot: Some(25500.0),
            trailing_rv_pct: Some(9.5),
            min_vrp_vol_pts: 3.0,
            min_net_credit_inr_per_qty: 10.0,
            ..NiftyVrpConfig::default()
        };
        let policy: Value =
            serde_json::from_str(include_str!("../../../../config/policy.json")).unwrap();
        let spec = SessionSpec {
            version: 1,
            session_id: "condor-crash-2026-11-25".into(),
            purpose: Purpose::SyntheticTest,
            start_ns: ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0),
            seed: 42,
            engine_sha256: hash_bytes(b"engine-vrp-v1"),
            model_sha256: hash_bytes(b"vrp-condor-v1"),
            policy,
            instruments,
            market_mode: MarketMode::TickQuotes,
            strategy: Some(SessionStrategySpec::NiftyVrpIronCondor(cfg)),
            allow_multi_day_nrml: false,
        };

        let make_wave = |prefix: &str, ts_ns: i64, spot: f64, tte_days: f64, iv_dec: f64| -> Vec<Envelope> {
            let tte = (tte_days / 365.0).max(0.0005);
            let tick_sz = FixedPrice::from_inr(0.05);
            let mut envs = Vec::new();
            let mut rows = Vec::new();
            for i in -8..=8 {
                let strike = 25500.0 + (i as f64) * 50.0;
                let skew = iv_dec + 0.35 * ((strike - spot).abs() / spot);
                let cg = black76_greeks(spot, strike, tte, skew, OptionRight::Ce, 0.065);
                let pg = black76_greeks(spot, strike, tte, skew, OptionRight::Pe, 0.065);
                let cid = format!("NFO:OPT:NIFTY:{expiry}:{}:CE", strike as i64);
                let pid = format!("NFO:OPT:NIFTY:{expiry}:{}:PE", strike as i64);
                for (tag, iid, g) in [("ce", &cid, cg), ("pe", &pid, pg)] {
                    let ltp = FixedPrice::from_inr(g.price.max(2.0))
                        .round_to_tick(tick_sz, RoundDir::Nearest);
                    let half_sp = FixedPrice::from_inr((ltp.to_inr() * 0.004).max(0.15))
                        .round_to_tick(tick_sz, RoundDir::Up);
                    envs.push(Envelope {
                        input_id: format!("{prefix}-{}-{tag}", strike as i64),
                        observed_ns: ts_ns,
                        input: PaperInput::Tick(TickEvent {
                            ts_event_ns: ts_ns,
                            instrument_id: iid.clone(),
                            ltp,
                            bid: FixedPrice((ltp.0 - half_sp.0).max(500))
                                .round_to_tick(tick_sz, RoundDir::Down),
                            ask: FixedPrice(ltp.0 + half_sp.0).round_to_tick(tick_sz, RoundDir::Up),
                            bid_qty: 650,
                            ask_qty: 650,
                            volume: 100_000,
                            oi: 1_500_000,
                            iv: Some(skew * 100.0),
                            delta: Some(g.delta),
                        }),
                    });
                }
                rows.push(OptionStrikeQuote {
                    strike: FixedPrice::from_inr(strike),
                    call_id: Some(cid),
                    put_id: Some(pid),
                    call_ltp: FixedPrice::from_inr(cg.price.max(2.0))
                        .round_to_tick(tick_sz, RoundDir::Nearest),
                    put_ltp: FixedPrice::from_inr(pg.price.max(2.0))
                        .round_to_tick(tick_sz, RoundDir::Nearest),
                    call_iv: skew * 100.0,
                    put_iv: skew * 100.0,
                    call_delta: cg.delta,
                    put_delta: pg.delta,
                });
            }
            envs.push(Envelope {
                input_id: format!("{prefix}-chain"),
                observed_ns: ts_ns,
                input: PaperInput::OptionChain(OptionChainSnapshotEvent {
                    ts_event_ns: ts_ns,
                    underlying: "NIFTY".into(),
                    expiry: expiry.into(),
                    spot_price: FixedPrice::from_inr(spot),
                    strikes: rows,
                }),
            });
            envs
        };

        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 9, 30, 0);
        let w0 = make_wave("w0", t0, 25500.0, 0.25, 0.16);
        let w1 = make_wave("w1", t0 + NS_PER_SEC, 25500.0, 0.25, 0.16);
        let w2 = make_wave("w2", t0 + 2 * NS_PER_SEC, 25500.0, 0.25, 0.16);
        let t_exit = ist_ymd_hms_to_ns(2026, 11, 25, 13, 0, 0);
        let w3 = make_wave("w3", t_exit, 25500.0, 0.08, 0.095);
        let w4 = make_wave("w4", t_exit + NS_PER_SEC, 25500.0, 0.08, 0.095);
        let w5 = make_wave("w5", t_exit + 2 * NS_PER_SEC, 25500.0, 0.08, 0.095);

        // Phase 1: enter wings, SIMULATE CRASH right after BUY wings fill & SELL shorts are resting!
        let mut session = PaperSession::open(&db, spec.clone()).unwrap();
        for env in w0.iter().chain(w1.iter()) {
            session.submit(env.clone()).unwrap();
        }
        let pre_crash_1 = session.latest().unwrap().unwrap();
        assert_eq!(pre_crash_1.positions.len(), 2); // 2 BUY wings filled
        assert_eq!(pre_crash_1.active_orders.len(), 2); // 2 SELL shorts resting
        drop(session); // CRASH #1

        // Recover from crash #1, idempotently re-submit last envelope (must be duplicate=true, 0 extra orders)
        let mut session = PaperSession::open(&db, spec.clone()).unwrap();
        let post_crash_1 = session.latest().unwrap().unwrap();
        assert_eq!(canonical(&pre_crash_1).unwrap(), canonical(&post_crash_1).unwrap());
        let dup = session.submit(w1.last().unwrap().clone()).unwrap();
        assert!(dup.duplicate);

        // Fill shorts so full 4-leg condor is active, then SIMULATE CRASH #2 mid-condor!
        for env in &w2 {
            session.submit(env.clone()).unwrap();
        }
        let pre_crash_2 = session.latest().unwrap().unwrap();
        assert_eq!(pre_crash_2.positions.len(), 4);
        assert_eq!(pre_crash_2.report.orders_total, 4);
        drop(session); // CRASH #2

        // Recover from crash #2 and finish profit-target exit to 100% flat + Stop!
        let mut session = PaperSession::open(&db, spec.clone()).unwrap();
        let post_crash_2 = session.latest().unwrap().unwrap();
        assert_eq!(canonical(&pre_crash_2).unwrap(), canonical(&post_crash_2).unwrap());
        for env in w3.iter().chain(w4.iter()).chain(w5.iter()) {
            session.submit(env.clone()).unwrap();
        }
        let stop_sub = session
            .submit(Envelope {
                input_id: "stop-final".into(),
                observed_ns: t_exit + 3 * NS_PER_SEC,
                input: PaperInput::Stop,
            })
            .unwrap();
        assert!(stop_sub.receipt.closed);
        assert!(stop_sub.receipt.positions.is_empty());
        assert!(stop_sub.receipt.active_orders.is_empty());
        assert_eq!(stop_sub.receipt.report.orders_total, 8); // Zero duplicate orders!
        assert_eq!(stop_sub.receipt.report.fills_total, 8);
        assert!(stop_sub.receipt.report.reconcile_clean);
        assert!(stop_sub.receipt.report.books["index_fno"].net_pnl > 0.0);
        drop(session);

        // Final full restart verification from scratch
        let verified = PaperSession::open(&db, spec).unwrap().latest().unwrap().unwrap();
        assert_eq!(canonical(&stop_sub.receipt).unwrap(), canonical(&verified).unwrap());
        let _ = std::fs::remove_dir_all(db.parent().unwrap());
    }

    #[test]
    fn offline_submit_batch_matches_single_submit_bit_for_bit_with_restart_and_duplicates() {
        let db_single = temp_db("batch_single");
        let db_batch = temp_db("batch_multi");
        let spec = test_spec(MarketMode::TickQuotes);
        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 10, 0, 0);

        // Verify row_hash optimization matches legacy canonical(json!(...)) byte-for-byte.
        let sample_env = Envelope {
            input_id: "q1".into(),
            observed_ns: t0,
            input: tick_input(t0, 100.0, 99.95, 100.05, 500, 500),
        };
        let sample_payload = canonical(&sample_env.input).unwrap();
        let legacy_hash = hash_bytes(
            canonical(&serde_json::json!({
                "previous": "abc",
                "seq": 1u64,
                "id": sample_env.input_id,
                "observed_ns": sample_env.observed_ns,
                "input": sample_payload,
                "receipt": "{}"
            }))
            .unwrap()
            .as_bytes(),
        );
        assert_eq!(
            row_hash("abc", &sample_env, 1, &sample_payload, "{}").unwrap(),
            legacy_hash
        );

        let envs = vec![
            sample_env,
            Envelope {
                input_id: "ord-1".into(),
                observed_ns: t0,
                input: model_order(&spec, t0, t0 + 10 * NS_PER_SEC, Side::Buy, 10),
            },
            Envelope {
                input_id: "q2".into(),
                observed_ns: t0 + NS_PER_SEC,
                input: tick_input(t0 + NS_PER_SEC, 100.0, 99.95, 100.05, 500, 500),
            },
            Envelope {
                input_id: "timer-1512".into(),
                observed_ns: ist_ymd_hms_to_ns(2026, 11, 25, 15, 12, 0),
                input: PaperInput::Timer,
            },
            Envelope {
                input_id: "q3".into(),
                observed_ns: ist_ymd_hms_to_ns(2026, 11, 25, 15, 12, 1),
                input: tick_input(
                    ist_ymd_hms_to_ns(2026, 11, 25, 15, 12, 1),
                    100.5,
                    100.45,
                    100.55,
                    500,
                    500,
                ),
            },
            Envelope {
                input_id: "stop-1".into(),
                observed_ns: ist_ymd_hms_to_ns(2026, 11, 25, 15, 12, 2),
                input: PaperInput::Stop,
            },
        ];

        // 1. Single-event reference run
        let mut s_single = PaperSession::open(&db_single, spec.clone()).unwrap();
        let mut single_hashes = Vec::new();
        for e in &envs {
            let sub = s_single.submit(e.clone()).unwrap();
            assert!(!sub.duplicate);
            single_hashes.push(sub.row_hash);
        }
        drop(s_single);

        // 2. Batched run split across a crash-restart boundary WITH an overlapping duplicate + intra-batch duplicate
        let mut s_batch_1 = PaperSession::open(&db_batch, spec.clone()).unwrap();
        let p1 = s_batch_1.submit_batch(envs[..3].to_vec()).unwrap();
        assert_eq!(p1.len(), 3);
        assert!(p1.iter().all(|s| !s.duplicate));
        drop(s_batch_1);

        // Reopen (crash recovery) and submit overlapping duplicate (index 2) + rest + intra-batch duplicate (index 3)
        let mut s_batch_2 = PaperSession::open(&db_batch, spec.clone()).unwrap();
        let mut phase2_input = vec![envs[2].clone()]; // cross-restart duplicate
        phase2_input.push(envs[3].clone());
        phase2_input.push(envs[3].clone()); // intra-batch duplicate
        phase2_input.extend_from_slice(&envs[4..]);
        let p2 = s_batch_2.submit_batch(phase2_input).unwrap();
        assert!(p2[0].duplicate);
        assert!(!p2[1].duplicate);
        assert!(p2[2].duplicate);
        assert_eq!(p2[1].row_hash, p2[2].row_hash);
        assert!(!p2[3].duplicate);
        assert!(!p2[4].duplicate);
        drop(s_batch_2);

        // Compare final verified receipts and every single row_hash between single and batched DBs!
        let v_single = PaperSession::verify_existing(&db_single, spec.clone())
            .unwrap()
            .unwrap();
        let v_batch = PaperSession::verify_existing(&db_batch, spec)
            .unwrap()
            .unwrap();
        assert_eq!(canonical(&v_single).unwrap(), canonical(&v_batch).unwrap());

        let conn_b = Connection::open(&db_batch).unwrap();
        let mut stmt = conn_b
            .prepare("SELECT row_hash FROM inputs ORDER BY seq")
            .unwrap();
        let batch_hashes: Vec<String> = stmt
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(single_hashes, batch_hashes);

        let _ = std::fs::remove_dir_all(db_single.parent().unwrap());
        let _ = std::fs::remove_dir_all(db_batch.parent().unwrap());
    }

    #[test]
    fn offline_submit_batch_conflicting_duplicate_after_valid_row_rolls_back_atomically() {
        let db = temp_db("batch_conflict_rollback");
        let spec = test_spec(MarketMode::TickQuotes);
        let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 10, 0, 0);

        let e1 = Envelope {
            input_id: "q1".into(),
            observed_ns: t0,
            input: tick_input(t0, 100.0, 99.95, 100.05, 500, 500),
        };
        let e2_valid = Envelope {
            input_id: "q2".into(),
            observed_ns: t0 + NS_PER_SEC,
            input: tick_input(t0 + NS_PER_SEC, 100.2, 100.15, 100.25, 500, 500),
        };
        // Same input_id as e1, different payload -> MUST conflict and roll back e2_valid too!
        let e1_conflict = Envelope {
            input_id: "q1".into(),
            observed_ns: t0,
            input: tick_input(t0, 105.0, 104.95, 105.05, 500, 500),
        };

        let mut s1 = PaperSession::open(&db, spec.clone()).unwrap();
        let sub1 = s1.submit(e1.clone()).unwrap();
        assert!(!sub1.duplicate);

        let err = match s1.submit_batch(vec![e2_valid.clone(), e1_conflict]) {
            Ok(_) => panic!("conflicting duplicate inside batch must fail"),
            Err(e) => e,
        };
        assert!(err.contains("Conflicting duplicate"), "unexpected err: {err}");
        // Session must be poisoned after partial/rolled-back batch failure
        assert!(s1.submit(e2_valid.clone()).is_err());
        drop(s1);

        // Database must contain ONLY e1 (seq=1), zero partial traces of e2_valid, and verify cleanly
        let verified_before = PaperSession::verify_existing(&db, spec.clone())
            .unwrap()
            .unwrap();
        assert_eq!(verified_before.seq, 1);
        assert_eq!(verified_before.input_id, "q1");

        // Reopen recovers cleanly and accepts e2_valid as seq=2
        let mut s2 = PaperSession::open(&db, spec.clone()).unwrap();
        let sub2 = s2.submit_batch(vec![e2_valid.clone()]).unwrap();
        assert_eq!(sub2.len(), 1);
        assert!(!sub2[0].duplicate);
        assert_eq!(sub2[0].receipt.seq, 2);

        // Simulate crash AFTER commit BEFORE caller receives ack: drop session and re-submit same batch
        let expected_hash = sub2[0].row_hash.clone();
        drop(s2);
        let mut s3 = PaperSession::open(&db, spec.clone()).unwrap();
        let retry = s3.submit_batch(vec![e1, e2_valid]).unwrap();
        assert_eq!(retry.len(), 2);
        assert!(retry[0].duplicate);
        assert!(retry[1].duplicate);
        assert_eq!(retry[1].row_hash, expected_hash);
        drop(s3);

        let verified_after = PaperSession::verify_existing(&db, spec).unwrap().unwrap();
        assert_eq!(verified_after.seq, 2);
        let _ = std::fs::remove_dir_all(db.parent().unwrap());
    }

}
