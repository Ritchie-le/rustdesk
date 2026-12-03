//! Authenticated optional v2 relay upgrade. Before Commit, every failure keeps
//! the old session. After Commit, failures close the session; input is never
//! replayed on another path. The normal session close releases held input.
mod adapter;
mod clock;
mod network;
mod relay_socket;
mod session;
mod wire;

use base::message_proto::{message,misc,Message,Misc,RealtimeUpgrade};
use hbb_common::{anyhow::{anyhow,bail}, bytes::Bytes,config::Config,log,protobuf::Message as _,tokio::{self,sync::oneshot,task::JoinHandle},ResultType,Stream};
use serde_derive::{Deserialize,Serialize};
use std::{collections::{HashMap,VecDeque},net::SocketAddr,sync::{Arc,Mutex,OnceLock,Weak},time::{Duration,Instant}};

pub(crate) struct RelayRoute {server:String,credential:String,retire:Mutex<Option<Box<dyn Fn()+Send+Sync>>>}
impl RelayRoute {pub fn retire(&self){let callback=self.retire.lock().unwrap().take();if let Some(callback)=callback{callback();}}}
type Routes=Mutex<HashMap<SocketAddr,Weak<RelayRoute>>>;
static ROUTES:OnceLock<Routes>=OnceLock::new();
pub(crate) fn register_route(address:SocketAddr,server:&str,credential:&str,retire:impl Fn()+Send+Sync+'static)->Arc<RelayRoute>{
    let route=Arc::new(RelayRoute{server:server.to_owned(),credential:credential.to_owned(),retire:Mutex::new(Some(Box::new(retire)))});
    let mut routes=ROUTES.get_or_init(||Mutex::new(HashMap::new())).lock().unwrap();routes.retain(|_,value|value.strong_count()>0);routes.insert(address,Arc::downgrade(&route));route
}
fn route_for(stream:&Stream)->Option<Arc<RelayRoute>>{ROUTES.get()?.lock().unwrap().get(&stream.local_addr())?.upgrade()}
pub(crate) fn enabled()->bool{Config::get_option("enable-realtime-quic")=="Y"&&!crate::common::is_udp_disabled()&&crate::kcp_stream::udp_relay_gate().0&&!crate::common::is_privacy_proxy()}
pub(crate) fn eligible(stream:&Stream)->bool{enabled()&&stream.is_secured()&&route_for(stream).is_some()}
const SIGNAL_MAX:usize=16*1024;
#[derive(Debug,Clone,Serialize,Deserialize)]
#[serde(tag="phase",deny_unknown_fields)]
pub(crate) enum Signal{
    Offer{id:String,certificate:Vec<u8>,fingerprint:[u8;32]},
    Answer{id:String,certificate:Vec<u8>,fingerprint:[u8;32]},
    Ready{id:String},Prepare{id:String},BarrierReady{id:String},Commit{id:String},Committed{id:String},Confirm{id:String},Final{id:String},Abort{id:String},
}
impl Signal{
    fn id(&self)->&str{match self{Self::Offer{id,..}|Self::Answer{id,..}|Self::Ready{id}|Self::Prepare{id}|Self::BarrierReady{id}|Self::Commit{id}|Self::Committed{id}|Self::Confirm{id}|Self::Final{id}|Self::Abort{id}=>id}}
    pub(super) fn is_final(&self,id:&str)->bool{matches!(self,Self::Final{id:peer}if peer==id)}
}
pub(crate) fn decode(bytes:&[u8])->Option<Signal>{if bytes.len()>SIGNAL_MAX{return None;}serde_json::from_slice(bytes).ok()}
fn encode(signal:&Signal)->ResultType<Message>{
    let bytes=serde_json::to_vec(signal)?;if bytes.len()>SIGNAL_MAX{bail!("realtime negotiation limit");}
    let mut body=RealtimeUpgrade::new();body.content=bytes.into();let mut misc=Misc::new();misc.set_realtime_upgrade(body);let mut message=Message::new();message.set_misc(misc);Ok(message)
}
pub(super) fn signal_from_message(bytes:&Bytes)->ResultType<Option<Signal>>{
    let message=Message::parse_from_tokio_bytes(bytes)?;
    if let Some(message::Union::Misc(misc))=message.union{
        if let Some(misc::Union::RealtimeUpgrade(body))=misc.union{return decode(&body.content).map(Some).ok_or_else(||anyhow!("invalid old-path realtime signal"));}
    }Ok(None)
}
async fn send(stream:&mut Stream,signal:&Signal)->ResultType<()>{stream.send_ctrl(&encode(signal)?).await}
#[derive(Debug,Clone,Copy,PartialEq,Eq)]
enum Phase{Offered,Connecting,Prepared,PrepareSent,BarrierReady,CommitSent,CommittedSent,Active,Aborted}
impl Phase{fn committed(self)->bool{matches!(self,Self::CommitSent|Self::CommittedSent|Self::Active)}}
pub(crate) struct Upgrader{
    id:String,role:u8,route:Arc<RelayRoute>,identity:Option<Arc<network::Identity>>,phase:Phase,at:Instant,
    peer_ready:bool,prepare_received:bool,ready:Option<session::Ready>,session:Option<session::Session>,
    receiver:Option<oneshot::Receiver<Result<session::Ready,String>>>,task:Option<JoinHandle<()>>,outbox:VecDeque<Signal>,initial_rate:u32,
}
impl Drop for Upgrader{fn drop(&mut self){if let Some(task)=self.task.take(){task.abort();}}}
impl Upgrader{
    pub fn controller(stream:&Stream)->ResultType<Option<Self>>{
        if !eligible(stream){return Ok(None);}let route=route_for(stream).ok_or_else(||anyhow!("realtime route disappeared"))?;
        let identity=Arc::new(network::Identity::new()?);let id=uuid::Uuid::new_v4().to_string();let mut outbox=VecDeque::new();
        outbox.push_back(Signal::Offer{id:id.clone(),certificate:identity.certificate.clone(),fingerprint:identity.fingerprint()});
        Ok(Some(Self::new(id,0,route,identity,Phase::Offered,outbox,stream)))
    }
    pub fn controlled(stream:&Stream,signal:Signal)->ResultType<Option<Self>>{
        if !eligible(stream){return Ok(None);}let Signal::Offer{id,certificate,fingerprint}=signal else{return Ok(None);};
        if uuid::Uuid::parse_str(&id).is_err()||certificate.is_empty()||certificate.len()>4096{return Ok(None);}
        let route=route_for(stream).ok_or_else(||anyhow!("realtime route disappeared"))?;
        let identity=Arc::new(network::Identity::new()?);let mut outbox=VecDeque::new();
        outbox.push_back(Signal::Answer{id:id.clone(),certificate:identity.certificate.clone(),fingerprint:identity.fingerprint()});
        let mut result=Self::new(id,1,route,identity,Phase::Connecting,outbox,stream);result.launch(certificate,fingerprint)?;Ok(Some(result))
    }
    fn new(id:String,role:u8,route:Arc<RelayRoute>,identity:Arc<network::Identity>,phase:Phase,outbox:VecDeque<Signal>,stream:&Stream)->Self{
        let initial_rate=stream.send_queue_snapshot().map_or(512_000,|queue|queue.delivery_bytes_per_second.max(16_000));
        Self{id,role,route,identity:Some(identity),phase,at:Instant::now(),peer_ready:false,prepare_received:false,ready:None,session:None,receiver:None,task:None,outbox,initial_rate}
    }
    fn launch(&mut self,certificate:Vec<u8>,fingerprint:[u8;32])->ResultType<()>{
        if self.task.is_some(){bail!("duplicate realtime connection task");}
        let identity=self.identity.as_ref().ok_or_else(||anyhow!("realtime identity absent"))?.clone();
        let tag=if self.role==0{session::binding(&self.id,&identity.certificate,&certificate)}else{session::binding(&self.id,&certificate,&identity.certificate)};
        let route=self.route.clone();let id=self.id.clone();let role=self.role;let rate=self.initial_rate;let(tx,rx)=oneshot::channel();
        self.receiver=Some(rx);self.phase=Phase::Connecting;self.at=Instant::now();
        self.task=Some(tokio::spawn(async move{
            let future=async{
                let connection=network::connect(identity,certificate,fingerprint,route.server.clone(),route.credential.clone(),id,role).await?;
                session::start(connection,role,tag,rate,route).await
            };
            let result=match tokio::time::timeout(Duration::from_secs(5),future).await{Ok(Ok(ready))=>Ok(ready),Ok(Err(error))=>Err(error.to_string()),Err(_)=>Err("realtime setup timeout".to_owned())};
            let _=tx.send(result);
        }));Ok(())
    }
    pub fn active(&self)->bool{self.phase==Phase::Active}
    pub fn participating(&self)->bool{self.phase!=Phase::Aborted}
    fn transition(&mut self,phase:Phase){self.phase=phase;self.at=Instant::now();}
    fn abort(&mut self){
        if let Some(task)=self.task.take(){task.abort();}self.receiver=None;self.ready=None;self.identity=None;
        self.outbox.clear();self.outbox.push_back(Signal::Abort{id:self.id.clone()});self.transition(Phase::Aborted);
    }
    async fn fail(&mut self,stream:&mut Stream,reason:&str)->ResultType<()>{
        if self.phase.committed(){bail!("realtime post-commit failure: {reason}");}
        log::info!("QUIC_REALTIME_FALLBACK role={} reason={}",self.role,reason);self.abort();self.flush(stream).await
    }
    async fn flush(&mut self,stream:&mut Stream)->ResultType<()>{while let Some(signal)=self.outbox.pop_front(){send(stream,&signal).await?;}Ok(())}
    pub async fn poll(&mut self,stream:&mut Stream)->ResultType<()>{
        if !enabled()&&self.phase!=Phase::Aborted{return self.fail(stream,"UDP or realtime disabled").await;}
        let result=if let Some(receiver)=self.receiver.as_mut(){match receiver.try_recv(){Ok(result)=>Some(result),Err(oneshot::error::TryRecvError::Empty)=>None,Err(oneshot::error::TryRecvError::Closed)=>Some(Err("setup task closed".to_owned()))}}else{None};
        if let Some(result)=result{
            self.receiver=None;self.task.take();self.identity=None;
            match result{Ok(ready)=>{self.ready=Some(ready);self.transition(Phase::Prepared);self.outbox.push_back(Signal::Ready{id:self.id.clone()});},Err(error)=>return self.fail(stream,&error).await}
        }
        if self.phase==Phase::Active{
            let session=self.session.as_ref().ok_or_else(||anyhow!("active realtime session absent"))?;
            if !session.healthy(){bail!("realtime transport lost after commit");}
            if !session.confirmed()&&self.at.elapsed()>Duration::from_secs(6){bail!("realtime activation confirmation timeout");}
        }else if self.phase!=Phase::Aborted&&self.at.elapsed()>Duration::from_secs(6){return self.fail(stream,"barrier timeout").await;}
        if self.ready.as_ref().map_or(false,|ready|!ready.session.healthy()){return self.fail(stream,"prepared transport lost").await;}
        self.flush(stream).await?;
        if self.phase==Phase::Prepared&&self.peer_ready{
            if self.role==0{self.transition(Phase::PrepareSent);send(stream,&Signal::Prepare{id:self.id.clone()}).await?;}
            else if self.prepare_received{self.transition(Phase::BarrierReady);send(stream,&Signal::BarrierReady{id:self.id.clone()}).await?;}
        }Ok(())
    }
    pub async fn signal(&mut self,stream:&mut Stream,signal:Signal)->ResultType<()>{
        if signal.id()!=self.id||self.phase==Phase::Aborted{return Ok(());}
        match signal{
            Signal::Answer{certificate,fingerprint,..}if self.role==0&&self.phase==Phase::Offered=>{self.launch(certificate,fingerprint)?;}
            Signal::Ready{..}if matches!(self.phase,Phase::Connecting|Phase::Prepared|Phase::PrepareSent)=>{self.peer_ready=true;}
            Signal::Prepare{..}if self.role==1&&matches!(self.phase,Phase::Connecting|Phase::Prepared)=>{self.prepare_received=true;}
            Signal::BarrierReady{..}if self.role==0&&self.phase==Phase::PrepareSent=>{
                self.transition(Phase::CommitSent);send(stream,&Signal::Commit{id:self.id.clone()}).await?;
            }
            Signal::Commit{..}if self.role==1&&self.phase==Phase::BarrierReady=>{
                self.transition(Phase::CommittedSent);send(stream,&Signal::Committed{id:self.id.clone()}).await?;
            }
            Signal::Committed{..}if self.role==0&&self.phase==Phase::CommitSent=>{
                // No application write can interleave between Confirm and the
                // stream replacement in this same session handler invocation.
                send(stream,&Signal::Confirm{id:self.id.clone()}).await?;self.adopt(stream,true)?;
            }
            Signal::Confirm{..}if self.role==1&&self.phase==Phase::CommittedSent=>{
                // Last old-path application boundary. The controller drains all
                // preceding data before its new receiver gate opens.
                send(stream,&Signal::Final{id:self.id.clone()}).await?;self.adopt(stream,false)?;
            }
            Signal::Abort{..}=>{return self.fail(stream,"peer aborted").await;}
            _=>return self.fail(stream,"invalid barrier transition").await,
        }self.poll(stream).await
    }
    fn adopt(&mut self,stream:&mut Stream,drain:bool)->ResultType<()>{
        let ready=self.ready.take().ok_or_else(||anyhow!("commit without prepared transport"))?;
        let mut session=ready.session;let old=std::mem::replace(stream,ready.stream);session.activate()?;
        if drain{session.drain_old(old,self.id.clone())?;}else{session.release_old_tail();drop(old);}
        self.session=Some(session);self.transition(Phase::Active);
        log::info!("QUIC_REALTIME_ACTIVE role={} transport=Relay/QUIC",self.role);Ok(())
    }
}

#[cfg(test)]mod tests{
    use super::*;
    #[test]fn signal_envelope_rejects_oversized_and_unknown_fields(){assert!(decode(&vec![0;SIGNAL_MAX+1]).is_none());assert!(decode(br#"{"phase":"Ready","id":"x","extra":true}"#).is_none());}
    #[test]fn only_commit_and_later_forbid_old_path_fallback(){for phase in [Phase::Offered,Phase::Connecting,Phase::Prepared,Phase::PrepareSent,Phase::BarrierReady,Phase::Aborted]{assert!(!phase.committed());}for phase in [Phase::CommitSent,Phase::CommittedSent,Phase::Active]{assert!(phase.committed());}}
    #[test]fn final_barrier_is_bound_to_its_session(){let signal=Signal::Final{id:"one".to_owned()};assert!(signal.is_final("one"));assert!(!signal.is_final("two"));}
}
