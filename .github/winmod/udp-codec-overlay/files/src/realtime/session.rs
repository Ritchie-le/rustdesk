use super::{adapter::{self, Incoming, Lane, Lease, Meter, Outgoing, Pipe, Ports, MAX_MESSAGE}, network::Connected, wire::{self, FrameEnvelope, FrameId, Reassembler, Recovery, FRAGMENT, MAX_FRAME}};
use base::message_proto::{Message, Misc};
use hbb_common::{anyhow::{anyhow, bail}, bytes::Bytes, bytes_codec::{BytesCodec, SendQueueProbe, SendQueueSnapshot}, log, protobuf::Message as _, tcp::{DynTcpStream, FramedStream}, tokio::{self, sync::mpsc, task::JoinHandle}, tokio_util::codec::Framed, ResultType, Stream};
use sha2::{Digest,Sha256};
use std::{collections::{BTreeMap,BTreeSet,HashMap,VecDeque}, sync::{Arc,Mutex,atomic::{AtomicBool,AtomicU32,Ordering}}, time::{Duration,Instant}};

const APP:u8=0;const NACK:u8=1;const REFRESH:u8=2;const ACTIVATED:u8=3;
const CLOCK_REQUEST:u8=4;const CLOCK_REPLY:u8=5;const CLOCK_MAPPING:u8=6;const OLD_DRAINED:u8=7;
const CONTROL_MAX:usize=MAX_MESSAGE+4;
const DISPLAY_CONFIGURATION:u8=8;
const CACHE_MAX:usize=8*1024*1024;
struct Control {kind:u8,bytes:Bytes,lease:Lease}
struct Cached {header:FrameEnvelope,bytes:Bytes,deadline:Instant,retried:BTreeSet<u16>}
#[derive(Default)]
struct SendDisplay {epoch:u32,next:u64,reference:u64,awaiting:bool,refresh:Option<Instant>,configuration:u32}
struct Missing {id:FrameId,fragments:Vec<u16>}
pub(crate) struct Ready {pub stream:Stream,pub session:Session}
pub(crate) struct Session {
    connected:Connected,tasks:Vec<JoinHandle<()>>,internal:mpsc::Sender<Control>,meter:Arc<Meter>,confirmed:Arc<AtomicBool>,
    old_tail:Option<mpsc::Sender<Incoming>>,input:Arc<Meter>,route:Arc<super::RelayRoute>,
}
impl Drop for Session {
    fn drop(&mut self){self.connected.connection.close(0u32.into(),b"realtime session dropped");for task in &self.tasks{task.abort();}}
}
impl Session {
    pub fn healthy(&self)->bool{self.connected.connection.close_reason().is_none()}
    pub fn confirmed(&self)->bool{self.confirmed.load(Ordering::Acquire)}
    pub fn release_old_tail(&mut self){self.old_tail.take();}
    pub fn drain_old(&mut self,mut old:Stream,id:String)->ResultType<()> {
        let sender=self.old_tail.take().ok_or_else(||anyhow!("old-path drain already started"))?;
        let input=self.input.clone();let internal=self.internal.clone();let meter=self.meter.clone();let route=self.route.clone();
        let future=async move {
            loop{
                let bytes=old.next().await.ok_or_else(||anyhow!("old path closed before final barrier"))??;
                let bytes=bytes.freeze();
                if let Some(signal)=super::signal_from_message(&bytes)?{
                    if signal.is_final(&id){
                        let bytes=Bytes::new();let lease=meter.internal(5);
                        internal.try_send(Control{kind:OLD_DRAINED,bytes,lease}).map_err(|_|anyhow!("old drain confirmation unavailable"))?;
                        route.retire();return Ok(());
                    }
                    bail!("unexpected old-path negotiation tail");
                }
                let lane=adapter::classify(&bytes)?;deliver(&sender,&input,lane,bytes).await?;
            }
        };
        spawn_worker(&mut self.tasks,self.connected.connection.clone(),async move{
            match tokio::time::timeout(Duration::from_secs(6),future).await{Ok(result)=>result,Err(_)=>Err(anyhow!("old-path final barrier timeout"))}
        });Ok(())
    }
    pub fn activate(&self)->ResultType<()> {
        let bytes=Bytes::new();let lease=self.meter.internal(5);
        self.internal.try_send(Control{kind:ACTIVATED,bytes,lease}).map_err(|_|anyhow!("QUIC activation queue unavailable"))?;Ok(())
    }
}
fn spawn_worker<F>(tasks:&mut Vec<JoinHandle<()>>,connection:quinn::Connection,worker:F)
where F:std::future::Future<Output=ResultType<()>>+Send+'static {
    tasks.push(tokio::spawn(async move{
        tokio::select!{
            result=worker=>{if let Err(error)=result{log::debug!("realtime lane closed: {error:#}");connection.close(1u32.into(),b"realtime lane failed");}},
            _=connection.closed()=>{}
        }
    }));
}
async fn send_record(stream:&mut quinn::SendStream,kind:u8,bytes:&Bytes,lease:&mut Lease)->ResultType<()> {
    let origin=lease.origin();
    let mut header=[0u8;5];header[0]=kind;header[1..].copy_from_slice(&(bytes.len() as u32).to_be_bytes());
    for slice in [&header[..],&bytes[..]]{
        let mut remaining=slice;
        while !remaining.is_empty(){let n=stream.write_with_origin(remaining,origin).await?;if n==0{bail!("zero QUIC stream write");}lease.consume(n);remaining=&remaining[n..];}
    }Ok(())
}
async fn receive_record(stream:&mut quinn::RecvStream,meter:&Arc<Meter>,lane:Lane,maximum:usize)->ResultType<(u8,Bytes,Lease)> {
    let mut header=[0u8;5];stream.read_exact(&mut header).await?;
    meter.progress.fetch_add(5,Ordering::Relaxed);
    let length=u32::from_be_bytes([header[1],header[2],header[3],header[4]]) as usize;
    if length>maximum{bail!("QUIC record limit exceeded");}
    let lease=hbb_common::futures::future::poll_fn(|cx|meter.reserve(cx,lane,length+5,Instant::now())).await;
    let mut bytes=vec![0u8;length];let mut offset=0;
    while offset<length{
        let end=(offset+16*1024).min(length);
        let n=stream.read(&mut bytes[offset..end]).await?.ok_or_else(||anyhow!("truncated QUIC record"))?;
        if n==0{bail!("zero QUIC read");}offset+=n;meter.progress.fetch_add(n as u64,Ordering::Relaxed);
    }Ok((header[0],bytes.into(),lease))
}
fn refresh_message(display:u32)->Bytes {
    let mut misc=Misc::new();misc.set_refresh_video_display(display as i32);
    let mut message=Message::new();message.set_misc(misc);
    // This fixed-size locally generated protobuf has no fallible field encoders.
    match message.write_to_bytes(){Ok(bytes)=>bytes.into(),Err(error)=>{log::error!("refresh serialization failed: {error}");Bytes::new()}}
}
async fn deliver(tx:&mpsc::Sender<Incoming>,meter:&Arc<Meter>,lane:Lane,bytes:Bytes)->ResultType<()> {
    let lease=hbb_common::futures::future::poll_fn(|cx|meter.reserve(cx,lane,bytes.len()+5,Instant::now())).await;
    tx.send(Incoming{bytes,_lease:lease,received:Instant::now(),media:None,configuration:None}).await.map_err(|_|anyhow!("application receiver closed"))?;Ok(())
}
async fn bound_streams(connection:&quinn::Connection,role:u8,binding:[u8;32])->ResultType<((quinn::SendStream,quinn::RecvStream),(quinn::SendStream,quinn::RecvStream))> {
    let mut streams=Vec::new();
    for lane in [0u8,1u8]{
        let (mut send,mut recv)=if role==0{connection.open_bi().await?}else{connection.accept_bi().await?};
        send.set_priority(if lane==0{100}else{-100})?;
        let mut hello=[0u8;37];hello[..4].copy_from_slice(b"PDR2");hello[4]=lane;hello[5..].copy_from_slice(&binding);
        // The initiator's first write makes open_bi visible to accept_bi.
        send.write_all(&hello).await?;let mut peer=[0u8;37];recv.read_exact(&mut peer).await?;
        if peer!=hello{bail!("QUIC session/lane binding mismatch");}streams.push((send,recv));
    }
    let bulk=streams.pop().ok_or_else(||anyhow!("bulk stream absent"))?;
    let control=streams.pop().ok_or_else(||anyhow!("control stream absent"))?;
    Ok((control,bulk))
}
pub(super) fn binding(id:&str,controller:&[u8],controlled:&[u8])->[u8;32]{
    let mut hash=Sha256::new();hash.update(b"pocketdesk-realtime-v2\0");hash.update(id.as_bytes());
    for cert in [controller,controlled]{hash.update((cert.len() as u32).to_be_bytes());hash.update(cert);}
    hash.finalize().into()
}

pub(super) async fn start(connected:Connected,role:u8,tag:[u8;32],initial_rate:u32,route:Arc<super::RelayRoute>)->ResultType<Ready>{
    let clock_origin=Instant::now();
    let ((mut control_send,mut control_recv),(mut bulk_send,mut bulk_recv))=bound_streams(&connected.connection,role,tag).await?;
    let clock=Arc::new(std::sync::RwLock::new(super::clock::synchronize(&mut control_send,&mut control_recv,role,clock_origin).await?));
    let clock_probe=Arc::new(std::sync::atomic::AtomicU64::new(0));
    let meter=Meter::new();let (pipe,ports)=Pipe::new(meter.clone(),connected.connection.clone());
    let receive_age=pipe.receive_age.clone();let application_drops=pipe.dropped_displays.clone();
    let Ports{outgoing:[mut control_jobs,mut bulk_jobs,media_jobs],incoming:[in_control,in_bulk,in_media],input_meter,old_tail}=ports;
    let (internal_tx,mut internal_rx)=mpsc::channel::<Control>(32);
    let (nack_tx,nack_rx)=mpsc::channel::<Missing>(16);
    let confirmed=Arc::new(AtomicBool::new(false));let rate=Arc::new(AtomicU32::new(initial_rate.clamp(16_000,64_000_000)));
    let mut codec=BytesCodec::new();codec.set_max_packet_length(MAX_MESSAGE);
    codec.mark_secure_realtime(input_meter.progress.clone(),receive_age);
    let probe_meter=meter.clone();let probe_connection=connected.connection.clone();let probe_rate=rate.clone();
    codec.set_send_queue_probe(SendQueueProbe(Arc::new(move||queue_snapshot(&probe_meter,&probe_connection,probe_rate.load(Ordering::Relaxed)))));
    let address=connected.endpoint.local_addr()?;
    let stream=Stream::Tcp(FramedStream(Framed::new(DynTcpStream(Box::new(pipe)),codec),address,None,0));
    let mut tasks=Vec::new();let connection=connected.connection.clone();
    let writer_clock=clock.clone();let writer_probe=clock_probe.clone();
    spawn_worker(&mut tasks,connection.clone(),async move{
        loop{tokio::select!{biased;
            job=control_jobs.recv()=>{let Some(mut job)=job else{return Ok(());};
                if adapter::display_configuration(&job.bytes) {
                    let mut record=Vec::with_capacity(4+job.bytes.len());record.extend_from_slice(&job.configuration.to_be_bytes());record.extend_from_slice(&job.bytes);
                    send_record(&mut control_send,DISPLAY_CONFIGURATION,&record.into(),&mut job.lease).await?;
                } else { send_record(&mut control_send,APP,&job.bytes,&mut job.lease).await?; }
            }
            job=internal_rx.recv()=>{let Some(mut job)=job else{return Ok(());};
                if job.kind==CLOCK_REQUEST{let tick=writer_clock.read().unwrap().tick(Instant::now());writer_probe.store(tick,Ordering::Release);job.bytes=Bytes::copy_from_slice(&tick.to_be_bytes());}
                if job.kind==CLOCK_REPLY{let mut bytes=job.bytes.to_vec();if bytes.len()!=24{bail!("invalid queued clock reply");}bytes[16..].copy_from_slice(&writer_clock.read().unwrap().tick(Instant::now()).to_be_bytes());job.bytes=bytes.into();}
                send_record(&mut control_send,job.kind,&job.bytes,&mut job.lease).await?;}
        }}
    });
    spawn_worker(&mut tasks,connection.clone(),async move{while let Some(mut job)=bulk_jobs.recv().await{send_record(&mut bulk_send,APP,&job.bytes,&mut job.lease).await?;}Ok(())});
    let incoming_control=in_control.clone();let input=input_meter.clone();let ack=confirmed.clone();
    let reader_clock=clock.clone();let reader_probe=clock_probe.clone();let clock_sender=internal_tx.clone();let clock_meter=meter.clone();let retire_route=route.clone();
    spawn_worker(&mut tasks,connection.clone(),async move{
        loop{
            let (kind,bytes,lease)=receive_record(&mut control_recv,&input,Lane::Control,CONTROL_MAX).await?;
            match kind{
                APP=>{if adapter::classify(&bytes)?!=Lane::Control{bail!("wrong QUIC control lane");}incoming_control.send(Incoming{bytes,_lease:lease,received:Instant::now(),media:None,configuration:None}).await.map_err(|_|anyhow!("control application closed"))?;}
                DISPLAY_CONFIGURATION=>{
                    if bytes.len()<4{bail!("short display configuration");}
                    let generation=u32::from_be_bytes([bytes[0],bytes[1],bytes[2],bytes[3]]);let message=bytes.slice(4..);
                    if generation==0||!adapter::display_configuration(&message){bail!("invalid display configuration");}
                    incoming_control.send(Incoming{bytes:message,_lease:lease,received:Instant::now(),media:None,configuration:Some(generation)}).await.map_err(|_|anyhow!("configuration application closed"))?;
                }
                REFRESH=>{if bytes.len()!=4{bail!("invalid QUIC refresh");}let display=u32::from_be_bytes([bytes[0],bytes[1],bytes[2],bytes[3]]);drop(lease);deliver(&incoming_control,&input,Lane::Control,refresh_message(display)).await?;}
                NACK=>{let missing=decode_missing(&bytes)?;drop(lease);match nack_tx.try_send(missing){Ok(())|Err(mpsc::error::TrySendError::Full(_))=>{},Err(mpsc::error::TrySendError::Closed(_))=>bail!("media sender closed")}}
                ACTIVATED=>{if !bytes.is_empty(){bail!("invalid QUIC activation");}ack.store(true,Ordering::Release);}
                OLD_DRAINED=>{
                    if role!=1||!bytes.is_empty(){bail!("invalid old-path drain confirmation");}
                    retire_route.retire();
                }
                CLOCK_REQUEST=>{
                    if role!=1||bytes.len()!=8{bail!("invalid clock request direction/length");}
                    let mut tick=[0u8;8];tick.copy_from_slice(&bytes);let t1=u64::from_be_bytes(tick);reader_probe.store(t1,Ordering::Release);
                    let t2=reader_clock.read().unwrap().tick(Instant::now());let mut reply=vec![0u8;24];reply[..8].copy_from_slice(&bytes);reply[8..16].copy_from_slice(&t2.to_be_bytes());
                    let job=Control{kind:CLOCK_REPLY,bytes:reply.into(),lease:clock_meter.internal(29)};
                    // A full internal mailbox delays clock refresh, not control.
                    if let Err(error)=clock_sender.try_send(job){if matches!(error,mpsc::error::TrySendError::Closed(_)){bail!("clock writer closed");}}
                }
                CLOCK_REPLY=>{
                    if role!=0{bail!("invalid clock reply direction");}let times=super::clock::decode_times(&bytes)?;
                    if times[0]!=reader_probe.load(Ordering::Acquire){continue;}
                    let t4=reader_clock.read().unwrap().tick(Instant::now());
                    if let Ok((offset,uncertainty))=super::clock::Clock::sample(times[0],times[1],times[2],t4){
                        reader_clock.write().unwrap().map(offset,uncertainty)?;
                        let mut mapping=Vec::with_capacity(24);mapping.extend_from_slice(&times[0].to_be_bytes());mapping.extend_from_slice(&offset.to_be_bytes());mapping.extend_from_slice(&uncertainty.to_be_bytes());
                        let job=Control{kind:CLOCK_MAPPING,bytes:mapping.into(),lease:clock_meter.internal(29)};
                        if let Err(error)=clock_sender.try_send(job){if matches!(error,mpsc::error::TrySendError::Closed(_)){bail!("clock writer closed");}}
                    }
                }
                CLOCK_MAPPING=>{
                    if role!=1||bytes.len()!=24{bail!("invalid clock mapping direction/length");}
                    let mut tick=[0u8;8];tick.copy_from_slice(&bytes[..8]);if u64::from_be_bytes(tick)!=reader_probe.load(Ordering::Acquire){continue;}
                    let(offset,uncertainty)=super::clock::decode_mapping(&bytes[8..])?;
                    let inverse=offset.checked_neg().ok_or_else(||anyhow!("clock offset overflow"))?;
                    reader_clock.write().unwrap().map(inverse,uncertainty)?;
                }
                _=>bail!("unknown QUIC control record"),
            }
        }
    });
    let input=input_meter.clone();
    spawn_worker(&mut tasks,connection.clone(),async move{
        loop{let(kind,bytes,lease)=receive_record(&mut bulk_recv,&input,Lane::Bulk,MAX_MESSAGE).await?;
            if kind!=APP||adapter::classify(&bytes)?!=Lane::Bulk{bail!("wrong QUIC bulk lane");}
            in_bulk.send(Incoming{bytes,_lease:lease,received:Instant::now(),media:None,configuration:None}).await.map_err(|_|anyhow!("bulk application closed"))?;}
    });
    spawn_worker(&mut tasks,connection.clone(),media_sender(connection.clone(),media_jobs,nack_rx,in_control.clone(),input_meter.clone(),clock.clone()));
    let input_guard=input_meter.clone();
    spawn_worker(&mut tasks,connection.clone(),media_receiver(connection.clone(),internal_tx.clone(),meter.clone(),in_media,input_meter,application_drops,clock.clone()));
    if role==0{
        let clock_sender=internal_tx.clone();let clock_meter=meter.clone();
        spawn_worker(&mut tasks,connection.clone(),async move{
            let mut timer=tokio::time::interval(Duration::from_secs(10));timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            timer.tick().await;
            loop{timer.tick().await;let job=Control{kind:CLOCK_REQUEST,bytes:Bytes::copy_from_slice(&[0;8]),lease:clock_meter.internal(13)};
                if let Err(error)=clock_sender.try_send(job){if matches!(error,mpsc::error::TrySendError::Closed(_)){bail!("clock sender closed");}}
            }
        });
    }
    let observed_meter=meter.clone();let observed_connection=connection.clone();let observed_rate=rate.clone();
    spawn_worker(&mut tasks,connection.clone(),async move{
        let mut sample=tokio::time::interval(Duration::from_millis(100));sample.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut previous=observed_connection.stats().udp_tx.bytes;let mut at=Instant::now();let mut last_log=at;
        loop{sample.tick().await;let stats=observed_connection.stats();let elapsed=at.elapsed().as_micros().max(1);let sent=stats.udp_tx.bytes.saturating_sub(previous);
            previous=stats.udp_tx.bytes;at=Instant::now();
            let queue=queue_snapshot(&observed_meter,&observed_connection,observed_rate.load(Ordering::Relaxed));
            if queue.pending_bytes>0&&sent>0{let measured=((sent as u128)*1_000_000/elapsed).clamp(16_000,64_000_000) as u32;let old=observed_rate.load(Ordering::Relaxed);observed_rate.store(((old as u64*7+measured as u64)/8) as u32,Ordering::Relaxed);}
            if last_log.elapsed()>=Duration::from_secs(10){log::info!("QUIC_REALTIME_STATS queued_bytes={} bulk_bytes={} oldest_upper_ms={} bulk_oldest_upper_ms={} congestion_inflight_bytes={} rate_Bps={} rtt_us={} lost_packets={} expired_output_packets={}",queue.pending_bytes,queue.bulk_pending_bytes,queue.oldest_ms,queue.bulk_oldest_ms,queue.inflight_bytes,queue.delivery_bytes_per_second,stats.path.rtt.as_micros(),stats.path.lost_packets,observed_connection.realtime_expired_output_packets());last_log=Instant::now();}
        }
    });
    Ok(Ready{stream,session:Session{connected,tasks,internal:internal_tx,meter,confirmed,old_tail:Some(old_tail),input:input_guard,route}})
}
fn queue_snapshot(meter:&Meter,connection:&quinn::Connection,rate:u32)->SendQueueSnapshot{
    let(app,origins)=meter.queued();let(control,bulk,datagrams,inflight,output,datagram_origin,control_origin,bulk_origin,bulk_output)=connection.realtime_send_queue();
    let control=control.min(usize::MAX as u64) as usize;let bulk=bulk.min(usize::MAX as u64) as usize;
    let age=|lane:Lane,pending:usize|if pending==0{0}else{origins[lane as usize].into_iter().chain(match lane { Lane::Control=>control_origin, Lane::Bulk=>bulk_origin, Lane::Media=>datagram_origin }).min().map_or(0,|at|at.elapsed().as_millis().min(u64::MAX as u128) as u64)};
    let bulk_pending=app[1].saturating_add(bulk).saturating_add(bulk_output);
    SendQueueSnapshot{pending_bytes:app.iter().copied().fold(0usize,usize::saturating_add).saturating_add(meter.draft.load(Ordering::Relaxed)).saturating_add(control).saturating_add(bulk).saturating_add(datagrams).saturating_add(output),
        bulk_pending_bytes:bulk_pending,bulk_oldest_ms:age(Lane::Bulk,bulk_pending),oldest_ms:age(Lane::Control,app[0]+control+meter.draft.load(Ordering::Relaxed)).max(age(Lane::Media,app[2]+datagrams)).max(datagram_origin.map_or(0,|at|at.elapsed().as_millis().min(u64::MAX as u128) as u64)),
        inflight_bytes:inflight.min(usize::MAX as u64) as usize,delivery_bytes_per_second:rate}
}
fn encode_missing(id:FrameId,fragments:&[u16])->Bytes{
    let mut bytes=Vec::with_capacity(18+fragments.len()*2);bytes.extend_from_slice(&id.display.to_be_bytes());bytes.extend_from_slice(&id.epoch.to_be_bytes());bytes.extend_from_slice(&id.frame.to_be_bytes());bytes.extend_from_slice(&(fragments.len() as u16).to_be_bytes());for index in fragments{bytes.extend_from_slice(&index.to_be_bytes());}bytes.into()
}
fn decode_missing(bytes:&[u8])->ResultType<Missing>{
    if bytes.len()<18{bail!("short QUIC NACK");}
    let count=u16::from_be_bytes([bytes[16],bytes[17]]) as usize;
    if count==0||count>(MAX_FRAME+FRAGMENT-1)/FRAGMENT||bytes.len()!=18+count*2{bail!("invalid QUIC NACK bounds");}
    let u32_at=|i|u32::from_be_bytes([bytes[i],bytes[i+1],bytes[i+2],bytes[i+3]]);
    let id=FrameId{display:u32_at(0),epoch:u32_at(4),frame:u64::from_be_bytes([bytes[8],bytes[9],bytes[10],bytes[11],bytes[12],bytes[13],bytes[14],bytes[15]])};
    if id.epoch==0||id.frame==0{bail!("invalid QUIC NACK identity");}
    let fragments:Vec<_>=bytes[18..].chunks_exact(2).map(|part|u16::from_be_bytes([part[0],part[1]])).collect();
    let unique:BTreeSet<_>=fragments.iter().copied().collect();if unique.len()!=fragments.len(){bail!("duplicate QUIC NACK indices");}Ok(Missing{id,fragments})
}
async fn send_fragment(connection:&quinn::Connection,header:FrameEnvelope,payload:&[u8],deadline:Instant,born:Instant)->ResultType<bool>{
    if Instant::now()>=deadline{return Ok(false);}
    let packet=header.encode(payload).map_err(|error|anyhow!(error))?;
    let accepted=tokio::time::timeout_at(tokio::time::Instant::from_std(deadline),connection.send_datagram_wait_deadline(packet,deadline,born)).await;
    match accepted{Ok(Ok(()))=>Ok(Instant::now()<deadline),Err(_)=>Ok(false),Ok(Err(error))=>Err(error.into())}
}
async fn local_refresh(display:u32,state:&mut SendDisplay,tx:&mpsc::Sender<Incoming>,meter:&Arc<Meter>)->ResultType<()>{
    state.awaiting=true;
    if state.refresh.map_or(true,|at|at.elapsed()>=Duration::from_secs(1)){
        state.refresh=Some(Instant::now());deliver(tx,meter,Lane::Control,refresh_message(display)).await?;
    }Ok(())
}
async fn media_sender(connection:quinn::Connection,mut jobs:mpsc::Receiver<Outgoing>,mut nacks:mpsc::Receiver<Missing>,local:mpsc::Sender<Incoming>,input:Arc<Meter>,clock:Arc<std::sync::RwLock<super::clock::Clock>>)->ResultType<()>{
    let mut displays:HashMap<u32,SendDisplay>=HashMap::new();let mut cache:BTreeMap<FrameId,Cached>=BTreeMap::new();let mut retained=0usize;
    let mut timer=tokio::time::interval(Duration::from_millis(10));timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop{tokio::select!{biased;
        Some(missing)=nacks.recv()=>{
            if let Some(frame)=cache.get_mut(&missing.id){
                for index in missing.fragments{
                    let now=Instant::now();let rtt=connection.rtt();
                    if index>=frame.header.count||frame.deadline.saturating_duration_since(now)<=rtt.saturating_add(Duration::from_millis(5))||!frame.retried.insert(index){continue;}
                    let start=index as usize*FRAGMENT;let end=(start+FRAGMENT).min(frame.bytes.len());
                    let remaining=frame.deadline.saturating_duration_since(now).as_millis().min(1000) as u16;
                    if remaining==0{continue;}
                    let header=FrameEnvelope{index,retransmit:true,remaining_ms:remaining,..frame.header};
                    if !send_fragment(&connection,header,&frame.bytes[start..end],frame.deadline,now).await?{break;}
                    tokio::task::yield_now().await;
                }
            }
        }
        job=jobs.recv()=>{
            let Some(mut job)=job else{return Ok(());};let Some((display,key))=adapter::video_meta(&job.bytes)else{bail!("invalid QUIC video payload");};
            if !displays.contains_key(&display)&&displays.len()>=32{bail!("QUIC video display limit");}
            let state=displays.entry(display).or_default();
            if state.configuration!=job.configuration {state.configuration=job.configuration;state.awaiting=true;}
            if (!key&&(state.awaiting||state.epoch==0))||job.bytes.len()>MAX_FRAME{
                local_refresh(display,state,&local,&input).await?;continue;
            }
            let now=Instant::now();let send_budget=Duration::from_millis(if key{150}else{25});let send_deadline=job.born+send_budget;
            if now>=send_deadline{local_refresh(display,state,&local,&input).await?;continue;}
            if key{state.epoch=state.epoch.checked_add(1).ok_or_else(||anyhow!("QUIC epoch exhausted"))?;state.awaiting=false;state.refresh=None;}
            state.next=state.next.checked_add(1).ok_or_else(||anyhow!("QUIC frame sequence exhausted"))?;
            let lifetime=connection.rtt().saturating_mul(2).saturating_add(Duration::from_millis(if key{150}else{25}))
                .max(Duration::from_millis(if key{200}else{80})).min(Duration::from_millis(if key{500}else{250}));
            let deadline=job.born+lifetime;
            let id=FrameId{display,epoch:state.epoch,frame:state.next};
            let header=FrameEnvelope{id,reference:if key{0}else{state.reference},key,retransmit:false,index:0,count:((job.bytes.len()+FRAGMENT-1)/FRAGMENT) as u16,total:job.bytes.len() as u32,remaining_ms:1,expires_tick_us:clock.read().unwrap().tick(deadline),configuration:job.configuration};
            let mut complete=true;job.lease.consume(5);
            for(index,payload)in job.bytes.chunks(FRAGMENT).enumerate(){
                let remaining=deadline.saturating_duration_since(Instant::now()).as_millis().min(1000) as u16;
                if remaining==0{complete=false;break;}
                let fragment=FrameEnvelope{index:index as u16,remaining_ms:remaining,..header};
                if !send_fragment(&connection,fragment,payload,send_deadline,job.born).await?{complete=false;break;}
                job.lease.consume(payload.len());tokio::task::yield_now().await;
            }
            if !complete{local_refresh(display,state,&local,&input).await?;continue;}
            state.reference=id.frame;
            // Cache is a retry copy, not queued or in-flight transport bytes.
            while retained.saturating_add(job.bytes.len())>CACHE_MAX{
                let Some(oldest)=cache.iter().min_by_key(|(_,frame)|frame.deadline).map(|(&id,_)|id)else{break;};
                if let Some(old)=cache.remove(&oldest){retained=retained.saturating_sub(old.bytes.len());}
            }
            retained+=job.bytes.len();cache.insert(id,Cached{header,bytes:job.bytes,deadline,retried:BTreeSet::new()});
        }
        _=timer.tick()=>{
            let now=Instant::now();cache.retain(|_,frame|{if frame.deadline<=now{retained=retained.saturating_sub(frame.bytes.len());false}else{true}});
        }
    }}
}
async fn media_receiver(connection:quinn::Connection,control:mpsc::Sender<Control>,output:Arc<Meter>,incoming:mpsc::Sender<Incoming>,input:Arc<Meter>,application_drops:Arc<Mutex<BTreeSet<u32>>>,clock:Arc<std::sync::RwLock<super::clock::Clock>>)->ResultType<()>{
    let mut queue=Reassembler::with_clock(clock);let mut recovery:VecDeque<Control>=VecDeque::new();
    let mut timer=tokio::time::interval(Duration::from_millis(5));timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop{
        tokio::select!{
            datagram=connection.read_datagram()=>{let bytes=datagram?;input.progress.fetch_add(bytes.len() as u64,Ordering::Relaxed);queue.insert(bytes,Instant::now(),connection.rtt()).map_err(|error|anyhow!(error))?;}
            _=timer.tick()=>{let now=Instant::now();queue.tick(now,connection.rtt());let displays=std::mem::take(&mut *application_drops.lock().unwrap());for display in displays{queue.application_lost(display,now);}}
        }
        while let Some(frame)=queue.pop_ready(Instant::now()){
            if adapter::video_meta(&frame.data)!=Some((frame.header.id.display,frame.header.key)){bail!("QUIC envelope/protobuf mismatch");}
            let Some(lease)=input.try_reserve(Lane::Media,frame.data.len()+5,Instant::now())else{queue.application_lost(frame.header.id.display,Instant::now());continue;};
            let display=frame.header.id.display;
            let job=Incoming{bytes:frame.data,_lease:lease,received:Instant::now(),media:Some((frame.header,frame.deadline)),configuration:None};
            match incoming.try_send(job){Ok(())=>{},Err(mpsc::error::TrySendError::Full(_))=>queue.application_lost(display,Instant::now()),Err(mpsc::error::TrySendError::Closed(_))=>bail!("media application closed")}
        }
        for event in queue.take_recovery(){
            if recovery.len()>=96{break;}
            let(kind,bytes)=match event{Recovery::Missing{id,fragments}=>(NACK,encode_missing(id,&fragments)),Recovery::Keyframe{display}=>(REFRESH,Bytes::copy_from_slice(&display.to_be_bytes()))};
            let lease=output.internal(bytes.len()+5);recovery.push_back(Control{kind,bytes,lease});
        }
        while let Some(job)=recovery.pop_front(){match control.try_send(job){Ok(())=>{},Err(mpsc::error::TrySendError::Full(job))=>{recovery.push_front(job);break;},Err(mpsc::error::TrySendError::Closed(_))=>bail!("recovery control lane closed")}}
    }
}
