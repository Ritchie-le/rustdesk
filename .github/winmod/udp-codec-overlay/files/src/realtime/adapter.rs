//! Message adapter for the existing FramedStream. Complete messages, not byte
//! fragments, enter independently bounded control/media/bulk queues.
use base::message_proto::{message, video_frame, Message};
use hbb_common::{bytes::{Bytes, BytesMut}, bytes_codec::BytesCodec, protobuf::Message as _, tokio::{io::{AsyncRead, AsyncWrite, ReadBuf}, sync::mpsc}, tokio_util::{codec::{Decoder, Encoder}, sync::PollSender}};
use std::{collections::{BTreeMap, BTreeSet, HashMap}, io, pin::Pin, sync::{Arc, Mutex, atomic::{AtomicU64, AtomicUsize, Ordering}}, task::{Context, Poll, Waker}, time::Instant};

pub(super) const MAX_MESSAGE: usize = 64 * 1024 * 1024;
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Lane { Control = 0, Bulk = 1, Media = 2 }
const LIMITS: [usize;3] = [64*1024*1024+64*1024, 64*1024*1024+64*1024, 8*1024*1024];
struct Entry { bytes: usize, lane: Lane, at: Instant }
struct State { next: u64, entries: BTreeMap<u64, Entry>, queued: [usize;3], draft_at: Option<Instant>, waiters: Vec<Waker> }
pub(super) struct Meter { state: Mutex<State>, pub draft: AtomicUsize, pub progress: Arc<AtomicU64> }
impl Meter {
    pub fn new() -> Arc<Self> { Arc::new(Self { state: Mutex::new(State { next:0, entries:BTreeMap::new(), queued:[0;3], draft_at:None, waiters:Vec::new() }), draft:AtomicUsize::new(0), progress:Arc::new(AtomicU64::new(0)) }) }
    pub fn reserve(self: &Arc<Self>, cx: &Context<'_>, lane: Lane, bytes: usize, at: Instant) -> Poll<Lease> {
        let mut state=self.state.lock().unwrap();
        if state.queued[lane as usize].saturating_add(bytes)>LIMITS[lane as usize] {
            if !state.waiters.iter().any(|w| w.will_wake(cx.waker())) { state.waiters.push(cx.waker().clone()); }
            return Poll::Pending;
        }
        Poll::Ready(self.insert_locked(&mut state,lane,bytes,at))
    }
    // Internal recovery has its own bounded mailbox, so it may reserve without
    // awaiting the application writer's credit and deadlocking recovery.
    pub fn try_reserve(self:&Arc<Self>,lane:Lane,bytes:usize,at:Instant)->Option<Lease>{
        let mut state=self.state.lock().unwrap();
        if state.queued[lane as usize].saturating_add(bytes)>LIMITS[lane as usize]{return None;}
        Some(self.insert_locked(&mut state,lane,bytes,at))
    }
    pub fn internal(self: &Arc<Self>, bytes:usize) -> Lease {
        let mut state=self.state.lock().unwrap(); self.insert_locked(&mut state,Lane::Control,bytes,Instant::now())
    }
    fn insert_locked(self: &Arc<Self>, state:&mut State, lane:Lane, bytes:usize, at:Instant)->Lease {
        let id=state.next;state.next=state.next.wrapping_add(1);
        state.entries.insert(id,Entry{bytes,lane,at});state.queued[lane as usize]+=bytes;
        Lease{owner:self.clone(),id}
    }
    pub fn add_draft(&self, bytes:usize, at:Instant) {
        let mut state=self.state.lock().unwrap();
        if self.draft.load(Ordering::Relaxed)==0 { state.draft_at=Some(at); }
        self.draft.fetch_add(bytes,Ordering::Relaxed);
    }
    pub fn queued(&self)->([usize;3],[Option<Instant>;3]) {
        let state=self.state.lock().unwrap();
        let mut origins=[None;3];
        for entry in state.entries.values().filter(|entry|entry.bytes>0) {
            let index=entry.lane as usize;
            origins[index]=origins[index].into_iter().chain(Some(entry.at)).min();
        }
        if self.draft.load(Ordering::Relaxed)>0 { origins[0]=origins[0].into_iter().chain(state.draft_at).min(); }
        (state.queued,origins)
    }
}
pub(super) struct Lease { owner:Arc<Meter>, id:u64 }
impl Lease {
    pub fn origin(&self) -> Instant {
        self.owner.state.lock().unwrap().entries.get(&self.id).map_or_else(Instant::now, |entry|entry.at)
    }
    pub fn consume(&mut self, bytes:usize) {
        let waiters={
            let mut state=self.owner.state.lock().unwrap();
            if let Some(entry)=state.entries.get_mut(&self.id) {
                let taken=bytes.min(entry.bytes);entry.bytes-=taken;let lane=entry.lane;
                state.queued[lane as usize]=state.queued[lane as usize].saturating_sub(taken);
            }
            std::mem::take(&mut state.waiters)
        };
        for waiter in waiters {waiter.wake();}
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        let waiters={
            let mut state=self.owner.state.lock().unwrap();
            if let Some(entry)=state.entries.remove(&self.id) {state.queued[entry.lane as usize]=state.queued[entry.lane as usize].saturating_sub(entry.bytes);}
            std::mem::take(&mut state.waiters)
        };for waiter in waiters {waiter.wake();}
    }
}
pub(super) struct Outgoing { pub bytes:Bytes, pub born:Instant, pub lease:Lease, pub configuration:u32 }
pub(super) struct Incoming {
    pub bytes:Bytes, pub _lease:Lease, pub received:Instant,
    pub media:Option<(super::wire::FrameEnvelope,Instant)>,
    pub configuration:Option<u32>,
}
struct Pending { bytes:Bytes, lane:Lane, born:Instant, raw_bytes:usize, configuration:u32 }
pub(super) struct Pipe {
    senders:[PollSender<Outgoing>;3], receivers:[mpsc::Receiver<Incoming>;3],
    codec:BytesCodec, raw:BytesMut, pending:Option<Pending>, read:Option<(Bytes,usize,Lease,Option<u32>)>, born:Option<Instant>,
    meter:Arc<Meter>, connection:quinn::Connection,
    pub receive_age:Arc<AtomicU64>, pub dropped_displays:Arc<Mutex<BTreeSet<u32>>>,
    media_refs:HashMap<u32,(u32,u64)>,
    old_tail:Option<mpsc::Receiver<Incoming>>,
    sent_configuration:u32, applied_configuration:u32, waiting_media:std::collections::VecDeque<Incoming>, waiting_expiry:Option<Pin<Box<hbb_common::tokio::time::Sleep>>>,
}
pub(super) struct Ports { pub outgoing:[mpsc::Receiver<Outgoing>;3], pub incoming:[mpsc::Sender<Incoming>;3], pub input_meter:Arc<Meter>,pub old_tail:mpsc::Sender<Incoming> }
impl Pipe {
    pub fn new(meter:Arc<Meter>,connection:quinn::Connection)->(Self,Ports) {
        let (control_tx,control_rx)=mpsc::channel(64);let (bulk_tx,bulk_rx)=mpsc::channel(8);let (media_tx,media_rx)=mpsc::channel(2);
        let (in_control_tx,in_control_rx)=mpsc::channel(64);let(in_bulk_tx,in_bulk_rx)=mpsc::channel(2);let(in_media_tx,in_media_rx)=mpsc::channel(2);
        let(old_tail_tx,old_tail_rx)=mpsc::channel(8);
        let mut codec=BytesCodec::new();codec.set_max_packet_length(MAX_MESSAGE);
        (Self {senders:[PollSender::new(control_tx),PollSender::new(bulk_tx),PollSender::new(media_tx)],receivers:[in_control_rx,in_bulk_rx,in_media_rx],codec,raw:BytesMut::new(),pending:None,read:None,born:None,meter,connection,receive_age:Arc::new(AtomicU64::new(0)),dropped_displays:Arc::new(Mutex::new(BTreeSet::new())),media_refs:HashMap::new(),old_tail:Some(old_tail_rx),sent_configuration:0,applied_configuration:0,waiting_media:std::collections::VecDeque::new(),waiting_expiry:None},
         Ports {outgoing:[control_rx,bulk_rx,media_rx],incoming:[in_control_tx,in_bulk_tx,in_media_tx],input_meter:Meter::new(),old_tail:old_tail_tx})
    }
    fn arm_waiting(&mut self) {
        self.waiting_expiry=self.waiting_media.iter().filter_map(|job|job.media.map(|(_,deadline)|deadline)).min()
            .map(|deadline|Box::pin(hbb_common::tokio::time::sleep_until(hbb_common::tokio::time::Instant::from_std(deadline))));
    }
    fn expire_waiting(&mut self,cx:&mut Context<'_>) {
        let ready=self.waiting_expiry.as_mut().is_some_and(|timer|std::future::Future::poll(timer.as_mut(),cx).is_ready());
        if !ready { return; }
        let now=Instant::now();let drops=self.dropped_displays.clone();
        self.waiting_media.retain(|job| {
            if let Some((header,deadline))=job.media {
                if deadline<=now {drops.lock().unwrap().insert(header.id.display);return false;}
            }true
        });
        self.arm_waiting();
        if let Some(timer)=self.waiting_expiry.as_mut(){let _=std::future::Future::poll(timer.as_mut(),cx);}
    }
    fn flush_pending(&mut self,cx:&mut Context<'_>)->Poll<io::Result<()>> {
        loop {
            if self.pending.is_none() {
                let before=self.raw.len();
                match self.codec.decode(&mut self.raw)? {
                    Some(payload)=> {
                        let bytes=payload.freeze();let lane=classify(&bytes)?;
                        if display_configuration(&bytes) {
                            self.sent_configuration=self.sent_configuration.checked_add(1).ok_or_else(||io::Error::new(io::ErrorKind::InvalidData,"configuration generation exhausted"))?;
                        }
                        self.pending=Some(Pending {bytes,lane,born:self.born.unwrap_or_else(Instant::now),raw_bytes:before-self.raw.len(),configuration:self.sent_configuration});
                        if self.raw.is_empty() {self.raw=BytesMut::new();self.born=None;}
                    }
                    None=>{
                        // BytesCodec may consume a complete prefix while it is
                        // still waiting for the body. That prefix is no longer
                        // in raw and must not remain as phantom queue bytes.
                        self.meter.draft.fetch_sub(before-self.raw.len(),Ordering::Relaxed);
                        return Poll::Ready(Ok(()));
                    }
                }
            }
            let Some(pending)=self.pending.take() else {continue;};
            let sender= &mut self.senders[pending.lane as usize];
            match sender.poll_reserve(cx) {
                Poll::Pending=>{self.pending=Some(pending);return Poll::Pending;}
                Poll::Ready(Err(_))=>return Poll::Ready(Err(io::Error::new(io::ErrorKind::BrokenPipe,"realtime writer closed"))),
                Poll::Ready(Ok(()))=>{}
            }
            let lease=match self.meter.reserve(cx,pending.lane,pending.bytes.len()+if display_configuration(&pending.bytes){9}else{5},pending.born) {
                Poll::Pending=>{self.pending=Some(pending);return Poll::Pending;}
                Poll::Ready(lease)=>lease,
            };
            self.meter.draft.fetch_sub(pending.raw_bytes,Ordering::Relaxed);
            sender.send_item(Outgoing {bytes:pending.bytes,born:pending.born,lease,configuration:pending.configuration})
                .map_err(|_|io::Error::new(io::ErrorKind::BrokenPipe,"realtime writer closed"))?;
        }
    }
}
impl AsyncWrite for Pipe {
    fn poll_write(mut self:Pin<&mut Self>,cx:&mut Context<'_>,bytes:&[u8])->Poll<io::Result<usize>> {
        if self.connection.close_reason().is_some(){return Poll::Ready(Err(io::Error::new(io::ErrorKind::BrokenPipe,"QUIC session closed")));}
        std::task::ready!(self.flush_pending(cx))?;
        if bytes.is_empty(){return Poll::Ready(Ok(0));}
        let n=bytes.len().min(64*1024);
        if self.raw.len().saturating_add(n)>MAX_MESSAGE+4 {return Poll::Ready(Err(io::Error::new(io::ErrorKind::InvalidData,"realtime message exceeds 64MiB")));}
        if self.born.is_none(){self.born=Some(Instant::now());}
        self.raw.extend_from_slice(&bytes[..n]);self.meter.add_draft(n,self.born.unwrap_or_else(Instant::now));
        Poll::Ready(Ok(n))
    }
    fn poll_flush(mut self:Pin<&mut Self>,cx:&mut Context<'_>)->Poll<io::Result<()>> {self.flush_pending(cx)}
    fn poll_shutdown(mut self:Pin<&mut Self>,_cx:&mut Context<'_>)->Poll<io::Result<()>> {
        for sender in &mut self.senders {sender.close();}self.connection.close(0u32.into(),b"application closed");Poll::Ready(Ok(()))
    }
}
impl AsyncRead for Pipe {
    fn poll_read(mut self:Pin<&mut Self>,cx:&mut Context<'_>,output:&mut ReadBuf<'_>)->Poll<io::Result<()>> {
        if output.remaining()==0{return Poll::Ready(Ok(()));}
        loop {
            self.expire_waiting(cx);
            if let Some((bytes,offset,_lease,_configuration))=self.read.as_mut(){
                let n=output.remaining().min(bytes.len()-*offset);output.put_slice(&bytes[*offset..*offset+n]);*offset+=n;
                if *offset==bytes.len(){
                    if let Some((_,_,_,Some(configuration)))=self.read.take(){self.applied_configuration=configuration;self.media_refs.clear();}
                }return Poll::Ready(Ok(()));
            }
            // Drain every old-path message through the final barrier before
            // exposing new-path application messages. Sending stays independent.
            if let Some(old)=self.old_tail.as_mut(){
                match old.poll_recv(cx){
                    Poll::Ready(Some(job))=>{
                        let mut bytes=BytesMut::new();BytesCodec::new().encode(job.bytes,&mut bytes)?;
                        self.receive_age.store(job.received.elapsed().as_millis().min(u64::MAX as u128) as u64,Ordering::Relaxed);
                        self.read=Some((bytes.freeze(),0,job._lease,job.configuration));continue;
                    }
                    Poll::Ready(None)=>self.old_tail=None,
                    Poll::Pending=>return Poll::Pending,
                }
            }
            let mut found=None;let mut open=false;
            // The application consumes only complete media frames. Missing
            // fragments never occupy a prefix of this readable byte stream.
            for lane in [Lane::Control,Lane::Media,Lane::Bulk] {
                if lane==Lane::Media {
                    if let Some(index)=self.waiting_media.iter().position(|job|job.media.as_ref().is_some_and(|(header,_)|header.configuration<=self.applied_configuration)) {
                        found=self.waiting_media.remove(index);self.arm_waiting();break;
                    }
                }
                match self.receivers[lane as usize].poll_recv(cx){
                    Poll::Ready(Some(job))=>{found=Some(job);break;}
                    Poll::Pending=>open=true,
                    Poll::Ready(None)=>{}
                }
            }
            if let Some(job)=found {
                if let Some((header,deadline))=job.media {
                    if header.configuration<self.applied_configuration {continue;}
                    if header.configuration>self.applied_configuration {
                        if self.waiting_media.len()<2 {self.waiting_media.push_back(job);self.arm_waiting();}
                        else {self.dropped_displays.lock().unwrap().insert(header.id.display);}
                        continue;
                    }
                    let previous=self.media_refs.get(&header.id.display).copied().unwrap_or((0,0));
                    if header.id.epoch<previous.0 || (header.id.epoch==previous.0 && header.id.frame<=previous.1) {continue;}
                    if Instant::now()>=deadline || (!header.key && (header.id.epoch!=previous.0 || header.reference!=previous.1)) {
                        self.dropped_displays.lock().unwrap().insert(header.id.display);continue;
                    }
                    self.media_refs.insert(header.id.display,(header.id.epoch,header.id.frame));
                    self.receive_age.store(job.received.elapsed().as_millis().min(u64::MAX as u128) as u64,Ordering::Relaxed);
                } else {self.receive_age.store(0,Ordering::Relaxed);}
                let mut bytes=BytesMut::new();BytesCodec::new().encode(job.bytes,&mut bytes)?;
                self.read=Some((bytes.freeze(),0,job._lease,job.configuration));continue;
            }
            if self.connection.close_reason().is_some()||!open{return Poll::Ready(Err(io::Error::new(io::ErrorKind::BrokenPipe,"QUIC receive closed")));}
            return Poll::Pending;
        }
    }
}
impl Drop for Pipe {
    fn drop(&mut self){self.meter.draft.store(0,Ordering::Relaxed);self.connection.close(0u32.into(),b"application dropped");}
}
pub(super) fn classify(bytes:&Bytes)->io::Result<Lane> {
    let message=Message::parse_from_tokio_bytes(bytes).map_err(|_|io::Error::new(io::ErrorKind::InvalidData,"invalid local realtime message"))?;
    match message.union {
        Some(message::Union::KeyEvent(_)|message::Union::MouseEvent(_)|message::Union::PointerDeviceEvent(_)|message::Union::CursorData(_)|message::Union::CursorId(_)|message::Union::CursorPosition(_))=>Ok(Lane::Control),
        Some(message::Union::Clipboard(_)|message::Union::MultiClipboards(_)|message::Union::Cliprdr(_))=>Ok(Lane::Bulk),
        Some(message::Union::VideoFrame(_))=>Ok(Lane::Media),
        Some(message::Union::Misc(misc)) if matches!(misc.union,Some(base::message_proto::misc::Union::SwitchDisplay(_)))=>Ok(Lane::Control),
        Some(message::Union::FileAction(_)|message::Union::FileResponse(_))=>Ok(Lane::Bulk),
        _ if bytes.len()>32*1024=>Ok(Lane::Bulk),
        _=>Ok(Lane::Control),
    }
}
pub(super) fn display_configuration(bytes:&Bytes)->bool {
    Message::parse_from_tokio_bytes(bytes).ok().is_some_and(|message|matches!(message.union,
        Some(message::Union::Misc(misc)) if matches!(misc.union,Some(base::message_proto::misc::Union::SwitchDisplay(_)))))
}
pub(super) fn video_meta(bytes:&Bytes)->Option<(u32,bool)> {
    let message=Message::parse_from_tokio_bytes(bytes).ok()?;
    let Some(message::Union::VideoFrame(video))=message.union else{return None;};
    let key=match video.union {
        Some(video_frame::Union::Vp8s(frames)|video_frame::Union::Vp9s(frames)|video_frame::Union::Av1s(frames)|video_frame::Union::H264s(frames)|video_frame::Union::H265s(frames))=>frames.frames.iter().any(|frame|frame.key),
        _=>return None,
    };Some((video.display as u32,key))
}

#[cfg(test)]
mod tests {
    use super::*;
    use hbb_common::tokio::io::AsyncWriteExt;

    #[test]
    fn long_keyboard_text_stays_ordered_with_later_short_keys() {
        let mut event=base::message_proto::KeyEvent::new();
        event.set_seq("a".repeat(64*1024));
        let mut message=Message::new();message.set_key_event(event);
        assert_eq!(classify(&message.write_to_bytes().unwrap().into()).unwrap() as u8,Lane::Control as u8);
    }

    #[test]
    fn current_application_age_advances_when_an_old_lease_is_consumed() {
        let meter = Meter::new();
        let old = Instant::now() - std::time::Duration::from_secs(1);
        let fresh = Instant::now();
        let mut first = meter.try_reserve(Lane::Control, 10, old).unwrap();
        let second = meter.try_reserve(Lane::Control, 10, fresh).unwrap();
        assert_eq!(meter.queued().1[0], Some(old));
        first.consume(10);
        assert_eq!(meter.queued().1[0], Some(fresh));
        drop(second);
        assert_eq!(meter.queued().1[0], None);
    }

    async fn pipe_pair()->(Pipe,Ports,quinn::Endpoint,quinn::Endpoint,quinn::Connection){
        let key = rcgen::KeyPair::generate().unwrap();
        let certificate = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap().self_signed(&key).unwrap().der().clone();
        let server_config = quinn::ServerConfig::with_single_cert(vec![certificate.clone()], rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into()).unwrap();
        let server = quinn::Endpoint::server(server_config, "127.0.0.1:0".parse().unwrap()).unwrap();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(certificate).unwrap();
        let mut client = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        client.set_default_client_config(quinn::ClientConfig::with_root_certificates(Arc::new(roots)).unwrap());
        let connecting = client.connect(server.local_addr().unwrap(), "localhost").unwrap();
        let (outgoing, incoming) = hbb_common::tokio::join!(connecting, async { server.accept().await.unwrap().await.unwrap() });
        let (pipe,ports)=Pipe::new(Meter::new(),outgoing.unwrap());
        (pipe,ports,client,server,incoming)
    }

    #[hbb_common::tokio::test]
    async fn delayed_configuration_is_read_before_its_keyframe_and_reference() {
        use hbb_common::tokio::io::AsyncReadExt;
        let (mut pipe,ports,_client,_server,_peer)=pipe_pair().await;
        let Ports{incoming:[control,_bulk,media],old_tail,input_meter,..}=ports;
        drop(old_tail);
        let now=Instant::now();
        let header=super::super::wire::FrameEnvelope{
            id:super::super::wire::FrameId{display:0,epoch:1,frame:1},reference:0,key:true,retransmit:false,
            index:0,count:1,total:3,remaining_ms:1000,expires_tick_us:1_000_000,configuration:1,
        };
        let make=|bytes:&'static [u8],metadata,configuration|Incoming{
            bytes:Bytes::from_static(bytes),_lease:input_meter.try_reserve(Lane::Control,bytes.len()+5,now).unwrap(),
            received:now,media:metadata,configuration,
        };
        media.send(make(b"key",Some((header,now+std::time::Duration::from_secs(1))),None)).await.unwrap();
        let mut buffer=[0u8;128];
        assert!(hbb_common::tokio::time::timeout(std::time::Duration::from_millis(1),pipe.read(&mut buffer)).await.is_err());
        control.send(make(b"configuration",None,Some(1))).await.unwrap();
        media.send(make(b"next",Some((super::super::wire::FrameEnvelope{id:super::super::wire::FrameId{frame:2,..header.id},key:false,reference:1,total:4,..header},now+std::time::Duration::from_secs(1))),None)).await.unwrap();
        for expected in [b"configuration".as_slice(),b"key",b"next"] {
            let n=pipe.read(&mut buffer).await.unwrap();let mut encoded=BytesMut::from(&buffer[..n]);
            assert_eq!(BytesCodec::new().decode(&mut encoded).unwrap().unwrap().as_ref(),expected);
        }
    }

    #[hbb_common::tokio::test]
    async fn split_frame_header_leaves_no_phantom_draft_bytes() {
        // Real Quinn connections are needed by the adapter; this test remains
        // unrun until the user's compile/test phase.
        // Use a separate test key/cert pair so production private keys stay private.
        let (mut pipe,mut ports,_client,_server,incoming)=pipe_pair().await;
        let payload = super::super::encode(&super::super::Signal::Ready { id: "x".repeat(1000) }).unwrap().write_to_bytes().unwrap();
        let mut encoded = BytesMut::new();
        BytesCodec::new().encode(Bytes::from(payload.clone()), &mut encoded).unwrap();
        let header = ((encoded[0] & 3) + 1) as usize;
        pipe.write_all(&encoded[..header]).await.unwrap();
        pipe.flush().await.unwrap();
        pipe.write_all(&encoded[header..]).await.unwrap();
        pipe.flush().await.unwrap();
        let sent = ports.outgoing[Lane::Control as usize].try_recv().unwrap();
        assert_eq!(sent.bytes.as_ref(), payload.as_slice());
        assert_eq!(pipe.meter.draft.load(Ordering::Relaxed), 0);
        drop(incoming);
    }
}
