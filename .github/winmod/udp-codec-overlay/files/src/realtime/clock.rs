//! Session-relative monotonic clocks, synchronized inside mutually authenticated
//! QUIC. Deadlines never compare wall clocks or two raw Instant values.
use hbb_common::{anyhow::{anyhow,bail}, ResultType};
use std::time::{Duration,Instant};
#[derive(Clone,Copy)]
pub(super) struct Clock {pub origin:Instant,peer_minus_local:i64,uncertainty:u64}
impl Clock {
    pub fn new(origin:Instant)->Self{Self{origin,peer_minus_local:0,uncertainty:0}}
    pub fn tick(&self,at:Instant)->u64{at.saturating_duration_since(self.origin).as_micros().min(u64::MAX as u128) as u64}
    pub fn map(&mut self,offset:i64,uncertainty:u64)->ResultType<()> {
        if offset.unsigned_abs()>10_000_000||uncertainty>250_000{bail!("QUIC clock mapping outside negotiation bounds");}
        self.peer_minus_local=offset;self.uncertainty=uncertainty;Ok(())
    }
    pub fn peer_deadline(&self,tick:u64)->Option<Instant>{
        // Earliest plausible expiry is used. This may discard early by the
        // measured uncertainty, but cannot silently extend an old frame's life.
        let local=tick as i128-self.peer_minus_local as i128-self.uncertainty as i128;
        if local<0||local>u64::MAX as i128{return None;}
        self.origin.checked_add(Duration::from_micros(local as u64))
    }
    pub fn sample(t1:u64,t2:u64,t3:u64,t4:u64)->ResultType<(i64,u64)>{
        if t4<t1||t3<t2{bail!("nonmonotonic QUIC clock sample");}
        let round_trip=(t4-t1).checked_sub(t3-t2).ok_or_else(||anyhow!("invalid QUIC clock sample"))?;
        let offset=((t2 as i128-t1 as i128)+(t3 as i128-t4 as i128))/2;
        if offset<i64::MIN as i128||offset>i64::MAX as i128{bail!("QUIC clock sample overflow");}
        let mut check=Self::new(Instant::now());check.map(offset as i64,round_trip/2)?;
        Ok((offset as i64,round_trip/2))
    }
}
pub(super) async fn synchronize(send:&mut quinn::SendStream,recv:&mut quinn::RecvStream,role:u8,origin:Instant)->ResultType<Clock>{
    let mut clock=Clock::new(origin);
    if role==0{
        let t1=clock.tick(Instant::now());send.write_all(&t1.to_be_bytes()).await?;
        let mut reply=[0u8;24];recv.read_exact(&mut reply).await?;let t4=clock.tick(Instant::now());
        let times=decode_times(&reply)?;if times[0]!=t1{bail!("QUIC clock echo mismatch");}
        let(offset,uncertainty)=Clock::sample(t1,times[1],times[2],t4)?;clock.map(offset,uncertainty)?;
        let mut mapping=[0u8;16];mapping[..8].copy_from_slice(&offset.to_be_bytes());mapping[8..].copy_from_slice(&uncertainty.to_be_bytes());send.write_all(&mapping).await?;
    }else{
        let mut request=[0u8;8];recv.read_exact(&mut request).await?;let t2=clock.tick(Instant::now());
        let mut reply=[0u8;24];reply[..8].copy_from_slice(&request);reply[8..16].copy_from_slice(&t2.to_be_bytes());reply[16..].copy_from_slice(&clock.tick(Instant::now()).to_be_bytes());send.write_all(&reply).await?;
        let mut mapping=[0u8;16];recv.read_exact(&mut mapping).await?;
        let(offset,uncertainty)=decode_mapping(&mapping)?;clock.map(offset.checked_neg().ok_or_else(||anyhow!("clock offset overflow"))?,uncertainty)?;
    }Ok(clock)
}
pub(super) fn decode_times(bytes:&[u8])->ResultType<[u64;3]>{
    if bytes.len()!=24{bail!("invalid QUIC clock tuple");}
    let mut result=[0u64;3];for(index,part)in bytes.chunks_exact(8).enumerate(){let mut value=[0u8;8];value.copy_from_slice(part);result[index]=u64::from_be_bytes(value);}Ok(result)
}
pub(super) fn decode_mapping(bytes:&[u8])->ResultType<(i64,u64)>{
    if bytes.len()!=16{bail!("invalid QUIC clock mapping");}
    let mut offset=[0u8;8];let mut uncertainty=[0u8;8];offset.copy_from_slice(&bytes[..8]);uncertainty.copy_from_slice(&bytes[8..]);Ok((i64::from_be_bytes(offset),u64::from_be_bytes(uncertainty)))
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn shifted_peer_clock_maps_expiry_without_wall_clock_time(){
        let(offset,uncertainty)=Clock::sample(100_000,80_000,80_000,140_000).unwrap();assert_eq!((offset,uncertainty),(-40_000,20_000));
        let origin=Instant::now();let mut clock=Clock::new(origin);clock.map(offset,uncertainty).unwrap();
        assert_eq!(clock.peer_deadline(200_000).unwrap(),origin+Duration::from_micros(220_000));
    }
    #[test]fn clock_samples_cannot_wrap_or_claim_unbounded_uncertainty(){assert!(Clock::sample(10,5,4,20).is_err());assert!(Clock::sample(0,0,0,1_000_000).is_err());}
}
