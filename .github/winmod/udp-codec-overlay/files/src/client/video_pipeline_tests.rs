use super::*;
use std::sync::atomic::AtomicU64;

#[test]
fn old_wake_cannot_pop_a_new_gop_reference() {
    let queue = ArrayQueue::new(8);
    let epoch = AtomicU64::new(2);
    queue.push(ReceivedVideoFrame { frame: VideoFrame::new(), received: std::time::Instant::now(), epoch: 2 }).ok();
    assert!(pop_current_video_frame(&queue, &epoch, 1).is_none());
    assert_eq!(queue.len(), 1);
    assert!(pop_current_video_frame(&queue, &epoch, 2).is_some());
}

#[test]
fn retired_reference_is_not_delivered() {
    let queue = ArrayQueue::new(8);
    let epoch = AtomicU64::new(3);
    queue.push(ReceivedVideoFrame { frame: VideoFrame::new(), received: std::time::Instant::now(), epoch: 2 }).ok();
    assert!(pop_current_video_frame(&queue, &epoch, 2).is_none());
}

#[test]
fn recovery_batch_starts_at_its_first_independent_picture() {
    use base::message_proto::{EncodedVideoFrame, EncodedVideoFrames};
    let mut vf = VideoFrame::new();
    vf.set_h265s(EncodedVideoFrames {
        frames: vec![
            EncodedVideoFrame { pts: 1, key: false, ..Default::default() },
            EncodedVideoFrame { pts: 2, key: true, ..Default::default() },
            EncodedVideoFrame { pts: 3, key: false, ..Default::default() },
        ].into(), ..Default::default()
    });
    trim_before_keyframe(&mut vf);
    assert_eq!(vf.h265s().frames.len(), 2);
    assert!(vf.h265s().frames[0].key);
    assert_eq!(vf.h265s().frames[1].pts, 3);
}
