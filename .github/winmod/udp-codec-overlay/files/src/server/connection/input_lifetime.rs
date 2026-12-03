//! Track physical input ownership across controllers. Text/actions never become
//! teardown releases. The worker serializes ownership changes with OS dispatch.
use super::{InputMouse, KeyEvent, MessageInput, MouseEvent, std_mpsc};
use base::message_proto::{key_event, ControlKey, KeyboardMode};
use std::{collections::HashMap, sync::{Arc, Mutex, OnceLock, atomic::{AtomicBool, Ordering}}, thread::ThreadId, time::Duration};

pub(super) static DISPATCH: Mutex<()> = Mutex::new(());
static OWNERS: OnceLock<Arc<Mutex<Owners>>> = OnceLock::new();
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
enum Physical { Control(i32), Position(rdev::Key), Character(u32), Mouse(i32) }
#[derive(Default)]
struct Owners { held: HashMap<Physical, usize>, blocker: Option<ThreadId> }
impl Owners {
    fn down(&mut self, key: Physical) { let count=self.held.entry(key).or_default(); *count=count.saturating_add(1); }
    fn up(&mut self, key: &Physical) -> bool {
        let Some(count)=self.held.get_mut(key) else { return true; };
        *count=count.saturating_sub(1);
        if *count==0 { self.held.remove(key); true } else { false }
    }
}
fn mapped(key: rdev::Key) -> Physical {
    let control=match key {
        rdev::Key::Alt => Some(ControlKey::Alt),
        rdev::Key::AltGr => Some(ControlKey::RAlt),
        rdev::Key::Backspace => Some(ControlKey::Backspace),
        rdev::Key::ControlRight => Some(ControlKey::RControl),
        rdev::Key::DownArrow => Some(ControlKey::DownArrow),
        rdev::Key::Escape => Some(ControlKey::Escape),
        rdev::Key::F1 => Some(ControlKey::F1),
        rdev::Key::F10 => Some(ControlKey::F10),
        rdev::Key::F11 => Some(ControlKey::F11),
        rdev::Key::F12 => Some(ControlKey::F12),
        rdev::Key::F2 => Some(ControlKey::F2),
        rdev::Key::F3 => Some(ControlKey::F3),
        rdev::Key::F4 => Some(ControlKey::F4),
        rdev::Key::F5 => Some(ControlKey::F5),
        rdev::Key::F6 => Some(ControlKey::F6),
        rdev::Key::F7 => Some(ControlKey::F7),
        rdev::Key::F8 => Some(ControlKey::F8),
        rdev::Key::F9 => Some(ControlKey::F9),
        rdev::Key::LeftArrow => Some(ControlKey::LeftArrow),
        rdev::Key::MetaLeft => Some(ControlKey::Meta),
        rdev::Key::MetaRight => Some(ControlKey::RWin),
        rdev::Key::Return => Some(ControlKey::Return),
        rdev::Key::RightArrow => Some(ControlKey::RightArrow),
        rdev::Key::ShiftLeft => Some(ControlKey::Shift),
        rdev::Key::ShiftRight => Some(ControlKey::RShift),
        rdev::Key::Space => Some(ControlKey::Space),
        rdev::Key::Tab => Some(ControlKey::Tab),
        rdev::Key::UpArrow => Some(ControlKey::UpArrow),
        rdev::Key::Apps => Some(ControlKey::Apps),
        rdev::Key::Cancel => Some(ControlKey::Cancel),
        rdev::Key::Clear => Some(ControlKey::Clear),
        rdev::Key::Kana => Some(ControlKey::Kana),
        rdev::Key::Hangul => Some(ControlKey::Hangul),
        rdev::Key::Junja => Some(ControlKey::Junja),
        rdev::Key::Final => Some(ControlKey::Final),
        rdev::Key::Hanja => Some(ControlKey::Hanja),
        rdev::Key::Hanji => Some(ControlKey::Hanja),
        rdev::Key::Lang2 => Some(ControlKey::Convert),
        rdev::Key::Print => Some(ControlKey::Print),
        rdev::Key::Select => Some(ControlKey::Select),
        rdev::Key::Execute => Some(ControlKey::Execute),
        rdev::Key::PrintScreen => Some(ControlKey::Snapshot),
        rdev::Key::Help => Some(ControlKey::Help),
        rdev::Key::Sleep => Some(ControlKey::Sleep),
        rdev::Key::Separator => Some(ControlKey::Separator),
        rdev::Key::KpReturn => Some(ControlKey::NumpadEnter),
        rdev::Key::Kp0 => Some(ControlKey::Numpad0),
        rdev::Key::Kp1 => Some(ControlKey::Numpad1),
        rdev::Key::Kp2 => Some(ControlKey::Numpad2),
        rdev::Key::Kp3 => Some(ControlKey::Numpad3),
        rdev::Key::Kp4 => Some(ControlKey::Numpad4),
        rdev::Key::Kp5 => Some(ControlKey::Numpad5),
        rdev::Key::Kp6 => Some(ControlKey::Numpad6),
        rdev::Key::Kp7 => Some(ControlKey::Numpad7),
        rdev::Key::Kp8 => Some(ControlKey::Numpad8),
        rdev::Key::Kp9 => Some(ControlKey::Numpad9),
        rdev::Key::KpDivide => Some(ControlKey::Divide),
        rdev::Key::KpMultiply => Some(ControlKey::Multiply),
        rdev::Key::KpDecimal => Some(ControlKey::Decimal),
        rdev::Key::KpMinus => Some(ControlKey::Subtract),
        rdev::Key::KpPlus => Some(ControlKey::Add),
        rdev::Key::Home => Some(ControlKey::Home),
        rdev::Key::End => Some(ControlKey::End),
        rdev::Key::Insert => Some(ControlKey::Insert),
        rdev::Key::PageUp => Some(ControlKey::PageUp),
        rdev::Key::PageDown => Some(ControlKey::PageDown),
        rdev::Key::Pause => Some(ControlKey::Pause),
        rdev::Key::ControlLeft => Some(ControlKey::Control),
        rdev::Key::Delete => Some(ControlKey::Delete),
        rdev::Key::CapsLock => Some(ControlKey::CapsLock),
        rdev::Key::NumLock => Some(ControlKey::NumLock),
        rdev::Key::ScrollLock => Some(ControlKey::ScrollLock),
        _ => None,
    };
    control.map_or(Physical::Position(key), |key|Physical::Control(key as i32))
}
fn identity(event: &KeyEvent) -> Option<Physical> {
    match (event.mode.enum_value_or(KeyboardMode::Legacy), &event.union) {
        (KeyboardMode::Map | KeyboardMode::Translate, Some(key_event::Union::Chr(code))) => {
            #[cfg(target_os="windows")]
            let code=if event.mode.enum_value_or(KeyboardMode::Legacy)==KeyboardMode::Translate && code>>16!=0 { rdev::vk_to_scancode(code>>16) } else { *code };
            #[cfg(not(target_os="windows"))]
            let code=*code;
            Some(mapped(crate::keyboard::keycode_to_rdev_key(code)))
        }
        (KeyboardMode::Legacy, Some(key_event::Union::ControlKey(value))) => {
            let key=value.enum_value_or(ControlKey::Unknown);
            if matches!(key,ControlKey::Unknown|ControlKey::CtrlAltDel|ControlKey::LockScreen) { return None; }
            Some(Physical::Control(if key==ControlKey::Option { ControlKey::Alt as i32 } else { key as i32 }))
        }
        (KeyboardMode::Legacy, Some(key_event::Union::Chr(code))) => {
            // Ordinary legacy characters are one-shot text, not held keys.
            if !event.modifiers.iter().any(|key|matches!(key.enum_value_or(ControlKey::Unknown),ControlKey::Control|ControlKey::RControl|ControlKey::Alt|ControlKey::RAlt|ControlKey::Meta|ControlKey::RWin)) { return None; }
            #[cfg(all(feature="realtime-quic",any(target_os="windows",target_os="macos")))]
            { crate::server::input_service::physical_character_key(*code).map(mapped) }
            #[cfg(not(all(feature="realtime-quic",any(target_os="windows",target_os="macos"))))]
            { Some(Physical::Character(*code)) }
        }
        _ => None,
    }
}

fn release_event(identity:&Physical,key:&mut KeyEvent){
    // Cached physical identity survives a layout change between down and up.
    if key.mode.enum_value_or(KeyboardMode::Legacy)!=KeyboardMode::Legacy||!matches!(key.union,Some(key_event::Union::Chr(_))){return;}
    match identity{
        Physical::Position(physical)=>{
            #[cfg(target_os="macos")]
            let code=rdev::macos_keycode_from_key(*physical).map(|code|code as u32);
            #[cfg(target_os="windows")]
            let code=rdev::win_scancode_from_key(*physical);
            #[cfg(target_os="linux")]
            let code=rdev::linux_keycode_from_key(*physical);
            if let Some(code)=code{key.mode=KeyboardMode::Map.into();key.set_chr(code);}
        }
        Physical::Control(value)=>{key.mode=KeyboardMode::Legacy.into();key.union=Some(key_event::Union::ControlKey(hbb_common::protobuf::EnumOrUnknown::from_i32(*value)));}
        _=>{}
    }
}

pub(super) fn has_physical_owners()->bool {
    OWNERS.get().is_some_and(|owners|!owners.lock().unwrap().held.is_empty())
}

pub(super) fn receive(receiver: &std_mpsc::Receiver<MessageInput>, closed: &AtomicBool) -> Result<MessageInput, std_mpsc::RecvTimeoutError> {
    if closed.load(Ordering::Acquire) { return Err(std_mpsc::RecvTimeoutError::Disconnected); }
    let message=receiver.recv_timeout(Duration::from_millis(500));
    if closed.load(Ordering::Acquire) { return Err(std_mpsc::RecvTimeoutError::Disconnected); }
    message
}

struct HeldKey { id:Physical,event:KeyEvent }
pub(super) struct HeldInput { keys: Vec<HeldKey>, mice: Vec<InputMouse>, registry: Arc<Mutex<Owners>> }
impl Default for HeldInput {
    fn default() -> Self { Self { keys:Vec::new(),mice:Vec::new(),registry:OWNERS.get_or_init(||Arc::new(Mutex::new(Owners::default()))).clone() } }
}
impl HeldInput {
    // False means suppress physical injection: either capacity is full on a
    // down, or another controller still owns this key on an up.
    pub(super) fn key(&mut self, key: &mut KeyEvent) -> bool {
        let mut existing=self.keys.iter().position(|held|held.event.mode==key.mode&&held.event.union==key.union);
        let id=existing.map(|index|self.keys[index].id.clone()).or_else(||identity(key));
        let Some(id)=id else{return true;};
        if existing.is_none(){existing=self.keys.iter().position(|held|held.id==id);}
        let mut owners=self.registry.lock().unwrap();
        if key.down {
            if let Some(index)=existing {self.keys[index].event=key.clone();}
            else {
                if self.keys.len()>=256{return false;}
                owners.down(id.clone());self.keys.push(HeldKey{id,event:key.clone()});
            }
            true
        }else if let Some(index)=existing{
            self.keys.remove(index);release_event(&id,key);owners.up(&id)
        }else{!owners.held.contains_key(&id)}
    }
    pub(super) fn mouse(&mut self, mouse: &InputMouse) -> bool {
        use crate::input::*;
        if !mouse.simulate { return true; }
        let button=mouse.msg.mask>>3;
        if !matches!(button,MOUSE_BUTTON_LEFT|MOUSE_BUTTON_RIGHT|MOUSE_BUTTON_WHEEL|MOUSE_BUTTON_BACK|MOUSE_BUTTON_FORWARD) { return true; }
        let id=Physical::Mouse(button);
        let existing=self.mice.iter().position(|held|held.msg.mask>>3==button);
        let mut owners=self.registry.lock().unwrap();
        match mouse.msg.mask&MOUSE_TYPE_MASK {
            MOUSE_TYPE_DOWN=>{
                if let Some(index)=existing { self.mice[index]=mouse.clone(); }
                else { owners.down(id);self.mice.push(mouse.clone()); }
                true
            }
            MOUSE_TYPE_UP=>if let Some(index)=existing { self.mice.remove(index);owners.up(&id) } else { !owners.held.contains_key(&id) },
            _=>true,
        }
    }
    pub(super) fn block_input(&mut self, on: bool) -> (bool,String) {
        let thread=std::thread::current().id();let mut owners=self.registry.lock().unwrap();
        if on && owners.blocker.is_some_and(|owner|owner!=thread) { return (false,"Input is blocked by another session".to_owned()); }
        if !on && owners.blocker!=Some(thread) { return (true,String::new()); }
        let result=crate::platform::block_input(on);
        if result.0 { owners.blocker=if on { Some(thread) } else { None }; }
        result
    }
    pub(super) fn releases(mut self) -> (Vec<KeyEvent>,Vec<InputMouse>) {
        use crate::input::{MOUSE_TYPE_MASK,MOUSE_TYPE_UP};
        let mut owners=self.registry.lock().unwrap();
        let mut keys=Vec::new();let mut mice=Vec::new();
        for held in std::mem::take(&mut self.keys).into_iter().rev() {
            if owners.up(&held.id){let mut key=held.event;release_event(&held.id,&mut key);key.down=false;key.press=false;keys.push(key);}
        }
        for mut mouse in std::mem::take(&mut self.mice) {
            if owners.up(&Physical::Mouse(mouse.msg.mask>>3)) {
                mouse.msg.mask=(mouse.msg.mask&!MOUSE_TYPE_MASK)|MOUSE_TYPE_UP;
                mouse.msg.modifiers.clear();mouse.show_cursor=false;mice.push(mouse);
            }
        }
        drop(owners);
        (keys,mice)
    }
}
impl Drop for HeldInput {
    fn drop(&mut self) {
        let mut owners=self.registry.lock().unwrap();
        for key in &self.keys {owners.up(&key.id);}
        for mouse in &self.mice { owners.up(&Physical::Mouse(mouse.msg.mask>>3)); }
        // Windows automatically unblocks input when its owning thread exits.
        if owners.blocker==Some(std::thread::current().id()) { owners.blocker=None; }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn isolated() -> HeldInput {
        HeldInput { keys: Vec::new(), mice: Vec::new(), registry: Arc::new(Mutex::new(Owners::default())) }
    }
    use base::message_proto::{key_event, KeyboardMode};
    use crate::input::{MOUSE_BUTTON_LEFT, MOUSE_TYPE_DOWN, MOUSE_TYPE_UP};

    #[test]
    fn shared_modifier_and_mouse_release_only_after_the_last_owner() {
        let mut first = isolated();
        let mut second=isolated(); second.registry=first.registry.clone();
        let mut shift = KeyEvent::new();
        shift.union = Some(key_event::Union::ControlKey(ControlKey::Shift.into()));
        shift.down = true;
        assert!(first.key(&mut shift));
        let mut mapped = KeyEvent::new();
        mapped.mode = KeyboardMode::Map.into();
        #[cfg(target_os = "macos")]
        mapped.set_chr(56);
        #[cfg(target_os = "windows")]
        mapped.set_chr(0x2a);
        #[cfg(target_os = "linux")]
        mapped.set_chr(50);
        mapped.down = true;
        assert!(second.key(&mut mapped));
        let mut msg = MouseEvent::new();
        msg.mask = (MOUSE_BUTTON_LEFT << 3) | MOUSE_TYPE_DOWN;
        let mouse = InputMouse { msg, conn_id: 3, username: String::new(), argb: 0, simulate: true, show_cursor: false };
        assert!(first.mouse(&mouse));
        assert!(second.mouse(&mouse));
        shift.down = false;
        assert!(!first.key(&mut shift), "one controller's up must not release the other's held modifier");
        let (keys, mice) = first.releases();
        assert!(keys.is_empty() && mice.is_empty());
        let (keys, mice) = second.releases();
        assert_eq!(keys.len(), 1);
        assert_eq!(mice.len(), 1);
    }

    #[test]
    fn disconnect_discards_queued_key_down() {
        let (tx, rx) = std_mpsc::channel();
        tx.send(MessageInput::Key((KeyEvent::new(), false))).unwrap();
        let closed = AtomicBool::new(true);
        assert!(matches!(receive(&rx, &closed), Err(std_mpsc::RecvTimeoutError::Disconnected)));
    }

    #[test]
    fn held_keys_and_buttons_get_one_release_without_replaying_text_or_actions() {
        let mut held = isolated();
        let mut key = KeyEvent::new();
        key.mode = KeyboardMode::Map.into();
        key.union = Some(key_event::Union::Chr(38));
        key.down = true;
        assert!(held.key(&mut key));
        assert!(held.key(&mut key)); // key repeat does not add a second held key
        let mut text = KeyEvent::new();
        text.union = Some(key_event::Union::Seq("hello".to_owned()));
        text.down = true;
        assert!(held.key(&mut text));
        let mut action = KeyEvent::new();
        action.union = Some(key_event::Union::ControlKey(base::message_proto::ControlKey::LockScreen.into()));
        action.down = true;
        assert!(held.key(&mut action));
        let mut msg = MouseEvent::new();
        msg.mask = (MOUSE_BUTTON_LEFT << 3) | MOUSE_TYPE_DOWN;
        held.mouse(&InputMouse { msg, conn_id: 3, username: String::new(), argb: 0, simulate: true, show_cursor: false });
        let (keys, mice) = held.releases();
        assert_eq!(keys.len(), 1);
        assert!(!keys[0].down);
        assert_eq!(keys[0].chr(), 38);
        assert_eq!(mice.len(), 1);
        assert_eq!(mice[0].msg.mask, (MOUSE_BUTTON_LEFT << 3) | MOUSE_TYPE_UP);
    }

    #[test]
    fn normal_key_up_removes_cleanup_and_new_down_is_refused_at_capacity() {
        let mut held = isolated();
        for code in 0x7000..0x7100 {
            let mut key = KeyEvent::new();
            key.mode = KeyboardMode::Map.into();
            key.union = Some(key_event::Union::Chr(code));
            key.down = true;
            assert!(held.key(&mut key));
        }
        let mut key = KeyEvent::new();
        key.mode = KeyboardMode::Map.into();
        key.union = Some(key_event::Union::Chr(0x7100));
        key.down = true;
        assert!(!held.key(&mut key));
        key.union = Some(key_event::Union::Chr(0x7000));
        key.down = false;
        assert!(held.key(&mut key));
        let (keys, _) = held.releases();
        assert_eq!(keys.len(), 255);
        assert!(keys.iter().all(|key| key.chr() != 0x7000 && key.chr() != 0x7100));
    }
}
