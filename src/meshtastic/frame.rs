//! Meshtastic stream API framing: `0x94 0xC3 u16be len protobuf`.
//! Bytes between frames (debug log text) are skipped.

pub const START1: u8 = 0x94;
pub const START2: u8 = 0xC3;
pub const MAX_PAYLOAD: usize = 512;

pub fn encode(payload: &[u8]) -> Vec<u8> {
    debug_assert!(payload.len() <= MAX_PAYLOAD);
    let mut f = Vec::with_capacity(payload.len() + 4);
    f.extend_from_slice(&[START1, START2]);
    f.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    f.extend_from_slice(payload);
    f
}

#[derive(Debug, Default)]
pub struct Decoder {
    buf: Vec<u8>,
}

impl Decoder {
    pub fn push(&mut self, bytes: &[u8]) -> Vec<Vec<u8>> {
        self.buf.extend_from_slice(bytes);
        let mut out = Vec::new();
        loop {
            match self.buf.iter().position(|&b| b == START1) {
                Some(0) => {}
                Some(i) => {
                    self.buf.drain(..i);
                }
                None => {
                    self.buf.clear();
                    break;
                }
            }
            if self.buf.len() < 4 {
                break;
            }
            let len = u16::from_be_bytes([self.buf[2], self.buf[3]]) as usize;
            if self.buf[1] != START2 || len > MAX_PAYLOAD {
                // Not a real header: drop the false start and rescan.
                self.buf.drain(..1);
                continue;
            }
            if self.buf.len() < 4 + len {
                break;
            }
            out.push(self.buf[4..4 + len].to_vec());
            self.buf.drain(..4 + len);
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_with_log_noise_and_false_starts() {
        let wire = [
            &b"DEBUG | boot\r\n"[..],
            &[START1, 0x00],
            &encode(&[0x18, 0x2a]),
            &[START1, START2, 0xff, 0xff],
            &encode(&[]),
            &encode(&[7; 300]),
        ]
        .concat();
        let mut d = Decoder::default();
        let mut got = Vec::new();
        for chunk in wire.chunks(5) {
            got.extend(d.push(chunk));
        }
        assert_eq!(got, vec![vec![0x18, 0x2a], vec![], vec![7; 300]]);
    }

    #[test]
    fn length_is_big_endian() {
        assert_eq!(encode(&[1, 2]), [START1, START2, 0, 2, 1, 2]);
    }
}
