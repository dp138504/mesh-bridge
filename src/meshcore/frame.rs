//! MeshCore companion TCP framing: client frames are `'<' u16le len payload`,
//! companion frames are `'>' u16le len payload`.

pub const TO_COMPANION: u8 = b'<';
pub const FROM_COMPANION: u8 = b'>';

/// Largest payload openhop accepts from a client (it disconnects on more).
pub const MAX_CLIENT_PAYLOAD: usize = 176;

pub fn encode(payload: &[u8]) -> Vec<u8> {
    debug_assert!(payload.len() <= MAX_CLIENT_PAYLOAD);
    let mut f = Vec::with_capacity(payload.len() + 3);
    f.push(TO_COMPANION);
    f.extend_from_slice(&(payload.len() as u16).to_le_bytes());
    f.extend_from_slice(payload);
    f
}

/// Streaming decoder for companion-to-client frames.
#[derive(Debug, Default)]
pub struct Decoder {
    buf: Vec<u8>,
}

impl Decoder {
    pub fn push(&mut self, bytes: &[u8]) -> Vec<Vec<u8>> {
        self.buf.extend_from_slice(bytes);
        let mut out = Vec::new();
        loop {
            // Resync on anything that isn't a frame start.
            match self.buf.iter().position(|&b| b == FROM_COMPANION) {
                Some(0) => {}
                Some(i) => {
                    self.buf.drain(..i);
                }
                None => {
                    self.buf.clear();
                    break;
                }
            }
            if self.buf.len() < 3 {
                break;
            }
            let len = u16::from_le_bytes([self.buf[1], self.buf[2]]) as usize;
            if self.buf.len() < 3 + len {
                break;
            }
            out.push(self.buf[3..3 + len].to_vec());
            self.buf.drain(..3 + len);
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn from_companion(payload: &[u8]) -> Vec<u8> {
        let mut f = vec![FROM_COMPANION];
        f.extend_from_slice(&(payload.len() as u16).to_le_bytes());
        f.extend_from_slice(payload);
        f
    }

    #[test]
    fn encodes_client_frame() {
        assert_eq!(encode(&[0x16, 0x03]), [b'<', 2, 0, 0x16, 0x03]);
    }

    #[test]
    fn decodes_across_chunks_and_skips_junk() {
        let wire = [
            &[0x00, 0x55][..],
            &from_companion(&[0x83]),
            &from_companion(&[0x00]),
            &from_companion(&[]),
        ]
        .concat();
        let mut d = Decoder::default();
        let mut got = Vec::new();
        for chunk in wire.chunks(2) {
            got.extend(d.push(chunk));
        }
        assert_eq!(got, vec![vec![0x83], vec![0x00], vec![]]);
    }
}
