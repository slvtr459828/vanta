//! `CoreState`: giá trị mờ mà master ghi vào quorum register (ADR-0016/0017). Chỉ địa chỉ và mốc RV của gen hiện tại,
//! đủ nhỏ để vừa `coord::MAX_VALUE` (2008 byte): 16 byte đầu cộng 7 địa chỉ x 6 byte.
use vanta_io::codec::{DecodeError, Reader, Writer};
use vanta_rt::{Addr, MachineId};

use crate::types::{Gen, Version};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoreState {
    pub generation: Gen,
    /// Recovery Version của gen này: chuỗi version của gen mới bắt đầu từ đây (`Sequencer::from(rv)`).
    pub rv: Version,
    pub logs: [Addr; 3],
    /// Master kiêm sequencer của gen.
    pub master: Addr,
    pub proxy: Addr,
    pub resolver: Addr,
    pub storage: Addr,
}

pub(crate) fn put_addr(w: &mut Writer, a: Addr) {
    w.u32(a.0.0).u16(a.1);
}

pub(crate) fn get_addr(r: &mut Reader<'_>) -> Result<Addr, DecodeError> {
    Ok((MachineId(r.u32()?), r.u16()?))
}

impl CoreState {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = Writer::with_capacity(64);
        w.u64(self.generation).u64(self.rv);
        for a in self.logs {
            put_addr(&mut w, a);
        }
        for a in [self.master, self.proxy, self.resolver, self.storage] {
            put_addr(&mut w, a);
        }
        w.finish()
    }

    pub fn decode(b: &[u8]) -> Result<Self, DecodeError> {
        let mut r = Reader::new(b);
        let (generation, rv) = (r.u64()?, r.u64()?);
        let logs = [get_addr(&mut r)?, get_addr(&mut r)?, get_addr(&mut r)?];
        let s = CoreState {
            generation,
            rv,
            logs,
            master: get_addr(&mut r)?,
            proxy: get_addr(&mut r)?,
            resolver: get_addr(&mut r)?,
            storage: get_addr(&mut r)?,
        };
        r.finish()?;
        Ok(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_fits_a_coordinator_slot() {
        let a = |m, p| (MachineId(m), p);
        let s = CoreState {
            generation: 7,
            rv: 1_234_567,
            logs: [a(1, 10), a(2, 11), a(3, 12)],
            master: a(4, 13),
            proxy: a(5, 14),
            resolver: a(6, 15),
            storage: a(7, 16),
        };
        let b = s.encode();
        assert!(b.len() <= crate::coord::MAX_VALUE);
        assert_eq!(CoreState::decode(&b), Ok(s));
        assert!(CoreState::decode(&b[..b.len() - 1]).is_err());
    }
}
