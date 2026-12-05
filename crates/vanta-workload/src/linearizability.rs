//! Checker linearizability của MỘT register (đọc / ghi), brute-force có cắt tỉa. Hạt giống cho checker ở M1: không
//! phụ thuộc workload, không phụ thuộc runtime (hàm thuần trên một danh sách op), nên dùng lại nguyên vẹn được.
//!
//! Mô hình: mỗi op có `invoke` và, nếu client nhận được kết quả, `response` (cùng một thang thời gian; so sánh chặt
//! `response_a < invoke_b` mới là "a xảy ra trước b", bằng nhau coi là đồng thời). `response = None` là op **không biết
//! kết quả** (timeout, client chết, chưa xong lúc kết thúc): với `Write`, nó có thể đã có hiệu lực ở BẤT KỲ lúc nào sau
//! `invoke`, hoặc không bao giờ có. `Read` chưa có kết quả không quan sát được gì nên không ràng buộc gì: người gọi bỏ
//! nó đi (module không nhận `Read` thiếu giá trị).
//!
//! Thuật toán (Wing-Gong, DFS trên tập op đã tuyến tính hoá):
//! - Trạng thái = `(mask các op đã xếp, giá trị hiện tại của register)`. Op `i` chưa xếp là **ứng viên** nếu không op
//!   hoàn tất nào chưa xếp đứng trước nó theo thời gian thực: `invoke_i <= min(response của các op hoàn tất chưa xếp)`.
//! - Đích: mọi op hoàn tất đã xếp (op `Write` không biết kết quả được phép bị bỏ lại).
//! - Cắt tỉa 1: `Read` là ứng viên mà giá trị khớp trạng thái hiện tại thì xếp NGAY, không rẽ nhánh. Đúng vì read không
//!   đổi trạng thái và là ứng viên (mọi tiền bối của nó đã xếp), dời nó lên đầu không làm hỏng tuyến tính hoá nào có sẵn.
//! - Cắt tỉa 2: bộ nhớ đệm `BTreeSet<(mask, giá trị)>` các trạng thái đã biết là ngõ cụt.
//!
//! Chỉ còn rẽ nhánh theo `Write` ứng viên. Số trạng thái <= số tập con op hợp lệ theo thời gian thực nhân số giá trị;
//! với `n` op và độ đồng thời `c` cỡ `n * 2^c`. `n <= 64` (mask `u64`); vượt quá hoặc quá `max_states` thì trả `GaveUp`
//! (không bao giờ im lặng trả "đúng").
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Call {
    /// Ghi giá trị `v`.
    Write(u64),
    /// Đọc và nhận `v`.
    Read(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Op {
    pub invoke: u64,
    /// `None` = không biết kết quả (xem đầu tệp).
    pub response: Option<u64>,
    pub call: Call,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Linearizable,
    /// Không có thứ tự nào hợp lệ. `deepest` = số op nhiều nhất từng xếp được trước khi kẹt (để chẩn đoán).
    NotLinearizable {
        deepest: usize,
    },
    /// Quá `n <= 64` hoặc quá ngân sách trạng thái: KHÔNG phải kết luận.
    GaveUp,
}

/// `init` = giá trị ban đầu của register.
pub fn check_register(init: u64, ops: &[Op], max_states: usize) -> Outcome {
    if ops.len() > 64 {
        return Outcome::GaveUp;
    }
    let mut s = Search {
        ops,
        done_mask: ops
            .iter()
            .enumerate()
            .filter(|(_, o)| o.response.is_some())
            .fold(0u64, |m, (i, _)| m | 1 << i),
        dead: BTreeSet::new(),
        max_states,
        deepest: 0,
        gave_up: false,
    };
    if s.dfs(0, init) {
        Outcome::Linearizable
    } else if s.gave_up {
        Outcome::GaveUp
    } else {
        Outcome::NotLinearizable { deepest: s.deepest }
    }
}

struct Search<'a> {
    ops: &'a [Op],
    /// Các op hoàn tất (bắt buộc phải xếp).
    done_mask: u64,
    dead: BTreeSet<(u64, u64)>,
    max_states: usize,
    deepest: usize,
    gave_up: bool,
}

impl Search<'_> {
    fn dfs(&mut self, mut mask: u64, value: u64) -> bool {
        // Cắt tỉa 1: xếp mọi read ứng viên khớp giá trị hiện tại (lặp tới khi hết, vì xếp xong có thể mở ứng viên mới).
        loop {
            if mask & self.done_mask == self.done_mask {
                return true;
            }
            let bound = self.min_response(mask);
            let hit = self.ops.iter().enumerate().find(|(i, o)| {
                mask >> i & 1 == 0 && o.invoke <= bound && o.call == Call::Read(value)
            });
            match hit {
                Some((i, _)) => mask |= 1 << i,
                None => break,
            }
        }
        self.deepest = self.deepest.max(mask.count_ones() as usize);
        if self.dead.contains(&(mask, value)) {
            return false;
        }
        if self.dead.len() >= self.max_states {
            self.gave_up = true;
            return false;
        }
        let bound = self.min_response(mask);
        for i in 0..self.ops.len() {
            let o = self.ops[i];
            if mask >> i & 1 == 1 || o.invoke > bound {
                continue;
            }
            if let Call::Write(v) = o.call
                && self.dfs(mask | 1 << i, v)
            {
                return true;
            }
            if self.gave_up {
                return false;
            }
        }
        self.dead.insert((mask, value));
        false
    }

    /// Hạn chót thời gian thực: không op nào có `invoke` sau mốc này được xếp trước các op hoàn tất còn lại.
    fn min_response(&self, mask: u64) -> u64 {
        self.ops
            .iter()
            .enumerate()
            .filter(|(i, _)| mask >> i & 1 == 0)
            .filter_map(|(_, o)| o.response)
            .min()
            .unwrap_or(u64::MAX)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn w(invoke: u64, response: u64, v: u64) -> Op {
        Op {
            invoke,
            response: Some(response),
            call: Call::Write(v),
        }
    }
    fn lost_w(invoke: u64, v: u64) -> Op {
        Op {
            invoke,
            response: None,
            call: Call::Write(v),
        }
    }
    fn r(invoke: u64, response: u64, v: u64) -> Op {
        Op {
            invoke,
            response: Some(response),
            call: Call::Read(v),
        }
    }
    fn ok(init: u64, ops: &[Op]) -> bool {
        check_register(init, ops, 1 << 20) == Outcome::Linearizable
    }

    #[test]
    fn sequential_histories() {
        assert!(ok(0, &[]));
        assert!(ok(0, &[r(1, 2, 0), w(3, 4, 5), r(5, 6, 5)]));
        assert!(!ok(0, &[w(1, 2, 5), r(3, 4, 0)]), "đọc cũ sau ghi xong");
        assert!(!ok(0, &[r(1, 2, 7)]), "giá trị chưa từng được ghi");
    }

    #[test]
    fn concurrent_ops_may_order_either_way() {
        // ghi chồng lên đọc: đọc thấy giá trị cũ hoặc mới đều hợp lệ
        assert!(ok(0, &[w(1, 10, 5), r(2, 3, 0)]));
        assert!(ok(0, &[w(1, 10, 5), r(2, 3, 5)]));
        // hai đọc nối tiếp không được đi lùi: thấy mới rồi thấy cũ trong khi ghi còn mở là sai
        assert!(!ok(0, &[w(1, 10, 5), r(2, 3, 5), r(4, 5, 0)]));
    }

    #[test]
    fn duplicated_write_is_caught() {
        // 5, 7, 5 chỉ từ một ghi 5 và một ghi 7: ghi 5 bị áp hai lần (bug B6)
        let h = [w(1, 2, 5), w(3, 4, 7), r(5, 6, 5), r(7, 8, 7), r(9, 10, 5)];
        assert!(!ok(0, &h));
        // nếu ghi 5 chưa trả lời xong (không biết kết quả) thì vẫn sai: chỉ một lần có hiệu lực
        assert!(!ok(
            0,
            &[
                lost_w(1, 5),
                w(3, 4, 7),
                r(5, 6, 5),
                r(7, 8, 7),
                r(9, 10, 5)
            ]
        ));
    }

    #[test]
    fn unknown_outcome_write_may_or_may_not_apply() {
        assert!(ok(0, &[lost_w(1, 5), r(2, 3, 0)]), "không có hiệu lực");
        assert!(ok(0, &[lost_w(1, 5), r(2, 3, 5)]), "có hiệu lực");
        // có hiệu lực muộn: sau khi một ghi khác đã xong
        assert!(ok(0, &[lost_w(1, 5), w(2, 3, 7), r(4, 5, 7), r(6, 7, 5)]));
        // nhưng không thể có hiệu lực TRƯỚC khi được gọi
        assert!(!ok(0, &[r(1, 2, 5), lost_w(3, 5)]));
    }

    /// Đối chứng: tìm kiếm thử mọi hoán vị (không cắt tỉa) trên lịch sử ngẫu nhiên nhỏ.
    fn brute(init: u64, ops: &[Op]) -> bool {
        fn rec(ops: &[Op], used: u64, value: u64) -> bool {
            let all_done = ops
                .iter()
                .enumerate()
                .all(|(i, o)| used >> i & 1 == 1 || o.response.is_none());
            if all_done {
                return true;
            }
            for i in 0..ops.len() {
                if used >> i & 1 == 1 {
                    continue;
                }
                // i có thể đi tiếp nếu không op hoàn tất chưa dùng nào đứng trước nó
                let blocked = ops.iter().enumerate().any(|(j, p)| {
                    j != i && used >> j & 1 == 0 && p.response.is_some_and(|rp| rp < ops[i].invoke)
                });
                if blocked {
                    continue;
                }
                let next = match ops[i].call {
                    Call::Write(v) => Some(v),
                    Call::Read(v) => (v == value).then_some(value),
                };
                if let Some(nv) = next
                    && rec(ops, used | 1 << i, nv)
                {
                    return true;
                }
            }
            false
        }
        rec(ops, 0, init)
    }

    #[test]
    fn agrees_with_brute_force_on_random_histories() {
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = move |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % n
        };
        let (mut lin, mut not) = (0, 0);
        for _ in 0..3000 {
            let n = 1 + next(7) as usize;
            let mut ops = Vec::new();
            for _ in 0..n {
                let invoke = next(12);
                let response = invoke + next(6);
                let v = next(4);
                let op = match next(4) {
                    0 => lost_w(invoke, v),
                    1 | 2 => w(invoke, response, v),
                    _ => r(invoke, response, v),
                };
                ops.push(op);
            }
            let fast = ok(0, &ops);
            assert_eq!(fast, brute(0, &ops), "{ops:?}");
            if fast {
                lin += 1;
            } else {
                not += 1;
            }
        }
        assert!(
            lin > 200 && not > 200,
            "lịch sử phải đủ cả hai loại: {lin}/{not}"
        );
    }

    #[test]
    fn gives_up_instead_of_guessing() {
        let big: Vec<Op> = (0..65).map(|i| w(i, i + 1, i)).collect();
        assert_eq!(check_register(0, &big, 1 << 20), Outcome::GaveUp);
        // 20 ghi chồng nhau hoàn toàn + một đọc bất khả: buộc duyệt, ngân sách 3 trạng thái là không đủ
        let mut ops: Vec<Op> = (0..20).map(|i| w(0, 100, i + 1)).collect();
        ops.push(r(101, 102, 99));
        assert_eq!(check_register(0, &ops, 3), Outcome::GaveUp);
    }
}
