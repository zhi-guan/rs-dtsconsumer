//! Port of `java.lang.Double#toString(double)` as implemented in JDK 8 – 18
//! (`jdk.internal.math.FloatingDecimal.BinaryToASCIIBuffer#dtoa`).
//!
//! That algorithm does NOT always produce the shortest representation (e.g. `1.0E23` prints
//! as `9.999999999999999E22`, `2^57+…` prints all 18 integer digits), so a generic
//! shortest-round-trip formatter differs from Java on roughly 1% of values.

const EXP_SHIFT: i32 = 52;
const FRACT_HOB: u64 = 1 << 52;
const EXP_BIAS: i32 = 1023;
const MAX_SMALL_BIN_EXP: i32 = 62;
const MIN_SMALL_BIN_EXP: i32 = -(63 / 3);

const INSIGNIFICANT_DIGITS_NUMBER: [i32; 64] = [
    0, 0, 0, 0, 1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 5, 5, 5, 6, 6, 6, 6, 7, 7, 7, 8, 8, 8, 9, 9,
    9, 9, 10, 10, 10, 11, 11, 11, 12, 12, 12, 12, 13, 13, 13, 14, 14, 14, 15, 15, 15, 15, 16, 16,
    16, 17, 17, 17, 18, 18, 18, 19,
];
const N_5_BITS: [i32; 27] = [
    0, 3, 5, 7, 10, 12, 14, 17, 19, 21, 24, 26, 28, 31, 33, 35, 38, 40, 42, 45, 47, 49, 52, 54, 56,
    59, 61,
];

fn long_5_pow(i: i32) -> i64 {
    5i64.pow(i as u32)
}

struct Buf {
    digits: Vec<u8>,
    dec_exponent: i32,
}

impl Buf {
    fn roundup(&mut self) {
        let mut i = self.digits.len() - 1;
        let mut q = self.digits[i];
        if q == b'9' {
            while q == b'9' && i > 0 {
                self.digits[i] = b'0';
                i -= 1;
                q = self.digits[i];
            }
            if q == b'9' {
                self.dec_exponent += 1;
                self.digits[0] = b'1';
                return;
            }
        }
        self.digits[i] = q + 1;
    }
}

fn insignificant_digits_for_pow2(p2: i32) -> i32 {
    if p2 > 1 && (p2 as usize) < INSIGNIFICANT_DIGITS_NUMBER.len() {
        INSIGNIFICANT_DIGITS_NUMBER[p2 as usize]
    } else {
        0
    }
}

fn develop_long_digits(mut dec_exponent: i32, mut lvalue: i64, insignificant: i32) -> Buf {
    if insignificant != 0 {
        let pow10 = long_5_pow(insignificant) << insignificant;
        let residue = lvalue % pow10;
        lvalue /= pow10;
        dec_exponent += insignificant;
        if residue >= (pow10 >> 1) {
            lvalue += 1;
        }
    }
    // strip trailing zeros (they only bump the exponent), keep the rest
    let mut rev = Vec::with_capacity(20);
    let mut c = lvalue % 10;
    lvalue /= 10;
    while c == 0 {
        dec_exponent += 1;
        c = lvalue % 10;
        lvalue /= 10;
    }
    while lvalue != 0 {
        rev.push(b'0' + c as u8);
        dec_exponent += 1;
        c = lvalue % 10;
        lvalue /= 10;
    }
    rev.push(b'0' + c as u8);
    rev.reverse();
    Buf {
        digits: rev,
        dec_exponent: dec_exponent + 1,
    }
}

/// floor of the decimal-exponent estimate (`estimateDecExp`). Constants are the JDK's own.
#[allow(clippy::approx_constant)]
fn estimate_dec_exp(fract_bits: u64, bin_exp: i32) -> i32 {
    let d2 = f64::from_bits(0x3ff0_0000_0000_0000 | (fract_bits & 0x000f_ffff_ffff_ffff));
    let d = (d2 - 1.5) * 0.289529654 + 0.176091259 + bin_exp as f64 * 0.301029995663981;
    d.floor() as i32
}

// ---- minimal unsigned big integer (little-endian u32 limbs) ---------------------------------

#[derive(Clone, PartialEq, Eq)]
struct Big(Vec<u32>);

impl Big {
    fn from_u64(v: u64) -> Big {
        let mut b = Big(vec![v as u32, (v >> 32) as u32]);
        b.trim();
        b
    }
    fn trim(&mut self) {
        while self.0.len() > 1 && *self.0.last().unwrap() == 0 {
            self.0.pop();
        }
    }
    fn mul_small(&mut self, m: u32) {
        let mut carry = 0u64;
        for l in self.0.iter_mut() {
            let v = *l as u64 * m as u64 + carry;
            *l = v as u32;
            carry = v >> 32;
        }
        if carry != 0 {
            self.0.push(carry as u32);
        }
    }
    fn shl(&mut self, n: i32) {
        let (words, bits) = ((n / 32) as usize, (n % 32) as u32);
        if bits != 0 {
            let mut carry = 0u32;
            for l in self.0.iter_mut() {
                let v = (*l << bits) | carry;
                carry = *l >> (32 - bits);
                *l = v;
            }
            if carry != 0 {
                self.0.push(carry);
            }
        }
        if words > 0 {
            let mut v = vec![0u32; words];
            v.extend_from_slice(&self.0);
            self.0 = v;
        }
        self.trim();
    }
    /// v * 5^p5 * 2^p2
    fn mul_pow52(v: u64, p5: i32, p2: i32) -> Big {
        let mut b = Big::from_u64(v);
        for _ in 0..p5 {
            b.mul_small(5);
        }
        b.shl(p2);
        b
    }
    fn cmp(&self, o: &Big) -> std::cmp::Ordering {
        self.0
            .len()
            .cmp(&o.0.len())
            .then_with(|| self.0.iter().rev().cmp(o.0.iter().rev()))
    }
    fn add(&self, o: &Big) -> Big {
        let n = self.0.len().max(o.0.len());
        let mut r = Vec::with_capacity(n + 1);
        let mut carry = 0u64;
        for i in 0..n {
            let v = *self.0.get(i).unwrap_or(&0) as u64 + *o.0.get(i).unwrap_or(&0) as u64 + carry;
            r.push(v as u32);
            carry = v >> 32;
        }
        if carry != 0 {
            r.push(carry as u32);
        }
        let mut b = Big(r);
        b.trim();
        b
    }
    fn sub_assign(&mut self, o: &Big) {
        let mut borrow = 0i64;
        for i in 0..self.0.len() {
            let v = self.0[i] as i64 - *o.0.get(i).unwrap_or(&0) as i64 - borrow;
            if v < 0 {
                self.0[i] = (v + (1i64 << 32)) as u32;
                borrow = 1;
            } else {
                self.0[i] = v as u32;
                borrow = 0;
            }
        }
        self.trim();
    }
    /// `quoRemIteration`: q = self / s, self = 10 * (self % s)
    fn quo_rem_iteration(&mut self, s: &Big) -> i32 {
        let mut q = 0;
        while self.cmp(s) != std::cmp::Ordering::Less {
            self.sub_assign(s);
            q += 1;
        }
        self.mul_small(10);
        self.trim();
        q
    }
}

fn dtoa(bin_exp: i32, mut fract_bits: u64, n_significant_bits: i32) -> Buf {
    let tail_zeros = fract_bits.trailing_zeros() as i32;
    let n_fract_bits = EXP_SHIFT + 1 - tail_zeros;
    let n_tiny_bits = 0.max(n_fract_bits - bin_exp - 1);
    if (MIN_SMALL_BIN_EXP..=MAX_SMALL_BIN_EXP).contains(&bin_exp)
        && (n_tiny_bits as usize) < N_5_BITS.len()
        && n_fract_bits + N_5_BITS[n_tiny_bits as usize] < 64
        && n_tiny_bits == 0
    {
        let insignificant = if bin_exp > n_significant_bits {
            insignificant_digits_for_pow2(bin_exp - n_significant_bits - 1)
        } else {
            0
        };
        if bin_exp >= EXP_SHIFT {
            fract_bits <<= bin_exp - EXP_SHIFT;
        } else {
            fract_bits >>= EXP_SHIFT - bin_exp;
        }
        return develop_long_digits(0, fract_bits as i64, insignificant);
    }

    let mut dec_exp = estimate_dec_exp(fract_bits, bin_exp);
    let b5 = 0.max(-dec_exp);
    let mut b2 = b5 + n_tiny_bits + bin_exp;
    let s5 = 0.max(dec_exp);
    let mut s2 = s5 + n_tiny_bits;
    let m5 = b5;
    let mut m2 = b2 - n_significant_bits;

    fract_bits >>= tail_zeros;
    b2 -= n_fract_bits - 1;
    let common2 = b2.min(s2);
    b2 -= common2;
    s2 -= common2;
    m2 -= common2;
    if n_fract_bits == 1 {
        m2 -= 1;
    }
    if m2 < 0 {
        b2 -= m2;
        s2 -= m2;
        m2 = 0;
    }

    let bbits = n_fract_bits
        + b2
        + if (b5 as usize) < N_5_BITS.len() {
            N_5_BITS[b5 as usize]
        } else {
            b5 * 3
        };
    let ten_sbits = s2
        + 1
        + if ((s5 + 1) as usize) < N_5_BITS.len() {
            N_5_BITS[(s5 + 1) as usize]
        } else {
            (s5 + 1) * 3
        };

    let mut digits: Vec<u8> = Vec::with_capacity(20);
    let (low, high, low_digit_difference): (bool, bool, i64);
    let compat_e_form = |dec_exp: i32| !(-3..8).contains(&dec_exp);

    if bbits < 64 && ten_sbits < 64 {
        if bbits < 32 && ten_sbits < 32 {
            // int arithmetic (with Java's wrapping semantics)
            let mut b = (fract_bits as i32)
                .wrapping_mul(5i32.pow(b5 as u32))
                .wrapping_shl(b2 as u32);
            let s = 5i32.pow(s5 as u32).wrapping_shl(s2 as u32);
            let mut m = 5i32.pow(m5 as u32).wrapping_shl(m2 as u32);
            let tens = s.wrapping_mul(10);
            let mut q = b / s;
            b = 10i32.wrapping_mul(b % s);
            m = m.wrapping_mul(10);
            let mut lo = b < m;
            let mut hi = b.wrapping_add(m) > tens;
            if q == 0 && !hi {
                dec_exp -= 1;
            } else {
                digits.push(b'0' + q as u8);
            }
            if compat_e_form(dec_exp) {
                hi = false;
                lo = false;
            }
            while !lo && !hi {
                q = b / s;
                b = 10i32.wrapping_mul(b % s);
                m = m.wrapping_mul(10);
                if m > 0 {
                    lo = b < m;
                    hi = b.wrapping_add(m) > tens;
                } else {
                    lo = true;
                    hi = true;
                }
                digits.push(b'0' + q as u8);
            }
            low = lo;
            high = hi;
            low_digit_difference = (b.wrapping_shl(1)).wrapping_sub(tens) as i64;
        } else {
            let mut b = (fract_bits as i64)
                .wrapping_mul(long_5_pow(b5))
                .wrapping_shl(b2 as u32);
            let s = long_5_pow(s5).wrapping_shl(s2 as u32);
            let mut m = long_5_pow(m5).wrapping_shl(m2 as u32);
            let tens = s.wrapping_mul(10);
            let mut q = (b / s) as i32;
            b = 10i64.wrapping_mul(b % s);
            m = m.wrapping_mul(10);
            let mut lo = b < m;
            let mut hi = b.wrapping_add(m) > tens;
            if q == 0 && !hi {
                dec_exp -= 1;
            } else {
                digits.push(b'0' + q as u8);
            }
            if compat_e_form(dec_exp) {
                hi = false;
                lo = false;
            }
            while !lo && !hi {
                q = (b / s) as i32;
                b = 10i64.wrapping_mul(b % s);
                m = m.wrapping_mul(10);
                if m > 0 {
                    lo = b < m;
                    hi = b.wrapping_add(m) > tens;
                } else {
                    lo = true;
                    hi = true;
                }
                digits.push(b'0' + q as u8);
            }
            low = lo;
            high = hi;
            low_digit_difference = (b.wrapping_shl(1)).wrapping_sub(tens);
        }
    } else {
        use std::cmp::Ordering::*;
        let s_val = Big::mul_pow52(1, s5, s2);
        let mut b_val = Big::mul_pow52(fract_bits, b5, b2);
        let mut m_val = Big::mul_pow52(1, m5 + 1, m2 + 1);
        let ten_s_val = Big::mul_pow52(1, s5 + 1, s2 + 1);
        let mut q = b_val.quo_rem_iteration(&s_val);
        let mut lo = b_val.cmp(&m_val) == Less;
        let mut hi = ten_s_val.cmp(&b_val.add(&m_val)) != Greater;
        if q == 0 && !hi {
            dec_exp -= 1;
        } else {
            digits.push(b'0' + q as u8);
        }
        if compat_e_form(dec_exp) {
            hi = false;
            lo = false;
        }
        while !lo && !hi {
            q = b_val.quo_rem_iteration(&s_val);
            m_val.mul_small(10);
            lo = b_val.cmp(&m_val) == Less;
            hi = ten_s_val.cmp(&b_val.add(&m_val)) != Greater;
            digits.push(b'0' + q as u8);
        }
        low = lo;
        high = hi;
        low_digit_difference = if hi && lo {
            let mut b2x = b_val.clone();
            b2x.shl(1);
            match b2x.cmp(&ten_s_val) {
                Less => -1,
                Equal => 0,
                Greater => 1,
            }
        } else {
            0
        };
    }

    let mut buf = Buf {
        digits,
        dec_exponent: dec_exp + 1,
    };
    if high {
        if low {
            if low_digit_difference == 0 {
                if buf.digits.last().unwrap() & 1 != 0 {
                    buf.roundup();
                }
            } else if low_digit_difference > 0 {
                buf.roundup();
            }
        } else {
            buf.roundup();
        }
    }
    buf
}

/// `Double.toString(d)`
pub fn to_string(d: f64) -> String {
    if d.is_nan() {
        return "NaN".into();
    }
    let bits = d.to_bits();
    let negative = bits >> 63 != 0;
    if d.is_infinite() {
        return if negative {
            "-Infinity".into()
        } else {
            "Infinity".into()
        };
    }
    let mut fract_bits = bits & 0x000f_ffff_ffff_ffff;
    let mut bin_exp = ((bits >> 52) & 0x7ff) as i32;
    let n_significant_bits;
    if bin_exp == 0 {
        if fract_bits == 0 {
            return if negative {
                "-0.0".into()
            } else {
                "0.0".into()
            };
        }
        let leading_zeros = fract_bits.leading_zeros() as i32;
        let shift = leading_zeros - (63 - EXP_SHIFT);
        fract_bits <<= shift;
        bin_exp = 1 - shift;
        n_significant_bits = 64 - leading_zeros;
    } else {
        fract_bits |= FRACT_HOB;
        n_significant_bits = EXP_SHIFT + 1;
    }
    bin_exp -= EXP_BIAS;
    let buf = dtoa(bin_exp, fract_bits, n_significant_bits);
    format(negative, &buf)
}

/// `BinaryToASCIIBuffer#getChars`
fn format(negative: bool, b: &Buf) -> String {
    let digits = std::str::from_utf8(&b.digits).unwrap();
    let n = digits.len() as i32;
    let e = b.dec_exponent;
    let mut out = String::with_capacity(32);
    if negative {
        out.push('-');
    }
    if e > 0 && e < 8 {
        let char_len = n.min(e);
        out.push_str(&digits[..char_len as usize]);
        if char_len < e {
            out.extend(std::iter::repeat_n('0', (e - char_len) as usize));
            out.push_str(".0");
        } else {
            out.push('.');
            if char_len < n {
                out.push_str(&digits[char_len as usize..]);
            } else {
                out.push('0');
            }
        }
    } else if e <= 0 && e > -3 {
        out.push_str("0.");
        out.extend(std::iter::repeat_n('0', (-e) as usize));
        out.push_str(digits);
    } else {
        out.push_str(&digits[..1]);
        out.push('.');
        if n > 1 {
            out.push_str(&digits[1..]);
        } else {
            out.push('0');
        }
        out.push('E');
        if e <= 0 {
            out.push('-');
            out.push_str(&(-e + 1).to_string());
        } else {
            out.push_str(&(e - 1).to_string());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::to_string;

    #[test]
    fn matches_jdk11_samples() {
        // expected values produced by OpenJDK 11 (see xcheck/XCheckTables.java)
        for (bits, s) in [
            (0x437e05c4c0000000u64, "1.35209470308384768E17"),
            (0x444912af5dfd91cc, "9.250300000000001E20"),
            (0x4440384db23e74c0, "5.984099999999999E20"),
            (0xc065c45440000000, "-174.13528442382812"),
            (0x44b91b2685c232c8, "1.1855999999999999E23"),
        ] {
            assert_eq!(to_string(f64::from_bits(bits)), s);
        }
        for (d, s) in [
            (1e23, "9.999999999999999E22"),
            (1.0, "1.0"),
            (0.1, "0.1"),
            (100.0, "100.0"),
            (1e7, "1.0E7"),
            (0.001, "0.001"),
            (1.0e-4, "1.0E-4"),
            (-0.0, "-0.0"),
            (f64::NAN, "NaN"),
            (f64::NEG_INFINITY, "-Infinity"),
            (5e-324, "4.9E-324"),
            (f64::MAX, "1.7976931348623157E308"),
            (1.100000023841858, "1.100000023841858"),
        ] {
            assert_eq!(to_string(d), s, "{d:e}");
        }
    }
}
