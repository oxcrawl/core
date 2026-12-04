pub(super) fn avx2_available() -> bool {
    #[cfg(target_arch = "x86_64")]
    {
        std::is_x86_feature_detected!("avx2")
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        false
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Isa {
    Scalar,
    Avx2,
    Avx512,
}

impl Isa {
    pub fn avx2(self) -> bool {
        matches!(self, Self::Avx2 | Self::Avx512)
    }
}

pub fn isa() -> Isa {
    #[cfg(target_arch = "x86_64")]
    {
        if std::is_x86_feature_detected!("avx512f") {
            return Isa::Avx512;
        }
        if avx2_available() {
            return Isa::Avx2;
        }
    }
    Isa::Scalar
}

pub fn dot_f32(a: &[f32], b: &[f32]) -> f32 {
    let n = a.len().min(b.len());
    #[cfg(target_arch = "x86_64")]
    {
        if n >= 8 && std::is_x86_feature_detected!("avx2") && std::is_x86_feature_detected!("fma") {
            // SAFETY: AVX2 and FMA were detected and n fits in both slices.
            return unsafe { dot_f32_avx2(a, b, n) };
        }
    }
    dot_f32_scalar(a, b, n)
}

fn dot_f32_scalar(a: &[f32], b: &[f32], n: usize) -> f32 {
    let mut acc = 0.0f32;
    for i in 0..n {
        acc += a[i] * b[i];
    }
    acc
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
unsafe fn dot_f32_avx2(a: &[f32], b: &[f32], n: usize) -> f32 {
    // SAFETY: The caller bounds n by both lengths. Each load covers eight
    // elements within that range, and tmp provides space for all eight outputs.
    unsafe {
        use std::arch::x86_64::*;
        let mut acc = _mm256_setzero_ps();
        let mut i = 0;
        while i + 8 <= n {
            let va = _mm256_loadu_ps(a.as_ptr().add(i));
            let vb = _mm256_loadu_ps(b.as_ptr().add(i));
            acc = _mm256_fmadd_ps(va, vb, acc);
            i += 8;
        }
        let mut tmp = [0f32; 8];
        _mm256_storeu_ps(tmp.as_mut_ptr(), acc);
        let mut sum = tmp.iter().sum::<f32>();
        while i < n {
            sum += a[i] * b[i];
            i += 1;
        }
        sum
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
/// # Safety
/// The executing CPU must support AVX2.
pub(super) unsafe fn find_header_end_avx2(buf: &[u8]) -> Option<usize> {
    // SAFETY: The caller checks AVX2. Each vector load is unaligned and the
    // loop admits it only when the full 32 bytes are inside buf.
    unsafe {
        use std::arch::x86_64::*;
        let cr = _mm256_set1_epi8(b'\r' as i8);
        let mut i = 0usize;
        while i + 32 <= buf.len() {
            let v = _mm256_loadu_si256(buf.as_ptr().add(i) as *const __m256i);
            let mask = _mm256_movemask_epi8(_mm256_cmpeq_epi8(v, cr)) as u32;
            let mut bits = mask;
            while bits != 0 {
                let bit = bits.trailing_zeros() as usize;
                let at = i + bit;
                if at + 3 < buf.len()
                    && buf[at + 1] == b'\n'
                    && buf[at + 2] == b'\r'
                    && buf[at + 3] == b'\n'
                {
                    return Some(at);
                }
                bits &= bits - 1;
            }
            i += 32;
        }
        // Each vector candidate already checked its following three bytes.
        memchr::memmem::find(&buf[i..], b"\r\n\r\n").map(|pos| i + pos)
    }
}

#[cfg(not(target_arch = "x86_64"))]
pub(super) unsafe fn find_header_end_avx2(buf: &[u8]) -> Option<usize> {
    memchr::memmem::find(buf, b"\r\n\r\n")
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
/// # Safety
/// The executing CPU must support AVX2.
pub(super) unsafe fn find_lt_avx2(buf: &[u8]) -> Vec<usize> {
    // SAFETY: The caller checks AVX2. Each vector load is unaligned and the
    // loop admits it only when the full 32 bytes are inside buf.
    unsafe {
        use std::arch::x86_64::*;
        let needle = _mm256_set1_epi8(b'<' as i8);
        let mut out = Vec::new();
        let mut i = 0usize;
        while i + 32 <= buf.len() {
            let v = _mm256_loadu_si256(buf.as_ptr().add(i) as *const __m256i);
            let mut bits = _mm256_movemask_epi8(_mm256_cmpeq_epi8(v, needle)) as u32;
            while bits != 0 {
                let bit = bits.trailing_zeros() as usize;
                out.push(i + bit);
                bits &= bits - 1;
            }
            i += 32;
        }
        while i < buf.len() {
            if buf[i] == b'<' {
                out.push(i);
            }
            i += 1;
        }
        out
    }
}

#[cfg(not(target_arch = "x86_64"))]
pub(super) unsafe fn find_lt_avx2(buf: &[u8]) -> Vec<usize> {
    crate::find_lt_scalar(buf)
}
