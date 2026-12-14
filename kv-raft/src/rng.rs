pub struct Generator {
    state: u64,
}

impl Generator {
    pub fn new(seed: u64) -> Self {
        Generator { state: seed }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E3779B97F4A7C15);

        let mut temp = self.state;
        temp = temp ^ (temp >> 30);
        temp = temp.wrapping_mul(0xBF58476D1CE4E5B9);

        temp = temp ^ (temp >> 27);
        temp = temp.wrapping_mul(0x94D049BB133111EB);

        temp ^ (temp >> 31)
    }

    pub fn range(&mut self, min: u64, max: u64) -> u64 {
        min.wrapping_add(self.next_u64() % (max + 1 - min))
    }
}
