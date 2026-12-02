#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActiveResponse {
    pub response_id: String,
    pub generation: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SequenceDecision {
    Accepted,
    Duplicate,
    OutOfOrder,
}

#[derive(Debug)]
pub struct SessionState {
    next_generation: u64,
    active_response: Option<ActiveResponse>,
    last_input_sequence: Option<u32>,
}

impl Default for SessionState {
    fn default() -> Self {
        Self {
            next_generation: 1,
            active_response: None,
            last_input_sequence: None,
        }
    }
}

impl SessionState {
    pub fn begin_response(&mut self, response_id: String) -> (u64, Option<ActiveResponse>) {
        if let Some(active) = &self.active_response {
            if active.response_id == response_id {
                return (active.generation, None);
            }
        }

        let generation = self.next_generation;
        self.next_generation = self.next_generation.wrapping_add(1).max(1);
        let replaced = self.active_response.take();
        self.active_response = Some(ActiveResponse {
            response_id,
            generation,
        });
        (generation, replaced)
    }

    pub fn interrupt(&mut self) -> Option<ActiveResponse> {
        self.active_response.take()
    }

    pub fn generation_for(&self, response_id: Option<&str>) -> Option<u64> {
        let active = self.active_response.as_ref()?;
        match response_id {
            Some(response_id) if response_id != active.response_id => None,
            _ => Some(active.generation),
        }
    }

    pub fn finish_response(&mut self, response_id: &str) -> Option<u64> {
        let active = self.active_response.as_ref()?;
        if active.response_id != response_id {
            return None;
        }
        self.active_response
            .take()
            .map(|response| response.generation)
    }

    pub fn active_response(&self) -> Option<&ActiveResponse> {
        self.active_response.as_ref()
    }

    pub fn observe_input_sequence(&mut self, sequence: u32) -> SequenceDecision {
        let Some(last) = self.last_input_sequence else {
            self.last_input_sequence = Some(sequence);
            return SequenceDecision::Accepted;
        };

        if sequence == last {
            return SequenceDecision::Duplicate;
        }

        // Accept forward movement, including a small gap, while rejecting stale
        // packets. Wrapping arithmetic supports long-running sessions.
        let distance = sequence.wrapping_sub(last);
        if (1..=1024).contains(&distance) {
            self.last_input_sequence = Some(sequence);
            SequenceDecision::Accepted
        } else {
            SequenceDecision::OutOfOrder
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interrupted_response_audio_is_rejected() {
        let mut state = SessionState::default();
        let (generation, _) = state.begin_response("response-1".to_owned());
        assert_eq!(state.generation_for(Some("response-1")), Some(generation));

        let interrupted = state.interrupt().expect("active response");
        assert_eq!(interrupted.generation, generation);
        assert_eq!(state.generation_for(Some("response-1")), None);

        let (next_generation, _) = state.begin_response("response-2".to_owned());
        assert!(next_generation > generation);
        assert_eq!(state.generation_for(Some("response-1")), None);
        assert_eq!(
            state.generation_for(Some("response-2")),
            Some(next_generation)
        );
        assert_eq!(state.generation_for(None), Some(next_generation));
    }

    #[test]
    fn sequence_tracker_handles_duplicates_gaps_and_stale_packets() {
        let mut state = SessionState::default();
        assert_eq!(state.observe_input_sequence(10), SequenceDecision::Accepted);
        assert_eq!(
            state.observe_input_sequence(10),
            SequenceDecision::Duplicate
        );
        assert_eq!(state.observe_input_sequence(12), SequenceDecision::Accepted);
        assert_eq!(
            state.observe_input_sequence(11),
            SequenceDecision::OutOfOrder
        );
        assert_eq!(state.observe_input_sequence(13), SequenceDecision::Accepted);
    }

    #[test]
    fn response_completion_only_accepts_the_active_response() {
        let mut state = SessionState::default();
        let (generation, _) = state.begin_response("response-1".to_owned());
        assert_eq!(state.finish_response("unknown"), None);
        assert_eq!(state.finish_response("response-1"), Some(generation));
        assert!(state.active_response().is_none());
    }
}
